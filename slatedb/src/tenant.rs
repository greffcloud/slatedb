//! Logical tenant ranges in one database. Keep the physical layout of volume keys.

use crate::{
    ByteRangeBounds, CheckpointCreateResult, Db, DbIterator, DbReader, DbSnapshot, DbTransaction,
    Error, IsolationLevel, KeyValue, WriteBatch, WriteHandle,
};
use bytes::Bytes;
use smallvec::SmallVec;
use std::{sync::Arc, time::Duration};

/// A fixed width prevents one tenant's prefix from containing another.
pub type TenantId = [u8; 32];

/// Keys in this handle are relative to the tenant. The raw database still has full access.
/// Give untrusted callers only scoped operations. Reserve the tenant key space in the raw DB.
pub struct Tenant<T> {
    id: TenantId,
    inner: T,
}

impl Db {
    /// Open a range in the shared database. This creates no persistent state.
    pub fn tenant(&self, id: TenantId) -> Tenant<&Self> {
        Tenant { id, inner: self }
    }
}

impl DbReader {
    /// Limit reads from a live reader or a checkpoint to this tenant.
    pub fn tenant(&self, id: TenantId) -> Tenant<&Self> {
        Tenant { id, inner: self }
    }
}

fn key(id: &TenantId, suffix: &[u8]) -> SmallVec<[u8; 64]> {
    let mut bytes = SmallVec::with_capacity(id.len() + suffix.len());
    bytes.extend_from_slice(id);
    bytes.extend_from_slice(suffix);
    bytes
}

fn owned(id: &TenantId, suffix: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(id.len() + suffix.len());
    bytes.extend_from_slice(id);
    bytes.extend_from_slice(suffix);
    bytes.into()
}

/// A scan keeps its snapshot alive and returns only relative keys.
pub struct TenantScan {
    id: TenantId,
    rows: DbIterator,
}

impl TenantScan {
    pub async fn next(&mut self) -> Result<Option<KeyValue>, Error> {
        let Some(mut row) = self.rows.next().await? else {
            return Ok(None);
        };
        if !row.key.starts_with(&self.id) {
            return Err(Error::invalid("row outside tenant range".into()));
        }
        row.key = row.key.slice(self.id.len()..);
        Ok(Some(row))
    }
}

// Call the inherent methods directly. DbReadOps boxes a future for each point read.
macro_rules! reads {
    ($source:ty) => {
        impl Tenant<$source> {
            pub async fn get(&self, suffix: impl AsRef<[u8]>) -> Result<Option<Bytes>, Error> {
                self.inner.get(key(&self.id, suffix.as_ref())).await
            }

            pub async fn scan(
                &self,
                range: impl ByteRangeBounds + Send,
            ) -> Result<TenantScan, Error> {
                let rows = self.inner.scan_prefix(self.id, range).await?;
                Ok(TenantScan { id: self.id, rows })
            }
        }
    };
}
reads!(&Db);
reads!(&DbReader);
reads!(Arc<DbSnapshot>);
reads!(DbTransaction);

impl Tenant<&Db> {
    pub async fn put(&self, suffix: &[u8], value: Bytes) -> Result<WriteHandle, Error> {
        self.inner.put_bytes(owned(&self.id, suffix), value).await
    }

    pub async fn delete(&self, suffix: &[u8]) -> Result<WriteHandle, Error> {
        self.inner.delete(key(&self.id, suffix)).await
    }

    /// Pin the current sequence only for keys in this tenant.
    pub fn snapshot(&self) -> Result<Tenant<Arc<DbSnapshot>>, Error> {
        self.inner.inner.check_closed()?;
        Ok(Tenant {
            id: self.id,
            inner: DbSnapshot::for_tenant(self.inner.inner.clone(), self.id),
        })
    }

    /// Publish a durable view. Publication can flush other tenants' pending data.
    pub async fn checkpoint(
        &self,
        lifetime: Option<Duration>,
    ) -> Result<CheckpointCreateResult, Error> {
        self.inner
            .create_prefix_checkpoint(&self.id, lifetime)
            .await
    }

    /// Transactions use the existing database-wide retention and conflict tracking.
    pub fn begin(&self, isolation: IsolationLevel) -> Result<Tenant<DbTransaction>, Error> {
        Ok(Tenant {
            id: self.id,
            inner: self.inner.begin(isolation)?,
        })
    }
}

impl WriteBatch {
    /// Add relative keys to a batch. The batch owner can combine tenants atomically.
    pub fn tenant(&mut self, id: TenantId) -> Tenant<&mut Self> {
        Tenant { id, inner: self }
    }
}

impl Tenant<&mut WriteBatch> {
    pub fn put(&mut self, suffix: &[u8], value: Bytes) {
        self.inner.put_bytes(owned(&self.id, suffix), value);
    }

    pub fn delete(&mut self, suffix: &[u8]) {
        self.inner.delete(key(&self.id, suffix));
    }
}

impl Tenant<DbTransaction> {
    pub fn put(&self, suffix: &[u8], value: Bytes) -> Result<(), Error> {
        self.inner.put_bytes(owned(&self.id, suffix), value)
    }

    pub fn delete(&self, suffix: &[u8]) -> Result<(), Error> {
        self.inner.delete(key(&self.id, suffix))
    }

    pub async fn commit(self) -> Result<Option<WriteHandle>, Error> {
        self.inner.commit().await
    }

    pub fn rollback(self) {
        self.inner.rollback()
    }
}

#[cfg(test)]
mod tests;
