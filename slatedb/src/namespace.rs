//! A cell shares one WAL, memtable, cache and compactor across namespaces.
//!
//! The cell owner authorizes namespace IDs. Pass a namespace handle to application code.
//! The handle can select a segment but cannot change namespaces or access physical keys.
//! Namespace zero follows the same rules as all other namespaces.
//!
//! ```no_run
//! # async fn example(cell: &slatedb::Cell) -> Result<(), slatedb::Error> {
//! use slatedb::bytes::Bytes;
//! let volume = cell.namespace(42);
//! volume.put(b"k", Bytes::from_static(b"v")).await?.await_durable().await?;
//! let snapshot = volume.snapshot()?;
//! assert_eq!(snapshot.get(b"k").await?.unwrap(), b"v".as_slice());
//! # Ok(())
//! # }
//! ```
//!
//! The compiler rejects access to the owner through a namespace.
//!
//! ```compile_fail,E0599
//! # fn example(cell: &slatedb::Cell) {
//! cell.main().dangerously_get_raw_db_handle();
//! # }
//! ```
//!
//! ```compile_fail,E0599
//! # fn example(cell: &slatedb::Cell) {
//! cell.main().namespace(42);
//! # }
//! ```
//!
//! Use [crate::DbBuilder::build_cell] or [crate::DbReaderBuilder::build_cell] to open a cell.
//! Every namespace starts in segment zero. Select another segment only when needed.

use crate::config::PutOptions;
use crate::tenant::{Scoped, TenantScan};
use crate::{Db, DbReader, Error, PrefixExtractor, PrefixTarget, WriteBatch, WriteHandle};
use bytes::Bytes;
use object_store::{path::Path, ObjectStore};
use std::sync::Arc;

/// Segment IDs use a byte count followed by the shortest big-endian payload.
/// This gives each ID one sortable, prefix-free encoding. Zero costs one byte.
/// A namespace always uses the next eight bytes.
pub(crate) const ROUTING: &str = "slatedb.namespace.v2";

pub(crate) struct Routing;

fn segment_len(bytes: &[u8]) -> Option<usize> {
    let width = *bytes.first()? as usize;
    if width > 8 || bytes.len() <= width || (width != 0 && bytes[1] == 0) {
        return None;
    }
    Some(width + 1)
}

pub(crate) fn namespace_of(key: &[u8]) -> Option<u64> {
    let start = segment_len(key)?;
    Some(u64::from_be_bytes(*key[start..].first_chunk()?))
}

impl PrefixExtractor for Routing {
    fn name(&self) -> &str {
        ROUTING
    }

    fn prefix_len(&self, target: &PrefixTarget) -> Option<usize> {
        match target {
            PrefixTarget::Point(key) => segment_len(key).filter(|n| key.len() >= n + 8),
            PrefixTarget::Prefix(prefix) => segment_len(prefix),
        }
    }
}

pub(crate) fn check_custom_extractor(extractor: Option<&dyn PrefixExtractor>) -> Result<(), Error> {
    if extractor.is_some_and(|e| e.name().starts_with("slatedb.namespace.")) {
        return Err(Error::invalid("reserved cell layout name".into()));
    }
    Ok(())
}

/// The trusted owner of a writer or a reader. Only this handle can issue namespace handles.
pub struct Cell<T = Db> {
    inner: T,
}

impl<T> Cell<T> {
    pub(crate) fn new(inner: T) -> Self {
        Self { inner }
    }

    /// Issue a handle for an authorized ID. Each handle starts in segment zero.
    pub fn namespace(&self, id: u64) -> Namespace<&T> {
        Scoped {
            id: NamespacePrefix::new(id),
            inner: &self.inner,
        }
    }

    /// Issue a handle for namespace zero.
    pub fn main(&self) -> Namespace<&T> {
        self.namespace(0)
    }

    /// Bypass all namespace bounds for administration or migration.
    /// Raw writes must preserve the key layout. Never give this handle to application code.
    pub fn dangerously_get_raw_db_handle(&self) -> &T {
        &self.inner
    }
}

impl Cell {
    /// Open a cell. Use the writer builder for custom settings.
    pub async fn open(path: impl Into<Path>, store: Arc<dyn ObjectStore>) -> Result<Self, Error> {
        Db::builder(path, store).build_cell().await
    }

    /// Flush the shared database with the configured durability policy.
    pub async fn flush(&self) -> Result<(), Error> {
        self.inner.flush().await
    }

    pub async fn close(&self) -> Result<(), Error> {
        self.inner.close().await
    }
}

impl Cell<DbReader> {
    pub async fn close(&self) -> Result<(), Error> {
        self.inner.close().await
    }
}

/// A namespace handle never exposes the physical key prefix.
pub type Namespace<T> = Scoped<T, NamespacePrefix>;

/// A scan over relative keys in one namespace and one segment.
pub type NamespaceScan = TenantScan<NamespacePrefix>;

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct NamespacePrefix {
    // Build the segment backwards. Switching segments leaves the namespace in place.
    bytes: [u8; 17],
    start: u8,
}

impl NamespacePrefix {
    fn new(namespace: u64) -> Self {
        let mut bytes = [0; 17];
        bytes[9..].copy_from_slice(&namespace.to_be_bytes());
        Self { bytes, start: 8 }
    }

    pub(crate) fn from_segment(
        segment: &[u8],
        namespace: u64,
    ) -> Result<Self, crate::error::SlateDBError> {
        if segment_len(segment) != Some(segment.len()) {
            return Err(crate::error::SlateDBError::InvalidDBState);
        }
        let mut prefix = Self::new(namespace);
        let start = 9 - segment.len();
        prefix.bytes[start..9].copy_from_slice(segment);
        prefix.start = start as u8;
        Ok(prefix)
    }

    fn select(&mut self, segment: u64) {
        let start = (segment.leading_zeros() / 8) as usize;
        self.bytes[1..9].copy_from_slice(&segment.to_be_bytes());
        self.bytes[start] = (8 - start) as u8;
        self.start = start as u8;
    }
}

impl AsRef<[u8]> for NamespacePrefix {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[self.start as usize..]
    }
}

impl<T> Namespace<T> {
    pub fn namespace_id(&self) -> u64 {
        u64::from_be_bytes(self.id.bytes[9..].try_into().unwrap())
    }

    /// Select a segment. Snapshots and transactions keep their original sequence and pin.
    pub fn segment(mut self, segment: u64) -> Self {
        self.select_segment(segment);
        self
    }

    /// Switch segments on a transaction or snapshot without cloning the handle.
    pub fn select_segment(&mut self, segment: u64) {
        self.id.select(segment)
    }
}

impl<'a> Namespace<&'a Db> {
    /// Start an atomic batch bound to this database and namespace.
    pub fn batch(&self) -> NamespaceBatch<'a> {
        NamespaceBatch {
            db: self.inner,
            id: self.id,
            batch: WriteBatch::new(),
        }
    }
}

/// All writes use the originating namespace. Discard the batch on a construction error.
pub struct NamespaceBatch<'a> {
    db: &'a Db,
    id: NamespacePrefix,
    batch: WriteBatch,
}

impl NamespaceBatch<'_> {
    pub fn select_segment(&mut self, segment: u64) {
        self.id.select(segment)
    }

    fn writes(&mut self) -> Namespace<&mut WriteBatch> {
        Scoped {
            id: self.id,
            inner: &mut self.batch,
        }
    }

    pub fn put(&mut self, key: &[u8], value: Bytes) -> Result<(), Error> {
        self.writes().put(key, value)
    }

    pub fn put_with_options(
        &mut self,
        key: &[u8],
        value: Bytes,
        options: &PutOptions,
    ) -> Result<(), Error> {
        self.writes().put_with_options(key, value, options)
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), Error> {
        self.writes().delete(key)
    }

    /// Await the returned write handle for durability.
    pub async fn commit(self) -> Result<WriteHandle, Error> {
        self.db.write(self.batch).await
    }
}

#[cfg(test)]
mod tests;
