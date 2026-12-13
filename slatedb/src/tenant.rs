//! Tenant keys in one database share the WAL, memtable, cache and compactor.
//!
//! The physical key contains a 32-byte tenant ID followed by a relative key.
//! Only trusted code should hold the raw database. Authorize the ID before opening a handle.
//! A snapshot or transaction pins versions in this tenant. Its scans hold the pin until drop.
//! A checkpoint can keep entire shared files. Keep its ID until you delete or expire it.
//!
//! ```no_run
//! # async fn example(db: &slatedb::RawDb, id: slatedb::TenantId) -> Result<(), slatedb::Error> {
//! use slatedb::{bytes::Bytes, IsolationLevel};
//! let volume = db.tenant(id);
//! let tx = volume.begin(IsolationLevel::Snapshot)?;
//! tx.put(b"page", Bytes::from_static(b"contents"))?;
//! if let Some(write) = tx.commit().await? {
//!     write.await_durable().await?;
//! }
//! let snapshot = volume.snapshot()?;
//! assert_eq!(snapshot.get(b"page").await?.unwrap(), b"contents".as_slice());
//! # Ok(())
//! # }
//! ```

use crate::bytes_range::BytesRange;
use crate::config::{PutOptions, ReadOptions, ScanOptions, WriteOptions};
use crate::snapshot_manager::Scope;
use crate::DbReaderSnapshot;
use crate::{
    ByteRangeBounds, CheckpointCreateResult, DbIterator, DbSnapshot, DbTransaction, Error,
    IsolationLevel, KeyValue, RawDb as Db, RawDbReader as DbReader, WriteBatch, WriteHandle,
    WriteRecompute,
};
use bytes::Bytes;
use smallvec::SmallVec;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

/// A fixed width prevents one tenant's prefix from containing another.
pub type TenantId = [u8; 32];

/// The original 32-byte tenant layout for databases that also allow unscoped keys.
pub type Tenant<T> = Scoped<T, TenantId>;

/// Shared operations on a namespace or a legacy tenant. Keys are relative to the handle.
/// Only trusted code should have access to the raw database.
#[derive(Clone, Copy)]
pub struct Scoped<T, P> {
    pub(crate) id: P,
    pub(crate) inner: T,
}

impl Db {
    /// Open a range in the shared database. This creates no persistent state.
    pub fn tenant(&self, id: TenantId) -> Tenant<&Self> {
        Scoped { id, inner: self }
    }
}

impl DbReader {
    /// Limit reads from a live reader or a checkpoint to this tenant.
    pub fn tenant(&self, id: TenantId) -> Tenant<&Self> {
        Scoped { id, inner: self }
    }
}

fn key(id: &[u8], suffix: &[u8]) -> SmallVec<[u8; 64]> {
    let mut bytes = SmallVec::with_capacity(id.len() + suffix.len());
    bytes.extend_from_slice(id);
    bytes.extend_from_slice(suffix);
    bytes
}

// Validate before allocating the physical key. The raw batch API asserts these limits.
fn check_size(width: usize, suffix: usize, value: usize) -> Result<(), Error> {
    if suffix > u32::MAX as usize - width || value > u32::MAX as usize {
        return Err(Error::invalid(
            "tenant key or value exceeds the database size limit".into(),
        ));
    }
    Ok(())
}

fn owned(id: &[u8], suffix: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(id.len() + suffix.len());
    bytes.extend_from_slice(id);
    bytes.extend_from_slice(suffix);
    bytes.into()
}

/// A scan keeps its snapshot alive and returns only relative keys.
pub struct TenantScan<P = TenantId> {
    id: P,
    rows: DbIterator,
}

fn relative(id: &[u8], mut row: KeyValue) -> Result<KeyValue, Error> {
    if !row.key.starts_with(id) {
        return Err(Error::invalid("row outside tenant range".into()));
    }
    row.key = row.key.slice(id.len()..);
    Ok(row)
}

impl<P: AsRef<[u8]>> TenantScan<P> {
    /// Seek inside this scan, using a tenant-relative key.
    pub async fn seek(&mut self, suffix: impl AsRef<[u8]>) -> Result<(), Error> {
        self.rows.seek(key(self.id.as_ref(), suffix.as_ref())).await
    }

    /// Read the next row in the configured order.
    pub async fn next(&mut self) -> Result<Option<KeyValue>, Error> {
        self.rows
            .next()
            .await?
            .map(|row| relative(self.id.as_ref(), row))
            .transpose()
    }
}

// Call the inherent methods directly. DbReadOps boxes a future for each point read.
macro_rules! reads {
    ($source:ty) => {
        impl<P: Copy + AsRef<[u8]>> Scoped<$source, P> {
            /// Look up a relative key. An empty key addresses the prefix itself.
            pub async fn get(&self, suffix: impl AsRef<[u8]>) -> Result<Option<Bytes>, Error> {
                self.inner.get(key(self.id.as_ref(), suffix.as_ref())).await
            }

            /// Read a value with explicit durability and cache options.
            pub async fn get_with_options(
                &self,
                suffix: impl AsRef<[u8]>,
                options: &ReadOptions,
            ) -> Result<Option<Bytes>, Error> {
                self.inner
                    .get_with_options(key(self.id.as_ref(), suffix.as_ref()), options)
                    .await
            }

            /// Read a row and its sequence. The returned key has no tenant prefix.
            pub async fn get_key_value(
                &self,
                suffix: impl AsRef<[u8]>,
            ) -> Result<Option<KeyValue>, Error> {
                self.inner
                    .get_key_value(key(self.id.as_ref(), suffix.as_ref()))
                    .await?
                    .map(|row| relative(self.id.as_ref(), row))
                    .transpose()
            }

            /// Read a row and its sequence with explicit options. The returned key has no
            /// tenant prefix.
            pub async fn get_key_value_with_options(
                &self,
                suffix: impl AsRef<[u8]>,
                options: &ReadOptions,
            ) -> Result<Option<KeyValue>, Error> {
                self.inner
                    .get_key_value_with_options(key(self.id.as_ref(), suffix.as_ref()), options)
                    .await?
                    .map(|row| relative(self.id.as_ref(), row))
                    .transpose()
            }

            /// Scan relative bounds. The iterator returns relative keys.
            pub async fn scan(
                &self,
                range: impl ByteRangeBounds + Send,
            ) -> Result<TenantScan<P>, Error> {
                self.scan_with_options(range, &ScanOptions::default()).await
            }

            /// Both bounds are relative. An open end stops at the tenant boundary.
            pub async fn scan_with_options(
                &self,
                range: impl ByteRangeBounds + Send,
                options: &ScanOptions,
            ) -> Result<TenantScan<P>, Error> {
                let rows = self
                    .inner
                    .scan_prefix_with_options(self.id.as_ref(), range, options)
                    .await?;
                Ok(TenantScan { id: self.id, rows })
            }
        }
    };
}
reads!(&Db);
reads!(&DbReader);
reads!(Arc<DbSnapshot>);
reads!(DbTransaction);
reads!(Arc<DbReaderSnapshot>);

impl<P: Copy + AsRef<[u8]>> Scoped<&DbReader, P> {
    /// Capture the reader's current state and keep the reader lease alive.
    pub async fn snapshot(&self) -> Result<Scoped<Arc<DbReaderSnapshot>, P>, Error> {
        Ok(Scoped {
            id: self.id,
            inner: self.inner.snapshot().await?,
        })
    }
}

impl<P: Copy + AsRef<[u8]>> Scoped<Arc<DbReaderSnapshot>, P> {
    pub fn seq(&self) -> u64 {
        self.inner.seq()
    }
}

impl<P: Copy + AsRef<[u8]>> Scoped<Arc<DbSnapshot>, P> {
    pub fn seq(&self) -> u64 {
        self.inner.seq()
    }

    /// Derive a later read without widening the original retention pin.
    pub fn at_seq(&self, seq: u64) -> Result<Self, Error> {
        Ok(Self {
            id: self.id,
            inner: self
                .inner
                .tenant_at_seq(Scope::from_prefix(self.id.as_ref()), seq)?,
        })
    }
}

/// A read-only manifest for a caller that retains the underlying files itself.
/// It has one embedded checkpoint. The source database does not register or retain it.
pub struct PublishedView {
    manifest: crate::VersionedManifest,
    checkpoint: CheckpointCreateResult,
}

impl PublishedView {
    /// Use the file inventory to acquire independent holds before offering this view.
    pub fn manifest(&self) -> &crate::VersionedManifest {
        &self.manifest
    }

    /// The ID and manifest version in the exported store.
    pub fn checkpoint(&self) -> &CheckpointCreateResult {
        &self.checkpoint
    }

    /// Serve the manifest under a separate root via a checkpoint reader. SSTs keep
    /// their original paths. Never use this manifest to open a writer or to clone a DB.
    pub fn encode(&self) -> Bytes {
        use slatedb_txn_obj::ObjectCodec;
        crate::flatbuffer_types::FlatBufferManifestCodec {}.encode(&self.manifest.manifest)
    }
}

impl Tenant<&Db> {
    /// Export a half-open range of relative keys from the current published tables.
    /// Fail if those tables do not yet cover `through_seq`. A newer commit can be present.
    /// This does no I/O. The caller must fence or recheck concurrent writes and acquire
    /// the referenced files before GC removes them. Retry from a fresh view on a lost race.
    /// Use [Self::checkpoint] when SlateDB must retain the files for you.
    pub fn published_view(
        &self,
        keys: std::ops::Range<impl AsRef<[u8]>>,
        through_seq: u64,
    ) -> Result<PublishedView, Error> {
        use crate::bytes_range::BytesRange;
        use crate::utils::IdGenerator;
        let db = self.inner;
        db.inner.check_closed()?;
        let start = keys.start.as_ref();
        let end = keys.end.as_ref();
        if start >= end {
            return Err(Error::invalid("empty export range".into()));
        }
        let range = BytesRange::from_prefix_and_subrange(&self.id, start..end);
        let source = db.manifest();
        if source.last_l0_seq() < through_seq || !source.initialized() {
            return Err(Error::invalid(
                "published tables do not cover the requested sequence".into(),
            ));
        }
        if !source.external_dbs().is_empty() {
            return Err(Error::invalid(
                "export requires locally owned tables".into(),
            ));
        }
        let mut view = db.project_tables(&source.manifest, range)?;
        let id = db.inner.rand.rng().gen_uuid();
        let manifest_id = source.id();
        // Readers can mount the manifest anywhere. Its one checkpoint is local
        // to the export and has no corresponding retention pin on the writer.
        view.external_dbs.push(crate::manifest::ExternalDb {
            path: db.inner.checkpoint_manifests.source_path()?.to_string(),
            source_checkpoint_id: id,
            final_checkpoint_id: None,
            sst_ids: view.owned_ssts(),
        });
        view.core.recent_snapshot_min_seq = view.core.last_l0_seq;
        view.core.checkpoints.push(crate::Checkpoint {
            id,
            manifest_id,
            create_time: db.inner.system_clock.now(),
            expire_time: None,
            name: None,
        });
        Ok(PublishedView {
            manifest: crate::VersionedManifest::from_manifest(manifest_id, view),
            checkpoint: CheckpointCreateResult { id, manifest_id },
        })
    }
}

impl<P: Copy + AsRef<[u8]>> Scoped<&Db, P> {
    /// Write one value. Await the returned handle for durability.
    pub async fn put(&self, suffix: &[u8], value: Bytes) -> Result<WriteHandle, Error> {
        self.put_with_options(suffix, value, &PutOptions::default())
            .await
    }

    /// Set expiry without assigning a database-wide sequence.
    pub async fn put_with_options(
        &self,
        suffix: &[u8],
        value: Bytes,
        options: &PutOptions,
    ) -> Result<WriteHandle, Error> {
        check_size(self.id.as_ref().len(), suffix.len(), value.len())?;
        self.inner
            .put_bytes_with_options(
                owned(self.id.as_ref(), suffix),
                value,
                options,
                &Default::default(),
            )
            .await
    }

    pub async fn delete(&self, suffix: &[u8]) -> Result<WriteHandle, Error> {
        check_size(self.id.as_ref().len(), suffix.len(), 0)?;
        self.inner.delete(key(self.id.as_ref(), suffix)).await
    }

    /// Pin a sequence for this scope. One namespace pin covers all segments.
    pub fn snapshot(&self) -> Result<Scoped<Arc<DbSnapshot>, P>, Error> {
        self.inner.inner.check_closed()?;
        Ok(Scoped {
            id: self.id,
            inner: DbSnapshot::for_tenant(
                self.inner.inner.clone(),
                Scope::from_prefix(self.id.as_ref()),
                None,
            ),
        })
    }

    async fn save(
        &self,
        lifetime: Option<Duration>,
        retry: Option<Uuid>,
    ) -> Result<CheckpointCreateResult, Error> {
        if let Scope::Namespace(id) = Scope::from_prefix(self.id.as_ref()) {
            return self.inner.segmented_checkpoint(id, lifetime, retry).await;
        }
        self.inner
            .prefix_checkpoint(self.id.as_ref(), lifetime, retry, true)
            .await
    }

    /// Save the entire namespace across all segments at one sequence.
    /// With a WAL, the database publishes only this namespace's pending rows.
    pub async fn checkpoint(
        &self,
        lifetime: Option<Duration>,
    ) -> Result<CheckpointCreateResult, Error> {
        self.save(lifetime, None).await
    }

    /// Return the stable checkpoint ID for a caller-supplied operation token.
    pub fn checkpoint_id(&self, token: Uuid) -> Uuid {
        let mut hash = match Scope::from_prefix(self.id.as_ref()) {
            Scope::Tenant(id) => {
                let mut hash = blake3::Hasher::new_derive_key("slatedb tenant checkpoint v1");
                hash.update(&id);
                hash
            }
            Scope::Namespace(id) => {
                let mut hash = blake3::Hasher::new_derive_key("slatedb namespace checkpoint v1");
                hash.update(&id.to_be_bytes());
                hash
            }
        };
        hash.update(token.as_bytes());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&hash.finalize().as_bytes()[..16]);
        uuid::Builder::from_custom_bytes(bytes).into_uuid()
    }

    /// Persist the token before the first attempt. Retry with the same token after a timeout.
    /// The first successful publication sets the sequence and lifetime. Never reuse a token
    /// after deletion or expiry. The database stores no record of deleted checkpoints.
    pub async fn checkpoint_with_token(
        &self,
        token: Uuid,
        lifetime: Option<Duration>,
    ) -> Result<CheckpointCreateResult, Error> {
        self.save(lifetime, Some(self.checkpoint_id(token))).await
    }

    /// Register one read boundary. Conflict detection uses the full physical keys.
    pub fn begin(&self, isolation: IsolationLevel) -> Result<Scoped<DbTransaction, P>, Error> {
        Ok(Scoped {
            id: self.id,
            inner: {
                let db = &self.inner.inner;
                db.check_closed()?;
                DbTransaction::new_scoped(
                    db.clone(),
                    db.txn_manager.clone(),
                    isolation,
                    Some(Scope::from_prefix(self.id.as_ref())),
                )
            },
        })
    }
}

impl WriteBatch {
    /// Add relative keys to a batch. The batch owner can combine tenants atomically.
    pub fn tenant(&mut self, id: TenantId) -> Tenant<&mut Self> {
        Scoped { id, inner: self }
    }
}

impl<P: Copy + AsRef<[u8]>> Scoped<&mut WriteBatch, P> {
    /// Add a value. Discard the batch on any error during construction.
    pub fn put(&mut self, suffix: &[u8], value: Bytes) -> Result<(), Error> {
        self.put_with_options(suffix, value, &PutOptions::default())
    }

    pub fn put_with_options(
        &mut self,
        suffix: &[u8],
        value: Bytes,
        options: &PutOptions,
    ) -> Result<(), Error> {
        check_size(self.id.as_ref().len(), suffix.len(), value.len())?;
        self.inner
            .put_bytes_with_options(owned(self.id.as_ref(), suffix), value, options);
        Ok(())
    }

    pub fn delete(&mut self, suffix: &[u8]) -> Result<(), Error> {
        check_size(self.id.as_ref().len(), suffix.len(), 0)?;
        self.inner.delete(key(self.id.as_ref(), suffix));
        Ok(())
    }
}

impl<P: Copy + AsRef<[u8]>> Scoped<DbTransaction, P> {
    /// The database sequence at the start of the transaction.
    pub fn seq(&self) -> u64 {
        self.inner.seqnum()
    }

    /// The unique ID of the underlying transaction.
    pub fn id(&self) -> Uuid {
        self.inner.id()
    }

    /// Mark relative keys as read for conflict detection at any isolation level.
    pub fn mark_read<K, I>(&self, keys: I) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
        I: IntoIterator<Item = K>,
    {
        let id = self.id.as_ref();
        self.inner
            .mark_read(keys.into_iter().map(|k| key(id, k.as_ref())))
    }

    /// Mark relative keys as read in the conflict domains of `mask` only.
    pub fn mark_read_masked<K, I>(&self, keys: I, mask: u64) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
        I: IntoIterator<Item = K>,
    {
        let id = self.id.as_ref();
        self.inner
            .mark_read_masked(keys.into_iter().map(|k| key(id, k.as_ref())), mask)
    }

    /// Mark relative bounds as read. An open end stops at the scope boundary, as in
    /// [Self::scan]: the marked range never covers keys outside this prefix.
    pub fn mark_read_range(&self, range: impl ByteRangeBounds) -> Result<(), Error> {
        self.mark_read_range_masked(range, crate::transaction_manager::ALL_CONFLICT_DOMAINS)
    }

    /// Mark relative bounds as read in the conflict domains of `mask` only. An empty
    /// range or a mask of 0 marks nothing.
    pub fn mark_read_range_masked(
        &self,
        range: impl ByteRangeBounds,
        mask: u64,
    ) -> Result<(), Error> {
        match BytesRange::try_from_prefix_and_subrange(self.id.as_ref(), range) {
            Some(range) => self.inner.mark_read_range_masked(range, mask),
            None => Ok(()),
        }
    }

    /// Set the conflict domains that this transaction's write of a relative key changes.
    pub fn set_write_mask(&self, suffix: impl AsRef<[u8]>, mask: u64) -> Result<(), Error> {
        self.inner
            .set_write_mask(key(self.id.as_ref(), suffix.as_ref()), mask)
    }

    /// Validate the write of a relative key only against commits after `seq`.
    pub fn validate_write_since(&self, suffix: impl AsRef<[u8]>, seq: u64) -> Result<(), Error> {
        self.inner
            .validate_write_since(key(self.id.as_ref(), suffix.as_ref()), seq)
    }

    /// Recompute the write of a relative key at commit. `recompute` receives only the
    /// newest committed value, never a physical key.
    pub fn set_write_recompute(
        &self,
        suffix: impl AsRef<[u8]>,
        recompute: WriteRecompute,
    ) -> Result<(), Error> {
        self.inner
            .set_write_recompute(key(self.id.as_ref(), suffix.as_ref()), recompute)
    }

    /// Exclude written relative keys from conflict detection.
    pub fn unmark_write<K, I>(&self, keys: I) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
        I: IntoIterator<Item = K>,
    {
        let id = self.id.as_ref();
        self.inner
            .unmark_write(keys.into_iter().map(|k| key(id, k.as_ref())))
    }

    /// Buffer a write without copying the value.
    pub fn put_bytes(&self, suffix: &[u8], value: Bytes) -> Result<(), Error> {
        self.put_with_options(suffix, value, &PutOptions::default())
    }

    /// Buffer a write with options without copying the value.
    pub fn put_bytes_with_options(
        &self,
        suffix: &[u8],
        value: Bytes,
        options: &PutOptions,
    ) -> Result<(), Error> {
        self.put_with_options(suffix, value, options)
    }

    pub fn put_with_options(
        &self,
        suffix: &[u8],
        value: Bytes,
        options: &PutOptions,
    ) -> Result<(), Error> {
        check_size(self.id.as_ref().len(), suffix.len(), value.len())?;
        self.inner
            .put_bytes_with_options(owned(self.id.as_ref(), suffix), value, options)
    }

    pub fn put(&self, suffix: &[u8], value: Bytes) -> Result<(), Error> {
        self.put_with_options(suffix, value, &PutOptions::default())
    }

    pub fn delete(&self, suffix: &[u8]) -> Result<(), Error> {
        check_size(self.id.as_ref().len(), suffix.len(), 0)?;
        self.inner.delete(key(self.id.as_ref(), suffix))
    }

    /// Commit all writes atomically. Await the returned handle for durability.
    pub async fn commit(self) -> Result<Option<WriteHandle>, Error> {
        self.inner.commit().await
    }

    /// Commit with explicit write options. Await the returned handle for durability.
    pub async fn commit_with_options(
        self,
        options: &WriteOptions,
    ) -> Result<Option<WriteHandle>, Error> {
        self.inner.commit_with_options(options).await
    }

    pub fn rollback(self) {
        self.inner.rollback()
    }
}

#[cfg(test)]
mod tests;
