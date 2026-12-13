//! A database shares one WAL, memtable, cache and compactor across namespaces.
//!
//! The database owner authorizes namespace IDs. Pass a namespace handle to application code.
//! The handle can select a segment but cannot change namespaces or access physical keys.
//! Namespace zero follows the same rules as all other namespaces.
//!
//! ```no_run
//! # async fn example(db: &slatedb::Db) -> Result<(), slatedb::Error> {
//! use slatedb::bytes::Bytes;
//! let volume = db.namespace(42);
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
//! # fn example(db: &slatedb::Db) {
//! db.main().dangerously_get_raw_db_handle();
//! # }
//! ```
//!
//! ```compile_fail,E0599
//! # fn example(db: &slatedb::Db) {
//! db.main().namespace(42);
//! # }
//! ```
//!
//! Only the owner can bypass namespace boundaries.
//!
//! ```compile_fail,E0599
//! # fn example(db: &slatedb::Db) {
//! db.get(b"unscoped");
//! # }
//! ```
//!
//! [Db] and [DbReader] use namespace routing. [RawDb] supports legacy databases.
//! Every namespace starts in segment zero. Select another segment only when needed.

use crate::config::PutOptions;
use crate::tenant::{Scoped, TenantScan};
use crate::{Error, PrefixExtractor, PrefixTarget, RawDb, RawDbReader, WriteBatch, WriteHandle};
use bytes::Bytes;
use object_store::{path::Path, ObjectStore};
use std::sync::Arc;

/// The manifest identifies the key layout before readers or writers replay the WAL.
pub(crate) const ROUTING: &str = "slatedb.namespace.v3";
const SEGMENT_LEN: usize = 8;
const PREFIX_LEN: usize = SEGMENT_LEN + 8;

pub(crate) struct Routing;

pub(crate) fn namespace_of(key: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(*key.get(SEGMENT_LEN..)?.first_chunk()?))
}

impl PrefixExtractor for Routing {
    fn name(&self) -> &str {
        ROUTING
    }

    fn prefix_len(&self, target: &PrefixTarget) -> Option<usize> {
        match target {
            PrefixTarget::Point(key) => (key.len() >= PREFIX_LEN).then_some(SEGMENT_LEN),
            PrefixTarget::Prefix(prefix) => (prefix.len() >= SEGMENT_LEN).then_some(SEGMENT_LEN),
        }
    }
}

pub(crate) fn check_custom_extractor(extractor: Option<&dyn PrefixExtractor>) -> Result<(), Error> {
    if extractor.is_some_and(|e| e.name().starts_with("slatedb.namespace.")) {
        return Err(Error::invalid("reserved namespace layout name".into()));
    }
    Ok(())
}

/// A database writer. Give applications a [Namespace] for their authorized ID.
/// Use [RawDb] to open a legacy database or choose a custom segment extractor.
#[derive(Clone)]
pub struct Db {
    pub(crate) inner: RawDb,
}

/// A read-only database with the same namespace boundaries as [Db].
pub struct DbReader {
    pub(crate) inner: RawDbReader,
}

macro_rules! namespace_owner {
    ($owner:ty, $raw:ty, $builder:ident) => {
        impl $owner {
            /// Configure a database that uses the fixed segment and namespace layout.
            pub fn builder<P: Into<Path>>(
                path: P,
                store: Arc<dyn ObjectStore>,
            ) -> crate::$builder<P> {
                crate::$builder::new(path, store)
            }

            /// Issue a handle for an authorized ID. Each handle starts in segment zero.
            pub fn namespace(&self, id: u64) -> Namespace<&$raw> {
                Scoped {
                    id: NamespacePrefix::new(id),
                    inner: &self.inner,
                }
            }

            /// Issue a handle for namespace zero.
            pub fn main(&self) -> Namespace<&$raw> {
                self.namespace(0)
            }

            /// Bypass all namespace bounds for administration or migration.
            /// Raw writes must preserve the key layout. Never give this handle to application code.
            pub fn dangerously_get_raw_db_handle(&self) -> &$raw {
                &self.inner
            }

            /// Close this database.
            pub async fn close(&self) -> Result<(), Error> {
                self.inner.close().await
            }
        }
    };
}

namespace_owner!(Db, RawDb, DbBuilder);
namespace_owner!(DbReader, RawDbReader, DbReaderBuilder);

impl Db {
    /// Open a database with namespace routing. Use [Self::builder] to configure the writer.
    pub async fn open(path: impl Into<Path>, store: Arc<dyn ObjectStore>) -> Result<Self, Error> {
        Self::builder(path, store).build().await
    }

    /// Flush all namespaces with the configured durability policy.
    pub async fn flush(&self) -> Result<(), Error> {
        self.inner.flush().await
    }
}

impl DbReader {
    /// Open a reader on the live database or a checkpoint.
    pub async fn open(
        path: impl Into<Path>,
        store: Arc<dyn ObjectStore>,
        mode: crate::DbReaderMode,
        options: crate::config::DbReaderOptions,
    ) -> Result<Self, Error> {
        Self::builder(path, store)
            .with_reader_mode(mode)
            .with_options(options)
            .build()
            .await
    }
}

/// A namespace handle never exposes the physical key prefix.
pub type Namespace<T> = Scoped<T, NamespacePrefix>;

/// A scan over relative keys in one namespace and one segment.
pub type NamespaceScan = TenantScan<NamespacePrefix>;

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct NamespacePrefix {
    // Two big-endian u64s preserve numeric order in byte comparisons.
    bytes: [u8; PREFIX_LEN],
}

impl NamespacePrefix {
    fn new(namespace: u64) -> Self {
        let mut bytes = [0; PREFIX_LEN];
        bytes[SEGMENT_LEN..].copy_from_slice(&namespace.to_be_bytes());
        Self { bytes }
    }

    pub(crate) fn from_segment(
        segment: &[u8],
        namespace: u64,
    ) -> Result<Self, crate::error::SlateDBError> {
        if segment.len() != SEGMENT_LEN {
            return Err(crate::error::SlateDBError::InvalidDBState);
        }
        let mut prefix = Self::new(namespace);
        prefix.bytes[..SEGMENT_LEN].copy_from_slice(segment);
        Ok(prefix)
    }

    fn select(&mut self, segment: u64) {
        self.bytes[..SEGMENT_LEN].copy_from_slice(&segment.to_be_bytes());
    }
}

impl AsRef<[u8]> for NamespacePrefix {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl<T> Namespace<T> {
    pub fn namespace_id(&self) -> u64 {
        namespace_of(self.id.as_ref()).expect("namespace prefix")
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

impl<'a> Namespace<&'a RawDb> {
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
    db: &'a RawDb,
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
