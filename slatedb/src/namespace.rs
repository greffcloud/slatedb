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
//! Use [crate::DbBuilder::build_cell] or [crate::DbReaderBuilder::build_cell] to choose the
//! layout. The manifest records this choice. A different layout requires a separate database.

use crate::config::PutOptions;
use crate::tenant::{Scoped, TenantScan};
use crate::{Db, DbReader, Error, PrefixExtractor, PrefixTarget, WriteBatch, WriteHandle};
use bytes::Bytes;
use object_store::{path::Path, ObjectStore};
use std::sync::Arc;

/// Each ID occupies eight bytes in big-endian order. Applications supply only the final key.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum NamespaceLayout {
    /// One tree. Keys contain the namespace ID and the application key.
    #[default]
    Single,
    /// Each segment has its own tree. Keys also start with the segment ID.
    /// SlateDB publishes all pending rows before a checkpoint. Spill requires `Single`.
    Segmented,
}

// Reserve two extractor names in the manifest. Single needs a format guard but no runtime
// extractor. Readers and writers check the guard before WAL replay.
pub(crate) const SINGLE: &str = "slatedb.namespace.single.v1";
const SEGMENTED: &str = "slatedb.namespace.segmented.v1";

pub(crate) struct Routing(pub(crate) NamespaceLayout);

impl PrefixExtractor for Routing {
    fn name(&self) -> &str {
        match self.0 {
            NamespaceLayout::Single => SINGLE,
            NamespaceLayout::Segmented => SEGMENTED,
        }
    }

    fn prefix_len(&self, target: &PrefixTarget) -> Option<usize> {
        if self.0 == NamespaceLayout::Single {
            return None;
        }
        match target {
            PrefixTarget::Point(key) => (key.len() >= 16).then_some(8),
            PrefixTarget::Prefix(prefix) => (prefix.len() >= 8).then_some(8),
        }
    }
}

pub(crate) fn check_custom_extractor(extractor: Option<&dyn PrefixExtractor>) -> Result<(), Error> {
    if matches!(extractor.map(|e| e.name()), Some(SINGLE | SEGMENTED)) {
        return Err(Error::invalid("reserved cell layout name".into()));
    }
    Ok(())
}

pub(crate) fn runtime_extractor(
    extractor: Option<Arc<dyn PrefixExtractor>>,
) -> Option<Arc<dyn PrefixExtractor>> {
    extractor.filter(|e| e.name() != SINGLE)
}

/// The trusted owner of a writer or a reader. Only this handle can issue namespace handles.
pub struct Cell<T = Db> {
    inner: T,
    layout: NamespaceLayout,
}

impl<T> Cell<T> {
    pub(crate) fn new(inner: T, layout: NamespaceLayout) -> Self {
        Self { inner, layout }
    }

    /// Issue a handle for an authorized ID. Each handle starts in segment zero.
    pub fn namespace(&self, id: u64) -> Namespace<&T> {
        Scoped {
            id: NamespacePrefix::new(self.layout, id),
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
    /// Open a single tree. Use the writer builder for custom settings or explicit segments.
    pub async fn open(path: impl Into<Path>, store: Arc<dyn ObjectStore>) -> Result<Self, Error> {
        Db::builder(path, store)
            .build_cell(NamespaceLayout::Single)
            .await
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
    bytes: [u8; 16],
    layout: NamespaceLayout,
}

impl NamespacePrefix {
    fn new(layout: NamespaceLayout, namespace: u64) -> Self {
        let mut bytes = [0; 16];
        bytes[8..].copy_from_slice(&namespace.to_be_bytes());
        Self { bytes, layout }
    }

    pub(crate) fn segmented(segment: u64, namespace: u64) -> Self {
        let mut id = Self::new(NamespaceLayout::Segmented, namespace);
        id.bytes[..8].copy_from_slice(&segment.to_be_bytes());
        id
    }

    fn select(&mut self, segment: u64) -> Result<(), Error> {
        if self.layout == NamespaceLayout::Single && segment != 0 {
            return Err(Error::invalid(
                "explicit segments require a segmented cell".into(),
            ));
        }
        self.bytes[..8].copy_from_slice(&segment.to_be_bytes());
        Ok(())
    }
}

impl AsRef<[u8]> for NamespacePrefix {
    fn as_ref(&self) -> &[u8] {
        match self.layout {
            NamespaceLayout::Single => &self.bytes[8..],
            NamespaceLayout::Segmented => &self.bytes,
        }
    }
}

impl<T> Namespace<T> {
    pub fn namespace_id(&self) -> u64 {
        u64::from_be_bytes(self.id.bytes[8..].try_into().unwrap())
    }

    /// Select a segment. Snapshots and transactions keep their original sequence and pin.
    pub fn segment(mut self, segment: u64) -> Result<Self, Error> {
        self.select_segment(segment)?;
        Ok(self)
    }

    /// Switch segments on a transaction or snapshot without cloning the handle.
    pub fn select_segment(&mut self, segment: u64) -> Result<(), Error> {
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
    pub fn select_segment(&mut self, segment: u64) -> Result<(), Error> {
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
