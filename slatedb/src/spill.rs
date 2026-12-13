//! A local SST replaces a frozen, WAL-durable memtable under pressure.
//! Only remote publication moves the L0 frontier or permits WAL truncation.
mod disk;
mod store;
#[cfg(test)]
mod tests;

use crate::bytes_range::BytesRange;
use crate::db::{Db, DbInner};
use crate::db_state::{SsTableHandle, SsTableView};
use crate::error::SlateDBError;
use crate::iter::{IterationOrder, RowEntryIterator};
use crate::mem_table::{ImmutableMemtable, KVTable};
use crate::oracle::Oracle;
use crate::snapshot_manager::Retention;
use crate::sst_iter::{SstIterator, SstIteratorOptions};
use crate::tablestore::TableStore;
use crate::utils::IdGenerator;
use object_store::PutPayload;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Weak,
};
use std::time::Duration;
use tokio::sync::Notify;

/// Local capacity for unpublished tables. Use the same limits for every writer
/// sharing a directory. The WAL must survive loss of the whole directory.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SpillOptions {
    /// Local filesystem directory shared by databases on this host.
    pub directory: PathBuf,
    /// Maximum total bytes of encoded SSTs, including work in progress.
    pub max_bytes: u64,
    /// Stop allocating when this many bytes remain available on the filesystem.
    pub min_free_disk_bytes: u64,
    /// Bound the number of mappings and the read cost of a long outage.
    pub max_files: usize,
}

impl SpillOptions {
    /// Start with a 1 GiB free-space reserve and at most 256 local SSTs.
    pub fn new(directory: impl Into<PathBuf>, max_bytes: u64) -> Self {
        Self {
            directory: directory.into(),
            max_bytes,
            min_free_disk_bytes: 1 << 30,
            max_files: 256,
        }
    }

    pub(crate) fn validate(&self, s: &crate::Settings) -> Result<(), SlateDBError> {
        let invalid = |msg: &str| SlateDBError::InvalidConfiguration(msg.into());
        if self.directory.as_os_str().is_empty()
            || self.max_files == 0
            || self.max_bytes == 0
            || self.max_bytes < s.l0_sst_size_bytes.max(s.l0_max_sst_size.unwrap_or(0)) as u64
        {
            return Err(invalid(
                "spill requires a directory, a file slot and room for one L0 target",
            ));
        }
        if !DbInner::wal_enabled_in_options(s) {
            return Err(invalid("spill requires a recoverable WAL"));
        }
        Ok(())
    }
}

/// Per-writer spill activity. Counters start at zero on open.
#[derive(Clone, Copy, Debug, Default)]
pub struct SpillStats {
    /// Local write attempts, including failures and races won by remote uploads.
    pub attempts: u64,
    /// Number of tables that replaced an in-memory table.
    pub tables: u64,
    /// Installed tables that reused a complete in-flight upload.
    pub reused: u64,
    /// Encoded bytes installed during this session.
    pub bytes: u64,
    /// Number of local attempts that failed or hit a capacity limit.
    pub failures: u64,
    /// Tables still waiting for remote L0 publication.
    pub pending: usize,
    /// Encoded bytes in the pending tables.
    pub pending_bytes: u64,
}

impl Db {
    /// Return local spill statistics, or None if the writer has no spill directory.
    pub fn spill_stats(&self) -> Option<SpillStats> {
        let s = self.inner.spill.get()?;
        let mut stats = SpillStats {
            attempts: s.attempts.load(Ordering::Relaxed),
            tables: s.tables.load(Ordering::Relaxed),
            reused: s.reused.load(Ordering::Relaxed),
            bytes: s.bytes.load(Ordering::Relaxed),
            failures: s.failures.load(Ordering::Relaxed),
            ..Default::default()
        };
        for imm in &self.inner.state.read().state().imm_memtable {
            if let Some(local) = &imm.table().local {
                stats.pending += 1;
                stats.pending_bytes += local.file.len() as u64;
            }
        }
        Some(stats)
    }
}

/// Only the direct uploader of this frozen table can advance this counter.
/// A retry must pass the previous high water mark to count as progress.
#[derive(Default)]
pub(crate) struct Upload {
    progress: AtomicUsize,
    pending: parking_lot::Mutex<Weak<PutPayload>>,
}

impl Upload {
    pub(crate) fn advance(&self, encoded: &mut usize, bytes: usize) {
        const STEP: usize = 256 << 10;
        let before = *encoded;
        *encoded += bytes;
        if *encoded / STEP != before / STEP {
            self.progress.fetch_max(*encoded, Ordering::Relaxed);
        }
    }

    pub(crate) fn share(&self, payload: &PutPayload) -> Arc<PutPayload> {
        let shared = Arc::new(payload.clone());
        *self.pending.lock() = Arc::downgrade(&shared);
        shared
    }

    // Defer only while this encoder advances. A slow trickle must not block spill forever.
    async fn wait_for_encoder(&self, draining: bool) {
        let mut last = self.progress.load(Ordering::Relaxed);
        if draining && last == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        // A large multipart completion can take longer than the first sample.
        // Give a moving uploader at most four more 50 ms intervals.
        for _ in 0..4 {
            let now = self.progress.load(Ordering::Relaxed);
            if now <= last {
                break;
            }
            last = now;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// At most one encoder per database. No task or timer while the writer is healthy.
pub(crate) struct Controller {
    options: Arc<SpillOptions>,
    db: Weak<DbInner>,
    running: AtomicBool,
    urgent: Notify,
    pub(crate) changes: Notify,
    attempts: AtomicU64,
    tables: AtomicU64,
    reused: AtomicU64,
    bytes: AtomicU64,
    failures: AtomicU64,
}

impl Controller {
    pub(crate) fn attach(db: &Arc<DbInner>, options: SpillOptions) {
        let _ = db.spill.set(Arc::new(Self {
            options: Arc::new(options),
            db: Arc::downgrade(db),
            running: Default::default(),
            urgent: Default::default(),
            changes: Default::default(),
            attempts: Default::default(),
            tables: Default::default(),
            reused: Default::default(),
            bytes: Default::default(),
            failures: Default::default(),
        }));
    }

    pub(crate) fn pressure(self: &Arc<Self>, size: usize, limit: usize) {
        if size < limit / 10 * 7 {
            return;
        }
        let urgent = size >= limit / 10 * 9;
        if self.running.swap(true, Ordering::AcqRel) {
            if urgent {
                self.urgent.notify_waiters();
            }
            return;
        }
        let this = self.clone();
        tokio::spawn(async move {
            // Allow an ordinary healthy upload to finish first.
            if !urgent {
                tokio::select! {
                    _=tokio::time::sleep(Duration::from_millis(20))=>{},
                    _=this.urgent.notified()=>{},
                }
            }
            this.drain().await;
            this.running.store(false, Ordering::Release);
            this.signal();
        });
    }

    fn signal(&self) {
        self.changes.notify_waiters();
    }

    async fn write_local(
        &self,
        db: &DbInner,
        table: Arc<KVTable>,
        last: u64,
        needed: Arc<AtomicU64>,
    ) -> Result<Option<(Arc<Local>, bool)>, SlateDBError> {
        let payload = table.upload.pending.lock().upgrade();
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let opts = self.options.clone();
        if let Some(payload) = payload {
            let local = copy_upload(db, &table, payload, opts, needed).await?;
            return Ok(Some((local, true)));
        }
        let local = encode(db, table, db.flush_retention(last), opts, needed).await?;
        Ok(local.map(|local| (local, false)))
    }

    async fn drain(&self) {
        let mut retry = Duration::from_millis(100);
        // Remember the minimum space this table needs. A retry must reserve
        // that much before it can write any bytes again.
        let mut draining = false;
        let mut previous = Weak::new();
        let mut needed = Arc::new(AtomicU64::new(0));
        loop {
            let Some(db) = self.db.upgrade() else { return };
            if db.check_closed().is_err() {
                return;
            }
            let Some(imm) = candidate(&db, draining) else {
                return;
            };
            let table = imm.table();
            let last = table.last_seq().unwrap_or(u64::MAX);
            if db.oracle.last_remote_persisted_seq() < last {
                // Never evict a version that recovery cannot yet reconstruct.
                let wait = db.status_manager.durability_waiter();
                drop(table);
                drop(imm);
                drop(db);
                if wait(last).await.is_err() {
                    return;
                }
                continue;
            }
            let first = !previous.ptr_eq(&Arc::downgrade(&imm));
            if first {
                previous = Arc::downgrade(&imm);
                needed = Arc::new(AtomicU64::new(0));
                retry = Duration::from_millis(100);
            }
            // Stop waiting or writing local batches as soon as publication wins.
            let result = tokio::select! {
                biased;
                upload = imm.await_uploaded() => match upload {
                    Ok(()) => continue,
                    Err(_) => return,
                },
                result = async {
                    if first {
                        table.upload.wait_for_encoder(draining).await;
                    }
                    self.write_local(&db, table, last, needed.clone()).await
                } => result,
            };
            match result {
                Ok(Some((local, reused))) => {
                    let bytes = local.file.len() as u64;
                    // Publication may have won the race. Check under the same lock
                    // that removes the immutable table from the live reader view.
                    let old = {
                        let guard = db.state.read();
                        if !guard
                            .state()
                            .imm_memtable
                            .iter()
                            .any(|x| Arc::ptr_eq(x, &imm))
                        {
                            continue;
                        }
                        imm.install_local(local)
                    };
                    // Free the skiplist off the runtime workers.
                    let _ = tokio::task::spawn_blocking(move || drop(old)).await;
                    draining = true;
                    if reused {
                        self.reused.fetch_add(1, Ordering::Relaxed);
                    }
                    self.tables.fetch_add(1, Ordering::Relaxed);
                    self.bytes.fetch_add(bytes, Ordering::Relaxed);
                    self.signal();
                    retry = Duration::from_millis(100);
                }
                other => {
                    if let Err(error) = other {
                        self.failures.fetch_add(1, Ordering::Relaxed);
                        log::warn!("retaining frozen table after local spill failed: {error}");
                    }
                    // Disk full, unavailable or no retained rows. Keep the RAM copy.
                    // The normal uploader stays active. Other databases may free space.
                    drop(imm);
                    drop(db);
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(Duration::from_secs(5));
                }
            }
        }
    }
}

fn candidate(db: &DbInner, draining: bool) -> Option<Arc<ImmutableMemtable>> {
    let guard = db.state.read();
    let mut size = db
        .table_store
        .estimate_encoded_size_compacted_from_table(guard.memtable().table());
    let mut oldest = None;
    // The spilled tables form a contiguous suffix, oldest first.
    for imm in &guard.state().imm_memtable {
        let table = imm.table();
        if table.local.is_some() {
            break;
        }
        size = size.saturating_add(
            db.table_store
                .estimate_encoded_size_compacted_from_table(&table),
        );
        oldest = Some(imm.clone());
    }
    // If an upload finished during the grace period, skip the spill entirely.
    let limit = db.settings.max_unflushed_bytes;
    let threshold = if draining { limit / 2 } else { limit / 10 * 7 };
    oldest.filter(|_| size >= threshold)
}

pub(crate) struct Local {
    pub(crate) original: crate::mem_table::KVTableMetadata,
    pub(crate) file: Arc<disk::Mapped>,
    pub(crate) handle: SsTableHandle,
    reader: Arc<TableStore>,
}

impl Local {
    pub(crate) fn iter(
        &self,
        range: BytesRange,
        order: IterationOrder,
    ) -> Result<Option<SstIterator<'static>>, SlateDBError> {
        let options = SstIteratorOptions {
            order,
            cache_blocks: false,
            cache_metadata: false,
            ..Default::default()
        };
        SstIterator::new_owned(
            range,
            SsTableView::identity(self.handle.clone()),
            self.reader.clone(),
            options,
            None,
        )
    }
}

// A blocked single PUT already contains a complete SST. Copy its buffers
// into the normal quota-backed file without visiting rows or merging again.
async fn copy_upload(
    db: &DbInner,
    table: &KVTable,
    payload: Arc<PutPayload>,
    opts: Arc<SpillOptions>,
    needed: Arc<AtomicU64>,
) -> Result<Arc<Local>, SlateDBError> {
    let file = Arc::new(
        tokio::task::spawn_blocking(move || {
            let mut out = disk::Output::create(opts, needed)?;
            out.append(payload.as_ref())?;
            out.finish()
        })
        .await
        .map_err(std::io::Error::other)??,
    );
    let reader = db
        .table_store
        .local_reader(Arc::new(store::LocalStore(file.clone())));
    let id = db.rand.rng().gen_ulid(db.system_clock.as_ref());
    let handle = reader.open_sst(&id.into(), None).await?;
    Ok(Arc::new(Local {
        original: table.metadata(),
        file,
        handle,
        reader,
    }))
}

async fn encode(
    db: &DbInner,
    table: Arc<KVTable>,
    retention: Retention,
    opts: Arc<SpillOptions>,
    needed: Arc<AtomicU64>,
) -> Result<Option<Arc<Local>>, SlateDBError> {
    let original = table.metadata();
    let mut entries = db.iter_imm_table(table, retention).await?;
    let Some(first) = entries.next().await? else {
        return Ok(None);
    };
    let mut builder = db.table_store.table_builder();
    let mut out = tokio::task::spawn_blocking(move || disk::Output::create(opts, needed))
        .await
        .map_err(std::io::Error::other)??;
    let mut next = Some(first);
    let mut chunks = Vec::new();
    let mut len = 0;
    while let Some(row) = next {
        tokio::task::coop::consume_budget().await;
        builder.add_row(row, None).await?;
        while let Some(block) = builder.next_block() {
            len += block.padded_bytes.len();
            chunks.push(block.padded_bytes);
        }
        if len >= 1 << 20 {
            let batch = std::mem::take(&mut chunks);
            out = tokio::task::spawn_blocking(move || {
                out.append(batch)?;
                Ok::<_, std::io::Error>(out)
            })
            .await
            .map_err(std::io::Error::other)??;
            len = 0;
        }
        next = entries.next().await?;
    }
    let tail = builder.build().await?;
    chunks.extend(tail.unconsumed_blocks.into_iter().map(|b| b.padded_bytes));
    chunks.push(tail.footer);
    let file = Arc::new(
        tokio::task::spawn_blocking(move || {
            out.append(chunks)?;
            out.finish()
        })
        .await
        .map_err(std::io::Error::other)??,
    );
    let reader = db
        .table_store
        .local_reader(Arc::new(store::LocalStore(file.clone())));
    let id = db.rand.rng().gen_ulid(db.system_clock.as_ref());
    let handle = SsTableHandle::new(id.into(), tail.format_version, tail.info);
    Ok(Some(Arc::new(Local {
        original,
        file,
        handle,
        reader,
    })))
}
