//! This module provides a builder for creating new Db instances.
//!
//! The `DbBuilder` struct is used to configure and open a SlateDB database.
//! It provides a fluent API for setting various options and components.
//!
//! # Examples
//!
//! Basic usage of the `DbBuilder` struct:
//!
//! ```
//! use slatedb::{Db, Error};
//! use slatedb::object_store::memory::InMemory;
//! use std::sync::Arc;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let object_store = Arc::new(InMemory::new());
//!     let db = Db::builder("test_db", object_store)
//!         .build()
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! Example with custom settings:
//!
//! ```
//! use slatedb::{Db, config::Settings, Error};
//! use slatedb::object_store::memory::InMemory;
//! use std::sync::Arc;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let object_store = Arc::new(InMemory::new());
//!     let db = Db::builder("test_db", object_store)
//!         .with_settings(Settings {
//!             min_filter_keys: 2000,
//!             ..Default::default()
//!         })
//!         .build()
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! Example with a custom block cache:
//!
//! ```
//! use slatedb::{Db, Error};
//! use slatedb::db_cache::foyer::FoyerCache;
//! use slatedb::object_store::memory::InMemory;
//! use std::sync::Arc;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let object_store = Arc::new(InMemory::new());
//!     let db = Db::builder("test_db", object_store)
//!         .with_db_cache(Arc::new(FoyerCache::new()), 0)
//!         .build()
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! Example with a custom clock:
//!
//! ```
//! use slatedb::{Db, Error};
//! use slatedb::object_store::memory::InMemory;
//! use slatedb_common::clock::DefaultSystemClock;
//! use std::sync::Arc;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let object_store = Arc::new(InMemory::new());
//!     let clock = Arc::new(DefaultSystemClock::new());
//!     let db = Db::builder("test_db", object_store)
//!         .with_system_clock(clock)
//!         .build()
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! Example with a custom SST block size:
//!
//! ```
//! use slatedb::{Db, Error};
//! use slatedb::config::SstBlockSize;
//! use slatedb::object_store::memory::InMemory;
//! use std::sync::Arc;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Error> {
//!     let object_store = Arc::new(InMemory::new());
//!     let db = Db::builder("test_db", object_store)
//!         .with_sst_block_size(SstBlockSize::Block8Kib) // 8KiB blocks
//!         .build()
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
use std::collections::{BTreeSet, HashMap};
use std::ops::{Bound, RangeBounds};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fail_parallel::FailPointRegistry;
use log::info;
use log::warn;
use object_store::path::Path;
use object_store::ObjectStore;
use rand::Rng;
use tokio::runtime::Handle;

use crate::admin::{Admin, AdminWal};
use crate::batch_write::{BatchWriterMessage, WriteBatchEventHandler, WRITE_BATCH_TASK_NAME};
use crate::block_cache_policy::BlockCachePolicy;
use crate::clone::{SegmentFilterFn, SegmentProjectionFn};
#[cfg(feature = "compaction_filters")]
use crate::compaction_filter::CompactionFilterSupplier;
use crate::compaction_worker::{
    CompactionWorker, CompactionWorkerHandler, WorkerMessage, COMPACTION_WORKER_TASK_NAME,
};
use crate::compactions_store::CompactionsStore;
use crate::compactor::stats::CompactionStats;
use crate::compactor::CompactorEventHandler;
use crate::compactor::CompactorMessage;
use crate::compactor::SizeTieredCompactionSchedulerSupplier;
use crate::compactor::COMPACTOR_TASK_NAME;
use crate::compactor::{
    CompactionSchedulerSupplier, Compactor, DeferredCompactorEventHandler, DeferredCompactorInit,
};
use crate::config::DbReaderOptions;
use crate::config::GarbageCollectorOptions;
use crate::config::{CompactionWorkerOptions, CompactorOptions};
use crate::config::{EpochClaim, Settings, SstBlockSize};
use crate::db::Db;
use crate::db::DbInner;
use crate::db::HandoffGate;
use crate::db_cache::SplitCache;
use crate::db_cache::{DbCache, DbCacheAndScope, DbCacheWrapper, UnownedDbCache};
use crate::db_reader::{DbReader, DbReaderMode, InitialManifest as ReaderManifest};
use crate::db_status::{ClosedResultWriter, DbStatusManager};
use crate::dispatcher::{MessageHandler, MessageHandlerExecutor};
use crate::error::SlateDBError;
use crate::fence::{WriterFenceResult, WriterFencer};
use crate::filter_policy::{BloomFilterPolicy, FilterPolicy};
use crate::format::sst::{validate_block_alignment, BlockTransformer, SsTableFormat};
use crate::garbage_collector::GC_TASK_NAME;
use crate::garbage_collector::{GarbageCollector, GcFilter};
use crate::instrumented_object_store::{InstrumentedObjectStore, ObjectStoreComponent};
use crate::manifest::store::{FenceableManifest, ManifestStore, StoredManifest};
use crate::manifest::{ManifestCore, VersionedManifest};
use crate::memtable_flusher::MemtableFlusher;
use crate::merge_operator::MergeOperatorType;
use crate::paths::PathResolver;
use crate::retrying_object_store::RetryingObjectStore;
use crate::tablestore::{TableStore, TableStoreKind};
use crate::utils::ObjectStoreType;
use crate::utils::SafeSender;
use crate::utils::WatchableOnceCell;
use crate::wal;
use crate::wal::slatedb::admin::SlateDbWalAdmin;
use crate::wal::slatedb::store::WalTableStore;
use crate::wal::wal_disabled::DisabledWalObserver;
use crate::wal::{WalAdmin, WalGc, WalObserver};
use crate::write_observer::WriteObserver;
use slatedb_common::clock::DefaultSystemClock;
use slatedb_common::clock::SystemClock;
use slatedb_common::metrics::MetricsRecorder;
use slatedb_common::metrics::MetricsRecorderHelper;
use slatedb_common::metrics::NoopMetricsRecorder;
use slatedb_common::DbRand;
use uuid::Uuid;

/// A writer manifest whose `writer_epoch` has already been claimed in object
/// storage ahead of cutover.
///
/// Pass to [`DbBuilder::with_preclaimed_manifest`] during a coordinated
/// handoff (after the outgoing writer has paused background S3 tasks via
/// [`Db::prepare_handoff`]) so [`DbBuilder::build`] performs zero manifest
/// object-store round trips inside the cutover window.
pub struct PreparedWriterManifest {
    pub(crate) path: Path,
    pub(crate) manifest: FenceableManifest,
}

impl PreparedWriterManifest {
    /// Loads the latest manifest (using `manifest_id_hint` when supplied) and
    /// claims a new `writer_epoch` according to `epoch_claim`.
    pub async fn claim<P: Into<Path>>(
        path: P,
        object_store: Arc<dyn ObjectStore>,
        manifest_id_hint: Option<u64>,
        epoch_claim: EpochClaim,
        manifest_update_timeout: Duration,
        boundary_files_enabled: bool,
        object_store_max_retries: Option<u32>,
    ) -> Result<Self, crate::Error> {
        let path: Path = path.into();
        let system_clock: Arc<dyn SystemClock> = Arc::new(DefaultSystemClock::new());
        let rand = Arc::new(DbRand::default());
        let recorder = MetricsRecorderHelper::new(
            Arc::new(NoopMetricsRecorder::new()),
            crate::config::MetricLevel::default(),
        );
        let retrying = instrumented_retrying_object_store(
            object_store,
            &recorder,
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
            rand,
            system_clock.clone(),
            object_store_max_retries,
        );
        let manifest_store = Arc::new(ManifestStore::new_with_boundary_files(
            &path,
            retrying,
            boundary_files_enabled,
        ));
        let stored_manifest = match manifest_id_hint {
            Some(hint_id) => {
                StoredManifest::try_load_with_hint(manifest_store, system_clock.clone(), hint_id)
                    .await?
            }
            None => StoredManifest::try_load(manifest_store, system_clock.clone()).await?,
        }
        .ok_or(SlateDBError::LatestTransactionalObjectVersionMissing)?;
        let manifest = FenceableManifest::init_writer(
            stored_manifest,
            manifest_update_timeout,
            system_clock,
            epoch_claim,
        )
        .await?;
        Ok(Self { path, manifest })
    }

    /// Returns the ID of the newly written manifest.
    pub fn manifest_id(&self) -> u64 {
        self.manifest.manifest().0
    }

    /// Returns the writer epoch claimed by this manifest.
    pub fn writer_epoch(&self) -> u64 {
        self.manifest.manifest().1.writer_epoch
    }

    /// Returns `last_l0_seq` recorded in the claimed manifest.
    pub fn last_l0_seq(&self) -> u64 {
        self.manifest.manifest().1.core.last_l0_seq
    }

    /// Returns `replay_after_wal_id` recorded in the claimed manifest.
    pub fn replay_after_wal_id(&self) -> u64 {
        self.manifest.manifest().1.core.replay_after_wal_id
    }

    /// Returns a cloned snapshot of the claimed manifest.
    pub fn manifest(&self) -> VersionedManifest {
        let (id, manifest) = self.manifest.manifest();
        VersionedManifest::from_manifest(id, manifest.clone())
    }
}

/// A builder for creating a new Db instance.
///
/// This builder provides a fluent API for configuring and opening a SlateDB database.
/// It separates the concerns of configuration options (settings) and components.
pub struct DbBuilder<P: Into<Path>> {
    path: P,
    settings: Settings,
    main_object_store: Arc<dyn ObjectStore>,
    wal_object_store: Option<Arc<dyn ObjectStore>>,
    db_cache: Option<DbCacheAndScope>,
    block_cache_policy: BlockCachePolicy,
    system_clock: Option<Arc<dyn SystemClock>>,
    gc_runtime: Option<Handle>,
    write_runtime: Option<Handle>,
    compactor_builder: Option<CompactorBuilder<Path>>,
    gc_builder: Option<GarbageCollectorBuilder<Path>>,
    fp_registry: Arc<FailPointRegistry>,
    seed: Option<u64>,
    sst_block_size: Option<SstBlockSize>,
    sst_block_alignment: bool,
    merge_operator: Option<MergeOperatorType>,
    block_transformer: Option<Arc<dyn BlockTransformer>>,
    filter_policies: Vec<Arc<dyn FilterPolicy>>,
    metrics_recorder: Arc<dyn MetricsRecorder>,
    segment_extractor: Option<Arc<dyn crate::prefix_extractor::PrefixExtractor>>,
    wal_writer_init: Option<Box<dyn wal::WriterInit>>,
    epoch_claim: EpochClaim,
    write_observer: Option<Box<dyn WriteObserver>>,
    #[cfg(feature = "compaction_filters")]
    allow_compaction_filter_with_write_observer: bool,
    adaptive_memtable_freeze: bool,
    conflict_window_commits: usize,
    deferred_compactor_init: bool,
    manifest_id_hint: Option<u64>,
    preclaimed_manifest: Option<PreparedWriterManifest>,
    skip_post_replay_manifest_refresh: bool,
}

impl<P: Into<Path>> DbBuilder<P> {
    /// Creates a new builder for a database at the given path.
    ///
    /// `main_object_store` may be any [`ObjectStore`], including a wrapper
    /// like [`ObjectStoreMirror`](slatedb_mirror::ObjectStoreMirror) with a
    /// [`SlateDbMirrorPolicy`](crate::SlateDbMirrorPolicy), built over the
    /// raw backend to serve compacted SST reads from local disk.
    pub fn new(path: P, main_object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            path,
            main_object_store,
            settings: Settings::default(),
            wal_object_store: None,
            db_cache: default_db_cache(),
            block_cache_policy: BlockCachePolicy::default(),
            system_clock: None,
            gc_runtime: None,
            write_runtime: None,
            compactor_builder: None,
            gc_builder: None,
            fp_registry: Arc::new(FailPointRegistry::new()),
            seed: None,
            sst_block_size: None,
            sst_block_alignment: false,
            merge_operator: None,
            block_transformer: None,
            filter_policies: default_filter_policies(),
            metrics_recorder: Arc::new(NoopMetricsRecorder::new()),
            segment_extractor: None,
            wal_writer_init: None,
            epoch_claim: EpochClaim::default(),
            write_observer: None,
            #[cfg(feature = "compaction_filters")]
            allow_compaction_filter_with_write_observer: false,
            adaptive_memtable_freeze: false,
            conflict_window_commits: 0,
            deferred_compactor_init: false,
            manifest_id_hint: None,
            preclaimed_manifest: None,
            skip_post_replay_manifest_refresh: false,
        }
    }

    /// Sets how the writer claims its epoch when it opens the database.
    ///
    /// The default is [`EpochClaim::Increment`]. If the claim fails, opening fails with
    /// [`crate::CloseReason::Fenced`]. Compactor epoch changes do not cause a claim to fail.
    pub fn with_epoch_claim(mut self, epoch_claim: EpochClaim) -> Self {
        self.epoch_claim = epoch_claim;
        self
    }

    /// Keeps up to `max_commits` of the most recent commits in the transaction conflict
    /// window, even when no transaction is active, so that [`Db::begin_commit_at_seq`] can
    /// begin a transaction at an earlier sequence number, such as the snapshot that a
    /// transaction read on another node, and check its commit against every commit since.
    ///
    /// A sequence number before the oldest commit still in the window (see
    /// [`Db::conflict_window_floor_seq`]) is refused. The window also keeps every commit
    /// after the start of an active transaction, beyond `max_commits`, as it always does.
    /// The commits recovered at open are never in the window: a transaction begun at an
    /// earlier sequence number than the last of them is refused.
    ///
    /// Each retained commit keeps its written keys in memory. The default, `0`, keeps no
    /// extra commits: the window drains when the last active transaction ends, and
    /// [`Db::begin_commit_at_seq`] accepts only a sequence number after its last drain.
    pub fn with_conflict_window_commits(mut self, max_commits: usize) -> Self {
        self.conflict_window_commits = max_commits;
        self
    }

    /// Set the segment extractor (RFC-0024). When configured, every
    /// write is routed through the extractor and the database tracks
    /// per-segment LSM state. The extractor must be configured at
    /// database creation time and remain configured thereafter. Its name
    /// must remain stable; its implementation may evolve only if it preserves
    /// routing for all existing key schemas and keeps segment prefixes across
    /// schema versions an antichain (no prefix may be a proper prefix of
    /// another).
    pub fn with_segment_extractor(
        mut self,
        extractor: Arc<dyn crate::prefix_extractor::PrefixExtractor>,
    ) -> Self {
        self.segment_extractor = Some(extractor);
        self
    }

    /// Adjust the freeze threshold to leave room for writes during L0 uploads.
    ///
    /// This option defaults to false. Start with the smaller of the L0 target and a
    /// quarter of the unflushed byte budget. Return to the full target after two
    /// quiet uploads or when three tables already wait for publication.
    /// Smaller tables can increase object requests and compaction work.
    /// This option does not change write admission, WAL flushes or replay.
    pub fn with_adaptive_memtable_freeze(mut self, enabled: bool) -> Self {
        self.adaptive_memtable_freeze = enabled;
        self
    }

    /// Sets the database settings.
    pub fn with_settings(mut self, settings: Settings) -> Self {
        if self.compactor_builder.is_some() && settings.compactor_options.is_some() {
            warn!("compactor_builder and settings.compactor_options both set; compactor_builder will take precedence");
        }
        if self.gc_builder.is_some() && settings.garbage_collector_options.is_some() {
            warn!("gc_builder and settings.garbage_collector_options both set; gc_builder will take precedence");
        }
        self.settings = settings;
        self
    }

    /// Sets the separate object store dedicated specifically for WAL.
    ///
    /// NOTE: WAL durability and availability properties depend on the properties
    /// of the underlying object store. Make sure the configured object store is
    /// durable and available enough for your use case.
    pub fn with_wal_object_store(mut self, wal_object_store: Arc<dyn ObjectStore>) -> Self {
        self.wal_object_store = Some(wal_object_store);
        self
    }

    /// Sets the WAL writer initializer used to fence the WAL and create the writer.
    /// Use this to plug in a custom WAL implementation. SlateDB's object-store-backed
    /// WAL is used by default.
    pub fn with_wal_writer(mut self, wal_writer_init: Box<dyn wal::WriterInit>) -> Self {
        self.wal_writer_init = Some(wal_writer_init);
        self
    }

    /// Sets the cache to use for the database for caching sst blocks
    ///
    /// SlateDB uses a cache to efficiently store and retrieve blocks and SST metadata locally.
    /// [`slatedb::db_cache::SplitCache`] is used by default.
    ///
    /// A cache passed in here remains owned by the caller: it is safe to share it across
    /// multiple `Db`/`DbReader` instances, and [`Db::close`](crate::Db::close) will *not*
    /// close it. Call [`DbCache::close`] yourself after closing every database that uses it.
    ///
    /// `db_cache_id` isolates this database's entries from any other `Db`/`DbReader` sharing
    /// the same cache. Each database should have its own unique `db_cache_id`. The ID can be
    /// reused by the database when it's re-opened to recover any persisted cache data.
    pub fn with_db_cache(mut self, db_cache: Arc<dyn DbCache>, db_cache_id: u64) -> Self {
        // Wrap so Db::close()/DbReader::close() can't close a cache the
        // caller owns and may be sharing with other instances.
        self.db_cache = Some(DbCacheAndScope::new(
            Arc::new(UnownedDbCache::new(db_cache)),
            db_cache_id,
        ));
        self
    }

    /// Disables the sst block/metadata cache
    pub fn with_db_cache_disabled(mut self) -> Self {
        self.db_cache = None;
        self
    }

    /// Sets the policy for inserting flush and compaction output into the
    /// decoded block cache.
    pub fn with_block_cache_policy(mut self, policy: BlockCachePolicy) -> Self {
        self.block_cache_policy = policy;
        self
    }

    /// Sets the system clock to use for the database. System timestamps are used for
    /// scheduling operations such as compaction and garbage collection.
    pub fn with_system_clock(mut self, clock: Arc<dyn SystemClock>) -> Self {
        self.system_clock = Some(clock);
        self
    }

    /// Sets the garbage collection runtime to use for the database.
    pub fn with_gc_runtime(mut self, gc_runtime: Handle) -> Self {
        self.gc_runtime = Some(gc_runtime);
        self
    }

    /// Runs the batch-writer task on `runtime` instead of the one the database is built on; all
    /// other components stay put. On a current-thread runtime the writing threads drive
    /// themselves, a write becomes a task switch rather than a cross-thread wake-up.
    ///
    /// The caller must drive `runtime` for every write, [`Db::flush`], [`Db::close`] and
    /// [`Db::create_checkpoint`] — they go through the batch-writer and otherwise hang; reads do
    /// not. Build it with [`enable_time`] and no IO driver, which would cost a syscall per write.
    ///
    /// [`enable_time`]: tokio::runtime::Builder::enable_time
    pub fn with_write_runtime(mut self, runtime: Handle) -> Self {
        self.write_runtime = Some(runtime);
        self
    }

    /// Sets a custom CompactorBuilder for compaction orchestration.
    ///
    /// Setting a [`CompactorBuilder`] will ignore any previous
    /// [`Settings::compactor_options`] configuration passed in through
    /// [`DbBuilder::with_settings`] since the [`CompactorBuilder`] provides its own
    /// configuration.
    pub fn with_compactor_builder(mut self, compactor_builder: CompactorBuilder<P>) -> Self {
        self.compactor_builder = Some(compactor_builder.into_path_builder());
        self
    }

    /// Sets a custom GarbageCollectorBuilder for garbage collection.
    ///
    /// Setting a [`GarbageCollectorBuilder`] will ignore any previous
    /// [`Settings::garbage_collector_options`] configuration passed in through
    /// [`DbBuilder::with_settings`] since the [`GarbageCollectorBuilder`] provides
    /// its own configuration.
    pub fn with_gc_builder(mut self, gc_builder: GarbageCollectorBuilder<P>) -> Self {
        self.gc_builder = Some(gc_builder.into_path_builder());
        self
    }

    /// Sets the metrics recorder to use for the database.
    pub fn with_metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = recorder;
        self
    }

    /// Sets the fail point registry to use for the database.
    pub fn with_fp_registry(mut self, fp_registry: Arc<FailPointRegistry>) -> Self {
        self.fp_registry = fp_registry;
        self
    }

    /// Sets the seed to use for the database's random number generator. All random behavior
    /// in SlateDB will use randomm number generators based off of this seed. This includes
    /// random bytes for UUIDs and ULIDS, as well as random pickers in cache eviction policies.
    ///
    /// If not set, SlateDB uses the OS's random number generator to generate a seed.
    pub fn with_seed(mut self, seed: u64) -> Self {
        self.seed = Some(seed);
        self
    }

    /// Sets the block size for SSTable blocks. Blocks are the unit of reading
    /// and caching in SlateDB. Smaller blocks can reduce read amplification but
    /// may increase metadata overhead. Larger blocks are more efficient for
    /// sequential scans but may waste bandwidth for point lookups.
    ///
    /// Note: When compression is enabled, blocks are compressed individually.
    /// Larger blocks typically achieve better compression ratios.
    ///
    /// # Arguments
    ///
    /// * `block_size` - The block size variant to use (1KB, 2KB, 4KB, 8KB, 16KB, 32KB, or 64KB).
    ///
    /// # Returns
    ///
    /// The builder instance for chaining.
    pub fn with_sst_block_size(mut self, block_size: SstBlockSize) -> Self {
        self.sst_block_size = Some(block_size);
        self
    }

    /// Pads every data block of a compacted SST with zeros to the block size
    /// set by [`Self::with_sst_block_size`]. An entry too large for a block
    /// gets a block of its own, padded to the next multiple of the block
    /// size.
    ///
    /// The padding rounds up to the block size, not to the 4KB disk block. A
    /// block size above 4KB therefore over-pads a large entry. Keep the block
    /// size at 4KB to pad a large entry to the tightest disk-aligned size.
    ///
    /// A [`BlockTransformer`] that adds bytes to a block must report them
    /// through [`BlockTransformer::encoded_overhead`], or every full block
    /// spills into a second block-sized unit.
    ///
    /// Readers that predate the `encoded_len` index field cannot read padded
    /// SSTs, so upgrade every reader before a writer enables this. Once
    /// padded SSTs exist, the readers cannot be rolled back.
    ///
    /// Defaults to `false`.
    pub fn with_sst_block_alignment(mut self, aligned: bool) -> Self {
        self.sst_block_alignment = aligned;
        self
    }

    /// Sets the merge operator to use for the database. The merge operator allows
    /// applications to bypass the traditional read/modify/write cycle by expressing
    /// partial updates using an associative operator.
    ///
    /// # Arguments
    ///
    /// * `merge_operator` - An Arc-wrapped merge operator implementation.
    ///
    /// # Returns
    ///
    /// The builder instance for chaining.
    pub fn with_merge_operator(mut self, merge_operator: MergeOperatorType) -> Self {
        self.merge_operator = Some(merge_operator);
        self
    }

    /// Sets the block transformer to use for the database. The block transformer
    /// allows custom encoding/decoding of block data before storage and after
    /// retrieval. This can be used for encryption or other transformations.
    ///
    /// The transformer is applied after compression on write and before
    /// decompression on read. The checksum is calculated on the transformed data.
    ///
    /// # Arguments
    ///
    /// * `block_transformer` - An Arc-wrapped block transformer implementation.
    ///
    /// # Returns
    ///
    /// The builder instance for chaining.
    pub fn with_block_transformer(mut self, block_transformer: Arc<dyn BlockTransformer>) -> Self {
        self.block_transformer = Some(block_transformer);
        self
    }

    /// Sets the filter policies used for SST filter construction and evaluation.
    ///
    /// Each policy produces a separate filter per SST, stored in a composite
    /// filter block. On read, all filters are evaluated with AND logic: an
    /// SST is skipped only if every filter returns `false`.
    ///
    /// Defaults to `vec![Arc::new(BloomFilterPolicy::new(10))]`. Pass an
    /// empty vec to disable filters entirely.
    ///
    /// A standalone compactor or a `DbReader` (distributed setup) must be
    /// configured with the same policies, otherwise compaction will
    /// silently drop filter sub-blocks whose policy name is not
    /// recognized, and readers will fall back to scanning SSTs whose
    /// filters they cannot decode.
    pub fn with_filter_policies(mut self, policies: Vec<Arc<dyn FilterPolicy>>) -> Self {
        self.filter_policies = policies;
        self
    }

    /// Attaches a synchronous [`WriteObserver`] that receives committed writes in sequence order.
    ///
    /// SlateDB owns the observer and drops it when the database stops. Do not combine a
    /// [`WriteObserver`] with compaction filters or segment drains. See [`crate::write_observer`]
    /// for lifecycle and threading guarantees.
    pub fn with_write_observer(mut self, observer: Box<dyn WriteObserver>) -> Self {
        self.write_observer = Some(observer);
        self
    }

    /// Allows combining an embedded compaction filter with a [`WriteObserver`].
    ///
    /// By default [`DbBuilder::build`] rejects that combination because compaction filters drop or
    /// modify rows without advancing sequence numbers or notifying the observer. Enable this only
    /// when the caller guarantees the observer never serves or caches keys that the filter drops
    /// or modifies (for example, permanently retired tenant key prefixes).
    ///
    /// Defaults to `false`.
    #[cfg(feature = "compaction_filters")]
    pub fn with_allow_compaction_filter_with_write_observer(mut self, allow: bool) -> Self {
        self.allow_compaction_filter_with_write_observer = allow;
        self
    }

    /// Defers embedded compactor initialization to its background task instead of blocking
    /// [`DbBuilder::build`].
    ///
    /// When `deferred` is `true`, [`DbBuilder::build`] returns without waiting for the embedded
    /// compactor to fence `.manifest` and `.compactions`. Every deferred initialization failure
    /// closes the already-opened database with that error as its close reason. This includes
    /// [`crate::CloseReason::Fenced`], transient object-store errors, and `ObjectUpdateTimeout`.
    /// Defaults to `false`.
    pub fn with_deferred_compactor_init(mut self, deferred: bool) -> Self {
        self.deferred_compactor_init = deferred;
        self
    }

    /// Supplies an optimistic manifest version ID hint for opening an existing database.
    ///
    /// [`DbBuilder::build`] reads `manifest_id` in parallel with listing versions strictly above
    /// `manifest_id` and checking the durable GC boundary. When `manifest_id` is still latest,
    /// opening finishes manifest discovery in one object-store round trip. Stale, missing, or
    /// future hints fall back safely to the latest manifest or fresh database creation.
    pub fn with_manifest_id_hint(mut self, manifest_id: u64) -> Self {
        self.manifest_id_hint = Some(manifest_id);
        self
    }

    /// Supplies a [`PreparedWriterManifest`] whose writer epoch was already
    /// claimed ahead of cutover. When set, [`DbBuilder::build`] skips manifest
    /// loading and epoch CAS writes, proceeding directly to WAL fencing and
    /// replay.
    pub fn with_preclaimed_manifest(mut self, manifest: PreparedWriterManifest) -> Self {
        self.preclaimed_manifest = Some(manifest);
        self
    }

    /// Skips the trailing `refresh_manifest` round trip at the end of WAL
    /// replay. Only enable when an external quorum WAL already proved exclusive
    /// epoch ownership during `fence_and_init` and background manifest polling
    /// will verify epoch freshness asynchronously.
    ///
    /// Defaults to `false`.
    pub fn with_skip_post_replay_manifest_refresh(mut self, skip: bool) -> Self {
        self.skip_post_replay_manifest_refresh = skip;
        self
    }

    /// Open a cell with a fixed key layout. Hand out only authorized namespace handles.
    pub async fn build_cell(
        self,
        layout: crate::NamespaceLayout,
    ) -> Result<crate::Cell<Db>, crate::Error> {
        if self.segment_extractor.is_some() {
            return Err(crate::Error::invalid(
                "a cell controls segment routing".into(),
            ));
        }
        let db = self
            .with_segment_extractor(Arc::new(crate::namespace::Routing(layout)))
            .build_inner()
            .await?;
        Ok(crate::Cell::new(db, layout))
    }

    /// Builds and opens the database.
    pub async fn build(self) -> Result<Db, crate::Error> {
        crate::namespace::check_custom_extractor(self.segment_extractor.as_deref())?;
        self.build_inner().await
    }

    async fn build_inner(self) -> Result<Db, crate::Error> {
        self.settings.validate()?;
        let routing = crate::namespace::runtime_extractor(self.segment_extractor.clone());
        if self.settings.spill.is_some() && routing.is_some() {
            return Err(SlateDBError::InvalidConfiguration(
                "spill requires one unsegmented tree".into(),
            )
            .into());
        }
        validate_block_alignment(self.sst_block_alignment, self.settings.compression_codec)?;
        if self.write_observer.is_some() {
            #[cfg(feature = "compaction_filters")]
            if !self.allow_compaction_filter_with_write_observer
                && self
                    .compactor_builder
                    .as_ref()
                    .is_some_and(|b| b.compaction_filter_supplier.is_some())
            {
                return Err(SlateDBError::InvalidConfiguration(
                    "write observer cannot be used with compaction filters".to_string(),
                )
                .into());
            }
            if routing.is_some()
                && self
                    .compactor_builder
                    .as_ref()
                    .is_some_and(|b| b.scheduler_supplier.is_some())
            {
                return Err(SlateDBError::InvalidConfiguration(
                    "write observer cannot be used with a segment extractor and custom compaction scheduler"
                        .to_string(),
                )
                .into());
            }
        }

        let path = self.path.into();
        // TODO: proper URI generation, for now it works just as a flag
        let wal_object_store_uri = self.wal_object_store.as_ref().map(|_| String::new());

        let rand = Arc::new(self.seed.map(DbRand::new).unwrap_or_default());
        let system_clock = self
            .system_clock
            .unwrap_or_else(|| Arc::new(DefaultSystemClock::new()));

        let metrics_recorder = self.metrics_recorder.clone();
        let recorder =
            MetricsRecorderHelper::new(self.metrics_recorder, self.settings.metric_level);
        let max_retries = self.settings.object_store_max_retries;

        // Wraps a store in a retry and instrumentation layer, recording I/O
        // under the given component and store-type metric labels. Each
        // component (db, compactor, gc) gets its own layer over the store its
        // builder holds.
        let wrap_object_store = |store: Arc<dyn ObjectStore>,
                                 component: ObjectStoreComponent,
                                 store_type: ObjectStoreType| {
            instrumented_retrying_object_store(
                store,
                &recorder,
                component,
                store_type,
                rand.clone(),
                system_clock.clone(),
                max_retries,
            )
        };
        let retrying_main_object_store = wrap_object_store(
            self.main_object_store.clone(),
            ObjectStoreComponent::Db,
            ObjectStoreType::Main,
        );
        let retrying_wal_object_store: Option<Arc<dyn ObjectStore>> = self
            .wal_object_store
            .clone()
            .map(|s| wrap_object_store(s, ObjectStoreComponent::Db, ObjectStoreType::Wal));
        let wal_object_store = retrying_wal_object_store
            .clone()
            .unwrap_or_else(|| retrying_main_object_store.clone());

        // Log the database opening
        if let Ok(settings_json) = self.settings.to_json_string() {
            info!(
                "opening SlateDB database [path={}, settings={}]",
                path, settings_json
            );
        } else {
            info!(
                "opening SlateDB database [path={}, settings={:?}]",
                path, self.settings
            );
        }

        // Setup the components
        let block_format = {
            #[cfg(test)]
            {
                self.settings.block_format
            }
            #[cfg(not(test))]
            {
                None
            }
        };
        let sst_format = SsTableFormat {
            min_filter_keys: self.settings.min_filter_keys,
            filter_policies: self.filter_policies.clone(),
            compression_codec: self.settings.compression_codec,
            block_size: self.sst_block_size.unwrap_or_default().as_bytes(),
            block_alignment: self.sst_block_alignment,
            block_transformer: self.block_transformer.clone(),
            block_format,
            ..SsTableFormat::default()
        };

        // Setup the manifest store and load latest manifest
        let boundary_files_enabled = self
            .gc_builder
            .as_ref()
            .map(|gc| gc.options.boundary_files_enabled)
            .or_else(|| {
                self.settings
                    .garbage_collector_options
                    .as_ref()
                    .map(|gc| gc.boundary_files_enabled)
            })
            .unwrap_or(true);
        let manifest_store = Arc::new(ManifestStore::new_with_boundary_files(
            &path,
            retrying_main_object_store.clone(),
            boundary_files_enabled,
        ));
        let compactions_store = Arc::new(CompactionsStore::new_with_boundary_files(
            &path,
            retrying_main_object_store.clone(),
            boundary_files_enabled,
        ));
        enum InitialManifest {
            Loaded(Option<StoredManifest>),
            Preclaimed(FenceableManifest),
        }
        let initial_manifest = match self.preclaimed_manifest {
            Some(preclaimed) => {
                if preclaimed.path != path {
                    return Err(SlateDBError::InvalidConfiguration(format!(
                        "preclaimed manifest path ({}) does not match DbBuilder path ({})",
                        preclaimed.path, path
                    ))
                    .into());
                }
                InitialManifest::Preclaimed(preclaimed.manifest)
            }
            None => {
                let loaded = match self.manifest_id_hint {
                    Some(hint_id) => {
                        StoredManifest::try_load_with_hint(
                            manifest_store.clone(),
                            system_clock.clone(),
                            hint_id,
                        )
                        .await?
                    }
                    None => {
                        StoredManifest::try_load(manifest_store.clone(), system_clock.clone())
                            .await?
                    }
                };
                InitialManifest::Loaded(loaded)
            }
        };

        match &initial_manifest {
            InitialManifest::Loaded(Some(latest_manifest)) => {
                latest_manifest
                    .db_state()
                    .validate_wal_object_store_uri(wal_object_store_uri.as_deref())?;
                // RFC-0024: when the database already exists, the configured
                // extractor must match what is persisted in the manifest, and
                // the persisted segment prefixes must still be claimed by the
                // current extractor. For a fresh database the extractor name
                // (if any) is stamped onto the new manifest below.
                latest_manifest
                    .db_state()
                    .validate_extractor_configuration(self.segment_extractor.as_deref())?;
            }
            InitialManifest::Preclaimed(manifest) => {
                let db_state = &manifest.manifest().1.core;
                db_state.validate_wal_object_store_uri(wal_object_store_uri.as_deref())?;
                db_state.validate_extractor_configuration(self.segment_extractor.as_deref())?;
            }
            InitialManifest::Loaded(None) => {}
        }

        // Extract external SSTs from manifest if available
        let external_ssts = match &initial_manifest {
            InitialManifest::Loaded(Some(latest_stored_manifest)) => {
                latest_stored_manifest.manifest().external_ssts()
            }
            InitialManifest::Preclaimed(manifest) => manifest.manifest().1.external_ssts(),
            InitialManifest::Loaded(None) => HashMap::new(),
        };

        // Create path resolver and table store
        let path_resolver = PathResolver::new_with_external_ssts(path.clone(), external_ssts);
        let db_cache = self.db_cache.as_ref().map(|db_cache| {
            Arc::new(DbCacheWrapper::new(
                db_cache.cache.clone(),
                &recorder,
                system_clock.clone(),
                db_cache.db_cache_id,
            )) as Arc<dyn DbCache>
        });
        let table_store = Arc::new(TableStore::new_with_fp_registry(
            retrying_main_object_store.clone(),
            sst_format.clone(),
            path_resolver.clone(),
            self.fp_registry.clone(),
            db_cache.clone(),
            TableStoreKind::Main,
            self.block_cache_policy.clone(),
        ));
        let wal_store = Arc::new(WalTableStore::new_with_fp_registry(
            wal_object_store,
            sst_format.clone(),
            path_resolver.clone(),
            self.fp_registry.clone(),
            TableStoreKind::Main,
        ));

        // Initialize the database
        enum FencerInput {
            Stored(StoredManifest),
            Preclaimed(FenceableManifest),
        }
        let fencer_input = match initial_manifest {
            InitialManifest::Loaded(Some(manifest)) => FencerInput::Stored(manifest),
            InitialManifest::Loaded(None) => {
                let mut state = ManifestCore::new_with_wal_object_store(wal_object_store_uri);
                // RFC-0024 lazy V2 bump: when the user configures an
                // extractor at creation time, persist its name on the
                // initial manifest so reopens can detect any later
                // reconfiguration. Databases without an extractor keep
                // writing V1 manifests.
                if let Some(extractor) = &self.segment_extractor {
                    state.segment_extractor_name = Some(extractor.name().to_string());
                }
                FencerInput::Stored(
                    StoredManifest::create_new_db(
                        manifest_store.clone(),
                        state,
                        system_clock.clone(),
                    )
                    .await?,
                )
            }
            InitialManifest::Preclaimed(manifest) => FencerInput::Preclaimed(manifest),
        };

        let manifest_dirty = match &fencer_input {
            FencerInput::Stored(stored_manifest) => stored_manifest.prepare_dirty()?,
            FencerInput::Preclaimed(manifest) => manifest.prepare_dirty()?,
        };
        let status_manager = Arc::new(DbStatusManager::new_with_initial_values(
            manifest_dirty.value.core.last_l0_seq,
            manifest_dirty.into(),
            BTreeSet::new(),
        ));

        let task_executor = Arc::new(MessageHandlerExecutor::new(
            status_manager.clone(),
            system_clock.clone(),
        ));

        let fencer = WriterFencer::new(
            status_manager.result_reader(),
            recorder.clone(),
            wal_store.clone(),
            &self.settings,
            system_clock.clone(),
            task_executor.clone(),
            self.wal_writer_init,
        );
        let WriterFenceResult {
            manifest,
            replay_iterator,
            mut wal_writer,
        } = match fencer_input {
            FencerInput::Stored(stored_manifest) => {
                fencer.fence(stored_manifest, self.epoch_claim).await?
            }
            FencerInput::Preclaimed(manifest) => fencer.fence_preclaimed(manifest).await?,
        };
        let (wal_writer, wal_observer) = if DbInner::wal_enabled_in_options(&self.settings) {
            let wal_observer = wal_writer.observer();
            (Some(wal_writer), wal_observer)
        } else {
            wal_writer.close().await.map_err(SlateDBError::from)?;
            let Err(final_status) = wal_writer.status() else {
                return Err(crate::Error::internal(
                    "closed wal writer did not return terminal status".to_string(),
                ));
            };
            let wal_observer =
                Box::new(DisabledWalObserver::new(final_status)) as Box<dyn WalObserver>;
            (None, wal_observer)
        };

        let manifest_dirty = manifest.prepare_dirty()?;
        status_manager.report_fence_manifest(
            manifest_dirty.value.core.last_l0_seq,
            manifest_dirty.clone().into(),
        );

        // Setup communication channels wired to the shared closed state.
        let reader = status_manager.result_reader();
        let (write_tx, write_rx) = SafeSender::unbounded_channel(reader);

        // Create the database inner state
        let memtable_flusher = Arc::new(MemtableFlusher::new(status_manager.as_ref()));
        let inner = Arc::new(
            DbInner::new(
                self.settings.clone(),
                system_clock.clone(),
                rand.clone(),
                table_store.clone(),
                manifest_dirty,
                Arc::clone(&memtable_flusher),
                write_tx,
                wal_observer,
                recorder.clone(),
                self.fp_registry.clone(),
                self.merge_operator.clone(),
                status_manager,
                routing,
                self.conflict_window_commits,
            )
            .await?,
        );
        if self.adaptive_memtable_freeze {
            inner.state.write().enable_adaptive_freeze();
        }
        if let Some(options) = self.settings.spill.clone() {
            crate::spill::Controller::attach(&inner, options);
        }
        inner
            .skip_post_replay_manifest_refresh
            .store(self.skip_post_replay_manifest_refresh, Ordering::Release);
        inner
            .checkpoint_manifests
            .set_store(path.clone(), Arc::clone(&manifest_store));
        let handoff_gate = Arc::clone(&inner.handoff_gate);

        // Setup background tasks
        let tokio_handle = Handle::current();
        task_executor.add_handler(
            WRITE_BATCH_TASK_NAME.to_string(),
            Box::new(WriteBatchEventHandler::new(inner.clone(), wal_writer)),
            write_rx,
            self.write_runtime.as_ref().unwrap_or(&tokio_handle),
        )?;

        // The compactor reads/writes through the object store held by its
        // builder: the DB's own store on the auto from settings path, or the
        // store the caller passed to their own `CompactorBuilder`.
        let compactor_builder = self.compactor_builder.or_else(|| {
            self.settings.compactor_options.as_ref().map(|opts| {
                CompactorBuilder::new(path.clone(), self.main_object_store.clone())
                    .with_options(opts.clone())
            })
        });

        let mut compactor_tx = None;
        if let Some(mut compactor_builder) = compactor_builder {
            compactor_builder.options.metric_level = compactor_builder
                .options
                .metric_level
                .or(Some(self.settings.metric_level));
            let mut builder = compactor_builder
                .with_system_clock(system_clock.clone())
                .with_metrics_recorder(metrics_recorder.clone())
                .with_seed(rand.rng().next_u64());

            if let Some(operator) = self.merge_operator {
                builder = builder.with_merge_operator(operator);
            }
            builder = builder.with_fp_registry(self.fp_registry.clone());
            builder.local_writer = Arc::downgrade(&inner);

            let compactor_main_object_store = wrap_object_store(
                builder.main_object_store.clone(),
                ObjectStoreComponent::Compactor,
                ObjectStoreType::Main,
            );
            let compactor_table_store = Arc::new(TableStore::new_with_fp_registry(
                compactor_main_object_store,
                sst_format.clone(),
                path_resolver.clone(),
                self.fp_registry.clone(),
                db_cache.clone(),
                TableStoreKind::Compactor,
                self.block_cache_policy.clone(),
            ));
            let compactor_handlers = if self.deferred_compactor_init {
                builder.build_handler_deferred(
                    compactor_table_store,
                    manifest_store.clone(),
                    compactions_store.clone(),
                    Some(Arc::clone(&handoff_gate)),
                )
            } else {
                builder
                    .build_handler(
                        compactor_table_store,
                        manifest_store.clone(),
                        compactions_store.clone(),
                        Some(Arc::clone(&handoff_gate)),
                    )
                    .await?
            };
            task_executor.add_handler(
                COMPACTOR_TASK_NAME.to_string(),
                compactor_handlers.handler,
                compactor_handlers.rx,
                &tokio_handle,
            )?;
            if let Some(updates) = compactor_handlers.updates {
                if let Some(trigger) = inner.settings.l0_compaction_trigger {
                    let wake =
                        crate::compactor::L0Wake::new(trigger, compactor_handlers.tx.clone());
                    let _ = inner.l0_wake.set(wake);
                }
                inner
                    .quiet_manifest
                    .set(updates)
                    .expect("initialize quiet manifest once");
            }
            compactor_tx = Some(compactor_handlers.tx);
            if let Some((worker_handler, worker_rx)) = compactor_handlers.worker {
                task_executor.add_handler(
                    COMPACTION_WORKER_TASK_NAME.to_string(),
                    Box::new(worker_handler),
                    worker_rx,
                    &tokio_handle,
                )?;
            }
        }

        // Same store selection as the compactor above.
        let gc_builder = self.gc_builder.or_else(|| {
            self.settings
                .garbage_collector_options
                .filter(|opts| !opts.is_empty())
                .map(|opts| {
                    GarbageCollectorBuilder::new(path.clone(), self.main_object_store.clone())
                        .with_options(opts)
                })
        });

        if let Some(mut gc_builder) = gc_builder {
            gc_builder.options.metric_level = gc_builder
                .options
                .metric_level
                .or(Some(self.settings.metric_level));
            let gc_object_store = wrap_object_store(
                gc_builder.main_object_store.clone(),
                ObjectStoreComponent::Gc,
                ObjectStoreType::Main,
            );
            let gc_table_store = Arc::new(TableStore::new_with_fp_registry(
                gc_object_store.clone(),
                sst_format.clone(),
                path_resolver.clone(),
                self.fp_registry.clone(),
                None,
                TableStoreKind::GC,
                BlockCachePolicy::default(),
            ));
            let gc_wal_store = Arc::new(WalTableStore::new_with_fp_registry(
                retrying_wal_object_store
                    .clone()
                    .unwrap_or_else(|| gc_object_store.clone()),
                sst_format.clone(),
                path_resolver.clone(),
                self.fp_registry.clone(),
                TableStoreKind::GC,
            ));
            let gc = gc_builder
                .with_system_clock(system_clock.clone())
                .with_metrics_recorder(metrics_recorder.clone())
                .with_seed(rand.rng().next_u64())
                .build_collector(
                    gc_table_store,
                    gc_wal_store,
                    manifest_store.clone(),
                    compactions_store.clone(),
                    gc_object_store,
                )
                .with_handoff_gate(Arc::clone(&handoff_gate));
            // Garbage collector only uses tickers, so pass in a dummy rx channel
            let (_, rx) = async_channel::unbounded();
            let gc_handle = self.gc_runtime.as_ref().unwrap_or(&tokio_handle);
            task_executor.add_handler(GC_TASK_NAME.to_string(), Box::new(gc), rx, gc_handle)?;
        }

        // Start the memtable flusher before WAL replay so that
        // replayed immutable memtables can be flushed concurrently.
        memtable_flusher.start(
            inner.clone(),
            manifest,
            &tokio_handle,
            &task_executor,
            inner.status_manager.as_ref(),
        )?;

        // Monitor background tasks
        task_executor.monitor_on(&tokio_handle)?;

        // Replay WAL
        let mut write_observer = self.write_observer;
        inner
            .replay_wal(replay_iterator, write_observer.as_deref_mut())
            .await?;
        if let Some(observer) = write_observer {
            inner
                .write_notifier
                .send(BatchWriterMessage::AttachWriteObserver(observer))?;
        }
        // The conflict window holds none of the recovered commits: a transaction begun
        // before the newest of them could miss a conflict with it.
        inner
            .txn_manager
            .set_window_floor_seq(crate::oracle::Oracle::last_committed_seq(
                inner.oracle.as_ref(),
            ));

        // Create and return the Db instance
        Ok(Db {
            inner,
            task_executor,
            compactor_tx,
        })
    }
}

/// Builder for creating new Admin instances.
///
/// This provides a fluent API for configuring an Admin object.
pub struct AdminBuilder<P: Into<Path>> {
    path: P,
    main_object_store: Arc<dyn ObjectStore>,
    wal_object_store: Option<Arc<dyn ObjectStore>>,
    wal_admin: Option<Arc<dyn WalAdmin>>,
    system_clock: Arc<dyn SystemClock>,
    rand: Arc<DbRand>,
    metrics_recorder: Arc<dyn MetricsRecorder>,
    object_store_max_retries: Option<u32>,
    #[cfg(feature = "compaction_filters")]
    compaction_filter_supplier: Option<Arc<dyn CompactionFilterSupplier>>,
    merge_operator: Option<MergeOperatorType>,
    block_transformer: Option<Arc<dyn BlockTransformer>>,
}

impl<P: Into<Path>> AdminBuilder<P> {
    /// Creates a new AdminBuilder with the given path and object store.
    pub fn new(path: P, main_object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            path,
            main_object_store,
            wal_object_store: None,
            wal_admin: None,
            system_clock: Arc::new(DefaultSystemClock::new()),
            rand: Arc::new(DbRand::default()),
            metrics_recorder: Arc::new(NoopMetricsRecorder::new()),
            object_store_max_retries: None,
            #[cfg(feature = "compaction_filters")]
            compaction_filter_supplier: None,
            merge_operator: None,
            block_transformer: None,
        }
    }

    /// Sets the metrics recorder for admin requests and delegated maintenance tasks.
    ///
    /// Direct requests use the `admin` component label. GC and compactor requests
    /// use their own component labels. The default recorder discards all metrics.
    pub fn with_metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = recorder;
        self
    }

    /// Sets the system clock to use for administrative functions.
    pub fn with_system_clock(mut self, system_clock: Arc<dyn SystemClock>) -> Self {
        self.system_clock = system_clock;
        self
    }

    /// Sets the WAL object store to use for administrative functions.
    ///
    /// When configured, administrative operations that need to access WAL data
    /// (such as garbage collection) will use this object store instead of the
    /// main object store.
    pub fn with_wal_object_store(mut self, wal_object_store: Arc<dyn ObjectStore>) -> Self {
        self.wal_object_store = Some(wal_object_store);
        self
    }

    /// Sets the WAL admin API implementation to use for admin operations like db deletion
    /// and cloning. Users should set this if using a custom WAL implementation.
    pub fn with_wal_admin(mut self, wal_admin: Arc<dyn WalAdmin>) -> Self {
        self.wal_admin = Some(wal_admin);
        self
    }

    /// Sets the random number generator to use for randomness.
    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rand = Arc::new(DbRand::new(seed));
        self
    }

    /// Sets the maximum number of wrapper-level retries for each of this admin's
    /// object-store operations, on top of the `object_store` client's own HTTP
    /// retries. Without it, transient errors are retried indefinitely.
    pub fn with_object_store_max_retries(mut self, max_retries: u32) -> Self {
        self.object_store_max_retries = Some(max_retries);
        self
    }

    /// Sets the compaction filter supplier for the compactor run by this admin.
    ///
    /// When running a standalone compactor via [`Admin::run_compactor`], ensure it is
    /// configured with the same filter supplier as the `DbBuilder`.
    #[cfg(feature = "compaction_filters")]
    pub fn with_compaction_filter_supplier(
        mut self,
        supplier: Arc<dyn CompactionFilterSupplier>,
    ) -> Self {
        self.compaction_filter_supplier = Some(supplier);
        self
    }

    /// Sets the merge operator to use when running a compactor.
    pub fn with_merge_operator(mut self, merge_operator: MergeOperatorType) -> Self {
        self.merge_operator = Some(merge_operator);
        self
    }

    /// Sets the block transformer the database's SSTs are written with, so the
    /// compactor and compaction worker this admin runs can read and rewrite them.
    pub fn with_block_transformer(mut self, block_transformer: Arc<dyn BlockTransformer>) -> Self {
        self.block_transformer = Some(block_transformer);
        self
    }

    /// Builds and returns an Admin instance.
    pub fn build(self) -> Admin {
        // Keep raw stores for delegated tasks, which add their own wrappers.
        let recorder =
            MetricsRecorderHelper::new(self.metrics_recorder.clone(), Default::default());
        let retrying_main_object_store = instrumented_retrying_object_store(
            self.main_object_store.clone(),
            &recorder,
            ObjectStoreComponent::Admin,
            ObjectStoreType::Main,
            self.rand.clone(),
            self.system_clock.clone(),
            self.object_store_max_retries,
        );
        let wal = if let Some(admin) = self.wal_admin {
            AdminWal::Custom(admin)
        } else {
            let store = instrumented_retrying_object_store(
                self.wal_object_store
                    .clone()
                    .unwrap_or_else(|| self.main_object_store.clone()),
                &recorder,
                ObjectStoreComponent::Admin,
                ObjectStoreType::Wal,
                self.rand.clone(),
                self.system_clock.clone(),
                self.object_store_max_retries,
            );
            AdminWal::BuiltIn(Arc::new(SlateDbWalAdmin::new(
                store,
                Arc::new(FailPointRegistry::new()),
            )))
        };
        Admin {
            path: self.path.into(),
            main_object_store: self.main_object_store,
            wal_object_store: self.wal_object_store,
            wal,
            retrying_main_object_store,
            system_clock: self.system_clock,
            rand: self.rand,
            metrics_recorder: self.metrics_recorder,
            #[cfg(feature = "compaction_filters")]
            compaction_filter_supplier: self.compaction_filter_supplier,
            merge_operator: self.merge_operator,
            block_transformer: self.block_transformer,
        }
    }
}

/// Builder for creating new GarbageCollector instances.
///
/// This provides a fluent API for configuring a GarbageCollector object.
pub struct GarbageCollectorBuilder<P: Into<Path>> {
    path: P,
    main_object_store: Arc<dyn ObjectStore>,
    wal_object_store: Option<Arc<dyn ObjectStore>>,
    wal_gc: Option<Arc<dyn WalGc>>,
    options: GarbageCollectorOptions,
    gc_filter: Option<Arc<dyn GcFilter>>,
    metrics_recorder: Arc<dyn MetricsRecorder>,
    system_clock: Arc<dyn SystemClock>,
    rand: Arc<DbRand>,
}

impl<P: Into<Path>> GarbageCollectorBuilder<P> {
    pub fn new(path: P, main_object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            path,
            main_object_store,
            wal_object_store: None,
            wal_gc: None,
            options: GarbageCollectorOptions::default(),
            gc_filter: None,
            metrics_recorder: Arc::new(NoopMetricsRecorder::new()),
            system_clock: Arc::new(DefaultSystemClock::default()),
            rand: Arc::new(DbRand::default()),
        }
    }

    /// Converts this builder into one with a concrete `Path` type.
    pub fn into_path_builder(self) -> GarbageCollectorBuilder<Path> {
        GarbageCollectorBuilder {
            path: self.path.into(),
            main_object_store: self.main_object_store,
            wal_object_store: self.wal_object_store,
            wal_gc: self.wal_gc,
            options: self.options,
            gc_filter: self.gc_filter,
            metrics_recorder: self.metrics_recorder,
            system_clock: self.system_clock,
            rand: self.rand,
        }
    }

    /// Sets the options to use for the garbage collector.
    pub fn with_options(mut self, options: GarbageCollectorOptions) -> Self {
        self.options = options;
        self
    }

    /// Sets a garbage-collection filter for deletion candidates.
    ///
    /// The filter receives objects that SlateDB has already determined are
    /// eligible for GC and returns the subset that may be physically deleted.
    pub fn with_gc_filter(mut self, gc_filter: Arc<dyn GcFilter>) -> Self {
        self.gc_filter = Some(gc_filter);
        self
    }

    /// Sets a user-provided metrics recorder for the garbage collector.
    pub fn with_metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = recorder;
        self
    }

    /// Sets the system clock to use for the garbage collector.
    pub fn with_system_clock(mut self, system_clock: Arc<dyn SystemClock>) -> Self {
        self.system_clock = system_clock;
        self
    }

    /// Sets the random number generator seed to use for the garbage collector.
    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rand = Arc::new(DbRand::new(seed));
        self
    }

    /// Sets the WAL object store to use for the garbage collector.
    pub fn with_wal_object_store(mut self, wal_object_store: Arc<dyn ObjectStore>) -> Self {
        self.wal_object_store = Some(wal_object_store);
        self
    }

    pub fn with_wal_gc(mut self, wal_gc: Arc<dyn WalGc>) -> Self {
        self.wal_gc = Some(wal_gc);
        self
    }

    /// Builds a GarbageCollector using pre-existing stores (used by DbBuilder).
    pub(crate) fn build_collector(
        self,
        table_store: Arc<TableStore>,
        wal_store: Arc<WalTableStore>,
        manifest_store: Arc<ManifestStore>,
        compactions_store: Arc<CompactionsStore>,
        object_store: Arc<dyn ObjectStore>,
    ) -> GarbageCollector {
        let recorder = MetricsRecorderHelper::new(
            self.metrics_recorder,
            self.options.metric_level.unwrap_or_default(),
        );
        GarbageCollector::new(
            manifest_store,
            compactions_store,
            table_store,
            wal_store,
            object_store,
            self.options,
            &recorder,
            self.system_clock,
            self.gc_filter,
            self.wal_gc,
        )
    }

    /// Builds and returns a GarbageCollector instance.
    pub fn build(self) -> GarbageCollector {
        let path: Path = self.path.into();
        let recorder = MetricsRecorderHelper::new(
            self.metrics_recorder,
            self.options.metric_level.unwrap_or_default(),
        );
        let retrying_main_object_store = instrumented_retrying_object_store(
            self.main_object_store,
            &recorder,
            ObjectStoreComponent::Gc,
            ObjectStoreType::Main,
            self.rand.clone(),
            self.system_clock.clone(),
            self.options.object_store_max_retries,
        );
        let retrying_wal_object_store = self.wal_object_store.map(|s| {
            instrumented_retrying_object_store(
                s,
                &recorder,
                ObjectStoreComponent::Gc,
                ObjectStoreType::Wal,
                self.rand.clone(),
                self.system_clock.clone(),
                self.options.object_store_max_retries,
            )
        });
        let manifest_store = Arc::new(ManifestStore::new_with_boundary_files(
            &path,
            retrying_main_object_store.clone(),
            self.options.boundary_files_enabled,
        ));
        let compactions_store = Arc::new(CompactionsStore::new_with_boundary_files(
            &path,
            retrying_main_object_store.clone(),
            self.options.boundary_files_enabled,
        ));
        let table_store = Arc::new(TableStore::new(
            retrying_main_object_store.clone(),
            SsTableFormat::default(), // read only SSTs can use default
            path.clone(),
            None, // no need for cache in GC
            TableStoreKind::GC,
            BlockCachePolicy::default(),
        ));
        let wal_store = Arc::new(WalTableStore::new(
            retrying_wal_object_store.unwrap_or_else(|| retrying_main_object_store.clone()),
            SsTableFormat::default(),
            path.clone(),
            TableStoreKind::GC,
        ));
        GarbageCollector::new(
            manifest_store,
            compactions_store,
            table_store,
            wal_store,
            retrying_main_object_store,
            self.options,
            &recorder,
            self.system_clock,
            self.gc_filter,
            self.wal_gc,
        )
    }
}

/// The compactor coordinator handler and optional embedded worker handler produced by
/// [`CompactorBuilder::build_handler`]. Each handler and its receiver must be registered
/// with the task executor in `DbBuilder::build`.
pub(crate) struct CompactorHandlers {
    /// The coordinator event handler.
    pub(crate) handler: Box<dyn MessageHandler<CompactorMessage>>,
    updates: Option<crate::compactor::ManifestUpdates>,
    /// Receiver for the coordinator's messages.
    pub(crate) rx: async_channel::Receiver<CompactorMessage>,
    /// Sender of the coordinator's messages, to wake it before its next tick.
    pub(crate) tx: async_channel::Sender<CompactorMessage>,
    /// The embedded worker handler and its receiver, present when
    /// [`CompactorOptions::worker`] is `Some`.
    pub(crate) worker: Option<(
        CompactionWorkerHandler,
        async_channel::Receiver<WorkerMessage>,
    )>,
}

/// Builder for creating new Compactor instances.
///
/// This provides a fluent API for configuring a Compactor object.
pub struct CompactorBuilder<P: Into<Path>> {
    local_writer: std::sync::Weak<DbInner>,
    path: P,
    main_object_store: Arc<dyn ObjectStore>,
    compaction_runtime: Handle,
    options: CompactorOptions,
    scheduler_supplier: Option<Arc<dyn CompactionSchedulerSupplier>>,
    expected_epoch: Option<u64>,
    rand: Arc<DbRand>,
    metrics_recorder: Arc<dyn MetricsRecorder>,
    system_clock: Arc<dyn SystemClock>,
    closed_result: Arc<dyn ClosedResultWriter>,
    merge_operator: Option<MergeOperatorType>,
    fp_registry: Arc<FailPointRegistry>,
    block_transformer: Option<Arc<dyn BlockTransformer>>,
    filter_policies: Vec<Arc<dyn FilterPolicy>>,
    sst_block_size: Option<SstBlockSize>,
    sst_block_alignment: bool,
    #[cfg(feature = "compaction_filters")]
    compaction_filter_supplier: Option<Arc<dyn CompactionFilterSupplier>>,
}

#[allow(unused)]
impl<P: Into<Path>> CompactorBuilder<P> {
    pub fn new(path: P, main_object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            path,
            main_object_store,
            compaction_runtime: Handle::current(),
            local_writer: std::sync::Weak::new(),
            options: CompactorOptions::default(),
            scheduler_supplier: None,
            expected_epoch: None,
            rand: Arc::new(DbRand::default()),
            metrics_recorder: Arc::new(NoopMetricsRecorder::new()),
            system_clock: Arc::new(DefaultSystemClock::default()),
            closed_result: Arc::new(WatchableOnceCell::new()),
            merge_operator: None,
            fp_registry: Arc::new(FailPointRegistry::new()),
            block_transformer: None,
            filter_policies: default_filter_policies(),
            sst_block_size: None,
            sst_block_alignment: false,
            #[cfg(feature = "compaction_filters")]
            compaction_filter_supplier: None,
        }
    }

    pub fn into_path_builder(self) -> CompactorBuilder<Path> {
        CompactorBuilder {
            local_writer: self.local_writer,
            path: self.path.into(),
            main_object_store: self.main_object_store,
            compaction_runtime: self.compaction_runtime,
            options: self.options,
            scheduler_supplier: self.scheduler_supplier,
            expected_epoch: self.expected_epoch,
            rand: self.rand,
            metrics_recorder: self.metrics_recorder,
            system_clock: self.system_clock,
            closed_result: self.closed_result,
            merge_operator: self.merge_operator,
            fp_registry: self.fp_registry,
            block_transformer: self.block_transformer,
            filter_policies: self.filter_policies,
            sst_block_size: self.sst_block_size,
            sst_block_alignment: self.sst_block_alignment,
            #[cfg(feature = "compaction_filters")]
            compaction_filter_supplier: self.compaction_filter_supplier,
        }
    }

    /// Sets the tokio handle to use for background tasks.
    #[allow(unused)]
    pub fn with_runtime(mut self, compaction_runtime: Handle) -> Self {
        self.compaction_runtime = compaction_runtime;
        self
    }

    /// Sets the options to use for the compactor.
    pub fn with_options(mut self, options: CompactorOptions) -> Self {
        self.options = options;
        self
    }

    /// Attempts to claim compactor epoch `expected_epoch + 1`.
    ///
    /// If a different compactor epoch is observed, startup fails with
    /// [`crate::CloseReason::Fenced`]. Writer epoch changes are tolerated.
    /// Without this option, startup retries claims against newer compactors.
    /// `expected_epoch` must be less than `u64::MAX`.
    pub fn with_expected_epoch(mut self, expected_epoch: u64) -> Self {
        self.expected_epoch = Some(expected_epoch);
        self
    }

    /// Sets a user-provided metrics recorder for the compactor.
    pub fn with_metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = recorder;
        self
    }

    /// Sets the system clock to use for the compactor.
    pub fn with_system_clock(mut self, system_clock: Arc<dyn SystemClock>) -> Self {
        self.system_clock = system_clock;
        self
    }

    /// Creates the random number generator to use for the compactor with given seed.
    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rand = Arc::new(DbRand::new(seed));
        self
    }

    /// Sets the compaction scheduler supplier to use for the compactor.
    pub fn with_scheduler_supplier(
        mut self,
        scheduler_supplier: Arc<dyn CompactionSchedulerSupplier>,
    ) -> Self {
        self.scheduler_supplier = Some(scheduler_supplier);
        self
    }

    /// Sets the merge operator to use for the compactor.
    pub fn with_merge_operator(mut self, merge_operator: MergeOperatorType) -> Self {
        self.merge_operator = Some(merge_operator);
        self
    }

    pub(crate) fn with_fp_registry(mut self, fp_registry: Arc<FailPointRegistry>) -> Self {
        self.fp_registry = fp_registry;
        self
    }

    /// Sets the block transformer to use for the compactor.
    pub fn with_block_transformer(mut self, block_transformer: Arc<dyn BlockTransformer>) -> Self {
        self.block_transformer = Some(block_transformer);
        self
    }

    /// Sets the filter policies used when the compactor rewrites SSTs.
    ///
    /// Must match the writer's `DbBuilder::with_filter_policies` configuration,
    /// otherwise compacted SSTs will be written with different (or no) filter
    /// policies and existing filters may be silently dropped during compaction.
    ///
    /// Defaults to `vec![Arc::new(BloomFilterPolicy::new(10))]`. Pass an
    /// empty vec to disable filters entirely.
    pub fn with_filter_policies(mut self, policies: Vec<Arc<dyn FilterPolicy>>) -> Self {
        self.filter_policies = policies;
        self
    }

    /// Sets the compaction filter supplier for the compactor. The filter supplier
    /// creates filter instances that can inspect, drop, or modify entries during
    /// compaction.
    ///
    /// **Warning:** Enabling compaction filters may affect snapshot consistency.
    /// Use compaction filters only if you know the consequences of using them.
    ///
    /// See [`crate::CompactionFilter`] for detailed documentation, examples, and the
    /// filter API.
    ///
    /// # Arguments
    ///
    /// * `supplier` - An Arc-wrapped compaction filter supplier implementation.
    ///
    /// # Returns
    ///
    /// The builder instance for chaining.
    #[cfg(feature = "compaction_filters")]
    pub fn with_compaction_filter_supplier(
        mut self,
        supplier: Arc<dyn CompactionFilterSupplier>,
    ) -> Self {
        self.compaction_filter_supplier = Some(supplier);
        self
    }

    /// Sets the SST block size the worker uses when it rewrites SSTs.
    ///
    /// Must match the writer's `DbBuilder::with_sst_block_size` configuration
    /// so that SSTs rewritten by the worker are encoded consistently with
    /// those produced by the DB. Defaults to [`SstBlockSize::default`].
    pub fn with_sst_block_size(mut self, block_size: SstBlockSize) -> Self {
        self.sst_block_size = Some(block_size);
        self
    }

    /// Pads every data block of a compacted SST with zeros to the block size
    /// set by [`Self::with_sst_block_size`].
    ///
    /// Defaults to `false`.
    pub fn with_sst_block_alignment(mut self, aligned: bool) -> Self {
        self.sst_block_alignment = aligned;
        self
    }

    /// Builds and returns a Compactor instance.
    pub fn build(self) -> Compactor {
        let path: Path = self.path.into();
        let recorder = MetricsRecorderHelper::new(
            self.metrics_recorder,
            self.options.metric_level.unwrap_or_default(),
        );
        let retrying_main_object_store = instrumented_retrying_object_store(
            self.main_object_store,
            &recorder,
            ObjectStoreComponent::Compactor,
            ObjectStoreType::Main,
            self.rand.clone(),
            self.system_clock.clone(),
            self.options.object_store_max_retries,
        );
        let manifest_store = Arc::new(ManifestStore::new(
            &path,
            retrying_main_object_store.clone(),
        ));
        let compactions_store = Arc::new(CompactionsStore::new(
            &path,
            retrying_main_object_store.clone(),
        ));
        let sst_format = SsTableFormat {
            filter_policies: self.filter_policies.clone(),
            block_transformer: self.block_transformer.clone(),
            block_size: self.sst_block_size.unwrap_or_default().as_bytes(),
            block_alignment: self.sst_block_alignment,
            ..SsTableFormat::default()
        };

        let scheduler_supplier = self
            .scheduler_supplier
            .unwrap_or(Arc::new(SizeTieredCompactionSchedulerSupplier));

        Compactor::new(
            manifest_store,
            compactions_store,
            retrying_main_object_store,
            sst_format,
            path,
            self.options,
            scheduler_supplier,
            self.expected_epoch,
            self.compaction_runtime,
            self.rand,
            &recorder,
            self.system_clock,
            self.fp_registry,
            self.closed_result,
            self.merge_operator,
            #[cfg(feature = "compaction_filters")]
            self.compaction_filter_supplier,
        )
    }

    fn quiet_executor(
        &self,
        store: Arc<TableStore>,
        coordinator: async_channel::Sender<CompactorMessage>,
        stats: Arc<CompactionStats>,
        recorder: &MetricsRecorderHelper,
    ) -> Option<Arc<crate::compactor::QuietExecutor>> {
        use crate::compactor::stats::WorkerStats;
        use crate::compactor_executor::{TokioCompactionExecutor, TokioCompactionExecutorOptions};
        let options = self.options.worker.as_ref()?;
        if !self.options.quiet_embedded || self.options.enable_experimental_incremental_compaction {
            return None;
        }
        let (tx, _) = async_channel::unbounded();
        let executor = TokioCompactionExecutor::new(TokioCompactionExecutorOptions {
            handle: self.compaction_runtime.clone(),
            options: Arc::new(options.clone()),
            worker_tx: tx,
            table_store: store,
            rand: self.rand.clone(),
            stats,
            worker_stats: WorkerStats::new(recorder, crate::compactor_state::EMBEDDED_WORKER_ID),
            clock: self.system_clock.clone(),
            merge_operator: self.merge_operator.clone(),
            #[cfg(feature = "compaction_filters")]
            compaction_filter_supplier: self.compaction_filter_supplier.clone(),
        });
        Some(Arc::new(crate::compactor::QuietExecutor {
            local_writer: self.local_writer.clone(),
            executor,
            poll_worker: Arc::new(false.into()),
            tx: coordinator,
            updates: Default::default(),
        }))
    }

    /// Build a CompactorEventHandler and optionally an embedded worker from this builder's
    /// configuration.
    ///
    /// The embedded worker handler is present when [`CompactorOptions::worker`] is `Some`.
    /// Each handler and its receiver must be registered with the task executor in
    /// DbBuilder::build.
    pub(crate) async fn build_handler(
        self,
        table_store: Arc<TableStore>,
        manifest_store: Arc<ManifestStore>,
        compactions_store: Arc<CompactionsStore>,
        handoff_gate: Option<Arc<HandoffGate>>,
    ) -> Result<CompactorHandlers, SlateDBError> {
        let recorder = MetricsRecorderHelper::new(
            self.metrics_recorder.clone(),
            self.options.metric_level.unwrap_or_default(),
        );
        let (tx, rx) = async_channel::unbounded();
        let stats = Arc::new(CompactionStats::new(&recorder));
        let quiet = self.quiet_executor(table_store.clone(), tx.clone(), stats.clone(), &recorder);
        let options = Arc::new(self.options);
        let scheduler_supplier = self
            .scheduler_supplier
            .unwrap_or(Arc::new(SizeTieredCompactionSchedulerSupplier));
        let scheduler = Arc::from(scheduler_supplier.compaction_scheduler(&options));
        let mut handler = CompactorEventHandler::new(
            manifest_store.clone(),
            compactions_store.clone(),
            options.clone(),
            scheduler,
            self.rand.clone(),
            stats.clone(),
            self.system_clock.clone(),
            recorder.clone(),
            self.expected_epoch,
        )
        .await?;
        handler.has_merge_operator = self.merge_operator.is_some();
        #[cfg(feature = "compaction_filters")]
        {
            handler.compaction_filter_supplier = self.compaction_filter_supplier.clone();
        }
        handler.quiet = quiet.clone();
        if let Some(gate) = handoff_gate.as_ref() {
            handler = handler.with_handoff_gate(Arc::clone(gate));
        }
        let worker = options.worker.clone().map(|worker_options| {
            let (mut worker_handler, worker_rx) = CompactionWorkerHandler::build_worker_handler(
                manifest_store,
                compactions_store,
                table_store,
                Arc::new(worker_options),
                self.compaction_runtime,
                self.rand,
                stats,
                recorder.clone(),
                self.system_clock,
                self.fp_registry,
                self.merge_operator,
                #[cfg(feature = "compaction_filters")]
                self.compaction_filter_supplier,
            );
            worker_handler.poll_enabled = quiet.as_ref().map(|q| q.poll_worker.clone());
            if let Some(gate) = handoff_gate {
                worker_handler = worker_handler.with_handoff_gate(gate);
            }
            (worker_handler, worker_rx)
        });
        Ok(CompactorHandlers {
            updates: quiet.as_ref().map(|q| q.updates.clone()),
            handler: Box::new(handler),
            rx,
            tx,
            worker,
        })
    }

    /// Builds a deferred coordinator handler and optional embedded worker without performing
    /// object-store I/O.
    ///
    /// The coordinator initializes [`crate::compactor_state_protocols::CompactorStateWriter`]
    /// inside its background task before starting ticks. When an embedded worker is enabled, the
    /// worker waits for the coordinator to finish initialization before polling `.compactions`.
    pub(crate) fn build_handler_deferred(
        self,
        table_store: Arc<TableStore>,
        manifest_store: Arc<ManifestStore>,
        compactions_store: Arc<CompactionsStore>,
        handoff_gate: Option<Arc<HandoffGate>>,
    ) -> CompactorHandlers {
        let recorder = MetricsRecorderHelper::new(
            self.metrics_recorder.clone(),
            self.options.metric_level.unwrap_or_default(),
        );
        let (tx, rx) = async_channel::unbounded();
        let stats = Arc::new(CompactionStats::new(&recorder));
        let quiet = self.quiet_executor(table_store.clone(), tx.clone(), stats.clone(), &recorder);
        let options = Arc::new(self.options);
        let scheduler_supplier = self
            .scheduler_supplier
            .unwrap_or(Arc::new(SizeTieredCompactionSchedulerSupplier));
        let scheduler = Arc::from(scheduler_supplier.compaction_scheduler(&options));
        let (ready_tx, ready_rx) = if options.worker.is_some() {
            let (tx, rx) = tokio::sync::watch::channel(false);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let handler = DeferredCompactorEventHandler::new(DeferredCompactorInit {
            has_merge_operator: self.merge_operator.is_some(),
            #[cfg(feature = "compaction_filters")]
            compaction_filter_supplier: self.compaction_filter_supplier.clone(),
            quiet: quiet.clone(),
            manifest_store: manifest_store.clone(),
            compactions_store: compactions_store.clone(),
            options: options.clone(),
            scheduler,
            rand: self.rand.clone(),
            stats: stats.clone(),
            system_clock: self.system_clock.clone(),
            recorder: recorder.clone(),
            expected_epoch: self.expected_epoch,
            ready_tx,
            handoff_gate: handoff_gate.clone(),
        });
        let worker = options.worker.clone().map(|worker_options| {
            let (mut worker_handler, worker_rx) = CompactionWorkerHandler::build_worker_handler(
                manifest_store,
                compactions_store,
                table_store,
                Arc::new(worker_options),
                self.compaction_runtime,
                self.rand,
                stats,
                recorder.clone(),
                self.system_clock,
                self.fp_registry,
                self.merge_operator,
                #[cfg(feature = "compaction_filters")]
                self.compaction_filter_supplier,
            );
            if let Some(ready_rx) = ready_rx {
                worker_handler = worker_handler.with_coordinator_ready(ready_rx);
            }
            worker_handler.poll_enabled = quiet.as_ref().map(|q| q.poll_worker.clone());
            if let Some(gate) = handoff_gate {
                worker_handler = worker_handler.with_handoff_gate(gate);
            }
            (worker_handler, worker_rx)
        });
        CompactorHandlers {
            updates: quiet.as_ref().map(|q| q.updates.clone()),
            handler: Box::new(handler),
            rx,
            tx,
            worker,
        }
    }
}

/// Builder for [`CompactionWorker`].
///
/// Mirrors `CompactorBuilder`: the user supplies a DB path and object store,
/// optionally overrides options/clock/seed/merge operator, then calls
/// [`CompactionWorkerBuilder::build`].
pub struct CompactionWorkerBuilder<P: Into<Path>> {
    path: P,
    main_object_store: Arc<dyn ObjectStore>,
    worker_runtime: Option<Handle>,
    options: CompactionWorkerOptions,
    rand: Arc<DbRand>,
    metrics_recorder: Arc<dyn MetricsRecorder>,
    system_clock: Arc<dyn SystemClock>,
    merge_operator: Option<MergeOperatorType>,
    fp_registry: Arc<FailPointRegistry>,
    block_transformer: Option<Arc<dyn BlockTransformer>>,
    filter_policies: Vec<Arc<dyn FilterPolicy>>,
    sst_block_size: Option<SstBlockSize>,
    sst_block_alignment: bool,
    #[cfg(feature = "compaction_filters")]
    compaction_filter_supplier: Option<Arc<dyn CompactionFilterSupplier>>,
}

impl<P: Into<Path>> CompactionWorkerBuilder<P> {
    pub fn new(path: P, main_object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            path,
            main_object_store,
            worker_runtime: None,
            options: CompactionWorkerOptions::default(),
            rand: Arc::new(DbRand::default()),
            metrics_recorder: Arc::new(NoopMetricsRecorder::new()),
            system_clock: Arc::new(DefaultSystemClock::default()),
            merge_operator: None,
            fp_registry: Arc::new(FailPointRegistry::new()),
            block_transformer: None,
            filter_policies: default_filter_policies(),
            sst_block_size: None,
            sst_block_alignment: false,
            #[cfg(feature = "compaction_filters")]
            compaction_filter_supplier: None,
        }
    }

    pub fn with_options(mut self, options: CompactionWorkerOptions) -> Self {
        self.options = options;
        self
    }

    pub fn with_runtime(mut self, runtime: Handle) -> Self {
        self.worker_runtime = Some(runtime);
        self
    }

    pub fn with_system_clock(mut self, system_clock: Arc<dyn SystemClock>) -> Self {
        self.system_clock = system_clock;
        self
    }

    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rand = Arc::new(DbRand::new(seed));
        self
    }

    pub fn with_metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = recorder;
        self
    }

    pub fn with_merge_operator(mut self, merge_operator: MergeOperatorType) -> Self {
        self.merge_operator = Some(merge_operator);
        self
    }

    /// Sets the block transformer the worker uses when reading and rewriting
    /// SSTs during compaction.
    ///
    /// Must match the writer's `DbBuilder::with_block_transformer` configuration.
    /// Without it the worker reads and writes SST blocks untransformed, so a DB
    /// configured with a transformer (e.g. encryption) cannot offload compaction
    /// to standalone workers.
    pub fn with_block_transformer(mut self, block_transformer: Arc<dyn BlockTransformer>) -> Self {
        self.block_transformer = Some(block_transformer);
        self
    }

    /// Sets the filter policies the worker uses when it rewrites SSTs.
    ///
    /// Must match the writer's `DbBuilder::with_filter_policies` configuration,
    /// otherwise compacted SSTs will be written with different (or no) filter
    /// policies and existing filters may be silently dropped during compaction.
    ///
    /// Defaults to `vec![Arc::new(BloomFilterPolicy::new(10))]`. Pass an
    /// empty vec to disable filters entirely.
    pub fn with_filter_policies(mut self, policies: Vec<Arc<dyn FilterPolicy>>) -> Self {
        self.filter_policies = policies;
        self
    }

    /// Sets the SST block size the worker uses when it rewrites SSTs.
    ///
    /// Must match the writer's `DbBuilder::with_sst_block_size` configuration
    /// so that SSTs rewritten by the worker are encoded consistently with
    /// those produced by the DB. Defaults to [`SstBlockSize::default`].
    pub fn with_sst_block_size(mut self, block_size: SstBlockSize) -> Self {
        self.sst_block_size = Some(block_size);
        self
    }

    /// Pads every data block of a compacted SST with zeros to the block size
    /// set by [`Self::with_sst_block_size`].
    ///
    /// Defaults to `false`.
    pub fn with_sst_block_alignment(mut self, aligned: bool) -> Self {
        self.sst_block_alignment = aligned;
        self
    }

    #[cfg(feature = "compaction_filters")]
    pub fn with_compaction_filter_supplier(
        mut self,
        supplier: Arc<dyn CompactionFilterSupplier>,
    ) -> Self {
        self.compaction_filter_supplier = Some(supplier);
        self
    }

    pub async fn build(self) -> Result<CompactionWorker, crate::Error> {
        validate_block_alignment(self.sst_block_alignment, self.options.compression_codec)?;
        let path: Path = self.path.into();
        let recorder = MetricsRecorderHelper::new(
            self.metrics_recorder,
            self.options.metric_level.unwrap_or_default(),
        );
        let retrying_main_object_store = instrumented_retrying_object_store(
            self.main_object_store,
            &recorder,
            ObjectStoreComponent::Compactor,
            ObjectStoreType::Main,
            self.rand.clone(),
            self.system_clock.clone(),
            self.options.object_store_max_retries,
        );
        let manifest_store = Arc::new(ManifestStore::new(
            &path,
            retrying_main_object_store.clone(),
        ));
        let compactions_store = Arc::new(CompactionsStore::new(
            &path,
            retrying_main_object_store.clone(),
        ));
        // Resolve SSTs borrowed from other databases (clones/unions). The
        // external_dbs list is only written when the clone or union manifest is
        // created and only shrinks afterwards, so a snapshot taken at startup
        // covers every SST a later compaction job can reference.
        let external_ssts =
            match StoredManifest::try_load(manifest_store.clone(), self.system_clock.clone())
                .await?
            {
                Some(manifest) => manifest.manifest().external_ssts(),
                None => HashMap::new(),
            };
        let path_resolver = PathResolver::new_with_external_ssts(path, external_ssts);
        let table_store = Arc::new(TableStore::new_with_fp_registry(
            retrying_main_object_store,
            SsTableFormat {
                filter_policies: self.filter_policies.clone(),
                block_transformer: self.block_transformer.clone(),
                block_size: self.sst_block_size.unwrap_or_default().as_bytes(),
                min_filter_keys: self.options.min_filter_keys,
                compression_codec: self.options.compression_codec,
                block_alignment: self.sst_block_alignment,
                ..SsTableFormat::default()
            },
            path_resolver,
            self.fp_registry.clone(),
            None,
            TableStoreKind::Compactor,
            BlockCachePolicy::default(),
        ));
        let stats = Arc::new(CompactionStats::new(&recorder));
        let worker_runtime = self.worker_runtime.unwrap_or_else(Handle::current);
        let options = Arc::new(self.options);
        let closed_result: Arc<dyn ClosedResultWriter> = Arc::new(WatchableOnceCell::new());
        let task_executor = Arc::new(MessageHandlerExecutor::new(
            closed_result,
            self.system_clock.clone(),
        ));
        let (handler, rx) = CompactionWorkerHandler::build_worker_handler(
            manifest_store,
            compactions_store,
            table_store,
            options,
            worker_runtime,
            self.rand,
            stats,
            recorder,
            self.system_clock,
            self.fp_registry,
            self.merge_operator,
            #[cfg(feature = "compaction_filters")]
            self.compaction_filter_supplier,
        );
        task_executor
            .add_handler(
                COMPACTION_WORKER_TASK_NAME.to_string(),
                Box::new(handler),
                rx,
                &Handle::current(),
            )
            .expect("failed to spawn compaction worker task");
        Ok(CompactionWorker::new(task_executor))
    }
}

/// Builder for creating new DbReader instances.
///
/// This provides a fluent API for configuring a DbReader object.
/// It separates the concerns of configuration options (DbReaderOptions) and components.
///
/// # Examples
///
/// Basic usage:
///
/// ```
/// use slatedb::{Db, DbReader, Error};
/// use slatedb::object_store::{ObjectStore, memory::InMemory};
/// use std::sync::Arc;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Error> {
///     let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
///     // First create a database
///     let db = Db::open("test_db", Arc::clone(&object_store)).await?;
///     db.close().await?;
///     // Then open a reader
///     let reader = DbReader::builder("test_db", object_store)
///         .build()
///         .await?;
///     Ok(())
/// }
/// ```
///
/// With custom options:
///
/// ```
/// use slatedb::{Db, DbReader, config::DbReaderOptions, Error};
/// use slatedb::object_store::{ObjectStore, memory::InMemory};
/// use std::sync::Arc;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Error> {
///     let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
///     // First create a database
///     let db = Db::open("test_db", Arc::clone(&object_store)).await?;
///     db.close().await?;
///     // Then open a reader with custom options
///     let reader = DbReader::builder("test_db", object_store)
///         .with_options(DbReaderOptions {
///             manifest_poll_interval: std::time::Duration::from_secs(5),
///             ..Default::default()
///         })
///         .build()
///         .await?;
///     Ok(())
/// }
/// ```
pub struct DbReaderBuilder<P: Into<Path>> {
    path: P,
    object_store: Arc<dyn ObjectStore>,
    wal_object_store: Option<Arc<dyn ObjectStore>>,
    wal_reader: Option<Arc<dyn wal::WalReader>>,
    /// `None` selects the default cache. `build` creates it, so a caller that sets its own cache
    /// does not pay to create the default one.
    db_cache: Option<Option<DbCacheAndScope>>,
    mode: DbReaderMode,
    merge_operator: Option<MergeOperatorType>,
    block_transformer: Option<Arc<dyn BlockTransformer>>,
    filter_policies: Vec<Arc<dyn FilterPolicy>>,
    segment_extractor: Option<Arc<dyn crate::prefix_extractor::PrefixExtractor>>,
    options: DbReaderOptions,
    system_clock: Arc<dyn SystemClock>,
    rand: Arc<DbRand>,
    metrics_recorder: Arc<dyn MetricsRecorder>,
    write_observer: Option<Box<dyn WriteObserver>>,
    checkpoint_state: Option<crate::checkpoint::CheckpointState>,
}

impl<P: Into<Path>> DbReaderBuilder<P> {
    /// Creates a new DbReaderBuilder with the given path and object store.
    pub fn new(path: P, object_store: Arc<dyn ObjectStore>) -> Self {
        Self {
            path,
            object_store,
            wal_object_store: None,
            wal_reader: None,
            db_cache: None,
            mode: DbReaderMode::default(),
            merge_operator: None,
            block_transformer: None,
            filter_policies: default_filter_policies(),
            segment_extractor: None,
            options: DbReaderOptions::default(),
            system_clock: Arc::new(DefaultSystemClock::default()),
            rand: Arc::new(DbRand::default()),
            metrics_recorder: Arc::new(NoopMetricsRecorder::new()),
            write_observer: None,
            checkpoint_state: None,
        }
    }

    /// Sets how the reader chooses and refreshes database state.
    pub fn with_reader_mode(mut self, mode: DbReaderMode) -> Self {
        self.mode = mode;
        self
    }

    /// Opens the reader on a checkpoint that a [`crate::Db`] in this process holds in memory.
    ///
    /// Get `state` from [`crate::Db::checkpoint_state`]. This call sets the reader mode to
    /// [`DbReaderMode::Checkpoint`] for the checkpoint in `state`. [`Self::build`] then reads no
    /// manifest from object storage. If a later [`Self::with_reader_mode`] call selects another
    /// mode, `build` ignores `state`.
    ///
    /// `build` returns an error if `state` comes from a database at another path.
    pub fn with_checkpoint_state(mut self, state: crate::checkpoint::CheckpointState) -> Self {
        self.mode = DbReaderMode::Checkpoint(state.checkpoint.id);
        self.checkpoint_state = Some(state);
        self
    }

    /// Sets a separate object store for the WAL.
    /// Use this when the database was configured with a separate WAL object store.
    pub fn with_wal_object_store(mut self, wal_object_store: Arc<dyn ObjectStore>) -> Self {
        self.wal_object_store = Some(wal_object_store);
        self
    }

    /// Sets the WAL reader used to replay WAL rows. Use this to plug in a custom
    /// WAL implementation. SlateDB's object-store-backed WAL is used by default.
    pub fn with_wal_reader(mut self, wal_reader: Arc<dyn wal::WalReader>) -> Self {
        self.wal_reader = Some(wal_reader);
        self
    }

    /// Sets the merge operator to use when reading merge operands.
    pub fn with_merge_operator(mut self, merge_operator: MergeOperatorType) -> Self {
        self.merge_operator = Some(merge_operator);
        self
    }

    /// Sets the segment extractor (RFC-0024). When configured, the reader
    /// re-derives each WAL-replayed entry's segment prefix so that in-memory
    /// segments are reported via [`DbReader::subscribe`]. Must match the
    /// extractor the database was created with.
    pub fn with_segment_extractor(
        mut self,
        extractor: Arc<dyn crate::prefix_extractor::PrefixExtractor>,
    ) -> Self {
        self.segment_extractor = Some(extractor);
        self
    }

    /// Sets the options to use for the reader.
    pub fn with_options(mut self, options: DbReaderOptions) -> Self {
        self.options = options;
        self
    }

    /// Sets the cache to use for the database for caching sst blocks
    ///
    /// SlateDB uses a cache to efficiently store and retrieve blocks and SST metadata locally.
    /// [`slatedb::db_cache::SplitCache`] is used by default.
    ///
    /// A cache passed in here remains owned by the caller: it is safe to share it across
    /// multiple `Db`/`DbReader` instances, and [`DbReader::close`](crate::DbReader::close)
    /// will *not* close it. Call [`DbCache::close`] yourself after closing every database
    /// that uses it.
    ///
    /// `db_cache_id` isolates this reader's entries from any other `Db`/`DbReader` sharing
    /// the same cache. Pass the same id as the `Db` it's reading, or the same ID as a prior open
    /// of this same reader, to share/recover persisted entries.
    pub fn with_db_cache(mut self, db_cache: Arc<dyn DbCache>, db_cache_id: u64) -> Self {
        // Wrap so Db::close()/DbReader::close() can't close a cache the
        // caller owns and may be sharing with other instances.
        self.db_cache = Some(Some(DbCacheAndScope::new(
            Arc::new(UnownedDbCache::new(db_cache)),
            db_cache_id,
        )));
        self
    }

    /// Disables the sst block/metadata cache
    pub fn with_db_cache_disabled(mut self) -> Self {
        self.db_cache = Some(None);
        self
    }

    /// Sets the system clock to use for the reader.
    pub fn with_system_clock(mut self, system_clock: Arc<dyn SystemClock>) -> Self {
        self.system_clock = system_clock;
        self
    }

    /// Sets the seed to use for the reader's random number generator.
    /// All random behavior in SlateDB will use random number generators
    /// based off of this seed.
    ///
    /// If not set, SlateDB uses the OS's random number generator to generate a seed.
    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rand = Arc::new(DbRand::new(seed));
        self
    }

    /// Sets the metrics recorder to use for the reader.
    pub fn with_metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = recorder;
        self
    }

    /// Sets the block transformer to use for the database. The block transformer
    /// allows custom encoding/decoding of block data before storage and after
    /// retrieval. This can be used for encryption or other transformations.
    ///
    /// The transformer is applied after compression on write and before
    /// decompression on read. The checksum is calculated on the transformed data.
    ///
    /// # Arguments
    ///
    /// * `block_transformer` - An Arc-wrapped block transformer implementation.
    ///
    /// # Returns
    ///
    /// The builder instance for chaining.
    pub fn with_block_transformer(mut self, block_transformer: Arc<dyn BlockTransformer>) -> Self {
        self.block_transformer = Some(block_transformer);
        self
    }

    /// Sets the filter policies used when decoding SST filter blocks.
    ///
    /// Must match (or be a superset of) the writer's policies so that any
    /// filter sub-block in an SST can be decoded. Unrecognized policy names
    /// are silently dropped: the SST is still readable, just without the
    /// skipped filter.
    ///
    /// Defaults to `vec![Arc::new(BloomFilterPolicy::new(10))]`.
    pub fn with_filter_policies(mut self, policies: Vec<Arc<dyn FilterPolicy>>) -> Self {
        self.filter_policies = policies;
        self
    }

    /// Attaches a synchronous [`WriteObserver`] that receives replayed WAL writes, and the changed
    /// ranges of unreplayed L0 SSTs and drained segments, on the manifest poller task.
    ///
    /// SlateDB owns the observer and drops it when the reader stops. See [`crate::write_observer`]
    /// for lifecycle and threading guarantees.
    pub fn with_write_observer(mut self, observer: Box<dyn WriteObserver>) -> Self {
        self.write_observer = Some(observer);
        self
    }

    /// Open a cell with a fixed key layout. Hand out only authorized namespace handles.
    pub async fn build_cell(
        self,
        layout: crate::NamespaceLayout,
    ) -> Result<crate::Cell<DbReader>, crate::Error> {
        if self.segment_extractor.is_some() {
            return Err(crate::Error::invalid(
                "a cell controls segment routing".into(),
            ));
        }
        let db = self
            .with_segment_extractor(Arc::new(crate::namespace::Routing(layout)))
            .build_inner()
            .await?;
        Ok(crate::Cell::new(db, layout))
    }

    /// Builds and returns a DbReader instance.
    pub async fn build(self) -> Result<DbReader, crate::Error> {
        crate::namespace::check_custom_extractor(self.segment_extractor.as_deref())?;
        self.build_inner().await
    }

    async fn build_inner(self) -> Result<DbReader, crate::Error> {
        let path = self.path.into();
        let recorder = MetricsRecorderHelper::new(
            self.metrics_recorder,
            self.options.metric_level.unwrap_or_default(),
        );
        // TODO: proper URI generation, for now it works just as a flag
        let wal_object_store_uri = self.wal_object_store.as_ref().map(|_| String::new());
        let retrying_object_store = instrumented_retrying_object_store(
            self.object_store,
            &recorder,
            ObjectStoreComponent::Reader,
            ObjectStoreType::Main,
            self.rand.clone(),
            self.system_clock.clone(),
            self.options.object_store_max_retries,
        );

        let retrying_wal_object_store = self.wal_object_store.map(|wal_object_store| {
            instrumented_retrying_object_store(
                wal_object_store,
                &recorder,
                ObjectStoreComponent::Reader,
                ObjectStoreType::Wal,
                self.rand.clone(),
                self.system_clock.clone(),
                self.options.object_store_max_retries,
            )
        });
        let wal_object_store = retrying_wal_object_store
            .clone()
            .unwrap_or_else(|| retrying_object_store.clone());

        // Validate WAL object store configuration.
        let manifest_store = Arc::new(ManifestStore::new(&path, retrying_object_store.clone()));
        let checkpoint_state = self
            .checkpoint_state
            .filter(|state| self.mode == DbReaderMode::Checkpoint(state.checkpoint.id));
        let (initial, external_ssts) = match checkpoint_state {
            // The writer in this process holds the manifest, so read none.
            Some(state) => {
                if state.path != path {
                    return Err(SlateDBError::CheckpointStatePathMismatch {
                        state_path: state.path,
                        reader_path: path,
                    }
                    .into());
                }
                let manifest = &state.manifest.manifest;
                manifest
                    .core
                    .validate_wal_object_store_uri(wal_object_store_uri.as_deref())?;
                let external_ssts = manifest.external_ssts();
                (Some(ReaderManifest::Seeded(state)), external_ssts)
            }
            None => {
                let latest = StoredManifest::try_load(
                    Arc::clone(&manifest_store),
                    self.system_clock.clone(),
                )
                .await?;
                match latest {
                    Some(latest) => {
                        latest
                            .db_state()
                            .validate_wal_object_store_uri(wal_object_store_uri.as_deref())?;
                        // Resolve external SSTs against the manifest the reader will actually
                        // read from: the pinned checkpoint's manifest when a checkpoint id is
                        // given (compaction may have pruned re-localized external SSTs from
                        // the latest manifest), and the latest manifest otherwise.
                        let checkpoint_manifest = match self.mode {
                            DbReaderMode::Checkpoint(checkpoint_id) => {
                                let checkpoint =
                                    latest
                                        .db_state()
                                        .find_checkpoint(checkpoint_id)
                                        .ok_or(SlateDBError::CheckpointMissing(checkpoint_id))?;
                                if checkpoint.manifest_id == latest.id() {
                                    None
                                } else {
                                    let id = checkpoint.manifest_id;
                                    let manifest = manifest_store.read_manifest(id).await?;
                                    Some(Box::new(VersionedManifest::from_manifest(id, manifest)))
                                }
                            }
                            DbReaderMode::ManagedCheckpoint | DbReaderMode::FollowLatest => None,
                        };
                        let external_ssts = checkpoint_manifest
                            .as_ref()
                            .map_or(latest.manifest(), |m| &m.manifest)
                            .external_ssts();
                        let initial = ReaderManifest::Loaded {
                            latest: Box::new(latest),
                            checkpoint_manifest,
                        };
                        (Some(initial), external_ssts)
                    }
                    None => (None, HashMap::new()),
                }
            }
        };

        let db_cache = self.db_cache.unwrap_or_else(default_db_cache);
        let wrapped_cache = db_cache.as_ref().map(|db_cache| {
            Arc::new(DbCacheWrapper::new(
                db_cache.cache.clone(),
                &recorder,
                self.system_clock.clone(),
                db_cache.db_cache_id,
            )) as Arc<dyn DbCache>
        });

        let sst_format = SsTableFormat {
            filter_policies: self.filter_policies,
            block_transformer: self.block_transformer,
            ..SsTableFormat::default()
        };
        let path_resolver = PathResolver::new_with_external_ssts(path, external_ssts);
        let fp_registry = Arc::new(FailPointRegistry::new());
        let table_store = Arc::new(TableStore::new_with_fp_registry(
            retrying_object_store,
            sst_format.clone(),
            path_resolver.clone(),
            Arc::clone(&fp_registry),
            wrapped_cache,
            TableStoreKind::Reader,
            BlockCachePolicy::default(),
        ));
        let wal_store = Arc::new(WalTableStore::new_with_fp_registry(
            wal_object_store,
            sst_format,
            path_resolver,
            fp_registry,
            TableStoreKind::Reader,
        ));

        let Some(initial) = initial else {
            // No manifest exists. `open_internal` reports the error.
            return DbReader::open_internal(
                manifest_store,
                table_store,
                wal_store,
                self.mode,
                self.wal_reader,
                self.merge_operator,
                self.segment_extractor,
                self.options,
                self.system_clock,
                self.rand,
                recorder,
                self.write_observer,
            )
            .await
            .map_err(crate::Error::from);
        };
        DbReader::open_with_manifest(
            manifest_store,
            table_store,
            wal_store,
            self.mode,
            self.wal_reader,
            self.merge_operator,
            self.segment_extractor,
            self.options,
            self.system_clock,
            self.rand,
            recorder,
            self.write_observer,
            initial,
        )
        .await
        .map_err(crate::Error::from)
    }
}

fn default_filter_policies() -> Vec<Arc<dyn FilterPolicy>> {
    vec![Arc::new(BloomFilterPolicy::new(10))]
}

fn default_db_cache() -> Option<DbCacheAndScope> {
    let block_cache = default_block_cache();
    let meta_cache = default_meta_cache();
    let cache = Arc::new(
        SplitCache::new()
            .with_block_cache(block_cache)
            .with_meta_cache(meta_cache)
            .build(),
    ) as Arc<dyn DbCache>;
    Some(DbCacheAndScope::new(cache, 0))
}

/// Specifies the source database and checkpoint for a clone operation.
pub struct CloneSourceSpec<R: RangeBounds<Bytes> + Clone = (Bound<Bytes>, Bound<Bytes>)> {
    /// Path to the parent/source database.
    pub path: Path,
    /// Optional checkpoint ID to clone from. If None, the latest state is used.
    pub checkpoint: Option<Uuid>,
    /// Optional range to limit the visible keys in the source database.
    pub projection_range: Option<R>,
}

impl<R: RangeBounds<Bytes> + Clone> Clone for CloneSourceSpec<R> {
    fn clone(&self) -> Self {
        CloneSourceSpec {
            path: self.path.clone(),
            checkpoint: self.checkpoint,
            projection_range: self.projection_range.clone(),
        }
    }
}

impl<R: RangeBounds<Bytes> + Clone> CloneSourceSpec<R> {
    /// Set the visible range to limit the keys visible in the source database.
    pub fn with_projection_range(mut self, range: R) -> Self {
        self.projection_range = Some(range);
        self
    }
}

impl CloneSourceSpec<(Bound<Bytes>, Bound<Bytes>)> {
    /// Create a new clone source pointing to the latest state of a database.
    pub fn new<P: Into<Path>>(path: P) -> Self {
        CloneSourceSpec {
            path: path.into(),
            checkpoint: None,
            projection_range: None,
        }
    }

    /// Create a new clone source pointing to a specific checkpoint.
    pub fn with_checkpoint<P: Into<Path>>(path: P, checkpoint: Uuid) -> Self {
        CloneSourceSpec {
            path: path.into(),
            checkpoint: Some(checkpoint),
            projection_range: None,
        }
    }
}

/// A builder for configuring database clone operations.
pub struct CloneBuilder<R: RangeBounds<Bytes> + Clone = (Bound<Bytes>, Bound<Bytes>)> {
    clone_path: Path,
    sources: Vec<CloneSourceSpec<R>>,
    object_store: Arc<dyn ObjectStore>,
    wal_object_store: Option<Arc<dyn ObjectStore>>,
    wal_admin: Option<Arc<dyn WalAdmin>>,
    system_clock: Option<Arc<dyn SystemClock>>,
    rand: Option<Arc<DbRand>>,
    projection_range: Option<R>,
    segment_filter: Option<SegmentFilterFn>,
    segment_projection: Option<SegmentProjectionFn>,
}

impl<R: RangeBounds<Bytes> + Clone> CloneBuilder<R> {
    pub(crate) fn new(
        clone_path: Path,
        source: CloneSourceSpec<R>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Self {
        CloneBuilder {
            clone_path,
            sources: vec![source],
            object_store,
            wal_object_store: None,
            wal_admin: None,
            system_clock: None,
            rand: None,
            projection_range: None,
            segment_filter: None,
            segment_projection: None,
        }
    }

    pub fn with_clone_path(mut self, clone_path: Path) -> Self {
        self.clone_path = clone_path;
        self
    }

    pub fn with_source(mut self, source: CloneSourceSpec<R>) -> Self {
        self.sources.push(source);
        self
    }

    pub fn with_object_store(mut self, object_store: Arc<dyn ObjectStore>) -> Self {
        self.object_store = object_store;
        self
    }

    pub fn with_wal_object_store(mut self, wal_object_store: Arc<dyn ObjectStore>) -> Self {
        self.wal_object_store = Some(wal_object_store);
        self
    }

    pub fn with_wal_admin(mut self, wal_admin: Arc<dyn WalAdmin>) -> Self {
        self.wal_admin = Some(wal_admin);
        self
    }

    pub fn with_projection_range(mut self, projection_range: Option<R>) -> Self {
        self.projection_range = projection_range;
        self
    }

    /// Restrict the clone to segments for which `f` returns `true`. The
    /// unsegmented LSM tree participates as a logical segment with the empty
    /// prefix `b""`, so e.g. `|p| !p.is_empty()` keeps only named segments
    /// and `|p| p.is_empty()` keeps only the unsegmented tree.
    pub fn with_segment_filter<F>(mut self, f: F) -> Self
    where
        F: Fn(&[u8]) -> bool + Send + Sync + 'static,
    {
        self.segment_filter = Some(Arc::new(f));
        self
    }

    /// Set a per-segment projection range. `f` receives each segment's prefix
    /// and returns the range to retain. The returned range's bounded ends must
    /// fall within `[prefix, prefix++)`; `Unbounded` ends resolve to the
    /// segment edges. The result is intersected with any global
    /// `projection_range`. Empty returned ranges surface as
    /// `SlateDBError::InvalidProjection`.
    pub fn with_segment_projection<F, Range>(mut self, f: F) -> Self
    where
        F: Fn(&[u8]) -> Range + Send + Sync + 'static,
        Range: RangeBounds<Bytes>,
    {
        self.segment_projection = Some(Arc::new(move |prefix| {
            let r = f(prefix);
            crate::bytes_range::BytesRange::try_new(
                r.start_bound().cloned(),
                r.end_bound().cloned(),
            )
            .ok_or_else(|| SlateDBError::InvalidProjection {
                prefix: Bytes::copy_from_slice(prefix),
                reason: "empty range".into(),
            })
        }));
        self
    }

    pub fn with_system_clock(mut self, system_clock: Arc<dyn SystemClock>) -> Self {
        self.system_clock = Some(system_clock);
        self
    }

    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rand = Some(Arc::new(DbRand::new(seed)));
        self
    }

    /// Build and execute the clone operation.
    pub async fn build(self) -> Result<(), crate::Error> {
        let fp_registry = Arc::new(FailPointRegistry::new());
        let wal_admin = if let Some(wal_admin) = self.wal_admin {
            wal_admin
        } else {
            Arc::new(SlateDbWalAdmin::new(
                self.wal_object_store.unwrap_or(self.object_store.clone()),
                fp_registry.clone(),
            ))
        };
        crate::clone::create_clone(
            self.sources,
            self.clone_path,
            self.object_store,
            wal_admin,
            fp_registry,
            self.system_clock
                .unwrap_or_else(|| Arc::new(DefaultSystemClock::new())),
            self.rand.unwrap_or_else(|| Arc::new(Default::default())),
            self.projection_range,
            self.segment_filter,
            self.segment_projection,
        )
        .await
        .map_err(crate::Error::from)
    }
}

fn instrumented_retrying_object_store(
    object_store: Arc<dyn ObjectStore>,
    recorder: &MetricsRecorderHelper,
    component: ObjectStoreComponent,
    store_type: ObjectStoreType,
    rand: Arc<DbRand>,
    system_clock: Arc<dyn SystemClock>,
    max_retries: Option<u32>,
) -> Arc<dyn ObjectStore> {
    let instrumented: Arc<dyn ObjectStore> = Arc::new(InstrumentedObjectStore::new(
        object_store,
        recorder,
        component,
        store_type,
    ));
    Arc::new(RetryingObjectStore::new(
        instrumented,
        rand,
        system_clock,
        max_retries,
    ))
}

#[allow(unreachable_code)]
pub(crate) fn default_block_cache() -> Option<Arc<dyn DbCache>> {
    #[cfg(feature = "foyer")]
    {
        return Some(Arc::new(crate::db_cache::foyer::FoyerCache::new_with_opts(
            crate::db_cache::foyer::FoyerCacheOptions {
                max_capacity: crate::db_cache::DEFAULT_BLOCK_CACHE_CAPACITY,
                ..Default::default()
            },
        )));
    }
    #[cfg(feature = "moka")]
    {
        return Some(Arc::new(crate::db_cache::moka::MokaCache::new_with_opts(
            crate::db_cache::moka::MokaCacheOptions {
                max_capacity: crate::db_cache::DEFAULT_BLOCK_CACHE_CAPACITY,
                time_to_live: None,
                time_to_idle: None,
            },
        )));
    }
    None
}

#[allow(unreachable_code)]
pub(crate) fn default_meta_cache() -> Option<Arc<dyn DbCache>> {
    #[cfg(feature = "foyer")]
    {
        return Some(Arc::new(crate::db_cache::foyer::FoyerCache::new_with_opts(
            crate::db_cache::foyer::FoyerCacheOptions {
                max_capacity: crate::db_cache::DEFAULT_META_CACHE_CAPACITY,
                ..Default::default()
            },
        )));
    }
    #[cfg(feature = "moka")]
    {
        return Some(Arc::new(crate::db_cache::moka::MokaCache::new_with_opts(
            crate::db_cache::moka::MokaCacheOptions {
                max_capacity: crate::db_cache::DEFAULT_META_CACHE_CAPACITY,
                time_to_live: None,
                time_to_idle: None,
            },
        )));
    }
    None
}

#[cfg(test)]
mod tests {
    use crate::config::{
        CompactionWorkerOptions, CompactorOptions, EpochClaim, GarbageCollectorOptions,
        MetricLevel, Settings,
    };
    use crate::error::ErrorKind;
    use crate::garbage_collector::stats::GC_COUNT;
    use crate::instrumented_object_store::stats::REQUEST_COUNT as OBJECT_STORE_REQUEST_COUNT;
    use crate::manifest::store::{ManifestStore, StoredManifest};
    use crate::test_utils::FlakyObjectStore;
    use crate::wal::test_utils::FakeWalWriter;
    use crate::wal::{
        WalError, WalIterator, WalRows, WriterInit, WriterInitResult, WriterManifest,
    };
    use crate::CompactionWorkerBuilder;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::ObjectStore;
    use slatedb_common::clock::DefaultSystemClock;
    use slatedb_common::metrics::{
        lookup_metric, lookup_metric_with_labels, DefaultMetricsRecorder, MetricsRecorderHelper,
    };
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    // Aliased because `tempfile::Builder` is also used below.
    use tokio::runtime::{Builder as RuntimeBuilder, Runtime};

    struct EmptyWalIterator;

    #[async_trait::async_trait]
    impl WalIterator for EmptyWalIterator {
        async fn next(&mut self) -> Result<Option<WalRows>, WalError> {
            Ok(None)
        }
    }

    struct RecordingWriterInit {
        called: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl WriterInit for RecordingWriterInit {
        async fn fence_and_init(
            &self,
            manifest: &mut WriterManifest,
        ) -> Result<WriterInitResult, WalError> {
            self.called.store(true, Ordering::Relaxed);
            Ok(WriterInitResult {
                replay_iterator: Box::new(EmptyWalIterator),
                wal_writer: Box::new(FakeWalWriter::new(manifest.replay_after_wal_id())),
            })
        }
    }

    fn object_store_labels(
        component: &'static str,
        store_type: &'static str,
        op: &'static str,
        api: &'static str,
    ) -> [(&'static str, &'static str); 4] {
        [
            ("component", component),
            ("store_type", store_type),
            ("op", op),
            ("api", api),
        ]
    }

    fn assert_debug_metric_registered(
        recorder: &DefaultMetricsRecorder,
        helper: MetricsRecorderHelper,
        name: &str,
    ) {
        let counter = helper.counter(name).level(MetricLevel::Debug).register();
        counter.increment(1);
        assert_eq!(lookup_metric(recorder, name), Some(1));
    }

    #[tokio::test]
    async fn test_expected_writer_epoch_returns_closed_fenced() {
        let result = crate::Db::builder("epoch-mismatch", Arc::new(InMemory::new()))
            .with_epoch_claim(EpochClaim::ExpectCurrent(1))
            .build()
            .await;

        assert!(matches!(
            result,
            Err(error) if error.kind() == ErrorKind::Closed(crate::CloseReason::Fenced)
        ));
    }

    #[tokio::test]
    async fn test_assigned_writer_epoch_fences_writers_with_lower_epochs() {
        let path = "test_assigned_writer_epoch_fences_writers_with_lower_epochs";
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let manifest_store = ManifestStore::new(&Path::from(path), object_store.clone());
        let open = |epoch: u64| {
            crate::Db::builder(path, object_store.clone())
                .with_epoch_claim(EpochClaim::AssignIfGreater(epoch))
                .build()
        };

        // The assigned epoch can skip values.
        let db1 = open(7).await.unwrap();
        let manifest = manifest_store.read_latest_manifest().await.unwrap();
        assert_eq!(manifest.writer_epoch(), 7);
        db1.put(b"k1", b"v1")
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();

        // A claim fails if the epoch is not greater than the stored epoch.
        for epoch in [3, 7] {
            let result = open(epoch).await;
            assert!(matches!(
                result,
                Err(error) if error.kind() == ErrorKind::Closed(crate::CloseReason::Fenced)
            ));
        }
        db1.put(b"k2", b"v2")
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();

        // A greater epoch fences the current writer.
        let db2 = open(9).await.unwrap();
        let manifest = manifest_store.read_latest_manifest().await.unwrap();
        assert_eq!(manifest.writer_epoch(), 9);
        let result = match db1.put(b"k3", b"v3").await {
            Ok(handle) => handle.await_durable().await,
            Err(error) => Err(error),
        };
        assert_eq!(
            result.unwrap_err().kind(),
            ErrorKind::Closed(crate::CloseReason::Fenced)
        );
        assert_eq!(db2.get(b"k1").await.unwrap().as_deref(), Some(&b"v1"[..]));
        assert_eq!(db2.get(b"k2").await.unwrap().as_deref(), Some(&b"v2"[..]));
        db2.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_failed_writer_epoch_claim_does_not_init_wal_writer() {
        let path = "test_failed_writer_epoch_claim_does_not_init_wal_writer";
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = crate::Db::builder(path, object_store.clone())
            .with_epoch_claim(EpochClaim::AssignIfGreater(7))
            .build()
            .await
            .unwrap();

        // A writer that does not own the epoch must not fence the WAL.
        for epoch in [0, 3, 7] {
            let called = Arc::new(AtomicBool::new(false));
            let result = crate::Db::builder(path, object_store.clone())
                .with_epoch_claim(EpochClaim::AssignIfGreater(epoch))
                .with_wal_writer(Box::new(RecordingWriterInit {
                    called: Arc::clone(&called),
                }))
                .build()
                .await;
            assert!(matches!(
                result,
                Err(error) if error.kind() == ErrorKind::Closed(crate::CloseReason::Fenced)
            ));
            assert!(!called.load(Ordering::Relaxed));
        }

        // The failed claims do not fence the current writer.
        db.put(b"k1", b"v1")
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_db_builder_uses_custom_wal_writer_init() {
        let called = Arc::new(AtomicBool::new(false));
        let db = crate::Db::builder(
            "test_db_builder_uses_custom_wal_writer_init",
            Arc::new(InMemory::new()),
        )
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            ..Settings::default()
        })
        .with_wal_writer(Box::new(RecordingWriterInit {
            called: Arc::clone(&called),
        }))
        .build()
        .await
        .expect("failed to build db");

        assert!(called.load(Ordering::Relaxed));
        db.close().await.expect("failed to close db");
    }

    #[tokio::test]
    async fn test_db_builder_starts_gc_by_default() {
        let metrics_recorder = Arc::new(DefaultMetricsRecorder::new());
        let db = crate::Db::builder(
            "test_db_builder_starts_gc_by_default",
            Arc::new(InMemory::new()),
        )
        .with_metrics_recorder(metrics_recorder.clone())
        .build()
        .await
        .expect("failed to build db");

        assert!(
            lookup_metric(&metrics_recorder, GC_COUNT).is_some(),
            "GC should be initialized by default"
        );

        db.close().await.expect("failed to close db");
    }

    #[tokio::test]
    async fn test_db_builder_disables_gc_when_gc_options_are_none() {
        let metrics_recorder = Arc::new(DefaultMetricsRecorder::new());
        let db = crate::Db::builder(
            "test_db_builder_disables_gc_when_gc_options_are_none",
            Arc::new(InMemory::new()),
        )
        .with_settings(Settings {
            garbage_collector_options: None,
            ..Settings::default()
        })
        .with_metrics_recorder(metrics_recorder.clone())
        .build()
        .await
        .expect("failed to build db");

        assert!(
            lookup_metric(&metrics_recorder, GC_COUNT).is_none(),
            "GC should not be initialized when options are None"
        );

        db.close().await.expect("failed to close db");
    }

    #[tokio::test]
    async fn test_db_builder_rejects_zero_l0_flush_parallelism() {
        let result = crate::Db::builder(
            "test_db_builder_rejects_zero_l0_flush_parallelism",
            Arc::new(InMemory::new()),
        )
        .with_settings(Settings {
            l0_flush_parallelism: 0,
            ..Settings::default()
        })
        .build()
        .await;

        let err = match result {
            Ok(_) => panic!("expected invalid l0_flush_parallelism to fail"),
            Err(err) => err,
        };

        assert!(matches!(err.kind(), ErrorKind::Invalid));
        assert!(
            err.to_string()
                .contains("l0_flush_parallelism must be at least 1"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_db_builder_rejects_low_max_wal_flushes_before_l0_flush() {
        let result = crate::Db::builder(
            "test_db_builder_rejects_low_max_wal_flushes_before_l0_flush",
            Arc::new(InMemory::new()),
        )
        .with_settings(Settings {
            max_wal_flushes_before_l0_flush: 4095,
            ..Settings::default()
        })
        .build()
        .await;

        let err = match result {
            Ok(_) => panic!("expected invalid max_wal_flushes_before_l0_flush to fail"),
            Err(err) => err,
        };

        assert!(matches!(err.kind(), ErrorKind::Invalid));
        assert!(
            err.to_string()
                .contains("max_wal_flushes_before_l0_flush must be at least 4096"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_standalone_compactor_and_gc_builder_metric_level_is_order_independent() {
        let object_store = Arc::new(InMemory::new());

        let compactor_options = CompactorOptions {
            metric_level: Some(MetricLevel::Debug),
            ..Default::default()
        };
        let compactor_recorder = Arc::new(DefaultMetricsRecorder::new());
        let compactor =
            crate::CompactorBuilder::new("test_compactor_metric_level_order", object_store.clone())
                .with_metrics_recorder(compactor_recorder.clone())
                .with_options(compactor_options);
        assert_debug_metric_registered(
            &compactor_recorder,
            MetricsRecorderHelper::new(
                compactor.metrics_recorder,
                compactor.options.metric_level.unwrap_or_default(),
            ),
            "test.compactor_debug_metric",
        );

        let gc_options = GarbageCollectorOptions {
            metric_level: Some(MetricLevel::Debug),
            ..Default::default()
        };
        let gc_recorder = Arc::new(DefaultMetricsRecorder::new());
        let gc = crate::GarbageCollectorBuilder::new("test_gc_metric_level_order", object_store)
            .with_options(gc_options)
            .with_metrics_recorder(gc_recorder.clone());
        assert_debug_metric_registered(
            &gc_recorder,
            MetricsRecorderHelper::new(
                gc.metrics_recorder,
                gc.options.metric_level.unwrap_or_default(),
            ),
            "test.gc_debug_metric",
        );
    }

    #[tokio::test]
    async fn test_shared_recorder_registers_object_store_metrics_for_db_gc_and_compactor() {
        // given:
        let metrics_recorder = Arc::new(DefaultMetricsRecorder::new());
        let path = "test_shared_recorder_registers_object_store_metrics_for_db_gc_and_compactor";
        let object_store = Arc::new(InMemory::new());
        let db = crate::Db::builder(path, object_store.clone())
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                ..Settings::default()
            })
            .with_metrics_recorder(metrics_recorder.clone())
            .build()
            .await
            .expect("failed to build db");
        let gc = crate::GarbageCollectorBuilder::new(path, object_store.clone())
            .with_metrics_recorder(metrics_recorder.clone())
            .build();
        let _compactor = crate::CompactorBuilder::new(path, object_store)
            .with_metrics_recorder(metrics_recorder.clone())
            .build();

        // when:
        db.put(b"k1", b"v1")
            .await
            .expect("failed to write db value");
        db.flush().await.expect("failed to flush db");
        gc.run_gc_once().await;

        // then:
        assert!(lookup_metric_with_labels(
            &metrics_recorder,
            OBJECT_STORE_REQUEST_COUNT,
            &object_store_labels("db", "main", "put", "put"),
        )
        .is_some_and(|count| count > 0));
        assert_eq!(
            lookup_metric_with_labels(
                &metrics_recorder,
                OBJECT_STORE_REQUEST_COUNT,
                &object_store_labels("gc", "main", "put", "put"),
            ),
            Some(0)
        );
        assert_eq!(
            lookup_metric_with_labels(
                &metrics_recorder,
                OBJECT_STORE_REQUEST_COUNT,
                &object_store_labels("compactor", "main", "put", "put"),
            ),
            Some(0)
        );

        db.close().await.expect("failed to close db");
    }

    #[tokio::test]
    async fn test_compaction_worker_builder_uses_instrumented_retrying_object_store() {
        // given: an initialized database, and a worker store whose first two
        // `list` calls fail transiently
        let path = "test_compaction_worker_builder_uses_instrumented_retrying_object_store";
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = crate::Db::builder(path, inner.clone())
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                ..Settings::default()
            })
            .build()
            .await
            .expect("failed to build db");
        db.close().await.expect("failed to close db");
        let flaky = Arc::new(FlakyObjectStore::new(inner.clone(), 0).with_list_failures(2, 0));

        // when: a worker with a retry bound of 1 loads the manifest
        let bounded = CompactionWorkerBuilder::new(path, flaky.clone())
            .with_options(CompactionWorkerOptions {
                object_store_max_retries: Some(1),
                ..CompactionWorkerOptions::default()
            })
            .build()
            .await;

        // then: it gives up after one retry
        assert!(bounded.is_err(), "bounded worker build should fail");
        assert_eq!(flaky.list_attempts(), 2);

        // when: a worker with default (unbounded) retries loads the manifest
        let flaky = Arc::new(FlakyObjectStore::new(inner, 0).with_list_failures(2, 0));
        let metrics_recorder = Arc::new(DefaultMetricsRecorder::new());
        let _worker = CompactionWorkerBuilder::new(path, flaky.clone())
            .with_metrics_recorder(metrics_recorder.clone())
            .build()
            .await
            .expect("unbounded worker build should retry past transient failures");

        // then: it retries past both failures and records the I/O under the
        // compactor's object-store metric labels
        assert_eq!(flaky.list_attempts(), 3);
        assert!(lookup_metric_with_labels(
            &metrics_recorder,
            OBJECT_STORE_REQUEST_COUNT,
            &object_store_labels("compactor", "main", "get", "list"),
        )
        .is_some_and(|count| count > 0));
    }

    // Not a `#[tokio::test]`: the caller has to own both runtimes.
    #[test]
    fn test_write_runtime_serves_writes_and_close() {
        let background = Runtime::new().expect("failed to build background runtime");
        let writer = RuntimeBuilder::new_current_thread()
            .enable_time()
            .build()
            .expect("failed to build writer runtime");

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = background
            .block_on(
                crate::Db::builder(
                    Path::from("test_write_runtime_serves_writes_and_close"),
                    object_store,
                )
                .with_write_runtime(writer.handle().clone())
                .build(),
            )
            .expect("failed to build db");

        writer
            .block_on(db.put(b"k1", b"v1"))
            .expect("failed to put");

        // Reads do not go through the batch-writer.
        let value = background
            .block_on(db.get(b"k1"))
            .expect("failed to get")
            .expect("expected the written value");
        assert_eq!(value.as_ref(), b"v1");

        // Close flushes through the batch-writer and joins it.
        writer.block_on(db.close()).expect("failed to close db");
    }

    #[tokio::test]
    async fn test_write_runtime_defaults_to_the_build_runtime() {
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = crate::Db::builder(
            Path::from("test_write_runtime_defaults_to_the_build_runtime"),
            object_store,
        )
        .build()
        .await
        .expect("failed to build db");

        db.put(b"k1", b"v1").await.expect("failed to put");
        assert_eq!(
            db.get(b"k1").await.expect("failed to get").as_deref(),
            Some(b"v1".as_ref())
        );
        db.close().await.expect("failed to close db");
    }

    #[tokio::test]
    async fn admin_hands_its_hooks_to_the_compactor_and_worker_it_runs() {
        use super::AdminBuilder;
        use crate::config::CompactionWorkerOptions;
        use crate::test_utils::{IdentityBlockTransformer, StringConcatMergeOperator};

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let admin = AdminBuilder::new("/tmp/admin_hooks", object_store)
            .with_merge_operator(Arc::new(StringConcatMergeOperator))
            .with_block_transformer(Arc::new(IdentityBlockTransformer))
            .build();

        let compactor = admin.compactor_builder(CompactorOptions::default());
        assert!(compactor.merge_operator.is_some());
        assert!(compactor.block_transformer.is_some());

        let worker = admin.compaction_worker_builder(CompactionWorkerOptions::default());
        assert!(worker.merge_operator.is_some());
        assert!(worker.block_transformer.is_some());
    }

    /// Paths of the clone chain A -> B -> C built by [`build_clone_chain`].
    const CHAIN_A: &str = "clone_chain/a";
    const CHAIN_B: &str = "clone_chain/b";
    const CHAIN_C: &str = "clone_chain/c";

    fn no_background_tasks() -> Settings {
        Settings {
            compactor_options: None,
            garbage_collector_options: None,
            ..Settings::default()
        }
    }

    async fn put_and_flush_l0(db: &crate::Db, key: &[u8]) {
        db.put(key, key).await.expect("failed to put");
        db.flush_with_options(crate::config::FlushOptions {
            flush_type: crate::config::FlushType::MemTable,
        })
        .await
        .expect("failed to flush memtable");
    }

    async fn write_l0(path: &str, object_store: Arc<dyn ObjectStore>, key: &[u8]) {
        let db = crate::Db::builder(path, object_store)
            .with_settings(no_background_tasks())
            .build()
            .await
            .expect("failed to build db");
        put_and_flush_l0(&db, key).await;
        db.close().await.expect("failed to close db");
    }

    async fn clone_db(parent: &str, child: &str, object_store: Arc<dyn ObjectStore>) {
        super::CloneBuilder::new(
            Path::from(child),
            crate::CloneSourceSpec::new(Path::from(parent)),
            object_store,
        )
        .build()
        .await
        .expect("failed to clone db");
    }

    /// Builds the clone chain A -> B -> C, leaving C with one L0 owned by A
    /// and one owned by B, both borrowed.
    async fn build_clone_chain(object_store: Arc<dyn ObjectStore>) {
        write_l0(CHAIN_A, object_store.clone(), b"a").await;
        clone_db(CHAIN_A, CHAIN_B, object_store.clone()).await;
        write_l0(CHAIN_B, object_store.clone(), b"b").await;
        clone_db(CHAIN_B, CHAIN_C, object_store).await;
    }

    /// Compacts once C holds its own L0 plus the two it borrows.
    fn compact_all_three_l0s() -> Arc<crate::test_utils::OnDemandCompactionSchedulerSupplier> {
        Arc::new(crate::test_utils::OnDemandCompactionSchedulerSupplier::new(
            Arc::new(|state| state.manifest().core().tree.l0.len() >= 3),
        ))
    }

    async fn await_l0_compacted(path: &str, object_store: Arc<dyn ObjectStore>, context: &str) {
        let manifest_store = Arc::new(ManifestStore::new(&Path::from(path), object_store));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let manifest = StoredManifest::load(
                    manifest_store.clone(),
                    Arc::new(DefaultSystemClock::new()),
                )
                .await
                .expect("failed to load manifest");
                let tree = &manifest.manifest().core.tree;
                if tree.l0.is_empty() && !tree.compacted.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{context} did not compact the borrowed L0s"));
    }

    async fn assert_chain_keys_readable(db: &crate::Db) {
        for key in [b"a", b"b", b"c"] {
            assert_eq!(
                db.get(key).await.expect("failed to get").as_deref(),
                Some(key.as_ref())
            );
        }
    }

    /// A standalone worker built by `CompactionWorkerBuilder` must resolve SSTs
    /// that a clone borrows from its ancestors. The chain A -> B -> C leaves C
    /// with L0s owned by A, B and C, so compacting C reads from all three.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_compaction_worker_builder_resolves_ssts_borrowed_through_clone_chain() {
        use crate::config::CompactionWorkerOptions;
        use crate::{CompactionWorkerBuilder, CompactorBuilder};
        use std::time::Duration;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        build_clone_chain(object_store.clone()).await;

        // The worker snapshots C's external SST mapping when it is built.
        let worker = CompactionWorkerBuilder::new(CHAIN_C, object_store.clone())
            .with_options(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(50),
                ..CompactionWorkerOptions::default()
            })
            .build()
            .await
            .expect("failed to build compaction worker");
        worker.start().expect("failed to start compaction worker");

        // C's coordinator has no embedded worker, so every job runs on the
        // standalone worker.
        let coordinator = CompactorBuilder::new(CHAIN_C, object_store.clone())
            .with_options(CompactorOptions {
                poll_interval: Duration::from_millis(50),
                worker: None,
                ..CompactorOptions::default()
            })
            .with_scheduler_supplier(compact_all_three_l0s());
        let db = crate::Db::builder(CHAIN_C, object_store.clone())
            .with_settings(Settings {
                garbage_collector_options: None,
                ..Settings::default()
            })
            .with_compactor_builder(coordinator)
            .build()
            .await
            .expect("failed to build db");
        put_and_flush_l0(&db, b"c").await;

        await_l0_compacted(CHAIN_C, object_store, "standalone worker").await;
        assert_chain_keys_readable(&db).await;

        worker
            .stop()
            .await
            .expect("failed to stop compaction worker");
        db.close().await.expect("failed to close db");
    }

    /// A standalone `Compactor` built by `CompactorBuilder` runs its jobs on
    /// an in-process worker, whose table store must also resolve SSTs the
    /// clone borrows from its ancestors.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_compactor_builder_resolves_ssts_borrowed_through_clone_chain() {
        use crate::config::CompactionWorkerOptions;
        use crate::CompactorBuilder;
        use std::time::Duration;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        build_clone_chain(object_store.clone()).await;

        let db = crate::Db::builder(CHAIN_C, object_store.clone())
            .with_settings(no_background_tasks())
            .build()
            .await
            .expect("failed to build db");
        put_and_flush_l0(&db, b"c").await;

        // The compactor snapshots C's external SST mapping when it starts.
        let compactor = CompactorBuilder::new(CHAIN_C, object_store.clone())
            .with_options(CompactorOptions {
                poll_interval: Duration::from_millis(50),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: Duration::from_millis(50),
                    ..CompactionWorkerOptions::default()
                }),
                ..CompactorOptions::default()
            })
            .with_scheduler_supplier(compact_all_three_l0s())
            .build();
        compactor.start().await.expect("failed to start compactor");

        await_l0_compacted(CHAIN_C, object_store, "standalone compactor").await;
        assert_chain_keys_readable(&db).await;

        compactor.stop().await.expect("failed to stop compactor");
        db.close().await.expect("failed to close db");
    }

    #[derive(Debug, Default, Clone, PartialEq, Eq)]
    struct OpCounts {
        list: usize,
        list_with_offset: usize,
        get: usize,
        head: usize,
        put: usize,
        manifest_list: usize,
        manifest_list_with_offset: usize,
        manifest_get: usize,
        manifest_put: usize,
        compactions_list: usize,
        compactions_list_with_offset: usize,
        compactions_get: usize,
        compactions_put: usize,
        boundary_get: usize,
        wal_head: usize,
        wal_put: usize,
    }

    #[derive(Debug)]
    struct CountingGatedStore {
        inner: Arc<dyn ObjectStore>,
        counts: Arc<parking_lot::Mutex<OpCounts>>,
        caller_counts: Arc<parking_lot::Mutex<OpCounts>>,
        caller_task_id: Option<Option<tokio::task::Id>>,
        rtt_delay: Option<std::time::Duration>,
        block_compactions: Arc<AtomicBool>,
        compactions_blocked_entered: Arc<tokio::sync::Notify>,
        compactions_release: Arc<tokio::sync::Notify>,
    }

    impl CountingGatedStore {
        fn new(inner: Arc<dyn ObjectStore>) -> Self {
            Self {
                inner,
                counts: Arc::new(parking_lot::Mutex::new(OpCounts::default())),
                caller_counts: Arc::new(parking_lot::Mutex::new(OpCounts::default())),
                caller_task_id: None,
                rtt_delay: None,
                block_compactions: Arc::new(AtomicBool::new(false)),
                compactions_blocked_entered: Arc::new(tokio::sync::Notify::new()),
                compactions_release: Arc::new(tokio::sync::Notify::new()),
            }
        }

        fn with_rtt_delay(mut self, delay: std::time::Duration) -> Self {
            self.rtt_delay = Some(delay);
            self
        }

        fn with_current_caller(mut self) -> Self {
            self.caller_task_id = Some(tokio::task::try_id());
            self
        }

        fn set_block_compactions(&self, block: bool) {
            self.block_compactions.store(block, Ordering::SeqCst);
            if !block {
                self.compactions_release.notify_waiters();
            }
        }

        fn counts(&self) -> OpCounts {
            self.counts.lock().clone()
        }

        fn caller_counts(&self) -> OpCounts {
            self.caller_counts.lock().clone()
        }

        fn record(&self, update: impl Fn(&mut OpCounts)) {
            update(&mut self.counts.lock());
            if self.caller_task_id == Some(tokio::task::try_id()) {
                update(&mut self.caller_counts.lock());
            }
        }

        fn is_manifest(path: &str) -> bool {
            path.contains("/manifest/")
                || path.starts_with("manifest/")
                || path.ends_with("/manifest")
        }

        fn is_compactions(path: &str) -> bool {
            path.contains("/compactions/")
                || path.starts_with("compactions/")
                || path.ends_with("/compactions")
        }

        fn is_boundary(path: &str) -> bool {
            path.ends_with(".boundary")
        }

        fn is_wal(path: &str) -> bool {
            path.contains("/wal/") || path.starts_with("wal/") || path.ends_with("/wal")
        }

        async fn maybe_delay(&self) {
            if let Some(delay) = self.rtt_delay {
                tokio::time::sleep(delay).await;
            }
        }

        async fn maybe_wait_compactions_gate(&self, path: &str) {
            if Self::is_compactions(path) && self.block_compactions.load(Ordering::SeqCst) {
                self.compactions_blocked_entered.notify_waiters();
                while self.block_compactions.load(Ordering::SeqCst) {
                    self.compactions_release.notified().await;
                }
            }
        }
    }

    impl std::fmt::Display for CountingGatedStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingGatedStore({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingGatedStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let path = location.as_ref();
            self.maybe_wait_compactions_gate(path).await;
            self.record(|counts| {
                counts.put += 1;
                if Self::is_manifest(path) {
                    counts.manifest_put += 1;
                } else if Self::is_compactions(path) {
                    counts.compactions_put += 1;
                } else if Self::is_wal(path) {
                    counts.wal_put += 1;
                }
            });
            self.maybe_delay().await;
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.maybe_delay().await;
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let path = location.as_ref();
            self.maybe_wait_compactions_gate(path).await;
            self.record(|counts| {
                if options.head {
                    counts.head += 1;
                    if Self::is_wal(path) {
                        counts.wal_head += 1;
                    }
                } else {
                    counts.get += 1;
                    if Self::is_manifest(path) {
                        counts.manifest_get += 1;
                    } else if Self::is_compactions(path) {
                        counts.compactions_get += 1;
                    } else if Self::is_boundary(path) {
                        counts.boundary_get += 1;
                    }
                }
            });
            self.maybe_delay().await;
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            let prefix_str = prefix.map(|p| p.as_ref().to_string()).unwrap_or_default();
            let block =
                Self::is_compactions(&prefix_str) && self.block_compactions.load(Ordering::SeqCst);
            let entered = self.compactions_blocked_entered.clone();
            let release = self.compactions_release.clone();
            let delay = self.rtt_delay;
            let inner = self.inner.clone();
            let prefix_owned = prefix.cloned();
            let counts = self.counts.clone();
            let caller_counts = self.caller_counts.clone();
            let is_caller = self.caller_task_id == Some(tokio::task::try_id());
            let is_compactions_blocked = self.block_compactions.clone();
            let fut = async move {
                if block {
                    entered.notify_waiters();
                    while is_compactions_blocked.load(Ordering::SeqCst) {
                        release.notified().await;
                    }
                }
                let record = |c: &mut OpCounts| {
                    c.list += 1;
                    if Self::is_manifest(&prefix_str) {
                        c.manifest_list += 1;
                    } else if Self::is_compactions(&prefix_str) {
                        c.compactions_list += 1;
                    }
                };
                record(&mut counts.lock());
                if is_caller {
                    record(&mut caller_counts.lock());
                }
                if let Some(d) = delay {
                    tokio::time::sleep(d).await;
                }
                inner.list(prefix_owned.as_ref())
            };
            futures::StreamExt::boxed(futures::StreamExt::flatten(futures::stream::once(fut)))
        }

        fn list_with_offset(
            &self,
            prefix: Option<&Path>,
            offset: &Path,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            let prefix_str = prefix.map(|p| p.as_ref().to_string()).unwrap_or_default();
            let block =
                Self::is_compactions(&prefix_str) && self.block_compactions.load(Ordering::SeqCst);
            let entered = self.compactions_blocked_entered.clone();
            let release = self.compactions_release.clone();
            let delay = self.rtt_delay;
            let inner = self.inner.clone();
            let prefix_owned = prefix.cloned();
            let offset_owned = offset.clone();
            let counts = self.counts.clone();
            let caller_counts = self.caller_counts.clone();
            let is_caller = self.caller_task_id == Some(tokio::task::try_id());
            let is_compactions_blocked = self.block_compactions.clone();
            let fut = async move {
                if block {
                    entered.notify_waiters();
                    while is_compactions_blocked.load(Ordering::SeqCst) {
                        release.notified().await;
                    }
                }
                let record = |c: &mut OpCounts| {
                    c.list_with_offset += 1;
                    if Self::is_manifest(&prefix_str) {
                        c.manifest_list_with_offset += 1;
                    } else if Self::is_compactions(&prefix_str) {
                        c.compactions_list_with_offset += 1;
                    }
                };
                record(&mut counts.lock());
                if is_caller {
                    record(&mut caller_counts.lock());
                }
                if let Some(d) = delay {
                    tokio::time::sleep(d).await;
                }
                inner.list_with_offset(prefix_owned.as_ref(), &offset_owned)
            };
            futures::StreamExt::boxed(futures::StreamExt::flatten(futures::stream::once(fut)))
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.maybe_delay().await;
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.maybe_delay().await;
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct RefreshingCustomWalInit;

    #[async_trait::async_trait]
    impl WriterInit for RefreshingCustomWalInit {
        async fn fence_and_init(
            &self,
            manifest: &mut WriterManifest,
        ) -> Result<WriterInitResult, WalError> {
            // Mirrors a custom quorum WAL that refreshes the manifest after fencing.
            manifest.refresh().await?;
            let last_wal_id = manifest
                .manifest()
                .core()
                .next_wal_sst_id
                .saturating_sub(1)
                .max(manifest.replay_after_wal_id());
            Ok(WriterInitResult {
                replay_iterator: Box::new(EmptyWalIterator),
                wal_writer: Box::new(FakeWalWriter::new(last_wal_id)),
            })
        }
    }

    #[tokio::test]
    async fn test_fast_open_build_s3_op_counts_before_vs_after() {
        use crate::config::CloseOptions;
        use std::time::Duration;

        tokio::time::pause();

        let path = "fast-open-counting";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let rtt = Duration::from_millis(50);

        // Seed an existing database with an embedded compactor so both `.manifest` and
        // `.compactions` exist before measuring reopen cost.
        let seed_settings = Settings {
            garbage_collector_options: None,
            compactor_options: Some(CompactorOptions {
                poll_interval: Duration::from_secs(3600),
                commit_compacted_interval: Duration::from_secs(3600),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: Duration::from_secs(3600),
                    ..CompactionWorkerOptions::default()
                }),
                ..CompactorOptions::default()
            }),
            manifest_poll_interval: Duration::from_secs(3600),
            ..Settings::default()
        };
        let seed_db = crate::Db::builder(path, backing.clone())
            .with_settings(seed_settings.clone())
            .with_wal_writer(Box::new(RefreshingCustomWalInit))
            .build()
            .await
            .expect("seed db build failed");
        seed_db
            .close_with_options(CloseOptions { flush_type: None })
            .await
            .expect("seed db close failed");

        // 1. Baseline reopen: synchronous compactor init, no manifest ID hint.
        let baseline_store = Arc::new(
            CountingGatedStore::new(backing.clone())
                .with_rtt_delay(rtt)
                .with_current_caller(),
        );
        let t0 = tokio::time::Instant::now();
        let baseline_db = crate::Db::builder(path, baseline_store.clone())
            .with_settings(seed_settings.clone())
            .with_wal_writer(Box::new(RefreshingCustomWalInit))
            .build()
            .await
            .expect("baseline db build failed");
        let baseline_elapsed = t0.elapsed();
        let baseline_caller = baseline_store.caller_counts();
        let baseline_total = baseline_store.counts();
        baseline_db
            .close_with_options(CloseOptions { flush_type: None })
            .await
            .expect("baseline db close failed");
        let handoff_manifest_id = baseline_db.current_manifest_id();

        // 2. Fast reopen: deferred compactor init + exact manifest ID hint from handoff.
        // Gate `compactions/` during build to prove zero critical-path wait on compactions.
        let fast_store = Arc::new(
            CountingGatedStore::new(backing.clone())
                .with_rtt_delay(rtt)
                .with_current_caller(),
        );
        fast_store.set_block_compactions(true);
        let t1 = tokio::time::Instant::now();
        let fast_db = crate::Db::builder(path, fast_store.clone())
            .with_settings(seed_settings)
            .with_wal_writer(Box::new(RefreshingCustomWalInit))
            .with_deferred_compactor_init(true)
            .with_manifest_id_hint(handoff_manifest_id)
            .build()
            .await
            .expect("fast db build failed");
        let fast_elapsed = t1.elapsed();
        let fast_caller = fast_store.caller_counts();
        let fast_total = fast_store.counts();

        fast_store.set_block_compactions(false);
        fast_db
            .close_with_options(CloseOptions { flush_type: None })
            .await
            .expect("fast db close failed");

        let baseline_rtts = baseline_elapsed.as_millis() / rtt.as_millis();
        let fast_rtts = fast_elapsed.as_millis() / rtt.as_millis();
        println!(
            "baseline: rtts={baseline_rtts}\n  caller={baseline_caller:?}\n  total={baseline_total:?}\nfast:     rtts={fast_rtts}\n  caller={fast_caller:?}\n  total={fast_total:?}"
        );

        // Baseline caller task pays full manifest LIST, compactor manifest PUT, and compactions
        // LIST/GET/PUT (while still skipping the redundant second compactions PUT).
        assert_eq!(baseline_caller.manifest_list, 1);
        assert_eq!(baseline_caller.manifest_list_with_offset, 0);
        assert_eq!(baseline_caller.manifest_put, 2);
        assert_eq!(baseline_caller.compactions_list, 1);
        assert_eq!(baseline_caller.compactions_get, 1);
        assert_eq!(baseline_caller.compactions_put, 1);

        // Fast open eliminates all full LISTs and all compactions work from the critical path.
        // Idle manifest refreshes issue zero LISTs, leaving only the single hinted list_with_offset.
        assert_eq!(fast_caller.manifest_list, 0);
        assert_eq!(fast_caller.manifest_list_with_offset, 1);
        assert_eq!(fast_caller.manifest_get, 2);
        assert_eq!(fast_caller.manifest_put, 1);
        assert_eq!(fast_caller.compactions_list, 0);
        assert_eq!(fast_caller.compactions_get, 0);
        assert_eq!(fast_caller.compactions_put, 0);

        assert_eq!(fast_total.manifest_list, 0);
        assert_eq!(fast_total.manifest_list_with_offset, 1);
        assert_eq!(fast_total.manifest_put, 1);
        assert_eq!(fast_total.compactions_list, 0);
        assert_eq!(fast_total.compactions_get, 0);
        assert_eq!(fast_total.compactions_put, 0);

        // Wall-clock RTTs drop dramatically (baseline >= 10 RTTs vs fast <= 5 RTTs).
        assert!(
            fast_rtts <= 5,
            "expected fast open <= 5 simulated RTTs, got {fast_rtts} (baseline={baseline_rtts})"
        );
        assert!(
            baseline_rtts >= fast_rtts * 2,
            "expected at least 2x RTT reduction: baseline={baseline_rtts}, fast={fast_rtts}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_deferred_compactor_init_close_before_and_during_init() {
        use std::time::Duration;

        let path = "deferred-compactor-close";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let settings = Settings {
            garbage_collector_options: None,
            compactor_options: Some(CompactorOptions {
                poll_interval: Duration::from_millis(50),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: Duration::from_millis(50),
                    ..CompactionWorkerOptions::default()
                }),
                ..CompactorOptions::default()
            }),
            ..Settings::default()
        };

        // 1. Fresh DB: open with deferred compactor init and close immediately.
        let fresh_db = crate::Db::builder(path, backing.clone())
            .with_settings(settings.clone())
            .with_deferred_compactor_init(true)
            .build()
            .await
            .expect("fresh deferred build failed");
        tokio::time::timeout(Duration::from_secs(5), fresh_db.close())
            .await
            .expect("fresh deferred close timed out")
            .expect("fresh deferred close failed");

        // 2. Deterministically block deferred compactor init mid-flight on `compactions/`.
        let gated_store = Arc::new(CountingGatedStore::new(backing.clone()));
        gated_store.set_block_compactions(true);
        let entered = gated_store.compactions_blocked_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();

        let db = tokio::time::timeout(
            Duration::from_secs(5),
            crate::Db::builder(path, gated_store.clone())
                .with_settings(settings)
                .with_deferred_compactor_init(true)
                .build(),
        )
        .await
        .expect("build must not block on deferred compactor init")
        .expect("deferred build failed");

        // Wait until the background compactor task is actively blocked inside init().
        tokio::time::timeout(Duration::from_secs(5), entered)
            .await
            .expect("deferred compactor init never reached compactions gate");

        // Close while the gate is STILL closed: cancellation must unwind init() cleanly.
        tokio::time::timeout(Duration::from_secs(5), db.close())
            .await
            .expect("db.close() hung during mid-init shutdown")
            .expect("db.close() failed during mid-init shutdown");

        gated_store.set_block_compactions(false);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_deferred_compactor_init_fenced_error_surfaces_to_db_status() {
        use crate::compactions_store::CompactionsStore;
        use crate::compactor_state_protocols::CompactorStateWriter;
        use crate::CloseReason;
        use slatedb_common::DbRand;
        use std::time::Duration;

        let path = "deferred-compactor-fenced";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let settings = Settings {
            garbage_collector_options: None,
            compactor_options: Some(CompactorOptions {
                poll_interval: Duration::from_millis(50),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: Duration::from_millis(50),
                    ..CompactionWorkerOptions::default()
                }),
                ..CompactorOptions::default()
            }),
            ..Settings::default()
        };

        // Seed an initial DB so `.manifest` and `.compactions` exist at compactor_epoch = 1.
        let seed_db = crate::Db::builder(path, backing.clone())
            .with_settings(settings.clone())
            .build()
            .await
            .expect("seed db build failed");
        seed_db.close().await.expect("seed db close failed");

        // Block `compactions/` so deferred compactor init pauses mid-fence after build() returns.
        let gated_store = Arc::new(CountingGatedStore::new(backing.clone()));
        gated_store.set_block_compactions(true);
        let entered = gated_store.compactions_blocked_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();

        let db = tokio::time::timeout(
            Duration::from_secs(5),
            crate::Db::builder(path, gated_store.clone())
                .with_settings(settings)
                .with_deferred_compactor_init(true)
                .build(),
        )
        .await
        .expect("build must not block on deferred compactor init")
        .expect("deferred build must return Ok(db) while compactions init is gated");

        // Wait until the deferred compactor enters the compactions gate and fences `.manifest` to
        // compactor_epoch = 2.
        tokio::time::timeout(Duration::from_secs(5), entered)
            .await
            .expect("deferred compactor init never reached compactions gate");
        let manifest_store = Arc::new(ManifestStore::new(&Path::from(path), backing.clone()));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if manifest_store
                    .read_latest_manifest()
                    .await
                    .unwrap()
                    .manifest
                    .compactor_epoch
                    == 2
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("deferred compactor never fenced manifest to epoch 2");

        // A competing compactor now fences `.manifest` and `.compactions` to compactor_epoch = 3.
        let compactions_store = Arc::new(CompactionsStore::new(&Path::from(path), backing));
        let _competing = CompactorStateWriter::new(
            manifest_store,
            compactions_store,
            Arc::new(DefaultSystemClock::new()),
            &CompactorOptions::default(),
            Arc::new(DbRand::new(99)),
            None,
        )
        .await
        .expect("competing compactor fence failed");

        // Unblock `.compactions`: deferred init observes epoch 3 > 2, fails with Fenced, and
        // closes the already-opened DB with CloseReason::Fenced.
        let mut status_rx = db.subscribe();
        gated_store.set_block_compactions(false);

        let status = tokio::time::timeout(
            Duration::from_secs(5),
            status_rx.wait_for(|s| s.close_reason.is_some()),
        )
        .await
        .expect("timed out waiting for deferred compactor Fenced status")
        .expect("status channel closed unexpectedly")
        .clone();
        assert_eq!(status.close_reason, Some(CloseReason::Fenced));

        let get_err = db
            .get(b"k")
            .await
            .expect_err("get must fail with Fenced after deferred compactor fence");
        assert_eq!(get_err.kind(), ErrorKind::Closed(CloseReason::Fenced));
        db.close()
            .await
            .expect("close after fenced deferred compactor must succeed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_deferred_compactor_init_end_to_end_write_flush_and_compaction() {
        use crate::CompactorBuilder;
        use std::time::Duration;

        let path = "deferred-compactor-e2e";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let compactor = CompactorBuilder::new(path, backing.clone())
            .with_options(CompactorOptions {
                poll_interval: Duration::from_millis(50),
                commit_compacted_interval: Duration::from_millis(50),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: Duration::from_millis(50),
                    ..CompactionWorkerOptions::default()
                }),
                ..CompactorOptions::default()
            })
            .with_scheduler_supplier(Arc::new(
                crate::test_utils::OnDemandCompactionSchedulerSupplier::new(Arc::new(|state| {
                    state.manifest().core().tree.l0.len() >= 2
                })),
            ));

        let db = crate::Db::builder(path, backing.clone())
            .with_settings(Settings {
                garbage_collector_options: None,
                ..Settings::default()
            })
            .with_compactor_builder(compactor)
            .with_deferred_compactor_init(true)
            .build()
            .await
            .expect("deferred e2e build failed");

        put_and_flush_l0(&db, b"k1").await;
        put_and_flush_l0(&db, b"k2").await;

        await_l0_compacted(path, backing, "deferred embedded compactor").await;
        assert_eq!(
            db.get(b"k1").await.unwrap().as_deref(),
            Some(b"k1".as_ref())
        );
        assert_eq!(
            db.get(b"k2").await.unwrap().as_deref(),
            Some(b"k2".as_ref())
        );
        assert!(db.current_manifest_id() >= 3);

        db.close().await.expect("deferred e2e close failed");
    }

    #[tokio::test]
    async fn test_db_builder_with_manifest_id_hint_exact_stale_checkpoint_future_and_fresh() {
        use crate::config::{CheckpointOptions, CloseOptions, FlushOptions, FlushType};

        let path = "manifest-id-hint-e2e";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        // 1. Fresh uninitialized DB with a hint falls back cleanly to create_new_db.
        let db1 = crate::Db::builder(path, backing.clone())
            .with_settings(no_background_tasks())
            .with_manifest_id_hint(7)
            .build()
            .await
            .expect("fresh db with hint must succeed");
        db1.put(b"k1", b"v1").await.unwrap();
        db1.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
        db1.close_with_options(CloseOptions { flush_type: None })
            .await
            .unwrap();
        let exact_hint = db1.current_manifest_id();

        // 2. Exact hint opens with parallel GET + empty list_with_offset (zero plain LISTs).
        let counting = Arc::new(CountingGatedStore::new(backing.clone()).with_current_caller());
        let db2 = crate::Db::builder(path, counting.clone())
            .with_settings(no_background_tasks())
            .with_manifest_id_hint(exact_hint)
            .build()
            .await
            .expect("exact hint open must succeed");
        let caller_counts = counting.caller_counts();
        let total_counts = counting.counts();
        assert_eq!(caller_counts.manifest_list, 0);
        assert_eq!(caller_counts.manifest_list_with_offset, 1);
        assert_eq!(caller_counts.manifest_get, 1);
        assert_eq!(total_counts.manifest_list, 0);
        assert_eq!(total_counts.manifest_list_with_offset, 1);
        assert_eq!(
            db2.get(b"k1").await.unwrap().as_deref(),
            Some(b"v1".as_ref())
        );

        // 3. Stale checkpoint-pinned hint where hint + 1 is deleted by GC and hint + 2+ is latest.
        let checkpoint = db2
            .create_checkpoint(
                crate::config::CheckpointScope::Durable,
                &CheckpointOptions::default(),
            )
            .await
            .unwrap();
        let stale_pinned_id = checkpoint.manifest_id;
        db2.put(b"k2", b"v2").await.unwrap();
        db2.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
        let deleted_mid_id = db2.current_manifest_id();
        assert_eq!(deleted_mid_id, stale_pinned_id + 1);
        db2.put(b"k3", b"v3").await.unwrap();
        db2.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
        assert_eq!(db2.current_manifest_id(), stale_pinned_id + 2);
        db2.close_with_options(CloseOptions { flush_type: None })
            .await
            .unwrap();
        let latest_before_gc = db2.current_manifest_id();
        assert_eq!(latest_before_gc, stale_pinned_id + 3);

        // Simulate GC advancing boundary and deleting `stale_pinned_id + 1` while checkpoint keeps
        // `stale_pinned_id` alive and `latest_before_gc` is latest.
        let manifest_store = Arc::new(ManifestStore::new(&Path::from(path), backing.clone()));
        manifest_store
            .advance_boundary(deleted_mid_id)
            .await
            .unwrap();
        manifest_store
            .delete_manifest_unchecked(deleted_mid_id)
            .await
            .unwrap();
        assert!(manifest_store
            .try_read_manifest(stale_pinned_id)
            .await
            .unwrap()
            .is_some());
        assert!(manifest_store
            .try_read_manifest(deleted_mid_id)
            .await
            .unwrap()
            .is_none());

        let db3 = crate::Db::builder(path, backing.clone())
            .with_settings(no_background_tasks())
            .with_manifest_id_hint(stale_pinned_id)
            .build()
            .await
            .expect("stale checkpoint-pinned hint must detect latest manifest");
        assert_eq!(db3.current_manifest_id(), latest_before_gc + 1);
        assert!(
            manifest_store
                .try_read_manifest(deleted_mid_id)
                .await
                .unwrap()
                .is_none(),
            "stale hint must never recreate the deleted intermediate manifest"
        );
        assert_eq!(
            db3.get(b"k3").await.unwrap().as_deref(),
            Some(b"v3".as_ref())
        );
        db3.close_with_options(CloseOptions { flush_type: None })
            .await
            .unwrap();
        let latest_id = db3.current_manifest_id();

        // 4. Future/missing hint falls back cleanly to standard try_load.
        let db4 = crate::Db::builder(path, backing)
            .with_settings(no_background_tasks())
            .with_manifest_id_hint(latest_id + 500)
            .build()
            .await
            .expect("future hint must fall back to latest manifest");
        assert_eq!(db4.current_manifest_id(), latest_id + 1);
        assert_eq!(
            db4.get(b"k3").await.unwrap().as_deref(),
            Some(b"v3".as_ref())
        );
        db4.close_with_options(CloseOptions { flush_type: None })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_db_reopen_skips_redundant_compactions_update() {
        use crate::config::CloseOptions;
        use std::time::Duration;

        let path = "reopen-compactions-skip";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let settings = Settings {
            garbage_collector_options: None,
            compactor_options: Some(CompactorOptions {
                poll_interval: Duration::from_secs(3600),
                commit_compacted_interval: Duration::from_secs(3600),
                worker: None,
                ..CompactorOptions::default()
            }),
            manifest_poll_interval: Duration::from_secs(3600),
            ..Settings::default()
        };

        let db1 = crate::Db::builder(path, backing.clone())
            .with_settings(settings.clone())
            .build()
            .await
            .expect("first open failed");
        db1.close_with_options(CloseOptions { flush_type: None })
            .await
            .unwrap();

        let counting = Arc::new(CountingGatedStore::new(backing.clone()));
        let db2 = crate::Db::builder(path, counting.clone())
            .with_settings(settings)
            .build()
            .await
            .expect("second open failed");
        let counts = counting.counts();
        db2.close_with_options(CloseOptions { flush_type: None })
            .await
            .unwrap();

        assert_eq!(
            counts.compactions_put, 1,
            "reopening a DB with no scheduled or trimmable compactions must write only 1 compactions object"
        );
    }

    #[tokio::test]
    async fn test_db_builder_boundary_files_disabled_survives_manifest_gc_gap() {
        use crate::config::{CloseOptions, GarbageCollectorOptions};
        use std::time::Duration;

        let path = "boundary-disabled-gc-gap";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let settings = Settings {
            garbage_collector_options: Some(GarbageCollectorOptions {
                manifest_options: None,
                wal_options: None,
                compacted_options: None,
                compactions_options: None,
                boundary_files_enabled: false,
                ..GarbageCollectorOptions::default()
            }),
            compactor_options: None,
            manifest_poll_interval: Duration::from_millis(20),
            ..Settings::default()
        };

        let db = crate::Db::builder(path, backing.clone())
            .with_settings(settings)
            .build()
            .await
            .expect("db build failed");
        let start_id = db.current_manifest_id();
        let mut status_rx = db.subscribe();

        // Externally write start_id + 1 and start_id + 2, then delete start_id + 1 WITHOUT
        // advancing the boundary file (mirroring GC with boundary_files_enabled = false).
        let manifest_store = Arc::new(ManifestStore::new_with_boundary_files(
            &Path::from(path),
            backing,
            false,
        ));
        let clock = Arc::new(DefaultSystemClock::new());
        let mut external = StoredManifest::load(manifest_store.clone(), clock)
            .await
            .unwrap();
        external
            .update(external.prepare_dirty().unwrap())
            .await
            .unwrap();
        let deleted_id = external.id();
        assert_eq!(deleted_id, start_id + 1);
        external
            .update(external.prepare_dirty().unwrap())
            .await
            .unwrap();
        let latest_id = external.id();
        assert_eq!(latest_id, start_id + 2);
        manifest_store
            .delete_manifest_unchecked(deleted_id)
            .await
            .unwrap();

        // The running DB's manifest poll must skip GET(start_id + 1) probing and observe
        // latest_id across the GC gap even though no boundary file exists.
        tokio::time::timeout(
            Duration::from_secs(5),
            status_rx.wait_for(|s| s.current_manifest.id() >= latest_id),
        )
        .await
        .expect("timed out waiting for DB to observe manifest across GC gap without boundary file")
        .expect("status channel closed unexpectedly");
        assert_eq!(db.current_manifest_id(), latest_id);

        db.close_with_options(CloseOptions { flush_type: None })
            .await
            .expect("db close failed");
    }

    #[tokio::test]
    async fn test_prepare_handoff_and_preclaimed_manifest_zero_s3_cutover() {
        use super::PreparedWriterManifest;
        use crate::config::FlushType;
        use std::time::Duration;

        let path = "zero-pause-handoff-cutover";
        let main_backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wal_backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let settings = Settings {
            manifest_poll_interval: Duration::from_millis(20),
            ..Settings::default()
        };

        // 1. Open `blue` with a separate WAL store (standing in for Quorum-WAL)
        //    and write pre-handoff keys.
        let blue_store = Arc::new(CountingGatedStore::new(main_backing.clone()));
        let blue = crate::Db::builder(path, blue_store.clone())
            .with_wal_object_store(wal_backing.clone())
            .with_settings(settings.clone())
            .with_deferred_compactor_init(true)
            .build()
            .await
            .expect("blue open failed");

        blue.put(b"pre_k1", b"pre_v1").await.unwrap();

        // 2. Pre-cutover: `blue.prepare_handoff()` flushes L0 and pauses S3 tasks.
        let prep = blue
            .prepare_handoff()
            .await
            .expect("prepare_handoff failed");
        assert!(prep.manifest_id >= 2);
        assert_eq!(prep.writer_epoch, 1);
        assert!(prep.last_l0_seq >= 1);

        // 3. Pre-cutover: `green` pre-claims writer_epoch = 2 in object storage
        //    while `blue` is still live!
        let preclaimed = PreparedWriterManifest::claim(
            path,
            main_backing.clone(),
            Some(prep.manifest_id),
            EpochClaim::ExpectCurrent(prep.writer_epoch),
            Duration::from_secs(30),
            true,
            None,
        )
        .await
        .expect("preclaim failed");
        assert_eq!(preclaimed.writer_epoch(), 2);
        assert_eq!(preclaimed.manifest_id(), prep.manifest_id + 1);

        // 4. Wait longer than several manifest_poll_interval ticks (5 x 20ms) and
        //    keep reading & writing on `blue`: `blue` MUST stay live and unfenced!
        tokio::time::sleep(Duration::from_millis(120)).await;
        blue.put(b"post_k1", b"post_v1")
            .await
            .expect("blue must remain writable after green preclaimed manifest");
        assert_eq!(
            blue.get(b"pre_k1").await.unwrap().as_deref(),
            Some(b"pre_v1".as_slice())
        );
        assert_eq!(
            blue.get(b"post_k1").await.unwrap().as_deref(),
            Some(b"post_v1".as_slice())
        );

        // 5. Cutover step 1: `blue.close_for_handoff(FlushType::Wal)` must succeed
        //    cleanly with ZERO main object-store manifest writes!
        let blue_before_close = blue_store.counts();
        blue.close_for_handoff(Some(FlushType::Wal))
            .await
            .expect("blue close_for_handoff failed");
        let blue_after_close = blue_store.counts();
        assert_eq!(
            blue_after_close.manifest_put - blue_before_close.manifest_put,
            0,
            "close_for_handoff must not write a manifest to main object store"
        );
        assert_eq!(
            blue_after_close.manifest_get - blue_before_close.manifest_get,
            0,
            "close_for_handoff must not poll manifests on main object store"
        );

        // 6. Cutover step 2: `green` opens with the pre-claimed manifest,
        //    deferred compactor init, and skip_post_replay_manifest_refresh:
        //    ZERO manifest/compactions calls on the caller task during build!
        let green_store = Arc::new(CountingGatedStore::new(main_backing.clone()));
        let green = crate::Db::builder(path, green_store.clone())
            .with_wal_object_store(wal_backing.clone())
            .with_settings(settings)
            .with_preclaimed_manifest(preclaimed)
            .with_deferred_compactor_init(true)
            .with_skip_post_replay_manifest_refresh(true)
            .build()
            .await
            .expect("green preclaimed open failed");
        let green_open_caller = green_store.caller_counts();
        assert_eq!(
            green_open_caller.manifest_get, 0,
            "preclaimed build must do 0 manifest GETs on caller task"
        );
        assert_eq!(
            green_open_caller.manifest_put, 0,
            "preclaimed build must do 0 manifest PUTs on caller task"
        );
        assert_eq!(
            green_open_caller.manifest_list, 0,
            "preclaimed build must do 0 manifest LISTs on caller task"
        );
        assert_eq!(
            green_open_caller.manifest_list_with_offset, 0,
            "preclaimed build must do 0 manifest LIST-with-offset on caller task"
        );
        assert_eq!(
            green_open_caller.compactions_put, 0,
            "deferred compactor init must do 0 compactions PUTs on caller task"
        );

        // 7. Strict RPO=0 verification: green sees both pre-prepare (L0) and
        //    post-prepare (WAL tail) writes and can accept new writes.
        assert_eq!(
            green.get(b"pre_k1").await.unwrap().as_deref(),
            Some(b"pre_v1".as_slice())
        );
        assert_eq!(
            green.get(b"post_k1").await.unwrap().as_deref(),
            Some(b"post_v1".as_slice())
        );
        green.put(b"green_k1", b"green_v1").await.unwrap();
        assert_eq!(
            green.get(b"green_k1").await.unwrap().as_deref(),
            Some(b"green_v1".as_slice())
        );

        green.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_resume_after_aborted_handoff() {
        use crate::config::{FlushOptions, FlushType};
        use std::time::Duration;

        let path = "resume-aborted-handoff";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = crate::Db::builder(path, backing.clone())
            .with_settings(Settings {
                manifest_poll_interval: Duration::from_millis(20),
                ..Settings::default()
            })
            .with_deferred_compactor_init(true)
            .build()
            .await
            .unwrap();

        db.put(b"k1", b"v1").await.unwrap();
        let prep1 = db.prepare_handoff().await.unwrap();
        assert!(prep1.last_l0_seq >= 1);

        // Calling prepare_handoff a second time is idempotent and flushes new writes.
        db.put(b"k2", b"v2").await.unwrap();
        let prep2 = db.prepare_handoff().await.unwrap();
        assert!(prep2.last_l0_seq > prep1.last_l0_seq);

        // Abort the handoff and resume normal background tasks.
        db.resume_after_aborted_handoff().await.unwrap();
        db.put(b"k3", b"v3").await.unwrap();
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .expect("memtable flush must work after resume_after_aborted_handoff");
        assert!(db.status().current_manifest.last_l0_seq() > prep2.last_l0_seq);

        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_preclaimed_manifest_fenced_by_rogue_writer() {
        use super::PreparedWriterManifest;
        use std::time::Duration;

        let path = "preclaimed-rogue-fence";
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let blue = crate::Db::builder(path, backing.clone())
            .with_settings(Settings {
                manifest_poll_interval: Duration::from_millis(20),
                ..Settings::default()
            })
            .build()
            .await
            .unwrap();
        blue.put(b"k1", b"v1").await.unwrap();
        let prep = blue.prepare_handoff().await.unwrap();

        // Green pre-claims epoch 2.
        let preclaimed = PreparedWriterManifest::claim(
            path,
            backing.clone(),
            Some(prep.manifest_id),
            EpochClaim::ExpectCurrent(prep.writer_epoch),
            Duration::from_secs(30),
            true,
            None,
        )
        .await
        .unwrap();
        assert_eq!(preclaimed.writer_epoch(), 2);

        // Rogue writer steals epoch 3!
        let rogue = crate::Db::builder(path, backing.clone())
            .build()
            .await
            .unwrap();
        assert_eq!(rogue.manifest().writer_epoch(), 3);
        rogue.put(b"rogue", b"yes").await.unwrap();

        // If green opens with skip_post_replay_manifest_refresh=false, replay
        // immediately detects fencing; even with skip=true, refresh_manifest()
        // detects fencing immediately.
        let green = crate::Db::builder(path, backing.clone())
            .with_preclaimed_manifest(preclaimed)
            .with_skip_post_replay_manifest_refresh(true)
            .with_deferred_compactor_init(true)
            .build()
            .await;
        match green {
            Err(err) => assert_eq!(err.kind(), ErrorKind::Closed(crate::CloseReason::Fenced)),
            Ok(db) => {
                let err = db.refresh_manifest().await.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Closed(crate::CloseReason::Fenced));
                let _ = db.close().await;
            }
        }

        blue.close_for_handoff(None).await.unwrap();
        let _ = rogue.close().await;
    }
}
