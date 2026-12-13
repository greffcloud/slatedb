#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use slatedb::config::{
    CheckpointOptions, CompactionWorkerOptions, CompactorOptions, DbReaderOptions, FlushOptions,
    FlushType, Settings, SizeTieredCompactionSchedulerOptions, WriteOptions,
};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;
use slatedb::prefix_extractor::{PrefixExtractor, PrefixTarget};
use slatedb::write_observer::{KeyRange, WriteObserver};
use slatedb::{
    CompactorBuilder, DbReaderMode, ErrorKind, IsolationLevel, MergeOperator, MergeOperatorError,
    RawDb as Db, RawDbReader as DbReader, RowEntry, ValueDeletable, WriteBatch,
};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Open(u64),
    Write {
        seq: u64,
        keys: Vec<Bytes>,
    },
    MarkChanged {
        seq: u64,
        ranges: Vec<(Bound<Bytes>, Bound<Bytes>)>,
    },
    Dropped,
}

#[derive(Default)]
struct RecordingLog {
    events: Mutex<Vec<Event>>,
    dropped: AtomicBool,
}

impl RecordingLog {
    fn events(&self) -> Vec<Event> {
        self.events.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.events.lock().unwrap().clear();
    }

    fn is_dropped(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }
}

/// Owned observer backed by a shared log and unlocked local state (`last_seq`) to verify `&mut self`
/// exclusivity and deterministic `Drop` on close.
struct RecordingObserver {
    log: Arc<RecordingLog>,
    last_seq: u64,
}

impl RecordingObserver {
    fn new() -> (Arc<RecordingLog>, Box<Self>) {
        let log = Arc::new(RecordingLog::default());
        let observer = Box::new(Self {
            log: log.clone(),
            last_seq: 0,
        });
        (log, observer)
    }
}

impl WriteObserver for RecordingObserver {
    fn open(&mut self, last_l0_seq: u64) {
        self.last_seq = last_l0_seq;
        self.log
            .events
            .lock()
            .unwrap()
            .push(Event::Open(last_l0_seq));
    }

    fn write(&mut self, seq: u64, entries: &[RowEntry]) {
        assert!(
            seq >= self.last_seq,
            "write seq regressed: {seq} < {}",
            self.last_seq
        );
        self.last_seq = seq;
        // Verify ascending key order and matching sequence number.
        for window in entries.windows(2) {
            assert!(window[0].key <= window[1].key);
        }
        for entry in entries {
            assert_eq!(entry.seq, seq);
        }
        self.log.events.lock().unwrap().push(Event::Write {
            seq,
            keys: entries.iter().map(|e| e.key.clone()).collect(),
        });
    }

    fn mark_changed(&mut self, seq: u64, ranges: &[KeyRange<'_>]) {
        assert!(
            seq >= self.last_seq,
            "mark_changed seq regressed: {seq} < {}",
            self.last_seq
        );
        self.last_seq = seq;
        let owned = ranges
            .iter()
            .map(|r| {
                (
                    r.start.map(Bytes::copy_from_slice),
                    r.end.map(Bytes::copy_from_slice),
                )
            })
            .collect();
        self.log
            .events
            .lock()
            .unwrap()
            .push(Event::MarkChanged { seq, ranges: owned });
    }
}

impl Drop for RecordingObserver {
    fn drop(&mut self) {
        self.log.dropped.store(true, Ordering::Release);
        self.log.events.lock().unwrap().push(Event::Dropped);
    }
}

struct ConcatMerge;

impl MergeOperator for ConcatMerge {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        value: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let mut out = existing_value.map(|v| v.to_vec()).unwrap_or_default();
        out.extend_from_slice(&value);
        Ok(Bytes::from(out))
    }
}

struct PrefixBySlash;

impl PrefixExtractor for PrefixBySlash {
    fn name(&self) -> &str {
        "slash-prefix"
    }

    fn prefix_len(&self, target: &PrefixTarget) -> Option<usize> {
        let bytes = match target {
            PrefixTarget::Point(b) | PrefixTarget::Prefix(b) => b.as_ref(),
        };
        bytes.iter().position(|&b| b == b'/').map(|i| i + 1)
    }
}

#[tokio::test]
async fn test_db_write_observer_lifecycle_replay_and_drop() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_db_write_observer_lifecycle";

    // Write one flushed L0 key and two unflushed WAL keys, then reopen with an observer.
    let db = Db::builder(path, store.clone())
        .with_settings(Settings {
            flush_interval: None,
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let h1 = db.put(b"a", b"1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    let h2 = db.put(b"c", b"3").await.unwrap();
    let h3 = db.put(b"b", b"2").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::Wal,
    })
    .await
    .unwrap();
    // Drop without closing cleanly so h2 and h3 stay in the WAL only.
    drop(db);

    let (log, observer) = RecordingObserver::new();
    let db = Db::builder(path, store.clone())
        .with_write_observer(observer)
        .build()
        .await
        .unwrap();

    // Open receives last_l0_seq, followed by WAL replay in ascending seq order.
    assert_eq!(db.last_committed_seq(), h3.seqnum());
    assert_eq!(
        log.events(),
        vec![
            Event::Open(h1.seqnum()),
            Event::Write {
                seq: h2.seqnum(),
                keys: vec![Bytes::from_static(b"c")],
            },
            Event::Write {
                seq: h3.seqnum(),
                keys: vec![Bytes::from_static(b"b")],
            },
        ]
    );
    log.clear();

    // Live batch write delivers keys in ascending order.
    let mut batch = WriteBatch::new();
    batch.put(b"z", b"last");
    batch.put(b"d", b"first");
    let h4 = db
        .write_with_options(batch, &WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(db.last_committed_seq(), h4.seqnum());
    assert_eq!(
        log.events(),
        vec![Event::Write {
            seq: h4.seqnum(),
            keys: vec![Bytes::from_static(b"d"), Bytes::from_static(b"z")],
        }]
    );

    // Closing drops the observer even while Db and a snapshot handle remain alive.
    let _snap = db.snapshot().unwrap();
    assert!(!log.is_dropped());
    db.close().await.unwrap();
    assert!(log.is_dropped());
    assert_eq!(log.events().last(), Some(&Event::Dropped));
}

#[tokio::test]
async fn test_db_write_runs_before_last_committed_seq_advances() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_slot: Arc<Mutex<Option<Db>>> = Arc::new(Mutex::new(None));
    let observed_before = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));

    struct OrderCheckObserver {
        db_slot: Arc<Mutex<Option<Db>>>,
        observed: Arc<Mutex<Vec<(u64, u64)>>>,
    }

    impl WriteObserver for OrderCheckObserver {
        fn write(&mut self, seq: u64, _entries: &[RowEntry]) {
            if let Some(db) = self.db_slot.lock().unwrap().as_ref() {
                self.observed
                    .lock()
                    .unwrap()
                    .push((seq, db.last_committed_seq()));
            }
        }
    }

    let observer = Box::new(OrderCheckObserver {
        db_slot: db_slot.clone(),
        observed: observed_before.clone(),
    });
    let db = Db::builder("/test_write_before_seq", store)
        .with_write_observer(observer)
        .build()
        .await
        .unwrap();
    *db_slot.lock().unwrap() = Some(db.clone());

    let h = db.put(b"k", b"v").await.unwrap();
    assert_eq!(db.last_committed_seq(), h.seqnum());
    assert_eq!(*observed_before.lock().unwrap(), vec![(h.seqnum(), 0)]);

    // Drop the stored Db clone before closing so no extra handle lingers.
    *db_slot.lock().unwrap() = None;
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_snapshot_at_seq_and_transaction_primitives() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = Db::open("/test_snapshot_and_txn_primitives", store)
        .await
        .unwrap();

    let h1 = db.put(b"k", b"v1").await.unwrap();
    let guard = db.snapshot().unwrap();
    let h2 = db.put(b"k", b"v2").await.unwrap();
    let h3 = db.put(b"k", b"v3").await.unwrap();

    // Derive a snapshot at h2 from guard (at h1), then drop guard and flush.
    let snap_h2 = guard.at_seq(h2.seqnum()).unwrap();
    assert_eq!(snap_h2.seq(), h2.seqnum());
    drop(guard);
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    assert_eq!(snap_h2.get(b"k").await.unwrap(), Some(Bytes::from("v2")));

    // Out-of-bounds sequence numbers fail with Invalid.
    let err_low = snap_h2.at_seq(h1.seqnum()).err().unwrap();
    assert_eq!(err_low.kind(), ErrorKind::Invalid);
    let err_high = snap_h2.at_seq(h3.seqnum() + 1).err().unwrap();
    assert_eq!(err_high.kind(), ErrorKind::Invalid);

    // Transaction::snapshot reads committed state at txn.seqnum() without uncommitted writes.
    let txn = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    txn.put(b"k", b"uncommitted").unwrap();
    let txn_snap = txn.snapshot().unwrap();
    assert_eq!(txn_snap.seq(), txn.seqnum());
    assert_eq!(txn_snap.get(b"k").await.unwrap(), Some(Bytes::from("v3")));

    // mark_read_range detects phantom inserts inside the range on commit.
    txn.mark_read_range(b"r/a"..b"r/z").unwrap();
    // Empty ranges mark nothing and do not panic.
    txn.mark_read_range(b"r/z"..b"r/a").unwrap();
    txn.mark_read_range(b"r/m"..b"r/m").unwrap();
    db.put(b"r/m", b"phantom").await.unwrap();
    let commit_err = txn.commit().await.unwrap_err();
    assert_eq!(commit_err.kind(), ErrorKind::Transaction);

    // txn_snap stays valid after txn drops/fails and still sees v3 without r/m.
    assert_eq!(txn_snap.get(b"k").await.unwrap(), Some(Bytes::from("v3")));
    assert_eq!(txn_snap.get(b"r/m").await.unwrap(), None);

    // A write outside the marked range does not conflict.
    let txn2 = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    txn2.mark_read_range(b"r/a"..b"r/c").unwrap();
    txn2.put(b"other", b"ok").unwrap();
    db.put(b"r/z", b"outside").await.unwrap();
    txn2.commit().await.unwrap();

    db.close().await.unwrap();
}

#[tokio::test]
async fn test_next_entry_preserves_unbased_merge_and_read_sst_index() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_next_entry_and_sst_index";
    let db = Db::builder(path, store.clone())
        .with_merge_operator(Arc::new(ConcatMerge))
        .build()
        .await
        .unwrap();

    db.put(b"a", b"val").await.unwrap();
    db.merge(b"b", b"m1").await.unwrap();
    db.merge(b"b", b"m2").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    let mut iter = db.scan(..).await.unwrap();
    let e1 = iter.next_entry().await.unwrap().unwrap();
    assert_eq!(e1.key.as_ref(), b"a");
    assert_eq!(e1.value, ValueDeletable::Value(Bytes::from_static(b"val")));
    let e2 = iter.next_entry().await.unwrap().unwrap();
    assert_eq!(e2.key.as_ref(), b"b");
    assert_eq!(e2.value, ValueDeletable::Merge(Bytes::from_static(b"m1m2")));
    assert!(iter.next_entry().await.unwrap().is_none());

    // read_sst_index reads the L0 SST block index through Db and DbReader.
    let manifest = db.manifest();
    let l0_view = &manifest.l0()[0];
    let db_index = db.read_sst_index(&l0_view.sst).await.unwrap();
    assert!(!db_index.is_empty());
    let (offset0, key0) = db_index.get(0).unwrap();
    assert!(key0 <= b"a".as_slice());

    let reader = DbReader::builder(path, store).build().await.unwrap();
    let reader_index = reader.read_sst_index(&l0_view.sst).await.unwrap();
    assert_eq!(reader_index.len(), db_index.len());
    assert_eq!(reader_index.get(0), Some((offset0, key0)));

    reader.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_reader_write_observer_wal_l0_mark_changed_and_snapshot_at_seq() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_reader_write_observer";

    let db = Db::builder(path, store.clone())
        .with_settings(Settings {
            flush_interval: None,
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let h1 = db.put(b"a", b"1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    let h2 = db.put(b"b", b"2").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::Wal,
    })
    .await
    .unwrap();

    let (log, observer) = RecordingObserver::new();
    let reader = DbReader::builder(path, store.clone())
        .with_options(DbReaderOptions {
            manifest_poll_interval: Duration::from_secs(3600),
            checkpoint_lifetime: Duration::from_secs(3 * 3600),
            ..Default::default()
        })
        .with_write_observer(observer)
        .build()
        .await
        .unwrap();

    // Initial open replays WAL above last_l0_seq.
    assert_eq!(reader.last_committed_seq(), h2.seqnum());
    assert_eq!(
        log.events(),
        vec![
            Event::Open(h1.seqnum()),
            Event::Write {
                seq: h2.seqnum(),
                keys: vec![Bytes::from_static(b"b")],
            },
        ]
    );
    // Let the poller consume its immediate t=0 tick while rx is empty so later polls are
    // strictly driven by refresh().
    tokio::time::sleep(Duration::from_millis(10)).await;
    reader.refresh().await.unwrap();
    log.clear();

    // Live WAL writes are replayed on refresh without mark_changed.
    let h3 = db.put(b"c", b"3").await.unwrap();
    let h4 = db.put(b"c", b"3b").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::Wal,
    })
    .await
    .unwrap();
    assert!(reader.refresh().await.unwrap());
    assert_eq!(reader.last_committed_seq(), h4.seqnum());
    assert_eq!(
        log.events(),
        vec![
            Event::Write {
                seq: h3.seqnum(),
                keys: vec![Bytes::from_static(b"c")],
            },
            Event::Write {
                seq: h4.seqnum(),
                keys: vec![Bytes::from_static(b"c")],
            },
        ]
    );
    log.clear();

    // DbReaderSnapshot::at_seq caps reads at an earlier retained WAL seq and retains the lease.
    let snap = reader.snapshot().await.unwrap();
    assert_eq!(snap.seq(), h4.seqnum());
    let snap_h3 = snap.at_seq(h3.seqnum()).unwrap();
    assert_eq!(snap_h3.seq(), h3.seqnum());
    assert_eq!(reader.min_snapshot_seq(), Some(h3.seqnum()));
    // Reject seq below last_l0_seq or above snap.seq().
    assert_eq!(
        snap.at_seq(h1.seqnum() - 1).err().unwrap().kind(),
        ErrorKind::Invalid
    );
    assert_eq!(
        snap.at_seq(h4.seqnum() + 1).err().unwrap().kind(),
        ErrorKind::Invalid
    );
    drop(snap);
    assert_eq!(reader.min_snapshot_seq(), Some(h3.seqnum()));
    assert_eq!(snap_h3.get(b"c").await.unwrap(), Some(Bytes::from("3")));

    // Flushing already-replayed writes to L0 does not trigger mark_changed.
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    assert!(reader.refresh().await.unwrap());
    assert!(
        !log.events()
            .iter()
            .any(|e| matches!(e, Event::MarkChanged { .. })),
        "already-replayed L0 flush must not call mark_changed: {:?}",
        log.events()
    );
    // snap_h3 still reads its old leased state cleanly after the reader moved on.
    assert_eq!(snap_h3.get(b"c").await.unwrap(), Some(Bytes::from("3")));
    drop(snap_h3);
    assert_eq!(reader.min_snapshot_seq(), None);
    log.clear();

    // Flushing unreplayed writes directly to L0 triggers mark_changed with the new L0 range.
    let h5 = db.put(b"m1", b"v5").await.unwrap();
    let h6 = db.put(b"m2", b"v6").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    assert!(reader.refresh().await.unwrap());
    assert_eq!(reader.last_committed_seq(), h6.seqnum());
    let events = log.events();
    let Some(Event::MarkChanged { seq, ranges }) = events.first() else {
        panic!("expected MarkChanged event first, got {events:?}");
    };
    assert_eq!(*seq, h6.seqnum());
    assert_eq!(ranges.len(), 1);
    let kr = KeyRange {
        start: ranges[0].0.as_ref().map(Bytes::as_ref),
        end: ranges[0].1.as_ref().map(Bytes::as_ref),
    };
    assert!(kr.contains(b"m1"));
    assert!(kr.contains(b"m2"));
    assert!(!kr.contains(b"a"));
    assert_eq!(events.len(), 1);
    assert_eq!(h5.seqnum() + 1, h6.seqnum());

    // Closing drops the observer even while DbReader and a snapshot handle remain alive.
    let _held_snap = reader.snapshot().await.unwrap();
    assert!(!log.is_dropped());
    reader.close().await.unwrap();
    assert!(log.is_dropped());
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_reader_mark_changed_falls_back_to_all_after_compaction() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_reader_mark_changed_compacted";

    let db = Db::builder(path, store.clone())
        .with_settings(Settings {
            flush_interval: None,
            garbage_collector_options: None,
            compactor_options: Some(CompactorOptions {
                poll_interval: Duration::from_millis(5),
                scheduler_options: SizeTieredCompactionSchedulerOptions {
                    min_compaction_sources: 2,
                    ..Default::default()
                }
                .into(),
                worker: Some(CompactionWorkerOptions {
                    compactions_poll_interval: Duration::from_millis(5),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    db.put(b"a", b"1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    let (log, observer) = RecordingObserver::new();
    let reader = DbReader::builder(path, store)
        .with_options(DbReaderOptions {
            manifest_poll_interval: Duration::from_secs(3600),
            checkpoint_lifetime: Duration::from_secs(3 * 3600),
            ..Default::default()
        })
        .with_write_observer(observer)
        .build()
        .await
        .unwrap();
    // Let the poller consume its immediate t=0 tick while rx is empty before flushing and
    // compacting unreplayed writes.
    tokio::time::sleep(Duration::from_millis(10)).await;
    reader.refresh().await.unwrap();
    log.clear();

    // Flush two L0 SSTs and wait for compaction to compact unreplayed L0 writes into a sorted run.
    for i in 0..3u8 {
        db.put([b'k', i], vec![b'v'; 64]).await.unwrap();
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while db.manifest().compacted().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for compaction"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert!(reader.refresh().await.unwrap());
    let events = log.events();
    let Some(Event::MarkChanged { ranges, .. }) = events.first() else {
        panic!("expected MarkChanged event after compacted L0 writes, got {events:?}");
    };
    assert_eq!(ranges, &vec![(Bound::Unbounded, Bound::Unbounded)]);

    reader.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_reader_checkpoint_mode_drops_observer_on_close() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_reader_checkpoint_observer";

    let db = Db::open(path, store.clone()).await.unwrap();
    let h1 = db.put(b"a", b"1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    let cp = db
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &CheckpointOptions::default(),
        )
        .await
        .unwrap();

    let (log, observer) = RecordingObserver::new();
    let reader = DbReader::builder(path, store)
        .with_reader_mode(DbReaderMode::Checkpoint(cp.id))
        .with_write_observer(observer)
        .build()
        .await
        .unwrap();

    assert_eq!(reader.last_committed_seq(), h1.seqnum());
    assert!(!reader.refresh().await.unwrap());
    assert_eq!(log.events(), vec![Event::Open(h1.seqnum())]);
    assert!(!log.is_dropped());

    reader.close().await.unwrap();
    assert!(log.is_dropped());
    assert_eq!(log.events(), vec![Event::Open(h1.seqnum()), Event::Dropped]);
    db.close().await.unwrap();
}

#[tokio::test]
async fn test_write_observer_disallows_segmented_custom_scheduler() {
    use slatedb::compactor::CompactionSchedulerSupplier;
    use slatedb::size_tiered_compaction::SizeTieredCompactionSchedulerSupplier;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_observer_segmented_custom_scheduler";
    let (_log, observer) = RecordingObserver::new();
    let scheduler: Arc<dyn CompactionSchedulerSupplier> =
        Arc::new(SizeTieredCompactionSchedulerSupplier::new());

    let err = match Db::builder(path, store)
        .with_segment_extractor(Arc::new(PrefixBySlash))
        .with_compactor_builder(
            CompactorBuilder::new(path, Arc::new(InMemory::new()))
                .with_options(CompactorOptions::default())
                .with_scheduler_supplier(scheduler),
        )
        .with_write_observer(observer)
        .build()
        .await
    {
        Ok(_) => panic!("expected invalid configuration error"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::Invalid);
}

#[cfg(feature = "compaction_filters")]
#[tokio::test]
async fn test_write_observer_disallows_compaction_filters() {
    use async_trait::async_trait;
    use slatedb::{
        CompactionFilter, CompactionFilterDecision, CompactionFilterError,
        CompactionFilterSupplier, CompactionJobContext,
    };

    struct KeepAll;

    #[async_trait]
    impl CompactionFilter for KeepAll {
        async fn filter(
            &mut self,
            _entry: &RowEntry,
        ) -> Result<CompactionFilterDecision, CompactionFilterError> {
            Ok(CompactionFilterDecision::Keep)
        }

        async fn on_compaction_end(&mut self) -> Result<(), CompactionFilterError> {
            Ok(())
        }
    }

    struct KeepAllSupplier;

    #[async_trait]
    impl CompactionFilterSupplier for KeepAllSupplier {
        async fn create_compaction_filter(
            &self,
            _ctx: &CompactionJobContext,
        ) -> Result<Box<dyn CompactionFilter>, CompactionFilterError> {
            Ok(Box::new(KeepAll))
        }
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_observer_compaction_filters";
    let (_log, observer) = RecordingObserver::new();

    let err = match Db::builder(path, store.clone())
        .with_compactor_builder(
            CompactorBuilder::new(path, store)
                .with_compaction_filter_supplier(Arc::new(KeepAllSupplier)),
        )
        .with_write_observer(observer)
        .build()
        .await
    {
        Ok(_) => panic!("expected invalid configuration error"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::Invalid);
}

#[cfg(feature = "compaction_filters")]
#[tokio::test]
async fn test_write_observer_allows_compaction_filters_when_opted_in() {
    use async_trait::async_trait;
    use slatedb::{
        CompactionFilter, CompactionFilterDecision, CompactionFilterError,
        CompactionFilterSupplier, CompactionJobContext,
    };

    struct DropDeadPrefix;

    #[async_trait]
    impl CompactionFilter for DropDeadPrefix {
        async fn filter(
            &mut self,
            entry: &RowEntry,
        ) -> Result<CompactionFilterDecision, CompactionFilterError> {
            if entry.key.starts_with(b"dead:") {
                Ok(CompactionFilterDecision::Drop)
            } else {
                Ok(CompactionFilterDecision::Keep)
            }
        }

        async fn on_compaction_end(&mut self) -> Result<(), CompactionFilterError> {
            Ok(())
        }
    }

    struct DropDeadPrefixSupplier;

    #[async_trait]
    impl CompactionFilterSupplier for DropDeadPrefixSupplier {
        async fn create_compaction_filter(
            &self,
            _ctx: &CompactionJobContext,
        ) -> Result<Box<dyn CompactionFilter>, CompactionFilterError> {
            Ok(Box::new(DropDeadPrefix))
        }
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = "/test_observer_compaction_filters_opt_in";
    let (log, observer) = RecordingObserver::new();

    let db = Db::builder(path, store.clone())
        .with_compactor_builder(
            CompactorBuilder::new(path, store)
                .with_compaction_filter_supplier(Arc::new(DropDeadPrefixSupplier)),
        )
        .with_write_observer(observer)
        .with_allow_compaction_filter_with_write_observer(true)
        .build()
        .await
        .expect("opt-in should allow write observer with compaction filter");

    db.put(b"live:k1", b"v1").await.unwrap();
    db.put(b"dead:k1", b"v2").await.unwrap();
    assert_eq!(
        db.get(b"live:k1").await.unwrap(),
        Some(Bytes::from_static(b"v1"))
    );
    assert!(!log.events.lock().unwrap().is_empty());
    db.close().await.unwrap();
}
