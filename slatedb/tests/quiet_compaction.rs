//! Check quiet compaction through the writer, snapshot, transaction, GC, and reopen paths.

#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::ObjectStoreExt;
use slatedb::admin::Admin;
use slatedb::compactor::{
    CompactionScheduler, CompactionSchedulerSupplier, CompactionSpec, CompactorStateView, SourceId,
};
use slatedb::config::*;
use slatedb::{CompactorBuilder, IsolationLevel, IterationOrder, RawDb as Db, WriteBatch};

const ROOT: &str = "quiet-model";

#[derive(Clone, Default)]
struct MergeAll(Arc<std::sync::atomic::AtomicBool>);

impl CompactionSchedulerSupplier for MergeAll {
    fn compaction_scheduler(
        &self,
        _: &CompactorOptions,
    ) -> Box<dyn CompactionScheduler + Send + Sync> {
        Box::new(self.clone())
    }
}

impl CompactionScheduler for MergeAll {
    fn propose(&self, state: &CompactorStateView) -> Vec<CompactionSpec> {
        let m = state.manifest();
        if m.l0().is_empty() || !self.0.swap(false, std::sync::atomic::Ordering::AcqRel) {
            return Vec::new();
        }
        let sources = m
            .l0()
            .iter()
            .map(|v| SourceId::SstView(v.id))
            .chain(m.compacted().iter().map(|sr| SourceId::SortedRun(sr.id)))
            .collect();
        vec![CompactionSpec::new(sources, 0)]
    }
}

async fn open(store: &Arc<InMemory>, scheduler: &MergeAll) -> Db {
    let options = CompactorOptions {
        quiet_embedded: true,
        poll_interval: Duration::from_secs(3600),
        checkpoint_lifetime: Duration::from_millis(100),
        worker: Some(CompactionWorkerOptions {
            min_spliced_sst_size: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    Db::builder(ROOT, store.clone())
        .with_settings(Settings {
            flush_interval: None,
            l0_max_ssts: 32,
            default_ttl_millis: Some(86_400_000),
            garbage_collector_options: None,
            compactor_options: None,
            ..Default::default()
        })
        .with_compactor_builder(
            CompactorBuilder::new(ROOT, store.clone())
                .with_options(options)
                .with_scheduler_supplier(Arc::new(scheduler.clone())),
        )
        .build()
        .await
        .unwrap()
}

async fn flush(db: &Db) {
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
}

async fn compact(db: &Db, scheduler: &MergeAll) {
    scheduler
        .0
        .store(true, std::sync::atomic::Ordering::Release);
    assert!(db.wake_compactor());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            db.refresh_manifest().await.unwrap();
            if db.manifest().l0().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

async fn check(db: &Db, model: &BTreeMap<u8, Bytes>) {
    for order in [IterationOrder::Ascending, IterationOrder::Descending] {
        let mut keys: Vec<_> = model.keys().copied().collect();
        if matches!(order, IterationOrder::Descending) {
            keys.reverse();
        }
        let mut scan = db
            .scan_with_options(.., &ScanOptions::default().with_order(order))
            .await
            .unwrap();
        for key in keys {
            let row = scan.next().await.unwrap().unwrap();
            assert_eq!(row.key.as_ref(), &[key]);
            assert_eq!(row.value, model[&key]);
        }
        assert!(scan.next().await.unwrap().is_none());
    }
}

#[rstest::rstest]
#[case(12345)]
#[case(91713)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_compaction_matches_model_after_gc_and_reopen(#[case] mut seed: u32) {
    let scheduler = MergeAll::default();
    let store = Arc::new(InMemory::new());
    let db = open(&store, &scheduler).await;
    let mut model = BTreeMap::new();
    for tenant in 0..8 {
        let mut batch = WriteBatch::new();
        for i in 0..16 {
            let key = tenant * 16 + i;
            let value = Bytes::copy_from_slice(&[key]);
            batch.put([key], &value);
            model.insert(key, value);
        }
        db.write(batch).await.unwrap();
        flush(&db).await;
    }
    db.put_with_options(
        [150],
        b"expires",
        &PutOptions {
            ttl: Ttl::ExpireAtMillis(1),
        },
        &WriteOptions::default(),
    )
    .await
    .unwrap();
    flush(&db).await;
    let cold = db
        .manifest()
        .l0()
        .iter()
        .find(|v| v.sst.info.first_entry.as_deref() == Some(&[96]))
        .unwrap()
        .sst
        .id;
    compact(&db, &scheduler).await;
    let snapshot = db.snapshot().unwrap();
    let initial = model.clone();
    for wave in 0..6 {
        let tx = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        for _ in 0..40 {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            let key = (seed % 32) as u8;
            if seed.is_multiple_of(3) {
                tx.delete([key]).unwrap();
                model.remove(&key);
            } else {
                let v = Bytes::copy_from_slice(&[wave, key]);
                tx.put([key], &v).unwrap();
                model.insert(key, v);
            }
        }
        tx.commit().await.unwrap();
        flush(&db).await;
        compact(&db, &scheduler).await;
        check(&db, &model).await;
        for (&key, value) in &initial {
            assert_eq!(snapshot.get([key]).await.unwrap().as_ref(), Some(value));
        }
    }
    drop(snapshot);
    let admin = Admin::builder(ROOT, store.clone()).build();
    let mut gc = GarbageCollectorOptions::default();
    gc.compacted_options.as_mut().unwrap().min_age = Duration::ZERO;
    tokio::time::sleep(Duration::from_millis(150)).await;
    admin.run_gc_once(gc.clone()).await.unwrap();
    let path = Path::from(format!("{ROOT}/compacted/{}.sst", cold.value()));
    store.head(&path).await.unwrap();
    assert!(db.manifest().compacted()[0]
        .sst_views()
        .iter()
        .any(|v| v.sst.id == cold));
    db.put([96], b"new").await.unwrap();
    model.insert(96, Bytes::from_static(b"new"));
    db.prepare_handoff().await.unwrap();
    assert!(db.wake_compactor());
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!db.manifest().l0().is_empty());
    db.resume_after_aborted_handoff().await.unwrap();
    compact(&db, &scheduler).await;
    db.close().await.unwrap();
    let db = open(&store, &scheduler).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    admin.run_gc_once(gc).await.unwrap();
    assert!(matches!(
        store.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    db.close().await.unwrap();
    let db = open(&store, &scheduler).await;
    check(&db, &model).await;
    let m = db.manifest();
    let views = m.compacted()[0].sst_views();
    assert_eq!(
        views.len(),
        views.iter().map(|v| v.id).collect::<HashSet<_>>().len()
    );
    db.close().await.unwrap();
}

#[cfg(feature = "compaction_filters")]
#[rstest::rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn tenant_filter_runs_on_disjoint_inputs_with_trivial_moves_enabled(#[case] skip_kept: bool) {
    use slatedb::{
        CompactionFilter, CompactionFilterDecision, CompactionFilterError,
        CompactionFilterSupplier, CompactionJobContext, RowEntry,
    };

    struct TenantFilter(bool);

    #[async_trait::async_trait]
    impl CompactionFilterSupplier for TenantFilter {
        fn can_skip_range(&self, first_key: &[u8], _: std::ops::Bound<&[u8]>) -> bool {
            self.0 && first_key >= b"keep/".as_slice()
        }

        async fn create_compaction_filter(
            &self,
            _: &CompactionJobContext,
        ) -> Result<Box<dyn CompactionFilter>, CompactionFilterError> {
            Ok(Box::new(TenantFilter(self.0)))
        }
    }

    #[async_trait::async_trait]
    impl CompactionFilter for TenantFilter {
        async fn filter(
            &mut self,
            entry: &RowEntry,
        ) -> Result<CompactionFilterDecision, CompactionFilterError> {
            Ok(if entry.key.starts_with(b"drop/") {
                CompactionFilterDecision::Drop
            } else {
                CompactionFilterDecision::Keep
            })
        }
        async fn on_compaction_end(&mut self) -> Result<(), CompactionFilterError> {
            Ok(())
        }
    }

    let scheduler = MergeAll::default();
    let store = Arc::new(InMemory::new());
    let options = CompactorOptions {
        quiet_embedded: true,
        enable_trivial_move: true,
        poll_interval: Duration::from_secs(3600),
        worker: Some(CompactionWorkerOptions {
            min_spliced_sst_size: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let db = Db::builder(ROOT, store.clone())
        .with_compactor_builder(
            CompactorBuilder::new(ROOT, store)
                .with_options(options)
                .with_scheduler_supplier(Arc::new(scheduler.clone()))
                .with_compaction_filter_supplier(Arc::new(TenantFilter(skip_kept))),
        )
        .build()
        .await
        .unwrap();
    for key in [b"drop/a".as_slice(), b"keep/b"] {
        db.put(key, b"value").await.unwrap();
        flush(&db).await;
    }
    let kept_sst = db.manifest().l0().front().unwrap().sst.id;
    compact(&db, &scheduler).await;
    assert_eq!(
        db.manifest().compacted()[0].sst_views()[0].sst.id == kept_sst,
        skip_kept
    );
    assert!(db.get(b"drop/a").await.unwrap().is_none());
    assert_eq!(
        db.get(b"keep/b").await.unwrap(),
        Some(Bytes::from_static(b"value"))
    );
    db.close().await.unwrap();
}

#[rstest::rstest]
#[case(13579)]
#[case(93741)]
#[tokio::test]
async fn bridging_flushes_retain_cold_files_and_match_the_scan_model(#[case] mut seed: u32) {
    let store = Arc::new(InMemory::new());
    let scheduler = MergeAll::default();
    let db = open(&store, &scheduler).await;
    let mut model = BTreeMap::new();
    for prefix in 0..20 {
        let mut batch = WriteBatch::new();
        for k in 0..8 {
            let key = Bytes::from(format!("t{prefix:02}/{k}"));
            let value = Bytes::from_static(b"base");
            batch.put(&key, &value);
            model.insert(key, value);
        }
        db.write(batch).await.unwrap();
        flush(&db).await;
    }
    compact(&db, &scheduler).await;
    let cold: HashSet<_> = db.manifest().compacted()[0]
        .sst_views()
        .iter()
        .filter(|v| {
            (b"t01/".as_slice()..b"t19/".as_slice())
                .contains(&v.sst.info.first_entry.as_ref().unwrap().as_ref())
        })
        .map(|v| v.sst.id)
        .collect();
    assert_eq!(cold.len(), 18);
    for wave in 0..6 {
        let mut batch = WriteBatch::new();
        for i in 0..32 {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            let key = Bytes::from(match i % 4 {
                0 => format!("t01_between{}", seed % 8),
                1 => format!("t02_between{}", seed % 8),
                2 => format!("t00/{}", seed % 8),
                _ => format!("t19/{}", seed % 8),
            });
            if seed.is_multiple_of(5) {
                batch.delete(&key);
                model.remove(&key);
            } else {
                let val = Bytes::from(vec![wave; if wave % 2 == 0 { 8 } else { 2048 }]);
                batch.put(&key, &val);
                model.insert(key, val);
            }
        }
        db.write(batch).await.unwrap();
        flush(&db).await;
        compact(&db, &scheduler).await;
        let mut scan = db.scan(..).await.unwrap();
        for (key, val) in &model {
            let entry = scan.next().await.unwrap().unwrap();
            assert_eq!((&entry.key, &entry.value), (key, val));
        }
        assert!(scan.next().await.unwrap().is_none());
        let ids = db.manifest().compacted()[0]
            .sst_views()
            .iter()
            .map(|v| v.sst.id)
            .collect();
        assert!(cold.is_subset(&ids));
    }
    db.close().await.unwrap();
}

#[path = "../examples/compaction_write_amp/store.rs"]
mod counted_store;

#[tokio::test]
async fn sharded_blob_compaction_moves_cold_views_and_copies_hot_references() {
    let store = Arc::new(counted_store::Store::default());
    let scheduler = MergeAll::default();
    let compactor = CompactorBuilder::new(ROOT, store.clone())
        .with_scheduler_supplier(Arc::new(scheduler.clone()))
        .with_options(CompactorOptions {
            quiet_embedded: true,
            enable_trivial_move: true,
            worker: Some(CompactionWorkerOptions {
                min_spliced_sst_size: 128,
                ..Default::default()
            }),
            ..Default::default()
        });
    #[cfg(feature = "compaction_filters")]
    let compactor = {
        use slatedb::{
            CompactionFilter, CompactionFilterDecision, CompactionFilterError,
            CompactionFilterSupplier, CompactionJobContext, RowEntry,
        };
        struct Keep;
        #[async_trait::async_trait]
        impl CompactionFilterSupplier for Keep {
            fn inspects_values(&self) -> bool {
                false
            }
            fn can_skip_range(&self, _: &[u8], _: std::ops::Bound<&[u8]>) -> bool {
                true
            }
            async fn create_compaction_filter(
                &self,
                _: &CompactionJobContext,
            ) -> Result<Box<dyn CompactionFilter>, CompactionFilterError> {
                Ok(Box::new(Keep))
            }
        }
        #[async_trait::async_trait]
        impl CompactionFilter for Keep {
            async fn filter(
                &mut self,
                _: &RowEntry,
            ) -> Result<CompactionFilterDecision, CompactionFilterError> {
                Ok(CompactionFilterDecision::Keep)
            }
            async fn on_compaction_end(&mut self) -> Result<(), CompactionFilterError> {
                Ok(())
            }
        }
        compactor.with_compaction_filter_supplier(Arc::new(Keep))
    };
    let db = Db::builder(ROOT, store.clone())
        .with_settings(Settings {
            l0_max_sst_size: Some(32 * 1024),
            blob_min_value_size: Some(1024),
            garbage_collector_options: None,
            ..Default::default()
        })
        .with_sst_block_size(SstBlockSize::Block1Kib)
        .with_compactor_builder(compactor)
        .build()
        .await
        .unwrap();
    let mut batch = WriteBatch::new();
    let base = Bytes::from(vec![7; 1024]);
    for i in 0..1000u32 {
        batch.put(i.to_be_bytes(), base.clone());
    }
    db.write(batch).await.unwrap();
    flush(&db).await;
    let m = db.manifest();
    let shards: Vec<_> = m.l0().iter().map(|v| v.id).collect();
    assert!(shards.len() > 1);
    assert!(shards
        .windows(2)
        .all(|p| p[0] > p[1] && p[0].timestamp_ms() == p[1].timestamp_ms()));
    compact(&db, &scheduler).await;
    assert_eq!(
        db.manifest().last_compacted_l0_sst_view_id(),
        Some(shards[0])
    );
    let m = db.manifest();
    let run = &m.compacted()[0];
    assert_eq!(
        run.sst_views()
            .iter()
            .map(|v| v.sst.id.value())
            .collect::<Vec<_>>(),
        shards.iter().copied().rev().collect::<Vec<_>>()
    );
    let index = 155u32;
    let replacement = Bytes::from(vec![3; 1024]);
    db.put(index.to_be_bytes(), &replacement).await.unwrap();
    flush(&db).await;
    let before = store.snapshot();
    compact(&db, &scheduler).await;
    let after = store.snapshot();
    for metric in [
        "blob_gets",
        "blob_puts",
        "compactions_lists",
        "compactions_gets",
    ] {
        assert_eq!(before.get(metric), after.get(metric), "{metric}");
    }
    assert!(
        db.manifest().compacted()[0]
            .sst_views()
            .iter()
            .filter(|v| v.visible_range().is_some())
            .count()
            >= 2
    );
    let mut scan = db.scan(..).await.unwrap();
    for i in 0..1000u32 {
        let row = scan.next().await.unwrap().unwrap();
        assert_eq!(row.key.as_ref(), i.to_be_bytes());
        assert_eq!(&row.value, if i == index { &replacement } else { &base });
    }
    assert!(scan.next().await.unwrap().is_none());
    db.close().await.unwrap();
}
