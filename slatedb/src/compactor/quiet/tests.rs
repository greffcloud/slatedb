use super::*;
use crate::admin::Admin;
use crate::compaction_filter::*;
use crate::config::{
    CompactionWorkerOptions, FlushOptions, FlushType, GarbageCollectorOptions, Settings,
};
use crate::{Db, PrefixExtractor, PrefixTarget, RowEntry};
use object_store::memory::InMemory;
use object_store::ObjectStoreExt;
use parking_lot::Mutex;
use tokio::sync::Semaphore;

#[derive(Clone, Default)]
struct Scheduler(Arc<Mutex<Vec<CompactionSpec>>>);

impl CompactionSchedulerSupplier for Scheduler {
    fn compaction_scheduler(
        &self,
        _: &CompactorOptions,
    ) -> Box<dyn CompactionScheduler + Send + Sync> {
        Box::new(self.clone())
    }
}

impl CompactionScheduler for Scheduler {
    fn propose(&self, _: &CompactorStateView) -> Vec<CompactionSpec> {
        std::mem::take(&mut *self.0.lock())
    }
}

struct Prefix;
impl PrefixExtractor for Prefix {
    fn name(&self) -> &str {
        "first-byte"
    }
    fn prefix_len(&self, _: &PrefixTarget) -> Option<usize> {
        Some(1)
    }
}

struct PauseFirst {
    entered: Semaphore,
    release: Semaphore,
}

struct Keep;
#[async_trait]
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

#[async_trait]
impl CompactionFilterSupplier for PauseFirst {
    async fn create_compaction_filter(
        &self,
        context: &CompactionJobContext,
    ) -> Result<Box<dyn CompactionFilter>, CompactionFilterError> {
        if context.destination == 1 {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        Ok(Box::new(Keep))
    }
}

async fn flush_key(db: &Db, key: &[u8]) {
    db.put(key, b"value").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
}

fn spec(db: &Db, prefix: &'static [u8], dest: Option<u32>) -> CompactionSpec {
    let sources = db
        .manifest()
        .segment(prefix)
        .unwrap()
        .l0()
        .iter()
        .map(|v| SourceId::SstView(v.id))
        .collect();
    let prefix = Bytes::from_static(prefix);
    match dest {
        Some(dst) => CompactionSpec::for_segment(prefix, sources, dst),
        None => CompactionSpec::drain_segment(prefix, sources),
    }
}

async fn drain(db: &Db, admin: &Admin, prefix: &'static [u8]) {
    let job = admin
        .submit_compaction(spec(db, prefix, None))
        .await
        .unwrap();
    assert!(db.wake_compactor());
    loop {
        if admin
            .read_compaction(job.id(), None)
            .await
            .unwrap()
            .is_some_and(|c| c.status() == CompactionStatus::Completed)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
}

#[rstest::rstest]
#[case("gc")]
#[case("unanchored")]
#[case("drain")]
#[case("handoff")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dispatch_while_an_older_job_is_blocked(#[case] operation: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let store = Arc::new(InMemory::new());
        let scheduler = Scheduler::default();
        let gate = Arc::new(PauseFirst {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let root = "concurrent-quiet";
        let options = CompactorOptions {
            quiet_embedded: true,
            max_concurrent_compactions: 2,
            poll_interval: Duration::from_secs(3600),
            worker: Some(CompactionWorkerOptions {
                max_subcompactions: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let db = Db::builder(root, store.clone())
            .with_settings(Settings {
                garbage_collector_options: None,
                flush_interval: None,
                ..Default::default()
            })
            .with_segment_extractor(Arc::new(Prefix))
            .with_compactor_builder(
                CompactorBuilder::new(root, store.clone())
                    .with_options(options)
                    .with_scheduler_supplier(Arc::new(scheduler.clone()))
                    .with_compaction_filter_supplier(gate.clone()),
            )
            .build()
            .await
            .unwrap();
        let admin = Admin::builder(root, store.clone()).build();
        for key in [b"a", b"b", b"c", b"d"] {
            flush_key(&db, key).await;
        }
        // Establish a terminal job so concurrent writer flushes can advance the L0 cutoff.
        if operation != "unanchored" {
            drain(&db, &admin, b"d").await;
        }
        scheduler.0.lock().push(spec(&db, b"a", Some(1)));
        db.wake_compactor();
        gate.entered.acquire().await.unwrap().forget();
        match operation {
            "drain" => {
                drain(&db, &admin, b"c").await;
                assert!(admin
                    .read_manifest(None)
                    .await
                    .unwrap()
                    .unwrap()
                    .segment(b"a")
                    .unwrap()
                    .compacted()
                    .is_empty());
            }
            "handoff" => {
                let handoff = db.prepare_handoff();
                tokio::pin!(handoff);
                tokio::select! {
                    _ = &mut handoff => panic!("handoff returned while the filter was running"),
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                }
                gate.release.add_permits(1);
                handoff.await.unwrap();
                db.resume_after_aborted_handoff().await.unwrap();
            }
            "unanchored" => {
                // The scheduler can repeat an older proposal while another segment makes progress.
                scheduler
                    .0
                    .lock()
                    .extend([spec(&db, b"a", Some(1)), spec(&db, b"b", Some(2))]);
                db.wake_compactor();
                loop {
                    let m = admin.read_manifest(None).await.unwrap().unwrap();
                    if !m.segment(b"b").unwrap().compacted().is_empty() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert_eq!(gate.entered.available_permits(), 0);
                gate.release.add_permits(1);
                loop {
                    let m = admin.read_manifest(None).await.unwrap().unwrap();
                    if !m.segment(b"a").unwrap().compacted().is_empty() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                let state = admin.read_compactor_state_view().await.unwrap();
                assert_eq!(state.compactions().unwrap().recent_compactions().count(), 0);
            }
            "gc" => {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let pending = Ulid::new();
                let path = Path::from(format!("{root}/compacted/{pending}.sst"));
                store
                    .put(&path, Bytes::from_static(b"uncommitted").into())
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
                flush_key(&db, b"e").await;
                scheduler.0.lock().push(spec(&db, b"b", Some(2)));
                db.wake_compactor();
                loop {
                    let m = admin.read_manifest(None).await.unwrap().unwrap();
                    if !m.segment(b"b").unwrap().compacted().is_empty() {
                        assert!(m.manifest.quiet_compaction_floor_ms > 0);
                        assert!(m.manifest.quiet_compaction_floor_ms < pending.timestamp_ms());
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                let mut gc = GarbageCollectorOptions::default();
                gc.compacted_options.as_mut().unwrap().min_age = Duration::ZERO;
                admin.run_gc_once(gc.clone()).await.unwrap();
                store.head(&path).await.unwrap();
                gate.release.add_permits(1);
                loop {
                    let m = admin.read_manifest(None).await.unwrap().unwrap();
                    if !m.segment(b"a").unwrap().compacted().is_empty() {
                        assert!(m.manifest.quiet_compaction_floor_ms > pending.timestamp_ms());
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                admin.run_gc_once(gc).await.unwrap();
                assert!(matches!(
                    store.head(&path).await,
                    Err(object_store::Error::NotFound { .. })
                ));
                assert_eq!(
                    db.get(b"a").await.unwrap(),
                    Some(Bytes::from_static(b"value"))
                );
            }
            _ => unreachable!(),
        }
        db.close().await.unwrap();
    })
    .await
    .expect("quiet coordinator did not make progress");
}

#[tokio::test(start_paused = true)]
async fn idle_ticks_skip_gets_and_discover_an_external_checkpoint() {
    use crate::test_utils::GatedObjectStore;
    let backing = Arc::new(InMemory::new());
    let store = Arc::new(GatedObjectStore::new(backing.clone()));
    let root = "quiet-idle";
    let db = Db::builder(root, store.clone())
        .with_settings(Settings {
            flush_interval: None,
            garbage_collector_options: None,
            manifest_poll_interval: Duration::from_millis(50),
            compactor_options: Some(CompactorOptions {
                quiet_embedded: true,
                poll_interval: Duration::from_millis(50),
                ..Default::default()
            }),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let initial = store.get_opts_gate.arrivals();
    let admin = Admin::builder(root, backing.clone()).build();
    let checkpoint = admin
        .create_detached_checkpoint(&Default::default())
        .await
        .unwrap();
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(store.get_opts_gate.arrivals(), initial);
    assert!(db
        .manifest()
        .checkpoints()
        .iter()
        .all(|c| c.id != checkpoint.id));
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while db
            .manifest()
            .checkpoints()
            .iter()
            .all(|c| c.id != checkpoint.id)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // A second writer fences this writer. The external check must reach storage again.
    let successor = Db::builder(root, backing)
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while db.inner.check_closed().is_ok() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the periodic check must observe the writer fence");
    let _ = db.close().await;
    successor.close().await.unwrap();
}
