use super::*;
use crate::admin::Admin;
#[cfg(feature = "compaction_filters")]
use crate::compaction_filter::*;
#[cfg(feature = "compaction_filters")]
use crate::config::CompactionWorkerOptions;
use crate::config::{FlushOptions, FlushType, GarbageCollectorOptions, Settings};
#[cfg(feature = "compaction_filters")]
use crate::RowEntry;
use crate::{PrefixExtractor, PrefixTarget, RawDb as Db};
use object_store::memory::InMemory;
use object_store::ObjectStoreExt;
use parking_lot::Mutex;
#[cfg(feature = "compaction_filters")]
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

#[cfg(feature = "compaction_filters")]
struct PauseFirst {
    entered: Semaphore,
    release: Semaphore,
}

#[cfg(feature = "compaction_filters")]
struct Keep;
#[cfg(feature = "compaction_filters")]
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

#[cfg(feature = "compaction_filters")]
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

#[cfg(feature = "compaction_filters")]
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

#[cfg(feature = "compaction_filters")]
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

struct UploadRace {
    db: Db,
    admin: Admin,
    store: Arc<InMemory>,
    uploads: Arc<crate::test_utils::GatedObjectStore>,
    scheduler: Scheduler,
}

impl UploadRace {
    async fn new() -> Self {
        let root = "quiet-upload";
        let store = Arc::new(InMemory::new());
        // Only the compactor's table store uses this gate. Manifest commits and L0 flushes can run.
        let uploads = Arc::new(crate::test_utils::GatedObjectStore::new(store.clone()));
        let scheduler = Scheduler::default();
        let db = Db::builder(root, store.clone())
            .with_settings(Settings {
                garbage_collector_options: None,
                flush_interval: None,
                ..Default::default()
            })
            .with_segment_extractor(Arc::new(Prefix))
            .with_compactor_builder(
                CompactorBuilder::new(root, uploads.clone())
                    .with_options(CompactorOptions {
                        quiet_embedded: true,
                        poll_interval: Duration::from_secs(3600),
                        worker_heartbeat_timeout: Duration::from_millis(1),
                        ..Default::default()
                    })
                    .with_scheduler_supplier(Arc::new(scheduler.clone())),
            )
            .build()
            .await
            .unwrap();
        let admin = Admin::builder(root, store.clone()).build();
        Self {
            db,
            admin,
            store,
            uploads,
            scheduler,
        }
    }

    async fn compact_to(&self, destination: u32) {
        self.scheduler
            .0
            .lock()
            .push(spec(&self.db, b"a", Some(destination)));
        assert!(self.db.wake_compactor());
        loop {
            if self
                .db
                .manifest()
                .segment(b"a")
                .unwrap()
                .compacted()
                .iter()
                .any(|r| r.id == destination)
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn block_job(&self, spec: CompactionSpec) {
        let gate = &self.uploads.put_opts_gate;
        let next = gate.arrivals() + 1;
        gate.close();
        self.scheduler.0.lock().push(spec);
        assert!(self.db.wake_compactor());
        gate.wait_for_arrivals(next).await;
    }

    async fn submit_drain(&self) -> Ulid {
        let manifest = self.db.manifest();
        let segment = manifest.segment(b"a").unwrap();
        let sources = segment
            .l0()
            .iter()
            .map(|v| SourceId::SstView(v.id))
            .chain(
                segment
                    .compacted()
                    .iter()
                    .map(|sr| SourceId::SortedRun(sr.id)),
            )
            .collect();
        self.admin
            .submit_compaction(CompactionSpec::drain_segment(
                Bytes::from_static(b"a"),
                sources,
            ))
            .await
            .unwrap()
            .id()
    }

    async fn expect_outcome(&self, id: Ulid, status: CompactionStatus) {
        loop {
            if let Some(job) = self.admin.read_compaction(id, None).await.unwrap() {
                if !job.active() {
                    assert_eq!(job.status(), status);
                    return;
                }
            }
            tokio::task::yield_now().await;
        }
    }

    async fn running_job(&self) -> Ulid {
        let state = self.admin.read_compactor_state_view().await.unwrap();
        let jobs: Vec<_> = state
            .compactions()
            .unwrap()
            .recent_compactions()
            .filter(|job| job.running())
            .collect();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].worker().unwrap().worker_id, "embedded");
        jobs[0].id()
    }

    async fn ssts(&self) -> HashSet<Path> {
        use futures::TryStreamExt;
        self.store
            .list(Some(&Path::from("quiet-upload/compacted")))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .unwrap()
    }
}

#[rstest::rstest]
#[case(true)]
#[case(false)]
#[tokio::test]
async fn l0_claim_rejects_a_drain_while_uploading(#[case] wake_before_finish: bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let r = UploadRace::new().await;
        flush_key(&r.db, b"a0").await;
        r.block_job(spec(&r.db, b"a", Some(0))).await;
        let drain = r.submit_drain().await;
        if wake_before_finish {
            assert!(r.db.wake_compactor());
            r.expect_outcome(drain, CompactionStatus::Failed).await;
            let running = r.running_job().await;
            tokio::time::sleep(Duration::from_millis(3)).await;
            assert!(r.db.wake_compactor());
            r.uploads.put_opts_gate.release();
            r.expect_outcome(running, CompactionStatus::Completed).await;
        } else {
            // Finish must discover the first admin submission even before a tick or wake.
            r.uploads.put_opts_gate.release();
            r.expect_outcome(drain, CompactionStatus::Failed).await;
        }
        loop {
            if !r
                .db
                .manifest()
                .segment(b"a")
                .unwrap()
                .compacted()
                .is_empty()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(r.uploads.put_opts_gate.arrivals(), 1);
        let retry = r.submit_drain().await;
        assert!(r.db.wake_compactor());
        r.expect_outcome(retry, CompactionStatus::Completed).await;
        r.db.close().await.unwrap();
    })
    .await
    .expect("the L0 upload and drains must finish");
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn sr_drain_completes_during_upload_and_gc_collects_the_rejected_output(
    #[case] competing_merge: bool,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let r = UploadRace::new().await;
        flush_key(&r.db, b"a0").await;
        r.compact_to(0).await;
        flush_key(&r.db, b"a1").await;
        r.compact_to(1).await;
        let sources = vec![SourceId::SortedRun(1), SourceId::SortedRun(0)];
        let merge = CompactionSpec::for_segment(Bytes::from_static(b"a"), sources, 0);
        r.block_job(merge.clone()).await;
        if competing_merge {
            let submitted = r.admin.submit_compaction(merge).await.unwrap();
            assert!(r.db.wake_compactor());
            r.expect_outcome(submitted.id(), CompactionStatus::Failed)
                .await;
        }
        let drain = r.submit_drain().await;
        assert!(r.db.wake_compactor());
        r.expect_outcome(drain, CompactionStatus::Completed).await;
        let running = r.running_job().await;
        let before = r.ssts().await;
        r.uploads.put_opts_gate.release();
        r.expect_outcome(running, CompactionStatus::Failed).await;
        let orphans: Vec<_> = r.ssts().await.difference(&before).cloned().collect();
        assert!(!orphans.is_empty());
        let manifest = r.admin.read_manifest(None).await.unwrap().unwrap();
        for path in &orphans {
            let id: Ulid = path
                .filename()
                .unwrap()
                .trim_end_matches(".sst")
                .parse()
                .unwrap();
            assert!(id.timestamp_ms() < manifest.manifest.quiet_compaction_floor_ms);
        }
        assert!(manifest
            .segment(b"a")
            .is_none_or(|s| s.compacted().is_empty()));
        // Simulate an unpublished L0 beside the rejected outputs at the same timestamp.
        let orphan = &orphans[0];
        let id: Ulid = orphan
            .filename()
            .unwrap()
            .trim_end_matches(".sst")
            .parse()
            .unwrap();
        let other_id = Ulid::from(u128::from(id) ^ 1);
        let l0 = orphan.parent().unwrap().join(format!("{other_id}.sst"));
        r.store.copy(orphan, &l0).await.unwrap();
        let mut gc = GarbageCollectorOptions::default();
        gc.compacted_options.as_mut().unwrap().min_age = Duration::ZERO;
        r.admin.run_gc_once(gc).await.unwrap();
        let live = r.ssts().await;
        assert!(live.contains(&l0));
        assert!(orphans.iter().all(|path| !live.contains(path)));
        r.db.close().await.unwrap();
    })
    .await
    .expect("the SR drain, rejected upload, and GC must finish");
}

#[tokio::test]
async fn concurrent_flush_keeps_the_first_quiet_result() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let r = UploadRace::new().await;
        flush_key(&r.db, b"a0").await;
        let initial = r
            .admin
            .read_compactor_state_view()
            .await
            .unwrap()
            .compactions()
            .unwrap()
            .id();
        r.block_job(spec(&r.db, b"a", Some(0))).await;
        flush_key(&r.db, b"a1").await;
        assert!(r.db.wake_compactor());
        r.uploads.put_opts_gate.release();
        loop {
            let m = r.db.manifest();
            let t = m.segment(b"a").unwrap();
            if !t.compacted().is_empty() {
                assert_eq!(t.l0().len(), 1);
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(r.uploads.put_opts_gate.arrivals(), 1);
        let state = r.admin.read_compactor_state_view().await.unwrap();
        assert_eq!(state.compactions().unwrap().id(), initial);
        assert_eq!(state.compactions().unwrap().recent_compactions().count(), 0);
        assert_eq!(r.db.get(b"a0").await.unwrap().unwrap().as_ref(), b"value");
        assert_eq!(r.db.get(b"a1").await.unwrap().unwrap().as_ref(), b"value");
        r.db.close().await.unwrap();
    })
    .await
    .expect("the first quiet job must commit after a writer flush");
}

#[tokio::test(start_paused = true)]
async fn idle_admin_polls_probe_the_successor_and_find_an_unwoken_drain_in_two_seconds() {
    use crate::test_utils::GatedObjectStore;
    let root = "idle-admin";
    let backing = Arc::new(InMemory::new());
    let counted = Arc::new(GatedObjectStore::new(backing.clone()));
    let db = Db::builder(root, counted.clone())
        .with_segment_extractor(Arc::new(Prefix))
        .with_settings(Settings {
            flush_interval: None,
            garbage_collector_options: None,
            compactor_options: Some(CompactorOptions {
                quiet_embedded: true,
                poll_interval: Duration::from_secs(2),
                ..Default::default()
            }),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let admin = Admin::builder(root, backing).build();
    flush_key(&db, b"a0").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    let before = counted.get_opts_gate.arrivals();
    let heads = counted.head_gate.arrivals();
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert_eq!(counted.head_gate.arrivals() - heads, 3);
    assert_eq!(counted.get_opts_gate.arrivals() - before, 3);
    let job = admin
        .submit_compaction(spec(&db, b"a", None))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1900)).await;
    assert_eq!(
        admin
            .read_compaction(job.id(), None)
            .await
            .unwrap()
            .unwrap()
            .status(),
        CompactionStatus::Submitted
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        admin
            .read_compaction(job.id(), None)
            .await
            .unwrap()
            .unwrap()
            .status(),
        CompactionStatus::Completed
    );
    db.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn writer_flush_and_local_completion_leave_proposals_for_the_next_tick() {
    let r = UploadRace::new().await;
    flush_key(&r.db, b"a0").await;
    let first = spec(&r.db, b"a", Some(0));
    r.scheduler.0.lock().push(first.clone());
    flush_key(&r.db, b"a1").await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(r.scheduler.0.lock().pop(), Some(first.clone()));
    r.block_job(first).await;
    let next = r.db.manifest().segment(b"a").unwrap().l0()[0].id;
    r.scheduler.0.lock().push(CompactionSpec::for_segment(
        Bytes::from_static(b"a"),
        vec![SourceId::SstView(next)],
        1,
    ));
    r.uploads.put_opts_gate.release();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(r.db.manifest().segment(b"a").unwrap().compacted().len(), 1);
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(r.scheduler.0.lock().len(), 1);
    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while r.db.manifest().segment(b"a").unwrap().compacted().len() != 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    r.db.close().await.unwrap();
}

#[tokio::test]
async fn flush_pressure_schedules_before_the_timer() {
    let mut settings = Settings {
        l0_compaction_trigger: Some(4),
        l0_max_ssts: 8,
        manifest_poll_interval: Duration::from_secs(3600),
        garbage_collector_options: None,
        ..Default::default()
    };
    let opts = settings.compactor_options.as_mut().unwrap();
    opts.quiet_embedded = true;
    opts.poll_interval = Duration::from_secs(3600);
    opts.commit_compacted_interval = opts.poll_interval;
    let db = Db::builder("trigger", Arc::new(InMemory::new()))
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    for _ in 0..3 {
        flush_key(&db, b"a0").await;
    }
    assert_eq!(db.manifest().l0().len(), 3);
    flush_key(&db, b"a0").await;
    let mut changes = db.subscribe();
    tokio::time::timeout(Duration::from_secs(3), async {
        while changes
            .borrow_and_update()
            .current_manifest
            .compacted()
            .is_empty()
        {
            changes.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(db.manifest().l0().len(), 0);
    db.close().await.unwrap();
}
