use super::*;
use crate::config::{FlushOptions, FlushType, ScanOptions};
use crate::object_store::{local::LocalFileSystem, memory::InMemory};
use crate::test_utils::GatedObjectStore;
use crate::{Settings, WriteBatch};
use bytes::Bytes;
use std::path::Path;
use tokio::time::timeout;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const A: [u8; 32] = [1; 32];
const B: [u8; 32] = [2; 32];
const WAIT: Duration = Duration::from_secs(8);

fn settings(dir: &Path) -> Settings {
    let mut opts = SpillOptions::new(dir, 4 << 20);
    opts.min_free_disk_bytes = 0;
    Settings {
        spill: Some(opts),
        l0_sst_size_bytes: 64 << 10,
        max_unflushed_bytes: 128 << 10,
        compression_codec: None,
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        manifest_poll_interval: Duration::from_secs(600),
        ..Default::default()
    }
}

async fn write(db: &Db, tenant: [u8; 32], i: u32) -> Result<()> {
    let mut batch = WriteBatch::new();
    batch
        .tenant(tenant)
        .put(&i.to_be_bytes(), Bytes::from(vec![i as u8; 4096]))?;
    let h = db.write(batch).await?;
    db.flush().await?;
    h.await_durable().await?;
    Ok(())
}

async fn fill(db: &Db, n: u32) -> Result<()> {
    timeout(WAIT, async {
        for i in 0..n {
            write(db, A, i).await?;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await?
}

async fn publish(db: &Db) -> Result<()> {
    timeout(
        WAIT,
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        }),
    )
    .await??;
    Ok(())
}

async fn cell(settings: Settings) -> Result<(Db, Arc<GatedObjectStore>)> {
    let store = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
    let db = Db::builder("db", store.clone())
        .with_wal_object_store(Arc::new(InMemory::new()))
        .with_settings(settings)
        .build()
        .await?;
    Ok((db, store))
}

#[tokio::test]
async fn no_io_on_healthy_flushes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (db, _) = cell(settings(dir.path())).await?;
    for _ in 0..5 {
        fill(&db, 16).await?;
        publish(&db).await?;
    }
    assert_eq!(db.spill_stats().unwrap().attempts, 0);
    assert_eq!(db.spill_stats().unwrap().tables, 0);
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    db.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_upload_spills_serves_snapshots_and_drains() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (db, store) = cell(settings(dir.path())).await?;
    let base = db.manifest();
    store.put_opts_gate.close();
    write(&db, A, 0).await?;
    let snap = db.tenant(A).snapshot()?;
    let mut changes = WriteBatch::new();
    changes
        .tenant(A)
        .put(&0u32.to_be_bytes(), Bytes::from(vec![42; 4096]))?;
    let h = db.write(changes).await?;
    db.flush().await?;
    h.await_durable().await?;
    for i in 1..80 {
        timeout(WAIT, write(&db, A, i)).await??;
    }
    timeout(WAIT, write(&db, B, 99)).await??;
    assert!(db.spill_stats().unwrap().pending >= 3);
    assert_eq!(db.manifest().last_l0_seq(), base.last_l0_seq());
    assert_eq!(
        db.manifest().replay_after_wal_id(),
        base.replay_after_wal_id()
    );
    assert_eq!(snap.get(0u32.to_be_bytes()).await?.unwrap()[0], 0);
    assert_eq!(db.tenant(A).get(0u32.to_be_bytes()).await?.unwrap()[0], 42);
    assert_eq!(db.tenant(B).get(99u32.to_be_bytes()).await?.unwrap()[0], 99);
    let mut it = db
        .scan_with_options(
            ..,
            &ScanOptions::default().with_order(IterationOrder::Descending),
        )
        .await?;
    assert_eq!(it.next().await?.unwrap().value[0], 99);
    for i in (1..80).rev() {
        assert_eq!(it.next().await?.unwrap().value[0], i);
    }
    assert_eq!(it.next().await?.unwrap().value[0], 42);
    assert!(it.next().await?.is_none());
    let mut recency = db.scan_prefix_by_recency(A).await?;
    let mut seen = 0;
    while recency.next_entry().await?.is_some() {
        seen += 1;
    }
    assert!(seen >= 80);
    // Hold a private checkpoint across publication. Its snapshot must include
    // both mapped and in-memory rows and exclude all of tenant B.
    let tenant = db.tenant(A);
    let checkpoint = tenant.checkpoint(None);
    tokio::pin!(checkpoint);
    assert!(timeout(Duration::from_millis(30), &mut checkpoint)
        .await
        .is_err());
    let mut scan = db.tenant(A).scan(..).await?;
    assert_eq!(scan.next().await?.unwrap().value[0], 42);
    store.put_opts_gate.release();
    let (cp, published) = tokio::join!(timeout(WAIT, &mut checkpoint), publish(&db));
    published?;
    let reader = crate::RawDbReader::builder("db", store.clone())
        .with_reader_mode(crate::DbReaderMode::Checkpoint(cp??.id))
        .build()
        .await?;
    let mut rows = reader.tenant(A).scan(..).await?;
    for i in 0..80 {
        let value = rows.next().await?.unwrap().value;
        assert_eq!(value[0], if i == 0 { 42 } else { i });
    }
    assert!(rows.next().await?.is_none());
    assert!(reader.tenant(B).scan(..).await?.next().await?.is_none());
    reader.close().await?;
    assert_eq!(db.spill_stats().unwrap().pending, 0);
    for i in 1..80 {
        assert_eq!(scan.next().await?.unwrap().value[0], i);
    }
    assert!(scan.next().await?.is_none());
    assert_eq!(snap.get(0u32.to_be_bytes()).await?.unwrap()[0], 0);
    assert_eq!(db.tenant(A).get(0u32.to_be_bytes()).await?.unwrap()[0], 42);
    drop((scan, snap, it, recency));
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn no_disk_space_keeps_memory_and_resumes_on_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = settings(dir.path());
    options.spill.as_mut().unwrap().min_free_disk_bytes = u64::MAX;
    let (db, store) = cell(options).await?;
    store.put_opts_gate.close();
    fill(&db, 32).await?;
    let other = write(&db, B, 5);
    tokio::pin!(other);
    assert!(timeout(Duration::from_millis(150), &mut other)
        .await
        .is_err());
    let stats = db.spill_stats().unwrap();
    assert!(stats.failures > 0);
    assert_eq!(stats.pending, 0);
    assert_eq!(db.tenant(A).get(1u32.to_be_bytes()).await?.unwrap()[0], 1);
    store.put_opts_gate.release();
    timeout(WAIT, &mut other).await??;
    publish(&db).await?;
    db.close().await?;
    Ok(())
}

#[test]
fn quota_includes_partial_files_and_open_mappings() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = SpillOptions::new(dir.path(), 8192);
    opts.min_free_disk_bytes = 0;
    let config = Arc::new(opts);
    let mut first = disk::Output::create(config.clone(), Default::default())?;
    first.append(vec![Bytes::from(vec![1; 4096])])?;
    let mapped = first.finish()?;
    let mut second = disk::Output::create(config.clone(), Default::default())?;
    assert!(second.append(vec![Bytes::from(vec![2; 4097])]).is_err());
    second.append(vec![Bytes::from(vec![2; 4096])])?;
    assert!(disk::Output::create(config.clone(), Default::default()).is_err());
    drop(mapped);
    second.append(vec![Bytes::from(vec![2; 4096])])?;
    let keep = second.finish()?;
    assert_eq!(keep.len(), 8192);
    drop(keep);
    let mut opts = (*config).clone();
    opts.max_files = 1;
    let one = Arc::new(opts);
    let partial = disk::Output::create(one.clone(), Default::default())?;
    assert!(disk::Output::create(one.clone(), Default::default()).is_err());
    drop(partial);
    let _again = disk::Output::create(one, Default::default())?;
    Ok(())
}

#[test]
fn reject_unsafe_limits() {
    let mut s = settings(Path::new("spill"));
    s.spill.as_mut().unwrap().max_bytes = (64 << 10) - 1;
    assert!(s.validate().is_err());
    s.spill.as_mut().unwrap().max_bytes = 64 << 10;
    assert!(s.validate().is_ok());
    s.l0_max_sst_size = Some(128 << 10);
    assert!(s.validate().is_err());
    s.l0_max_sst_size = None;
    s.l0_compaction_trigger = Some(0);
    assert!(s.validate().is_err());
    s.l0_compaction_trigger = Some(s.l0_max_ssts + 1);
    assert!(s.validate().is_err());
    s.l0_compaction_trigger = None;
    s.spill.as_mut().unwrap().max_files = 0;
    assert!(s.validate().is_err());
}

#[tokio::test]
async fn lose_host_and_replay_without_local_files() -> Result<()> {
    const CHILD: &str = "SLATEDB_SPILL_CRASH_CHILD";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let store = Arc::new(GatedObjectStore::new(Arc::new(
            LocalFileSystem::new_with_prefix(root.join("objects"))?,
        )));
        let db = Db::builder("db", store.clone())
            .with_wal_object_store(Arc::new(LocalFileSystem::new_with_prefix(
                root.join("wal"),
            )?))
            .with_settings(settings(&root.join("host-a")))
            .build()
            .await?;
        store.put_opts_gate.close();
        fill(&db, 64).await?;
        write(&db, B, 7).await?;
        assert!(db.spill_stats().unwrap().pending >= 2);
        assert!(db.manifest().l0().is_empty());
        std::process::exit(75);
    }
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    for name in ["objects", "wal", "host-a", "host-b"] {
        std::fs::create_dir(root.join(name))?;
    }
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "spill::tests::lose_host_and_replay_without_local_files",
        ])
        .env(CHILD, root)
        .status()?;
    assert_eq!(status.code(), Some(75));
    // A restart in the same directory must also reclaim dead reservations.
    let mut opts = SpillOptions::new(root.join("host-a"), 1 << 20);
    opts.max_files = 1;
    drop(disk::Output::create(Arc::new(opts), Default::default())?);
    // Host B can see only the remote objects and the WAL.
    std::fs::remove_dir_all(root.join("host-a"))?;
    let db = Db::builder(
        "db",
        Arc::new(LocalFileSystem::new_with_prefix(root.join("objects"))?),
    )
    .with_wal_object_store(Arc::new(LocalFileSystem::new_with_prefix(
        root.join("wal"),
    )?))
    .with_settings(settings(&root.join("host-b")))
    .build()
    .await?;
    for i in 0u32..64 {
        assert_eq!(
            db.tenant(A).get(i.to_be_bytes()).await?.unwrap()[0],
            i as u8
        );
    }
    assert_eq!(db.tenant(B).get(7u32.to_be_bytes()).await?.unwrap()[0], 7);
    publish(&db).await?;
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn l0_limit_keeps_remote_depth_bounded_during_spill() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = settings(dir.path());
    options.l0_max_ssts = 1;
    options.l0_max_ssts_per_key = 1;
    let (db, _) = cell(options).await?;
    fill(&db, 16).await?;
    publish(&db).await?;
    let first = db.manifest().last_l0_seq();
    assert_eq!(db.manifest().l0().len(), 1);
    fill(&db, 64).await?;
    timeout(WAIT, write(&db, B, 7)).await??;
    assert!(db.spill_stats().unwrap().pending >= 2);
    assert_eq!(db.manifest().last_l0_seq(), first);
    assert_eq!(db.manifest().l0().len(), 1);
    assert_eq!(db.tenant(A).get(19u32.to_be_bytes()).await?.unwrap()[0], 19);
    // A full L0 with no compactor cannot complete a MemTable flush.
    assert!(timeout(Duration::from_millis(40), publish(&db))
        .await
        .is_err());
    timeout(WAIT, db.close_for_handoff(Some(FlushType::Wal))).await??;
    Ok(())
}

#[test]
fn oversized_table_does_not_rewrite_prefix_on_retry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = SpillOptions::new(dir.path(), 1 << 20);
    opts.min_free_disk_bytes = 0;
    let config = Arc::new(opts);
    let needed = Arc::new(AtomicU64::new(0));
    let mut output = disk::Output::create(config.clone(), needed.clone())?;
    output.append(vec![Bytes::from(vec![1; 1 << 20])])?;
    assert!(output.append(vec![Bytes::from_static(b"x")]).is_err());
    drop(output);
    assert!(disk::Output::create(config, needed).is_err());
    Ok(())
}

#[tokio::test]
async fn drain_honors_blob_packs_and_l0_shards() -> Result<()> {
    // Use a different blob threshold for each case. One splits on L0 size.
    // The other stores each large value in a pack.
    for threshold in [8192, 1024] {
        let dir = tempfile::tempdir()?;
        let mut options = settings(dir.path());
        options.blob_min_value_size = Some(threshold);
        options.blob_target_pack_size = 64 << 10;
        options.l0_max_sst_size = Some(32 << 10);
        options.l0_max_ssts = 32;
        options.l0_max_ssts_per_key = 32;
        let (db, store) = cell(options).await?;
        store.put_opts_gate.close();
        fill(&db, 64).await?;
        assert!(db.spill_stats().unwrap().pending >= 1);
        assert_eq!(db.spill_stats().unwrap().reused, 0);
        assert_eq!(db.tenant(A).get(3u32.to_be_bytes()).await?.unwrap()[0], 3);
        store.put_opts_gate.release();
        publish(&db).await?;
        let manifest = db.manifest();
        if threshold == 1024 {
            assert!(manifest
                .l0()
                .iter()
                .all(|view| !view.sst.info.blob_pack_ids.is_empty()));
        } else {
            assert!(manifest.l0().len() >= 8);
        }
        for i in 0u32..64 {
            let value = db.tenant(A).get(i.to_be_bytes()).await?.unwrap();
            assert_eq!(value.as_ref(), &[i as u8; 4096]);
        }
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn never_spill_before_wal_acknowledgement() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
    let wal = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
    let db = Db::builder("db", store.clone())
        .with_wal_object_store(wal.clone())
        .with_settings(settings(dir.path()))
        .build()
        .await?;
    store.put_opts_gate.close();
    wal.put_opts_gate.close();
    let mut batch = WriteBatch::new();
    for i in 0u32..24 {
        batch
            .tenant(A)
            .put(&i.to_be_bytes(), Bytes::from(vec![1; 4096]))?;
    }
    let h = timeout(WAIT, db.write(batch)).await??;
    let controller = db.inner.spill.get().unwrap();
    controller.pressure(100, 100);
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(db.subscribe().borrow().durable_seq, 0);
    assert_eq!(db.spill_stats().unwrap().tables, 0);
    assert!(candidate(&db.inner, false).is_some());
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    wal.put_opts_gate.release();
    db.flush().await?;
    timeout(WAIT, h.await_durable()).await??;
    timeout(WAIT, async {
        while db.spill_stats().unwrap().pending == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    store.put_opts_gate.release();
    publish(&db).await?;
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn spill_reuses_the_pending_single_put() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (db, store) = cell(settings(dir.path())).await?;
    let gate = &store.put_opts_gate;
    gate.close();
    let next = gate.arrivals() + 1;
    fill(&db, 16).await?;
    timeout(WAIT, gate.wait_for_arrivals(next)).await?;
    let imm = db
        .inner
        .state
        .read()
        .state()
        .imm_memtable
        .back()
        .unwrap()
        .clone();
    let pending = imm.table().upload.pending.lock().clone();
    let mut digest = blake3::Hasher::new();
    for bytes in pending.upgrade().unwrap().iter() {
        digest.update(bytes);
    }
    // Keep the first PUT blocked while we reach the memory limit.
    for i in 16..33 {
        timeout(WAIT, write(&db, A, i)).await??;
    }
    assert_eq!(
        imm.table().local.as_ref().unwrap().file.digest,
        digest.finalize()
    );
    assert!(db.spill_stats().unwrap().reused > 0);
    assert_eq!(db.tenant(A).get(9u32.to_be_bytes()).await?.unwrap()[0], 9);
    gate.release();
    publish(&db).await?;
    assert!(pending.upgrade().is_none());
    assert_eq!(db.tenant(A).get(9u32.to_be_bytes()).await?.unwrap()[0], 9);
    db.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn encoder_progress_cannot_starve_spill() {
    let upload = Upload::default();
    let mut offset = 0;
    let step = 256 << 10;
    upload.advance(&mut offset, step);
    let wait = upload.wait_for_encoder(false);
    tokio::pin!(wait);
    // Repeat the same prefix on a retry. Only new bytes should extend the wait.
    assert!(futures::poll!(&mut wait).is_pending());
    upload.advance(&mut 0, step);
    tokio::time::advance(Duration::from_millis(16)).await;
    assert!(futures::poll!(&mut wait).is_ready());

    let wait = upload.wait_for_encoder(false);
    tokio::pin!(wait);
    for delay in [15, 50, 50, 50, 50] {
        assert!(futures::poll!(&mut wait).is_pending());
        upload.advance(&mut offset, step);
        tokio::time::advance(Duration::from_millis(delay + 1)).await;
    }
    assert!(futures::poll!(&mut wait).is_ready());
}

#[tokio::test]
async fn stalled_multipart_spills_a_whole_table() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = settings(dir.path());
    opts.l0_sst_size_bytes = 12 << 20;
    opts.max_unflushed_bytes = 24 << 20;
    opts.spill.as_mut().unwrap().max_bytes = 48 << 20;
    let (db, store) = cell(opts).await?;
    store.multipart_complete_gate.close();
    for i in 0u32..25 {
        let mut batch = WriteBatch::new();
        batch
            .tenant(A)
            .put(&i.to_be_bytes(), Bytes::from(vec![i as u8; 1 << 20]))?;
        let h = timeout(WAIT, db.write(batch)).await??;
        db.flush().await?;
        h.await_durable().await?;
        if i == 11 {
            timeout(WAIT, store.multipart_complete_gate.wait_for_arrivals(1)).await?;
        }
    }
    let stats = db.spill_stats().unwrap();
    assert!(stats.pending > 0);
    assert_eq!(stats.reused, 0);
    for i in [0u32, 11, 24] {
        let page = db.tenant(A).get(i.to_be_bytes()).await?.unwrap();
        assert_eq!(page.len(), 1 << 20);
        assert_eq!(page[0], i as u8);
    }
    store.multipart_complete_gate.release();
    publish(&db).await?;
    assert_eq!(db.spill_stats().unwrap().pending, 0);
    db.close().await?;
    Ok(())
}
