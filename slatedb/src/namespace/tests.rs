use super::*;
use crate::admin::AdminBuilder;
use crate::config::{CloseOptions, FlushOptions, FlushType, ScanOptions};
use crate::object_store::memory::InMemory;
use crate::{
    CloneSourceSpec, DbReaderMode, IsolationLevel, IterationOrder, Settings, SpillOptions,
};
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;
const MAX: u64 = u64::MAX;
const OLD: Bytes = Bytes::from_static(b"old");
const NEW: Bytes = Bytes::from_static(b"new");

#[tokio::test]
async fn incompatible_layouts_never_reinterpret_data() -> TestResult {
    let store = Arc::new(InMemory::new());
    let legacy = Db::open("legacy", store.clone()).await?;
    legacy.put([0; 8], b"raw").await?;
    legacy.close().await?;
    assert!(Cell::open("legacy", store.clone()).await.is_err());
    for (path, layout, wrong) in [
        ("flat", NamespaceLayout::Single, NamespaceLayout::Segmented),
        ("days", NamespaceLayout::Segmented, NamespaceLayout::Single),
    ] {
        let cell = Db::builder(path, store.clone()).build_cell(layout).await?;
        assert_eq!(cell.main().namespace_id(), 0);
        assert_eq!(
            cell.main().segment(1).is_err(),
            layout == NamespaceLayout::Single
        );
        let mut b = cell.namespace(MAX).batch();
        b.put(b"", OLD)?;
        b.put(&[255; 33], NEW)?;
        let h = b.commit().await?;
        // Treating another namespace's complete physical key as a suffix cannot escape main.
        let forged = cell.namespace(MAX).id;
        cell.main().put(forged.as_ref(), NEW).await?;
        cell.flush().await?;
        h.await_durable().await?;
        assert!(cell
            .dangerously_get_raw_db_handle()
            .manifest()
            .all_sst_views()
            .next()
            .is_none());
        cell.inner
            .close_with_options(CloseOptions::default().with_flush_type(None))
            .await?;
        assert!(Db::open(path, store.clone()).await.is_err());
        assert!(Db::builder(path, store.clone())
            .build_cell(wrong)
            .await
            .is_err());
        assert!(DbReader::builder(path, store.clone())
            .build()
            .await
            .is_err());
        assert!(DbReader::builder(path, store.clone())
            .build_cell(wrong)
            .await
            .is_err());
        assert!(Db::builder(path, store.clone())
            .with_segment_extractor(Arc::new(Routing(layout)))
            .build()
            .await
            .is_err());
        let cell = Db::builder(path, store.clone()).build_cell(layout).await?;
        assert_eq!(cell.main().get(forged.as_ref()).await?, Some(NEW));
        cell.main().delete(forged.as_ref()).await?;
        assert!(cell.main().scan(..).await?.next().await?.is_none());
        assert_eq!(cell.namespace(MAX).get(b"").await?, Some(OLD));
        let options = ScanOptions::default().with_order(IterationOrder::Descending);
        let mut rows = cell.namespace(MAX).scan_with_options(.., &options).await?;
        assert_eq!(rows.next().await?.unwrap().key.as_ref(), &[255; 33]);
        assert!(rows.next().await?.unwrap().key.is_empty());
        assert!(rows.next().await?.is_none());
        cell.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn all_segments_share_one_pin_and_transaction() -> TestResult {
    let cell = Db::builder("pin", Arc::new(InMemory::new()))
        .build_cell(NamespaceLayout::Segmented)
        .await?;
    let ns = cell.namespace(1);
    let mut batch = ns.batch();
    for day in [0, 1, MAX] {
        batch.select_segment(day)?;
        batch.put(b"key", OLD)?;
    }
    batch.commit().await?;
    let mut snapshot = ns.snapshot()?;
    let mut tx = ns.begin(IsolationLevel::SerializableSnapshot)?;
    let mut other = cell.namespace(2).begin(IsolationLevel::Snapshot)?;
    let conflict = ns.segment(MAX)?.begin(IsolationLevel::Snapshot)?;
    for day in [0, 1, MAX] {
        tx.select_segment(day)?;
        other.select_segment(day)?;
        other.put(b"key", OLD)?;
        tx.put(b"key", NEW)?;
        assert_eq!(tx.get(b"key").await?, Some(NEW));
    }
    conflict.delete(b"key")?;
    tx.commit().await?;
    other.commit().await?;
    assert!(conflict.commit().await.is_err());
    let last = cell.inner.last_committed_seq();
    let scopes = cell.inner.inner.flush_retention(last).scopes.unwrap();
    let mut cursor = 0;
    for day in [0, 1, MAX] {
        for id in [0, 1, 2, MAX] {
            let prefix = cell.namespace(id).segment(day)?.id;
            assert_eq!(
                scopes.boundary(prefix.as_ref(), &mut cursor),
                if id == 1 { snapshot.seq() } else { last }
            );
        }
    }
    cell.inner
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    let manifest = cell.inner.manifest();
    assert!(manifest.l0().is_empty());
    assert_eq!(manifest.segments().len(), 3);
    for day in [0, 1, MAX] {
        snapshot.select_segment(day)?;
        assert_eq!(snapshot.get(b"key").await?, Some(OLD));
        assert_eq!(snapshot.at_seq(last)?.get(b"key").await?, Some(NEW));
        assert_eq!(ns.segment(day)?.get(b"key").await?, Some(NEW));
    }
    let mut scan = snapshot.scan(..).await?;
    drop(snapshot);
    assert!(cell.inner.inner.snapshot_manager.min_active_seq().is_some());
    assert_eq!(scan.next().await?.unwrap().value, OLD);
    drop(scan);
    assert!(cell.inner.inner.snapshot_manager.min_active_seq().is_none());
    cell.close().await?;
    Ok(())
}

#[tokio::test]
async fn checkpoint_reader_and_writable_clone_cover_only_one_namespace() -> TestResult {
    for layout in [NamespaceLayout::Single, NamespaceLayout::Segmented] {
        let store = Arc::new(InMemory::new());
        let cell = Db::builder("src", store.clone()).build_cell(layout).await?;
        let days: &[u64] = match layout {
            NamespaceLayout::Single => &[0],
            NamespaceLayout::Segmented => &[0, 7, MAX],
        };
        for &day in days {
            for id in [0, 1, MAX] {
                cell.namespace(id).segment(day)?.put(b"", OLD).await?;
            }
        }
        let token = Uuid::new_v4();
        let ns = cell.namespace(MAX);
        let last_day = *days.last().unwrap();
        let cut = ns
            .segment(last_day)?
            .checkpoint_with_token(token, None)
            .await?;
        assert_eq!(ns.checkpoint_id(token), cut.id);
        assert_ne!(cell.main().checkpoint_id(token), cut.id);
        if layout == NamespaceLayout::Single {
            assert_eq!(cell.inner.manifest().last_l0_seq(), 0);
        }
        for &day in days {
            ns.segment(day)?.delete(b"").await?;
        }
        let retry = ns.checkpoint_with_token(token, None).await?;
        assert_eq!(cut.manifest_id, retry.manifest_id);
        let reader = DbReader::builder("src", store.clone())
            .with_reader_mode(DbReaderMode::Checkpoint(cut.id))
            .build_cell(layout)
            .await?;
        let mut snap = reader.namespace(MAX).snapshot().await?;
        for &day in days {
            snap.select_segment(day)?;
            assert_eq!(snap.get(b"").await?, Some(OLD));
            assert!(reader
                .main()
                .segment(day)?
                .scan(..)
                .await?
                .next()
                .await?
                .is_none());
            assert!(reader.namespace(1).segment(day)?.get(b"").await?.is_none());
        }
        drop(snap);
        reader.close().await?;
        AdminBuilder::new("fork", store.clone())
            .build()
            .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("src", cut.id))
            .build()
            .await?;
        let fork = Db::builder("fork", store.clone())
            .build_cell(layout)
            .await?;
        for &day in days {
            assert_eq!(fork.namespace(MAX).segment(day)?.get(b"").await?, Some(OLD));
            assert!(fork.main().segment(day)?.get(b"").await?.is_none());
            fork.namespace(MAX).segment(day)?.put(b"", NEW).await?;
            assert!(ns.segment(day)?.get(b"").await?.is_none());
        }
        fork.close().await?;
        cell.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn single_tree_preserves_spill_and_rejects_segmented_spill() -> TestResult {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(crate::test_utils::GatedObjectStore::new(Arc::new(
        InMemory::new(),
    )));
    let mut spill = SpillOptions::new(dir.path(), 4 << 20);
    spill.min_free_disk_bytes = 0;
    let settings = Settings {
        spill: Some(spill),
        l0_sst_size_bytes: 64 << 10,
        max_unflushed_bytes: 128 << 10,
        flush_interval: None,
        compression_codec: None,
        compactor_options: None,
        garbage_collector_options: None,
        manifest_poll_interval: Duration::from_secs(600),
        ..Default::default()
    };
    let cell = Db::builder("flat", store.clone())
        .with_wal_object_store(Arc::new(InMemory::new()))
        .with_settings(settings.clone())
        .build_cell(NamespaceLayout::Single)
        .await?;
    store.put_opts_gate.close();
    cell.main().put(b"", OLD).await?;
    let snapshot = cell.main().snapshot()?;
    cell.main().put(b"", NEW).await?;
    timeout(Duration::from_secs(10), async {
        for i in 0..80u32 {
            let h = cell
                .namespace(MAX)
                .put(&i.to_be_bytes(), Bytes::from(vec![i as u8; 4096]))
                .await?;
            cell.flush().await?;
            h.await_durable().await?;
        }
        Ok::<_, Error>(())
    })
    .await??;
    assert!(cell.inner.spill_stats().unwrap().pending >= 3);
    assert_eq!(snapshot.get(b"").await?, Some(OLD));
    assert_eq!(cell.main().get(b"").await?, Some(NEW));
    assert_eq!(
        cell.namespace(MAX).get(1u32.to_be_bytes()).await?.unwrap()[0],
        1
    );
    assert!(cell.main().get(1u32.to_be_bytes()).await?.is_none());
    store.put_opts_gate.release();
    cell.inner
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    assert_eq!(cell.inner.spill_stats().unwrap().pending, 0);
    assert_eq!(snapshot.get(b"").await?, Some(OLD));
    drop(snapshot);
    cell.close().await?;
    assert!(Db::builder("seg", store)
        .with_settings(settings)
        .build_cell(NamespaceLayout::Segmented)
        .await
        .is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_snapshot_survives_compaction_in_each_segment() -> TestResult {
    let store = Arc::new(InMemory::new());
    let cell = Db::builder("compact", store.clone())
        .with_settings(Settings {
            compactor_options: Some(crate::config::CompactorOptions {
                quiet_embedded: true,
                poll_interval: Duration::from_millis(50),
                ..Default::default()
            }),
            ..Default::default()
        })
        .build_cell(NamespaceLayout::Segmented)
        .await?;
    let mut pin = None;
    for round in 0..4 {
        for id in [0, 1, MAX] {
            let mut batch = cell.namespace(id).batch();
            for day in [0, 1, MAX] {
                batch.select_segment(day)?;
                batch.put(b"k", Bytes::from(vec![round; 4096]))?;
            }
            batch.commit().await?;
        }
        if round == 0 {
            pin = Some(cell.namespace(1).snapshot()?);
        }
        cell.inner
            .flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
    }
    let admin = AdminBuilder::new("compact", store).build();
    timeout(Duration::from_secs(10), async {
        loop {
            let m = admin.read_manifest(None).await?.unwrap();
            if m.segments().len() == 3
                && m.segments()
                    .iter()
                    .all(|s| s.l0().is_empty() && !s.compacted().is_empty())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await??;
    cell.inner.refresh_manifest().await?;
    let mut pin = pin.unwrap();
    for day in [0, 1, MAX] {
        pin.select_segment(day)?;
        assert_eq!(pin.get(b"k").await?.unwrap()[0], 0);
        assert_eq!(
            cell.namespace(1).segment(day)?.get(b"k").await?.unwrap()[0],
            3
        );
    }
    drop(pin);
    cell.close().await?;
    Ok(())
}
