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
    let path = "days";
    let cell = Cell::open(path, store.clone()).await?;
    assert_eq!(cell.main().namespace_id(), 0);
    assert_eq!(cell.namespace(42).id.as_ref().len(), 16);
    assert_eq!(
        cell.namespace(42).id.as_ref(),
        cell.namespace(42).segment(0).id.as_ref()
    );
    assert_ne!(cell.main().id.as_ref(), cell.main().segment(1).id.as_ref());
    let mut b = cell.namespace(MAX).batch();
    b.put(b"", OLD)?;
    b.put(&[255; 33], NEW)?;
    b.select_segment(MAX);
    b.put(b"", NEW)?;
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
    assert!(DbReader::builder(path, store.clone())
        .build()
        .await
        .is_err());
    assert!(Db::builder(path, store.clone())
        .with_segment_extractor(Arc::new(Routing))
        .build()
        .await
        .is_err());
    let cell = Db::builder(path, store.clone()).build_cell().await?;
    assert_eq!(cell.main().get(forged.as_ref()).await?, Some(NEW));
    cell.main().delete(forged.as_ref()).await?;
    assert!(cell.main().scan(..).await?.next().await?.is_none());
    assert_eq!(cell.namespace(MAX).get(b"").await?, Some(OLD));
    assert_eq!(cell.namespace(MAX).segment(MAX).get(b"").await?, Some(NEW));
    cell.namespace(MAX).segment(255).put(b"", OLD).await?;
    assert_eq!(cell.namespace(MAX).segment(255).get(b"").await?, Some(OLD));
    let options = ScanOptions::default().with_order(IterationOrder::Descending);
    let mut rows = cell.namespace(MAX).scan_with_options(.., &options).await?;
    assert_eq!(rows.next().await?.unwrap().key.as_ref(), &[255; 33]);
    assert!(rows.next().await?.unwrap().key.is_empty());
    assert!(rows.next().await?.is_none());
    cell.close().await?;
    Ok(())
}

#[tokio::test]
async fn all_segments_share_one_pin_and_transaction() -> TestResult {
    let cell = Db::builder("pin", Arc::new(InMemory::new()))
        .build_cell()
        .await?;
    let ns = cell.namespace(1);
    let mut batch = ns.batch();
    for day in [0, 1, MAX] {
        batch.select_segment(day);
        batch.put(b"key", OLD)?;
    }
    batch.commit().await?;
    let mut snapshot = ns.snapshot()?;
    let mut tx = ns.begin(IsolationLevel::SerializableSnapshot)?;
    let mut other = cell.namespace(2).begin(IsolationLevel::Snapshot)?;
    let conflict = ns.segment(MAX).begin(IsolationLevel::Snapshot)?;
    for day in [0, 1, MAX] {
        tx.select_segment(day);
        other.select_segment(day);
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
            let prefix = cell.namespace(id).segment(day).id;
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
        snapshot.select_segment(day);
        assert_eq!(snapshot.get(b"key").await?, Some(OLD));
        assert_eq!(snapshot.at_seq(last)?.get(b"key").await?, Some(NEW));
        assert_eq!(ns.segment(day).get(b"key").await?, Some(NEW));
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
    for days in [&[0][..], &[0, 7, 256, MAX][..]] {
        let store = Arc::new(InMemory::new());
        let cell = Db::builder("src", store.clone()).build_cell().await?;
        for &day in days {
            for id in [0, 1, MAX] {
                cell.namespace(id).segment(day).put(b"", OLD).await?;
            }
        }
        let token = Uuid::new_v4();
        let ns = cell.namespace(MAX);
        let last_day = *days.last().unwrap();
        let cut = ns
            .segment(last_day)
            .checkpoint_with_token(token, None)
            .await?;
        assert_eq!(ns.checkpoint_id(token), cut.id);
        assert_ne!(cell.main().checkpoint_id(token), cut.id);
        assert_eq!(cell.inner.manifest().last_l0_seq(), 0);
        for &day in days {
            ns.segment(day).delete(b"").await?;
        }
        let retry = ns.checkpoint_with_token(token, None).await?;
        assert_eq!(cut.manifest_id, retry.manifest_id);
        let reader = DbReader::builder("src", store.clone())
            .with_reader_mode(DbReaderMode::Checkpoint(cut.id))
            .build_cell()
            .await?;
        let mut snap = reader.namespace(MAX).snapshot().await?;
        for &day in days {
            snap.select_segment(day);
            assert_eq!(snap.get(b"").await?, Some(OLD));
            assert!(reader
                .main()
                .segment(day)
                .scan(..)
                .await?
                .next()
                .await?
                .is_none());
            assert!(reader.namespace(1).segment(day).get(b"").await?.is_none());
        }
        drop(snap);
        reader.close().await?;
        AdminBuilder::new("fork", store.clone())
            .build()
            .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("src", cut.id))
            .build()
            .await?;
        let fork = Db::builder("fork", store.clone()).build_cell().await?;
        for &day in days {
            assert_eq!(fork.namespace(MAX).segment(day).get(b"").await?, Some(OLD));
            assert!(fork.main().segment(day).get(b"").await?.is_none());
            fork.namespace(MAX).segment(day).put(b"", NEW).await?;
            assert!(ns.segment(day).get(b"").await?.is_none());
        }
        fork.close().await?;
        cell.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn mixed_spill_keeps_all_segments_and_drains_to_distinct_trees() -> TestResult {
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
    let wal = Arc::new(InMemory::new());
    let cell = Db::builder("flat", store.clone())
        .with_wal_object_store(wal.clone())
        .with_settings(settings.clone())
        .build_cell()
        .await?;
    store.put_opts_gate.close();
    cell.main().put(b"", OLD).await?;
    let snapshot = cell.main().snapshot()?;
    cell.main().put(b"", NEW).await?;
    timeout(Duration::from_secs(10), async {
        for i in 0..80u32 {
            let h = cell
                .namespace(MAX)
                .segment((i % 2) as u64)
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
        cell.namespace(MAX)
            .segment(1)
            .get(1u32.to_be_bytes())
            .await?
            .unwrap()[0],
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
    let reopened = Db::builder("flat", store)
        .with_wal_object_store(wal)
        .with_settings(settings)
        .build_cell()
        .await?;
    assert_eq!(reopened.inner.manifest().segments().len(), 2);
    for i in 0..80u32 {
        let ns = reopened.namespace(MAX);
        let day = (i % 2) as u64;
        assert_eq!(
            ns.segment(day).get(i.to_be_bytes()).await?.unwrap()[0],
            i as u8
        );
        assert!(ns.segment(1 - day).get(i.to_be_bytes()).await?.is_none());
    }
    reopened.close().await?;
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
        .build_cell()
        .await?;
    let mut pin = None;
    for round in 0..4 {
        for id in [0, 1, MAX] {
            let mut batch = cell.namespace(id).batch();
            for day in [0, 1, MAX] {
                batch.select_segment(day);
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
        pin.select_segment(day);
        assert_eq!(pin.get(b"k").await?.unwrap()[0], 0);
        assert_eq!(
            cell.namespace(1).segment(day).get(b"k").await?.unwrap()[0],
            3
        );
    }
    drop(pin);
    cell.close().await?;
    Ok(())
}

#[test]
fn cell_keys_start_with_two_big_endian_u64s() {
    let namespace = 0x0102_0304_0506_0708;
    let mut id = NamespacePrefix::new(namespace);
    let mut previous = None;
    for segment in [0, 1, 255, 256, 0x8000_0000_0000_0000, MAX] {
        id.select(segment);
        let key = id.as_ref();
        assert_eq!(key.len(), 16);
        assert_eq!(&key[..8], &segment.to_be_bytes());
        assert_eq!(&key[8..], &namespace.to_be_bytes());
        assert_eq!(namespace_of(key), Some(namespace));
        if let Some(prior) = previous {
            assert!(prior < id.bytes);
        }
        previous = Some(id.bytes);
        let encoded = Bytes::copy_from_slice(&key[..8]);
        assert_eq!(
            NamespacePrefix::from_segment(&encoded, namespace)
                .unwrap()
                .as_ref(),
            key
        );
        assert_eq!(Routing.prefix_len(&PrefixTarget::Prefix(encoded)), Some(8));
        let point = PrefixTarget::Point(Bytes::copy_from_slice(key));
        assert_eq!(Routing.prefix_len(&point), Some(8));
    }
    id.select(0);
    assert_eq!(id.as_ref(), NamespacePrefix::new(namespace).as_ref());
    for len in 0..16 {
        let short = Bytes::from(vec![0; len]);
        assert_eq!(namespace_of(&short), None);
        assert_eq!(
            Routing.prefix_len(&PrefixTarget::Point(short.clone())),
            None
        );
        assert_eq!(
            NamespacePrefix::from_segment(&short, namespace).is_ok(),
            len == 8
        );
        assert_eq!(
            Routing.prefix_len(&PrefixTarget::Prefix(short)),
            (len >= 8).then_some(8)
        );
    }
}

#[tokio::test]
async fn readers_and_writers_reject_variable_width_cells_before_replay() -> TestResult {
    use crate::manifest::store::{ManifestStore, StoredManifest};
    use crate::manifest::ManifestCore;
    use slatedb_common::clock::DefaultSystemClock;

    // An old cell can have only WAL entries and no segment boundaries to check.
    let store = Arc::new(InMemory::new());
    let path = Path::from("variable");
    let manifests = Arc::new(ManifestStore::new(&path, store.clone()));
    let mut core = ManifestCore::new();
    core.segment_extractor_name = Some("slatedb.namespace.v2".into());
    StoredManifest::create_new_db(manifests, core, Arc::new(DefaultSystemClock::new())).await?;
    for result in [
        DbReader::builder(path.clone(), store.clone())
            .build_cell()
            .await
            .err(),
        Cell::open(path, store).await.err(),
    ] {
        let error = result.expect("opened a variable-width cell").to_string();
        assert!(error.contains("slatedb.namespace.v2"), "{error}");
        assert!(error.contains("slatedb.namespace.v3"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn checkpoint_spans_published_and_pending_trees_at_one_sequence() -> TestResult {
    let store = Arc::new(crate::test_utils::GatedObjectStore::new(Arc::new(
        InMemory::new(),
    )));
    let cell = Db::builder("race", store.clone())
        .with_settings(Settings {
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(600),
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build_cell()
        .await?;
    let ns = cell.namespace(7);
    for day in [0, 255] {
        ns.segment(day).put(b"key", NEW).await?;
        cell.main().segment(day).put(b"key", NEW).await?;
    }
    cell.inner
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    let base = cell.inner.manifest().last_l0_seq();
    let write = async |v: Bytes| -> Result<(), Error> {
        let mut b = ns.batch();
        for day in [0, 255, 256, MAX] {
            b.select_segment(day);
            b.put(b"key", v.clone())?;
        }
        b.commit().await?;
        Ok(())
    };
    write(OLD).await?;
    cell.main().segment(33).put(b"key", NEW).await?;
    cell.flush().await?;
    let gate = &store.put_opts_gate;
    let n = gate.arrivals();
    gate.close();
    let race = async {
        gate.wait_for_arrivals(n + 1).await;
        let result = write(NEW).await;
        gate.release();
        result
    };
    let (cut, changed) = timeout(Duration::from_secs(10), async {
        tokio::join!(ns.checkpoint(None), race)
    })
    .await?;
    changed?;
    assert_eq!(cell.inner.manifest().last_l0_seq(), base);
    let cut = cut?;
    let view = cell.inner.checkpoint_state(cut.id).await?;
    assert_eq!(view.manifest().segments().len(), 4);
    assert_eq!(cell.inner.manifest().checkpoints().len(), 1);
    let reader = DbReader::builder("race", store)
        .with_reader_mode(DbReaderMode::Checkpoint(cut.id))
        .build_cell()
        .await?;
    for day in [0, 255, 256, MAX] {
        assert_eq!(
            reader.namespace(7).segment(day).get(b"key").await?,
            Some(OLD)
        );
        assert!(reader.main().segment(day).get(b"key").await?.is_none());
        assert_eq!(ns.segment(day).get(b"key").await?, Some(NEW));
    }
    reader.close().await?;
    cell.close().await?;
    Ok(())
}

#[tokio::test]
async fn parallel_uploads_share_slots_and_publish_only_complete_checkpoints() -> TestResult {
    let store = Arc::new(crate::test_utils::GatedObjectStore::new(Arc::new(
        InMemory::new(),
    )));
    let db = Db::builder("parallel", store.clone())
        .with_settings(Settings {
            l0_flush_parallelism: 2,
            flush_interval: None,
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build_cell()
        .await?;
    let ns = db.namespace(1);
    for segment in [0, 1, 2, MAX] {
        ns.segment(segment).put(b"k", OLD).await?;
    }
    db.flush().await?;
    let token = Uuid::new_v4();
    let gate = &store.compacted_put_gate;
    gate.close();
    let fail_one = async {
        gate.wait_for_arrivals(2).await;
        assert_eq!(gate.arrivals(), 2);
        gate.admit(1);
        gate.wait_for_arrivals(3).await;
        assert_eq!(gate.arrivals(), 3);
        gate.set_error(|| object_store::Error::NotSupported {
            source: "upload failed".into(),
        });
        gate.admit(1);
    };
    let (failed, ()) = timeout(Duration::from_secs(10), async {
        tokio::join!(ns.checkpoint_with_token(token, None), fail_one)
    })
    .await?;
    assert!(failed.is_err());
    gate.clear_error();
    gate.release();
    assert!(db
        .inner
        .checkpoint_state(ns.checkpoint_id(token))
        .await
        .is_err());
    let saved = timeout(
        Duration::from_secs(10),
        ns.checkpoint_with_token(token, None),
    )
    .await??;
    let reader = DbReader::builder("parallel", store)
        .with_reader_mode(DbReaderMode::Checkpoint(saved.id))
        .build_cell()
        .await?;
    for segment in [0, 1, 2, MAX] {
        assert_eq!(
            reader.namespace(1).segment(segment).get(b"k").await?,
            Some(OLD)
        );
    }
    reader.close().await?;
    db.close().await?;
    Ok(())
}
