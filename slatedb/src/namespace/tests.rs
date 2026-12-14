use super::*;
use crate::admin::AdminBuilder;
use crate::config::{CloseOptions, FlushOptions, FlushType, ReadOptions, ScanOptions};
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
    let legacy = RawDb::open("legacy", store.clone()).await?;
    legacy.put([0; 8], b"raw").await?;
    legacy.close().await?;
    assert!(Db::open("legacy", store.clone()).await.is_err());
    let path = "days";
    let db = Db::open(path, store.clone()).await?;
    assert_eq!(db.main().namespace_id(), 0);
    assert_eq!(db.namespace(42).id.as_ref().len(), 16);
    assert_eq!(
        db.namespace(42).id.as_ref(),
        db.namespace(42).segment(0).id.as_ref()
    );
    assert_ne!(db.main().id.as_ref(), db.main().segment(1).id.as_ref());
    let mut b = db.namespace(MAX).batch();
    b.put(b"", OLD)?;
    b.put(&[255; 33], NEW)?;
    b.select_segment(MAX);
    b.put(b"", NEW)?;
    let h = b.commit().await?;
    // Treating another namespace's complete physical key as a suffix cannot escape main.
    let forged = db.namespace(MAX).id;
    db.main().put(forged.as_ref(), NEW).await?;
    db.flush().await?;
    h.await_durable().await?;
    assert!(db
        .dangerously_get_raw_db_handle()
        .manifest()
        .all_sst_views()
        .next()
        .is_none());
    db.inner
        .close_with_options(CloseOptions::default().with_flush_type(None))
        .await?;
    assert!(RawDb::open(path, store.clone()).await.is_err());
    assert!(RawDbReader::builder(path, store.clone())
        .build()
        .await
        .is_err());
    assert!(RawDb::builder(path, store.clone())
        .with_segment_extractor(Arc::new(Routing))
        .build()
        .await
        .is_err());
    let db = Db::builder(path, store.clone()).build().await?;
    assert_eq!(db.main().get(forged.as_ref()).await?, Some(NEW));
    db.main().delete(forged.as_ref()).await?;
    assert!(db.main().scan(..).await?.next().await?.is_none());
    assert_eq!(db.namespace(MAX).get(b"").await?, Some(OLD));
    assert_eq!(db.namespace(MAX).segment(MAX).get(b"").await?, Some(NEW));
    db.namespace(MAX).segment(255).put(b"", OLD).await?;
    assert_eq!(db.namespace(MAX).segment(255).get(b"").await?, Some(OLD));
    let options = ScanOptions::default().with_order(IterationOrder::Descending);
    let mut rows = db.namespace(MAX).scan_with_options(.., &options).await?;
    assert_eq!(rows.next().await?.unwrap().key.as_ref(), &[255; 33]);
    assert!(rows.next().await?.unwrap().key.is_empty());
    assert!(rows.next().await?.is_none());
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn all_segments_share_one_pin_and_transaction() -> TestResult {
    let db = Db::builder("pin", Arc::new(InMemory::new()))
        .build()
        .await?;
    let ns = db.namespace(1);
    let mut batch = ns.batch();
    for day in [0, 1, MAX] {
        batch.select_segment(day);
        batch.put(b"key", OLD)?;
    }
    batch.commit().await?;
    let mut snapshot = ns.snapshot()?;
    let mut tx = ns.begin(IsolationLevel::SerializableSnapshot)?;
    let mut other = db.namespace(2).begin(IsolationLevel::Snapshot)?;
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
    let last = db.inner.last_committed_seq();
    let scopes = db.inner.inner.flush_retention(last).scopes.unwrap();
    let mut cursor = 0;
    for day in [0, 1, MAX] {
        for id in [0, 1, 2, MAX] {
            let prefix = db.namespace(id).segment(day).id;
            assert_eq!(
                scopes.boundary(prefix.as_ref(), &mut cursor),
                if id == 1 { snapshot.seq() } else { last }
            );
        }
    }
    db.inner
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    let manifest = db.inner.manifest();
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
    assert!(db.inner.inner.snapshot_manager.min_active_seq().is_some());
    assert_eq!(scan.next().await?.unwrap().value, OLD);
    drop(scan);
    assert!(db.inner.inner.snapshot_manager.min_active_seq().is_none());
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn checkpoint_reader_and_writable_clone_cover_only_one_namespace() -> TestResult {
    for days in [&[0][..], &[0, 7, 256, MAX][..]] {
        let store = Arc::new(InMemory::new());
        let db = Db::builder("src", store.clone()).build().await?;
        for &day in days {
            for id in [0, 1, MAX] {
                db.namespace(id).segment(day).put(b"", OLD).await?;
            }
        }
        let token = Uuid::new_v4();
        let ns = db.namespace(MAX);
        let last_day = *days.last().unwrap();
        let cut = ns
            .segment(last_day)
            .checkpoint_with_token(token, None)
            .await?;
        assert_eq!(ns.checkpoint_id(token), cut.id);
        assert_ne!(db.main().checkpoint_id(token), cut.id);
        assert_eq!(db.inner.manifest().last_l0_seq(), 0);
        for &day in days {
            ns.segment(day).delete(b"").await?;
        }
        let retry = ns.checkpoint_with_token(token, None).await?;
        assert_eq!(cut.manifest_id, retry.manifest_id);
        let reader = DbReader::builder("src", store.clone())
            .with_reader_mode(DbReaderMode::Checkpoint(cut.id))
            .build()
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
        let fork = Db::builder("fork", store.clone()).build().await?;
        for &day in days {
            assert_eq!(fork.namespace(MAX).segment(day).get(b"").await?, Some(OLD));
            assert!(fork.main().segment(day).get(b"").await?.is_none());
            fork.namespace(MAX).segment(day).put(b"", NEW).await?;
            assert!(ns.segment(day).get(b"").await?.is_none());
        }
        fork.close().await?;
        db.close().await?;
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
    let db = Db::builder("flat", store.clone())
        .with_wal_object_store(wal.clone())
        .with_settings(settings.clone())
        .build()
        .await?;
    store.put_opts_gate.close();
    db.main().put(b"", OLD).await?;
    let snapshot = db.main().snapshot()?;
    db.main().put(b"", NEW).await?;
    timeout(Duration::from_secs(10), async {
        for i in 0..80u32 {
            let h = db
                .namespace(MAX)
                .segment((i % 2) as u64)
                .put(&i.to_be_bytes(), Bytes::from(vec![i as u8; 4096]))
                .await?;
            db.flush().await?;
            h.await_durable().await?;
        }
        Ok::<_, Error>(())
    })
    .await??;
    assert!(db.inner.spill_stats().unwrap().pending >= 3);
    assert_eq!(snapshot.get(b"").await?, Some(OLD));
    assert_eq!(db.main().get(b"").await?, Some(NEW));
    assert_eq!(
        db.namespace(MAX)
            .segment(1)
            .get(1u32.to_be_bytes())
            .await?
            .unwrap()[0],
        1
    );
    assert!(db.main().get(1u32.to_be_bytes()).await?.is_none());
    store.put_opts_gate.release();
    db.inner
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    assert_eq!(db.inner.spill_stats().unwrap().pending, 0);
    assert_eq!(snapshot.get(b"").await?, Some(OLD));
    drop(snapshot);
    db.close().await?;
    let reopened = Db::builder("flat", store)
        .with_wal_object_store(wal)
        .with_settings(settings)
        .build()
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
    let db = Db::builder("compact", store.clone())
        .with_settings(Settings {
            compactor_options: Some(crate::config::CompactorOptions {
                quiet_embedded: true,
                poll_interval: Duration::from_millis(50),
                ..Default::default()
            }),
            ..Default::default()
        })
        .build()
        .await?;
    let mut pin = None;
    for round in 0..4 {
        for id in [0, 1, MAX] {
            let mut batch = db.namespace(id).batch();
            for day in [0, 1, MAX] {
                batch.select_segment(day);
                batch.put(b"k", Bytes::from(vec![round; 4096]))?;
            }
            batch.commit().await?;
        }
        if round == 0 {
            pin = Some(db.namespace(1).snapshot()?);
        }
        db.inner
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
    db.inner.refresh_manifest().await?;
    let mut pin = pin.unwrap();
    for day in [0, 1, MAX] {
        pin.select_segment(day);
        assert_eq!(pin.get(b"k").await?.unwrap()[0], 0);
        assert_eq!(db.namespace(1).segment(day).get(b"k").await?.unwrap()[0], 3);
    }
    drop(pin);
    db.close().await?;
    Ok(())
}

#[test]
fn namespace_keys_start_with_two_big_endian_u64s() {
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
async fn readers_and_writers_reject_variable_width_databases_before_replay() -> TestResult {
    use crate::manifest::store::{ManifestStore, StoredManifest};
    use crate::manifest::ManifestCore;
    use slatedb_common::clock::DefaultSystemClock;

    // An old database can have only WAL entries and no segment boundaries to check.
    let store = Arc::new(InMemory::new());
    let path = Path::from("variable");
    let manifests = Arc::new(ManifestStore::new(&path, store.clone()));
    let mut core = ManifestCore::new();
    core.segment_extractor_name = Some("slatedb.namespace.v2".into());
    StoredManifest::create_new_db(manifests, core, Arc::new(DefaultSystemClock::new())).await?;
    for result in [
        DbReader::builder(path.clone(), store.clone())
            .build()
            .await
            .err(),
        Db::open(path, store).await.err(),
    ] {
        let error = result
            .expect("opened a variable-width database")
            .to_string();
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
    let db = Db::builder("race", store.clone())
        .with_settings(Settings {
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(600),
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await?;
    let ns = db.namespace(7);
    for day in [0, 255] {
        ns.segment(day).put(b"key", NEW).await?;
        db.main().segment(day).put(b"key", NEW).await?;
    }
    db.inner
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    let base = db.inner.manifest().last_l0_seq();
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
    db.main().segment(33).put(b"key", NEW).await?;
    db.flush().await?;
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
    assert_eq!(db.inner.manifest().last_l0_seq(), base);
    let cut = cut?;
    let view = db.inner.checkpoint_state(cut.id).await?;
    assert_eq!(view.manifest().segments().len(), 4);
    assert_eq!(db.inner.manifest().checkpoints().len(), 1);
    let reader = DbReader::builder("race", store)
        .with_reader_mode(DbReaderMode::Checkpoint(cut.id))
        .build()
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
    db.close().await?;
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
        .build()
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
        .build()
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

type Tx = Namespace<crate::DbTransaction>;

/// Commit `writer`, then `reader`. Returns whether the reader failed with a conflict.
async fn reader_conflicts(reader: Tx, writer: Tx) -> Result<bool, Error> {
    writer.commit().await?;
    reader.put(b"\xffreader", NEW)?;
    match reader.commit().await {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == crate::ErrorKind::Transaction => Ok(true),
        Err(e) => Err(e),
    }
}

#[tokio::test]
async fn masked_reads_and_writes_conflict_only_on_shared_domains() -> TestResult {
    let db = Db::open("masks", Arc::new(InMemory::new())).await?;
    let ns = db.namespace(1);
    ns.put(b"k", OLD).await?;
    let si = IsolationLevel::Snapshot;
    for (read, write, other_ns, conflict) in [
        (0b01, 0b10, false, false),
        (0b01, 0b11, false, true),
        (0b01, u64::MAX, false, true),
        // The same relative key in another namespace is a different physical key.
        (0b01, 0b01, true, false),
    ] {
        let reader = ns.begin(si)?;
        reader.mark_read_masked([b"k"], read)?;
        let writer = db.namespace(if other_ns { 2 } else { 1 }).begin(si)?;
        writer.put(b"k", NEW)?;
        writer.set_write_mask(b"k", write)?;
        assert_eq!(
            reader_conflicts(reader, writer).await?,
            conflict,
            "read {read:#b} write {write:#b} other namespace {other_ns}"
        );
    }
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn read_ranges_stay_inside_one_namespace_segment() -> TestResult {
    let db = Db::open("ranges", Arc::new(InMemory::new())).await?;
    let si = IsolationLevel::Snapshot;
    // (namespace, segment, relative key) of the competing write.
    let neighbours: [(u64, u64, &[u8]); 6] = [
        // Namespace 2 segment 0 starts exactly where namespace 1 segment 0 ends.
        (2, 0, b""),
        (2, 0, b"a"),
        (0, 0, &[0xff; 40]),
        (1, 1, b""),
        (1, 1, b"a"),
        (1, MAX, b"a"),
    ];
    type Mark = fn(&Tx) -> Result<(), Error>;
    let marks: [(&str, Mark); 4] = [
        ("..", |tx| tx.mark_read_range(..)),
        ("a..", |tx| tx.mark_read_range(b"a".as_slice()..)),
        ("..=masked", |tx| tx.mark_read_range_masked(.., 0b01)),
        ("a..masked", |tx| {
            tx.mark_read_range_masked(b"a".as_slice().., 0b01)
        }),
    ];
    for (name, mark) in marks {
        for (id, segment, key) in neighbours {
            let reader = db.namespace(1).begin(si)?;
            mark(&reader)?;
            let writer = db.namespace(id).segment(segment).begin(si)?;
            writer.put(key, NEW)?;
            assert!(
                !reader_conflicts(reader, writer).await?,
                "{name} escaped to namespace {id} segment {segment} key {key:?}"
            );
        }
        // Inside the range: conflicts unless the write mask is disjoint from the read.
        let masked = name.ends_with("masked");
        for (key, write_mask, conflict) in [
            (&b"a"[..], None, true),
            (b"zz", None, true),
            (b"a", Some(0b01), true),
            (b"a", Some(0b10), !masked),
        ] {
            let reader = db.namespace(1).begin(si)?;
            mark(&reader)?;
            let writer = db.namespace(1).begin(si)?;
            writer.put(key, NEW)?;
            if let Some(mask) = write_mask {
                writer.set_write_mask(key, mask)?;
            }
            assert_eq!(
                reader_conflicts(reader, writer).await?,
                conflict,
                "{name} key {key:?} mask {write_mask:?}"
            );
        }
        // A key below the start of a bounded relative range.
        let reader = db.namespace(1).begin(si)?;
        mark(&reader)?;
        let writer = db.namespace(1).begin(si)?;
        writer.put(b"", NEW)?;
        assert_eq!(
            reader_conflicts(reader, writer).await?,
            name.starts_with(".."),
            "{name} empty key"
        );
    }
    // Empty and reversed relative ranges mark nothing and do not panic.
    let reader = db.namespace(1).begin(si)?;
    reader.mark_read_range(b"b".as_slice()..b"a".as_slice())?;
    reader.mark_read_range(b"a".as_slice()..b"a".as_slice())?;
    reader.mark_read_range_masked(.., 0)?;
    let writer = db.namespace(1).begin(si)?;
    writer.put(b"a", NEW)?;
    assert!(!reader_conflicts(reader, writer).await?);
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn transaction_tracking_operations_use_relative_keys() -> TestResult {
    let db = Db::open("ops", Arc::new(InMemory::new())).await?;
    let ns = db.namespace(1);
    let si = IsolationLevel::Snapshot;
    for key in [&b"a"[..], b"b", b"c", b"d"] {
        ns.put(key, OLD).await?;
    }
    db.namespace(2).put(b"a", NEW).await?;

    // Reads return relative keys from the transaction, the handle and a snapshot.
    let options = ReadOptions::default();
    let tx = ns.begin(si)?;
    let other = ns.begin(si)?;
    assert_ne!(tx.id(), other.id());
    assert_eq!(tx.id(), tx.inner.id());
    drop(other);
    let row = tx
        .get_key_value_with_options(b"a", &options)
        .await?
        .unwrap();
    assert_eq!((row.key.as_ref(), row.value.clone()), (&b"a"[..], OLD));
    let row = ns
        .get_key_value_with_options(b"a", &options)
        .await?
        .unwrap();
    assert_eq!(row.key.as_ref(), b"a");
    let snapshot = ns.snapshot()?;
    let row = snapshot.get_key_value_with_options(b"a", &options).await?;
    assert_eq!(row.unwrap().key.as_ref(), b"a");
    assert!(tx
        .get_key_value_with_options(b"x", &options)
        .await?
        .is_none());
    tx.put_bytes(b"x", NEW)?;
    tx.put_bytes_with_options(b"y", NEW, &PutOptions::default())?;
    let row = tx
        .get_key_value_with_options(b"x", &options)
        .await?
        .unwrap();
    assert_eq!((row.key.as_ref(), row.value), (&b"x"[..], NEW));
    tx.commit().await?;
    assert_eq!(ns.get(b"y").await?, Some(NEW));
    assert!(db.namespace(2).get(b"x").await?.is_none());

    // mark_read conflicts with the same relative key in this namespace only.
    for (id, conflict) in [(2, false), (1, true)] {
        let reader = ns.begin(si)?;
        reader.mark_read([b"d"])?;
        let writer = db.namespace(id).begin(si)?;
        writer.put(b"d", NEW)?;
        assert_eq!(reader_conflicts(reader, writer).await?, conflict);
    }

    // A concurrent write of the key conflicts unless the write is unmarked.
    for unmark in [false, true] {
        let tx = ns.begin(si)?;
        let writer = ns.begin(si)?;
        writer.put(b"c", NEW)?;
        writer.commit().await?;
        tx.put(b"c", OLD)?;
        if unmark {
            tx.unmark_write([b"c"])?;
        }
        assert_eq!(tx.commit().await.is_ok(), unmark);
    }

    // validate_write_since accepts a commit that the caller read after it began.
    for validate in [false, true] {
        let tx = ns.begin(si)?;
        ns.put(b"b", NEW).await?;
        let newest = ns.get_key_value(b"b").await?.unwrap();
        assert_eq!(newest.key.as_ref(), b"b");
        tx.put(b"b", OLD)?;
        if validate {
            tx.validate_write_since(b"b", newest.seq)?;
        }
        assert_eq!(tx.commit().await.is_ok(), validate);
    }

    // set_write_recompute rebuilds a stale write from the newest committed value.
    ns.put(b"n", Bytes::from_static(b"1")).await?;
    let tx = ns.begin(si)?;
    let row = tx.get_key_value(b"n").await?.unwrap();
    let append: crate::WriteRecompute = Arc::new(|value: &[u8]| {
        let mut out = value.to_vec();
        out.push(b'+');
        Some(out.into())
    });
    tx.put_bytes(b"n", append(&row.value).unwrap())?;
    tx.validate_write_since(b"n", row.seq)?;
    tx.set_write_recompute(b"n", append)?;
    ns.put(b"n", Bytes::from_static(b"2")).await?;
    tx.commit().await?;
    assert_eq!(ns.get(b"n").await?, Some(Bytes::from_static(b"2+")));

    // commit_with_options passes the options through.
    let tx = ns.begin(si)?;
    tx.put(b"s", NEW)?;
    let mut write = crate::config::WriteOptions::default();
    write.seqnum = db.inner.last_committed_seq() + 100;
    tx.commit_with_options(&write).await?.unwrap();
    let row = ns.get_key_value(b"s").await?.unwrap();
    assert_eq!((row.key.as_ref(), row.seq), (&b"s"[..], write.seqnum));
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn namespace_transaction_pins_only_its_namespace() -> TestResult {
    let db = Db::open("txpin", Arc::new(InMemory::new())).await?;
    for id in [0, 1, 2] {
        db.namespace(id).put(b"k", OLD).await?;
    }
    let tx = db.namespace(1).begin(IsolationLevel::Snapshot)?;
    tx.mark_read_range(..)?;
    tx.mark_read_masked([b"k"], 1)?;
    tx.set_write_mask(b"k", 1)?;
    for id in [0, 1, 2] {
        db.namespace(id).put(b"k", NEW).await?;
    }
    let last = db.inner.last_committed_seq();
    assert!(tx.seq() < last);
    let scopes = db.inner.inner.flush_retention(last).scopes.unwrap();
    let mut cursor = 0;
    for day in [0, 1] {
        for id in [0, 1, 2] {
            let prefix = db.namespace(id).segment(day).id;
            assert_eq!(
                scopes.boundary(prefix.as_ref(), &mut cursor),
                if id == 1 { tx.seq() } else { last },
                "namespace {id} segment {day}"
            );
        }
    }
    assert_eq!(tx.get(b"k").await?, Some(OLD));
    tx.rollback();
    assert!(db.inner.inner.snapshot_manager.min_active_seq().is_none());
    db.close().await?;
    Ok(())
}

// A namespace checkpoint uses the writer's manifest and reads no manifest. A retry with the same
// token reads and writes nothing.
#[tokio::test]
async fn namespace_checkpoint_reads_no_manifests() -> TestResult {
    use crate::test_utils::{RequestCounts, RequestLog};

    let log = Arc::new(RequestLog::new(Arc::new(InMemory::new())));
    let db = Db::builder("src", log.clone())
        .with_settings(Settings {
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(3600),
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await?;
    let ns = db.namespace(7);
    for day in [0, 5] {
        ns.segment(day).put(b"key", OLD).await?;
        db.main().segment(day).put(b"key", OLD).await?;
    }
    db.inner
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    let check = |name: &str, calls: &RequestCounts, tables: usize| {
        eprintln!("{name}: {calls}");
        assert_eq!(calls.reads("manifest"), 0, "{name}: {calls}");
        assert_eq!(calls.reads("prefix-views"), 0, "{name}: {calls}");
        assert_eq!(calls.count("PUT", "manifest"), 2, "{name}: {calls}");
        assert_eq!(calls.count("PUT", "prefix-views"), 1, "{name}: {calls}");
        assert_eq!(calls.count("PUT", "compacted"), tables, "{name}: {calls}");
        assert!(calls.count("GET", "gc") <= 2, "{name}: {calls}");
    };

    log.take();
    let token = Uuid::new_v4();
    let clean = ns.checkpoint_with_token(token, None).await?;
    let state = db.inner.checkpoint_state(clean.id).await?;
    check("clean namespace checkpoint", &log.take(), 0);
    assert_eq!(state.manifest().segments().len(), 2);
    let retry = ns.checkpoint_with_token(token, None).await?;
    db.inner.checkpoint_state(retry.id).await?;
    let calls = log.take();
    eprintln!("retried namespace checkpoint: {calls}");
    assert_eq!(retry.manifest_id, clean.manifest_id);
    assert_eq!(calls.0.len(), 0, "{calls}");

    // The checkpoint uploads one private table for each segment with unflushed rows.
    for day in [0, 5] {
        ns.segment(day).put(b"key", NEW).await?;
    }
    db.inner.flush().await?;
    log.take();
    let dirty = ns.checkpoint_with_token(Uuid::new_v4(), None).await?;
    db.inner.checkpoint_state(dirty.id).await?;
    check("dirty namespace checkpoint", &log.take(), 2);

    db.close().await?;
    let reader = DbReader::builder("src", log.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(dirty.id))
        .build()
        .await?;
    for day in [0, 5] {
        assert_eq!(
            reader.namespace(7).segment(day).get(b"key").await?,
            Some(NEW)
        );
        assert!(reader.main().segment(day).get(b"key").await?.is_none());
    }
    reader.close().await?;
    Ok(())
}
