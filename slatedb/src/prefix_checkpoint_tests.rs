//! Exercise projected checkpoints through the public reader and clone APIs.
use super::{
    admin::AdminBuilder,
    config::{
        CheckpointOptions, CheckpointScope, GarbageCollectorDirectoryOptions,
        GarbageCollectorOptions,
    },
    object_store::{memory::InMemory, ObjectStore},
    CloneSourceSpec, DbReaderMode, RawDb as Db, RawDbReader as DbReader,
};
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn mixed_sst_stays_shared_and_restricted() -> Result<(), Box<dyn std::error::Error>> {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = Db::open("parent", objects.clone()).await?;
    let admin = AdminBuilder::new("parent", objects.clone()).build();

    // Put both neighbors and both prefixes in one file. Check the upper bound
    // of "a" and the unbounded upper end of the all-FF prefix.
    for key in [b"0", b"a", b"b", b"\xff"] {
        db.put(key, key).await?;
    }
    db.put(b"a\0", b"old").await?;
    assert!(db.create_prefix_checkpoint(b"", None).await.is_err());
    let (a, ff) = tokio::try_join!(
        db.create_prefix_checkpoint(b"a", None),
        db.create_prefix_checkpoint(b"\xff", None)
    )?;
    assert_ne!(a.manifest_id, ff.manifest_id);
    let before = admin.read_manifest(None).await?.unwrap();
    assert_eq!(before.l0().len(), 1);
    let file = before.l0()[0].sst.id;
    assert_eq!(
        db.checkpoint_state(a.id).await?.manifest().l0()[0].sst.id,
        file
    );
    assert_eq!(admin.list_checkpoints(None).await?.len(), 2);
    db.put(b"a\0", b"new").await?;
    db.close().await?;
    let view = admin.read_manifest(Some(a.manifest_id)).await?.unwrap();
    assert_eq!(view.l0()[0].sst.id, file);

    let reader = DbReader::builder("parent", objects.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(a.id))
        .build()
        .await?;
    assert!(reader.get(b"0").await?.is_none());
    assert!(reader.get(b"b").await?.is_none());
    assert_eq!(reader.get(b"a\0").await?.unwrap().as_ref(), b"old");
    let mut rows = reader.scan(..).await?;
    assert_eq!(rows.next().await?.unwrap().key.as_ref(), b"a");
    assert_eq!(rows.next().await?.unwrap().key.as_ref(), b"a\0");
    assert!(rows.next().await?.is_none());
    drop(rows);
    reader.close().await?;

    let other = DbReader::builder("parent", objects.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(ff.id))
        .build()
        .await?;
    assert!(other.get(b"a").await?.is_none());
    assert_eq!(other.get(b"\xff").await?.unwrap().as_ref(), b"\xff");
    other.close().await?;

    let child = AdminBuilder::new("child", objects.clone()).build();
    child
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("parent", a.id))
        .build()
        .await?;
    assert!(objects
        .list_with_delimiter(Some(&"child/compacted".into()))
        .await?
        .objects
        .is_empty());
    admin.delete_checkpoint(a.id).await?;
    admin.delete_checkpoint(ff.id).await?;

    // GC must keep the child's reference, release the other view, and
    // leave the writer's sequence usable after it advances the boundary.
    tokio::time::sleep(Duration::from_millis(5)).await;
    admin
        .run_gc_once(GarbageCollectorOptions {
            manifest_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::ZERO,
                dry_run: false,
            }),
            wal_options: None,
            wal_fence_options: None,
            compacted_options: None,
            compactions_options: None,
            detach_options: None,
            ..Default::default()
        })
        .await?;
    assert!(admin.read_manifest(Some(ff.manifest_id)).await?.is_none());
    assert!(admin.read_manifest(Some(a.manifest_id)).await?.is_some());
    let child = Db::open("child", objects.clone()).await?;
    let parent = Db::open("parent", objects).await?;
    assert_eq!(child.get(b"a\0").await?.unwrap().as_ref(), b"old");
    assert!(child.get(b"b").await?.is_none());
    child.put(b"a\0", b"child").await?;
    parent.put(b"b", b"parent").await?;
    assert_eq!(child.get(b"a\0").await?.unwrap().as_ref(), b"child");
    assert_eq!(parent.get(b"a\0").await?.unwrap().as_ref(), b"new");
    child.close().await?;
    parent.close().await?;
    Ok(())
}

#[tokio::test]
async fn publish_commits_before_taking_the_view() -> Result<(), Box<dyn std::error::Error>> {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = Db::open("source", objects.clone()).await?;
    let admin = AdminBuilder::new("source", objects.clone()).build();
    db.put(b"a", b"wanted").await?;
    db.put(b"b", b"private").await?;
    db.flush().await?;
    let cut = db
        .create_checkpoint(CheckpointScope::Durable, &CheckpointOptions::default())
        .await?;
    let state = admin.read_manifest(Some(cut.manifest_id)).await?.unwrap();
    assert!(state.next_wal_sst_id() > state.replay_after_wal_id() + 1);
    let floor = db.last_committed_seq();
    let cp = db.create_prefix_checkpoint(b"a", None).await?;
    let state = db.checkpoint_state(cp.id).await?;
    assert!(state.manifest().last_l0_seq() >= floor);
    assert_eq!(
        state.manifest().next_wal_sst_id(),
        state.manifest().replay_after_wal_id() + 1
    );
    admin.delete_checkpoint(cut.id).await?;
    let reader = DbReader::builder("source", objects.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(cp.id))
        .build()
        .await?;
    assert_eq!(reader.get(b"a").await?.unwrap().as_ref(), b"wanted");
    assert!(reader.get(b"b").await?.is_none());
    reader.close().await?;
    db.close().await?;
    Ok(())
}

struct Fixed(usize);

impl super::PrefixExtractor for Fixed {
    fn name(&self) -> &str {
        if self.0 == 1 {
            "group"
        } else {
            "volume"
        }
    }

    fn prefix_len(&self, target: &super::PrefixTarget) -> Option<usize> {
        let (super::PrefixTarget::Point(key) | super::PrefixTarget::Prefix(key)) = target;
        (key.len() >= self.0).then_some(self.0)
    }
}

// Use the same writes in all three cases. Only the grouping of keys into
// files changes. Count physical bytes with the object store's inventory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_files_follow_storage_layout() -> Result<(), Box<dyn std::error::Error>> {
    for (width, expected_files) in [(0, 1), (1, 8), (2, 64)] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let admin = AdminBuilder::new("source", objects.clone()).build();
        let mut builder = Db::builder("source", objects.clone()).with_settings(super::Settings {
            compression_codec: None,
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        });
        if width != 0 {
            builder = builder.with_segment_extractor(Arc::new(Fixed(width)));
        }
        let source = builder.build().await?;
        let mut batch = super::WriteBatch::new();
        for n in 0u8..64 {
            batch.put([n / 8, n, 0], [n; 4096]);
        }
        source.write(batch).await?;
        source
            .flush_with_options(super::config::FlushOptions {
                flush_type: super::config::FlushType::MemTable,
            })
            .await?;
        let files = |dir: &'static str| {
            let objects = objects.clone();
            async move {
                objects
                    .list_with_delimiter(Some(&dir.into()))
                    .await
                    .unwrap()
                    .objects
            }
        };
        let original = files("source/compacted").await;
        assert_eq!(original.len(), expected_files);
        let log = files("source/manifest").await;
        let cp = source.create_prefix_checkpoint(&[3, 24], None).await?;
        let view = admin.read_manifest(Some(cp.manifest_id)).await?.unwrap();
        let mut refs = view.all_sst_views();
        let name = format!("{}.sst", refs.next().unwrap().sst.id.value());
        assert!(refs.next().is_none());
        let retained = original
            .iter()
            .find(|o| o.location.filename() == Some(name.as_str()))
            .unwrap();
        let views = files("source/prefix-views").await;
        assert_eq!(views.len(), 1);
        let manifests = files("source/manifest").await;
        let updates: Vec<_> = manifests.iter().filter(|o| !log.contains(o)).collect();
        eprintln!(
            "layout {width} files {} total {} B retained {} B view {} B log {} objects {} B",
            original.len(),
            original.iter().map(|o| o.size).sum::<u64>(),
            retained.size,
            views[0].size,
            updates.len(),
            updates.iter().map(|o| o.size).sum::<u64>()
        );
        assert_eq!(files("source/compacted").await, original);
        let mut reader = DbReader::builder("source", objects.clone())
            .with_reader_mode(DbReaderMode::Checkpoint(cp.id));
        if width != 0 {
            reader = reader.with_segment_extractor(Arc::new(Fixed(width)));
        }
        let reader = reader.build().await?;
        assert_eq!(reader.get([3, 24, 0]).await?.unwrap()[0], 24);
        assert!(reader.get([3, 25, 0]).await?.is_none());
        reader.close().await?;
        source.close().await?;
    }
    Ok(())
}

// Compact away two files, then check their physical presence. The child is
// the only remaining user of the original data for the first prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_keeps_only_its_source_file() -> Result<(), Box<dyn std::error::Error>> {
    use super::config::{CompactorOptions, FlushOptions, FlushType};
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let admin = AdminBuilder::new("src", objects.clone()).build();
    let source = Db::builder("src", objects.clone())
        .with_settings(super::Settings {
            compactor_options: Some(CompactorOptions {
                quiet_embedded: true,
                poll_interval: Duration::from_secs(1),
                ..Default::default()
            }),
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await?;
    let write = async |key: u8, byte: u8| -> Result<(), super::Error> {
        source.put([key], [byte; 4096]).await?;
        source
            .flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await
    };
    write(b'a', 1).await?;
    write(b'b', 2).await?;
    let original = source.manifest();
    assert_eq!(original.l0().len(), 2);
    let (a, b) = (original.l0()[1].sst.id, original.l0()[0].sst.id);
    let cut = source.create_prefix_checkpoint(b"a", None).await?;
    let child = AdminBuilder::new("child", objects.clone()).build();
    child
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("src", cut.id))
        .build()
        .await?;
    admin.delete_checkpoint(cut.id).await?;
    write(b'a', 3).await?;
    for byte in 4..=12 {
        write(b'b', byte).await?;
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let current = admin.read_manifest(None).await?.unwrap();
            if !current
                .all_sst_views()
                .any(|v| v.sst.id == a || v.sst.id == b)
            {
                // Only this test uses the store. Shorten the compaction
                // grace period after the original files leave the live tree.
                for cp in current
                    .checkpoints()
                    .iter()
                    .filter(|c| c.expire_time.is_some())
                {
                    admin
                        .refresh_checkpoint(cp.id, Some(Duration::ZERO))
                        .await?;
                }
                let collect = GarbageCollectorDirectoryOptions {
                    interval: None,
                    min_age: Duration::ZERO,
                    dry_run: false,
                };
                admin
                    .run_gc_once(GarbageCollectorOptions {
                        manifest_options: Some(collect.clone()),
                        compacted_options: Some(collect),
                        wal_options: None,
                        wal_fence_options: None,
                        compactions_options: None,
                        detach_options: None,
                        ..Default::default()
                    })
                    .await?;
                let list = objects
                    .list_with_delimiter(Some(&"src/compacted".into()))
                    .await?
                    .objects;
                let exists = |name: String| {
                    list.iter()
                        .any(|o| o.location.filename() == Some(name.as_str()))
                };
                assert!(exists(format!("{}.sst", a.value())));
                if !exists(format!("{}.sst", b.value())) {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    let fork = Db::open("child", objects.clone()).await?;
    assert_eq!(fork.get(b"a").await?.unwrap()[0], 1);
    assert!(fork.get(b"b").await?.is_none());
    assert_eq!(source.get(b"a").await?.unwrap()[0], 3);
    fork.close().await?;
    source.close().await?;
    Ok(())
}

// Saving many snapshots must not create one table copy per snapshot.
#[tokio::test]
async fn repeated_snapshots_reuse_published_data() -> Result<(), Box<dyn std::error::Error>> {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = Db::open("src", objects.clone()).await?;
    let admin = AdminBuilder::new("src", objects.clone()).build();
    db.put(b"a", [1; 4096]).await?;
    db.flush_with_options(super::config::FlushOptions {
        flush_type: super::config::FlushType::MemTable,
    })
    .await?;
    let inventory = |dir: &'static str| {
        let objects = objects.clone();
        async move {
            objects
                .list_with_delimiter(Some(&dir.into()))
                .await
                .unwrap()
                .objects
        }
    };
    let files = inventory("src/compacted").await;
    assert_eq!(files.len(), 1);
    let log = inventory("src/manifest").await;
    let mut first = None;
    for _ in 0..64 {
        let cp = db.create_prefix_checkpoint(b"a", None).await?;
        first.get_or_insert(cp.id);
    }
    assert_eq!(files, inventory("src/compacted").await);
    let views = inventory("src/prefix-views").await;
    assert_eq!(views.len(), 64);
    let updates: Vec<_> = inventory("src/manifest")
        .await
        .into_iter()
        .filter(|o| !log.contains(o))
        .collect();
    eprintln!(
        "64 snapshots, {} data bytes, {} view bytes, {} new manifest versions, {} log bytes",
        files[0].size,
        views.iter().map(|o| o.size).sum::<u64>(),
        updates.len(),
        updates.iter().map(|o| o.size).sum::<u64>()
    );
    let retained = first.unwrap();
    let pins = admin.list_checkpoints(None).await?;
    assert_eq!(pins.len(), 64);
    for cp in pins {
        if cp.id != retained {
            admin.delete_checkpoint(cp.id).await?;
        }
    }
    assert_eq!(
        db.checkpoint_state(retained).await?.manifest().l0().len(),
        1
    );
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn gc_protects_the_upload_then_reclaims_an_interrupted_publication(
) -> Result<(), Box<dyn std::error::Error>> {
    use crate::error::SlateDBError;
    use crate::manifest::store::{ManifestStore, StoredManifest};
    use slatedb_common::clock::MockSystemClock;
    use uuid::Uuid;

    let objects = Arc::new(InMemory::new());
    let db = Db::open("interrupted", objects.clone()).await?;
    let saved = db.create_prefix_checkpoint(b"a", None).await?;
    db.close().await?;
    let admin = AdminBuilder::new("interrupted", objects.clone()).build();
    let store = Arc::new(ManifestStore::new(&"interrupted".into(), objects));
    let clock = Arc::new(MockSystemClock::with_time(
        chrono::Utc::now().timestamp_millis(),
    ));
    let mut writer = StoredManifest::load(store.clone(), clock.clone()).await?;
    let epoch = writer.manifest().writer_epoch;
    let id = Uuid::new_v4();
    assert!(matches!(
        writer.reserve_prefix_view(epoch + 1, 0, &[id]).await,
        Err(SlateDBError::Fenced)
    ));
    assert!(writer
        .reserve_prefix_view(epoch, u64::MAX, &[id])
        .await
        .is_err());
    let mut ids = [id, Uuid::new_v4()];
    ids.sort_unstable();
    let id = ids[0];
    let pin = writer.reserve_prefix_view(epoch, 0, &ids).await?;
    let mut view = pin.clone();
    view.id = Uuid::new_v4();
    view.manifest_id = store
        .write_prefix_view(pin.manifest_id, writer.manifest())
        .await?;
    let gc = GarbageCollectorOptions {
        manifest_options: Some(GarbageCollectorDirectoryOptions {
            interval: None,
            min_age: Duration::ZERO,
            dry_run: false,
        }),
        wal_options: None,
        wal_fence_options: None,
        compacted_options: None,
        compactions_options: None,
        detach_options: None,
        ..Default::default()
    };
    // A crash here leaves an uploaded view and an ordinary reservation.
    tokio::time::sleep(Duration::from_millis(5)).await;
    admin.run_gc_once(gc.clone()).await?;
    assert!(admin.read_manifest(Some(view.manifest_id)).await?.is_some());
    assert!(matches!(
        writer
            .publish_prefix_view(epoch + 1, &pin, &ids, view.clone())
            .await,
        Err(SlateDBError::Fenced)
    ));
    // Losing a secondary hold must abort the entire publication.
    writer.delete_checkpoint(ids[1]).await?;
    assert!(matches!(
        writer
            .publish_prefix_view(epoch, &pin, &ids, view.clone())
            .await,
        Err(SlateDBError::CheckpointMissing(_))
    ));
    assert!(writer.db_state().find_checkpoint(id).is_some());
    clock.set(chrono::Utc::now().timestamp_millis() + 301_000);
    assert!(matches!(
        writer
            .publish_prefix_view(epoch, &pin, &[id], view.clone())
            .await,
        Err(SlateDBError::CheckpointMissing(_))
    ));
    // Simulate the passage of the lease in the persisted manifest as well.
    admin.refresh_checkpoint(id, Some(Duration::ZERO)).await?;
    admin.run_gc_once(gc).await?;
    assert!(admin
        .list_checkpoints(None)
        .await?
        .iter()
        .all(|cp| cp.id != id));
    assert!(admin.read_manifest(Some(view.manifest_id)).await?.is_none());
    assert!(admin
        .read_manifest(Some(saved.manifest_id))
        .await?
        .is_some());
    Ok(())
}

// A checkpoint uses the writer's manifest. It reads no manifest. It writes the reservation, the
// view and the publication. The reservation and the publication each also check the GC boundary.
#[tokio::test]
async fn checkpoints_read_no_manifests() -> Result<(), Box<dyn std::error::Error>> {
    use super::config::{FlushOptions, FlushType};
    use crate::test_utils::{RequestCounts, RequestLog};

    let log = Arc::new(RequestLog::new(Arc::new(InMemory::new())));
    let db = Db::builder("src", log.clone())
        .with_settings(super::Settings {
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(3600),
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await?;
    db.put(b"a", b"1").await?;
    db.put(b"b", b"2").await?;
    db.flush_with_options(FlushOptions {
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
    let range = db
        .create_range_checkpoint(
            b"a".as_slice()..b"b".as_slice(),
            &CheckpointOptions::default(),
        )
        .await?;
    let state = db.checkpoint_state(range.id).await?;
    check("clean range checkpoint", &log.take(), 0);
    assert_eq!(state.manifest().l0().len(), 1);

    let prefix = db.create_prefix_checkpoint(b"b", None).await?;
    db.checkpoint_state(prefix.id).await?;
    check("clean prefix checkpoint", &log.take(), 0);

    // The checkpoint uploads the unflushed row of the range in a private table.
    db.put(b"a", b"3").await?;
    db.flush().await?;
    log.take();
    let dirty = db
        .create_range_checkpoint(
            b"a".as_slice()..b"b".as_slice(),
            &CheckpointOptions::default(),
        )
        .await?;
    let state = db.checkpoint_state(dirty.id).await?;
    check("dirty range checkpoint", &log.take(), 1);
    assert_eq!(state.manifest().l0().len(), 2);

    // The writer's manifest holds the checkpoint. The next L0 commit has no version conflict.
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    let calls = log.take();
    eprintln!("next memtable flush: {calls}");
    assert_eq!(calls.reads("manifest"), 0, "{calls}");
    assert!(calls.count("PUT", "manifest") >= 1, "{calls}");

    db.close().await?;
    let reader = DbReader::builder("src", log.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(dirty.id))
        .build()
        .await?;
    assert_eq!(reader.get(b"a").await?.unwrap().as_ref(), b"3");
    assert!(reader.get(b"b").await?.is_none());
    reader.close().await?;
    Ok(())
}

// The store writes the publication, but the writer gets an error. The writer reads the manifest,
// finds the publication and returns it.
#[tokio::test]
async fn publication_with_a_lost_response_succeeds() -> Result<(), Box<dyn std::error::Error>> {
    use crate::test_utils::RequestLog;

    let log = Arc::new(RequestLog::new(Arc::new(InMemory::new())));
    let db = Db::builder("src", log.clone())
        .with_settings(super::Settings {
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(3600),
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await?;
    db.put(b"a", b"1").await?;
    db.flush().await?;
    log.take();
    log.lose_put_response(&["prefix-views", "manifest"]);
    let cp = db
        .create_range_checkpoint(
            b"a".as_slice()..b"b".as_slice(),
            &CheckpointOptions::default(),
        )
        .await?;
    let calls = log.take();
    eprintln!("lost publication response: {calls}");
    // Only the recovery reads the manifest. The publication is not written twice.
    assert!(calls.reads("manifest") > 0, "{calls}");
    assert_eq!(calls.count("PUT", "manifest"), 2, "{calls}");
    let state = db.checkpoint_state(cp.id).await?;
    assert_eq!(state.checkpoint().manifest_id, cp.manifest_id);
    assert!(log.take().0.is_empty());
    // The writer took the refreshed manifest. Its next commit succeeds.
    db.put(b"b", b"2").await?;
    db.flush_with_options(super::config::FlushOptions {
        flush_type: super::config::FlushType::MemTable,
    })
    .await?;
    db.close().await?;
    let reader = DbReader::builder("src", log.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(cp.id))
        .build()
        .await?;
    assert_eq!(reader.get(b"a").await?.unwrap().as_ref(), b"1");
    reader.close().await?;
    Ok(())
}
