use crate::admin::AdminBuilder;
use crate::config::{CheckpointOptions, FlushOptions, FlushType, PutOptions, Ttl};
use crate::object_store::{local::LocalFileSystem, memory::InMemory, ObjectStore};
use crate::test_utils::{GatedObjectStore, StringConcatMergeOperator};
use crate::{
    CloneSourceSpec, DbReaderMode, RawDb as Db, RawDbReader as DbReader, Settings, WriteBatch,
};
use bytes::Bytes;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

const A: [u8; 32] = [1; 32];
const B: [u8; 32] = [2; 32];
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn settings() -> Settings {
    Settings {
        flush_interval: None,
        manifest_poll_interval: Duration::from_secs(600),
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    }
}

#[tokio::test]
async fn dirty_range_over_mixed_base_preserves_deletes_merges_and_expiry() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = Db::builder("cell", store.clone())
        .with_settings(settings())
        .with_merge_operator(Arc::new(StringConcatMergeOperator))
        .build()
        .await?;
    // A physical Greff layer has a one-byte tag and a big-endian layer ID.
    let mut prefix = vec![1];
    prefix.extend(42u64.to_be_bytes());
    let key = |k| [prefix.as_slice(), &[k]].concat();
    for k in 0..4 {
        db.put(key(k), b"old").await?;
    }
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    let base = db.manifest();
    db.merge(key(0), b"1").await?;
    db.merge(key(0), b"2").await?;
    db.delete(key(1)).await?;
    db.put_with_options(
        key(2),
        b"expired",
        &PutOptions {
            ttl: Ttl::ExpireAtMillis(0),
            ..Default::default()
        },
        &Default::default(),
    )
    .await?;
    db.put(key(3), b"outside").await?;
    let cp = db
        .create_range_checkpoint(
            key(0)..key(3),
            &CheckpointOptions {
                name: Some("fork".into()),
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(db.manifest().last_l0_seq(), base.last_l0_seq());
    assert_eq!(
        db.manifest().replay_after_wal_id(),
        base.replay_after_wal_id()
    );
    let state = db.checkpoint_state(cp.id).await?;
    assert_eq!(state.checkpoint().name.as_deref(), Some("fork"));
    assert_eq!(state.manifest().l0().len(), 2);
    assert_eq!(
        state.manifest().next_wal_sst_id(),
        state.manifest().replay_after_wal_id() + 1
    );
    assert!(db
        .create_range_checkpoint(key(2)..key(1), &Default::default())
        .await
        .is_err());
    db.put(key(1), b"new").await?;
    db.close().await?;
    let r = DbReader::builder("cell", store)
        .with_merge_operator(Arc::new(StringConcatMergeOperator))
        .with_reader_mode(DbReaderMode::Checkpoint(cp.id))
        .build()
        .await?;
    assert_eq!(r.get(key(0)).await?.unwrap().as_ref(), b"old12");
    for k in 1..4 {
        assert!(r.get(key(k)).await?.is_none(), "unexpected row {k}");
    }
    r.close().await?;
    Ok(())
}

#[tokio::test]
async fn writable_fork_keeps_only_the_selected_delta() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = Db::builder("src", store.clone())
        .with_settings(settings())
        .build()
        .await?;
    let mut batch = WriteBatch::new();
    for id in [A, B] {
        batch.tenant(id).put(b"key", Bytes::copy_from_slice(&id))?;
    }
    db.write(batch).await?;
    let cut = db.tenant(A).checkpoint(None).await?;
    assert_eq!(db.manifest().last_l0_seq(), 0);
    assert!(db.manifest().l0().is_empty());
    assert_eq!(
        store
            .list_with_delimiter(Some(&"src/compacted".into()))
            .await?
            .objects
            .len(),
        1
    );
    // No keys in the requested range. Do not write an empty table.
    let empty = db.tenant([3; 32]).checkpoint(None).await?;
    assert!(db
        .checkpoint_state(empty.id)
        .await?
        .manifest()
        .l0()
        .is_empty());
    AdminBuilder::new("fork", store.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("src", cut.id))
        .build()
        .await?;
    AdminBuilder::new("src", store.clone())
        .build()
        .delete_checkpoint(cut.id)
        .await?;
    let fork = Db::builder("fork", store)
        .with_settings(settings())
        .build()
        .await?;
    assert_eq!(fork.tenant(A).get(b"key").await?.unwrap().as_ref(), A);
    assert!(fork.tenant(B).get(b"key").await?.is_none());
    fork.tenant(A)
        .put(b"key", Bytes::from_static(b"child"))
        .await?;
    assert_eq!(db.tenant(A).get(b"key").await?.unwrap().as_ref(), A);
    fork.close().await?;
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_batch_cannot_tear_a_reserved_range() -> Result<()> {
    let store = Arc::new(GatedObjectStore::new(Arc::new(InMemory::new())));
    let db = Db::builder("race", store.clone())
        .with_settings(settings())
        .build()
        .await?;
    let write = async |byte: u8| -> Result<()> {
        let mut batch = WriteBatch::new();
        for k in 0..2 {
            batch.tenant(A).put(&[k], Bytes::from(vec![byte]))?;
        }
        db.write(batch).await?;
        Ok(())
    };
    write(1).await?;
    db.flush().await?;
    let gate = &store.put_opts_gate;
    let n = gate.arrivals();
    gate.close();
    let checkpoint = db.tenant(A);
    let save = checkpoint.checkpoint(None);
    let race = async {
        gate.wait_for_arrivals(n + 1).await;
        write(2).await?;
        gate.release();
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (cp, r) =
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(save, race) }).await?;
    r?;
    let reader = DbReader::builder("race", store)
        .with_reader_mode(DbReaderMode::Checkpoint(cp?.id))
        .build()
        .await?;
    for k in 0..2 {
        assert_eq!(reader.tenant(A).get([k]).await?.unwrap()[0], 1);
        assert_eq!(db.tenant(A).get([k]).await?.unwrap()[0], 2);
    }
    reader.close().await?;
    db.close().await?;
    Ok(())
}

// Stop a subprocess at each persistent boundary. No Db::close or destructor runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recover_interrupted_delta() -> Result<()> {
    const CHILD: &str = "SLATEDB_TEST_RANGE_CHILD";
    const STEP: &str = "SLATEDB_TEST_RANGE_STEP";
    let token = Uuid::from_u128(42);
    if let Some(path) = std::env::var_os(CHILD) {
        let step = std::env::var(STEP)?.parse::<usize>()?;
        let store = Arc::new(GatedObjectStore::new(Arc::new(
            LocalFileSystem::new_with_prefix(&path)?,
        )));
        let db = Db::builder("src", store.clone())
            .with_settings(settings())
            .build()
            .await?;
        db.tenant(A)
            .put(b"key", Bytes::from_static(b"tenant"))
            .await?;
        let h = db
            .tenant(B)
            .put(b"key", Bytes::from_static(b"neighbor"))
            .await?;
        db.flush().await?;
        h.await_durable().await?;
        let a = db.tenant(A);
        if step == 4 {
            a.checkpoint_with_token(token, None).await?;
        } else {
            // Stop before the next PUT after the reservation, SST or view.
            // A store can issue additional conditional writes or boundary files.
            let gate = &store.put_opts_gate;
            let dir = std::path::Path::new(&path).join("src");
            let count = |sub: &str, ext: &str| {
                std::fs::read_dir(dir.join(sub))
                    .into_iter()
                    .flatten()
                    .flatten()
                    .filter(|f| f.path().extension().is_some_and(|e| e == ext))
                    .count()
            };
            let base = count("manifest", "manifest");
            let n = gate.arrivals();
            gate.close();
            let stop = async {
                for i in 1..=16 {
                    gate.wait_for_arrivals(n + i).await;
                    let reached = match step {
                        1 => count("manifest", "manifest") > base,
                        2 => count("compacted", "sst") == 1,
                        _ => count("prefix-views", "manifest") == 1,
                    };
                    if reached {
                        return;
                    }
                    gate.admit(1);
                }
                panic!("missing checkpoint stage {step}");
            };
            tokio::select! {
                result=a.checkpoint_with_token(token,None)=>panic!("unexpected completion {result:?}"),
                _=stop=>(),
                _=tokio::time::sleep(Duration::from_secs(10))=>panic!("stuck at {step}"),
            }
        }
        std::process::exit(75);
    }
    for step in 1..=4 {
        let tmp = tempfile::tempdir()?;
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "checkpoint::delta_tests::recover_interrupted_delta",
            ])
            .env(CHILD, tmp.path())
            .env(STEP, step.to_string())
            .status()?;
        assert_eq!(status.code(), Some(75));
        let store = Arc::new(LocalFileSystem::new_with_prefix(tmp.path())?);
        let db = Db::builder("src", store.clone())
            .with_settings(settings())
            .build()
            .await?;
        let a = db.tenant(A);
        assert_eq!(a.get(b"key").await?.unwrap().as_ref(), b"tenant");
        assert_eq!(
            db.tenant(B).get(b"key").await?.unwrap().as_ref(),
            b"neighbor"
        );
        let id = a.checkpoint_id(token);
        assert_eq!(
            db.manifest().checkpoints().iter().any(|cp| cp.id == id),
            step == 4
        );
        let cut = a.checkpoint_with_token(token, None).await?;
        assert_eq!(cut.id, id);
        let r = DbReader::builder("src", store)
            .with_reader_mode(DbReaderMode::Checkpoint(id))
            .build()
            .await?;
        assert_eq!(r.tenant(A).get(b"key").await?.unwrap().as_ref(), b"tenant");
        assert!(r.tenant(B).get(b"key").await?.is_none());
        r.close().await?;
        db.close().await?;
    }
    Ok(())
}
