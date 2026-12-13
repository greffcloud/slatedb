use super::*;
use crate::config::{CompactorOptions, FlushOptions, FlushType};
use crate::object_store::memory::InMemory;
use crate::{admin::AdminBuilder, DbReaderMode, Settings};
use std::time::Instant;

const A: TenantId = [0; 32];
const B: TenantId = [255; 32];

async fn flush(db: &Db) -> Result<(), Error> {
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
}

#[tokio::test]
async fn boundaries_transactions_and_checkpoint() -> Result<(), Error> {
    let objects = Arc::new(InMemory::new());
    let db = Db::open("src", objects.clone()).await?;
    let a = db.tenant(A);
    let b = db.tenant(B);
    let mut batch = WriteBatch::new();
    for id in [A, B] {
        batch.tenant(id).put(b"", Bytes::from_static(b"metadata"));
        batch.tenant(id).put(b"k", Bytes::copy_from_slice(&id));
    }
    db.write(batch).await?;
    let txn = a.begin(IsolationLevel::SerializableSnapshot)?;
    txn.delete(b"")?;
    txn.put(b"z", Bytes::from_static(b"changed"))?;
    assert_eq!(txn.get(b"z").await?.unwrap(), b"changed".as_slice());
    assert_eq!(
        txn.scan(..).await?.next().await?.unwrap().key,
        b"k".as_slice()
    );
    txn.commit().await?;
    assert!(a.get(b"").await?.is_none());
    assert_eq!(b.get(b"").await?.unwrap(), b"metadata".as_slice());
    let mut rows = a.scan(b"k"..b"z").await?;
    assert_eq!(rows.next().await?.unwrap().key, b"k".as_slice());
    assert!(rows.next().await?.is_none());
    let txn = b.begin(IsolationLevel::Snapshot)?;
    txn.delete(b"k")?;
    txn.rollback();
    let cut = b.checkpoint(None).await?;
    b.delete(b"k").await?;
    flush(&db).await?;
    let reader = DbReader::builder("src", objects)
        .with_reader_mode(DbReaderMode::Checkpoint(cut.id))
        .build()
        .await?;
    assert!(reader.tenant(A).scan(..).await?.next().await?.is_none());
    let mut scan = reader.tenant(B).scan(..).await?;
    assert!(scan.next().await?.unwrap().key.is_empty());
    assert_eq!(scan.next().await?.unwrap().value, B.as_slice());
    assert!(scan.next().await?.is_none());
    assert!(b.get(b"k").await?.is_none());
    reader.close().await?;
    db.close().await
}

#[tokio::test]
async fn independent_pins_survive_flush_and_outlive_handles() -> Result<(), Error> {
    let db = Db::open("pins", Arc::new(InMemory::new())).await?;
    let a = db.tenant(A);
    let b = db.tenant(B);
    a.put(b"k", Bytes::from_static(b"a0")).await?;
    b.put(b"k", Bytes::from_static(b"b0")).await?;
    let first = a.snapshot()?;
    a.put(b"k", Bytes::from_static(b"a1")).await?;
    let second = a.snapshot()?;
    let first_b = b.snapshot()?;
    b.delete(b"k").await?;
    let global = db.snapshot()?;
    let t = db.begin(IsolationLevel::Snapshot)?;
    a.delete(b"k").await?;
    b.put(b"k", Bytes::from_static(b"b1")).await?;
    flush(&db).await?;
    assert!(a.get(b"k").await?.is_none());
    assert_eq!(first.get(b"k").await?.unwrap(), b"a0".as_slice());
    assert_eq!(second.get(b"k").await?.unwrap(), b"a1".as_slice());
    assert_eq!(first_b.get(b"k").await?.unwrap(), b"b0".as_slice());
    assert!(global.get(key(&B, b"k")).await?.is_none());
    assert!(t.get(key(&B, b"k")).await?.is_none());
    let seq = db.inner.snapshot_manager.min_active_seq();
    let mut scan = first.scan(..).await?;
    drop((first, second, first_b, global, t));
    assert_eq!(db.inner.snapshot_manager.min_active_seq(), seq);
    assert_eq!(scan.next().await?.unwrap().value, b"a0".as_slice());
    drop(scan);
    assert_eq!(db.inner.snapshot_manager.min_active_seq(), None);
    db.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_compaction_preserves_scoped_and_global_history(
) -> Result<(), Box<dyn std::error::Error>> {
    let objects = Arc::new(InMemory::new());
    let db = Db::builder("compact", objects.clone())
        .with_settings(Settings {
            compactor_options: Some(CompactorOptions {
                quiet_embedded: true,
                poll_interval: Duration::from_millis(50),
                ..Default::default()
            }),
            ..Default::default()
        })
        .build()
        .await?;
    let admin = AdminBuilder::new("compact", objects).build();
    let mut pins = Vec::new();
    let mut global = None;
    for round in 0..4 {
        let mut batch = WriteBatch::new();
        for n in 0..64 {
            batch
                .tenant([n; 32])
                .put(b"k", Bytes::from(vec![round; 4096]));
        }
        db.write(batch).await?;
        if round == 0 || round == 1 {
            pins.push(db.tenant([round; 32]).snapshot()?);
        }
        if round == 2 {
            global = Some(db.snapshot()?);
        }
        flush(&db).await?;
    }
    let start = Instant::now();
    loop {
        let manifest = admin.read_manifest(None).await?.unwrap();
        if manifest.l0().is_empty() && !manifest.compacted().is_empty() {
            let bytes: u64 = manifest
                .all_sst_views()
                .map(|v| v.sst.estimate_size())
                .sum();
            // Two global versions and three extra pages for the two earlier tenant pins.
            assert!(
                (128 * 4096..150 * 4096).contains(&bytes),
                "compacted bytes {bytes}"
            );
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "waiting for compaction"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for (i, pin) in pins.iter().enumerate() {
        assert_eq!(pin.get(b"k").await?.unwrap()[0], i as u8);
    }
    for n in 0..64 {
        assert_eq!(
            global
                .as_ref()
                .unwrap()
                .get(key(&[n; 32], b"k"))
                .await?
                .unwrap()[0],
            2
        );
        assert_eq!(db.tenant([n; 32]).get(b"k").await?.unwrap()[0], 3);
    }
    db.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_overwrites_keep_each_readers_cut() -> Result<(), Box<dyn std::error::Error>> {
    let db = Db::open("concurrent", Arc::new(InMemory::new())).await?;
    let mut tasks = tokio::task::JoinSet::new();
    let start = Arc::new(tokio::sync::Barrier::new(17));
    for i in 0..16 {
        let db = db.clone();
        let start = start.clone();
        tasks.spawn(async move {
            let tenant = db.tenant([i; 32]);
            let k = [i; 100];
            tenant.put(&k, Bytes::from(vec![i; 4096])).await?;
            let old = tenant.snapshot()?;
            start.wait().await;
            for r in 1..=16 {
                tenant.put(&k, Bytes::from(vec![i, r])).await?;
                assert_eq!(old.get(k).await?.unwrap().as_ref(), &[i; 4096]);
            }
            Ok::<_, Error>((i, old))
        });
    }
    start.wait().await;
    flush(&db).await?;
    let mut pins = Vec::new();
    while let Some(result) = tasks.join_next().await {
        pins.push(result??);
    }
    flush(&db).await?;
    for (i, old) in pins {
        assert_eq!(old.get([i; 100]).await?.unwrap().as_ref(), &[i; 4096]);
        assert_eq!(
            db.tenant([i; 32]).get([i; 100]).await?.unwrap().as_ref(),
            &[i, 16]
        );
    }
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_flush_retry_uses_the_original_pins_and_respects_global_transactions() -> Result<(), Error>
{
    let db = Db::open("retry", Arc::new(InMemory::new())).await?;
    db.tenant(A).put(b"k", Bytes::from_static(b"old")).await?;
    let old = db.tenant(A).snapshot()?;
    let seq_a = db.last_committed_seq();
    db.tenant(B)
        .put(b"k", Bytes::from_static(b"global"))
        .await?;
    let txn = db.begin(IsolationLevel::Snapshot)?;
    let seq_b = db.last_committed_seq();
    db.tenant(B).delete(b"k").await?;
    let frozen = db.inner.flush_retention(db.last_committed_seq());
    flush(&db).await?;
    assert_eq!(txn.get(key(&B, b"k")).await?.unwrap(), b"global".as_slice());
    drop((old, txn));
    let scopes = frozen.scopes.unwrap();
    let mut cursor = 0;
    assert_eq!(scopes.boundary(&A, &mut cursor), seq_a);
    assert_eq!(scopes.boundary(&B, &mut cursor), seq_b);
    assert!(db
        .inner
        .flush_retention(db.last_committed_seq())
        .scopes
        .is_none());
    db.close().await
}
