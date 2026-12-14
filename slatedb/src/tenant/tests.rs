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
        batch.tenant(id).put(b"", Bytes::from_static(b"metadata"))?;
        batch.tenant(id).put(b"k", Bytes::copy_from_slice(&id))?;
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
    let saved = reader.tenant(B).snapshot().await?;
    assert_eq!(
        saved.get_key_value(b"k").await?.unwrap().key,
        b"k".as_slice()
    );
    let mut scan = saved.scan(..).await?;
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
                .put(b"k", Bytes::from(vec![round; 4096]))?;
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

#[tokio::test]
async fn transactions_keep_only_their_range_until_the_last_scan_drops() -> Result<(), Error> {
    let db = Db::open("transactions", Arc::new(InMemory::new())).await?;
    let a = db.tenant(A);
    let b = db.tenant(B);
    a.put(b"k", Bytes::from_static(b"old")).await?;
    let reader = a.begin(IsolationLevel::SerializableSnapshot)?;
    let seq = reader.seq();
    let mut rows = reader.scan(..).await?;
    reader.rollback();
    let left = a.begin(IsolationLevel::Snapshot)?;
    let right = b.begin(IsolationLevel::Snapshot)?;
    let conflict = a.begin(IsolationLevel::Snapshot)?;
    left.put(b"k", Bytes::from_static(b"new"))?;
    right.put(b"k", Bytes::from_static(b"other"))?;
    conflict.delete(b"k")?;
    left.commit().await?;
    right.commit().await?;
    assert!(conflict.commit().await.is_err());
    let last = db.last_committed_seq();
    let scopes = db.inner.flush_retention(last).scopes.unwrap();
    let mut cursor = 0;
    assert_eq!(scopes.boundary(&A, &mut cursor), seq);
    assert_eq!(scopes.boundary(&B, &mut cursor), last);
    flush(&db).await?;
    assert_eq!(rows.next().await?.unwrap().value, b"old".as_slice());
    drop(rows);
    assert_eq!(db.inner.txn_manager.min_active_seq(), None);
    assert_eq!(a.get(b"k").await?.unwrap(), b"new".as_slice());
    assert_eq!(b.get(b"k").await?.unwrap(), b"other".as_slice());
    db.close().await
}

#[tokio::test]
async fn derived_snapshot_checks_bounds_and_keeps_its_scope() -> Result<(), Error> {
    let db = Db::open("derived", Arc::new(InMemory::new())).await?;
    let b = db.tenant(B);
    b.put(b"", Bytes::from_static(b"first")).await?;
    let base = b.snapshot()?;
    assert!(base.at_seq(base.seq() - 1).is_err());
    assert!(base.at_seq(base.seq() + 1).is_err());
    b.put_with_options(
        &[255; 80],
        Bytes::from_static(b"second"),
        &PutOptions::default(),
    )
    .await?;
    let seq = db.last_committed_seq();
    let pin = base.at_seq(seq)?;
    drop(base);
    b.delete(&[255; 80]).await?;
    flush(&db).await?;
    assert_eq!(pin.seq(), seq);
    assert_eq!(db.inner.snapshot_manager.min_active_seq(), Some(seq));
    assert!(pin.at_seq(seq - 1).is_err());
    assert_eq!(
        pin.get_key_value([255; 80]).await?.unwrap().key.as_ref(),
        &[255; 80]
    );
    assert_eq!(
        pin.get_with_options(b"", &ReadOptions::default())
            .await?
            .unwrap(),
        b"first".as_slice()
    );
    let mut rows = pin.scan_with_options(.., &ScanOptions::default()).await?;
    drop(pin);
    rows.seek([255; 80]).await?;
    assert_eq!(rows.next().await?.unwrap().value, b"second".as_slice());
    assert!(rows.next().await?.is_none());
    drop(rows);
    assert_eq!(db.inner.snapshot_manager.min_active_seq(), None);
    db.close().await
}

#[tokio::test]
async fn retry_after_reopen_returns_the_first_cut_and_never_shares_tokens_between_tenants(
) -> Result<(), Box<dyn std::error::Error>> {
    let objects = Arc::new(InMemory::new());
    let admin = AdminBuilder::new("retries", objects.clone()).build();
    let gated = Arc::new(crate::test_utils::GatedObjectStore::new(objects.clone()));
    let db = Db::open("retries", gated.clone()).await?;
    let a = db.tenant(A);
    let token = Uuid::new_v4();
    let id = a.checkpoint_id(token);
    for ttl in [
        Duration::ZERO,
        Duration::MAX,
        Duration::from_secs(u64::from(u32::MAX)),
    ] {
        assert!(a.checkpoint_with_token(token, Some(ttl)).await.is_err());
    }
    assert!(admin.list_checkpoints(None).await?.is_empty());
    a.put(b"k", Bytes::from_static(b"before")).await?;
    flush(&db).await?;
    // Both attempts pass the initial lookup. The manifest writer then runs both reservations
    // before either publication, so both attempts upload a view.
    let gate = &gated.put_opts_gate;
    gate.close();
    let first = gate.arrivals() + 1;
    let (left, right, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            a.checkpoint_with_token(token, None),
            a.checkpoint_with_token(token, None),
            async {
                gate.wait_for_arrivals(first).await;
                gate.release();
            }
        )
    })
    .await?;
    let (left, right) = (left?, right?);
    assert_eq!(left.id, id);
    assert_eq!(left.manifest_id, right.manifest_id);
    assert_eq!(admin.list_checkpoints(None).await?.len(), 1);
    let views = object_store::ObjectStore::list_with_delimiter(
        objects.as_ref(),
        Some(&"retries/prefix-views".into()),
    )
    .await?;
    assert_eq!(views.objects.len(), 2);
    a.put(b"k", Bytes::from_static(b"after")).await?;
    db.close().await?;
    let db = Db::open("retries", objects.clone()).await?;
    let retry = db
        .tenant(A)
        .checkpoint_with_token(token, Some(Duration::from_secs(60)))
        .await?;
    assert_eq!(retry.manifest_id, left.manifest_id);
    assert!(db
        .checkpoint_state(id)
        .await?
        .checkpoint()
        .expire_time
        .is_none());
    let independent = db.tenant(B).checkpoint_with_token(token, None).await?;
    assert_ne!(independent.id, id);
    assert_eq!(admin.list_checkpoints(None).await?.len(), 2);
    let old = DbReader::builder("retries", objects)
        .with_reader_mode(DbReaderMode::Checkpoint(id))
        .build()
        .await?;
    assert_eq!(
        old.tenant(A).get(b"k").await?.unwrap(),
        b"before".as_slice()
    );
    assert_eq!(db.tenant(A).get(b"k").await?.unwrap(), b"after".as_slice());
    old.close().await?;
    db.close().await?;
    Ok(())
}

#[test]
fn account_for_the_prefix_before_allocating() {
    let limit = u32::MAX as usize;
    assert!(check_size(32, limit - 32, limit).is_ok());
    assert!(check_size(32, limit - 31, 0).is_err());
    assert!(check_size(32, usize::MAX, 0).is_err());
}

#[tokio::test]
async fn reverse_range_and_expiry_keep_neighbor_values_private() -> Result<(), Error> {
    use crate::config::Ttl;
    let db = Db::open("reverse", Arc::new(InMemory::new())).await?;
    let mut neighbor = A;
    neighbor[31] = 1;
    let a = db.tenant(A);
    for suffix in [b"".as_slice(), b"key", &[255; 32], &[255; 33]] {
        for id in [A, neighbor, B] {
            db.tenant(id)
                .put(suffix, Bytes::copy_from_slice(&id))
                .await?;
        }
    }
    a.put_with_options(
        b"key",
        Bytes::from_static(b"expired"),
        &PutOptions {
            ttl: Ttl::ExpireAtMillis(0),
            ..Default::default()
        },
    )
    .await?;
    flush(&db).await?;
    assert!(a.get(b"key").await?.is_none());
    let options = ScanOptions::default().with_order(crate::IterationOrder::Descending);
    let mut rows = a.scan_with_options(.., &options).await?;
    for expected in [&[255; 33][..], &[255; 32], b""] {
        let row = rows.next().await?.unwrap();
        assert_eq!(row.key.as_ref(), expected);
        assert_eq!(row.value.as_ref(), A.as_slice());
    }
    assert!(rows.next().await?.is_none());
    assert_eq!(
        db.tenant(neighbor).get(b"key").await?.unwrap().as_ref(),
        &neighbor
    );
    db.close().await
}

#[tokio::test]
async fn exported_range_is_readable_without_a_source_checkpoint_or_a_neighbor_flush(
) -> Result<(), Box<dyn std::error::Error>> {
    use crate::object_store::ObjectStoreExt;
    let store = Arc::new(InMemory::new());
    let db = Db::open("source", store.clone()).await?;
    let b = db.tenant(B);
    let mut batch = WriteBatch::new();
    for id in [A, B] {
        for k in [0, 1, 2] {
            batch.tenant(id).put(&[k], Bytes::from(vec![k]))?;
        }
    }
    db.write(batch).await?;
    let floor = db.last_committed_seq();
    assert!(b.published_view([1]..[2], floor).is_err());
    flush(&db).await?;
    db.tenant(A).delete(&[1]).await?.await_durable().await?;
    let before = db.current_manifest_id();
    assert!(b.published_view([1]..[1], floor).is_err());
    assert!(b.published_view([1]..[2], db.last_committed_seq()).is_err());
    let view = b.published_view([1]..[2], floor)?;
    assert_eq!(db.current_manifest_id(), before);
    assert!(db.manifest().checkpoints().is_empty());
    let manifest = view.manifest();
    assert_eq!(
        manifest.next_wal_sst_id(),
        manifest.replay_after_wal_id() + 1
    );
    assert_eq!(manifest.last_l0_seq(), floor);
    assert_eq!(manifest.external_dbs().len(), 1);
    assert_eq!(manifest.external_dbs()[0].path, "source");
    assert_eq!(manifest.external_dbs()[0].final_checkpoint_id, None);
    store
        .put(
            &format!("export/manifest/{:020}.manifest", manifest.id()).into(),
            view.encode().into(),
        )
        .await?;
    let reader = DbReader::builder("export", store)
        .with_reader_mode(DbReaderMode::Checkpoint(view.checkpoint().id))
        .build()
        .await?;
    let mut rows = reader.scan(..).await?;
    assert_eq!(rows.next().await?.unwrap().key.as_ref(), &key(&B, &[1])[..]);
    assert!(rows.next().await?.is_none());
    reader.close().await?;
    db.close().await?;
    Ok(())
}
