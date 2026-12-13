//! Compare equivalent batches, snapshot lifetimes and physical layouts.
//! Run in release mode. The in-memory object store removes network and disk variance.
use bytes::Bytes;
use slatedb::{
    admin::AdminBuilder,
    config::{CompactorOptions, FlushOptions, FlushType},
    object_store::{memory::InMemory, ObjectStore},
    DbReaderMode, IsolationLevel, PrefixExtractor, PrefixTarget, RawDb as Db,
    RawDbReader as DbReader, Settings, WriteBatch,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Segments;
impl PrefixExtractor for Segments {
    fn name(&self) -> &str {
        "volumes"
    }
    fn prefix_len(&self, target: &PrefixTarget) -> Option<usize> {
        let (PrefixTarget::Point(k) | PrefixTarget::Prefix(k)) = target;
        (k.len() >= 32).then_some(32)
    }
}

fn id(i: usize) -> [u8; 32] {
    let mut bytes = [0; 32];
    bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
    bytes
}

fn raw_key(i: usize, k: u64) -> [u8; 40] {
    let mut key = [0; 40];
    key[..32].copy_from_slice(&id(i));
    key[32..].copy_from_slice(&k.to_be_bytes());
    key
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    Raw,
    Tenant,
    Shard,
    Segment,
    RawTxn,
    TenantTxn,
}
use Mode::*;

async fn run(
    mode: Mode,
    n: usize,
    size: usize,
    pins: usize,
    flushes: usize,
    idle: bool,
) -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut builder = Db::builder("db", store.clone()).with_settings(Settings {
        compression_codec: None,
        flush_interval: None,
        compactor_options: (flushes == 4).then_some(CompactorOptions {
            quiet_embedded: true,
            poll_interval: Duration::from_secs(1),
            ..Default::default()
        }),
        garbage_collector_options: None,
        l0_sst_size_bytes: 128 << 20,
        l0_max_sst_size: (mode == Shard).then_some(256 << 10),
        ..Default::default()
    });
    if mode == Segment {
        builder = builder.with_segment_extractor(Arc::new(Segments));
    }
    let db = builder.build().await?;
    let admin = AdminBuilder::new("db", store.clone()).build();
    let mut raw_txns = Vec::new();
    let mut tenant_txns = Vec::new();
    let raw = matches!(mode, Raw | RawTxn);
    let mut global = None;
    let mut local = Vec::new();
    let rounds = if flushes == 0 { 128 } else { 16 };
    let keys = if flushes == 0 { 1 } else { 4 };
    let mut write = Duration::ZERO;
    let mut publish = Duration::ZERO;
    let mut samples = Vec::new();
    let mut last = None;
    for r in 0..rounds {
        let value = Bytes::from(vec![r as u8; size]);
        let t = Instant::now();
        let mut batch = WriteBatch::new();
        for i in usize::from(idle && r > 0)..n {
            for k in 0..keys {
                if raw {
                    batch.put_bytes(Bytes::copy_from_slice(&raw_key(i, k)), value.clone());
                } else {
                    batch.tenant(id(i)).put(&k.to_be_bytes(), value.clone())?;
                }
            }
        }
        last = Some(db.write(batch).await?);
        let elapsed = t.elapsed();
        write += elapsed;
        samples.push(elapsed.as_nanos());
        if r == 0 && pins > 0 {
            for i in 0..pins {
                match mode {
                    RawTxn => raw_txns.push(db.begin(IsolationLevel::Snapshot)?),
                    TenantTxn => {
                        tenant_txns.push(db.tenant(id(i)).begin(IsolationLevel::Snapshot)?)
                    }
                    Raw if i == 0 => global = Some(db.snapshot()?),
                    Raw => (),
                    _ => local.push(db.tenant(id(i)).snapshot()?),
                }
            }
        }
        if flushes > 0 && (r + 1) % (rounds / flushes) == 0 {
            let start = Instant::now();
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            publish += start.elapsed();
        }
    }
    if flushes == 0 {
        db.flush().await?;
    }
    last.unwrap().await_durable().await?;
    let mut compact = Duration::ZERO;
    if flushes == 4 {
        db.wake_compactor();
        let start = Instant::now();
        loop {
            let m = admin.read_manifest(None).await?.unwrap();
            if m.l0().is_empty() && !m.compacted().is_empty() {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(20));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        compact = start.elapsed();
    }
    for i in 0..pins {
        let old = match mode {
            RawTxn => raw_txns[i].get(raw_key(i, 0)).await?,
            TenantTxn => tenant_txns[i].get(0u64.to_be_bytes()).await?,
            Raw => global.as_ref().unwrap().get(raw_key(i, 0)).await?,
            _ => local[i].get(0u64.to_be_bytes()).await?,
        };
        assert_eq!(old.unwrap().as_ref(), vec![0u8; size]);
    }
    let mut checksum = 0usize;
    let reads = if flushes == 0 { 32768 } else { n };
    let now = Instant::now();
    for j in 0..reads {
        let i = j.wrapping_mul(997) % n;
        let got = if raw {
            db.get(raw_key(i, 0)).await?
        } else {
            db.tenant(id(i)).get(0u64.to_be_bytes()).await?
        };
        checksum += got.unwrap()[0] as usize;
    }
    let read_ns = now.elapsed().as_nanos() / reads as u128;
    assert_eq!(checksum, (reads - usize::from(idle)) * (rounds - 1));
    let files = store
        .list_with_delimiter(Some(&"db/compacted".into()))
        .await?
        .objects;
    let m = admin.read_manifest(None).await?.unwrap();
    let sizes: std::collections::HashMap<_, _> = files
        .iter()
        .map(|o| (o.location.filename().unwrap(), o.size))
        .collect();
    let bytes = |manifest: &slatedb::VersionedManifest| -> u64 {
        manifest
            .all_sst_views()
            .map(|v| {
                let name = format!("{}.sst", v.sst.id.value());
                sizes[name.as_str()]
            })
            .sum()
    };
    let mut pinned = 0;
    let manifest_size = store
        .list_with_delimiter(Some(&"db/manifest".into()))
        .await?
        .objects
        .into_iter()
        .max_by_key(|o| o.location.clone())
        .unwrap()
        .size;
    let mut cut_us = 0;
    let mut open_us = 0;
    if flushes > 0 {
        let t = Instant::now();
        let cut = db.tenant(id(0)).checkpoint(None).await?;
        cut_us = t.elapsed().as_micros();
        pinned = bytes(&admin.read_manifest(Some(cut.manifest_id)).await?.unwrap());
        let start = Instant::now();
        let mut reader = DbReader::builder("db", store.clone())
            .with_reader_mode(DbReaderMode::Checkpoint(cut.id));
        if mode == Segment {
            reader = reader.with_segment_extractor(Arc::new(Segments));
        }
        let reader = reader.build().await?;
        assert_eq!(
            reader.tenant(id(0)).get(0u64.to_be_bytes()).await?.unwrap()[0] as usize,
            if idle { 0 } else { rounds - 1 }
        );
        open_us = start.elapsed().as_micros();
        assert!(reader.get(raw_key(1, 0)).await?.is_none());
        reader.close().await?;
        assert_eq!(
            files,
            store
                .list_with_delimiter(Some(&"db/compacted".into()))
                .await?
                .objects
        );
    }
    samples.sort_unstable();
    let updates = (rounds * n - usize::from(idle) * (rounds - 1)) * keys as usize;
    println!("{mode:?},{n},{size},{pins},{flushes},{},{},{read_ns},{},{},{},{},{pinned},{cut_us},{open_us},{manifest_size},{idle}",
        write.as_nanos()/updates as u128,samples[rounds*95/100]/1000,
        publish.as_micros(),compact.as_micros(),m.all_sst_views().count(),bytes(&m));
    drop((global, local, raw_txns, tenant_txns));
    db.close().await?;
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let repeat: usize = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "3".into())
        .parse()?;
    if std::env::args().nth(2).as_deref() == Some("attach") {
        println!("pages,copy,open_first_us,write_flush_us");
        for rep in 0..repeat {
            for pages in [16, 4096] {
                for copy in [rep % 2 == 0, rep % 2 != 0] {
                    attach(pages, copy).await?;
                }
            }
        }
        return Ok(());
    }
    println!("mode,tenants,value_bytes,pins,flushes,write_ns_key,p95_batch_us,read_ns,flush_us,wait_compact_us,files,live_bytes,cut_bytes,cut_us,open_first_us,manifest_bytes,idle");
    if std::env::args().nth(2).as_deref() == Some("transactions") {
        for rep in 0..repeat {
            for (n, size, pins, flushes) in [
                (128, 4096, 1, 1),
                (128, 4096, 16, 1),
                (128, 4096, 128, 1),
                (128, 4096, 1, 4),
                (1024, 128, 1, 1),
            ] {
                let mut modes = [RawTxn, TenantTxn];
                if rep % 2 != 0 {
                    modes.reverse();
                }
                for mode in modes {
                    run(mode, n, size, pins, flushes, false).await?;
                }
            }
        }
        return Ok(());
    }
    for rep in 0..repeat {
        let mut modes = [Raw, Tenant, Shard, Segment];
        modes.rotate_left((rep / 2) % 4);
        if rep % 2 != 0 {
            modes.reverse();
        }
        for (n, size, pins, flushes) in [
            (128, 128, 0, 0),
            (128, 4096, 0, 0),
            (128, 4096, 0, 1),
            (128, 4096, 1, 1),
            (1024, 128, 1, 1),
            (128, 4096, 16, 1),
            (128, 4096, 128, 1),
            (128, 4096, 1, 4),
        ] {
            for mode in modes {
                if matches!(mode, Raw | Tenant) || flushes == 1 && pins > 0 {
                    run(mode, n, size, pins, flushes, false).await?;
                    if (n, pins, flushes) == (128, 1, 1) {
                        run(mode, n, size, pins, flushes, true).await?;
                    }
                }
            }
        }
    }
    Ok(())
}

// Test only the cost of first use. The source stays pinned. Both cases own an empty
// destination range. This fixture has fixed pages, no deletes, and one source.
async fn attach(pages: u64, copy: bool) -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = |name| {
        Db::builder(name, store.clone())
            .with_settings(Settings {
                flush_interval: None,
                compactor_options: None,
                garbage_collector_options: None,
                compression_codec: None,
                ..Default::default()
            })
            .build()
    };
    let src = open("src").await?;
    let dest = open("dest").await?;
    let neighbor = Bytes::from_static(b"neighbor");
    dest.tenant(id(1)).put(b"k", neighbor.clone()).await?;
    dest.flush().await?;
    let mut batch = WriteBatch::new();
    for page in 0..pages {
        batch
            .tenant(id(0))
            .put(&page.to_be_bytes(), Bytes::from(vec![page as u8; 4096]))?;
    }
    src.write(batch).await?;
    let cut = src.tenant(id(0)).checkpoint(None).await?;
    src.close().await?;
    let start = Instant::now();
    let reader = DbReader::builder("src", store.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(cut.id))
        .build()
        .await?;
    let base = reader.tenant(id(0));
    let tenant = dest.tenant(id(0));
    assert!(tenant.scan(..).await?.next().await?.is_none());
    if copy {
        let mut scan = base.scan(..).await?;
        let mut batch = WriteBatch::new();
        let mut count = 0;
        while let Some(row) = scan.next().await? {
            batch.tenant(id(0)).put(&row.key, row.value)?;
            count += 1;
            if count % 128 == 0 {
                dest.write(std::mem::take(&mut batch)).await?;
            }
        }
        if !batch.is_empty() {
            dest.write(batch).await?;
        }
        assert_eq!(count, pages);
    } else {
        // Reserve one key outside the eight-byte page keys for the checkpoint reference.
        tenant
            .put(b"base", Bytes::copy_from_slice(cut.id.as_bytes()))
            .await?;
    }
    dest.flush().await?;
    let last = (pages - 1).to_be_bytes();
    let page = match tenant.get(last).await? {
        Some(value) => value,
        None if !copy => base.get(last).await?.unwrap(),
        None => panic!("missing copied page"),
    };
    assert_eq!(page[0], (pages - 1) as u8);
    let first_us = start.elapsed().as_micros();
    tenant.put(&last, Bytes::from(vec![0; 4096])).await?;
    dest.flush().await?;
    let write_us = start.elapsed().as_micros() - first_us;
    assert_eq!(tenant.get(last).await?.unwrap()[0], 0);
    assert_eq!(base.get(last).await?.unwrap()[0], (pages - 1) as u8);
    assert_eq!(dest.tenant(id(1)).get(b"k").await?.unwrap(), neighbor);
    println!("{pages},{copy},{first_us},{write_us}");
    reader.close().await?;
    dest.close().await?;
    Ok(())
}
