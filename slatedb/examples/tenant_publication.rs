//! Compare the same writer with no snapshots, shared publication or a private delta.
//! Run one mode per process to measure peak RSS. The store keeps all objects in memory.
use bytes::Bytes;
use slatedb::{
    config::CompactorOptions,
    object_store::{memory::InMemory, ObjectStore},
    DbReaderMode, RawDb as Db, RawDbReader as DbReader, Settings, WriteBatch,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const A: [u8; 32] = [1; 32];
const B: [u8; 32] = [2; 32];
const PAGE: usize = 4096;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn open(store: Arc<InMemory>, load: bool) -> Result<Arc<Db>> {
    let interval = Duration::from_millis(
        std::env::var("PUBLICATION_POLL_MS").map_or(Ok(5), |s| s.parse::<u64>())?,
    );
    let mut compactor = CompactorOptions {
        quiet_embedded: std::env::var_os("PUBLICATION_POLL_ONLY").is_none(),
        poll_interval: interval,
        commit_compacted_interval: interval,
        max_concurrent_compactions: 1,
        ..Default::default()
    };
    if let Some(worker) = &mut compactor.worker {
        worker.compactions_poll_interval = interval;
        worker.max_concurrent_compactions = 1;
    }
    Ok(Arc::new(
        Db::builder("db", store)
            .with_settings(Settings {
                compression_codec: None,
                flush_interval: None,
                max_wal_flushes_before_l0_flush: 4096,
                manifest_poll_interval: if load {
                    interval
                } else {
                    Duration::from_secs(1)
                },
                compactor_options: load.then_some(compactor),
                garbage_collector_options: None,
                l0_sst_size_bytes: if load { 1 << 20 } else { 128 << 20 },
                max_unflushed_bytes: if load { 8 << 20 } else { 256 << 20 },
                l0_compaction_trigger: std::env::var("PUBLICATION_TRIGGER")
                    .ok()
                    .map(|v| v.parse())
                    .transpose()?,
                spill: std::env::var_os("PUBLICATION_SPILL_DIR")
                    .map(|dir| slatedb::SpillOptions::new(dir, 256 << 20)),
                l0_max_ssts: 8,
                l0_max_ssts_per_key: 8,
                ..Default::default()
            })
            .build()
            .await?,
    ))
}

async fn batch(db: &Db, id: [u8; 32], count: u32, byte: u8) -> Result<()> {
    let mut batch = WriteBatch::new();
    let bytes = Bytes::from(vec![byte; PAGE]);
    let mut t = batch.tenant(id);
    for key in 0..count {
        t.put(&key.to_be_bytes(), bytes.clone())?;
    }
    let handle = db.write(batch).await?;
    db.flush().await?;
    handle.await_durable().await?;
    Ok(())
}

async fn checkpoint(db: &Db, scoped: bool) -> Result<slatedb::CheckpointCreateResult> {
    Ok(if scoped {
        db.tenant(A).checkpoint(None).await?
    } else {
        db.create_prefix_checkpoint(&A, None).await?
    })
}

async fn inventory(store: &InMemory, dir: &str) -> Result<(usize, u64)> {
    let files = store
        .list_with_delimiter(Some(&format!("db/{dir}").into()))
        .await?
        .objects;
    Ok((files.len(), files.iter().map(|f| f.size).sum()))
}

async fn isolated(scoped: bool, pages: u32, neighbor: u32) -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = open(store.clone(), false).await?;
    batch(&db, A, pages, 17).await?;
    if neighbor > 0 {
        batch(&db, B, neighbor, 18).await?;
    }
    let start = Instant::now();
    let cp = checkpoint(&db, scoped).await?;
    let us = start.elapsed().as_micros();
    let (files, bytes) = inventory(&store, "compacted").await?;
    let reader = DbReader::builder("db", store)
        .with_reader_mode(DbReaderMode::Checkpoint(cp.id))
        .build()
        .await?;
    assert_eq!(
        reader
            .tenant(A)
            .get((pages - 1).to_be_bytes())
            .await?
            .unwrap()[0],
        17
    );
    assert!(reader.tenant(B).scan(..).await?.next().await?.is_none());
    let published = db.manifest().last_l0_seq();
    assert_eq!(published == 0, scoped);
    println!("isolated,{scoped},{pages},{neighbor},{us},{files},{bytes},{published}");
    reader.close().await?;
    db.close().await?;
    Ok(())
}

fn percentile(sorted: &[u128], percent: usize) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[(percent * sorted.len()).div_ceil(100) - 1]
}

async fn load(mode: &str) -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = open(store.clone(), true).await?;
    let (send, mut recv) = tokio::sync::mpsc::channel::<(u8, Instant)>(16);
    let writer = db.clone();
    let job = tokio::spawn(async move {
        let mut times = Vec::new();
        let mut depth = 0;
        let watch = writer.subscribe();
        let start = Instant::now();
        for i in 0..1024u32 {
            let now = Instant::now();
            batch(&writer, B, 16, i as u8).await.unwrap();
            times.push(now.elapsed().as_micros());
            depth = depth.max(watch.borrow().current_manifest.l0().len());
            if i % 64 == 31 {
                batch(&writer, A, 1, (i / 64) as u8).await.unwrap();
                send.send(((i / 64) as u8, Instant::now())).await.unwrap();
            }
        }
        (start.elapsed().as_micros(), times, depth)
    });
    let mut times = Vec::new();
    let mut cuts = Vec::new();
    while let Some((expected, start)) = recv.recv().await {
        if mode != "none" {
            let cp = checkpoint(&db, mode == "scoped").await?;
            times.push(start.elapsed().as_micros());
            cuts.push((cp.id, expected));
        }
    }
    let (elapsed, mut writes, depth) = job.await?;
    writes.sort_unstable();
    times.sort_unstable();
    let (logs, wal) = inventory(&store, "wal").await?;
    let (files, bytes) = inventory(&store, "compacted").await?;
    let runs = db.manifest().compacted().len();
    let stalls = writes.iter().filter(|&&us| us >= 1000).count();
    let snapshots = cuts.len();
    if let Some(stats) = db.spill_stats() {
        eprintln!("{stats:?}");
    }
    println!(
        "load,{mode},{elapsed},{},{},{},{},{},{},{logs},{wal},{files},{bytes},{depth},{runs},{stalls},{snapshots}",
        percentile(&writes, 50),
        percentile(&writes, 99),
        percentile(&writes, 100),
        percentile(&times, 50),
        percentile(&times, 99),
        percentile(&times, 100)
    );
    for (id, min) in cuts {
        let reader = DbReader::builder("db", store.clone())
            .with_reader_mode(DbReaderMode::Checkpoint(id))
            .build()
            .await?;
        assert!(reader.tenant(A).get(0u32.to_be_bytes()).await?.unwrap()[0] >= min);
        assert!(reader.tenant(B).scan(..).await?.next().await?.is_none());
        reader.close().await?;
    }
    db.close().await?;
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "isolated".into());
    match mode.as_str() {
        "none" | "shared" | "scoped" => load(&mode).await?,
        "isolated" => {
            let first = std::env::var_os("PUBLICATION_SCOPED_FIRST").is_some();
            for (pages, neighbor) in [(1, 0), (1, 256), (1, 4096), (256, 4096)] {
                for scoped in [first, !first] {
                    isolated(scoped, pages, neighbor).await?;
                }
            }
        }
        _ => return Err("choose none, shared, scoped or isolated".into()),
    }
    Ok(())
}
