//! Delay object uploads while a second tenant commits a single page.
//! The two tenants share a writer. Its WAL stays available throughout the delay.
use bytes::Bytes;
use slatedb::{
    object_store::{memory::InMemory, throttle::ThrottledStore},
    RawDb as Db, Settings, WriteBatch,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const A: [u8; 32] = [1; 32];
const B: [u8; 32] = [2; 32];
async fn write(db: &Db, tenant: [u8; 32], n: u32, byte: u8, offset: u32) -> Result<()> {
    let mut b = WriteBatch::new();
    let page = Bytes::from(vec![byte; 4096]);
    for j in offset..offset + n {
        b.tenant(tenant).put(&j.to_be_bytes(), page.clone())?;
    }
    let h = db.write(b).await?;
    db.flush().await?;
    h.await_durable().await?;
    Ok(())
}
async fn run(delay: u64, cap: usize, batches: u8) -> Result<()> {
    let objects = Arc::new(ThrottledStore::new(InMemory::new(), Default::default()));
    let wal = Arc::new(InMemory::new());
    let spill = std::env::var_os("PUBLICATION_SPILL_DIR")
        .map(|dir| slatedb::SpillOptions::new(dir, 256 << 20));
    let adaptive = std::env::var("ADAPTIVE")
        .unwrap_or_else(|_| "false".into())
        .parse()?;
    let l0_mib: usize = std::env::var("L0_MIB")
        .unwrap_or_else(|_| "32".into())
        .parse()?;
    if !(1..96).contains(&l0_mib) {
        return Err("use 1 <= L0_MIB < 96".into());
    }
    let db = Db::builder("db", objects.clone())
        .with_adaptive_memtable_freeze(adaptive)
        .with_wal_object_store(wal)
        .with_settings(Settings {
            spill,
            compression_codec: None,
            flush_interval: None,
            compactor_options: None,
            garbage_collector_options: None,
            l0_sst_size_bytes: l0_mib << 20,
            l0_flush_parallelism: 2,
            l0_max_ssts: cap,
            l0_max_ssts_per_key: cap,
            max_unflushed_bytes: 96 << 20,
            ..Default::default()
        })
        .build()
        .await?;
    objects.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_millis(delay));
    let distinct = std::env::var_os("DISTINCT_PAGES").is_some();
    let t = Instant::now();
    // At 94 MiB of user data the encoded entries hit the 96 MiB memory
    // budget. Submit B at the same durable sequence in every run.
    for i in 0..batches {
        write(
            &db,
            A,
            256,
            i,
            if distinct { u32::from(i) * 256 } else { 0 },
        )
        .await?;
    }
    let elapsed = t.elapsed().as_millis();
    let depth = db.manifest().l0().len();
    let durable = db.subscribe().borrow().durable_seq;
    let b = Instant::now();
    let attempt = write(&db, B, 1, 123, 0);
    tokio::pin!(attempt);
    let mut waiting = false;

    tokio::select! {
        result=&mut attempt=>{result?;},
        _=tokio::time::sleep(Duration::from_millis(120))=>{
            waiting=true;

        },
    }
    objects.config_mut(|cfg| cfg.wait_put_per_call = Duration::ZERO);
    if waiting {
        tokio::time::timeout(Duration::from_secs(6), &mut attempt).await??;
    }
    let wait = b.elapsed().as_micros();
    assert!(db.subscribe().borrow().durable_seq > durable);
    assert_eq!(db.tenant(B).get(0u32.to_be_bytes()).await?.unwrap()[0], 123);
    assert_eq!(
        db.tenant(A)
            .get(
                (if distinct {
                    u32::from(batches - 1) * 256
                } else {
                    0
                })
                .to_be_bytes()
            )
            .await?
            .unwrap()[0],
        batches - 1
    );
    let stats = db.spill_stats();
    tokio::time::timeout(
        Duration::from_secs(15),
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        }),
    )
    .await??;
    assert_eq!(db.spill_stats().unwrap_or_default().pending, 0);
    println!("delay={delay} cap={cap} A_goal_MiB={batches} distinct={distinct} A_ready={durable} fill_ms={elapsed} l0={depth} B_wait_us={wait} blocked={waiting} spill={stats:?} adaptive={adaptive} l0_mib={l0_mib}");
    db.close().await?;
    Ok(())
}
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let delay = std::env::args().nth(1).map_or(Ok(900), |s| s.parse())?;
    run(delay, 20, 94).await?;
    Ok(())
}
