//! Measure sustained writes with the real size-tiered scheduler.
//! See docs/compaction-pressure.md for the workload and counters.
#[path = "compaction_write_amp/store.rs"]
mod store;

use bytes::Bytes;
use slatedb::compactor::{
    CompactionScheduler, CompactionSchedulerSupplier, CompactionSpec, CompactorStateView,
    SizeTieredCompactionSchedulerSupplier,
};
use slatedb::config::{CompactorOptions, FlushOptions, FlushType};
use slatedb::{CompactorBuilder, RawDb as Db, Settings, WriteBatch};
use slatedb_common::metrics::{DefaultMetricsRecorder, MetricValue};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use store::{Metrics, Store};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MIB: usize = 1 << 20;
const PAGE: usize = 4096;
const PAGES: usize = 16;
const TENANTS: usize = 64;
const BATCHES_PER_MIB: usize = MIB / (PAGES * PAGE);

#[derive(Default, Clone)]
struct Samples(Arc<Mutex<Progress>>);

#[derive(Default)]
struct Progress {
    idle_through: u64,
    l0_jobs: u64,
    l0_inputs: u64,
    run_jobs: u64,
}

struct Measured {
    inner: Box<dyn CompactionScheduler>,
    samples: Samples,
}

impl CompactionSchedulerSupplier for Samples {
    fn compaction_scheduler(
        &self,
        options: &CompactorOptions,
    ) -> Box<dyn CompactionScheduler + Send + Sync> {
        Box::new(Measured {
            inner: SizeTieredCompactionSchedulerSupplier.compaction_scheduler(options),
            samples: self.clone(),
        })
    }
}

impl CompactionScheduler for Measured {
    fn propose(&self, state: &CompactorStateView) -> Vec<CompactionSpec> {
        let jobs = self.inner.propose(state);
        let mut s = self.samples.0.lock().unwrap();
        if jobs.is_empty()
            && !state
                .compactions()
                .is_some_and(|c| c.recent_compactions().any(|j| j.active()))
        {
            s.idle_through = state.manifest().last_l0_seq();
        }
        for job in &jobs {
            if job.has_l0_sources() {
                s.l0_jobs += 1;
                s.l0_inputs += job.sources().len() as u64;
            } else {
                s.run_jobs += 1;
            }
        }
        jobs
    }

    fn validate(
        &self,
        state: &CompactorStateView,
        spec: &CompactionSpec,
    ) -> std::result::Result<(), slatedb::Error> {
        self.inner.validate(state, spec)
    }
}

// A fixed sleep can leave older work unpaid. Wait for a scheduler pass with
// no active or proposed jobs after all phase writes reach the manifest.
async fn settle(db: &Db, samples: &Samples) -> Result<()> {
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    let through = db.last_committed_seq();
    while samples.0.lock().unwrap().idle_through < through {
        assert!(db.wake_compactor());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    db.refresh_manifest().await?;
    Ok(())
}

fn snapshot(
    db: &Db,
    store: &Store,
    samples: &Samples,
    recorder: &DefaultMetricsRecorder,
) -> Metrics {
    let mut m = store.snapshot();
    if let Some(stats) = db.spill_stats() {
        assert_eq!(stats.pending, 0);
        m.insert("spill_attempts".into(), stats.attempts);
        m.insert("spill_tables".into(), stats.tables);
        m.insert("spill_bytes".into(), stats.bytes);
        m.insert("spill_failures".into(), stats.failures);
    }
    // A successful upload can cancel an in-progress spill. Count writes even
    // when the local file never replaces the frozen table.
    if let Ok(io) = std::fs::read_to_string("/proc/self/io") {
        for line in io.lines() {
            if let Some((name @ ("wchar" | "write_bytes" | "cancelled_write_bytes"), n)) =
                line.split_once(": ")
            {
                m.insert(format!("process_{name}"), n.parse().unwrap());
            }
        }
    }
    let metrics = recorder.snapshot();
    for key in [
        slatedb::db_stats::BACKPRESSURE_COUNT,
        slatedb::db_stats::L0_STALL_COUNT,
    ] {
        let counts = metrics.by_name(key);
        assert!(!counts.is_empty(), "missing {key}");
        let total = counts
            .iter()
            .map(|c| match c.value {
                MetricValue::Counter(n) => n,
                _ => unreachable!(),
            })
            .sum();
        m.insert(key.into(), total);
    }
    let s = samples.0.lock().unwrap();
    m.insert("l0_jobs".into(), s.l0_jobs);
    m.insert("l0_inputs".into(), s.l0_inputs);
    m.insert("run_jobs".into(), s.run_jobs);
    m
}

fn param<T: std::str::FromStr>(name: &str, fallback: T) -> Result<T> {
    match std::env::var(name) {
        Ok(v) => Ok(v.parse().map_err(|_| format!("invalid {name}"))?),
        Err(std::env::VarError::NotPresent) => Ok(fallback),
        Err(e) => Err(e.into()),
    }
}

async fn verify(db: &Db, model: BTreeMap<(usize, u64), usize>) -> Result<()> {
    let mut it = db.scan(..).await?;
    for ((tenant, base), batch) in model {
        let word = (batch as u64).to_be_bytes();
        for page in base..base + PAGES as u64 {
            let row = it.next().await?.expect("missing page");
            assert_eq!(&row.key[..32], &[tenant as u8; 32]);
            assert_eq!(&row.key[32..], &page.to_be_bytes());
            assert_eq!(row.value.len(), PAGE);
            assert!(row.value.as_chunks::<8>().0.iter().all(|v| *v == word));
        }
    }
    assert!(it.next().await?.is_none());
    Ok(())
}

async fn run() -> Result<()> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "cycle".into());
    let warm_mode = param("WARM_MODE", mode.clone())?;
    let cap = param("CAP", 20usize)?;
    let adaptive = param("ADAPTIVE", false)?;
    let trigger = param("TRIGGER", 12usize)?;
    let min = param("MIN_IN", 4usize)?;
    let max = param("FAN_IN", 8usize)?;
    let poll = param("POLL_MS", 1000u64)?;
    let warm = param("WARM_MIB", 64usize)?;
    let size = param("WRITE_MIB", 256usize)?;
    let workers = param("WORKERS", 2usize)?;
    let buffer = param("BUFFER_MIB", 8usize)?;
    let target = param("L0_MIB", 1usize)?;
    let out = param("OUTPUT_KIB", 512usize)?;
    let fetch = param("FETCH_TASKS", 4usize)?;
    let interval = Duration::from_millis(poll);
    if min < 2
        || min > max
        || cap < min
        || poll == 0
        || workers == 0
        || fetch == 0
        || target == 0
        || buffer <= target
        || out == 0
        || warm == 0
        || size == 0
    {
        return Err("use positive sizes, BUFFER_MIB > L0_MIB and 2 <= MIN_IN <= FAN_IN,CAP".into());
    }
    let mut options = CompactorOptions {
        quiet_embedded: true,
        poll_interval: interval,
        max_concurrent_compactions: workers,
        ..Default::default()
    };
    options
        .scheduler_options
        .insert("max_compaction_sources".into(), max.to_string());
    options
        .scheduler_options
        .insert("min_compaction_sources".into(), min.to_string());
    let worker = options.worker.as_mut().unwrap();
    worker.compactions_poll_interval = interval;
    worker.max_concurrent_compactions = workers;
    worker.max_subcompactions = workers;
    worker.max_fetch_tasks = fetch;
    worker.max_sst_size = out * 1024;
    worker.min_spliced_sst_size = out * 256;
    let samples = Samples::default();
    let store = Arc::new(Store::default());
    let spill = std::env::var_os("SPILL_DIR").map(|dir| slatedb::SpillOptions::new(dir, 4 << 30));
    let spill_enabled = spill.is_some();
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let db = Db::builder("db", store.clone())
        .with_metrics_recorder(recorder.clone())
        .with_seed(34925)
        .with_adaptive_memtable_freeze(adaptive)
        .with_settings(Settings {
            spill,
            compression_codec: None,
            flush_interval: None,
            manifest_poll_interval: interval,
            garbage_collector_options: None,
            l0_sst_size_bytes: target * MIB,
            max_unflushed_bytes: buffer * MIB,
            l0_compaction_trigger: (trigger > 0).then_some(trigger),
            l0_max_ssts: cap,
            l0_max_ssts_per_key: cap,
            l0_flush_parallelism: workers,
            ..Default::default()
        })
        .with_compactor_builder(
            CompactorBuilder::new("db", store.clone())
                .with_options(options)
                .with_scheduler_supplier(Arc::new(samples.clone())),
        )
        .build()
        .await?;
    let mut model = BTreeMap::new();
    let mut counts = [0usize; TENANTS];
    let mut latencies = Vec::with_capacity(size * BATCHES_PER_MIB);
    let mut baseline = Metrics::new();
    let mut start = Instant::now();
    for i in 0..(warm + size) * BATCHES_PER_MIB {
        if i == warm * BATCHES_PER_MIB {
            settle(&db, &samples).await?;
            baseline = snapshot(&db, &store, &samples, &recorder);
            start = Instant::now();
        }
        let pattern = if i < warm * BATCHES_PER_MIB {
            &warm_mode
        } else {
            &mode
        };
        let tenant = match pattern.as_str() {
            "repeat" => 0,
            "skew" if i % 8 != 0 => 0,
            "skew" => 1 + i / 8 % (TENANTS - 1),
            "cycle" | "append" | "hot" => i % TENANTS,
            _ => return Err("choose repeat, hot, cycle, skew or append".into()),
        };
        let seq = counts[tenant];
        counts[tenant] += 1;
        let slot = match pattern.as_str() {
            "repeat" | "hot" => 0,
            "append" => seq,
            "skew" if tenant == 0 => seq % 8,
            _ => seq % 16,
        };
        let base = (slot * PAGES) as u64;
        let value = Bytes::from((i as u64).to_be_bytes().repeat(PAGE / 8));
        model.insert((tenant, base), i);
        let now = Instant::now();
        let mut batch = WriteBatch::new();
        let mut scoped = batch.tenant([tenant as u8; 32]);
        for j in 0..PAGES {
            scoped.put(&(base + j as u64).to_be_bytes(), value.clone())?;
        }
        let handle = db.write(batch).await?;
        db.flush().await?;
        handle.await_durable().await?;
        if i >= warm * BATCHES_PER_MIB {
            latencies.push(now.elapsed().as_micros() as u64);
        }
    }
    let elapsed = start.elapsed().as_millis();
    let before_drain = store.snapshot();
    let jobs_before_drain = {
        let s = samples.0.lock().unwrap();
        s.l0_jobs + s.run_jobs
    };
    let tail = Instant::now();
    settle(&db, &samples).await?;
    let drain = tail.elapsed().as_millis();
    let after = snapshot(&db, &store, &samples, &recorder);
    let delta = |key: &str| {
        after.get(key).copied().unwrap_or_default() - baseline.get(key).copied().unwrap_or_default()
    };
    assert_eq!(delta("untagged_sst_put_bytes"), 0, "{after:?}");
    let manifest = db.manifest();
    let live = manifest.l0().iter().map(|s| s.estimate_size()).sum::<u64>()
        + manifest
            .compacted()
            .iter()
            .map(|r| r.estimate_size())
            .sum::<u64>();
    let runs = manifest.compacted().len();
    let depth = manifest.l0().len();
    verify(&db, model).await?;
    db.close().await?;
    latencies.sort_unstable();
    let p = |q: usize| latencies[(latencies.len() * q).div_ceil(100) - 1];
    let l0 = delta("main_sst_put_bytes");
    let compact = delta("compaction_sst_put_bytes");
    assert!(l0 > 0, "{after:?}");
    assert_eq!(delta("wal_puts"), (size * BATCHES_PER_MIB) as u64);
    let prior_compaction_bytes =
        |m: &Metrics| m.get("compaction_sst_put_bytes").copied().unwrap_or(0);
    let mut result = serde_json::json!({
        "mode": mode,
        "warm_mode": warm_mode,
        "adaptive": adaptive,
        "trigger": trigger,
        "spill": spill_enabled,
        "cap": cap,
        "min_in": min,
        "fan_in": max,
        "poll_ms": poll,
        "workers": workers,
        "fetch_tasks": fetch,
        "mib": size,
        "warm_mib": warm,
        "l0_mib": target,
        "output_kib": out,
        "buffer_mib": buffer,
        "elapsed_ms": elapsed,
        "drain_ms": drain,
        "proposals_before_drain": jobs_before_drain - baseline["l0_jobs"] - baseline["run_jobs"],
        "compaction_put_bytes_before_drain": prior_compaction_bytes(&before_drain)
            - prior_compaction_bytes(&baseline),
        "max_us": p(100),
        "p50_us": p(50),
        "p99_us": p(99),
        "stalls": delta(slatedb::db_stats::BACKPRESSURE_COUNT),
        "l0_stalls": delta(slatedb::db_stats::L0_STALL_COUNT),
        "over_1ms": latencies.iter().filter(|t| **t >= 1000).count(),
        "depth": depth,
        "runs": runs,
        "live": live,
        "wa": (l0 + compact) as f64 / (size * MIB) as f64,
    });
    for key in [
        "l0_jobs",
        "l0_inputs",
        "run_jobs",
        "spill_attempts",
        "spill_tables",
        "spill_bytes",
        "spill_failures",
        "wal_put_bytes",
        "wal_puts",
        "compaction_sst_get_bytes",
        "compaction_sst_gets",
        "compaction_sst_puts",
        "compaction_sst_parts",
        "compaction_sst_multipart_completes",
        "compaction_sst_multipart",
        "compaction_sst_multipart_aborts",
        "main_sst_multipart",
        "main_sst_parts",
        "main_sst_multipart_completes",
        "main_sst_multipart_aborts",
        "compaction_sst_put_bytes",
        "main_sst_puts",
        "main_sst_put_bytes",
        "manifest_puts",
        "manifest_put_bytes",
    ] {
        result[key] = delta(key).into();
    }
    for key in [
        "process_wchar",
        "process_write_bytes",
        "process_cancelled_write_bytes",
    ] {
        if after.contains_key(key) && baseline.contains_key(key) {
            result[key] = delta(key).into();
        }
    }
    println!("{result}");
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), run()).await?
}
