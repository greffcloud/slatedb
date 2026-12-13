//! Measure compaction with fixed flush boundaries and explicit run consolidation.

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    clippy::disallowed_macros
)]

#[path = "compaction_write_amp/store.rs"]
mod store;

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStore};
use slatedb::admin::Admin;
use slatedb::compactor::{
    CompactionScheduler, CompactionSchedulerSupplier, CompactionSpec, CompactorStateView, SourceId,
};
use slatedb::config::*;
use slatedb::{BlockCachePolicy, CacheTarget, CompactorBuilder, RawDb as Db, WriteBatch};
use store::{Metrics, Store};

const TENANTS: usize = 40;
const ROWS: usize = 2048;
const BASE: usize = TENANTS * ROWS;
const MIB: usize = 1 << 20;
const WORKLOADS: [&str; 6] = [
    "skewed_hot_prefix",
    "monotonic_append_with_tail_updates",
    "sparse_interior_overlap",
    "embedded_control_plane_churn",
    "uniform_random_full_overlap",
    "large_payload_full_overlap",
];

#[derive(Clone, Default)]
struct Scheduler(Arc<Mutex<Option<CompactionSpec>>>);

impl CompactionSchedulerSupplier for Scheduler {
    fn compaction_scheduler(
        &self,
        _: &CompactorOptions,
    ) -> Box<dyn CompactionScheduler + Send + Sync> {
        Box::new(self.clone())
    }
}

impl CompactionScheduler for Scheduler {
    fn propose(&self, state: &CompactorStateView) -> Vec<CompactionSpec> {
        let mut pending = self.0.lock().unwrap();
        let manifest = state.manifest();
        pending
            .take_if(|spec| {
                spec.sources().iter().all(|source| match source {
                    SourceId::SstView(id) => manifest.l0().iter().any(|view| view.id == *id),
                    SourceId::SortedRun(id) => manifest.compacted().iter().any(|sr| sr.id == *id),
                })
            })
            .into_iter()
            .collect()
    }
}

fn cpu_ticks() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<_> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}

async fn compact(db: &Db, store: &Store, scheduler: &Scheduler, runs: bool, metrics: &mut Metrics) {
    let manifest = db.manifest();
    let mut sources: Vec<_> = manifest
        .l0()
        .iter()
        .map(|v| SourceId::SstView(v.id))
        .collect();
    let dest = if runs {
        sources.extend(
            manifest
                .compacted()
                .iter()
                .map(|sr| SourceId::SortedRun(sr.id)),
        );
        assert!(!manifest.compacted().is_empty());
        0
    } else {
        assert!(!sources.is_empty());
        manifest.compacted().len() as u32
    };
    let expected_runs = if runs { 1 } else { dest as usize + 1 };
    let before = store.snapshot();
    let start = Instant::now();
    let cpu = cpu_ticks();
    *scheduler.0.lock().unwrap() = Some(CompactionSpec::new(sources, dest));
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let m = db.manifest();
            if m.l0().is_empty() && m.compacted().len() == expected_runs {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("compaction did not reach its manifest barrier");
    *metrics.entry("compaction_wall_ms".into()).or_default() += start.elapsed().as_millis() as u64;
    *metrics.entry("compaction_cpu_ticks".into()).or_default() += cpu_ticks() - cpu;
    let after = store.snapshot();
    for name in [
        "compactions_lists",
        "manifest_lists",
        "blob_gets",
        "blob_get_bytes",
        "blob_puts",
        "blob_put_bytes",
        "manifest_gets",
        "manifest_puts",
        "compactions_gets",
        "compactions_puts",
    ] {
        *metrics.entry(format!("job_{name}")).or_default() +=
            after.get(name).unwrap_or(&0) - before.get(name).unwrap_or(&0);
    }
    *metrics.entry("jobs".into()).or_default() += 1;
}

fn key(i: usize) -> Bytes {
    Bytes::from(format!("t{:04}/{:08}", i / ROWS, i % ROWS))
}

async fn flush(
    db: &Db,
    rows: &[usize],
    wave: u8,
    value_size: usize,
    model: &mut BTreeMap<usize, u8>,
) -> u64 {
    let mut batch = WriteBatch::new();
    let value = Bytes::from(vec![wave; value_size]);
    let mut bytes = 0;
    for &i in rows {
        let k = key(i);
        bytes += k.len() + value.len();
        batch.put(k, value.clone());
        model.insert(i, wave);
    }
    db.write(batch).await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    bytes as u64
}

async fn files(store: &Store, dir: &str) -> Vec<object_store::ObjectMeta> {
    store
        .inner
        .list(Some(&Path::from(format!("db/{dir}"))))
        .try_collect()
        .await
        .unwrap()
}

fn delta(metrics: &mut Metrics, store: &Store, before: Metrics, prefix: &str) {
    let after = store.snapshot();
    for (name, value) in &after {
        let count = value - before.get(name).unwrap_or(&0);
        if count > 0 {
            metrics.insert(format!("{prefix}_{name}"), count);
        }
    }
    if prefix == "idle_minute" {
        for name in [
            "compactions_lists",
            "manifest_lists",
            "manifest_gets",
            "manifest_puts",
            "compactions_gets",
            "compactions_puts",
        ] {
            metrics.entry(format!("{prefix}_{name}")).or_default();
        }
    }
}

async fn run(
    workload: &str,
    hz: u64,
    max_sst_size: usize,
    floor: usize,
) -> BTreeMap<String, String> {
    let store = Arc::new(Store::default());
    let scheduler = Scheduler::default();
    let large = workload == WORKLOADS[5];
    let value_size = if large { 32 * 1024 } else { 1024 };
    let options = CompactorOptions {
        quiet_embedded: true,
        poll_interval: Duration::from_millis(50),
        commit_compacted_interval: Duration::from_millis(50),
        checkpoint_lifetime: Duration::from_millis(250),
        worker: Some(CompactionWorkerOptions {
            compactions_poll_interval: Duration::from_millis(50),
            heartbeat_interval: Duration::from_millis(200),
            max_sst_size,
            min_spliced_sst_size: floor,
            max_spliced_sst_waste_ratio: 0.25,
            max_subcompactions: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let settings = Settings {
        wal_enabled: false,
        l0_sst_size_bytes: 32 * MIB,
        l0_max_sst_size: Some(8 * MIB),
        blob_min_value_size: large.then_some(16 * 1024),
        l0_max_ssts: 100,
        l0_max_ssts_per_key: 100,
        flush_interval: None,
        manifest_poll_interval: Duration::from_millis(50),
        garbage_collector_options: None,
        ..Default::default()
    };
    let db = Db::builder("db", store.clone())
        .with_seed(9182)
        .with_settings(settings)
        .with_block_cache_policy(
            BlockCachePolicy::default()
                .with_flush_targets(&[CacheTarget::Index, CacheTarget::Filters]),
        )
        .with_compactor_builder(
            CompactorBuilder::new("db", store.clone())
                .with_options(options)
                .with_scheduler_supplier(Arc::new(scheduler.clone())),
        )
        .build()
        .await
        .unwrap();
    let mut metrics = Metrics::new();
    let mut model = BTreeMap::new();
    let tenants = if large || workload == WORKLOADS[3] {
        2
    } else {
        TENANTS
    };
    let mut logical = 0;
    let initial: Vec<_> = (0..tenants)
        .flat_map(|t| (0..ROWS).map(move |r| r * tenants + t))
        .filter(|i| workload != WORKLOADS[0] || ![0, 19].contains(&(i / ROWS)) || i % 64 != 63)
        .collect();
    for rows in initial.chunks(32 * MIB / value_size) {
        logical += flush(&db, rows, 0, value_size, &mut model).await;
    }
    compact(&db, &store, &scheduler, false, &mut metrics).await;
    assert!(
        tenants == 2 || db.manifest().compacted()[0].sst_views().len() >= 64 * MIB / max_sst_size
    );
    let mut seed = 12345_u64;
    let mut high = BASE;
    for wave in 1..=3 {
        for chunk in 0..8 {
            let count = if workload == WORKLOADS[3] {
                8
            } else if large {
                16
            } else {
                512
            };
            let mut rows = Vec::new();
            for row in 0..count {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                let n = seed as usize;
                let i = match workload {
                    "skewed_hot_prefix" => [0, 19][chunk % 2] * ROWS + n % ROWS,
                    "monotonic_append_with_tail_updates" if row % 10 == 0 => {
                        high - 1 - n % (high / 16)
                    }
                    "monotonic_append_with_tail_updates" => {
                        high += 1;
                        high - 1
                    }
                    "sparse_interior_overlap" => chunk * 10 * 1024 + n % 768,
                    "embedded_control_plane_churn" => n % (2 * ROWS),
                    "uniform_random_full_overlap" | "large_payload_full_overlap" => {
                        n % (tenants * ROWS)
                    }
                    _ => unreachable!(),
                };
                rows.push(i);
            }
            logical += flush(&db, &rows, wave, value_size, &mut model).await;
        }
        if wave == 2 {
            compact(&db, &store, &scheduler, false, &mut metrics).await;
        }
        compact(&db, &store, &scheduler, true, &mut metrics).await;
    }
    metrics.extend(store.snapshot());
    metrics.insert("user_logical_bytes".into(), logical);
    let ticks = metrics.remove("compaction_cpu_ticks").unwrap();
    metrics.insert("compaction_cpu_ms".into(), ticks * 1000 / hz);
    let m = db.manifest();
    let views: Vec<_> = m.compacted().iter().flat_map(|sr| sr.sst_views()).collect();
    let ids: HashSet<_> = views.iter().map(|v| v.sst.id.value().to_string()).collect();
    metrics.insert("sorted_runs".into(), m.compacted().len() as u64);
    metrics.insert("l0_ssts".into(), m.l0().len() as u64);
    metrics.insert("sst_views".into(), views.len() as u64);
    metrics.insert("unique_ssts".into(), ids.len() as u64);
    metrics.insert(
        "manifest_final_bytes".into(),
        files(&store, "manifest")
            .await
            .iter()
            .filter(|m| m.location.extension() == Some("manifest"))
            .max_by_key(|m| &m.location)
            .unwrap()
            .size,
    );
    let packs = files(&store, "blobs").await;
    metrics.insert(
        "physical_blob_bytes_before_gc".into(),
        packs.iter().map(|m| m.size).sum(),
    );
    let physical = files(&store, "compacted").await;
    metrics.insert(
        "physical_bytes_before_gc".into(),
        physical.iter().map(|m| m.size).sum(),
    );
    metrics.insert(
        "live_sst_bytes".into(),
        physical
            .iter()
            .filter(|m| ids.contains(m.location.filename().unwrap().trim_end_matches(".sst")))
            .map(|m| m.size)
            .sum(),
    );
    if workload == WORKLOADS[3] {
        let before = store.snapshot();
        tokio::time::sleep(Duration::from_secs(60)).await;
        delta(&mut metrics, &store, before, "idle_minute");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let admin = Admin::builder("db", store.clone()).build();
    let mut gc = GarbageCollectorOptions::default();
    gc.compacted_options.as_mut().unwrap().min_age = Duration::ZERO;
    let gc_start = store.snapshot();
    admin.run_gc_once(gc).await.unwrap();
    delta(&mut metrics, &store, gc_start, "gc");
    metrics.insert(
        "physical_bytes_after_gc".into(),
        files(&store, "compacted")
            .await
            .iter()
            .map(|m| m.size)
            .sum(),
    );
    metrics.insert(
        "physical_blob_bytes_after_gc".into(),
        files(&store, "blobs").await.iter().map(|m| m.size).sum(),
    );
    let opts = ReadOptions::default().with_cache_blocks(false);
    for v in &views {
        db.get_with_options(v.sst.info.first_entry.as_ref().unwrap(), &opts)
            .await
            .unwrap();
    }
    let before = store.snapshot();
    let start = Instant::now();
    for n in 0..1000 {
        let mut i = n * 49999 % (tenants * ROWS);
        if !model.contains_key(&i) {
            i -= 1;
        }
        let hit = db.get_with_options(key(i), &opts).await.unwrap().unwrap();
        assert_eq!(hit.as_ref(), &vec![model[&i]; value_size]);
        let mut miss = key(i).to_vec();
        miss.push(0);
        assert!(db.get_with_options(miss, &opts).await.unwrap().is_none());
    }
    metrics.insert("point_us".into(), start.elapsed().as_micros() as u64);
    delta(&mut metrics, &store, before, "point");
    for short in [true, false] {
        let label = if short { "short_scan" } else { "wide_scan" };
        let start = Instant::now();
        let before = store.snapshot();
        for t in 0..if short { tenants } else { 1 } {
            let lo = t * ROWS;
            let end = if short {
                lo + 16
            } else {
                *model.last_key_value().unwrap().0 + 1
            };
            let mut scan = db.scan(key(lo)..key(end)).await.unwrap();
            for (i, w) in model.range(lo..end) {
                let pair = scan.next().await.unwrap().unwrap();
                assert_eq!(pair.key, key(*i));
                assert_eq!(pair.value.as_ref(), &vec![*w; value_size]);
            }
            assert!(scan.next().await.unwrap().is_none());
        }
        metrics.insert(format!("{label}_us"), start.elapsed().as_micros() as u64);
        delta(&mut metrics, &store, before, label);
    }
    db.close().await.unwrap();
    let l0 = metrics["main_sst_put_bytes"];
    let comp = metrics
        .get("compaction_sst_put_bytes")
        .copied()
        .unwrap_or(0);
    for name in [
        "compactions_gets",
        "compactions_puts",
        "wal_put_bytes",
        "wal_gets",
    ] {
        metrics.entry(name.into()).or_default();
    }
    let blob_put = metrics.get("blob_put_bytes").copied().unwrap_or(0);
    let mut report: BTreeMap<_, _> = metrics
        .into_iter()
        .map(|(k, v)| (k, v.to_string()))
        .collect();
    report.insert(
        "total_write_amp".into(),
        format!("{:.6}", (l0 + comp + blob_put) as f64 / logical as f64),
    );
    report.insert(
        "total_sst_write_amp".into(),
        format!("{:.6}", (l0 + comp) as f64 / logical as f64),
    );
    report.insert(
        "compaction_only_write_amp".into(),
        format!("{:.6}", comp as f64 / l0 as f64),
    );
    for name in [
        "manifest_gets",
        "manifest_puts",
        "compactions_gets",
        "compactions_puts",
    ] {
        let total: f64 = report[&format!("job_{name}")].parse().unwrap();
        let jobs: f64 = report["jobs"].parse().unwrap();
        report.insert(format!("{name}_per_job"), format!("{:.2}", total / jobs));
    }
    report.insert("l0_sst_put_bytes".into(), l0.to_string());
    report.insert("l0_sst_puts".into(), report["main_sst_puts"].clone());
    report
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
    let hz = std::process::Command::new("getconf")
        .arg("CLK_TCK")
        .output()
        .unwrap();
    let hz = std::str::from_utf8(&hz.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    if std::env::args().nth(1).as_deref() == Some("--sweep") {
        let metrics = [
            "total_sst_write_amp",
            "compaction_sst_puts",
            "sst_views",
            "manifest_final_bytes",
            "point_main_sst_gets",
            "wide_scan_main_sst_gets",
        ];
        println!(
            "workload,l0_target_bytes,max_sst_size,min_spliced_sst_size,{}",
            metrics.join(",")
        );
        for name in [WORKLOADS[0], WORKLOADS[2]] {
            for divisor in [1, 2, 4, 8] {
                let max = 32 * MIB / divisor;
                for floor in [max / 2, max / 4] {
                    eprintln!("{name} max={max} floor={floor}");
                    let run = run(name, hz, max, floor).await;
                    let fields = metrics.map(|key| run[key].as_str()).join(",");
                    println!("{name},{},{max},{floor},{fields}", 32 * MIB);
                }
            }
        }
        return;
    }
    println!("workload,metric,value");
    for name in WORKLOADS {
        if std::env::args().nth(1).is_some_and(|arg| arg != name) {
            continue;
        }
        eprintln!("{name}");
        for (metric, value) in run(name, hz, 8 * MIB, 2 * MIB).await {
            println!("{name},{metric},{value}");
        }
    }
}
