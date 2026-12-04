//! Measures scans with fixed and automatic read-ahead (`ScanOptions::max_read_ahead_bytes`).
//!
//! The store is the local filesystem behind a wrapper that waits a fixed time before every
//! request and counts requests and bytes. Each shape runs once on a newly opened database, with
//! a cold block cache and cold SST metadata. Output is CSV, one row per shape.
//!
//! ```text
//! cargo build -p slatedb --profile bench --features lz4 --example scan_read_ahead
//! B=target/release/examples/scan_read_ahead
//! $B setup --dir D --layout l0     # L0 SSTs only
//! $B setup --dir D --layout run    # one sorted run of several SSTs
//! $B measure --dir D --mode auto --latency-ms 25 --label after --out after.csv
//! $B measure --dir D --mode fixed --latency-ms 25 --label fixed --out fixed.csv
//! ```
//!
//! `--only a,b` runs only the named shapes. To measure a SlateDB without automatic read-ahead,
//! build this file there with `RUSTFLAGS="--cfg slatedb_before_read_ahead"`; it then has only
//! `--mode fixed`.
//!
//! `measure` opens the database as its writer, so it fences any other writer of the same
//! directory. Give each binary its own copy of the data (`cp -cR D D-before` on APFS), and do not
//! run two of them on one copy at the same time.

#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use slatedb::config::{
    CompactionWorkerOptions, CompactorOptions, CompressionCodec, FlushOptions, FlushType,
    ScanOptions, Settings, SizeTieredCompactionSchedulerOptions,
};
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use slatedb::size_tiered_compaction::SizeTieredCompactionSchedulerSupplier;
use slatedb::{CompactorBuilder, Db, IterationOrder, WriteBatch};

/// The trees: a one-byte prefix and a row count. A row is an 11-byte key and a 200-byte value
/// of which half compresses, so the trees hold about 1, 10 and 100 MiB.
const TREES: [(&str, u8, usize); 3] = [
    ("1m", b'a', 5_000),
    ("10m", b'b', 50_000),
    ("100m", b'c', 500_000),
];

fn row_key(prefix: u8, i: usize) -> Bytes {
    Bytes::from(format!("{}{:010}", prefix as char, i))
}

fn row_value(i: usize) -> Bytes {
    let mut value = Vec::with_capacity(200);
    let mut x = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for _ in 0..100 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        value.push(x as u8);
    }
    value.extend(std::iter::repeat_n(b'v', 100));
    Bytes::from(value)
}

/// Counts of the requests a [`LatencyStore`] served.
#[derive(Debug, Default)]
struct Counts {
    range_gets: AtomicU64,
    gets: AtomicU64,
    heads: AtomicU64,
    lists: AtomicU64,
    writes: AtomicU64,
    bytes: AtomicU64,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
}

/// The local filesystem, with `latency` before each request.
#[derive(Debug)]
struct LatencyStore {
    inner: LocalFileSystem,
    latency_us: AtomicU64,
    counts: Arc<Counts>,
}

impl fmt::Display for LatencyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LatencyStore({})", self.inner)
    }
}

impl LatencyStore {
    fn latency(&self) -> Duration {
        Duration::from_micros(self.latency_us.load(Ordering::Relaxed))
    }

    async fn wait(&self) {
        let latency = self.latency();
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }
    }

    fn reset(&self) {
        let c = &self.counts;
        for counter in [
            &c.range_gets,
            &c.gets,
            &c.heads,
            &c.lists,
            &c.writes,
            &c.bytes,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        c.peak_in_flight.store(0, Ordering::Relaxed);
    }
}

#[async_trait::async_trait]
impl ObjectStore for LatencyStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        let c = &self.counts;
        let counter = match (options.head, options.range.is_some()) {
            (true, _) => &c.heads,
            (false, true) => &c.range_gets,
            (false, false) => &c.gets,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        let in_flight = c.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        c.peak_in_flight.fetch_max(in_flight, Ordering::Relaxed);
        self.wait().await;
        let result = self.inner.get_opts(location, options).await;
        c.in_flight.fetch_sub(1, Ordering::Relaxed);
        if let Ok(result) = &result {
            c.bytes
                .fetch_add(result.range.end - result.range.start, Ordering::Relaxed);
        }
        result
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.counts.writes.fetch_add(1, Ordering::Relaxed);
        self.wait().await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.counts.writes.fetch_add(1, Ordering::Relaxed);
        self.wait().await;
        self.inner.put_multipart_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.counts.writes.fetch_add(1, Ordering::Relaxed);
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.counts.lists.fetch_add(1, Ordering::Relaxed);
        let latency = self.latency();
        futures::stream::once(tokio::time::sleep(latency))
            .filter_map(|_| async { None })
            .chain(self.inner.list(prefix))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.counts.lists.fetch_add(1, Ordering::Relaxed);
        self.wait().await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.counts.writes.fetch_add(1, Ordering::Relaxed);
        self.wait().await;
        self.inner.copy_opts(from, to, options).await
    }
}

struct Args {
    command: String,
    dir: PathBuf,
    layout: String,
    mode: String,
    latency_ms: u64,
    label: String,
    out: Option<PathBuf>,
    only: Option<Vec<String>>,
}

fn parse_args() -> Args {
    let mut args = std::env::args().skip(1);
    let command = args.next().expect("setup or measure");
    let mut parsed = Args {
        command,
        dir: PathBuf::from("scan-read-ahead-data.noindex"),
        layout: "l0".to_string(),
        mode: "fixed".to_string(),
        latency_ms: 25,
        label: String::new(),
        out: None,
        only: None,
    };
    while let Some(flag) = args.next() {
        let value = args
            .next()
            .unwrap_or_else(|| panic!("{flag} needs a value"));
        match flag.as_str() {
            "--dir" => parsed.dir = PathBuf::from(value),
            "--layout" => parsed.layout = value,
            "--mode" => parsed.mode = value,
            "--latency-ms" => parsed.latency_ms = value.parse().unwrap(),
            "--label" => parsed.label = value,
            "--out" => parsed.out = Some(PathBuf::from(value)),
            "--only" => parsed.only = Some(value.split(',').map(str::to_string).collect()),
            _ => panic!("unknown flag {flag}"),
        }
    }
    parsed
}

fn open_store(dir: &std::path::Path) -> Arc<LatencyStore> {
    std::fs::create_dir_all(dir).unwrap();
    Arc::new(LatencyStore {
        inner: LocalFileSystem::new_with_prefix(dir).unwrap(),
        latency_us: AtomicU64::new(0),
        counts: Arc::new(Counts::default()),
    })
}

fn quiet_settings() -> Settings {
    Settings {
        compression_codec: Some(CompressionCodec::Lz4),
        manifest_poll_interval: Duration::from_secs(3600),
        compactor_options: None,
        garbage_collector_options: None,
        ..Settings::default()
    }
}

async fn setup(args: &Args) {
    let store = open_store(&args.dir);
    // Polls the manifest often, so it sees the compactor drain L0.
    let settings = Settings {
        manifest_poll_interval: Duration::from_millis(100),
        ..quiet_settings()
    };
    let mut builder = Db::builder("db", store.clone()).with_settings(settings);
    if args.layout == "run" {
        let options = CompactorOptions {
            poll_interval: Duration::from_millis(50),
            scheduler_options: SizeTieredCompactionSchedulerOptions {
                min_compaction_sources: 2,
                ..Default::default()
            }
            .into(),
            worker: Some(CompactionWorkerOptions {
                max_sst_size: 16 * 1024 * 1024,
                ..Default::default()
            }),
            ..Default::default()
        };
        builder = builder.with_compactor_builder(
            CompactorBuilder::new("db", store.clone())
                .with_scheduler_supplier(Arc::new(SizeTieredCompactionSchedulerSupplier::new()))
                .with_options(options),
        );
    }
    let db = builder.build().await.unwrap();
    for (_, prefix, rows) in TREES {
        for chunk in (0..rows).collect::<Vec<_>>().chunks(1000) {
            let mut batch = WriteBatch::new();
            for &i in chunk {
                batch.put(row_key(prefix, i), row_value(i));
            }
            db.write(batch).await.unwrap();
        }
    }
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    if args.layout == "run" {
        while !db.manifest().l0().is_empty() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let manifest = db.manifest();
    let runs: Vec<usize> = manifest
        .compacted()
        .iter()
        .map(|run| run.sst_views().len())
        .collect();
    println!(
        "layout={} l0_ssts={} sorted_runs={:?}",
        args.layout,
        manifest.l0().len(),
        runs
    );
    db.close().await.unwrap();
}

/// A scan shape: a tree, a range of its rows, an order and a row limit.
struct Shape {
    name: &'static str,
    prefix: u8,
    rows: Range<usize>,
    order: IterationOrder,
    limit: usize,
}

fn shapes() -> Vec<Shape> {
    let (_, big, big_rows) = TREES[2];
    let mid = big_rows / 2;
    let mut shapes = vec![
        Shape {
            name: "limit1_100m",
            prefix: big,
            rows: mid..big_rows,
            order: IterationOrder::Ascending,
            limit: 1,
        },
        Shape {
            name: "range40_100m",
            prefix: big,
            rows: mid..mid + 40,
            order: IterationOrder::Ascending,
            limit: usize::MAX,
        },
    ];
    for (name, prefix, rows) in TREES {
        let full = |name, order| Shape {
            name,
            prefix,
            rows: 0..rows,
            order,
            limit: usize::MAX,
        };
        match name {
            "1m" => shapes.push(full("full_1m", IterationOrder::Ascending)),
            "10m" => {
                shapes.push(full("full_10m", IterationOrder::Ascending));
                shapes.push(full("full_10m_desc", IterationOrder::Descending));
            }
            _ => shapes.push(full("full_100m", IterationOrder::Ascending)),
        }
    }
    shapes
}

/// The scan options of `mode`, and the gauge they report to.
#[cfg(not(slatedb_before_read_ahead))]
fn scan_options(mode: &str) -> (ScanOptions, Option<slatedb::config::ReadAheadGauge>) {
    match mode {
        "fixed" => (ScanOptions::default(), None),
        "fixed_gauge" => {
            let gauge = slatedb::config::ReadAheadGauge::new();
            let options = ScanOptions::default().with_read_ahead_gauge(Some(gauge.clone()));
            (options, Some(gauge))
        }
        "auto" => {
            let gauge = slatedb::config::ReadAheadGauge::new();
            let options = ScanOptions::default()
                .with_max_read_ahead_bytes(2 * 1024 * 1024)
                .with_max_fetch_tasks(4)
                .with_read_ahead_gauge(Some(gauge.clone()));
            (options, Some(gauge))
        }
        _ => panic!("unknown mode {mode}"),
    }
}

#[cfg(slatedb_before_read_ahead)]
fn scan_options(mode: &str) -> (ScanOptions, Option<()>) {
    assert_eq!(mode, "fixed", "this SlateDB has only fixed read-ahead");
    (ScanOptions::default(), None)
}

#[cfg(not(slatedb_before_read_ahead))]
fn peak(gauge: &Option<slatedb::config::ReadAheadGauge>) -> String {
    gauge
        .as_ref()
        .map(|gauge| gauge.peak().to_string())
        .unwrap_or_default()
}

#[cfg(slatedb_before_read_ahead)]
fn peak(_: &Option<()>) -> String {
    String::new()
}

async fn measure(args: &Args) {
    let mut out = String::from(
        "label,mode,shape,rows,wall_ms,range_gets,gets,heads,lists,writes,bytes_read,\
         peak_requests_in_flight,peak_read_ahead_bytes\n",
    );
    print!("{out}");
    for shape in shapes() {
        if let Some(only) = &args.only {
            if !only.iter().any(|name| name == shape.name) {
                continue;
            }
        }
        let store = open_store(&args.dir);
        let db = Db::builder("db", store.clone())
            .with_settings(quiet_settings())
            .build()
            .await
            .unwrap();
        let (options, gauge) = scan_options(&args.mode);
        let options = options.with_order(shape.order);
        let range = row_key(shape.prefix, shape.rows.start)..row_key(shape.prefix, shape.rows.end);

        store
            .latency_us
            .store(args.latency_ms * 1000, Ordering::Relaxed);
        store.reset();
        let start = Instant::now();
        let mut iter = db.scan_with_options(range, &options).await.unwrap();
        let mut rows = 0;
        while rows < shape.limit {
            match iter.next().await.unwrap() {
                Some(_) => rows += 1,
                None => break,
            }
        }
        drop(iter);
        let wall = start.elapsed();
        store.latency_us.store(0, Ordering::Relaxed);

        let c = &store.counts;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let line = format!(
            "{},{},{},{},{:.1},{},{},{},{},{},{},{},{}\n",
            args.label,
            args.mode,
            shape.name,
            rows,
            wall.as_secs_f64() * 1000.0,
            load(&c.range_gets),
            load(&c.gets),
            load(&c.heads),
            load(&c.lists),
            load(&c.writes),
            load(&c.bytes),
            c.peak_in_flight.load(Ordering::Relaxed),
            peak(&gauge),
        );
        print!("{line}");
        out.push_str(&line);
        db.close().await.unwrap();
    }
    if let Some(path) = &args.out {
        std::fs::write(path, out).unwrap();
    }
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    match args.command.as_str() {
        "setup" => setup(&args).await,
        "measure" => measure(&args).await,
        command => panic!("unknown command {command}"),
    }
}
