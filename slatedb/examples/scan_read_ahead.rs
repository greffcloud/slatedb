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
//! $B setup --dir C --layout cell   # 100 tenants: 3 sorted runs, then 20 L0 SSTs
//! $B measure --dir D --mode auto --latency-ms 25 --label after --out after.csv
//! $B measure --dir D --mode fixed --latency-ms 25 --label fixed --out fixed.csv
//! $B measure --dir C --layout cell --mode auto_b16 --label cell --out cell.csv
//! ```
//!
//! Modes: `fixed` (the defaults), `auto` (one block up to 2 MiB x 4), `auto512` (one block up to
//! 512 KiB x 4), `auto256` (as `auto`, from 256 KiB), `long` (2 MiB x 4 from the first request),
//! and `srccap<n>` (blobtree's cap: n MiB split by the count of L0 SSTs and sorted runs). A suffix
//! `_b<n>` adds a budget of n MiB (`ReadAheadGauge::with_budget`).
//!
//! `--only a,b` runs only the named shapes. To measure a SlateDB without automatic read-ahead,
//! build this file there with `RUSTFLAGS="--cfg slatedb_before_read_ahead"`; it then has only
//! `--mode fixed`.
//!
//! `measure` opens the database as its writer, so it fences any other writer of the same
//! directory. Give each binary its own copy of the data (`cp -cR D D-before` on APFS), and do not
//! run two of them on one copy at the same time.
//!
//! `setup --layout compressible` and `setup --layout ordinary` write 4 L0 SSTs of 64 MiB of
//! values, decoded: 512 KiB values of one byte (LZ4 compresses them about 250 times), or the
//! values of the trees. `compact` then opens the database with the compactor and measures the
//! compaction of the 4 SSTs into a sorted run. `peak_heap_bytes` is the most heap that the
//! process held above what it held when the scan or compaction started.

#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use std::alloc::{GlobalAlloc, Layout, System};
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
use slatedb::{CompactorBuilder, IterationOrder, RawDb as Db, WriteBatch};

/// The trees: a one-byte prefix and a row count. A row is an 11-byte key and a 200-byte value
/// of which half compresses, so the trees hold about 1, 10 and 100 MiB.
const TREES: [(&str, u8, usize); 3] = [
    ("1m", b'a', 5_000),
    ("10m", b'b', 50_000),
    ("100m", b'c', 500_000),
];

/// The shared cell of blobtree's `scan_readahead` example: 100 tenants. `LIGHT` and `HEAVY`
/// hold 200,000 rows each in the sorted runs, the others 1,500. Each sorted run holds a third of
/// each tenant, interleaved by key. Each L0 SST holds updates over each tenant's range: 128 KiB
/// of `LIGHT`, 2 MiB of `HEAVY` and 50 rows of the others.
const CELL_TENANTS: usize = 100;
const LIGHT: usize = 40;
const HEAVY: usize = 60;
const CELL_RUNS: usize = 3;
const CELL_FLUSHES_PER_RUN: usize = 4;
const CELL_L0: usize = 20;

fn cell_key(tenant: usize, row: usize) -> Bytes {
    Bytes::from(format!("t{tenant:03}{row:010}"))
}

/// The rows of `tenant` in the sorted runs, and in each L0 SST.
fn cell_rows(tenant: usize) -> (usize, usize) {
    match tenant {
        LIGHT => (200_000, 128 * 1024 / 211),
        HEAVY => (200_000, 2 * 1024 * 1024 / 211),
        _ => (1_500, 50),
    }
}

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

/// Counts the bytes held on the heap, and the most held since [`heap_start`].
struct CountingAllocator;

static HEAP: AtomicUsize = AtomicUsize::new(0);
static HEAP_PEAK: AtomicUsize = AtomicUsize::new(0);

impl CountingAllocator {
    fn add(bytes: usize) {
        let held = HEAP.fetch_add(bytes, Ordering::Relaxed) + bytes;
        HEAP_PEAK.fetch_max(held, Ordering::Relaxed);
    }
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            Self::add(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            Self::add(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        HEAP.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            HEAP.fetch_sub(layout.size(), Ordering::Relaxed);
            Self::add(new_size);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Starts a heap peak measurement. Returns the heap held now.
fn heap_start() -> usize {
    let held = HEAP.load(Ordering::Relaxed);
    HEAP_PEAK.store(held, Ordering::Relaxed);
    held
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
        l0_max_ssts: 64,
        l0_max_ssts_per_key: 64,
        manifest_poll_interval: Duration::from_secs(3600),
        compactor_options: None,
        garbage_collector_options: None,
        ..Settings::default()
    }
}

async fn write_rows(db: &Db, rows: Vec<(Bytes, Bytes)>) {
    for chunk in rows.chunks(1000) {
        let mut batch = WriteBatch::new();
        for (key, value) in chunk {
            batch.put(key, value);
        }
        db.write(batch).await.unwrap();
    }
}

async fn flush_memtable(db: &Db) {
    let options = FlushOptions {
        flush_type: FlushType::MemTable,
    };
    db.flush_with_options(options).await.unwrap();
}

/// Writes the cell: the sorted runs with the compactor on, each the compaction of 4 L0 SSTs,
/// then the L0 SSTs with it off.
async fn setup_cell(args: &Args) {
    let store = open_store(&args.dir);
    let settings = Settings {
        manifest_poll_interval: Duration::from_millis(100),
        ..quiet_settings()
    };
    let options = CompactorOptions {
        poll_interval: Duration::from_millis(50),
        worker: Some(CompactionWorkerOptions {
            max_sst_size: 16 * 1024 * 1024,
            ..Default::default()
        }),
        ..Default::default()
    };
    let db = Db::builder("db", store.clone())
        .with_settings(settings.clone())
        .with_compactor_builder(
            CompactorBuilder::new("db", store.clone())
                .with_scheduler_supplier(Arc::new(SizeTieredCompactionSchedulerSupplier::new()))
                .with_options(options),
        )
        .build()
        .await
        .unwrap();
    for run in 0..CELL_RUNS {
        for flush in 0..CELL_FLUSHES_PER_RUN {
            let rows = (0..CELL_TENANTS).flat_map(|tenant| {
                (0..cell_rows(tenant).0)
                    .filter(move |i| {
                        i % CELL_RUNS == run && (i / CELL_RUNS) % CELL_FLUSHES_PER_RUN == flush
                    })
                    .map(move |i| (cell_key(tenant, i), row_value(i * 31 + run)))
            });
            write_rows(&db, rows.collect()).await;
            flush_memtable(&db).await;
        }
        while !db.manifest().l0().is_empty() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    db.close().await.unwrap();

    let db = Db::builder("db", store)
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    for flush in 0..CELL_L0 {
        let rows = (0..CELL_TENANTS).flat_map(|tenant| {
            let (rows, updates) = cell_rows(tenant);
            (0..updates).map(move |n| {
                let i = (n * (rows / updates) + flush * 7) % rows;
                (cell_key(tenant, i), row_value(i * 31 + 100 + flush))
            })
        });
        write_rows(&db, rows.collect()).await;
        flush_memtable(&db).await;
    }
    let manifest = db.manifest();
    let runs: Vec<usize> = manifest
        .compacted()
        .iter()
        .map(|run| run.sst_views().len())
        .collect();
    println!(
        "layout=cell l0_ssts={} sorted_runs={runs:?}",
        manifest.l0().len()
    );
    db.close().await.unwrap();
}

/// Values of 512 KiB of one byte, or the values of the trees.
fn compaction_value(layout: &str, i: usize) -> Bytes {
    match layout {
        "compressible" => Bytes::from(vec![b'a' + (i % 26) as u8; 512 * 1024]),
        _ => row_value(i),
    }
}

/// Writes 4 L0 SSTs of 64 MiB of values each. Each SST spans the whole key range.
async fn setup_compaction(args: &Args) {
    let store = open_store(&args.dir);
    let settings = Settings {
        l0_sst_size_bytes: 128 * MIB,
        ..quiet_settings()
    };
    let db = Db::builder("db", store)
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    let rows = 64 * MIB / compaction_value(&args.layout, 0).len();
    for sst in 0..4 {
        let rows = (0..rows).map(|i| {
            (
                row_key(b'k', i * 4 + sst),
                compaction_value(&args.layout, i),
            )
        });
        write_rows(&db, rows.collect()).await;
        flush_memtable(&db).await;
    }
    println!(
        "layout={} l0_ssts={}",
        args.layout,
        db.manifest().l0().len()
    );
    db.close().await.unwrap();
}

/// Compacts the 4 L0 SSTs of `setup_compaction` into a sorted run.
async fn compact(args: &Args) {
    let store = open_store(&args.dir);
    let settings = Settings {
        manifest_poll_interval: Duration::from_millis(10),
        ..quiet_settings()
    };
    let options = CompactorOptions {
        poll_interval: Duration::from_millis(10),
        worker: Some(CompactionWorkerOptions {
            compactions_poll_interval: Duration::from_millis(10),
            compression_codec: Some(CompressionCodec::Lz4),
            ..Default::default()
        }),
        ..Default::default()
    };
    let compactor = CompactorBuilder::new("db", store.clone())
        .with_scheduler_supplier(Arc::new(SizeTieredCompactionSchedulerSupplier::new()))
        .with_options(options);
    store
        .latency_us
        .store(args.latency_ms * 1000, Ordering::Relaxed);
    store.reset();
    let heap = heap_start();
    let start = Instant::now();
    let db = Db::builder("db", store.clone())
        .with_settings(settings)
        .with_compactor_builder(compactor)
        .build()
        .await
        .unwrap();
    while !db.manifest().l0().is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let wall = start.elapsed();
    let peak = HEAP_PEAK.load(Ordering::Relaxed) - heap;
    store.latency_us.store(0, Ordering::Relaxed);
    let c = &store.counts;
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let out = format!(
        "label,layout,wall_ms,range_gets,bytes_read,peak_heap_bytes\n{},{},{:.1},{},{},{}\n",
        args.label,
        args.layout,
        wall.as_secs_f64() * 1000.0,
        load(&c.range_gets),
        load(&c.bytes),
        peak,
    );
    print!("{out}");
    if let Some(path) = &args.out {
        std::fs::write(path, out).unwrap();
    }
    db.close().await.unwrap();
}

async fn setup(args: &Args) {
    match args.layout.as_str() {
        "cell" => return setup_cell(args).await,
        "compressible" | "ordinary" => return setup_compaction(args).await,
        _ => {}
    }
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

/// A scan shape: a key range, an order and a row limit.
struct Shape {
    name: &'static str,
    range: Range<Bytes>,
    order: IterationOrder,
    limit: usize,
}

/// The cell's shapes: each of `LIGHT` and `HEAVY` in full, both ways, and its first 100,000 rows.
fn cell_shapes() -> Vec<Shape> {
    let mut shapes = Vec::new();
    for (name, tenant) in [("light", LIGHT), ("heavy", HEAVY)] {
        let range = cell_key(tenant, 0)..cell_key(tenant + 1, 0);
        for (kind, order, limit) in [
            ("full", IterationOrder::Ascending, usize::MAX),
            ("full_desc", IterationOrder::Descending, usize::MAX),
            ("limit100k", IterationOrder::Ascending, 100_000),
        ] {
            let name = format!("{name}_{kind}").leak();
            let range = range.clone();
            shapes.push(Shape {
                name,
                range,
                order,
                limit,
            });
        }
    }
    shapes
}

fn shapes() -> Vec<Shape> {
    let (_, big, big_rows) = TREES[2];
    let mid = big_rows / 2;
    let mut shapes = vec![
        Shape {
            name: "limit1_100m",
            range: row_key(big, mid)..row_key(big, big_rows),
            order: IterationOrder::Ascending,
            limit: 1,
        },
        Shape {
            name: "range40_100m",
            range: row_key(big, mid)..row_key(big, mid + 40),
            order: IterationOrder::Ascending,
            limit: usize::MAX,
        },
    ];
    for (name, prefix, rows) in TREES {
        let full = |name, order| Shape {
            name,
            range: row_key(prefix, 0)..row_key(prefix, rows),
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

const MIB: usize = 1024 * 1024;

/// The scan options of `mode` for a scan over `sources` L0 SSTs and sorted runs, and the gauge
/// they report to.
#[cfg(not(slatedb_before_read_ahead))]
fn scan_options(
    mode: &str,
    sources: usize,
) -> (ScanOptions, Option<slatedb::config::ReadAheadGauge>) {
    use slatedb::config::ReadAheadGauge;
    if mode == "fixed" {
        return (ScanOptions::default(), None);
    }
    let (kind, budget) = match mode.split_once("_b") {
        Some((kind, mib)) => (kind, Some(mib.parse::<usize>().unwrap() * MIB)),
        None => (mode, None),
    };
    let gauge = budget.map_or_else(ReadAheadGauge::new, ReadAheadGauge::with_budget);
    let options = ScanOptions::default().with_read_ahead_gauge(Some(gauge.clone()));
    let options = match kind {
        "fixed_gauge" => options,
        "auto" => options
            .with_max_read_ahead_bytes(2 * MIB)
            .with_max_fetch_tasks(4),
        "auto512" => options
            .with_max_read_ahead_bytes(512 * 1024)
            .with_max_fetch_tasks(4),
        "auto256" => options
            .with_read_ahead_bytes(256 * 1024)
            .with_max_read_ahead_bytes(2 * MIB)
            .with_max_fetch_tasks(4),
        "long" => options
            .with_read_ahead_bytes(2 * MIB)
            .with_max_fetch_tasks(4),
        cap if cap.starts_with("srccap") => {
            let budget = cap["srccap".len()..].parse::<usize>().unwrap() * MIB;
            let (bytes, tasks) = source_cap(budget, sources);
            options
                .with_max_read_ahead_bytes(bytes)
                .with_max_fetch_tasks(tasks)
        }
        _ => panic!("unknown mode {mode}"),
    };
    (options, Some(gauge))
}

/// Blobtree's cap at 5eeb94c4: the requests of `sources` hold at most `budget` as stored. It
/// first keeps 2 MiB requests with fewer in flight, down to 2, then makes the 2 requests
/// smaller, down to 256 KiB, then runs 1 request.
#[cfg(not(slatedb_before_read_ahead))]
fn source_cap(budget: usize, sources: usize) -> (usize, usize) {
    let per_source = budget / sources.max(1);
    if per_source >= 4 * MIB {
        (2 * MIB, (per_source / (2 * MIB)).min(4))
    } else if per_source >= 512 * 1024 {
        (1 << (per_source / 2).ilog2(), 2)
    } else {
        (256 * 1024, 1)
    }
}

#[cfg(slatedb_before_read_ahead)]
fn scan_options(mode: &str, _sources: usize) -> (ScanOptions, Option<()>) {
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
         peak_requests_in_flight,peak_read_ahead_bytes,peak_heap_bytes\n",
    );
    print!("{out}");
    let shapes = if args.layout == "cell" {
        cell_shapes()
    } else {
        shapes()
    };
    for shape in shapes {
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
        let sources = db.manifest().l0().len() + db.manifest().compacted().len();
        let (options, gauge) = scan_options(&args.mode, sources);
        let options = options.with_order(shape.order);
        let range = shape.range.clone();

        store
            .latency_us
            .store(args.latency_ms * 1000, Ordering::Relaxed);
        store.reset();
        let heap = heap_start();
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
        let heap = HEAP_PEAK.load(Ordering::Relaxed) - heap;
        store.latency_us.store(0, Ordering::Relaxed);

        let c = &store.counts;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let line = format!(
            "{},{},{},{},{:.1},{},{},{},{},{},{},{},{},{}\n",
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
            heap,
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
        "compact" => compact(&args).await,
        command => panic!("unknown command {command}"),
    }
}
