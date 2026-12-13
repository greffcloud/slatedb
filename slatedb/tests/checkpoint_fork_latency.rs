//! Measures the object-store cost of a copy-on-write fork: `create_checkpoint(All)` and then a
//! `DbReader` pinned to that checkpoint. A wrapper adds request latency and counts requests.
//!
//! Run with `cargo test -p slatedb --test checkpoint_fork_latency -- --nocapture` to see the
//! numbers.

// The test prints its measurements.
#![allow(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use slatedb::config::{
    CheckpointOptions, CheckpointScope, DbReaderOptions, FlushOptions, FlushType, Settings,
};
use slatedb::db_cache::foyer::FoyerCache;
use slatedb::db_cache::{DbCache, SplitCache};
use slatedb::prefix_extractor::{PrefixExtractor, PrefixTarget};
use slatedb::{DbReaderMode, RawDb as Db, RawDbReader as DbReader};

const ROOT: &str = "fork-latency";
const OP_LATENCY: Duration = Duration::from_millis(10);
const LIST_LATENCY: Duration = Duration::from_millis(25);

/// Routes each key to the segment named by the text before its first `/`.
struct PrefixBySlash;

impl PrefixExtractor for PrefixBySlash {
    fn name(&self) -> &str {
        "slash-prefix"
    }

    fn prefix_len(&self, target: &PrefixTarget) -> Option<usize> {
        let bytes = match target {
            PrefixTarget::Point(b) | PrefixTarget::Prefix(b) => b.as_ref(),
        };
        bytes.iter().position(|&b| b == b'/').map(|i| i + 1)
    }
}

#[derive(Default)]
struct Counters {
    put: AtomicU64,
    get: AtomicU64,
    head: AtomicU64,
    list: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Requests {
    put: u64,
    get: u64,
    head: u64,
    list: u64,
}

impl fmt::Display for Requests {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PUT={} GET={} HEAD={} LIST={}",
            self.put, self.get, self.head, self.list
        )
    }
}

impl Counters {
    fn take(&self) -> Requests {
        Requests {
            put: self.put.swap(0, Ordering::SeqCst),
            get: self.get.swap(0, Ordering::SeqCst),
            head: self.head.swap(0, Ordering::SeqCst),
            list: self.list.swap(0, Ordering::SeqCst),
        }
    }
}

/// Adds S3-like latency to every request and counts requests by kind.
#[derive(Debug)]
struct SlowStore {
    inner: Arc<dyn ObjectStore>,
    counters: Arc<Counters>,
}

impl fmt::Debug for Counters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Counters")
    }
}

impl fmt::Display for SlowStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SlowStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for SlowStore {
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if options.head {
            self.counters.head.fetch_add(1, Ordering::SeqCst);
        } else {
            self.counters.get.fetch_add(1, Ordering::SeqCst);
        }
        tokio::time::sleep(OP_LATENCY).await;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.counters.get.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(OP_LATENCY).await;
        self.inner.get_ranges(location, ranges).await
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.counters.put.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(OP_LATENCY).await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.counters.put.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(OP_LATENCY).await;
        self.inner.put_multipart_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.counters.list.fetch_add(1, Ordering::SeqCst);
        let inner = self.inner.list(prefix);
        futures::stream::once(async move {
            tokio::time::sleep(LIST_LATENCY).await;
            inner
        })
        .flatten()
        .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.counters.list.fetch_add(1, Ordering::SeqCst);
        let inner = self.inner.list_with_offset(prefix, offset);
        futures::stream::once(async move {
            tokio::time::sleep(LIST_LATENCY).await;
            inner
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.counters.list.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(LIST_LATENCY).await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

struct Fixture {
    db: Db,
    store: Arc<dyn ObjectStore>,
    counters: Arc<Counters>,
}

/// Opens a writer with 10 L0 SSTs. With `dirty`, adds ~256 KiB to the active memtable.
async fn fixture(dirty: bool) -> Fixture {
    let counters = Arc::new(Counters::default());
    let store: Arc<dyn ObjectStore> = Arc::new(SlowStore {
        inner: Arc::new(InMemory::new()),
        counters: Arc::clone(&counters),
    });
    let db = Db::builder(ROOT, Arc::clone(&store))
        .with_segment_extractor(Arc::new(PrefixBySlash))
        .with_settings(Settings {
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(30),
            l0_max_ssts: 64,
            compactor_options: None,
            garbage_collector_options: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    for sst in 0..10u32 {
        for i in 0..64u32 {
            let key = format!("sst{sst:02}/key{i:04}");
            db.put(key.as_bytes(), vec![b'v'; 512]).await.unwrap();
        }
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    }
    if dirty {
        for i in 0..256u32 {
            let key = format!("dirty/key{i:04}");
            db.put(key.as_bytes(), vec![b'd'; 1024]).await.unwrap();
        }
    }
    // Let any trailing background work settle, then zero the counters.
    tokio::time::sleep(Duration::from_millis(100)).await;
    counters.take();
    Fixture {
        db,
        store,
        counters,
    }
}

fn fork_options() -> CheckpointOptions {
    CheckpointOptions {
        lifetime: None,
        source: None,
        name: Some("blobtree-fork".to_owned()),
    }
}

fn reader_options() -> DbReaderOptions {
    DbReaderOptions {
        skip_wal_replay: true,
        ..DbReaderOptions::default()
    }
}

async fn read_all(reader: &DbReader) -> Vec<(Bytes, Bytes)> {
    let mut iter = reader.scan(..).await.unwrap();
    let mut rows = Vec::new();
    while let Some(kv) = iter.next().await.unwrap() {
        rows.push((kv.key, kv.value));
    }
    rows
}

struct Measurement {
    checkpoint: (Duration, Requests),
    state: (Duration, Requests),
    seeded_reader: (Duration, Requests),
    cold_reader: (Duration, Requests),
}

fn shared_cache() -> Arc<dyn DbCache> {
    Arc::new(
        SplitCache::new()
            .with_block_cache(Some(Arc::new(FoyerCache::new())))
            .with_meta_cache(Some(Arc::new(FoyerCache::new())))
            .build(),
    )
}

async fn measure(dirty: bool) -> Measurement {
    let f = fixture(dirty).await;

    let start = Instant::now();
    let ckpt =
        f.db.create_checkpoint(CheckpointScope::All, &fork_options())
            .await
            .unwrap();
    let checkpoint = (start.elapsed(), f.counters.take());

    let cache = shared_cache();
    let start = Instant::now();
    let state = f.db.checkpoint_state(ckpt.id).await.unwrap();
    let state_cost = (start.elapsed(), f.counters.take());
    assert_eq!(state.checkpoint().id, ckpt.id);
    assert_eq!(state.manifest().id(), ckpt.manifest_id);

    let start = Instant::now();
    let seeded = DbReader::builder(ROOT, Arc::clone(&f.store))
        .with_checkpoint_state(state)
        .with_options(reader_options())
        .with_db_cache(Arc::clone(&cache), 0)
        .with_segment_extractor(Arc::new(PrefixBySlash))
        .build()
        .await
        .unwrap();
    let seeded_reader = (start.elapsed(), f.counters.take());

    let start = Instant::now();
    let cold = DbReader::builder(ROOT, Arc::clone(&f.store))
        .with_reader_mode(DbReaderMode::Checkpoint(ckpt.id))
        .with_options(reader_options())
        .with_db_cache(Arc::clone(&cache), 0)
        .with_segment_extractor(Arc::new(PrefixBySlash))
        .build()
        .await
        .unwrap();
    let cold_reader = (start.elapsed(), f.counters.take());

    // Both readers see the same rows, and the checkpoint excludes later writes.
    f.db.put(b"after/fork", b"x").await.unwrap();
    let rows = read_all(&seeded).await;
    assert_eq!(rows.len(), 640 + if dirty { 256 } else { 0 });
    assert_eq!(rows, read_all(&cold).await);
    for key in [
        &b"sst03/key0007"[..],
        b"dirty/key0100",
        b"after/fork",
        b"none/x",
    ] {
        assert_eq!(seeded.get(key).await.unwrap(), cold.get(key).await.unwrap());
    }
    assert_eq!(
        seeded.get(b"sst03/key0007").await.unwrap(),
        Some(Bytes::from(vec![b'v'; 512]))
    );
    assert_eq!(seeded.manifest(), cold.manifest());

    seeded.close().await.unwrap();
    cold.close().await.unwrap();
    f.db.close().await.unwrap();
    Measurement {
        checkpoint,
        state: state_cost,
        seeded_reader,
        cold_reader,
    }
}

fn report(case: &str, m: &Measurement) {
    println!("{case}");
    for (name, (elapsed, requests)) in [
        ("create_checkpoint(All)", m.checkpoint),
        ("Db::checkpoint_state", m.state),
        ("seeded reader build", m.seeded_reader),
        ("cold reader build", m.cold_reader),
    ] {
        println!("  {name:<24} {elapsed:>10.3?}  {requests}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fork_clean_memtable() {
    let m = measure(false).await;
    report("case A (clean memtable)", &m);
    assert_eq!(m.state.1, Requests::default());
    assert_eq!(m.seeded_reader.1, Requests::default());
    // One CAS PUT, then the GC boundary check that every manifest write does.
    assert_eq!(
        m.checkpoint.1,
        Requests {
            put: 1,
            get: 1,
            head: 0,
            list: 0
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fork_dirty_memtable() {
    let m = measure(true).await;
    report("case B (dirty memtable)", &m);
    assert_eq!(m.state.1, Requests::default());
    assert_eq!(m.seeded_reader.1, Requests::default());
    // WAL SST, L0 SST, and one manifest that holds both the L0 table and the checkpoint.
    assert_eq!(
        m.checkpoint.1,
        Requests {
            put: 3,
            get: 1,
            head: 0,
            list: 0
        }
    );
}
