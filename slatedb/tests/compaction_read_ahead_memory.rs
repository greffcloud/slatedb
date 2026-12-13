//! The heap that a compaction of highly compressible data holds. Fetched blocks stay compressed
//! until the compactor's SST iterators reach them, so the compaction holds the compressed
//! read-ahead and a few decoded blocks per input SST, not every decoded block that it fetched.

#![cfg(feature = "lz4")]
#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use slatedb::config::{
    CompactionWorkerOptions, CompactorOptions, CompressionCodec, FlushOptions, FlushType, Settings,
};
use slatedb::object_store::{memory::InMemory, ObjectStore};
use slatedb::size_tiered_compaction::SizeTieredCompactionSchedulerSupplier;
use slatedb::{CompactorBuilder, RawDb as Db};

/// Counts the bytes that the process holds on the heap, and the most it held.
struct CountingAllocator;

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let held = HELD.fetch_add(layout.size(), Relaxed) + layout.size();
            PEAK.fetch_max(held, Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        HELD.fetch_sub(layout.size(), Relaxed);
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Each value is one repeated byte, which LZ4 compresses about 250 times.
const VALUE: usize = 128 * 1024;
const ROWS: usize = 32;
const SSTS: usize = 4;

fn settings() -> Settings {
    Settings {
        compression_codec: Some(CompressionCodec::Lz4),
        // Only explicit flushes write L0 SSTs.
        l0_sst_size_bytes: 64 * 1024 * 1024,
        compactor_options: None,
        ..Settings::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_compaction_of_compressible_data_holds_compressed_read_ahead() {
    let path = "/tmp/compaction_read_ahead_memory";
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    // Each L0 SST spans the whole key range, so the compaction reads all of them at once.
    let db = Db::builder(path, object_store.clone())
        .with_settings(settings())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    for sst in 0..SSTS {
        for row in 0..ROWS {
            let value = vec![b'a' + sst as u8; VALUE];
            db.put(format!("{row:04}/{sst}"), &value).await.unwrap();
        }
        let options = FlushOptions {
            flush_type: FlushType::MemTable,
        };
        db.flush_with_options(options).await.unwrap();
    }
    db.close().await.unwrap();

    let baseline = HELD.load(Relaxed);
    PEAK.store(baseline, Relaxed);
    let options = CompactorOptions {
        poll_interval: Duration::from_millis(1),
        commit_compacted_interval: Duration::from_millis(1),
        worker: Some(CompactionWorkerOptions {
            compactions_poll_interval: Duration::from_millis(1),
            // One merge of all inputs, so the bound below counts each input once.
            max_subcompactions: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let compactor = CompactorBuilder::new(path, object_store.clone())
        .with_scheduler_supplier(Arc::new(SizeTieredCompactionSchedulerSupplier::new()))
        .with_options(options);
    let db = Db::builder(path, object_store)
        .with_settings(settings())
        .with_db_cache_disabled()
        .with_compactor_builder(compactor)
        .build()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        while !db.manifest().l0().is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the compactor did not drain L0");
    let peak = PEAK.load(Relaxed).saturating_sub(baseline);

    // Decoded, the inputs take 16 MiB. Compressed, each input SST takes about 20 KiB, and each
    // decoded block is one 128 KiB row. An input SST iterator holds the block that it reads, and
    // the block before it while the merge holds a row of it. The output holds a few blocks that
    // it encodes. The other allocations, such as manifests, take less than 1 MiB.
    let bound = (2 * SSTS + 4) * VALUE + (1 << 20);
    assert!(
        peak < bound,
        "the compaction held {peak} bytes, more than {bound}"
    );
    let mut iter = db.scan(..).await.unwrap();
    let mut rows = 0;
    while let Some(row) = iter.next().await.unwrap() {
        assert_eq!(row.value.len(), VALUE);
        rows += 1;
    }
    assert_eq!(rows, SSTS * ROWS);
    db.close().await.unwrap();
}
