//! End-to-end scans with automatic read-ahead (`ScanOptions::max_read_ahead_bytes`), compared
//! with a `BTreeMap` model.
//!
//! The data spans the memtable, several L0 SSTs and sorted runs of several SSTs, with tombstones
//! and merge operands. Each case runs with the block cache on or off, and each scan with and
//! without `cache_blocks`, in both directions, with one or more fetch tasks. With the `lz4`
//! feature, its SSTs are compressed.
//!
//! A second test scans the tenants of a shared cell, 20 L0 SSTs over 3 sorted runs, with read-ahead
//! budgets ([`ReadAheadGauge::with_budget`]).

#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::ops::Bound::{self, Included, Unbounded};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};
use slatedb::config::{
    CompactionWorkerOptions, CompactorOptions, FlushOptions, FlushType, ReadAheadGauge,
    ScanOptions, Settings, SizeTieredCompactionSchedulerOptions,
};
use slatedb::object_store::{memory::InMemory, ObjectStore};
use slatedb::size_tiered_compaction::SizeTieredCompactionSchedulerSupplier;
use slatedb::{
    CompactorBuilder, IterationOrder, MergeOperator, MergeOperatorError, RawDb as Db, SstBlockSize,
};
use tokio::runtime::Runtime;

/// Keys are two bytes, so a short sequence of writes still fills many 1 KiB blocks.
const KEY_SPACE: u16 = 600;
/// The largest read-ahead request: four 1 KiB blocks.
const MAX_READ_AHEAD: usize = 4096;

#[derive(Debug, Clone)]
enum Op {
    /// Puts `count` consecutive keys from `start`.
    Put(u16, u16, u8),
    Delete(u16),
    Merge(u16, u8),
    Flush,
    /// Flush to L0 and compact it into a sorted run.
    Compact,
}

fn key(n: u16) -> Bytes {
    Bytes::copy_from_slice(&(n % KEY_SPACE).to_be_bytes())
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    let n = 0..KEY_SPACE;
    let op = prop_oneof![
        4 => (n.clone(), 1..120u16, any::<u8>()).prop_map(|(s, c, v)| Op::Put(s, c, v)),
        2 => n.clone().prop_map(Op::Delete),
        2 => (n, any::<u8>()).prop_map(|(k, v)| Op::Merge(k, v)),
        1 => Just(Op::Flush),
        1 => Just(Op::Compact),
    ];
    proptest::collection::vec(op, 4..=40)
}

type KeyRange = (Bound<Bytes>, Bound<Bytes>);

fn ranges() -> impl Strategy<Value = Vec<KeyRange>> {
    let bound = prop_oneof![
        3 => (0..KEY_SPACE).prop_map(|n| Included(key(n))),
        1 => Just(Unbounded),
    ];
    let range = (bound.clone(), bound).prop_map(|(start, end)| match (&start, &end) {
        (Included(s), Included(e)) if s > e => (end, start),
        _ => (start, end),
    });
    proptest::collection::vec(range, 1..=3)
}

struct ConcatMerge;

impl MergeOperator for ConcatMerge {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        value: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let mut merged = BytesMut::from(existing_value.unwrap_or_default().as_ref());
        merged.extend_from_slice(&value);
        Ok(merged.freeze())
    }
}

async fn open_db(path: &str, block_cache: bool) -> Db {
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let settings = Settings {
        manifest_poll_interval: Duration::from_millis(10),
        // No memtable flush by size. Only Op::Flush adds an SST, so a flush
        // cannot add a source after the test counts them.
        l0_sst_size_bytes: 64 * 1024 * 1024,
        l0_max_ssts: 10_000,
        l0_max_ssts_per_key: 10_000,
        // Blocks stay compressed until a scan reaches them.
        #[cfg(feature = "lz4")]
        compression_codec: Some(slatedb::config::CompressionCodec::Lz4),
        ..Settings::default()
    };
    let compactor_options = CompactorOptions {
        poll_interval: Duration::from_millis(1),
        commit_compacted_interval: Duration::from_millis(1),
        scheduler_options: SizeTieredCompactionSchedulerOptions {
            min_compaction_sources: 1,
            ..Default::default()
        }
        .into(),
        worker: Some(CompactionWorkerOptions {
            compactions_poll_interval: Duration::from_millis(1),
            // Several SSTs per sorted run.
            max_sst_size: 8 * 1024,
            ..Default::default()
        }),
        ..Default::default()
    };
    let builder = Db::builder(path, object_store.clone())
        .with_settings(settings)
        .with_sst_block_size(SstBlockSize::Block1Kib)
        .with_merge_operator(Arc::new(ConcatMerge))
        .with_compactor_builder(
            CompactorBuilder::new(path, object_store)
                .with_scheduler_supplier(Arc::new(SizeTieredCompactionSchedulerSupplier::new()))
                .with_options(compactor_options),
        );
    let builder = if block_cache {
        builder
    } else {
        builder.with_db_cache_disabled()
    };
    builder.build().await.unwrap()
}

async fn compact_l0(db: &Db) {
    flush_memtable(db).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !db.manifest().l0().is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("compactor did not drain L0 within 30s");
}

/// Scans `range`, seeking to `seek` after the first row if given.
async fn scan(
    db: &Db,
    range: KeyRange,
    options: &ScanOptions,
    seek: Option<&Bytes>,
) -> Vec<(Bytes, Bytes)> {
    let mut iter = db.scan_with_options(range, options).await.unwrap();
    let mut got = Vec::new();
    if let Some(seek) = seek {
        if let Some(kv) = iter.next().await.unwrap() {
            got.push((kv.key, kv.value));
        }
        iter.seek(seek).await.unwrap();
    }
    while let Some(kv) = iter.next().await.unwrap() {
        got.push((kv.key, kv.value));
    }
    got
}

#[test]
fn scans_with_auto_read_ahead_match_the_model() {
    let config = Config {
        cases: 16,
        source_file: Some(file!()),
        ..Config::default()
    };
    let mut runner = TestRunner::new(config);
    let runtime = Runtime::new().unwrap();

    runner
        .run(
            &(ops(), ranges(), any::<bool>()),
            |(ops, ranges, block_cache)| {
                runtime.block_on(async {
                    let db = open_db("/tmp/scans_with_auto_read_ahead", block_cache).await;
                    let mut model: BTreeMap<Bytes, Bytes> = BTreeMap::new();
                    for op in &ops {
                        match op {
                            Op::Put(start, count, value) => {
                                for n in *start..start.saturating_add(*count) {
                                    let value = Bytes::from(vec![*value; 96]);
                                    db.put(key(n), &value).await.unwrap();
                                    model.insert(key(n), value);
                                }
                            }
                            Op::Delete(n) => {
                                db.delete(key(*n)).await.unwrap();
                                model.remove(&key(*n));
                            }
                            Op::Merge(n, value) => {
                                let operand = Bytes::from(vec![*value; 8]);
                                db.merge(key(*n), &operand).await.unwrap();
                                let mut merged = BytesMut::from(
                                    model.get(&key(*n)).cloned().unwrap_or_default().as_ref(),
                                );
                                merged.extend_from_slice(&operand);
                                model.insert(key(*n), merged.freeze());
                            }
                            Op::Flush => flush_memtable(&db).await,
                            Op::Compact => compact_l0(&db).await,
                        }
                    }
                    let manifest = db.manifest();
                    let sources = manifest.l0().len() + manifest.compacted().len();

                    for range in &ranges {
                        let ascending: Vec<(Bytes, Bytes)> = model
                            .range(range.clone())
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        let mut descending = ascending.clone();
                        descending.reverse();
                        for (max_fetch_tasks, cache_blocks, budget) in [
                            (1, false, None),
                            (3, true, None),
                            (3, false, None),
                            (4, false, Some(4096)),
                            (4, true, Some(1)),
                        ] {
                            let gauge = budget
                                .map_or_else(ReadAheadGauge::new, ReadAheadGauge::with_budget);
                            let options = ScanOptions::default()
                                .with_max_read_ahead_bytes(MAX_READ_AHEAD)
                                .with_max_fetch_tasks(max_fetch_tasks)
                                .with_cache_blocks(cache_blocks)
                                .with_read_ahead_gauge(Some(gauge.clone()));
                            for (order, expected) in [
                                (IterationOrder::Ascending, &ascending),
                                (IterationOrder::Descending, &descending),
                            ] {
                                let options = options.clone().with_order(order);
                                assert_eq!(
                                    &scan(&db, range.clone(), &options, None).await,
                                    expected,
                                    "{range:?} {order:?} tasks={max_fetch_tasks} \
                                     cache_blocks={cache_blocks} block_cache={block_cache}"
                                );
                            }
                            // A seek past the rows fetched so far, in an ascending scan.
                            if ascending.len() > 2 {
                                let seek = &ascending[ascending.len() * 2 / 3].0;
                                let mut expected = vec![ascending[0].clone()];
                                expected
                                    .extend(ascending.iter().filter(|(k, _)| k >= seek).cloned());
                                assert_eq!(
                                    scan(&db, range.clone(), &options, Some(seek)).await,
                                    expected,
                                    "seek {seek:?} in {range:?}"
                                );
                            }
                            // Every request is released, and the scan never held more than
                            // its bound: per SST iterator, `max_fetch_tasks` requests of at
                            // most the maximum plus one block, and the decoded block it reads.
                            // A budget lets it pass only by one request per SST iterator, of
                            // up to its share or one block, and the decoded block it reads.
                            assert_eq!(gauge.held(), 0);
                            let bound = budget.map_or(
                                sources * (max_fetch_tasks * (MAX_READ_AHEAD + 2048) + 2048),
                                |budget| budget + sources * (budget.min(MAX_READ_AHEAD) + 4096),
                            );
                            assert!(gauge.peak() <= bound, "{} > {bound}", gauge.peak());
                        }
                    }
                    db.close().await.unwrap();
                });
                Ok(())
            },
        )
        .unwrap();
}

/// The sources of the cell: L0 SSTs and sorted runs.
const CELL_L0: usize = 20;
const CELL_RUNS: u32 = 3;

/// Opens the cell's database, with the size-tiered compactor if `compactor`. The compactor
/// compacts each 4 L0 SSTs into a new sorted run, and merges no fewer than 4 sorted runs.
async fn open_cell(path: &str, object_store: Arc<dyn ObjectStore>, compactor: bool) -> Db {
    let settings = Settings {
        manifest_poll_interval: Duration::from_millis(10),
        l0_max_ssts: 64,
        l0_max_ssts_per_key: 64,
        compactor_options: None,
        ..Settings::default()
    };
    let builder = Db::builder(path, object_store.clone())
        .with_settings(settings)
        .with_sst_block_size(SstBlockSize::Block1Kib)
        .with_merge_operator(Arc::new(ConcatMerge));
    let builder = if compactor {
        let options = CompactorOptions {
            poll_interval: Duration::from_millis(1),
            commit_compacted_interval: Duration::from_millis(1),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(1),
                ..Default::default()
            }),
            ..Default::default()
        };
        builder.with_compactor_builder(
            CompactorBuilder::new(path, object_store)
                .with_scheduler_supplier(Arc::new(SizeTieredCompactionSchedulerSupplier::new()))
                .with_options(options),
        )
    } else {
        builder
    };
    builder.build().await.unwrap()
}

/// A key of `tenant`, a one-byte prefix.
fn cell_key(tenant: u8, n: u32) -> Bytes {
    let mut key = vec![tenant];
    key.extend_from_slice(&n.to_be_bytes());
    Bytes::from(key)
}

/// The rows of `tenant` in the sorted runs, and its updates in each L0 SST.
fn cell_rows(tenant: u8) -> (u32, u32) {
    match tenant {
        b'l' => (1200, 6),
        b'h' => (1200, 120),
        _ => (60, 2),
    }
}

async fn flush_memtable(db: &Db) {
    let options = FlushOptions {
        flush_type: FlushType::MemTable,
    };
    db.flush_with_options(options).await.unwrap();
}

#[test]
fn budgets_hold_for_tenants_of_a_cell_of_l0_ssts_and_sorted_runs() {
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let path = "/tmp/budgets_hold_for_tenants_of_a_cell";
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let tenants = [b'a', b'h', b'l', b'z'];
        let mut model: BTreeMap<Bytes, Bytes> = BTreeMap::new();

        // Each sorted run holds a third of each tenant's rows, interleaved by key.
        let db = open_cell(path, object_store.clone(), true).await;
        for run in 0..CELL_RUNS {
            for flush in 0..4 {
                for tenant in tenants {
                    let rows = (0..cell_rows(tenant).0)
                        .filter(|n| n % CELL_RUNS == run && (n / CELL_RUNS) % 4 == flush);
                    for n in rows {
                        let value = Bytes::from(vec![n as u8 ^ run as u8; 64]);
                        db.put(cell_key(tenant, n), &value).await.unwrap();
                        model.insert(cell_key(tenant, n), value);
                    }
                }
                flush_memtable(&db).await;
            }
            tokio::time::timeout(Duration::from_secs(30), async {
                while !db.manifest().l0().is_empty() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("the compactor did not drain L0");
        }
        db.close().await.unwrap();

        // Each L0 SST holds updates over each tenant's range: values, tombstones and merge
        // operands.
        let db = open_cell(path, object_store, false).await;
        for flush in 0..CELL_L0 as u32 {
            for tenant in tenants {
                let (rows, updates) = cell_rows(tenant);
                for i in 0..updates {
                    let key = cell_key(tenant, (i * (rows / updates) + flush * 7) % rows);
                    match (i + flush) % 10 {
                        0 => {
                            db.delete(&key).await.unwrap();
                            model.remove(&key);
                        }
                        1 => {
                            let operand = Bytes::from(vec![flush as u8; 8]);
                            db.merge(&key, &operand).await.unwrap();
                            let base = model.get(&key).cloned().unwrap_or_default();
                            let mut merged = BytesMut::from(base.as_ref());
                            merged.extend_from_slice(&operand);
                            model.insert(key, merged.freeze());
                        }
                        _ => {
                            let value = Bytes::from(vec![flush as u8; 64]);
                            db.put(&key, &value).await.unwrap();
                            model.insert(key, value);
                        }
                    }
                }
            }
            flush_memtable(&db).await;
        }
        let manifest = db.manifest();
        assert_eq!(manifest.l0().len(), CELL_L0);
        assert_eq!(manifest.compacted().len(), CELL_RUNS as usize);
        let sources = CELL_L0 + CELL_RUNS as usize;

        // Budgets from more than a request per source to less than a block per source.
        for tenant in [b'l', b'h'] {
            let range = cell_key(tenant, 0)..cell_key(tenant + 1, 0);
            let ascending: Vec<(Bytes, Bytes)> = model
                .range(range.clone())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let mut descending = ascending.clone();
            descending.reverse();
            let mut uncapped = [0; 2];
            for budget in [None, Some(256 * 1024), Some(16 * 1024), Some(1)] {
                let orders = [
                    (IterationOrder::Ascending, &ascending),
                    (IterationOrder::Descending, &descending),
                ];
                for (direction, (order, expected)) in orders.into_iter().enumerate() {
                    let gauge =
                        budget.map_or_else(ReadAheadGauge::new, ReadAheadGauge::with_budget);
                    let options = ScanOptions::default()
                        .with_max_read_ahead_bytes(MAX_READ_AHEAD)
                        .with_max_fetch_tasks(4)
                        .with_read_ahead_gauge(Some(gauge.clone()))
                        .with_order(order);
                    let bounds = (
                        Included(range.start.clone()),
                        Bound::Excluded(range.end.clone()),
                    );
                    assert_eq!(
                        &scan(&db, bounds, &options, None).await,
                        expected,
                        "tenant {tenant} {order:?} budget {budget:?}"
                    );
                    assert_eq!(gauge.held(), 0);
                    // The scan passes its budget only by one request per SST iterator that it
                    // waits on, of up to the iterator's share or one block. A budget below what
                    // the scan holds without one cuts what it holds.
                    let peak = gauge.peak();
                    let bound = budget.map_or(sources * 4 * (MAX_READ_AHEAD + 2048), |budget| {
                        budget + sources * (budget.min(MAX_READ_AHEAD) + 2048)
                    });
                    assert!(
                        peak <= bound,
                        "tenant {tenant} {order:?} budget {budget:?}: {peak} > {bound}"
                    );
                    match budget {
                        None => uncapped[direction] = peak,
                        Some(budget) if budget <= 16 * 1024 => {
                            assert!(peak < uncapped[direction], "{peak} {uncapped:?}");
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        db.close().await.unwrap();
    });
}
