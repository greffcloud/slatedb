//! End-to-end scans with automatic read-ahead (`ScanOptions::max_read_ahead_bytes`), compared
//! with a `BTreeMap` model.
//!
//! The data spans the memtable, several L0 SSTs and sorted runs of several SSTs, with tombstones
//! and merge operands. Each case runs with the block cache on or off, and each scan with and
//! without `cache_blocks`, in both directions, with one or more fetch tasks.

#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::ops::Bound::{self, Included, Unbounded};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};
use slatedb::config::{
    CompactionWorkerOptions, CompactorOptions, ReadAheadGauge, ScanOptions, Settings,
    SizeTieredCompactionSchedulerOptions,
};
use slatedb::object_store::{memory::InMemory, ObjectStore};
use slatedb::size_tiered_compaction::SizeTieredCompactionSchedulerSupplier;
use slatedb::{
    CompactorBuilder, Db, IterationOrder, MergeOperator, MergeOperatorError, SstBlockSize,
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
        l0_sst_size_bytes: 8 * 1024,
        l0_max_ssts: 10_000,
        l0_max_ssts_per_key: 10_000,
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
    db.flush().await.unwrap();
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
                            Op::Flush => db.flush().await.unwrap(),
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
                        for (max_fetch_tasks, cache_blocks) in [(1, false), (3, true), (3, false)] {
                            let gauge = ReadAheadGauge::new();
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
                            // most the maximum plus one block.
                            assert_eq!(gauge.held(), 0);
                            let bound = sources * max_fetch_tasks * (MAX_READ_AHEAD + 2048);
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
