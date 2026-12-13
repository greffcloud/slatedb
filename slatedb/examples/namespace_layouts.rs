//! Compare the old 32-byte scopes with single and segmented namespace layouts.
//! Use an in-memory store, one shared WAL and the same application keys in each trial.
use bytes::Bytes;
use slatedb::{
    config::{FlushOptions, FlushType},
    object_store::memory::InMemory,
    Db, NamespaceLayout, Settings, WriteBatch,
};
use std::{sync::Arc, time::Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    Legacy,
    Single,
    Segmented,
}

async fn trial(mode: Layout, namespaces: usize, size: usize, keys: usize) -> Result<()> {
    let builder = Db::builder("bench", Arc::new(InMemory::new())).with_settings(Settings {
        compression_codec: None,
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        l0_sst_size_bytes: 128 << 20,
        max_unflushed_bytes: 256 << 20,
        ..Default::default()
    });
    let old;
    let cell;
    let (db, owner) = if mode == Layout::Legacy {
        old = builder.build().await?;
        (&old, None)
    } else {
        let layout = if mode == Layout::Single {
            NamespaceLayout::Single
        } else {
            NamespaceLayout::Segmented
        };
        cell = builder.build_cell(layout).await?;
        (cell.dangerously_get_raw_db_handle(), Some(&cell))
    };
    let ids = (0..namespaces as u64)
        .map(|id| {
            let mut bytes = [0; 32];
            bytes[..8].copy_from_slice(&id.to_be_bytes());
            bytes
        })
        .collect::<Vec<_>>();
    let segment = |day| if mode == Layout::Segmented { day } else { 0 };
    let mut samples = Vec::with_capacity(namespaces * 8);
    let value = Bytes::from(vec![3; size]);
    for day in 0..8u64 {
        for (ns, id) in ids.iter().enumerate() {
            let start = Instant::now();
            if let Some(c) = owner {
                let mut batch = c.namespace(ns as u64).segment(segment(day))?.batch();
                for k in 0..keys {
                    batch.put(&((day << 32) + k as u64).to_be_bytes(), value.clone())?;
                }
                batch.commit().await?;
            } else {
                let mut batch = WriteBatch::new();
                for k in 0..keys {
                    batch
                        .tenant(*id)
                        .put(&((day << 32) + k as u64).to_be_bytes(), value.clone())?;
                }
                db.write(batch).await?;
            }
            samples.push(start.elapsed().as_nanos());
        }
    }
    let start = Instant::now();
    db.flush().await?;
    let wal = start.elapsed().as_micros();
    let start = Instant::now();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    let publish = start.elapsed().as_micros();
    let start = Instant::now();
    let cut = match owner {
        Some(c) => c.namespace(0).checkpoint(None).await?,
        None => db.tenant(ids[0]).checkpoint(None).await?,
    };
    let checkpoint = start.elapsed().as_micros();
    let state = db.checkpoint_state(cut.id).await?;
    let files = state.manifest().all_sst_views().count();
    let total = db
        .manifest()
        .all_sst_views()
        .map(|v| v.estimate_size())
        .sum::<u64>();
    let start = Instant::now();
    for day in 0..8u64 {
        let key = (day << 32).to_be_bytes();
        for (ns, id) in ids.iter().enumerate() {
            let actual = match owner {
                Some(c) => {
                    c.namespace(ns as u64)
                        .segment(segment(day))?
                        .get(key)
                        .await?
                }
                None => db.tenant(*id).get(key).await?,
            };
            assert_eq!(actual.unwrap().len(), size);
        }
    }
    let read = start.elapsed().as_nanos() / samples.len() as u128;
    // Change one key per namespace in each day. Time a checkpoint after WAL durability.
    for day in 0..8u64 {
        let key = (day << 32).to_be_bytes();
        for (ns, id) in ids.iter().enumerate() {
            match owner {
                Some(c) => {
                    c.namespace(ns as u64)
                        .segment(segment(day))?
                        .put(&key, value.clone())
                        .await?
                }
                None => db.tenant(*id).put(&key, value.clone()).await?,
            };
        }
    }
    db.flush().await?;
    let start = Instant::now();
    let dirty = match owner {
        Some(c) => c.namespace(0).checkpoint(None).await?,
        None => db.tenant(ids[0]).checkpoint(None).await?,
    };
    let dirty_us = start.elapsed().as_micros();
    let dirty_files = db
        .checkpoint_state(dirty.id)
        .await?
        .manifest()
        .all_sst_views()
        .count();
    samples.sort_unstable();
    let n = samples.len();
    let p50 = samples[n / 2];
    let p99 = samples[n * 99 / 100];
    println!(
        "{mode:?},{namespaces},{size},{keys},{p50},{p99},{wal},{publish},{checkpoint},\
         {files},{total},{read},{dirty_us},{dirty_files}"
    );
    db.close().await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    println!(
        "mode,namespaces,size,keys,p50_ns,p99_ns,wal_us,publish_us,\
              cut_us,cut_files,sst_estimate,read_ns,dirty_us,dirty_files"
    );
    if let Some(layout) = std::env::args().nth(1) {
        let mode = match layout.as_str() {
            "legacy" => Layout::Legacy,
            "single" => Layout::Single,
            "segmented" => Layout::Segmented,
            _ => return Err("expected legacy, single or segmented".into()),
        };
        for _ in 0..12 {
            trial(mode, 128, 4096, 4).await?;
        }
        return Ok(());
    }
    let modes = [Layout::Legacy, Layout::Single, Layout::Segmented];
    for rep in 0..7 {
        for (ns, size, keys) in [(512, 128, 8), (128, 4096, 4), (32, 65536, 1)] {
            for i in 0..3 {
                trial(modes[(i + rep) % 3], ns, size, keys).await?;
            }
        }
    }
    Ok(())
}
