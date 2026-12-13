# Namespaces

A cell owns one SlateDB writer or reader. The owner gives each application a handle for its
authorized namespace. `cell.main()` is exactly `cell.namespace(0)`. It has no extra access.
Use a stable, unique `u64` ID. Check for collisions if you derive IDs from longer names.

## Choose a layout at creation

| Layout | Physical key, in order | Use |
| --- | --- | --- |
| `Single` | namespace, key | Many volumes in one tree |
| `Segmented` | segment, namespace, key | Time series with one tree per day |

Both IDs use eight bytes in big-endian order. All values from zero through `u64::MAX` work.
The application supplies only the final key, which can be empty. Put tree or table IDs there.

In a segmented cell, the shared WAL and memtable carry complete keys. The flusher uses the
first eight bytes to route rows to separate SSTs. WAL replay uses the same bytes.
Each segment has its own tree of SSTs. Each SST keeps the full logical keys. Block encoding
can compress the common prefix. Namespaces within one segment can share SSTs and compaction.
The default segment in this layout has ID zero. A single-tree cell omits the segment bytes.

```rust
let cell = Db::builder(path, store).build_cell(NamespaceLayout::Segmented).await?;
let metrics = cell.namespace(42);
let day = metrics.segment(20261213)?;
day.put(b"cpu", value).await?.await_durable().await?;

let mut snapshot = metrics.snapshot()?;
snapshot.select_segment(20261212)?;
let yesterday = snapshot.get(b"cpu").await?;
snapshot.select_segment(20261213)?;
let today = snapshot.get(b"cpu").await?;
```

Use `Cell::open(path, store)` for the single-tree layout. A scan and its seeks stay in the
selected segment and namespace. A batch or transaction can switch segments with
`select_segment`. Its writes commit atomically within the original namespace.

## Retain a version

* A writer snapshot or transaction pins one sequence across all segments in that namespace.
  Its iterators keep the pin alive. External compaction jobs can still use a global minimum.
* `namespace.checkpoint_with_token(token, lifetime)` saves the whole namespace, including when
  the handle selects a specific segment. Persist a fresh UUID before the first attempt.
  Retry with that UUID only while the checkpoint exists. The first successful cut wins.
* With one tree and a WAL, SlateDB can save just the namespace's pending rows in a private SST.
  With explicit segments or without a WAL, it first publishes shared pending data if necessary.
  One manifest selects a range per segment at a common sequence. Concurrent commits can appear.
* Use `DbReaderMode::Checkpoint(id)` and `build_cell(layout)` to read the saved version.
  A writable clone keeps the original layout and namespace ID. Shared SSTs can keep other
  namespaces' bytes alive until the last reference expires. A checkpoint grants no raw access.
* Keep the checkpoint alive until dependent operations finish. Delete it through `Admin`.
  See the [checkpoint lifecycle](tenant-scopes.md#save-a-volume) for expiry and retry rules.

## Limits and upgrades

The owner controls `dangerously_get_raw_db_handle()`, admin access and object store access.
Only trusted code can hold these capabilities. They bypass the namespace API. Applications
share the WAL, memory budget, compactor and backpressure. No namespace gets its own worker.
Local spill supports `Single`. The builder rejects spill with explicit segments.

Legacy databases keep their [existing layout](tenant-scopes.md). The manifest records a cell's
layout in the extractor name. Both builders reject incompatible opens before WAL replay.
For an offline upgrade, stop writers, open the source with its original API and create a
separate cell. Copy relative keys to the chosen namespaces. Preserve any expiry metadata.
Flush, reopen and verify the destination before switching readers and writers.

## Cost on an in-memory store

The `namespace_layouts` example compares 32-byte legacy IDs with both cell layouts.
The main workload uses 128 namespaces, eight days and four 4 KiB values per batch.
Each day adds one batch per namespace. All modes write the same 16 MiB of values.
The single tree stores the day in the application key. The segmented layout uses the same
key and selects one segment per day. One segment therefore serves all 128 namespaces.

| Median | Legacy | Single | Segmented |
| --- | ---: | ---: | ---: |
| Submit a batch, before WAL durability | 3.46 µs | 3.46 µs | 3.56 µs |
| Point read after publication | 4.24 µs | 4.21 µs | 3.83 µs |
| Checkpoint after publication | 68 µs | 68 µs | 99 µs |
| Checkpoint with pending rows | 117 µs | 114 µs | 2,564 µs |
| SST references after publication | 1 | 1 | 8 |
| SST references with pending rows | 2 | 2 | 16 |

For the second checkpoint, the benchmark rewrites one key per namespace per day, then
flushes the WAL. This leaves 4 MiB pending. The single tree publishes eight rows for one
namespace. The segmented writer publishes all 1,024 rows before it selects the eight ranges.
Both views can retain whole shared files.

Each run used one CPU and a current-thread Tokio runtime. The benchmark disables compression,
periodic flush, compaction and GC. It excludes network and physical disk latency.
Run the example with `legacy`, `single` or `segmented` in a separate process for each layout.
These medians cover six processes per layout, each with one warmup and eleven measured trials.
The median WAL flush took 9.91 ms for legacy and 9.75 ms for single. Segmented times ranged
from 4.26 to 14.75 ms. Avoid inferring a WAL speedup from these measurements.

Without an argument, the example rotates the three layouts. It also tests 512 namespaces
with 128-byte values and 32 namespaces with 64 KiB values. Across 14 trials, single-tree
batch medians stayed within 2% of legacy for both sizes. Segmentation added about 9% to
the median for one 64 KiB value. The benchmark reuses the value buffer in each trial.
