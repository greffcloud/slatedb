# Namespaces and segments

Open a writer with `Db` or a reader with `DbReader`. Only trusted code should hold either owner.
Pass each application a handle for its authorized namespace. The owner does no unscoped reads
or writes. `db.main()` is exactly `db.namespace(0)`. It has no extra access.
Use stable, unique `u64` IDs. Check for collisions if you derive IDs from longer names.

## One layout

Every namespace starts in segment zero. Each segment has a tree of SSTs that can contain
many namespaces. A new segment needs no configuration. The first writes create its state.
Use the default for volumes. A time series service can select a segment per day.

```rust
let db = Db::open(path, store).await?;
let metrics = db.namespace(42);
metrics.put(b"config", config).await?.await_durable().await?;
metrics.segment(20261213).put(b"cpu", value).await?.await_durable().await?;

let mut snapshot = metrics.snapshot()?;
let config = snapshot.get(b"config").await?;
snapshot.select_segment(20261213);
let today = snapshot.get(b"cpu").await?;
```

Use `Db::builder(path, store).with_settings(settings).build().await?` for custom settings.
Each scan and seek stays in the selected segment and namespace. A batch or transaction can
switch segments with `select_segment`. Its writes commit atomically within the original namespace.

## Key encoding

The application supplies only its relative key, which can be empty. Put tree or table IDs there.
All keys use the same field order.

| Bytes | Field | Encoding |
| --- | --- | --- |
| 0–7 | Segment ID | Big-endian `u64` |
| 8–15 | Namespace ID | Big-endian `u64` |
| 16 onward | Relative key | Application bytes |

Segment zero uses eight zero bytes. The two fixed fields sort in numeric order.
A segment prefix spans eight bytes. A point key needs all sixteen routing bytes.

The shared memtable, conflict detector and WAL need the segment before an SST exists.
An object path alone cannot distinguish two segments with the same namespace and relative key.
A flush routes each segment to separate SSTs. The manifest associates files with their segments.
The block encoder compresses repeated key prefixes in the built-in WAL and in data SSTs.
An external WAL receives complete keys. It must preserve sequence order and batch atomicity.

## Retain a version

* A writer snapshot or transaction pins one sequence across all segments in that namespace.
  Its iterators keep the pin alive. External compaction jobs can still use a global minimum.
* `namespace.checkpoint_with_token(token, lifetime)` saves the whole namespace, including when
  the handle selects a specific segment. Persist a fresh UUID before the first attempt.
  Retry with that UUID only while the checkpoint exists. The first successful cut wins.
* With a WAL, the writer samples the committed sequence and memtables once. It projects the
  base manifest and saves up to one private SST per segment with pending rows for the namespace.
  It reserves all prospective files in one manifest update. It uploads separate SSTs in parallel.
  All checkpoints share a pool of `l0_flush_parallelism` slots per writer, separate from normal
  flushes. Each checkpoint holds one slot and uses spare slots without waiting for them.
  The writer checks WAL durability once before it publishes the complete view.
  Each file has a temporary GC hold. Publication replaces the holds with one checkpoint.
  Concurrent flushes can advance the shared base. Without a WAL the writer flushes shared data.
* Set `mode` to `DbReaderMode::Checkpoint(id)`. Open the reader with
  `DbReader::builder(path, store).with_reader_mode(mode).build().await?`.
  A writable clone keeps the original namespace ID and segment IDs. Shared SSTs can retain
  other namespaces' bytes until the last reference expires.
* Keep the checkpoint alive until dependent operations finish. Delete it through `Admin`.
  See the [checkpoint lifecycle](tenant-scopes.md#save-a-volume) for expiry and retry rules.

## Limits and upgrades

Keep `dangerously_get_raw_db_handle()`, admin access and object store access in trusted code.
They bypass the namespace API. Applications share the WAL, memory budget, compactor and
backpressure. No namespace gets its own worker. [Local spill](pressure-spill.md) can serve
rows from multiple segments in a single file until the uploader drains it.

The manifest reserves `slatedb.namespace.v3` as the routing name. Both builders reject
incompatible opens before WAL replay. Existing fixed-width v3 databases need no data migration.
For the old unscoped API, use `RawDb`, `RawDbReader` and their builders. Only those builders
accept custom segment extractors. Keep the original extractor when opening a legacy store.
Legacy 32-byte tenant keys still work through `RawDb::tenant`.

A move from legacy keys or the experimental v1 and variable-width v2 layouts requires a copy.
Changing only the manifest name can misroute rows.
Stop writers, open the source with its original API and create a separate database. Copy relative
keys to the chosen namespaces and segments. Preserve any expiry metadata. Flush, reopen and
verify the destination before switching clients.

## Measurements

The `namespace_layouts` example compares `main` and `eight` with the same application keys.
The first uses segment zero for all days. The second uses one segment per day.
The comparison uses the variable-width layout at `da66c222` and the fixed-width layout.

| Median | Main v2 | Main v3 | Eight v2 | Eight v3 |
| --- | ---: | ---: | ---: | ---: |
| Submit four writes before durability | 3.55 µs | 3.54 µs | 3.34 µs | 3.39 µs |
| Flush the built-in WAL | 9.50 ms | 9.47 ms | 4.36 ms | 4.44 ms |
| Point read after publication | 4.12 µs | 4.17 µs | 3.73 µs | 3.74 µs |
| Checkpoint after publication | 66.5 µs | 67 µs | 98 µs | 98 µs |
| Checkpoint with pending rows | 118 µs | 116 µs | 189 µs | 188 µs |

Each process used one CPU, a current-thread Tokio runtime and an in-memory object store.
The example disables compression, compaction, periodic flush and GC. Each column covers
four processes, each with one warmup and eleven measured trials. The benchmark writes
four 4 KiB values per namespace per day across 128 namespaces and eight days.
It rewrites one key per namespace per day and flushes the WAL before the second checkpoint.
Only eight of the 1,024 pending rows belong to the selected namespace.
Eight segments require eight private files in this test. These timings predate parallel uploads.

### Parallel uploads

A separate test used 128 namespaces with eight pending 4 KiB rows each. It flushed the WAL
and timed one namespace checkpoint. The in-memory store delayed each PUT by 4 ms.
The table shows medians from eleven trials after one warmup. Times include manifest writes.

| Segments | One slot | Two slots | Four slots | Eight slots |
| --- | ---: | ---: | ---: | ---: |
| Eight | 56.3 ms | 35.9 ms | 25.7 ms | 20.6 ms |
| One | 20.5 ms | — | 20.4 ms | — |

Without the delay, eight segments took 122 µs with one slot and 124 µs with four.
The test measures overlap under simulated latency. Actual storage costs depend on the backend.

### Space in segment zero

Separate tests changed only the segment bytes. They used 128 namespaces and eight-byte
application keys. Each size test gave the same result in three runs.

| Storage | Rows | Value | v2 bytes | v3 bytes | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| One SST | 8,192 | 4 KiB | 34,399,523 | 34,522,395 | +0.36% |
| One SST | 65,536 | 128 B | 10,151,560 | 10,215,998 | +0.63% |
| Built-in WAL | 4,096 | 4 KiB | 16,891,546 | 16,893,464 | +0.011% |
| Greff WAL | 4,096 | 4 KiB | 16,933,139 | 16,936,208 | +0.018% |
| Greff WAL | 4,096 | 128 B | 710,656 | 739,328 | +4.04% |

The SST tests used 4 KiB blocks. Each 4 KiB value took a separate block.
Each block needed seven more data bytes and about eight more index bytes.
The Greff test used the batch codec at Blobtree `2f75ccd75` with four pseudorandom values
per batch. The 128-byte values kept the batch below the 4 KiB LZ4 threshold.
The counts exclude transport framing and replication.

The memtable counts seven more bytes per entry. The 17-byte and 24-byte keys occupied
the same heap size class in five runs with glibc. Other key sizes can cross a boundary.
For example, twelve-byte application keys needed sixteen more heap bytes per entry.
