# Namespaces and segments

A cell owns one SlateDB writer or reader. Give each application a handle for its authorized
namespace. `cell.main()` is exactly `cell.namespace(0)`. It has no extra access.
Use stable, unique `u64` IDs. Check for collisions if you derive IDs from longer names.

## One layout

Every namespace starts in segment zero. Each segment has a tree of SSTs that can contain
many namespaces. A new segment needs no configuration. The first writes create its state.
Use the default for volumes. A time series service can select a segment per day.

```rust
let cell = Cell::open(path, store).await?;
let metrics = cell.namespace(42);
metrics.put(b"config", config).await?.await_durable().await?;
metrics.segment(20261213).put(b"cpu", value).await?.await_durable().await?;

let mut snapshot = metrics.snapshot()?;
let config = snapshot.get(b"config").await?;
snapshot.select_segment(20261213);
let today = snapshot.get(b"cpu").await?;
```

Use `Db::builder(path, store).with_settings(settings).build_cell().await?` for custom settings.
Each scan and seek stays in the selected segment and namespace. A batch or transaction can
switch segments with `select_segment`. Its writes commit atomically within the original namespace.

## Key encoding

The application supplies only its relative key, which can be empty. Put tree or table IDs there.
All keys use the same field order.

| Field | Encoding |
| --- | --- |
| Segment width | One byte in the range 0 to 8 |
| Segment ID | The shortest big-endian payload of that width |
| Namespace ID | Eight bytes, big-endian |
| Relative key | Remaining bytes |

Segment zero has no payload. Its entire prefix is `00`. The prefix for segment 1 is `01 01`.
Segment 256 uses `02 01 00`. The width sorts IDs in numeric order and prevents nested prefixes.
The decoder rejects leading zeros, invalid widths and truncated IDs. No row has an optional field.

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
  It reserves all prospective files in one manifest update and writes them one at a time.
  Each file has a temporary GC hold. Publication replaces the holds with one checkpoint.
  Concurrent flushes can advance the shared base. Without a WAL the writer flushes shared data.
* Use `DbReaderMode::Checkpoint(id)` and `build_cell()` to read the saved version.
  A writable clone keeps the original namespace ID and segment IDs. Shared SSTs can retain
  other namespaces' bytes until the last reference expires.
* Keep the checkpoint alive until dependent operations finish. Delete it through `Admin`.
  See the [checkpoint lifecycle](tenant-scopes.md#save-a-volume) for expiry and retry rules.

## Limits and upgrades

Keep `dangerously_get_raw_db_handle()`, admin access and object store access in trusted code.
They bypass the namespace API. Applications share the WAL, memory budget, compactor and
backpressure. No namespace gets its own worker. [Local spill](pressure-spill.md) can serve
rows from multiple segments in a single file until the uploader drains it.

The manifest reserves `slatedb.namespace.v2` as the routing name. Both builders reject
incompatible opens before WAL replay. The low-level `Db` API remains available for legacy
databases. The two experimental v1 cell formats require an offline copy using the old reader.
Stop writers, open the source with its original API and create a separate cell. Copy relative
keys to the chosen namespaces and segments. Preserve any expiry metadata. Flush, reopen and
verify the destination before switching clients.

## Measurements

The `namespace_layouts` example compares `main` and `eight` with the same application keys.
The first uses segment zero for all days. The second uses one segment per day.
The old writer at `f793aef4` used `single` and `segmented` for these workloads.

| Median | Old single | Main | Old eight | Eight |
| --- | ---: | ---: | ---: | ---: |
| Submit four writes before durability | 3.45 µs | 3.55 µs | 3.54 µs | 3.39 µs |
| Point read after publication | 4.19 µs | 4.17 µs | 3.76 µs | 3.72 µs |
| Checkpoint after publication | 67 µs | 66 µs | 93 µs | 99 µs |
| Checkpoint with pending rows | 113 µs | 116 µs | 2,550 µs | 189 µs |

Each process used one CPU, a current-thread Tokio runtime and an in-memory object store.
The example disables compression, compaction, periodic flush and GC. Each column covers
three processes, each with one warmup and eleven measured trials. The benchmark writes
four 4 KiB values per namespace per day across 128 namespaces and eight days.
It rewrites one key per namespace per day and flushes the WAL before the second checkpoint.
Only eight of the 1,024 pending rows belong to the selected namespace.
Eight segments require eight private files in this test. Remote latency can dominate that cost.

A separate size check used the same 4,096 rows and varied only the leading segment bytes
in the built-in WAL. No segment bytes gave 16,891,272 bytes. A single zero byte per key gave
16,891,546 bytes. Eight zero bytes per key gave 16,893,464 bytes. Block prefix compression
removes most repetitions. These counts do not apply to an external WAL codec.
