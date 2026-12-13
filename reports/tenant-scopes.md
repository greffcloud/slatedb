# Tenant scopes in a shared SlateDB

Keep a single tree. Use tenant keys to limit visibility and version retention.
Use file size to control how much unrelated data each checkpoint can keep.
Leave the file size configurable. A target cannot guarantee a maximum.

See the [operating guide](../docs/tenant-scopes.md) for scope rules, recovery and rollout.

## Scoped transactions

The [transaction samples](tenant-transactions.csv) compare equal numbers of open transactions.
Each round writes four keys per tenant, with 16 rounds and no compression. Start transactions
after round one. Check key zero for each pin and each tenant after the last flush.
Use the build below. Run `tenant_scopes 12 transactions` twice. Each run alternates the order
of the two modes. These are medians of 24 trials on the same three cores. Host load varied.

| Tenants | Value | Pinned | Global MB | Scoped MB | Global flush ms | Scoped flush ms |
|---:|---:|---:|---:|---:|---:|---:|
| 128 | 4096 B | 1 | 34.78 | 2.42 | 60.96 | 32.89 |
| 128 | 4096 B | 16 | 34.78 | 6.25 | 60.46 | 32.85 |
| 128 | 4096 B | 128 | 34.78 | 34.78 | 58.70 | 61.76 |
| 1024 | 128 B | 1 | 10.30 | 0.69 | 60.79 | 39.19 |

MB counts the bytes in live tables after a single flush. It excludes obsolete objects and
process memory. With all tenants pinned, the median paired flush ratio was 1.001.
The two runs disagreed on the direction of the time difference. Expect no space saving there.
With one pin and four flushes, the median wait for shared compaction fell from 27.5 to 4.8 ms.
That wait starts after the last flush and includes polling. It does not measure write stalls.

For the first row, submitting a batch cost 593 vs 600 ns per key. In 16 separate runs without
pins, submission cost 576 vs 575 ns for 128-byte values and 572 vs 568 ns for 4 KiB values.
Peak RSS across the entire transaction suite was 231 to 233 MiB. Both modes ran in one process.
These in-memory trials measure neither network latency nor the RSS of an individual tenant.

## What the prototype changes

* A tenant handle adds a fixed 32-byte prefix to relative keys. This matches Offscript volumes.
  Greff needs a mapping for its existing keys before it can use this API.
  A raw database handle still has full access. The prefix gives no object-level isolation.
* The writer, WAL, sequence, memtable, and compactor serve all tenants.
  Opening a handle adds no registry entry, thread, or persistent metadata.
  The handle borrows the database. A 40-byte volume key fits on the stack for point reads.
* A tenant snapshot registers its prefix and sequence. A scan keeps the registration alive.
  A flush takes the oldest global snapshot, transaction and durability limit.
  It sorts earlier tenant pins once, keeps the oldest per prefix, and reuses them on retries.
  Each retention iterator walks the sorted list forward. A seek resets its cursor.
  For P pins and K keys, planning costs O(P log P) and the pass costs O(P + K).
* The manifest still records the conservative minimum. The embedded quiet compactor can use
  the local pins when the writer epoch and minimum agree. It caps the limit at the published
  sequence. External jobs, resumed jobs and merge operators keep the conservative rule.
  Tenant transactions now use the same local retention rules as snapshots.
  The writer still tracks conflicts across the database.
* A durable checkpoint uses the earlier prefix prototype in 678a61d4. It can publish other
  tenants' pending data. It keeps whole intersecting files until the last reference goes away.
  A live snapshot controls which versions SlateDB keeps in a new file. These costs differ.

## Measurements

[Source](../slatedb/examples/tenant_scopes.rs) and [raw samples](tenant-scopes.csv).
Each result is the median of 16 runs. Each pair of runs reverses order.
The test used an AMD Ryzen 9 7950X, CPUs 9 to 11, two Tokio workers, and an in-memory store.
Other workloads shared the host. The WAL was enabled. Compression, the block cache, and GC
were off. Timings exclude real storage and network latency. Live bytes count the SST files
in the current manifest. Superseded files awaiting GC can add to disk use.

### Live snapshots

Each tenant updates four 4 KiB pages in 16 rounds. Take snapshots after the first batch.
The raw case holds one database snapshot at that same sequence. Publish one L0 at the end.

| Snapshots out of 128 tenants | Global bytes | Scoped bytes | Reduction |
|---|---:|---:|---:|
| None | 2,169,638 | 2,169,638 | 0% |
| One idle tenant | 34,526,732 | 2,169,638 | 93.7% |
| One active tenant | 34,781,507 | 2,424,338 | 93.0% |
| 16 active tenants | 34,781,507 | 6,246,707 | 82.0% |
| All tenants | 34,781,507 | 34,781,507 | 0% |

For one active pin, the median flush took 43.1 ms globally and 24.2 ms with scopes.
With four publications and one shared compaction, live bytes fell from 34,782,476 to 2,425,156.
We waited for an empty L0 and a populated sorted run. We checked both old and current values.

### Durable checkpoints

Use 1,024 tenants with four 128-byte values each. One tenant holds a live snapshot.
After publication, save a durable checkpoint for that same tenant. The three scoped layouts
use the same retention code. The shard experiment uses the existing 256 KiB L0 target.

| Layout | SSTs | Live bytes | Manifest bytes | Pinned bytes | Save, µs |
|---|---:|---:|---:|---:|---:|
| Shared | 1 | 685,615 | 506 | 685,615 | 131.5 |
| Shared with shards | 3 | 686,295 | 1,050 | 234,975 | 120.5 |
| Segment per tenant | 1,024 | 1,005,647 | 319,802 | 10,268 | 4,315 |

Segments gave the smallest pin and the fastest uncached point reads in this test.
The extra files increased manifest size and publication work. A shard may contain several
tenants. The 128-tenant idle case pinned 271,462 bytes with shards and 17,242 with segments.
These figures describe a single flush. Later compaction can change all file boundaries.

### Common path

Write 128 batches of 128 keys with no snapshots. Flush the WAL once after the last batch.
Time submissions separately from durability. Read 32,768 current values from the memtable.
The raw and tenant APIs used the same executable and physical keys.

| Value | Raw write, ns/key | Tenant write | Raw get, ns | Tenant get |
|---|---:|---:|---:|---:|
| 128 B | 588.5 | 596 | 1,389 | 1,381.5 |
| 4 KiB | 600 | 585 | 1,408.5 | 1,393.5 |

This comparison isolates the API cost. It cannot establish zero overhead against an older build.
The small differences changed across runs. With one live pin and 128 tenants, median batch
submission cost rose from 588 to 615 ns per key. The flush saved more time than that increase.

## Attachment experiment

[Samples](tenant-attach.csv) cover an existing destination with a neighboring tenant.
Stop the source writer after it saves a checkpoint. Keep the checkpoint alive.
Both methods open the checkpoint reader, check for an empty destination range, flush the
destination WAL and read the last page. The eager method copies every page in batches of 128.
The lazy method saves a checkpoint ID and reads a missing page from the checkpoint.
After timing the first read, overwrite the page and flush it. Verify the new value, unchanged
source page and unchanged neighbor. The run excludes source publication and routing.

| Volume | Eager through first read | Lazy through first read | Lazy overwrite and flush |
|---|---:|---:|---:|
| 64 KiB | 235.5 µs | 122.5 µs | 30 µs |
| 16 MiB | 39,114 µs | 587.5 µs | 37.5 µs |

This example measures a single base and fixed pages. It makes no crash safety claim.
The example owns its range and uses one object store. It has no delete or range merge.
It uses a separate reader for the experiment. A production attachment should share the
destination reader and caches. Do not add a permanent reader per tenant.

### Before a writable attach API

1. Acquire a source reference that survives loss of the source process. Bind the origin,
   tenant prefix and checkpoint ID. Reserve the destination range and reject collisions.
2. Publish the reference in the destination manifest at a destination sequence. Treat the
   base as visible from that sequence. Source sequence numbers cannot order local writes.
   Preserve deletes and expiry across local misses. Snapshots before attachment see no base.
3. Let shared compaction replace imported ranges. Keep original file references for unchanged
   ranges on the next move. Release a hold only when no live or saved view needs that file.
4. Require a separate ownership decision before accepting writes. Test both sides of every
   durable transition with process failure and retry. A checkpoint alone grants no write lease.

## Reproduction

Use the fork at this revision. Run the example once with 16 as its argument, then again with
16 and attach. The two CSV files contain two groups of eight repetitions. The host used
Rust 1.99.0 with the Offscript build wrapper and a temporary release profile at optimization
level 2 with 64 code generation units. No default features were active in the benchmark.
The commands below use the normal SlateDB workspace.

```sh
export CARGO_PROFILE_RELEASE_OPT_LEVEL=2 CARGO_PROFILE_RELEASE_CODEGEN_UNITS=64
cargo build --release --locked -p slatedb --no-default-features --example tenant_scopes
taskset -c 9,10,11 target/release/examples/tenant_scopes 16
taskset -c 9,10,11 target/release/examples/tenant_scopes 16 attach
```

## Checks after hardening

At 9fc98974, 783 optimized library tests passed with Foyer. The selection included the
readers, transaction manager, snapshots, flush, compaction, mirror, checkpoint and GC paths.
Six race and recovery cases passed 30 additional runs each. The checkpoint test blocks
both reservation writes until both callers have looked up the same token.
The default library build check and the tenant documentation example passed.

A separate local process test used one filesystem database for 20 cycles. Each cycle wrote
two tenants, saved one tenant and then overwrote its value. Each value occupied 4096 bytes.
After the new write reported durability, the parent sent SIGKILL to the writer. A new process
retried with the saved token. It checked the original manifest ID, both live values, the old
value and the absence of the neighbor in the checkpoint. All 20 cycles passed.

The test used the quiet embedded compactor with a 50 ms poll interval. An initial control
with compaction disabled filled the default eight L0 slots and stalled in cycle five.
Keep compaction running. These checks cover process death on local disk. Power loss and
remote object store failures need separate validation.

## Original prototype checks

All five tenant tests and five prefix checkpoint tests passed. The wider selection covered
410 tests. With Foyer, the competing segment drain test sometimes reached its 10-second limit.
Without the cache, the blob test expected a cache hit on the second read.
Each configuration passed 409 tests. Both failures also occurred on parent 678a61d4.
