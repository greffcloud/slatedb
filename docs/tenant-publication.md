# Tenant checkpoint measurements

A tenant can publish a checkpoint while a neighbor has pending writes.
The checkpoint adds up to one SST for the selected range. It leaves the live L0
and its WAL recovery position alone. See [tenant scopes](tenant-scopes.md) for the API.

These tests compare shared publication with a private SST on one shared Linux host.
Each process used four CPUs. Other jobs ran during the tests. Times include publication
of the checkpoint metadata. File sizes below count only SST data.

## Offscript with a synced local Greff WAL

A temporary test used Offscript at `91a43f200` with a local SlateDB override.
Each run opened a fresh local store on XFS with one synced WAL peer and two 8 MiB volumes.
It committed 4 MiB of random data to B and 4 KiB to A. Both writes had WAL acknowledgments.
The test saved A and opened a checkpoint reader. It checked A's bytes and B's absence.
Ten pairs alternated the order of the two checkpoint methods.

| Method | Median | Range | SST bytes | Live L0 sequence | Extra WAL records |
| --- | ---: | ---: | ---: | ---: | ---: |
| Shared prefix | 114.6 ms | 106–155 ms | 4,352,980 | 4 | 0 |
| Tenant | 73.6 ms | 72–142 ms | 4,663 | 0 | 0 |

In one separate trace, 12 file and directory syncs took 73 ms in a 76 ms tenant checkpoint.
This includes new directories and the reservation, SST, view and final manifest.
The live publisher still needs to write both volumes later. The byte counts measure work
at checkpoint time. They exclude that later work.

### Ordinary commit cost

The Offscript `measure_volume_commits` test compared SlateDB `551db87b` with this change.
It used ten alternating pairs, 16 rounds per case and repeated bytes. Each round waited
for all writers. The table gives the median of each run's upper middle sample.

| Concurrent writes | Base | With tenant publication |
| --- | ---: | ---: |
| 1 × 512 B | 5.666 ms | 5.675 ms |
| 1 × 4 KiB | 5.643 ms | 5.669 ms |
| 1 × 64 KiB | 5.707 ms | 5.672 ms |
| 8 × 4 KiB | 5.710 ms | 5.706 ms |

Every case produced 16 WAL records, including the eight-writer case.
These short runs do not establish a bound on rare delays or measure a remote quorum.

## SlateDB in memory

Build the `tenant_publication` example with optimization. Use a new process per mode.
The test used the `foyer` feature without default features. It disabled compression and GC.
It used the built-in WAL and waited for durability after every batch.
Run 12 trials per mode. Rotate the order. Set `PUBLICATION_SCOPED_FIRST=1` for half
of the isolated trials. The tables show medians across runs.

### Isolated checkpoint

The `isolated` mode varies the amount of pending data with compaction disabled.
Each trial starts with an empty database. A reader checks the last page of A and excludes B.

| A | B | Shared µs | Tenant µs | Shared bytes | Tenant bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| 4 KiB | 0 | 236 | 101 | 4,479 | 4,479 |
| 4 KiB | 1 MiB | 2,216 | 81 | 1,088,119 | 4,479 |
| 4 KiB | 16 MiB | 27,155 | 183 | 17,347,990 | 4,479 |
| 1 MiB | 16 MiB | 19,629 | 1,944 | 18,427,723 | 1,083,918 |

### Concurrent compaction

B overwrites 16 pages in each of 1,024 batches. A updates one page every 64 batches.
The writer requests 16 checkpoints of A in `shared` and `scoped` modes.
The `none` control makes the same writes. Checkpoint time includes queueing.
One embedded compactor uses 5 ms intervals. The L0 target is 1 MiB.
The database allows eight L0 files and 8 MiB of unflushed data. All runs reached eight files.

| Mode | B p50 | B p99 | B max | Checkpoint p50 | Checkpoint max | Peak RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| none | 49 µs | 138 µs | 244 µs | — | — | 89,734 |
| shared | 49 µs | 139 µs | 260 µs | 455 µs | 8,184 µs | 90,588 |
| scoped | 49 µs | 139 µs | 250 µs | 214 µs | 482 µs | 90,484 |

Each maximum above is the median of the run maxima. The worst single B commits took
334, 360 and 348 µs respectively. Every run had 1,041 WAL objects and 67,833,392 WAL bytes.
Peak RSS includes all objects in the memory store. It cannot predict steady-state cache use.

Repeat six times with `PUBLICATION_POLL_MS=50` to delay compaction. The median checkpoint
took 102 ms with shared publication and 180 µs with tenant publication.
The median longest B commit took 46, 46 and 45 ms respectively.
An exploratory run with a 5 s worker poll interval stalled B for 13 s without checkpoints.
These stalls still affect live writes. The compactor and its limits remain shared.

## Recovery coverage

A child process exits after the reservation, private SST, view or final publication.
On reopen, both tenants retain their acknowledged writes. Only the last stage exposes
the requested ID. The test retries the same token and checks the isolated view.
Other tests cover GC during publication, concurrent batches, a writable fork, expiry,
deletes and merge operands. The tests do not simulate power loss or a regional outage.
