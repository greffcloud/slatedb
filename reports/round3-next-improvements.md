# Round 3 storage benchmark

Blob packs reduced total write amplification by 78.5% for 32 KiB values under full key overlap.
Sparse interior updates reduced it by 38.4%. Uniform updates with 1 KiB values changed by 0.0004%.

## Write amplification

Each ratio divides bytes written to L0 SSTs, compaction SSTs, and blob packs by logical key and
value bytes submitted. The CSV contains the component counts and the separate SST-only ratio.

| Workload | Before | After |
| --- | ---: | ---: |
| Skewed hot prefix | 2.734072 | 2.427475 |
| Monotonic append with tail updates | 2.378468 | 2.338127 |
| Sparse interior overlap | 4.289273 | 2.641873 |
| Embedded control plane churn | 4.012771 | 4.012771 |
| Uniform random full overlap, 1 KiB | 4.672301 | 4.672320 |
| Uniform random full overlap, 32 KiB | 4.697939 | 1.012328 |

## Large values and cold reads

Both runs submitted 146,863,360 logical bytes. The initial load wrote 4,096 keys. Each subsequent
write selected an existing key with a uniform random draw.

| Bytes transferred | Before | After |
| --- | ---: | ---: |
| L0 SST writes | 147,257,684 | 393,976 |
| Compaction SST writes | 542,697,426 | 1,420,820 |
| Compaction SST reads | 555,282,428 | 1,427,524 |
| Blob pack writes during flush | 0 | 146,859,104 |
| Blob pack reads and writes during compaction | 0 | 0 |
| Point probe reads, SSTs and packs | 94,793,868 | 36,952,410 |
| Full scan reads, SSTs and packs | 134,397,952 | 134,612,786 |

The point probe checked 1,000 hits and 1,000 misses. It issued 1,000 blob range GETs for
32,781,000 bytes. The full scan issued 4,096 blob range GETs for 134,270,976 bytes.
After GC, the baseline stored 135,156,862 SST bytes. The new writer retained 354,395 SST bytes
and 146,859,104 pack bytes. GC keeps the whole pack while any live SST references it.

## Polling

During one idle minute, compactions directory LISTs fell from 59 to zero. The new admin probe
issued 59 HEADs and 59 boundary GETs. Both runs issued zero compactions body GETs in this minute.
Both runs issued zero manifest LISTs in this minute.

Across 30 active job intervals, compactions LISTs fell from 20 to zero and manifest LISTs fell
from 60 to 17. These intervals include all concurrent requests. A checked manifest refresh uses
LIST when it exhausts its four successor probes or observes a boundary violation.

## Method

The baseline used engine revision `b2134a3f97341f11185f30bddba4ea74c035d58b`. Both runs used the
same benchmark code and seeds. The baseline omitted the three new settings and stored values inline.
Both configurations used 32 MiB memtables, an 8 MiB compaction output target, and a 2 MiB splice
minimum. The new configuration used 8 MiB L0 shards and a 25% waste limit. Only the 32 KiB workload
enabled blob writes. It used a 16 KiB threshold and a 32 MiB pack target.

Each workload used a fresh in-memory object store and five scheduled jobs. The benchmark disabled
the WAL and compression. It checked point reads and scans against an in-memory map after GC.
The measurements come from one debug-profile run per revision. Time counters describe this host.
The CSV records absent operation counts as zero.

```sh
cargo run -p slatedb --example compaction_write_amp_bench --features wal_disable
```
