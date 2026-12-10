# Compaction write and request amplification

Round 2 reused cold SSTs inside sparse updates and stopped idle 50 ms manifest reads.
The table gives total SST write amplification. The last column compares worker PUT bytes
in Round 2 with the baseline.

| Workload | Baseline | Round 1 | Round 2 | Fewer worker bytes |
|---|---:|---:|---:|---:|
| skewed_hot_prefix | 4.639598 | 2.583437 | 2.178767 | 67.9% |
| monotonic_append_with_tail_updates | 4.910697 | 2.244232 | 2.244232 | 68.8% |
| sparse_interior_overlap | 4.621659 | 3.069646 | 2.392008 | 61.5% |
| embedded_control_plane_churn | 4.996682 | 4.996682 | 4.996682 | 0.0% |
| uniform_random_full_overlap | 4.668931 | 4.668931 | 4.668931 | 0.0% |

Compared with Round 1, hot-prefix compaction wrote 25.8% fewer bytes.
Its worker issued 116 PUTs, down from 152. Sparse compaction wrote 32.7% fewer bytes
and issued 131 PUTs, down from 193. Both workloads kept the same final view counts as Round 1.

The hot-prefix read probes used 2299 point GETs and 242 short-scan GETs.
Round 1 used 2297 and 241. The wide scan used 27,361 in both rounds.

The full-overlap control wrote 355,539,199 worker bytes in 336 PUTs in all three runs.
Point reads and wide scans issued 2,299 and 27,362 GETs in each run.
Worker GETs went from 674 to 674 to 661.
Compaction CPU time was 4620, 4470, and 4410 ms.
The final manifest grew by 16 bytes in Round 1 and kept the same size in Round 2.

In one idle minute, manifest GETs fell from 2,348 in Round 1 to four in Round 2.
The writer and coordinator each checked external state twice. Manifest boundary GETs also fell
from 2,348 to four. Round 2 issued two job-state listings and zero job-state GETs or PUTs.
Startup still created and fenced the job-state file. Each measured quiet job used two manifest PUTs.
Active refreshes also have a request cost. During the hot-prefix workload, manifest listings
rose from 30 to 71 between rounds as flushes woke the coordinator.

## Output SST size and splice floor

For a request-sensitive database with 64–128 MiB L0 flushes, start with an output target at half
the L0 target (32–64 MiB). Start the splice floor at one quarter of that output target (8–16 MiB).
At half the L0 size, the two workloads needed 65 and 80 worker PUTs. At one quarter of L0,
they needed 116 and 128 PUTs with the same relative floor. Point GETs also rose at one quarter.

If sparse compaction bytes dominate cost, start at one quarter of L0 (16–32 MiB output,
4–8 MiB floor). In this sweep, that change cut sparse write amplification from 2.657 to 2.360.
At one eighth of L0, it reached 2.226. That setting needed 228 PUTs and 165 final views.
The lower floor improved sparse writes at one quarter of L0. It gave equal results in other pairs.

The sweep fixed the configured L0 target at 4 MiB. The workload forced base flushes near 2 MiB
and update flushes near 0.5 MiB. The production sizes above extrapolate these ratios.
This experiment measured one in-memory sample per setting.

Max and floor use KiB. PUTs count worker SST writes. Manifest counts bytes.
Point and wide count main-store SST GETs. Hot and sparse identify the two workloads above.

| Workload | Max | Floor | Write amp | PUTs | Views | Manifest | Point | Wide |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Hot | 4096 | 2048 | 2.340440 | 37 | 23 | 5442 | 1310 | 27320 |
| Hot | 4096 | 1024 | 2.340440 | 37 | 23 | 5442 | 1310 | 27320 |
| Hot | 2048 | 1024 | 2.214027 | 65 | 44 | 9794 | 1310 | 27334 |
| Hot | 2048 | 512 | 2.214027 | 65 | 44 | 9794 | 1310 | 27334 |
| Hot | 1024 | 512 | 2.178767 | 116 | 85 | 17642 | 2299 | 27361 |
| Hot | 1024 | 256 | 2.178767 | 116 | 85 | 17642 | 2299 | 27361 |
| Hot | 512 | 256 | 2.110905 | 210 | 167 | 34042 | 2291 | 27416 |
| Hot | 512 | 128 | 2.110905 | 210 | 167 | 34042 | 2291 | 27416 |
| Sparse | 4096 | 2048 | 3.240238 | 52 | 21 | 5010 | 1311 | 27320 |
| Sparse | 4096 | 1024 | 3.240238 | 52 | 21 | 5010 | 1311 | 27320 |
| Sparse | 2048 | 1024 | 2.657017 | 80 | 42 | 9394 | 1306 | 27334 |
| Sparse | 2048 | 512 | 2.657017 | 80 | 42 | 9394 | 1306 | 27334 |
| Sparse | 1024 | 512 | 2.392008 | 131 | 83 | 17242 | 2299 | 27362 |
| Sparse | 1024 | 256 | 2.359546 | 128 | 83 | 17242 | 2299 | 27362 |
| Sparse | 512 | 256 | 2.226353 | 228 | 165 | 33642 | 2301 | 27416 |
| Sparse | 512 | 128 | 2.226353 | 228 | 165 | 33642 | 2301 | 27416 |

[Size sweep CSV](sharded-compaction-size-sweep.csv)

## Configuration and behavior

Enable `CompactorOptions::quiet_embedded` and configure an embedded worker.
Set the worker's `min_spliced_sst_size` to the smallest view to reuse, in bytes.
The defaults retain distributed coordination and disable granular splicing.

The planner looks for whole views inside another input's key range. It checks the block index
of each covering SST. A separator can precede its block's first key. When the index leaves a gap
uncertain, the planner reads the predecessor block and, if necessary, the next block.
It checks every distinct key, including tombstones and keys with several versions.
The job shares each decoded probe block and index across planning and merge reads.

The planner keeps the decoded keys inside the input projection and bounds each unexamined range
with conservative index limits. New keys between two moved SSTs therefore enter a merge span.
A moved view keeps its physical SST and visible range. It receives a fresh view ID.
The planner merges partial or equal overlaps conservatively. It can write a small merge result
beside a large cold SST. It never rewrites the cold SST solely to reach a minimum output size.

Filter suppliers must approve each moved range through `can_skip_range`.
Granular planning uses full merges for merge operators. Reuse can defer cleanup of expired rows,
old versions, and tombstones. The planner creates no virtual projections on stored objects.
Incremental jobs and standalone workers keep their durable execution and resume protocols.

The coordinator tracks running quiet jobs in the scheduler's state view. It limits jobs to
the smaller worker and coordinator limits. Independent merge spans run on the compaction runtime,
up to the worker's `max_subcompactions`. The coordinator publishes each job's spans in key order.
The planner uses each refined merge span as one task to avoid an extra index-based planning pass.
A single large span can use one slot. A full merge uses the existing subcompaction planner.
The five reference workloads set the limit to one. Their timings measure serial merge execution.

## Publication, GC, and handoff

A quiet job leaves its input in the manifest until commit. The coordinator checkpoints the inputs
and publishes the output views. It can plan the job again after a restart. Handoff waits for active
local execution. Shutdown cancels and joins local jobs. Durable admin work preempts local jobs
so an older collector cannot use a newer durable job as its cutoff during a speculative write.

Each commit sets the quiet GC floor to the oldest pending job's start time. With no pending jobs,
it uses the greatest completed start time or the prior floor. Published manifests and checkpoints
protect reused physical IDs. Before the first durable terminal job, the coordinator uses an exact
manifest version check. It shares a successful local version change with eligible pending jobs.
An external version conflict can send a job through the durable protocol.

The local writer and coordinator notify each other after manifest changes. An L0 flush therefore
wakes the coordinator. An explicit `Db::wake_compactor` also checks durable admin submissions.
Both components retain external manifest checks at 30 seconds or sooner when work requires them.
The DB still detects fencing by a second writer.

## Method and reproduction

The baseline engine was `8073faa7`. Commit `5bad8776` recorded its measurements.
Round 1 used engine `e9eb169d` and report `a87a7282`. Round 2 used engine `b08afa82`.
All three used Linux, Rust 1.91.1, a Cargo dev build, and an in-memory store.
The suite kept the same seeds, flushes, five jobs per workload, model checks, and probes.
Hot update flushes alternated between two prefixes. Sparse flushes targeted eight intervals.
The second update wave built an intermediate sorted run before merging it into the base.
The suite set L0 to 4 MiB, worker output to 1 MiB, and the splice floor to 512 KiB where supported.
Each revision contributes one timing sample per workload. These times include host variation.

```sh
export CARGO_PROFILE_DEV_DEBUG=0
cargo run --locked -p slatedb --features wal_disable,compaction_filters \
  --example compaction_write_amp_bench > after.csv
cargo run --locked -p slatedb --features wal_disable,compaction_filters \
  --example compaction_write_amp_bench -- --sweep > size-sweep.csv
```

Total write amplification divides all SST PUT bytes by logical key and value bytes.
Compaction-only write amplification divides worker SST PUT bytes by L0 SST PUT bytes.
PUTs include multipart initiation. The CSV counts parts separately.
Each database made one zero-byte WAL PUT at startup. The workload wrote no WAL payload to the store.
Worker read counts include index and straddle-block reads. Job windows start at proposal and end
at manifest visibility. CPU time covers the process. Totals also include startup and L0 flushes.
The idle minute, GC, and probes have separate windows. Boundary objects have separate counters.

Point probes check 1,000 hits and 1,000 interleaved misses with warm metadata and cold data blocks.
Short scans check 16 keys per tenant. Wide scans check all keys and values against the map.
Probe times include validation. Each workload ended with one sorted run and an empty L0.

[Baseline method](sharded-compaction-baseline.md) · [Baseline CSV](sharded-compaction-baseline.csv)
· [Round 1 CSV](sharded-compaction-round1.csv) · [Round 2 CSV](sharded-compaction-after.csv)

## Correctness checks

The property test puts both hot prefixes in a single projected delta. Each generated trace runs
with one-block and multi-block inputs. It compares every retained key, sequence, and tombstone
with a map, including new keys between projected cold SSTs. The database model test checks
six update waves and both scan directions. A separate test counts reads of a shared straddle block.

A gated test admits four merge spans and holds the fifth until a slot opens.
Another holds the older of two local jobs while the newer job commits. It runs zero-age GC,
checks that a physical SST between their timestamps survives, then checks reclamation after commit.
Other cases cover a durable drain, handoff, and two commits before the first durable terminal job.
The idle test advances virtual time and checks checkpoint discovery and writer fencing.

## Measurements

### `skewed_hot_prefix`

| Metric | Baseline | Round 1 | Round 2 |
|---|---:|---:|---:|
| `user_logical_bytes` | 97721472 | 97721472 | 97721472 |
| `l0_sst_put_bytes` | 99450540 | 99450540 | 99450540 |
| `l0_sst_puts` | 64 | 64 | 64 |
| `compaction_sst_put_bytes` | 353937806 | 153006752 | 113461742 |
| `compaction_sst_puts` | 335 | 152 | 116 |
| `compaction_sst_get_bytes` | 364035525 | 163894553 | 124464073 |
| `compaction_sst_gets` | 672 | 302 | 227 |
| `total_sst_write_amp` | 4.639598 | 2.583437 | 2.178767 |
| `compaction_only_write_amp` | 3.558933 | 1.538521 | 1.140886 |
| `manifest_puts` | 77 | 77 | 77 |
| `manifest_gets` | 232 | 89 | 13 |
| `manifest_get_bytes` | 215908 | 231950 | 83946 |
| `manifest_put_bytes` | 783146 | 790834 | 792874 |
| `manifest_lists` | 31 | 30 | 71 |
| `manifest_final_bytes` | 17226 | 17642 | 17642 |
| `compactions_puts` | 48 | 2 | 2 |
| `compactions_gets` | 304 | 0 | 0 |
| `compactions_get_bytes` | 52828 | 0 | 0 |
| `compactions_put_bytes` | 533568 | 68 | 68 |
| `compactions_lists` | 41 | 2 | 2 |
| `manifest_boundary_gets` | 369 | 224 | 230 |
| `compactions_boundary_gets` | 432 | 2 | 2 |
| `wal_puts` | 1 | 1 | 1 |
| `wal_put_bytes` | 0 | 0 | 0 |
| `wal_gets` | 0 | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 | 2.00 |
| `manifest_gets_per_job` | 38.40 | 9.80 | 2.00 |
| `compactions_puts_per_job` | 9.20 | 0.00 | 0.00 |
| `compactions_gets_per_job` | 52.60 | 0.00 | 0.00 |
| `compaction_wall_ms` | 4586 | 1912 | 1274 |
| `compaction_cpu_ms` | 4570 | 2020 | 1530 |
| `l0_ssts` | 0 | 0 | 0 |
| `sorted_runs` | 1 | 1 | 1 |
| `sst_views` | 83 | 85 | 85 |
| `unique_ssts` | 83 | 85 | 85 |
| `live_sst_bytes` | 87815660 | 87816404 | 87816446 |
| `physical_bytes_before_gc` | 453388346 | 252457292 | 212912282 |
| `physical_bytes_after_gc` | 88297198 | 88297942 | 88297984 |
| `point_main_sst_gets` | 2302 | 2297 | 2299 |
| `point_main_sst_get_bytes` | 7270473 | 7254642 | 7263053 |
| `point_us` | 245016 | 250658 | 251933 |
| `short_scan_main_sst_gets` | 240 | 241 | 242 |
| `short_scan_main_sst_get_bytes` | 758373 | 759584 | 760660 |
| `short_scan_us` | 19580 | 20183 | 20501 |
| `wide_scan_main_sst_gets` | 27361 | 27361 | 27361 |
| `wide_scan_main_sst_get_bytes` | 86265962 | 86266126 | 86266136 |
| `wide_scan_us` | 1767939 | 1782333 | 1808704 |

### `monotonic_append_with_tail_updates`

| Metric | Baseline | Round 1 | Round 2 |
|---|---:|---:|---:|
| `user_logical_bytes` | 97787904 | 97787904 | 97787904 |
| `l0_sst_put_bytes` | 101023025 | 101023025 | 101023025 |
| `l0_sst_puts` | 64 | 64 | 64 |
| `compaction_sst_put_bytes` | 379183719 | 118435682 | 118435682 |
| `compaction_sst_puts` | 357 | 113 | 113 |
| `compaction_sst_get_bytes` | 378957343 | 119236410 | 119199674 |
| `compaction_sst_gets` | 694 | 206 | 202 |
| `total_sst_write_amp` | 4.910697 | 2.244232 | 2.244232 |
| `compaction_only_write_amp` | 3.753439 | 1.172363 | 1.172363 |
| `manifest_puts` | 77 | 77 | 77 |
| `manifest_gets` | 241 | 81 | 13 |
| `manifest_get_bytes` | 219644 | 257976 | 85546 |
| `manifest_put_bytes` | 806858 | 807386 | 807386 |
| `manifest_lists` | 30 | 31 | 71 |
| `manifest_final_bytes` | 19418 | 19434 | 19434 |
| `compactions_puts` | 46 | 2 | 2 |
| `compactions_gets` | 310 | 0 | 0 |
| `compactions_get_bytes` | 41882 | 0 | 0 |
| `compactions_put_bytes` | 533964 | 68 | 68 |
| `compactions_lists` | 40 | 2 | 2 |
| `manifest_boundary_gets` | 376 | 218 | 230 |
| `compactions_boundary_gets` | 434 | 2 | 2 |
| `wal_puts` | 1 | 1 | 1 |
| `wal_put_bytes` | 0 | 0 | 0 |
| `wal_gets` | 0 | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 | 2.00 |
| `manifest_gets_per_job` | 39.80 | 7.80 | 2.00 |
| `compactions_puts_per_job` | 8.80 | 0.00 | 0.00 |
| `compactions_gets_per_job` | 53.80 | 0.00 | 0.00 |
| `compaction_wall_ms` | 4834 | 1464 | 1272 |
| `compaction_cpu_ms` | 4810 | 1470 | 1480 |
| `l0_ssts` | 0 | 0 | 0 |
| `sorted_runs` | 1 | 1 | 1 |
| `sst_views` | 94 | 94 | 94 |
| `unique_ssts` | 94 | 94 | 94 |
| `live_sst_bytes` | 99653819 | 99653819 | 99653819 |
| `physical_bytes_before_gc` | 480206744 | 219458707 | 219458707 |
| `physical_bytes_after_gc` | 100201706 | 100201706 | 100201706 |
| `point_main_sst_gets` | 2299 | 2299 | 2299 |
| `point_main_sst_get_bytes` | 7260993 | 7260993 | 7260993 |
| `point_us` | 248020 | 267050 | 251751 |
| `short_scan_main_sst_gets` | 240 | 240 | 240 |
| `short_scan_main_sst_get_bytes` | 758373 | 758373 | 758373 |
| `short_scan_us` | 19676 | 21670 | 20086 |
| `wide_scan_main_sst_gets` | 31049 | 31049 | 31049 |
| `wide_scan_main_sst_get_bytes` | 97895255 | 97895255 | 97895255 |
| `wide_scan_us` | 1989695 | 2068183 | 2050544 |

### `sparse_interior_overlap`

| Metric | Baseline | Round 1 | Round 2 |
|---|---:|---:|---:|
| `user_logical_bytes` | 97787904 | 97787904 | 97787904 |
| `l0_sst_put_bytes` | 97492445 | 97492445 | 97492445 |
| `l0_sst_puts` | 64 | 64 | 64 |
| `compaction_sst_put_bytes` | 354449865 | 202681803 | 136416963 |
| `compaction_sst_puts` | 335 | 193 | 131 |
| `compaction_sst_get_bytes` | 362591606 | 211421364 | 145374124 |
| `compaction_sst_gets` | 672 | 388 | 275 |
| `total_sst_write_amp` | 4.621659 | 3.069646 | 2.392008 |
| `compaction_only_write_amp` | 3.635665 | 2.078949 | 1.399257 |
| `manifest_puts` | 77 | 77 | 77 |
| `manifest_gets` | 230 | 99 | 13 |
| `manifest_get_bytes` | 208122 | 225212 | 82746 |
| `manifest_put_bytes` | 783146 | 783674 | 783674 |
| `manifest_lists` | 28 | 29 | 71 |
| `manifest_final_bytes` | 17226 | 17242 | 17242 |
| `compactions_puts` | 46 | 2 | 2 |
| `compactions_gets` | 299 | 0 | 0 |
| `compactions_get_bytes` | 40330 | 0 | 0 |
| `compactions_put_bytes` | 493132 | 68 | 68 |
| `compactions_lists` | 39 | 2 | 2 |
| `manifest_boundary_gets` | 361 | 232 | 230 |
| `compactions_boundary_gets` | 421 | 2 | 2 |
| `wal_puts` | 1 | 1 | 1 |
| `wal_put_bytes` | 0 | 0 | 0 |
| `wal_gets` | 0 | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 | 2.00 |
| `manifest_gets_per_job` | 38.60 | 12.20 | 2.00 |
| `compactions_puts_per_job` | 8.80 | 0.00 | 0.00 |
| `compactions_gets_per_job` | 52.40 | 0.00 | 0.00 |
| `compaction_wall_ms` | 4577 | 2522 | 1546 |
| `compaction_cpu_ms` | 4530 | 2540 | 1760 |
| `l0_ssts` | 0 | 0 | 0 |
| `sorted_runs` | 1 | 1 | 1 |
| `sst_views` | 83 | 83 | 83 |
| `unique_ssts` | 83 | 83 | 83 |
| `live_sst_bytes` | 87818872 | 87818872 | 87818872 |
| `physical_bytes_before_gc` | 451942310 | 300174248 | 233909408 |
| `physical_bytes_after_gc` | 88224226 | 88224226 | 88224226 |
| `point_main_sst_gets` | 2299 | 2299 | 2299 |
| `point_main_sst_get_bytes` | 7260993 | 7260993 | 7260993 |
| `point_us` | 247190 | 250542 | 255996 |
| `short_scan_main_sst_gets` | 240 | 240 | 240 |
| `short_scan_main_sst_get_bytes` | 758373 | 758373 | 758373 |
| `short_scan_us` | 19761 | 19738 | 20120 |
| `wide_scan_main_sst_gets` | 27362 | 27362 | 27362 |
| `wide_scan_main_sst_get_bytes` | 86269118 | 86269118 | 86269118 |
| `wide_scan_us` | 1759887 | 1781122 | 1804797 |

### `embedded_control_plane_churn`

| Metric | Baseline | Round 1 | Round 2 |
|---|---:|---:|---:|
| `user_logical_bytes` | 4450944 | 4450944 | 4450944 |
| `l0_sst_put_bytes` | 4607774 | 4607774 | 4607774 |
| `l0_sst_puts` | 26 | 26 | 26 |
| `compaction_sst_put_bytes` | 17632179 | 17632179 | 17632179 |
| `compaction_sst_puts` | 21 | 21 | 21 |
| `compaction_sst_get_bytes` | 17767910 | 17767910 | 17764778 |
| `compaction_sst_gets` | 86 | 86 | 73 |
| `total_sst_write_amp` | 4.996682 | 4.996682 | 4.996682 |
| `compaction_only_write_amp` | 3.826615 | 3.826615 | 3.826615 |
| `manifest_puts` | 39 | 39 | 39 |
| `manifest_gets` | 51 | 25 | 13 |
| `manifest_get_bytes` | 17474 | 17586 | 12026 |
| `manifest_put_bytes` | 78518 | 79046 | 79046 |
| `manifest_lists` | 11 | 11 | 33 |
| `manifest_final_bytes` | 1626 | 1642 | 1642 |
| `compactions_puts` | 27 | 2 | 2 |
| `compactions_gets` | 43 | 0 | 0 |
| `compactions_get_bytes` | 6724 | 0 | 0 |
| `compactions_put_bytes` | 29174 | 68 | 68 |
| `compactions_lists` | 19 | 2 | 2 |
| `manifest_boundary_gets` | 110 | 84 | 116 |
| `compactions_boundary_gets` | 106 | 2 | 2 |
| `wal_puts` | 1 | 1 | 1 |
| `wal_put_bytes` | 0 | 0 | 0 |
| `wal_gets` | 0 | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 | 2.00 |
| `manifest_gets_per_job` | 9.60 | 4.40 | 2.00 |
| `compactions_puts_per_job` | 5.00 | 0.00 | 0.00 |
| `compactions_gets_per_job` | 7.60 | 0.00 | 0.00 |
| `compaction_wall_ms` | 912 | 501 | 258 |
| `compaction_cpu_ms` | 250 | 220 | 230 |
| `l0_ssts` | 0 | 0 | 0 |
| `sorted_runs` | 1 | 1 | 1 |
| `sst_views` | 5 | 5 | 5 |
| `unique_ssts` | 5 | 5 | 5 |
| `live_sst_bytes` | 4391109 | 4391109 | 4391109 |
| `physical_bytes_before_gc` | 22239953 | 22239953 | 22239953 |
| `physical_bytes_after_gc` | 4399957 | 4399957 | 4399957 |
| `point_main_sst_gets` | 2294 | 2294 | 2294 |
| `point_main_sst_get_bytes` | 7247246 | 7247246 | 7247246 |
| `point_us` | 275514 | 276699 | 279399 |
| `short_scan_main_sst_gets` | 12 | 12 | 12 |
| `short_scan_main_sst_get_bytes` | 37910 | 37910 | 37910 |
| `short_scan_us` | 1129 | 1209 | 1159 |
| `wide_scan_main_sst_gets` | 1368 | 1368 | 1368 |
| `wide_scan_main_sst_get_bytes` | 4313439 | 4313439 | 4313439 |
| `wide_scan_us` | 98192 | 99939 | 100532 |
| `idle_minute_compactions_puts` | 0 | 0 | 0 |
| `idle_minute_compactions_gets` | 2363 | 0 | 0 |
| `idle_minute_compactions_lists` | 1 | 2 | 2 |
| `idle_minute_manifest_puts` | 0 | 0 | 0 |
| `idle_minute_manifest_gets` | 2348 | 2348 | 4 |
| `idle_minute_manifest_lists` | 0 | 0 | 0 |
| `idle_minute_manifest_boundary_gets` | 2348 | 2348 | 4 |
| `idle_minute_compactions_boundary_gets` | 2365 | 0 | 0 |

### `uniform_random_full_overlap`

| Metric | Baseline | Round 1 | Round 2 |
|---|---:|---:|---:|
| `user_logical_bytes` | 97787904 | 97787904 | 97787904 |
| `l0_sst_put_bytes` | 101025741 | 101025741 | 101025741 |
| `l0_sst_puts` | 64 | 64 | 64 |
| `compaction_sst_put_bytes` | 355539199 | 355539199 | 355539199 |
| `compaction_sst_puts` | 336 | 336 | 336 |
| `compaction_sst_get_bytes` | 367196714 | 367196714 | 367082238 |
| `compaction_sst_gets` | 674 | 674 | 661 |
| `total_sst_write_amp` | 4.668931 | 4.668931 | 4.668931 |
| `compaction_only_write_amp` | 3.519293 | 3.519293 | 3.519293 |
| `manifest_puts` | 77 | 77 | 77 |
| `manifest_gets` | 227 | 136 | 13 |
| `manifest_get_bytes` | 268626 | 268234 | 82946 |
| `manifest_put_bytes` | 783546 | 784074 | 784074 |
| `manifest_lists` | 31 | 31 | 71 |
| `manifest_final_bytes` | 17226 | 17242 | 17242 |
| `compactions_puts` | 46 | 2 | 2 |
| `compactions_gets` | 301 | 0 | 0 |
| `compactions_get_bytes` | 63924 | 0 | 0 |
| `compactions_put_bytes` | 511028 | 68 | 68 |
| `compactions_lists` | 38 | 2 | 2 |
| `manifest_boundary_gets` | 364 | 273 | 230 |
| `compactions_boundary_gets` | 421 | 2 | 2 |
| `wal_puts` | 1 | 1 | 1 |
| `wal_put_bytes` | 0 | 0 | 0 |
| `wal_gets` | 0 | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 | 2.00 |
| `manifest_gets_per_job` | 37.00 | 19.00 | 2.00 |
| `compactions_puts_per_job` | 8.80 | 0.00 | 0.00 |
| `compactions_gets_per_job` | 52.00 | 0.00 | 0.00 |
| `compaction_wall_ms` | 4419 | 4216 | 3958 |
| `compaction_cpu_ms` | 4620 | 4470 | 4410 |
| `l0_ssts` | 0 | 0 | 0 |
| `sorted_runs` | 1 | 1 | 1 |
| `sst_views` | 83 | 83 | 83 |
| `unique_ssts` | 83 | 83 | 83 |
| `live_sst_bytes` | 87818872 | 87818872 | 87818872 |
| `physical_bytes_before_gc` | 456564940 | 456564940 | 456564940 |
| `physical_bytes_after_gc` | 88366681 | 88366681 | 88366681 |
| `point_main_sst_gets` | 2299 | 2299 | 2299 |
| `point_main_sst_get_bytes` | 7260993 | 7260993 | 7260993 |
| `point_us` | 247132 | 248432 | 249441 |
| `short_scan_main_sst_gets` | 240 | 240 | 240 |
| `short_scan_main_sst_get_bytes` | 758373 | 758373 | 758373 |
| `short_scan_us` | 19608 | 19606 | 20206 |
| `wide_scan_main_sst_gets` | 27362 | 27362 | 27362 |
| `wide_scan_main_sst_get_bytes` | 86269118 | 86269118 | 86269118 |
| `wide_scan_us` | 1764938 | 1782452 | 1802456 |
