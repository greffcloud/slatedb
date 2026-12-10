# Compaction write and request amplification

Both runs used the same Linux host, Rust 1.91.1, the Cargo dev profile, and an in-memory store.
The binaries used separate build directories. Each binary ran all five workloads in order.
The runs used identical keys, values, seeds, flush boundaries, probes, and scheduler input sets.
The baseline used the engine at `8073faa7`. Commit `5bad8776` contains the benchmark and baseline.
The second run used the engine at `e9eb169d`. Both runs set `CARGO_PROFILE_DEV_DEBUG=0`.
Each run measured one sample per workload.

| Workload | Total write amp before | After | Reduction in worker PUT bytes |
|---|---:|---:|---:|
| skewed_hot_prefix | 4.639598 | 2.583437 | 56.8% |
| monotonic_append_with_tail_updates | 4.910697 | 2.244232 | 68.8% |
| sparse_interior_overlap | 4.621659 | 3.069646 | 42.8% |
| embedded_control_plane_churn | 4.996682 | 4.996682 | 0.0% |
| uniform_random_full_overlap | 4.668931 | 4.668931 | 0.0% |

The hot-prefix run wrote 152 worker SSTs, down from 335. Its final run grew from 83 to 85 views.
The short scans made one extra GET. The wide scan made the same number of GETs.
After GC, the store held 744 more SST bytes than the baseline.

The full-overlap control wrote the same 355,539,199 worker bytes and finished with 83 views.
The manifest grew by 16 bytes. Both runs made 2,299 point GETs and 27,362 wide-scan GETs.
Compaction CPU time fell from 4,620 to 4,470 ms in this sample.
The append workload showed the largest point-probe slowdown, from 248 to 267 ms for 2,000 reads.
Its GET count stayed at 2,299. These timings include model validation and host variation.

The churn workload made 2363 job-state GETs in one idle minute before the change.
After the change it made 0 job-state GETs and 2 listings. Manifest polling continued.
Job-state PUTs during each measured job fell to zero. Database startup still created and fenced
the job-state file so existing admin clients could submit compactions.

## Configuration and behavior

Set `CompactorOptions::quiet_embedded` to `true` on the database compactor.
Keep an embedded worker and set `CompactionWorkerOptions::min_spliced_sst_size` in bytes.
The benchmark used 524,288 bytes with a 1 MiB output target.
The default configuration keeps distributed coordination and disables granular splicing.

The quiet coordinator runs one scheduler job at a time. A merge operator requires a full merge.
Filter suppliers require a full merge by default. A supplier can implement `can_skip_range`
to approve specific ranges for reuse. The benchmark used no filter or merge operator.
Experimental incremental compaction uses the existing worker and its persisted resume context.
Standalone workers keep the existing wire format. Admin jobs keep durable status.
The coordinator checks for admin submissions every 30 seconds on its regular tick.
A call to `Db::wake_compactor` triggers that check immediately.
Handoff waits for the current local job before reporting that background work has stopped.

The planner sorts the effective key ranges and groups intersecting ranges.
An inclusive shared boundary joins both inputs, including versions split across SSTs.
An unknown last key extends the interval to the end of the key space.
A disjoint view can move when its visible size reaches the configured minimum.
The planner combines small neighbors using their estimated input sizes.
A moved view keeps its physical ID and projection and receives a fresh view ID.
Splicing defers removal of expired rows, obsolete versions, and tombstones in those files.

The planner creates no new virtual slices. A clipped prefix would keep the entire physical
object live until all slices and checkpoints release it. It would also need block-index reads
to estimate the useful split and limit fragmentation. This measurement covers whole views only.

## Publication and recovery

A local job leaves its inputs in the manifest until the coordinator publishes its output.
The commit checkpoints those inputs. A restart can plan the job again from the manifest.
The coordinator passes views directly to the manifest. The legacy job record stores handles
and would lose a projection if a worker returned a reused view through that record.

The V2 manifest carries an optional GC watermark with a zero default for older databases.
GC lists candidate files first. It then reads job state, the manifest, and referenced manifests.
GC uses the quiet watermark only when both epochs match and all durable jobs are terminal.
Active manifests and checkpoints protect physical IDs, including IDs reused by a new run.
The coordinator rejects new output files with timestamps below the local job start.

Earlier collectors use the durable job watermark. A retained terminal job protects newer
local output while the coordinator runs. Before the first terminal job, the coordinator checks
the L0 watermark and commits against the input manifest version. If that version changes,
it discards the speculative output and submits eligible work through the durable protocol.

## Measurements

Byte counts use object payloads. SST PUT counts include multipart initiation.
The CSV also records multipart parts and completions when they occur.
Each database issued one zero-byte WAL PUT at startup. All workload WAL payload counts were zero.
Job averages cover proposal through manifest visibility. Workload totals also include startup
and flushes. Boundary-file requests have separate counters. GC and probes have separate windows.
CPU time covers the process during job windows. Probe times include iteration and validation.
Timing differences include runtime variation and apply to this in-memory store.

The point probe checks 1,000 hits and 1,000 interleaved misses. The short scans visit 16 keys
per tenant. The wide scan checks every key and value. Scans and point reads use cold data blocks.
Each workload finishes with one sorted run. The CSV retains the raw counters for each window.

See the [baseline method](sharded-compaction-baseline.md),
[baseline CSV](sharded-compaction-baseline.csv), and [after CSV](sharded-compaction-after.csv).

### `skewed_hot_prefix`

| Metric | Before | After |
|---|---:|---:|
| `user_logical_bytes` | 97721472 | 97721472 |
| `l0_sst_put_bytes` | 99450540 | 99450540 |
| `l0_sst_puts` | 64 | 64 |
| `compaction_sst_put_bytes` | 353937806 | 153006752 |
| `compaction_sst_puts` | 335 | 152 |
| `compaction_sst_get_bytes` | 364035525 | 163894553 |
| `compaction_sst_gets` | 672 | 302 |
| `total_sst_write_amp` | 4.639598 | 2.583437 |
| `compaction_only_write_amp` | 3.558933 | 1.538521 |
| `manifest_puts` | 77 | 77 |
| `manifest_gets` | 232 | 89 |
| `manifest_final_bytes` | 17226 | 17642 |
| `compactions_puts` | 48 | 2 |
| `compactions_gets` | 304 | 0 |
| `compactions_lists` | 41 | 2 |
| `manifest_boundary_gets` | 369 | 224 |
| `compactions_boundary_gets` | 432 | 2 |
| `wal_puts` | 1 | 1 |
| `wal_put_bytes` | 0 | 0 |
| `wal_gets` | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 |
| `manifest_gets_per_job` | 38.40 | 9.80 |
| `compactions_puts_per_job` | 9.20 | 0.00 |
| `compactions_gets_per_job` | 52.60 | 0.00 |
| `compaction_wall_ms` | 4586 | 1912 |
| `compaction_cpu_ms` | 4570 | 2020 |
| `l0_ssts` | 0 | 0 |
| `sorted_runs` | 1 | 1 |
| `sst_views` | 83 | 85 |
| `unique_ssts` | 83 | 85 |
| `live_sst_bytes` | 87815660 | 87816404 |
| `physical_bytes_before_gc` | 453388346 | 252457292 |
| `physical_bytes_after_gc` | 88297198 | 88297942 |
| `point_main_sst_gets` | 2302 | 2297 |
| `point_us` | 245016 | 250658 |
| `short_scan_main_sst_gets` | 240 | 241 |
| `short_scan_us` | 19580 | 20183 |
| `wide_scan_main_sst_gets` | 27361 | 27361 |
| `wide_scan_us` | 1767939 | 1782333 |

### `monotonic_append_with_tail_updates`

| Metric | Before | After |
|---|---:|---:|
| `user_logical_bytes` | 97787904 | 97787904 |
| `l0_sst_put_bytes` | 101023025 | 101023025 |
| `l0_sst_puts` | 64 | 64 |
| `compaction_sst_put_bytes` | 379183719 | 118435682 |
| `compaction_sst_puts` | 357 | 113 |
| `compaction_sst_get_bytes` | 378957343 | 119236410 |
| `compaction_sst_gets` | 694 | 206 |
| `total_sst_write_amp` | 4.910697 | 2.244232 |
| `compaction_only_write_amp` | 3.753439 | 1.172363 |
| `manifest_puts` | 77 | 77 |
| `manifest_gets` | 241 | 81 |
| `manifest_final_bytes` | 19418 | 19434 |
| `compactions_puts` | 46 | 2 |
| `compactions_gets` | 310 | 0 |
| `compactions_lists` | 40 | 2 |
| `manifest_boundary_gets` | 376 | 218 |
| `compactions_boundary_gets` | 434 | 2 |
| `wal_puts` | 1 | 1 |
| `wal_put_bytes` | 0 | 0 |
| `wal_gets` | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 |
| `manifest_gets_per_job` | 39.80 | 7.80 |
| `compactions_puts_per_job` | 8.80 | 0.00 |
| `compactions_gets_per_job` | 53.80 | 0.00 |
| `compaction_wall_ms` | 4834 | 1464 |
| `compaction_cpu_ms` | 4810 | 1470 |
| `l0_ssts` | 0 | 0 |
| `sorted_runs` | 1 | 1 |
| `sst_views` | 94 | 94 |
| `unique_ssts` | 94 | 94 |
| `live_sst_bytes` | 99653819 | 99653819 |
| `physical_bytes_before_gc` | 480206744 | 219458707 |
| `physical_bytes_after_gc` | 100201706 | 100201706 |
| `point_main_sst_gets` | 2299 | 2299 |
| `point_us` | 248020 | 267050 |
| `short_scan_main_sst_gets` | 240 | 240 |
| `short_scan_us` | 19676 | 21670 |
| `wide_scan_main_sst_gets` | 31049 | 31049 |
| `wide_scan_us` | 1989695 | 2068183 |

### `sparse_interior_overlap`

| Metric | Before | After |
|---|---:|---:|
| `user_logical_bytes` | 97787904 | 97787904 |
| `l0_sst_put_bytes` | 97492445 | 97492445 |
| `l0_sst_puts` | 64 | 64 |
| `compaction_sst_put_bytes` | 354449865 | 202681803 |
| `compaction_sst_puts` | 335 | 193 |
| `compaction_sst_get_bytes` | 362591606 | 211421364 |
| `compaction_sst_gets` | 672 | 388 |
| `total_sst_write_amp` | 4.621659 | 3.069646 |
| `compaction_only_write_amp` | 3.635665 | 2.078949 |
| `manifest_puts` | 77 | 77 |
| `manifest_gets` | 230 | 99 |
| `manifest_final_bytes` | 17226 | 17242 |
| `compactions_puts` | 46 | 2 |
| `compactions_gets` | 299 | 0 |
| `compactions_lists` | 39 | 2 |
| `manifest_boundary_gets` | 361 | 232 |
| `compactions_boundary_gets` | 421 | 2 |
| `wal_puts` | 1 | 1 |
| `wal_put_bytes` | 0 | 0 |
| `wal_gets` | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 |
| `manifest_gets_per_job` | 38.60 | 12.20 |
| `compactions_puts_per_job` | 8.80 | 0.00 |
| `compactions_gets_per_job` | 52.40 | 0.00 |
| `compaction_wall_ms` | 4577 | 2522 |
| `compaction_cpu_ms` | 4530 | 2540 |
| `l0_ssts` | 0 | 0 |
| `sorted_runs` | 1 | 1 |
| `sst_views` | 83 | 83 |
| `unique_ssts` | 83 | 83 |
| `live_sst_bytes` | 87818872 | 87818872 |
| `physical_bytes_before_gc` | 451942310 | 300174248 |
| `physical_bytes_after_gc` | 88224226 | 88224226 |
| `point_main_sst_gets` | 2299 | 2299 |
| `point_us` | 247190 | 250542 |
| `short_scan_main_sst_gets` | 240 | 240 |
| `short_scan_us` | 19761 | 19738 |
| `wide_scan_main_sst_gets` | 27362 | 27362 |
| `wide_scan_us` | 1759887 | 1781122 |

### `embedded_control_plane_churn`

| Metric | Before | After |
|---|---:|---:|
| `user_logical_bytes` | 4450944 | 4450944 |
| `l0_sst_put_bytes` | 4607774 | 4607774 |
| `l0_sst_puts` | 26 | 26 |
| `compaction_sst_put_bytes` | 17632179 | 17632179 |
| `compaction_sst_puts` | 21 | 21 |
| `compaction_sst_get_bytes` | 17767910 | 17767910 |
| `compaction_sst_gets` | 86 | 86 |
| `total_sst_write_amp` | 4.996682 | 4.996682 |
| `compaction_only_write_amp` | 3.826615 | 3.826615 |
| `manifest_puts` | 39 | 39 |
| `manifest_gets` | 51 | 25 |
| `manifest_final_bytes` | 1626 | 1642 |
| `compactions_puts` | 27 | 2 |
| `compactions_gets` | 43 | 0 |
| `compactions_lists` | 19 | 2 |
| `manifest_boundary_gets` | 110 | 84 |
| `compactions_boundary_gets` | 106 | 2 |
| `wal_puts` | 1 | 1 |
| `wal_put_bytes` | 0 | 0 |
| `wal_gets` | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 |
| `manifest_gets_per_job` | 9.60 | 4.40 |
| `compactions_puts_per_job` | 5.00 | 0.00 |
| `compactions_gets_per_job` | 7.60 | 0.00 |
| `compaction_wall_ms` | 912 | 501 |
| `compaction_cpu_ms` | 250 | 220 |
| `l0_ssts` | 0 | 0 |
| `sorted_runs` | 1 | 1 |
| `sst_views` | 5 | 5 |
| `unique_ssts` | 5 | 5 |
| `live_sst_bytes` | 4391109 | 4391109 |
| `physical_bytes_before_gc` | 22239953 | 22239953 |
| `physical_bytes_after_gc` | 4399957 | 4399957 |
| `point_main_sst_gets` | 2294 | 2294 |
| `point_us` | 275514 | 276699 |
| `short_scan_main_sst_gets` | 12 | 12 |
| `short_scan_us` | 1129 | 1209 |
| `wide_scan_main_sst_gets` | 1368 | 1368 |
| `wide_scan_us` | 98192 | 99939 |
| `idle_minute_compactions_puts` | 0 | 0 |
| `idle_minute_compactions_gets` | 2363 | 0 |
| `idle_minute_compactions_lists` | 1 | 2 |
| `idle_minute_manifest_puts` | 0 | 0 |
| `idle_minute_manifest_gets` | 2348 | 2348 |

### `uniform_random_full_overlap`

| Metric | Before | After |
|---|---:|---:|
| `user_logical_bytes` | 97787904 | 97787904 |
| `l0_sst_put_bytes` | 101025741 | 101025741 |
| `l0_sst_puts` | 64 | 64 |
| `compaction_sst_put_bytes` | 355539199 | 355539199 |
| `compaction_sst_puts` | 336 | 336 |
| `compaction_sst_get_bytes` | 367196714 | 367196714 |
| `compaction_sst_gets` | 674 | 674 |
| `total_sst_write_amp` | 4.668931 | 4.668931 |
| `compaction_only_write_amp` | 3.519293 | 3.519293 |
| `manifest_puts` | 77 | 77 |
| `manifest_gets` | 227 | 136 |
| `manifest_final_bytes` | 17226 | 17242 |
| `compactions_puts` | 46 | 2 |
| `compactions_gets` | 301 | 0 |
| `compactions_lists` | 38 | 2 |
| `manifest_boundary_gets` | 364 | 273 |
| `compactions_boundary_gets` | 421 | 2 |
| `wal_puts` | 1 | 1 |
| `wal_put_bytes` | 0 | 0 |
| `wal_gets` | 0 | 0 |
| `manifest_puts_per_job` | 2.00 | 2.00 |
| `manifest_gets_per_job` | 37.00 | 19.00 |
| `compactions_puts_per_job` | 8.80 | 0.00 |
| `compactions_gets_per_job` | 52.00 | 0.00 |
| `compaction_wall_ms` | 4419 | 4216 |
| `compaction_cpu_ms` | 4620 | 4470 |
| `l0_ssts` | 0 | 0 |
| `sorted_runs` | 1 | 1 |
| `sst_views` | 83 | 83 |
| `unique_ssts` | 83 | 83 |
| `live_sst_bytes` | 87818872 | 87818872 |
| `physical_bytes_before_gc` | 456564940 | 456564940 |
| `physical_bytes_after_gc` | 88366681 | 88366681 |
| `point_main_sst_gets` | 2299 | 2299 |
| `point_us` | 247132 | 248432 |
| `short_scan_main_sst_gets` | 240 | 240 |
| `short_scan_us` | 19608 | 19606 |
| `wide_scan_main_sst_gets` | 27362 | 27362 |
| `wide_scan_us` | 1764938 | 1782452 |
