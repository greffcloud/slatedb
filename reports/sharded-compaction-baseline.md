# Compaction baseline

The engine revision is 8073faa7b3f45002dbc5c1e4ff28461639def9e1.
Run the example on Linux with the repository toolchain.

```sh
cargo run --locked -p slatedb --features wal_disable,compaction_filters \
  --example compaction_write_amp_bench > baseline.csv
```

Use separate Cargo target directories when comparing worktrees.
The store holds objects in memory. SST requests carry the SlateDB caller tag.
Counts include failed requests. Byte counts use the payload size for writes and the returned range
for successful reads. Counters for boundary objects use separate rows.

Each workload starts with a new database. The large workloads load up to 81,920 keys in 40 flushes.
Each flush spans the base key range. The hot-prefix load leaves 64 gaps for later inserts.
The churn workload loads 4,096 keys.
The scheduler waits for each requested manifest state. Each workload runs five jobs.
Waves one and three merge L0 into the base. Wave two builds a second run and merges both runs.
Values contain 1,024 bytes. Compression and object-store WAL writes are disabled.

The worker rolls SSTs at 1 MiB. The benchmark disables subcompaction splitting.
The harness sets both coordinator and worker polls to 50 ms and worker heartbeats to 200 ms.
Idle rates apply to these intervals. The churn workload measures one idle minute.
Wall time includes scheduling, execution, commit, and manifest visibility.
CPU time sums process user and system time over those same intervals.

The probes read with warm metadata and disable data block insertion. The point probe checks
1,000 existing keys and 1,000 missing keys between existing keys.
The short scans check 16 keys per tenant. The wide scan checks all keys and values against a map.
The harness runs GC after checkpoint expiry and before the probes.

## Measurements

| Workload | Total write amp | Compaction write amp | SST PUTs by worker |
|---|---:|---:|---:|
| skewed_hot_prefix | 4.639598 | 3.558933 | 335 |
| monotonic_append_with_tail_updates | 4.910697 | 3.753439 | 357 |
| sparse_interior_overlap | 4.621659 | 3.635665 | 335 |
| embedded_control_plane_churn | 4.996682 | 3.826615 | 21 |
| uniform_random_full_overlap | 4.668931 | 3.519293 | 336 |
