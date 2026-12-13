# Measure compaction during sustained writes

Use `slatedb/examples/compaction_pressure.rs` to measure the embedded size-tiered scheduler.
Run the example once per process. It prints one JSON record and verifies all final pages.

```sh
cargo build --release -p slatedb --no-default-features --features foyer \
    --example compaction_pressure
bench=target/release/examples/compaction_pressure
"$bench" cycle
TRIGGER=0 POLL_MS=50 CAP=8 WORKERS=1 "$bench" repeat
dir=$(mktemp -d)
SPILL_DIR="$dir" L0_MIB=64 BUFFER_MIB=96 OUTPUT_KIB=32768 WARM_MIB=128 WRITE_MIB=640 "$bench" append
```

The in-memory store keeps the WAL and all uploaded objects. GC and compression stay off.
The last command needs several GiB of RAM. Only spill uses the local filesystem.
Use an empty private directory on the disk under test. The spill limit is 4 GiB.
Each run has a 60 second timeout. Alternate configurations and repeat each workload.

## Write pattern

One writer issues 16 pages of 4 KiB per batch and waits for each WAL flush.
The keys have a 32-byte tenant prefix and a big-endian page number. All tenants share one tree.

| Argument | Access pattern |
| --- | --- |
| repeat | Overwrite one batch for one tenant. |
| hot | Overwrite one batch per tenant across 64 tenants (4 MiB). |
| cycle | Cycle through 16 batches per tenant across 64 tenants (64 MiB). |
| skew | Send 7 of 8 batches to one tenant with 8 slots. Rotate the rest across 63 tenants. |
| append | Write a fresh batch per turn across 64 tenants. |

`WARM_MIB=64` precedes `WRITE_MIB=256`. After each phase the writer publishes its memtable.
It wakes the compactor until the scheduler sees the final sequence and has no active or proposed
work. This includes work that finishes after writes stop. The scheduler can leave several runs.
The example never forces one final merge. Compare different window lengths and residual runs.

## Controls and results

- `L0_MIB=1`, `BUFFER_MIB=8` and `OUTPUT_KIB=512` set the L0 target, admission threshold and
  output file target. The minimum splice size is a quarter of the output target.
- `ADAPTIVE=true` enables early freezes when uploads cannot keep up. This option defaults
  to false. It also works with `L0_MIB` in `spill_pressure`. That example defaults to 32 MiB.
  Use `L0_MIB=64 BUFFER_MIB=96 OUTPUT_KIB=32768` for the Offscript table sizes.
- `WARM_MODE` selects a different write pattern for the first phase. For example, use
  `WARM_MODE=hot` with `append` to test a change in load. The example checks both phases.
- `CAP=20` applies to both L0 limits. `TRIGGER=12` enables early scheduling. Zero disables it.
  `POLL_MS=1000` sets the regular interval. Use a long interval and zero trigger for a control.
  Keep the workload below the cap in that case.
- `MIN_IN=4` and `FAN_IN=8` bound the number of sources at both levels.
  `WORKERS=2` sets upload concurrency, compaction slots and subcompactions per job.
  `FETCH_TASKS=4` limits read-ahead tasks per input. Tokio uses four worker threads.
- `wa` divides initial and compaction SST upload bytes by logical value bytes. It excludes
  manifests, WAL and spill. It can fall below one when the memtable combines overwrites.
  The store counts attempted bytes, including multipart parts. A multipart start counts as
  one PUT. The example counts parts and completions separately. Retries can add bytes.
- `elapsed_ms` covers the write loop. `drain_ms` covers the final flush and scheduler wait.
  `max_us` and percentiles include WAL waits. `stalls` counts writer backpressure events.
  `l0_stalls` counts flusher limit checks that block publication. Neither counts unique writes.
- `l0_jobs`, `l0_inputs` and `run_jobs` describe scheduler proposals. `depth` and `runs` count
  remaining L0 files and sorted runs. `live` estimates their total size in bytes.
- `spill_attempts` includes races that remote uploads win. Only installed files contribute to
  `spill_bytes`. Linux process I/O counters include partial files. Compare `process_wchar`,
  `process_write_bytes` and `process_cancelled_write_bytes` before drawing conclusions about
  device traffic. A process counter cannot measure physical SSD writes.

The benchmark uses four Tokio workers and a single sequential client. It excludes network delay,
disk syncs for the WAL and consensus. Peak RSS includes the in-memory store and obsolete objects.
