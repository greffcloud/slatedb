# Keep writing during a remote backlog

Two independent settings control the writer. Both default to `None`.

- Set `Settings::l0_compaction_trigger` on a quiet embedded compactor. It wakes when L0 grows
  at or above the trigger. The file and overlap limits still stop new L0 uploads.
  Completion also wakes the scheduler when a busy worker missed a notification.
- Set `Settings::spill` to `Some(SpillOptions::new(directory, max_bytes))`. Use the same private
  directory and limits for all writers that share a host budget. Keep it on local storage
  with file locks, sparse files and preallocation. Do not remove it while writers are active.

Use a separate, recoverable WAL. An outage that also blocks WAL acknowledgements still stops
durable commits. The spill path requires a WAL.
Opening a writer checks the byte limit against both L0 size targets. A large row, a batch
or encoding overhead can still exceed the budget. Leave room for several frozen tables.

## Pressure and recovery

Write admission checks the existing memory estimate. At 70% a worker waits 20 ms for uploads
to catch up. At 90% it skips that wait. Both paths allow a final 15 ms before checking again.
The worker checks the oldest WAL-durable frozen table for upload progress. It tracks new
encoded bytes in 256 KiB steps. Retrying the same prefix does not count. Each advance during
a wait gives this uploader another 50 ms, up to four extensions. An upload that finishes
ends the wait immediately. Once spilling starts, queued tables without progress skip the wait.
The worker drains to 50%. The active table stays in memory. At 100% the writer waits for space.

For one segment with inline values and no sharding, a single PUT holds a complete encoded
table. The worker can copy these buffers straight to a local file and read its footer.
The table keeps a weak reference. The upload buffers expire on completion or cancellation
unless a copy is in progress. Multipart uploads release earlier blocks as they stream.
If such an upload stalls, the worker encodes the table again. It does the same for queued
tables, mixed segments, shards and blob packs. This limits memory use during uploads.

All writers that use the directory count in-flight files and live read mappings. The defaults
allow 256 files and leave 1 GiB free. The byte limit counts encoded data and reservations.
Filesystem metadata and allocation rounding need extra space. Set an appropriate free-space
reserve for the WAL and the other services on the device. Local errors retain the RAM copy.
A failed allocation retries with backoff and checks the previous requirement before writing.
If the disk or file limit prevents spill, the memory limit still applies to all tenants.

The worker writes an anonymous SST without a local fsync. A read-only mapping serves reads,
scans and tenant checkpoint creation. A blocking worker copies requested ranges into owned
buffers. Older iterators can retain their original memory or mapping until they close.
The memory estimate does not cap process RSS, page cache, or in-flight reader and upload buffers.

The normal uploader drains local files in the background. It verifies and uploads the encoded
bytes directly for one segment with inline, unsharded data. For a mixed file it streams
the retained keys into separate segment SSTs. Shards and blob packs use their usual writers.
The manifest still publishes in sequence order. A local spill cannot advance WAL replay or
allow WAL deletion. A new host needs the remote database and its WAL. It does not need the
scratch files. A new reservation reclaims abandoned leases.

An explicit memtable flush, a checkpoint that publishes a remote object and a default close
can still wait for remote storage. A WAL-only handoff requires a reachable WAL.
Spill gives finite headroom. It does not compact local files or guarantee a latency bound.

## Verification

`Db::spill_stats()` reports attempts, installations, bytes and failures, plus current pending
tables and bytes. The `reused` counter counts installations from single PUTs. Pending counts
exclude partial files and mappings that only old readers hold.

- Run the `spill::tests` library tests. They gate remote uploads and exercise WAL recovery.
- Run the `spill_pressure` example with a delay in milliseconds. It uses a separate in-memory
  WAL and throttles the other store. Set `DISTINCT_PAGES=1` to avoid overwriting the same keys.
- Run `tenant_publication none` or `tenant_publication scoped` with `PUBLICATION_POLL_MS=50`
  and `PUBLICATION_TRIGGER=6` to compare compaction scheduling under an eight-file limit.
- Set `PUBLICATION_SPILL_DIR` to enable spill in either example. Omit it for the control run.
