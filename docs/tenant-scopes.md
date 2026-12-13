# Tenant scopes

Use one database per group of volumes that share a writer, WAL, cache and compactor.
Authorize each tenant before you call `db.tenant(id)`. The handle adds no worker or registry.
It prepends a 32-byte ID to every key. The suffix can be empty. Keep this encoding stable.
Keep raw database, object store and admin access in trusted code. Shared files can contain
data from multiple tenants. A scope gives no resource quota or separate encryption key.

## Read and write

* Use relative keys for reads, writes, scans and seeks. A row returns the relative key.
  The handle checks the physical key and value sizes before a write.
* Use `batch.tenant(id)` to build atomic writes. Check each result and discard a failed batch.
  The batch owner can select multiple tenants. Only trusted code should own the batch.
* Use `tenant.begin(isolation)` for one tenant. Two tenants can write the same suffix.
  The conflict index uses physical keys. Long transactions still cost conflict tracking
  across the shared database.
* A successful write or transaction commit can precede durability. Call `await_durable()`
  on its write handle to wait for the configured WAL or storage backend.
* A writer snapshot or transaction retains its tenant's visible versions. A scan can
  outlive its creator. Drop idle scans promptly. A derived snapshot can move forward to
  any committed sequence in the parent range. A reader snapshot holds the reader lease.

The embedded quiet compactor uses local pins when the epoch and published minimum agree.
Global snapshots and transactions keep a global lower bound. External workers, resumed jobs
and merge operators use the conservative minimum. Every tenant shares the write queue and
backpressure. Watch WAL latency, L0 depth, compaction backlog and old readers.

## Save a volume

1. Generate a unique operation UUID. Save the database identity, tenant ID, token and lifetime
   in the caller's durable job record before the first attempt.
2. Call `tenant.checkpoint_with_token(token, lifetime)`. Use `None` for an indefinite hold.
   A finite lifetime must be positive and fit the manifest's 32-bit Unix seconds.
   The writer rounds expiry up to the next whole second.
3. After a timeout or restart, retry the same operation while its lease remains valid.
   The first publication wins. A retry returns the original cut and does not extend the lease.
   Use `tenant.checkpoint_id(token)` to recover the ID without issuing a new create.
4. Open `DbReaderMode::Checkpoint(id)` on the source database. Select the same tenant on
   the reader. Keep the checkpoint alive until all readers and dependent operations finish.
5. Use `Admin::delete_checkpoint` to release the hold. Stop retries before deletion or expiry.
   Never reuse a token. Once GC removes the record, a repeated create can take a new cut.

The cut includes writes committed before the first successful attempt starts. It can include
concurrent writes. The writer can flush pending data for every tenant to publish the cut.
Quiesce a VM before you save its memory and volume together. A checkpoint gives no write lease.

A reservation pins the source manifest for up to five minutes during publication.
The writer rechecks its epoch and the reservation on retries. After interruption, GC removes
expired reservations and unreferenced views. Enable manifest and compacted file GC.
Keep the normal GC grace period. Checkpoint count increases the size of the shared manifest.
One checkpoint can keep an entire mixed SST. Limit how many permanent checkpoints you keep.

## Rollout

Upgrade every reader, writer, mirror, clone tool and GC worker before creating the first view.
Keep the ordinary manifest log and the `prefix-views/` directory in backups and replication.
The high bit of a manifest ID selects the view directory. Treat IDs as opaque unsigned values.
A view has no WAL replay interval. It references existing files and restricts their key ranges.

Before a downgrade, remove all dependent clones and projected checkpoints using a compatible
build. Verify that no live manifest holds a tagged reference. Test restore from a backup first.
This API covers checkpoints and reads. A writable move also needs ownership transfer and
source file lifetime management. It does not follow from opening a saved view.
