//! Create a private L0 for a checkpoint. The live writer never installs this table.
use crate::bytes_range::BytesRange;
use crate::db::Db;
use crate::db_state::{SsTableId, SsTableView};
use crate::error::SlateDBError;
use crate::filter_iterator::FilterIterator;
use crate::iter::RowEntryIterator;
use crate::manifest::{Manifest, ProjectionConfig};
use crate::mem_table::KVTable;
use crate::merge_iterator::MergeIterator;
use crate::oracle::Oracle;
use crate::retention_iterator::RetentionIterator;
use crate::Error;
use bytes::Bytes;
use futures::{stream::FuturesUnordered, StreamExt};
use std::sync::Arc;

/// The reservation pins the base manifest. Its ID also protects the new SST
/// from GC until the published view owns it, including during multipart upload.
pub(crate) const PENDING_DELTA: &str = "slatedb-pending-range";

pub(super) struct Delta {
    pub base: u64,
    through: u64,
    tick: i64,
    tables: Vec<Arc<KVTable>>,
    ranges: smallvec::SmallVec<[(Bytes, BytesRange); 1]>,
}

struct Upload<'a> {
    segment: &'a Bytes,
    sst: SsTableView,
    last: u64,
    tick: i64,
}

impl Upload<'_> {
    fn install(self, view: &mut Manifest) -> Result<(), Error> {
        let core = &mut view.core;
        let tree = if self.segment.is_empty() {
            Arc::make_mut(&mut core.tree)
        } else {
            core.maybe_insert_tree(self.segment)?
        };
        tree.l0.push_front(self.sst);
        core.last_l0_seq = core.last_l0_seq.max(self.last);
        core.last_l0_clock_tick = core.last_l0_clock_tick.max(self.tick);
        core.recent_snapshot_min_seq = core.last_l0_seq;
        Ok(())
    }
}

impl Delta {
    pub(super) fn capture(db: &Db, config: &ProjectionConfig) -> Result<Self, Error> {
        // A reader holds the state lock only while it samples the committed sequence
        // and gets the memtable handles. A batch publishes its sequence after its rows.
        let (state, through) = {
            let guard = db.inner.state.read();
            (guard.view(), db.last_committed_seq())
        };
        let base = state.state.core().last_l0_seq;
        let tables: Vec<_> = std::iter::once(state.memtable)
            .chain(state.state.imm_memtable.iter().map(|m| m.table()))
            .collect();
        let tick = tables
            .iter()
            .map(|t| t.last_tick())
            .max()
            .unwrap_or(i64::MIN);
        let mut ranges = smallvec::SmallVec::new();
        if let Some(range) = &config.global_range {
            ranges.push((Bytes::new(), range.clone()));
        } else {
            // Include segments still in memory. They may have no manifest entry yet.
            let project = config
                .segment_projection
                .as_ref()
                .ok_or(SlateDBError::InvalidDBState)?;
            let mut segments = std::collections::BTreeSet::new();
            for table in &tables {
                segments.extend(table.touched_segments());
            }
            for segment in segments {
                let range = project(&segment)?;
                ranges.push((segment, range));
            }
        }
        Ok(Self {
            base,
            through,
            tick,
            tables,
            ranges,
        })
    }

    pub(super) fn outputs(&self) -> usize {
        self.ranges.len()
    }

    fn rows(&self, range: &BytesRange) -> Result<MergeIterator<'static>, Error> {
        let rows = if self.tables.iter().any(|m| m.local.is_some()) {
            let iters = self
                .tables
                .iter()
                .filter_map(|m| {
                    m.read_iter(
                        range.clone(),
                        crate::iter::IterationOrder::Ascending,
                        crate::read_trace::ReadTrace::none(),
                    )
                    .transpose()
                })
                .collect::<Result<Vec<_>, _>>()?;
            MergeIterator::new(iters)?
        } else {
            MergeIterator::new(self.tables.iter().map(|m| m.range_ascending(range.clone())))?
        };
        Ok(rows.with_dedup(false))
    }

    pub(super) async fn attach(
        self,
        db: &Db,
        view: &mut Manifest,
        ids: &[uuid::Uuid],
    ) -> Result<(), Error> {
        // A normal flush can advance the base during reservation. Every range must use
        // that same base, even when an earlier segment has a newer last sequence.
        let base = view.core.last_l0_seq;
        if self.through <= base {
            return Ok(());
        }
        if ids.len() < self.ranges.len() {
            return Err(SlateDBError::InvalidDBState.into());
        }
        // Each checkpoint already holds one slot. Never wait for extra slots while
        // holding it. Other checkpoints can finish even if every slot is in use.
        let slots = db.checkpoint_slots();
        let spare = self
            .ranges
            .len()
            .saturating_sub(1)
            .min(slots.available_permits());
        let extra = u32::try_from(spare)
            .ok()
            .filter(|&n| n > 0)
            .and_then(|n| slots.try_acquire_many(n).ok());
        let mut ranges = self.ranges.iter().zip(ids);
        if let Some(permits) = extra {
            let mut uploads = FuturesUnordered::new();
            let limit = 1 + permits.num_permits();
            loop {
                while uploads.len() < limit {
                    let Some(((segment, range), id)) = ranges.next() else {
                        break;
                    };
                    uploads.push(self.upload(db, base, segment, range, *id));
                }
                let Some(result) = uploads.next().await else {
                    break;
                };
                if let Some(upload) = result? {
                    upload.install(view)?;
                }
            }
        } else {
            // Avoid a queue allocation for the common single-segment checkpoint.
            for ((segment, range), id) in ranges {
                if let Some(upload) = self.upload(db, base, segment, range, *id).await? {
                    upload.install(view)?;
                }
            }
        }
        // The view remains private until every upload and this durability check succeed.
        let last = view.core.last_l0_seq;
        if last > base && db.inner.oracle.last_remote_persisted_seq() < last {
            db.flush().await?;
            (db.inner.status_manager.durability_waiter())(last).await?;
        }
        Ok(())
    }

    async fn upload<'a>(
        &self,
        db: &Db,
        base: u64,
        segment: &'a Bytes,
        range: &BytesRange,
        id: uuid::Uuid,
    ) -> Result<Option<Upload<'a>>, Error> {
        let rows = self.rows(range)?;
        let id = SsTableId::from(ulid::Ulid(id.as_u128()));
        // Ignore newer commits before version filtering. Otherwise a later
        // overwrite could hide the version that belongs in this checkpoint.
        let through = self.through;
        let rows = FilterIterator::new(
            rows,
            Box::new(move |row| row.seq > base && row.seq <= through),
        );
        // Only the checkpoint reader needs these rows. Preserve merge operands
        // and tombstones over the base and apply the normal flush expiry rules.
        let mut rows = RetentionIterator::new(rows, None, false, self.tick, None).await?;
        rows.init().await?;
        let mut output = None;
        let mut last = base;
        let mut tick = i64::MIN;
        while let Some(row) = rows.next().await? {
            tokio::task::coop::consume_budget().await;
            last = last.max(row.seq);
            if let Some(ts) = row.create_ts {
                tick = tick.max(ts);
            }
            let writer = output.get_or_insert_with(|| {
                db.inner
                    .table_store
                    .table_writer(id, (!segment.is_empty()).then(|| segment.clone()))
            });
            writer.add_row(row, None).await?;
        }
        drop(rows);
        let Some(writer) = output else {
            return Ok(None);
        };
        let (sst, _) = writer.close().await?;
        Ok(Some(Upload {
            segment,
            sst: SsTableView::identity(sst),
            last,
            tick,
        }))
    }
}
