//! Create a private L0 for a checkpoint. The live writer never installs this table.
use crate::bytes_range::BytesRange;
use crate::db::Db;
use crate::db_state::{SsTableId, SsTableView};
use crate::filter_iterator::FilterIterator;
use crate::iter::RowEntryIterator;
use crate::manifest::Manifest;
use crate::merge_iterator::MergeIterator;
use crate::oracle::Oracle;
use crate::retention_iterator::RetentionIterator;
use crate::Error;
use std::sync::Arc;

/// The reservation pins the base manifest. Its ID also protects the new SST
/// from GC until the published view owns it, including during multipart upload.
pub(crate) const PENDING_DELTA: &str = "slatedb-pending-range";

pub(super) struct Delta {
    pub base: u64,
    through: u64,
    tick: i64,
    rows: MergeIterator<'static>,
}

impl Delta {
    pub(super) fn capture(db: &Db, range: &BytesRange) -> Result<Self, Error> {
        // A reader holds the state lock only while it samples the committed sequence
        // and gets the memtable handles. A batch publishes its sequence after its rows.
        let (state, through) = {
            let guard = db.inner.state.read();
            (guard.view(), db.last_committed_seq())
        };
        let base = state.state.core().last_l0_seq;
        let tables = std::iter::once(state.memtable)
            .chain(state.state.imm_memtable.iter().map(|m| m.table()));
        let tick = tables
            .clone()
            .map(|t| t.last_tick())
            .max()
            .unwrap_or(i64::MIN);
        let rows = if db.inner.spill.get().is_some() {
            let iters = tables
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
            MergeIterator::new(tables.map(|m| m.range_ascending(range.clone())))?
        }
        .with_dedup(false);
        Ok(Self {
            base,
            through,
            tick,
            rows,
        })
    }

    pub(super) async fn attach(
        self,
        db: &Db,
        view: &mut Manifest,
        id: SsTableId,
    ) -> Result<(), Error> {
        // A normal flush can win the race to reserve the source manifest.
        // Use its new base and exclude all rows already present in that base.
        let core = &mut view.core;
        let base = core.last_l0_seq;
        if self.through <= base {
            return Ok(());
        }
        // Ignore newer commits before version filtering. Otherwise a later
        // overwrite could hide the version that belongs in this checkpoint.
        let through = self.through;
        let rows = FilterIterator::new(
            self.rows,
            Box::new(move |row| row.seq > base && row.seq <= through),
        );
        // Only the checkpoint reader needs these rows. Preserve merge operands
        // and tombstones over the base and apply the normal flush expiry rules.
        let mut rows = RetentionIterator::new(rows, None, false, self.tick, None).await?;
        rows.init().await?;
        let mut output = None;
        let mut last = base;
        let mut tick = core.last_l0_clock_tick;
        while let Some(row) = rows.next().await? {
            tokio::task::coop::consume_budget().await;
            last = last.max(row.seq);
            if let Some(ts) = row.create_ts {
                tick = tick.max(ts);
            }
            let writer = output.get_or_insert_with(|| db.inner.table_store.table_writer(id, None));
            writer.add_row(row, None).await?;
        }
        drop(rows);
        let Some(writer) = output else { return Ok(()) };
        if db.inner.oracle.last_remote_persisted_seq() < last {
            db.flush().await?;
            (db.inner.status_manager.durability_waiter())(last).await?;
        }
        let (sst, _) = writer.close().await?;
        Arc::make_mut(&mut core.tree)
            .l0
            .push_front(SsTableView::identity(sst));
        core.last_l0_seq = last;
        core.last_l0_clock_tick = tick;
        core.recent_snapshot_min_seq = last;
        Ok(())
    }
}
