//! Prove gaps using block separators and the keys of boundary blocks.

use super::Occupied;
use std::collections::{BTreeSet, HashMap};
use std::ops::{Bound, Range, RangeBounds};
use std::sync::Arc;

use bytes::Bytes;

use crate::block_iterator::DataBlockIterator;
use crate::bytes_range::BytesRange;
use crate::db_state::{SsTableId, SsTableView};
use crate::error::SlateDBError;
use crate::flatbuffer_types::SsTableIndexOwned;
use crate::iter::IterationOrder;
use crate::read_trace::ReadTrace;
use crate::tablestore::{CompactionReadCache, TableStore};

pub(super) struct GapProbe<'a> {
    store: &'a TableStore,
    segment: &'a Bytes,
    pub(super) reads: CompactionReadCache,
    keys: HashMap<(SsTableId, usize), Vec<Bytes>>,
}

impl<'a> GapProbe<'a> {
    pub(super) fn new(store: &'a TableStore, segment: &'a Bytes) -> Self {
        Self {
            store,
            segment,
            reads: CompactionReadCache::default(),
            keys: HashMap::new(),
        }
    }

    /// A candidate can move only if each input that covers it proves an empty gap.
    /// Check all cheap index bounds before fetching any data for this candidate.
    pub(super) async fn occupied<'v>(
        &mut self,
        mut views: Vec<&'v SsTableView>,
        movable: impl Fn(&SsTableView) -> bool,
    ) -> Result<Vec<Occupied<'v>>, SlateDBError> {
        views.sort_by_key(|v| v.compacted_effective_start_key());
        let mut overlaps: Vec<Option<Vec<usize>>> =
            views.iter().map(|v| movable(v).then(Vec::new)).collect();
        if overlaps.iter().all(Option::is_none) {
            return Ok(Vec::new());
        }
        for (i, view) in views.iter().enumerate() {
            for (j, other) in views.iter().enumerate().skip(i + 1) {
                if !view
                    .compacted_effective_range()
                    .contains(other.compacted_effective_start_key())
                {
                    break;
                }
                record_overlap(&mut overlaps[i], view, other, j);
                record_overlap(&mut overlaps[j], other, view, i);
            }
        }

        let mut cuts = vec![BTreeSet::new(); views.len()];
        let mut moves = vec![false; views.len()];
        for (i, others) in overlaps.into_iter().enumerate() {
            let Some(others) = others else {
                continue;
            };
            if let Some(probes) = self.prove_gap(views[i], &views, &others).await? {
                moves[i] = true;
                for (j, blocks) in probes {
                    cuts[j].extend(blocks);
                }
            }
        }
        if !moves.contains(&true) {
            return Ok(Vec::new());
        }
        let mut occupied = Vec::new();
        for (i, view) in views.into_iter().enumerate() {
            if cuts[i].is_empty() {
                occupied.push(Occupied {
                    range: view.compacted_effective_range().clone(),
                    movable: moves[i].then_some(view),
                });
            } else {
                occupied.extend(
                    self.ranges(view, &cuts[i])
                        .into_iter()
                        .map(|range| Occupied {
                            range,
                            movable: None,
                        }),
                );
            }
        }
        Ok(occupied)
    }

    async fn prove_gap(
        &mut self,
        candidate: &SsTableView,
        views: &[&SsTableView],
        others: &[usize],
    ) -> Result<Option<Vec<(usize, Range<usize>)>>, SlateDBError> {
        let mut probes = Vec::new();
        for &j in others {
            let index = self.index(views[j]).await?;
            let blocks = boundary_blocks(&index, candidate);
            // Two separators inside the range bound a whole nonempty block.
            if blocks.len() > 2 {
                return Ok(None);
            }
            probes.push((j, blocks));
        }
        for (j, blocks) in &probes {
            for b in blocks.clone() {
                let keys = self.block_keys(views[*j], b).await?;
                let first = keys.partition_point(|k| k < candidate.compacted_effective_start_key());
                if keys
                    .get(first)
                    .is_some_and(|k| candidate.compacted_effective_range().contains(k))
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some(probes))
    }

    async fn index(&mut self, view: &SsTableView) -> Result<Arc<SsTableIndexOwned>, SlateDBError> {
        if let Some(index) = self.reads.indices.get(&view.sst.id) {
            return Ok(index.clone());
        }
        let index = self
            .store
            .read_probe_index(&view.sst, self.segment.clone())
            .await?;
        self.reads.indices.insert(view.sst.id, index.clone());
        Ok(index)
    }

    async fn block_keys(&mut self, view: &SsTableView, b: usize) -> Result<&[Bytes], SlateDBError> {
        let entry = self.keys.entry((view.sst.id, b));
        let keys = match entry {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let block = self
                    .store
                    .read_blocks_using_index(
                        &view.sst,
                        self.reads.indices[&view.sst.id].clone(),
                        b..b + 1,
                        false,
                        Some(self.segment.clone()),
                        &ReadTrace::none(),
                        None,
                    )
                    .await?
                    .pop_front()
                    .ok_or(SlateDBError::InvalidDBState)?;
                self.reads.blocks.insert((view.sst.id, b), block.clone());
                let mut iter = DataBlockIterator::new(
                    block,
                    view.sst.format_version,
                    IterationOrder::Ascending,
                )?;
                let mut keys = Vec::new();
                while let Some(row) = iter.next().await? {
                    if keys.last() != Some(&row.key) {
                        keys.push(row.key);
                    }
                }
                entry.insert(keys)
            }
        };
        Ok(keys)
    }

    fn ranges(&self, view: &SsTableView, cuts: &BTreeSet<usize>) -> Vec<BytesRange> {
        let outer = view.compacted_effective_range();
        let index = self.reads.indices[&view.sst.id].borrow();
        let meta = index.block_meta();
        let separator = |i| Bytes::copy_from_slice(meta.get(i).first_key().bytes());
        let opaque = |start: usize, end: usize| {
            if start == end {
                return None;
            }
            let upper = if end == meta.len() {
                Bound::Unbounded
            } else {
                Bound::Included(separator(end))
            };
            outer.intersect(&BytesRange::new(Bound::Included(separator(start)), upper))
        };
        let mut ranges = Vec::new();
        let mut start = 0;
        for &b in cuts {
            ranges.extend(opaque(start, b));
            for key in &self.keys[&(view.sst.id, b)] {
                if outer.contains(key) {
                    ranges.push(BytesRange::new(
                        Bound::Included(key.clone()),
                        Bound::Included(key.clone()),
                    ));
                }
            }
            start = b + 1;
        }
        ranges.extend(opaque(start, meta.len()));
        ranges
    }
}

fn record_overlap(
    overlaps: &mut Option<Vec<usize>>,
    candidate: &SsTableView,
    other: &SsTableView,
    j: usize,
) {
    let Some(list) = overlaps else {
        return;
    };
    let range = candidate.compacted_effective_range();
    let outer = other.compacted_effective_range();
    if range == outer
        || range.comparable_start_bound() < outer.comparable_start_bound()
        || range.comparable_end_bound() > outer.comparable_end_bound()
    {
        *overlaps = None;
    } else {
        list.push(j);
    }
}

fn boundary_blocks(index: &SsTableIndexOwned, view: &SsTableView) -> Range<usize> {
    let meta = index.borrow().block_meta();
    // A shortened separator can precede the block's first key. At an equal separator,
    // the preceding block can contain an older or newer version of the same key.
    let cut = |pred: &dyn Fn(&[u8]) -> bool| {
        let mut lo = 0;
        let mut hi = meta.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if pred(meta.get(mid).first_key().bytes()) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };
    let start = cut(&|k| k < view.compacted_effective_start_key().as_ref()).saturating_sub(1);
    let end = match view.compacted_effective_range().end_bound() {
        Bound::Included(k) => cut(&|v| v <= k.as_ref()),
        Bound::Excluded(k) => cut(&|v| v < k.as_ref()),
        Bound::Unbounded => meta.len(),
    };
    start..end
}
