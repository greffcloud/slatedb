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

    async fn first_block_key(
        &mut self,
        view: &SsTableView,
        block: usize,
    ) -> Result<Bytes, SlateDBError> {
        self.block_keys(view, block)
            .await?
            .first()
            .cloned()
            .ok_or(SlateDBError::InvalidDBState)
    }

    async fn last_block_key(
        &mut self,
        view: &SsTableView,
        block: usize,
    ) -> Result<Bytes, SlateDBError> {
        self.block_keys(view, block)
            .await?
            .last()
            .cloned()
            .ok_or(SlateDBError::InvalidDBState)
    }

    /// Split partially covered inputs at full data blocks. Count bytes per physical SST.
    pub(super) async fn clipped_inputs(
        &mut self,
        views: &[&SsTableView],
        targets: &BTreeSet<SsTableId>,
        floor: u64,
        waste: f64,
        rand: &slatedb_common::DbRand,
        allows: impl Fn(&SsTableView) -> bool,
    ) -> Result<(Vec<SsTableView>, BTreeSet<ulid::Ulid>), SlateDBError> {
        let mut candidates = Vec::new();
        let mut totals = HashMap::<SsTableId, u64>::new();
        for &view in views {
            if !targets.contains(&view.sst.id) {
                candidates.push(Vec::new());
                continue;
            }
            let outer = view.compacted_effective_range();
            let others: Vec<_> = views
                .iter()
                .filter(|other| other.id != view.id)
                .map(|other| other.compacted_effective_range())
                .filter(|range| outer.intersects(range))
                .collect();
            let mut slices = Vec::new();
            if view.sst.info.filter_offset >= floor
                && view.sst.info.last_entry.is_some()
                && (!others.is_empty() || view.visible_range().is_some())
                && !others
                    .iter()
                    .any(|range| range.intersect(outer).as_ref() == Some(outer))
            {
                let index = self.index(view).await?;
                let meta = index.borrow().block_meta();
                let physical_end = view.sst.info.filter_offset;
                let offset = |i| {
                    if i == meta.len() {
                        physical_end
                    } else {
                        meta.get(i).offset()
                    }
                };
                let separator = |i| Bytes::copy_from_slice(meta.get(i).first_key().bytes());
                // A separator can precede the first key. Its predecessor can contain the same key.
                // Inclusive bounds make this first pass conservative at both ends.
                let mut clean = Vec::with_capacity(meta.len());
                for b in 0..meta.len() {
                    let start = separator(b);
                    let end = if b + 1 < meta.len() {
                        separator(b + 1)
                    } else {
                        view.sst
                            .info
                            .last_entry
                            .clone()
                            .ok_or(SlateDBError::InvalidDBState)?
                    };
                    let span = BytesRange::new(Bound::Included(start), Bound::Included(end));
                    clean.push(
                        outer.intersects(&span) && others.iter().all(|r| !r.intersects(&span)),
                    );
                }
                let mut b = 0;
                while b < clean.len() {
                    if !clean[b] {
                        b += 1;
                        continue;
                    }
                    let mut start = b;
                    while b < clean.len() && clean[b] {
                        b += 1;
                    }
                    // Keep complete blocks. Check actual keys on both sides of each cut.
                    let mut end = b;
                    while start < end {
                        let key = self.first_block_key(view, start).await?;
                        if outer.contains(&key)
                            && (start == 0 || self.last_block_key(view, start - 1).await? < key)
                        {
                            break;
                        }
                        start += 1;
                    }
                    while end > start {
                        let last = self.last_block_key(view, end - 1).await?;
                        if outer.contains(&last)
                            && (end == meta.len() || self.first_block_key(view, end).await? > last)
                        {
                            break;
                        }
                        end -= 1;
                    }
                    let bytes = offset(end) - offset(start);
                    if bytes < floor {
                        continue;
                    }
                    let lo = self.first_block_key(view, start).await?;
                    let hi = if end == meta.len() {
                        outer.end_bound().cloned()
                    } else {
                        let next = self.first_block_key(view, end).await?;
                        Bound::Excluded(next)
                    };
                    let Some(range) = outer.intersect(&BytesRange::new(Bound::Included(lo), hi))
                    else {
                        continue;
                    };
                    if others.iter().any(|r| r.intersects(&range)) {
                        continue;
                    }
                    if let Some(slice) = view.try_with_visible_range(range, rand).filter(&allows) {
                        slices.push(slice);
                        *totals.entry(view.sst.id).or_default() += bytes;
                    }
                }
            }
            candidates.push(slices);
        }

        let mut result = Vec::new();
        let mut blocked = BTreeSet::new();
        for (&view, slices) in views.iter().zip(candidates) {
            let retained = totals.get(&view.sst.id).copied().unwrap_or(0);
            if slices.is_empty()
                || (retained as f64) < (1.0 - waste) * view.sst.info.filter_offset.max(1) as f64
            {
                if targets.contains(&view.sst.id) && view.visible_range().is_some() {
                    blocked.insert(view.id);
                }
                result.push(view.clone());
                continue;
            }
            let outer = view.compacted_effective_range();
            let mut cursor = outer.start_bound().cloned();
            for slice in slices {
                let start = slice.compacted_effective_start_key();
                if let Some(range) =
                    BytesRange::try_new(cursor.clone(), Bound::Excluded(start.clone()))
                {
                    if let Some(dirty) = view.try_with_visible_range(range, rand) {
                        blocked.insert(dirty.id);
                        result.push(dirty);
                    }
                }
                cursor = match slice.compacted_effective_range().end_bound() {
                    Bound::Excluded(k) => Bound::Included(k.clone()),
                    _ => Bound::Unbounded,
                };
                result.push(slice);
            }
            if cursor != Bound::Unbounded {
                if let Some(range) = BytesRange::try_new(cursor, outer.end_bound().cloned()) {
                    if let Some(dirty) = view.try_with_visible_range(range, rand) {
                        blocked.insert(dirty.id);
                        result.push(dirty);
                    }
                }
            }
        }
        Ok((result, blocked))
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
