use crate::db::DbInner;
use crate::db_state::{SsTableHandle, SsTableId};
use crate::error::SlateDBError;
#[cfg(test)]
use crate::format::sst::EncodedSsTable;
use crate::iter::RowEntryIterator;
use crate::mem_table::KVTable;
use crate::merge_operator::{MergeOperatorIterator, MergeOperatorRequiredIterator};
use crate::oracle::Oracle;
use crate::read_trace::ReadTrace;
use crate::retention_iterator::RetentionIterator;
use crate::retrying_object_store::RetryingObjectStore;
use crate::snapshot_manager::Retention;
use crate::tablestore::EncodedSsTableWriter;
use bytes::Bytes;
use log::warn;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;
use ulid::Ulid;

pub(crate) const MAX_L0_SHARDS: usize = 1 << 24;

/// Best-effort cleanup after a writer fails partway through.
///
/// Tells object storage to discard any part of this SST already
/// uploaded. If the abort call itself fails, only logs a warning. The
/// caller returns its original error either way.
async fn abort_writer(writer: &mut EncodedSsTableWriter) {
    if let Err(e) = writer.abort().await {
        warn!("failed to abort sst writer after error [error={:?}]", e);
    }
}

/// One uploaded SST from a memtable flush, tagged with the segment it
/// belongs to (RFC-0024). An empty `prefix` denotes the compatibility-encoded
/// `prefix=""` segment whose state lives in the manifest's top-level tree.
#[derive(Clone)]
pub(crate) struct SegmentedSstHandle {
    pub(crate) prefix: Bytes,
    pub(crate) sst_handle: SsTableHandle,
    pub(crate) encoded_bytes: u64,
}

// `BufWriter` wraps an `object_store::Error` inside `std::io::Error` through
// `AsyncWrite`. Find the original error before applying the shared retry rule.
// Without this step, `NotSupported` can retry forever.
pub(crate) fn should_retry_upload_error(error: &SlateDBError) -> bool {
    match error {
        SlateDBError::ObjectStoreError(error) => RetryingObjectStore::should_retry(error),
        SlateDBError::IoError(error) => {
            let Some(source) = error.get_ref() else {
                return true;
            };
            let mut source: Option<&(dyn std::error::Error + 'static)> = Some(source);
            while let Some(error) = source {
                if let Some(error) = error.downcast_ref::<object_store::Error>() {
                    return RetryingObjectStore::should_retry(error);
                }
                if let Some(error) = error.downcast_ref::<Arc<object_store::Error>>() {
                    return RetryingObjectStore::should_retry(error);
                }
                source = error.source();
            }
            true
        }
        _ => false,
    }
}

/// Owns the close tasks for one flush attempt. Dropping it cancels those tasks.
struct PendingSstUploads {
    slots: Arc<Semaphore>,
    tasks: JoinSet<Result<SegmentedSstHandle, SlateDBError>>,
    cancel: CancellationToken,
    uploaded: Vec<SegmentedSstHandle>,
}

impl PendingSstUploads {
    fn new(slots: &Arc<Semaphore>) -> Self {
        Self {
            slots: Arc::clone(slots),
            tasks: JoinSet::new(),
            cancel: CancellationToken::new(),
            uploaded: Vec::new(),
        }
    }

    fn collect(
        &mut self,
        result: Result<Result<SegmentedSstHandle, SlateDBError>, JoinError>,
    ) -> Result<(), SlateDBError> {
        let sst = result.map_err(|error| {
            if error.is_cancelled() {
                SlateDBError::BackgroundTaskCancelled(format!("l0_sst_close: {error}"))
            } else {
                SlateDBError::BackgroundTaskPanic(format!("l0_sst_close: {error}"))
            }
        })??;
        self.uploaded.push(sst);
        Ok(())
    }

    fn collect_ready(&mut self) -> Result<(), SlateDBError> {
        while let Some(result) = self.tasks.try_join_next() {
            self.collect(result)?;
        }
        Ok(())
    }

    async fn acquire(&mut self) -> Result<OwnedSemaphorePermit, SlateDBError> {
        let acquire = Arc::clone(&self.slots).acquire_owned();
        tokio::pin!(acquire);
        loop {
            tokio::select! {
                biased;
                Some(result) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    self.collect(result)?;
                }
                permit = &mut acquire => {
                    return permit.map_err(|_| SlateDBError::InvalidDBState);
                }
            }
        }
    }

    fn close(&mut self, prefix: Bytes, writer: EncodedSsTableWriter, permit: OwnedSemaphorePermit) {
        let cancel = self.cancel.clone();
        let close = async move {
            // Keep the slot until the writer finishes, including its cache writes.
            let _permit = permit;
            let (sst_handle, encoded_bytes) = writer.close_unless_cancelled(&cancel).await?;
            Ok(SegmentedSstHandle {
                prefix,
                sst_handle,
                encoded_bytes,
            })
        };
        self.tasks
            .spawn(crate::utils::with_optional_subscriber(close));
    }

    async fn finish(
        mut self,
        mut result: Result<(), SlateDBError>,
    ) -> Result<Vec<SegmentedSstHandle>, SlateDBError> {
        let is_fatal = |result: &Result<(), SlateDBError>| {
            result
                .as_ref()
                .is_err_and(|error| !should_retry_upload_error(error))
        };
        loop {
            if is_fatal(&result) {
                // A fatal error forbids retries. Cancel siblings that can otherwise
                // retry forever, and await cancellation to release their upload slots.
                self.cancel.cancel();
            }
            // Settle every upload before retrying with the same SST ids.
            let Some(upload) = self.tasks.join_next().await else {
                break;
            };
            if let Err(error) = self.collect(upload) {
                // A fatal error takes precedence over an earlier retryable error.
                if result.is_ok() || (!is_fatal(&result) && !should_retry_upload_error(&error)) {
                    result = Err(error);
                }
            }
        }
        result?;
        self.uploaded
            .sort_by(|a, b| (&a.prefix, a.sst_handle.id).cmp(&(&b.prefix, b.sst_handle.id)));
        Ok(self.uploaded)
    }
}

impl DbInner {
    /// Stream the retained rows into one or more SSTs per segment.
    /// Without a segment extractor, all entries belong to the empty prefix.
    ///
    /// Each writer holds a shared upload slot from creation through completion.
    /// At a segment boundary, its close runs in the background while the next
    /// segment starts if a slot is available. Blocks stream as they are built.
    /// Small SSTs stay buffered until close, and large SSTs use multipart uploads.
    ///
    /// On error, abort the active writer. Before retrying, settle all close tasks.
    /// On fatal errors, cancel and await the close tasks instead.
    /// Completed SSTs stay uploaded. Results are sorted by segment prefix.
    pub(crate) async fn stream_imm_ssts(
        &self,
        imm_table: Arc<KVTable>,
        retention: impl Into<Retention>,
        segment_sst_ids: &BTreeMap<Bytes, Ulid>,
        upload_slots: &Arc<Semaphore>,
        shard_limit: usize,
    ) -> Result<Vec<SegmentedSstHandle>, SlateDBError> {
        let touched = if self.segment_extractor.is_none() {
            std::collections::BTreeSet::from([Bytes::new()])
        } else {
            let touched = imm_table.touched_segments();
            if touched.is_empty() && !imm_table.is_empty() {
                return Err(SlateDBError::InvalidDBState);
            }
            touched
        };
        let mut prefixes = touched.into_iter();
        let Some(mut prefix) = prefixes.next() else {
            return Ok(Vec::new());
        };
        // The spill encoder already applied merge and retention. Stream its rows
        // through the normal pack and shard writers without applying either twice.
        let mut entries: Box<dyn RowEntryIterator> = if let Some(local) = &imm_table.local {
            let mut it = local
                .iter(
                    crate::bytes_range::BytesRange::unbounded(),
                    crate::iter::IterationOrder::Ascending,
                )?
                .ok_or(SlateDBError::InvalidDBState)?;
            it.init().await?;
            Box::new(it)
        } else {
            Box::new(
                self.iter_imm_table(imm_table.clone(), retention.into())
                    .await?,
            )
        };
        let mut uploads = PendingSstUploads::new(upload_slots);
        let mut active: Option<(EncodedSsTableWriter, OwnedSemaphorePermit)> = None;
        let target = self.settings.l0_max_sst_size.filter(|size| *size > 0);
        let mut can_roll = target.is_some();
        let mut packs = crate::blob_pack::PackWriter::default();
        let mut shard = 0usize;
        let mut shard_bytes = 0usize;
        let report_progress = self.spill.get().is_some() && imm_table.local.is_none();
        let mut encoded = 0usize;
        let mut previous_key = Bytes::new();
        let result = async {
            while let Some(mut entry) = entries.next().await? {
                while !entry.key.starts_with(prefix.as_ref()) {
                    if let Some((writer, permit)) = active.take() {
                        uploads.close(prefix.clone(), writer, permit);
                    }
                    shard = 0;
                    shard_bytes = 0;
                    can_roll = target.is_some();
                    prefix = prefixes.next().ok_or(SlateDBError::InvalidDBState)?;
                }
                if let Some(max) = target.filter(|max| {
                    can_roll
                        && (shard + 1) < shard_limit
                        && shard_bytes >= *max
                        && entry.key != previous_key
                }) {
                    // Check the tail only at a possible split. The immutable table stays pinned.
                    let mut tail = imm_table
                        .read_iter(
                            crate::bytes_range::BytesRange::from(entry.key.clone()..),
                            crate::iter::IterationOrder::Ascending,
                            ReadTrace::none(),
                        )?
                        .ok_or(SlateDBError::InvalidDBState)?;
                    tail.init().await?;
                    let mut remaining = 0usize;
                    while remaining < max / 4 {
                        let Some(row) = tail.next().await? else { break };
                        if !row.key.starts_with(&prefix) {
                            break;
                        }
                        let mut bytes = row.estimated_size();
                        if let crate::types::ValueDeletable::Value(value) = &row.value {
                            if self
                                .settings
                                .blob_min_value_size
                                .is_some_and(|min| value.len() >= min)
                            {
                                bytes =
                                    bytes - value.len() + crate::blob_pack::BlobRef::ENCODED_LEN;
                            }
                        }
                        remaining = remaining.saturating_add(bytes);
                    }
                    if remaining >= max / 4 {
                        let (writer, permit) = active.take().ok_or(SlateDBError::InvalidDBState)?;
                        uploads.close(prefix.clone(), writer, permit);
                        shard += 1;
                        if shard >= MAX_L0_SHARDS {
                            return Err(SlateDBError::InvalidDBState);
                        }
                        shard_bytes = 0;
                    } else {
                        can_roll = false;
                    }
                }
                if active.is_none() {
                    let id = segment_sst_ids
                        .get(&prefix)
                        .copied()
                        .ok_or(SlateDBError::InvalidDBState)?;
                    let id = Ulid(id.0 + shard as u128);
                    let permit = uploads.acquire().await?;
                    let writer = self
                        .table_store
                        .table_writer(SsTableId::from(id), Some(prefix.clone()));
                    // Reuse only an upload that covers the entire frozen table.
                    if report_progress
                        && segment_sst_ids.len() == 1
                        && target.is_none()
                        && self.settings.blob_min_value_size.is_none()
                    {
                        writer.share_with_spill(&imm_table);
                    }
                    active = Some((writer, permit));
                }
                let mut pack_id = None;
                if let crate::types::ValueDeletable::Value(value) = &entry.value {
                    if self
                        .settings
                        .blob_min_value_size
                        .is_some_and(|min| value.len() >= min)
                    {
                        #[cfg(feature = "lz4")]
                        let compress = self.settings.compression_codec
                            == Some(crate::config::CompressionCodec::Lz4);
                        #[cfg(not(feature = "lz4"))]
                        let compress = false;
                        let reference = packs
                            .append(
                                &self.table_store,
                                segment_sst_ids[&prefix],
                                value,
                                compress,
                                self.settings.blob_target_pack_size,
                            )
                            .await?;
                        pack_id = Some(reference.id);
                        entry.value = crate::types::ValueDeletable::Value(reference.encode());
                    }
                }
                if can_roll {
                    previous_key = entry.key.clone();
                    shard_bytes = shard_bytes.saturating_add(entry.estimated_size());
                }
                let finished_block = active
                    .as_mut()
                    .expect("active writer")
                    .0
                    .add_row(entry, pack_id)
                    .await?;
                if let Some(bytes) = finished_block {
                    if report_progress {
                        imm_table.upload.advance(&mut encoded, bytes);
                    }
                    uploads.collect_ready()?;
                }
                tokio::task::coop::consume_budget().await;
            }
            if let Some((writer, permit)) = active.take() {
                uploads.close(prefix, writer, permit);
            }
            packs.close().await
        }
        .await;
        if result.is_err() {
            packs.abort().await;
        }
        if let Some((mut writer, _permit)) = active {
            abort_writer(&mut writer).await;
        }
        uploads.finish(result).await
    }

    /// Write `encoded_sst` to object storage at `id` and advance the
    /// monotonic durable tick from `imm_table`.
    #[cfg(test)]
    pub(crate) async fn upload_sst(
        &self,
        id: &SsTableId,
        encoded_sst: &EncodedSsTable,
        segment: Bytes,
    ) -> Result<SsTableHandle, SlateDBError> {
        let handle = self
            .table_store
            .write_sst(id, encoded_sst, Some(segment))
            .await?;
        Ok(handle)
    }

    /// Test helper: build L0 SSTs from `imm_table` via the segment-aware
    /// path ([`Self::stream_imm_ssts`]) and upload each one with a freshly
    /// allocated [`db_state::SsTableId`]. Returns the resulting
    /// handles in the same order as the segments. Without an extractor the
    /// result is at most one handle; an empty Vec means retention pruned
    /// every entry.
    #[cfg(test)]
    pub(crate) async fn flush_l0_for_test(
        &self,
        imm_table: Arc<KVTable>,
    ) -> Result<Vec<SsTableHandle>, SlateDBError> {
        use crate::utils::IdGenerator;
        // Tests that construct an `imm_table` outside the write path
        // must call `KVTable::record_touched_segments` themselves
        // before dispatching here.
        let mut prefixes = imm_table.touched_segments();
        if prefixes.is_empty() {
            prefixes.insert(Bytes::new());
        }
        let segment_sst_ids: BTreeMap<Bytes, Ulid> = prefixes
            .into_iter()
            .map(|p| (p, self.rand.rng().gen_ulid(self.system_clock.as_ref())))
            .collect();
        let min_retention_seq = self.compute_min_retention_seq();
        let segments = self
            .stream_imm_ssts(
                imm_table,
                min_retention_seq,
                &segment_sst_ids,
                &Arc::new(Semaphore::new(self.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await?;
        Ok(segments.into_iter().map(|s| s.sst_handle).collect())
    }

    /// Compute the retention boundary for this flush.
    ///
    /// The boundary is the lowest sequence number this flush must keep
    /// a version for. It is the minimum of three values: the durable
    /// watermark, the oldest open snapshot's sequence, and the oldest
    /// open transaction's sequence.
    ///
    /// Remote readers (`DurabilityLevel::Remote`) cap visibility at the
    /// durable watermark, so at least one version at or below the
    /// boundary must survive for each key. Otherwise a remote reader
    /// skips a newer non-durable version and falls back to an even
    /// older value.
    ///
    /// The read is not atomic. A snapshot or transaction may open or
    /// close between the reads of the three inputs. Taking the minimum
    /// still yields a safe boundary, so the race is acceptable.
    ///
    /// Flushes of a memtable use [`DbInner::flush_retention`].
    #[cfg(test)]
    pub(crate) fn compute_min_retention_seq(&self) -> Option<u64> {
        self.retention_at(self.oracle.last_remote_persisted_seq())
            .min
    }

    /// Compute the retention boundary for a memtable ending at `last_seq`.
    ///
    /// With the WAL enabled, the L0 is published only after the WAL is
    /// durable through `last_seq` (#1255). A [`crate::RawDbReader`] also raises
    /// its durable watermark to the manifest's `last_l0_seq`. A reader
    /// cannot therefore see this L0 with a durable watermark below `last_seq`.
    /// Use the greater of `last_seq` and the current durable watermark as
    /// the durable input to the boundary.
    ///
    /// Without the WAL, use the current durable watermark. In either case,
    /// an open snapshot or transaction may lower the boundary.
    ///
    /// Compute the boundary once per upload and reuse it across retries so
    /// each attempt retains the same entries.
    pub(crate) fn flush_retention(&self, last_seq: u64) -> Retention {
        let durable_seq = self.oracle.last_remote_persisted_seq();
        if self.wal_enabled {
            self.retention_at(durable_seq.max(last_seq))
        } else {
            self.retention_at(durable_seq)
        }
    }

    /// The retention boundary with `durable_seq` as its durable input.
    pub(crate) fn retention_at(&self, durable_seq: u64) -> Retention {
        // A transaction can hand its pin to a snapshot. Sample in the same order.
        self.snapshot_manager
            .retention(self.txn_manager.retention_plan(durable_seq))
    }

    #[cfg(test)]
    pub(crate) fn compute_flush_retention_seq(&self, last_seq: u64) -> Option<u64> {
        self.flush_retention(last_seq).min
    }

    pub(crate) async fn iter_imm_table(
        &self,
        imm_table: Arc<KVTable>,
        retention: Retention,
    ) -> Result<RetentionIterator<Box<dyn RowEntryIterator>>, SlateDBError> {
        let min_retention_seq = retention.min;
        let merge_iter = if let Some(merge_operator) = self.flush_merge_operator.clone() {
            Box::new(MergeOperatorIterator::new(
                merge_operator,
                imm_table.iter(),
                false,
                min_retention_seq,
                ReadTrace::none(),
            ))
        } else {
            Box::new(MergeOperatorRequiredIterator::new(imm_table.iter()))
                as Box<dyn RowEntryIterator>
        };
        let mut iter = RetentionIterator::new(
            merge_iter,
            min_retention_seq,
            false,
            imm_table.last_tick(),
            None,
        )
        .await?;
        // A merge operator needs the same boundary as its retention iterator.
        if self.flush_merge_operator.is_none() {
            iter.scopes = retention.scopes;
        }
        iter.init().await?;
        Ok(iter)
    }
}

#[cfg(test)]
mod tests {
    use super::MAX_L0_SHARDS;
    use crate::block_iterator::BlockIteratorLatest;
    use crate::db::Db;
    use crate::db_state::SsTableHandle;
    use crate::error::SlateDBError;
    use crate::error::SlateDBError::MergeOperatorMissing;
    use crate::iter::RowEntryIterator;
    use crate::mem_table::WritableKVTable;
    use crate::merge_operator::{MERGE_OPERATOR_FLUSH_PATH, MERGE_OPERATOR_READ_PATH};
    use crate::object_store::memory::InMemory;
    use crate::read_trace::ReadTrace;
    use crate::test_utils::{
        lookup_merge_operator_operands, FixedThreeBytePrefixExtractor, StringConcatMergeOperator,
    };
    use crate::types::{RowEntry, ValueDeletable};
    use bytes::Bytes;
    use rstest::rstest;
    use slatedb_common::metrics::test_recorder_helper;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tokio::sync::Semaphore;
    use ulid::Ulid;

    #[tokio::test]
    async fn should_report_a_cancelled_close_task_as_cancelled_not_panicked() {
        let slots = Arc::new(Semaphore::new(1));
        let mut uploads = super::PendingSstUploads::new(&slots);
        uploads.tasks.spawn(std::future::pending());
        uploads.tasks.abort_all();

        let joined = uploads.tasks.join_next().await.unwrap();

        assert!(matches!(
            uploads.collect(joined),
            Err(SlateDBError::BackgroundTaskCancelled(_))
        ));
    }

    fn preallocate_ids(prefixes: impl IntoIterator<Item = Bytes>) -> BTreeMap<Bytes, Ulid> {
        prefixes.into_iter().map(|p| (p, Ulid::new())).collect()
    }

    async fn setup_test_db_with_merge_operator() -> Db {
        setup_test_db(true).await
    }

    async fn setup_test_db_without_merge_operator() -> Db {
        setup_test_db(false).await
    }

    async fn setup_test_db(set_merge_operator: bool) -> Db {
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let builder = Db::builder("/tmp/test_flush_unsegmented_sst", object_store);
        let builder = if set_merge_operator {
            builder.with_merge_operator(Arc::new(StringConcatMergeOperator))
        } else {
            builder
        };
        builder.build().await.unwrap()
    }

    async fn verify_sst(
        db: &Db,
        sst_handle: &SsTableHandle,
        entries: &[(Bytes, u64, ValueDeletable)],
    ) {
        let index = db
            .inner
            .table_store
            .read_index(
                sst_handle,
                true,
                Some(Bytes::new()),
                &ReadTrace::none(),
                None,
            )
            .await
            .unwrap();
        let block_count = index.borrow().block_meta().len();
        let blocks = db
            .inner
            .table_store
            .read_blocks(sst_handle, 0..block_count, Some(Bytes::new()))
            .await
            .unwrap();
        let mut found_entries = Vec::new();
        for block in blocks {
            let mut block_iter = BlockIteratorLatest::new_ascending(block);
            block_iter.init().await.unwrap();

            while let Some(entry) = block_iter.next().await.unwrap() {
                found_entries.push((entry.key.clone(), entry.seq, entry.value.clone()));
            }
        }
        assert_eq!(entries.len(), found_entries.len());
        for i in 0..found_entries.len() {
            let (actual_key, actual_seq, actual_value) = &found_entries[i];
            let (expected_key, expected_seq, expected_value) = &entries[i];
            assert_eq!(expected_key, actual_key);
            assert_eq!(expected_seq, actual_seq);
            assert_eq!(expected_value, actual_value);
        }
    }

    struct FlushImmTableTestCase {
        min_active_seq: u64,
        row_entries: Vec<RowEntry>,
        expected_entries: Vec<(Bytes, u64, ValueDeletable)>,
    }

    #[rstest]
    #[case::flush_empty_table(FlushImmTableTestCase {
        min_active_seq: 0,
        row_entries: vec![],
        expected_entries: vec![],
    })]
    #[case::flush_single_entry(FlushImmTableTestCase {
        min_active_seq: 0,
        row_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1),
        ],
        expected_entries: vec![
            (Bytes::from("key1"), 1, ValueDeletable::Value(Bytes::from("value1"))),
        ],
    })]
    #[case::flush_multiple_unique_keys(FlushImmTableTestCase {
        min_active_seq: 0,
        row_entries: vec![
            RowEntry::new_value(b"key1", b"value1", 1),
            RowEntry::new_value(b"key2", b"value2", 2),
            RowEntry::new_value(b"key3", b"value3", 3),
        ],
        expected_entries: vec![
            (Bytes::from("key1"), 1, ValueDeletable::Value(Bytes::from("value1"))),
            (Bytes::from("key2"), 2, ValueDeletable::Value(Bytes::from("value2"))),
            (Bytes::from("key3"), 3, ValueDeletable::Value(Bytes::from("value3"))),
        ],
    })]
    #[case::flush_all_seqs(FlushImmTableTestCase {
        min_active_seq: 0,
        row_entries: vec![
            RowEntry::new_value(&Bytes::from("key"), b"value1", 1),
            RowEntry::new_value(&Bytes::from("key"), b"value3", 3),
            RowEntry::new_value(&Bytes::from("key"), b"value2", 2),
        ],
        expected_entries: vec![
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3"))),
            (Bytes::from("key"), 2, ValueDeletable::Value(Bytes::from("value2"))),
            (Bytes::from("key"), 1, ValueDeletable::Value(Bytes::from("value1"))),
        ],
    })]
    #[case::flush_some_highest_seqs(FlushImmTableTestCase {
        min_active_seq: 2,
        row_entries: vec![
            RowEntry::new_value(&Bytes::from("key"), b"value1", 1),
            RowEntry::new_value(&Bytes::from("key"), b"value3", 3),
            RowEntry::new_value(&Bytes::from("key"), b"value2", 2),
        ],
        expected_entries: vec![
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3"))),
            (Bytes::from("key"), 2, ValueDeletable::Value(Bytes::from("value2"))),
        ],
    })]
    #[case::flush_only_highest_seq(FlushImmTableTestCase {
        min_active_seq: 3,
        row_entries: vec![
            RowEntry::new_value(&Bytes::from("key"), b"value1", 1),
            RowEntry::new_value(&Bytes::from("key"), b"value3", 3),
            RowEntry::new_value(&Bytes::from("key"), b"value2", 2),
        ],
        expected_entries: vec![
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3")))
        ],
    })]
    #[case::flush_highest_seqs_multiple_key(FlushImmTableTestCase {
        min_active_seq: 6,
        row_entries: vec![
            RowEntry::new_value(&Bytes::from("key1"), b"value1", 1),
            RowEntry::new_value(&Bytes::from("key1"), b"value2", 2),
            RowEntry::new_value(&Bytes::from("key2"), b"value3", 3),
            RowEntry::new_value(&Bytes::from("key3"), b"value4", 4),
            RowEntry::new_value(&Bytes::from("key1"), b"value5", 5),
            RowEntry::new_value(&Bytes::from("key2"), b"value6", 6),
        ],
        expected_entries: vec![
            // This is the expected results, because for each key slate needs to
            // a value at or before the min_active_seq
            // (see retention_iterator for more details)
            (Bytes::from("key1"), 5, ValueDeletable::Value(Bytes::from("value5"))),
            (Bytes::from("key2"), 6, ValueDeletable::Value(Bytes::from("value6"))),
            (Bytes::from("key3"), 4, ValueDeletable::Value(Bytes::from("value4"))),
        ],
    })]
    #[case::flush_tombstones(FlushImmTableTestCase {
        min_active_seq: 5,
        row_entries: vec![
            RowEntry::new_value(&Bytes::from("key1"), b"value1", 1),
            RowEntry::new_tombstone(&Bytes::from("key1"), 2),
            RowEntry::new_tombstone(&Bytes::from("key2"), 3),
            RowEntry::new_tombstone(&Bytes::from("key3"), 4),
            RowEntry::new_value(&Bytes::from("key3"), b"value3", 5),
            RowEntry::new_tombstone(&Bytes::from("key2"), 6),
        ],
        expected_entries: vec![
            (Bytes::from("key1"), 2, ValueDeletable::Tombstone),
            (Bytes::from("key2"), 6, ValueDeletable::Tombstone),
            (Bytes::from("key2"), 3, ValueDeletable::Tombstone),
            (Bytes::from("key3"), 5, ValueDeletable::Value(Bytes::from("value3"))),
        ],
    })]
    #[case::flush_merges_with_earlier_active_seqs(FlushImmTableTestCase {
        min_active_seq: 0,
        row_entries: vec![
            RowEntry::new_merge(&Bytes::from("key1"), b"value1", 1),
            RowEntry::new_value(&Bytes::from("key2"), b"value2", 2),
            RowEntry::new_merge(&Bytes::from("key1"), b"value3", 3),
            RowEntry::new_merge(&Bytes::from("key3"), b"value4", 4),
            RowEntry::new_merge(&Bytes::from("key2"), b"value5", 5),
            RowEntry::new_value(&Bytes::from("key3"), b"value6", 6),
        ],
        expected_entries: vec![
            (Bytes::from("key1"), 3, ValueDeletable::Merge(Bytes::from("value3"))),
            (Bytes::from("key1"), 1, ValueDeletable::Merge(Bytes::from("value1"))),
            (Bytes::from("key2"), 5, ValueDeletable::Merge(Bytes::from("value5"))),
            (Bytes::from("key2"), 2, ValueDeletable::Value(Bytes::from("value2"))),
            (Bytes::from("key3"), 6, ValueDeletable::Value(Bytes::from("value6"))),
            (Bytes::from("key3"), 4, ValueDeletable::Merge(Bytes::from("value4"))),
        ],
    })]
    #[case::flush_merges_and_tombstones(FlushImmTableTestCase {
        min_active_seq: 0,
        row_entries: vec![
            RowEntry::new_merge(&Bytes::from("key1"), b"value1", 1),
            RowEntry::new_value(&Bytes::from("key2"), b"value2", 2),
            RowEntry::new_merge(&Bytes::from("key1"), b"value3", 3),
            RowEntry::new_tombstone(&Bytes::from("key1"), 4),
            RowEntry::new_merge(&Bytes::from("key3"), b"value4", 5),
            RowEntry::new_merge(&Bytes::from("key2"), b"value5", 6),
            RowEntry::new_value(&Bytes::from("key3"), b"value6", 7),
            RowEntry::new_tombstone(&Bytes::from("key3"), 8),
        ],
        expected_entries: vec![
            (Bytes::from("key1"), 4, ValueDeletable::Tombstone),
            (Bytes::from("key1"), 3, ValueDeletable::Merge(Bytes::from("value3"))),
            (Bytes::from("key1"), 1, ValueDeletable::Merge(Bytes::from("value1"))),
            (Bytes::from("key2"), 6, ValueDeletable::Merge(Bytes::from("value5"))),
            (Bytes::from("key2"), 2, ValueDeletable::Value(Bytes::from("value2"))),
            (Bytes::from("key3"), 8, ValueDeletable::Tombstone),
            (Bytes::from("key3"), 7, ValueDeletable::Value(Bytes::from("value6"))),
            (Bytes::from("key3"), 5, ValueDeletable::Merge(Bytes::from("value4"))),
        ],
    })]
    #[case::flush_merges_with_recent_active_seqs(FlushImmTableTestCase {
        min_active_seq: 6,
        row_entries: vec![
            RowEntry::new_merge(&Bytes::from("key1"), b"value1", 1),
            RowEntry::new_value(&Bytes::from("key2"), b"value2", 2),
            RowEntry::new_merge(&Bytes::from("key1"), b"value3", 3),
            RowEntry::new_merge(&Bytes::from("key3"), b"value4", 4),
            RowEntry::new_merge(&Bytes::from("key2"), b"value5", 5),
            RowEntry::new_value(&Bytes::from("key3"), b"value6", 6),
        ],
        expected_entries: vec![
            (Bytes::from("key1"), 3, ValueDeletable::Merge(Bytes::from("value1value3"))),
            (Bytes::from("key2"), 5, ValueDeletable::Value(Bytes::from("value2value5"))),
            (Bytes::from("key3"), 6, ValueDeletable::Value(Bytes::from("value6"))),
        ],
    })]
    #[tokio::test]
    async fn test_flush(#[case] test_case: FlushImmTableTestCase) {
        // Given
        let db = setup_test_db_with_merge_operator().await;
        db.inner
            .snapshot_manager
            .new_snapshot(Some(test_case.min_active_seq));
        // Set durable watermark high so it doesn't interfere with transaction-based retention tests
        db.inner.oracle.advance_durable_seq(u64::MAX);
        let table = WritableKVTable::new();
        let row_entries_length = test_case.row_entries.len();
        for row_entry in test_case.row_entries {
            table.put(row_entry);
        }
        assert_eq!(table.table().metadata().entry_num, row_entries_length);

        // When
        let handles = db
            .inner
            .flush_l0_for_test(table.table().clone())
            .await
            .unwrap();

        // Then
        if test_case.expected_entries.is_empty() {
            assert!(
                handles.is_empty(),
                "expected no SSTs for empty post-retention memtable"
            );
        } else {
            let sst_handle = handles.into_iter().next().expect("expected single SST");
            verify_sst(&db, &sst_handle, &test_case.expected_entries).await;
        }

        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn should_record_merge_operator_operands_on_flush_path() {
        let (metrics_recorder, _) = test_recorder_helper();
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = Db::builder("/tmp/test_merge_operands_flush", object_store)
            .with_metrics_recorder(metrics_recorder.clone())
            .with_merge_operator(Arc::new(StringConcatMergeOperator))
            .build()
            .await
            .unwrap();

        db.inner.oracle.advance_durable_seq(u64::MAX);

        let table = WritableKVTable::new();
        table.put(RowEntry::new_merge(&Bytes::from("key1"), b"a", 1));
        table.put(RowEntry::new_merge(&Bytes::from("key1"), b"b", 2));

        assert_eq!(
            lookup_merge_operator_operands(metrics_recorder.as_ref(), MERGE_OPERATOR_READ_PATH),
            Some(0)
        );
        assert_eq!(
            lookup_merge_operator_operands(metrics_recorder.as_ref(), MERGE_OPERATOR_FLUSH_PATH,),
            Some(0)
        );

        db.inner
            .flush_l0_for_test(table.table().clone())
            .await
            .unwrap();

        assert_eq!(
            lookup_merge_operator_operands(metrics_recorder.as_ref(), MERGE_OPERATOR_READ_PATH),
            Some(0)
        );
        assert_eq!(
            lookup_merge_operator_operands(metrics_recorder.as_ref(), MERGE_OPERATOR_FLUSH_PATH,),
            // Two raw merge rows produce one intermediate batch result and one
            // final merge_batch call over that result.
            Some(3)
        );

        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_err_when_merge_operator_not_set_and_merges_exist() {
        // Given
        let db = setup_test_db_without_merge_operator().await;
        db.inner.snapshot_manager.new_snapshot(Some(0));
        let table = WritableKVTable::new();
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value1", 1));
        table.put(RowEntry::new_merge(&Bytes::from("key"), b"value2", 2));

        // When
        db.inner
            .flush_l0_for_test(table.table().clone())
            .await
            .map_or_else(
                |err| match err {
                    MergeOperatorMissing => Ok::<(), SlateDBError>(()),
                    _ => panic!("Should return MergeOperatorMissing error"),
                },
                |_| panic!("Should return MergeOperatorMissing error"),
            )
            .unwrap();
    }

    #[tokio::test]
    async fn test_no_err_merge_operator_not_set_and_no_merges() {
        // Given
        let db = setup_test_db_without_merge_operator().await;
        db.inner.snapshot_manager.new_snapshot(Some(0));
        let table = WritableKVTable::new();
        table.put(RowEntry::new_value(&Bytes::from("key1"), b"value1", 1));
        table.put(RowEntry::new_tombstone(&Bytes::from("key2"), 2));

        // When
        db.inner
            .flush_l0_for_test(table.table().clone())
            .await
            .unwrap();
    }

    struct RetentionBoundaryTestCase {
        durable_seq: u64,
        snapshot_seq: Option<u64>,
        txn_seq: Option<u64>,
        expected_entries: Vec<(Bytes, u64, ValueDeletable)>,
    }

    #[rstest]
    #[case::durable_is_min(RetentionBoundaryTestCase {
        durable_seq: 1,
        snapshot_seq: Some(3),
        txn_seq: Some(2),
        expected_entries: vec![
            (Bytes::from("key"), 4, ValueDeletable::Value(Bytes::from("value4"))),
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3"))),
            (Bytes::from("key"), 2, ValueDeletable::Value(Bytes::from("value2"))),
            (Bytes::from("key"), 1, ValueDeletable::Value(Bytes::from("value1"))),
        ],
    })]
    #[case::snapshot_is_min(RetentionBoundaryTestCase {
        durable_seq: 4,
        snapshot_seq: Some(2),
        txn_seq: Some(3),
        expected_entries: vec![
            (Bytes::from("key"), 4, ValueDeletable::Value(Bytes::from("value4"))),
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3"))),
            (Bytes::from("key"), 2, ValueDeletable::Value(Bytes::from("value2"))),
        ],
    })]
    #[case::txn_is_min(RetentionBoundaryTestCase {
        durable_seq: 4,
        snapshot_seq: Some(3),
        txn_seq: Some(2),
        expected_entries: vec![
            (Bytes::from("key"), 4, ValueDeletable::Value(Bytes::from("value4"))),
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3"))),
            (Bytes::from("key"), 2, ValueDeletable::Value(Bytes::from("value2"))),
        ],
    })]
    #[case::snapshot_is_none(RetentionBoundaryTestCase {
        durable_seq: 4,
        snapshot_seq: None,
        txn_seq: Some(2),
        expected_entries: vec![
            (Bytes::from("key"), 4, ValueDeletable::Value(Bytes::from("value4"))),
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3"))),
            (Bytes::from("key"), 2, ValueDeletable::Value(Bytes::from("value2"))),
        ],
    })]
    #[case::txn_is_none(RetentionBoundaryTestCase {
        durable_seq: 4,
        snapshot_seq: Some(3),
        txn_seq: None,
        expected_entries: vec![
            (Bytes::from("key"), 4, ValueDeletable::Value(Bytes::from("value4"))),
            (Bytes::from("key"), 3, ValueDeletable::Value(Bytes::from("value3"))),
        ],
    })]
    #[case::snapshot_and_txn_are_none(RetentionBoundaryTestCase {
        durable_seq: 4,
        snapshot_seq: None,
        txn_seq: None,
        expected_entries: vec![
            (Bytes::from("key"), 4, ValueDeletable::Value(Bytes::from("value4"))),
        ],
    })]
    #[tokio::test]
    async fn should_use_min_of_retention_sources(#[case] test_case: RetentionBoundaryTestCase) {
        let db = setup_test_db_with_merge_operator().await;
        db.inner.oracle.advance_durable_seq(test_case.durable_seq);

        if let Some(snapshot_seq) = test_case.snapshot_seq {
            let (_, started_seq) = db.inner.snapshot_manager.new_snapshot(Some(snapshot_seq));
            assert_eq!(started_seq, snapshot_seq)
        }

        if let Some(txn_seq) = test_case.txn_seq {
            db.inner.oracle.advance_committed_seq(txn_seq);
            let (_, started_seq) = db.inner.txn_manager.new_transaction();
            assert_eq!(started_seq, txn_seq);
        }

        let table = WritableKVTable::new();
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value1", 1));
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value2", 2));
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value3", 3));
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value4", 4));

        let handles = db
            .inner
            .flush_l0_for_test(table.table().clone())
            .await
            .unwrap();
        let sst_handle = handles.into_iter().next().expect("expected single SST");

        verify_sst(&db, &sst_handle, &test_case.expected_entries).await;
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn shards_keep_versions_together_and_fold_a_short_tail() {
        use crate::config::Settings;
        let mib = 1 << 20;
        let db = Db::builder("shards", Arc::new(InMemory::new()))
            .with_settings(Settings {
                l0_max_sst_size: Some(mib),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let base = Ulid::from_parts(123, 0);
        let ids = BTreeMap::from([(Bytes::new(), base)]);
        let slots = Arc::new(Semaphore::new(2));
        let table = WritableKVTable::new();
        let value = vec![7; mib / 8];
        for i in 0..17 {
            table.put(RowEntry::new_value(&[1 + i / 3], &value, i as u64 + 1));
        }
        for _ in 0..2 {
            let shards = db
                .inner
                .stream_imm_ssts(table.table().clone(), Some(0), &ids, &slots, MAX_L0_SHARDS)
                .await
                .unwrap();
            assert_eq!(shards.len(), 2);
            assert_eq!(shards[0].sst_handle.id.value(), base);
            assert_eq!(shards[1].sst_handle.id.value(), Ulid(base.0 + 1));
            assert!(shards[0].sst_handle.info.last_entry < shards[1].sst_handle.info.first_entry);
        }
        let tail = WritableKVTable::new();
        for i in 0..9 {
            tail.put(RowEntry::new_value(&[1 + i], &value, i as u64 + 1));
        }
        assert_eq!(
            db.inner
                .stream_imm_ssts(tail.table().clone(), Some(0), &ids, &slots, MAX_L0_SHARDS)
                .await
                .unwrap()
                .len(),
            1
        );
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn reserve_shard_slots_before_dispatch() {
        use crate::config::{FlushOptions, FlushType, Settings};
        let db = Db::builder("shard-limit", Arc::new(InMemory::new()))
            .with_settings(Settings {
                compactor_options: None,
                l0_max_ssts: 3,
                l0_max_sst_size: Some(1024),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let flush = || {
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
        };
        db.put(b"a", b"small").await.unwrap();
        flush().await.unwrap();
        let mut batch = crate::WriteBatch::new();
        for key in 0..10u8 {
            batch.put([key], vec![key; 1024]);
        }
        db.write(batch).await.unwrap();
        flush().await.unwrap();
        assert_eq!(db.manifest().l0().len(), 3);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn blob_rows_survive_reads_snapshots_and_clones() {
        use crate::admin::{Admin, CloneSourceSpec};
        use crate::config::{FlushOptions, FlushType, ReadOptions, Settings};
        use object_store::{path::Path, ObjectStoreExt};
        let backing = Arc::new(InMemory::new());
        let counted = Arc::new(crate::test_utils::GatedObjectStore::new(backing.clone()));
        let root = "blob-parent";
        let db = Db::builder(root, counted.clone())
            .with_settings(Settings {
                blob_min_value_size: Some(1024),
                blob_target_pack_size: 2048,
                compactor_options: None,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let flush = || {
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
        };
        let large = vec![9; 2048];
        db.put(b"a", &large).await.unwrap();
        db.put(b"b", b"inline").await.unwrap();
        db.put(b"c", &large).await.unwrap();
        let snapshot = db.snapshot().unwrap();
        flush().await.unwrap();
        let handle = &db.manifest().l0()[0].sst.clone();
        assert_eq!(handle.format_version, crate::SST_FORMAT_VERSION_V3);
        assert_eq!(handle.info.blob_pack_ids.len(), 2);
        assert_eq!(db.get_key_value(b"a").await.unwrap().unwrap().value, large);
        let before = counted.get_opts_gate.arrivals();
        assert_eq!(db.get(b"a").await.unwrap().unwrap(), large);
        assert_eq!(counted.get_opts_gate.arrivals(), before);
        db.put(b"a", b"changed").await.unwrap();
        flush().await.unwrap();
        assert_eq!(db.manifest().l0()[0].sst.format_version, 2);
        assert_eq!(snapshot.get(b"a").await.unwrap().unwrap(), large);
        drop(snapshot);
        let reader = crate::RawDbReader::builder(root, backing.clone())
            .build()
            .await
            .unwrap();
        let mut scan = reader.scan(..).await.unwrap();
        for expected in [b"changed".as_slice(), b"inline", &large] {
            assert_eq!(scan.next().await.unwrap().unwrap().value.as_ref(), expected);
        }
        assert!(scan.next().await.unwrap().is_none());
        reader.close().await.unwrap();
        let clone_admin = Admin::builder("blob-clone", backing.clone()).build();
        clone_admin
            .create_clone_builder_from_source(CloneSourceSpec::new(root))
            .build()
            .await
            .unwrap();
        let clone = Db::open("blob-clone", backing.clone()).await.unwrap();
        assert_eq!(clone.get(b"c").await.unwrap().unwrap(), large);
        clone.close().await.unwrap();
        for id in &handle.info.blob_pack_ids {
            let path = Path::from(format!("{root}/blobs/{id}.blob"));
            let mut pack = backing
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .to_vec();
            assert_eq!(&pack[..8], b"SLBP\x00\x01\x00\x00");
            pack[21] ^= 1;
            backing.put(&path, pack.into()).await.unwrap();
        }
        assert!(db
            .get_with_options(b"c", &ReadOptions::default().with_cache_blocks(false))
            .await
            .is_err());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn stream_imm_ssts_reuses_a_pinned_retention_boundary() {
        let db = setup_test_db_with_merge_operator().await;
        db.inner.oracle.advance_durable_seq(4);

        let table = WritableKVTable::new();
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value1", 1));
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value2", 2));
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value3", 3));
        table.put(RowEntry::new_value(&Bytes::from("key"), b"value4", 4));

        let pinned = db.inner.compute_min_retention_seq();
        assert_eq!(pinned, Some(4));

        // Opening a snapshot lowers the live boundary. A flush that reuses
        // its pinned boundary must ignore this change.
        let (_, snapshot_seq) = db.inner.snapshot_manager.new_snapshot(Some(1));
        assert_eq!(snapshot_seq, 1);
        assert_eq!(db.inner.compute_min_retention_seq(), Some(1));

        for _ in 0..2 {
            let ids = preallocate_ids([Bytes::new()]);
            let segments = db
                .inner
                .stream_imm_ssts(
                    table.table().clone(),
                    pinned,
                    &ids,
                    &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                    MAX_L0_SHARDS,
                )
                .await
                .unwrap();
            let handle = segments.into_iter().next().unwrap().sst_handle;
            verify_sst(
                &db,
                &handle,
                &[(
                    Bytes::from("key"),
                    4,
                    ValueDeletable::Value(Bytes::from("value4")),
                )],
            )
            .await;
        }

        // Streaming with the live boundary (1) keeps every version.
        let live = db.inner.compute_min_retention_seq();
        let ids = preallocate_ids([Bytes::new()]);
        let segments = db
            .inner
            .stream_imm_ssts(
                table.table().clone(),
                live,
                &ids,
                &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await
            .unwrap();
        let handle = segments.into_iter().next().unwrap().sst_handle;
        verify_sst(
            &db,
            &handle,
            &[
                (
                    Bytes::from("key"),
                    4,
                    ValueDeletable::Value(Bytes::from("value4")),
                ),
                (
                    Bytes::from("key"),
                    3,
                    ValueDeletable::Value(Bytes::from("value3")),
                ),
                (
                    Bytes::from("key"),
                    2,
                    ValueDeletable::Value(Bytes::from("value2")),
                ),
                (
                    Bytes::from("key"),
                    1,
                    ValueDeletable::Value(Bytes::from("value1")),
                ),
            ],
        )
        .await;

        db.close().await.unwrap();
    }

    async fn setup_test_db_with_extractor(
        path: &str,
        extractor: Arc<dyn crate::prefix_extractor::PrefixExtractor>,
    ) -> Db {
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        Db::builder(path, object_store)
            .with_segment_extractor(extractor)
            .build()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn stream_imm_ssts_without_extractor_emits_single_empty_prefix() {
        let db = setup_test_db_without_merge_operator().await;
        db.inner.oracle.advance_durable_seq(u64::MAX);
        let table = WritableKVTable::new();
        table.put(RowEntry::new_value(b"k1", b"v1", 1));
        table.put(RowEntry::new_value(b"k2", b"v2", 2));
        let segment_sst_ids = preallocate_ids([Bytes::new()]);

        let ssts = db
            .inner
            .stream_imm_ssts(
                table.table().clone(),
                None,
                &segment_sst_ids,
                &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await
            .unwrap();

        assert_eq!(ssts.len(), 1);
        assert!(ssts[0].prefix.is_empty());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn stream_imm_ssts_with_extractor_yields_empty_vec_when_no_entries() {
        // With an extractor configured, an empty memtable produces no
        // entries and therefore opens no writers — the result is an
        // empty Vec.
        let db = setup_test_db_with_extractor(
            "/tmp/test_stream_imm_ssts_empty",
            Arc::new(FixedThreeBytePrefixExtractor),
        )
        .await;
        db.inner.oracle.advance_durable_seq(u64::MAX);
        let table = WritableKVTable::new();
        let segment_sst_ids = preallocate_ids([]);

        let ssts = db
            .inner
            .stream_imm_ssts(
                table.table().clone(),
                None,
                &segment_sst_ids,
                &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await
            .unwrap();

        assert!(ssts.is_empty());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn stream_imm_ssts_without_extractor_yields_empty_vec_when_no_entries() {
        // Without an extractor configured, an empty memtable also yields
        // an empty Vec — symmetric with the extractor case. Manifest
        // progress (last_l0_seq, replay frontier) advances independently.
        let db = setup_test_db_without_merge_operator().await;
        db.inner.oracle.advance_durable_seq(u64::MAX);
        let table = WritableKVTable::new();
        let segment_sst_ids = preallocate_ids([Bytes::new()]);

        let ssts = db
            .inner
            .stream_imm_ssts(
                table.table().clone(),
                None,
                &segment_sst_ids,
                &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await
            .unwrap();

        assert!(ssts.is_empty());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn stream_imm_ssts_with_extractor_groups_by_prefix() {
        let db = setup_test_db_with_extractor(
            "/tmp/test_stream_imm_ssts_groups",
            Arc::new(FixedThreeBytePrefixExtractor),
        )
        .await;
        db.inner.oracle.advance_durable_seq(u64::MAX);
        let table = WritableKVTable::new();
        // Sorted within and across prefixes.
        table.put(RowEntry::new_value(b"aaa-1", b"v1", 1));
        table.put(RowEntry::new_value(b"aaa-2", b"v2", 2));
        table.put(RowEntry::new_value(b"bbb-1", b"v3", 3));
        table.put(RowEntry::new_value(b"ccc-1", b"v4", 4));
        table.put(RowEntry::new_value(b"ccc-2", b"v5", 5));
        // Production paths (writer / replay) populate the touched
        // set inline; this test bypasses those, so we record the
        // expected prefixes explicitly.
        table.record_touched_segments(std::collections::BTreeSet::from([
            Bytes::from_static(b"aaa"),
            Bytes::from_static(b"bbb"),
            Bytes::from_static(b"ccc"),
        ]));
        let segment_sst_ids = preallocate_ids([
            Bytes::from_static(b"aaa"),
            Bytes::from_static(b"bbb"),
            Bytes::from_static(b"ccc"),
        ]);

        let ssts = db
            .inner
            .stream_imm_ssts(
                table.table().clone(),
                None,
                &segment_sst_ids,
                &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await
            .unwrap();

        let prefixes: Vec<&[u8]> = ssts.iter().map(|s| s.prefix.as_ref()).collect();
        assert_eq!(prefixes, vec![&b"aaa"[..], &b"bbb"[..], &b"ccc"[..]]);

        // Each SST is already uploaded; verify it carries exactly its prefix's entries.
        let expected: Vec<Vec<(Bytes, u64, ValueDeletable)>> = vec![
            vec![
                (
                    Bytes::from("aaa-1"),
                    1,
                    ValueDeletable::Value(Bytes::from("v1")),
                ),
                (
                    Bytes::from("aaa-2"),
                    2,
                    ValueDeletable::Value(Bytes::from("v2")),
                ),
            ],
            vec![(
                Bytes::from("bbb-1"),
                3,
                ValueDeletable::Value(Bytes::from("v3")),
            )],
            vec![
                (
                    Bytes::from("ccc-1"),
                    4,
                    ValueDeletable::Value(Bytes::from("v4")),
                ),
                (
                    Bytes::from("ccc-2"),
                    5,
                    ValueDeletable::Value(Bytes::from("v5")),
                ),
            ],
        ];
        for (sst, entries) in ssts.into_iter().zip(expected.into_iter()) {
            verify_sst(&db, &sst.sst_handle, &entries).await;
        }
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn stream_imm_ssts_with_extractor_single_segment_yields_one() {
        let db = setup_test_db_with_extractor(
            "/tmp/test_stream_imm_ssts_single",
            Arc::new(FixedThreeBytePrefixExtractor),
        )
        .await;
        db.inner.oracle.advance_durable_seq(u64::MAX);
        let table = WritableKVTable::new();
        table.put(RowEntry::new_value(b"aaa-1", b"v1", 1));
        table.put(RowEntry::new_value(b"aaa-2", b"v2", 2));
        table.record_touched_segments(std::collections::BTreeSet::from([Bytes::from_static(
            b"aaa",
        )]));
        let segment_sst_ids = preallocate_ids([Bytes::from_static(b"aaa")]);

        let ssts = db
            .inner
            .stream_imm_ssts(
                table.table().clone(),
                None,
                &segment_sst_ids,
                &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await
            .unwrap();

        assert_eq!(ssts.len(), 1);
        assert_eq!(ssts[0].prefix.as_ref(), b"aaa");
        db.close().await.unwrap();
    }

    /// `stream_imm_ssts` rejects the invariant violation where an
    /// extractor is configured but the memtable has entries with no
    /// recorded prefix set — surfacing what would otherwise be a
    /// silent inconsistency.
    #[tokio::test]
    async fn stream_imm_ssts_rejects_missing_touched_segments() {
        let db = setup_test_db_with_extractor(
            "/tmp/test_stream_imm_ssts_invariant",
            Arc::new(FixedThreeBytePrefixExtractor),
        )
        .await;
        db.inner.oracle.advance_durable_seq(u64::MAX);
        let table = WritableKVTable::new();
        table.put(RowEntry::new_value(b"aaa-1", b"v1", 1));
        // Deliberately do NOT call record_touched_segments.
        let segment_sst_ids = preallocate_ids([]);

        let err = match db
            .inner
            .stream_imm_ssts(
                table.table().clone(),
                None,
                &segment_sst_ids,
                &Arc::new(Semaphore::new(db.inner.settings.l0_flush_parallelism)),
                MAX_L0_SHARDS,
            )
            .await
        {
            Ok(_) => panic!("expected InvalidDBState for missing touched_segments"),
            Err(e) => e,
        };
        assert!(matches!(err, SlateDBError::InvalidDBState));
        db.close().await.unwrap();
    }
}
