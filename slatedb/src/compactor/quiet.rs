//! In-process scheduling and manifest version notifications.

use super::*;
use crate::compactor_state::{WorkerSpec, EMBEDDED_WORKER_ID};
use futures::FutureExt;
use tokio::sync::watch;
use tokio_util::task::AbortOnDropHandle;

pub(crate) const EXTERNAL_POLL_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Default)]
pub(crate) struct ManifestUpdates(watch::Sender<u64>);

impl ManifestUpdates {
    pub(crate) fn publish(&self, version: u64) {
        self.0.send_if_modified(|previous| {
            if version <= *previous {
                return false;
            }
            *previous = version;
            true
        });
    }
    pub(super) fn version(&self) -> u64 {
        *self.0.borrow()
    }
    pub(crate) fn notifier<T: Send + 'static>(
        &self,
        message: fn(u64) -> T,
    ) -> Box<dyn Notifier<T>> {
        Box::new(RevisionNotifier(self.0.subscribe(), message))
    }
}

struct RevisionNotifier<T>(watch::Receiver<u64>, fn(u64) -> T);

#[async_trait]
impl<T: Send> Notifier<T> for RevisionNotifier<T> {
    async fn notify(&mut self) -> T {
        if self.0.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        (self.1)(*self.0.borrow_and_update())
    }
}

pub(super) struct LocalJob {
    pub(super) job: Compaction,
    inputs: HashSet<SsTableId>,
    // Check for submissions that raced the first quiet job.
    initial_compactions_version: Option<u64>,
    task: AbortOnDropHandle<()>,
}

pub(super) fn conflicts(a: &CompactionSpec, b: &CompactionSpec) -> bool {
    if a.segment() == b.segment()
        && (a.is_drain() || b.is_drain() || a.has_l0_sources() && b.has_l0_sources())
    {
        return true;
    }
    let reserves = |source| {
        b.sources().contains(&source) || b.destination().map(SourceId::SortedRun) == Some(source)
    };
    a.sources()
        .iter()
        .copied()
        .chain(a.destination().map(SourceId::SortedRun))
        .any(reserves)
}

impl CompactorEventHandler {
    pub(super) async fn cancel_local_jobs(&mut self) {
        for job in self.local_jobs.values() {
            job.task.abort();
        }
        for (_, job) in self.local_jobs.drain() {
            let _ = job.task.await;
        }
    }

    fn local_floor(&self, completed: u64) -> u64 {
        self.local_jobs
            .keys()
            .map(Ulid::timestamp_ms)
            .min()
            .unwrap_or(completed)
    }

    pub(super) fn unmaterialized_jobs(&self) -> impl Iterator<Item = &Compaction> {
        self.local_jobs
            .values()
            .map(|local| &local.job)
            .filter(|job| self.state().compactions().value.get(&job.id()).is_none())
    }

    pub(super) async fn materialize_local_jobs(&mut self) -> Result<(), SlateDBError> {
        let now = self.system_clock.now().timestamp_millis() as u64;
        let heartbeat = self
            .options
            .worker
            .as_ref()
            .expect("embedded worker")
            .heartbeat_interval;
        let mut changed = false;
        for local in self.local_jobs.values() {
            let previous = self
                .state_writer
                .state
                .compactions()
                .value
                .get(&local.job.id())
                .and_then(Compaction::worker);
            changed |= previous.is_none_or(|worker| {
                Duration::from_millis(now.saturating_sub(worker.last_heartbeat_ms)) >= heartbeat
            });
            let mut job = local.job.clone();
            job.set_worker(Some(WorkerSpec::new(EMBEDDED_WORKER_ID.to_owned(), now)));
            self.state_writer.state.track_local_job(job);
        }
        if changed {
            self.state_writer.write_compactions_safely().await?;
        }
        Ok(())
    }

    pub(super) fn scheduling_view(&self) -> CompactorStateView {
        let mut view = CompactorStateView::from(self.state());
        if let Some(state) = &mut view.compactions {
            for job in self.unmaterialized_jobs() {
                state.compactions.insert(job.clone());
            }
        }
        view
    }

    pub(super) async fn schedule_local(
        &mut self,
        quiet: &Arc<QuietExecutor>,
    ) -> Result<(), SlateDBError> {
        let capacity = self.options.max_concurrent_compactions.min(
            self.options
                .worker
                .as_ref()
                .map_or(0, |w| w.max_concurrent_compactions),
        );
        if self.local_jobs.len() >= capacity {
            return Ok(());
        }
        for spec in self.scheduler.propose(&self.scheduling_view()) {
            if self.local_jobs.len() >= capacity {
                break;
            }
            if self
                .local_jobs
                .values()
                .any(|local| conflicts(&spec, local.job.spec()))
            {
                continue;
            }
            self.start_local(quiet, spec).await?;
        }
        Ok(())
    }

    async fn start_local(
        &mut self,
        quiet: &Arc<QuietExecutor>,
        spec: CompactionSpec,
    ) -> Result<(), SlateDBError> {
        let anchor = self
            .state()
            .compactions()
            .value
            .iter()
            .map(Compaction::id)
            .max();
        let legacy_floor =
            anchor.or_else(|| self.state().db_state().max_l0_ulid_timestamp_across_trees());
        let floor = self
            .state()
            .manifest()
            .value
            .quiet_compaction_floor_ms
            .max(legacy_floor.map_or(0, |id| id.timestamp_ms()));
        let id = self.rand.rng().gen_ulid(self.system_clock.as_ref());
        if id.timestamp_ms() < floor {
            return Ok(());
        }
        let mut job = Compaction::new(id, spec);
        if self.validate_compaction(&job).is_err() {
            return Ok(());
        }
        if job.spec().is_drain() {
            self.latest_finished_ms = self.latest_finished_ms.max(id.timestamp_ms());
            let floor = self.local_floor(self.latest_finished_ms);
            self.state_mut().add_compaction(job)?;
            self.state_mut().finish_drain_compaction(id);
            self.state_mut().record_quiet_commit(id, floor);
            return self.state_writer.write_manifest_safely().await;
        }
        let first_quiet_job = self.state().manifest().value.quiet_compaction_floor_ms == 0;
        let initial_compactions_version =
            (first_quiet_job && anchor.is_none()).then(|| self.state().compactions().id.into());
        if first_quiet_job {
            // Protect unpublished output even if admin submits before the first job finishes.
            self.state_writer
                .write_quiet_floor(id.timestamp_ms())
                .await?;
        }
        let mut args = CompactionWorkerHandler::build_job_args(
            &job,
            self.state().db_state(),
            EMBEDDED_WORKER_ID,
        )?;
        // Only this writer can refine its published lower bound. Limit the new
        // boundary to the published input. New snapshots start at or above that point.
        // External workers and resumable jobs always use the scalar in the manifest.
        if let Some(writer) = quiet.local_writer.upgrade() {
            let manifest = &self.state().manifest().value;
            let epoch = writer.state.read().state().manifest.value.writer_epoch;
            if epoch == manifest.writer_epoch && !self.has_merge_operator {
                let plan = writer.retention_at(manifest.core.last_l0_seq);
                if plan.min == args.retention_min_seq {
                    args.scopes = plan.scopes;
                }
            }
        }
        let inputs = args
            .l0_sst_views
            .iter()
            .chain(args.sorted_runs.iter().flat_map(SortedRun::sst_views))
            .map(|v| v.sst.id)
            .collect();
        let trivial = self.trivial_move_output(&job);
        let gate = self.handoff_gate.clone();
        let runtime = quiet.executor.runtime().clone();
        let quiet = quiet.clone();
        let task = runtime.spawn(async move {
            let run = async {
                let _guard = match gate.as_ref() {
                    Some(g) => Some(g.try_enter().await.ok_or(SlateDBError::Closed)?),
                    None => None,
                };
                match trivial {
                    Some(sr) => Ok(sr),
                    None => quiet.executor.execute_embedded(args).await,
                }
            };
            let result = std::panic::AssertUnwindSafe(run)
                .catch_unwind()
                .await
                .unwrap_or(Err(SlateDBError::CompactorExecutorFailed));
            let _ = quiet
                .tx
                .send(CompactorMessage::QuietFinished(id, result))
                .await;
        });
        job.set_status(CompactionStatus::Running);
        self.local_jobs.insert(
            id,
            LocalJob {
                job,
                inputs,
                initial_compactions_version,
                task: AbortOnDropHandle::new(task),
            },
        );
        Ok(())
    }

    pub(super) async fn finish_local(
        &mut self,
        id: Ulid,
        result: Result<SortedRun, SlateDBError>,
    ) -> Result<(), SlateDBError> {
        let Some(local) = self.local_jobs.get(&id) else {
            return Ok(());
        };
        if let Some(version) = local.initial_compactions_version {
            if self.state().compactions().value.get(&id).is_none()
                && self
                    .compactions_store
                    .has_compactions_after(version)
                    .await?
            {
                self.state_writer.refresh().await?;
                self.service_durable_jobs().await?;
            }
        }
        let local = self
            .local_jobs
            .remove(&id)
            .expect("local job still present");
        let materialized = self.state().compactions().value.get(&id).is_some();
        if materialized {
            self.state_writer.load_manifest().await?;
        }
        let mut job = local.job;
        job.set_status(CompactionStatus::Compacted);
        let mut now_ms = self.system_clock.now().timestamp_millis() as u64;
        let mut rejected_ssts = Vec::new();
        let output = match result {
            Ok(output) => {
                let new_ssts = output
                    .sst_views()
                    .iter()
                    .filter(|v| !local.inputs.contains(&v.sst.id))
                    .map(|v| &v.sst);
                let timestamps = new_ssts.clone().map(|sst| sst.id.value().timestamp_ms());
                let rollback = timestamps.clone().any(|ts| ts < id.timestamp_ms());
                if let Some(newest) = timestamps.max() {
                    // GC uses a strict cutoff. Sample the clock again after it passes the output.
                    while now_ms <= newest {
                        self.system_clock
                            .sleep(Duration::from_millis(newest - now_ms + 1))
                            .await;
                        now_ms = self.system_clock.now().timestamp_millis() as u64;
                    }
                }
                if rollback {
                    warn!("discarding embedded output after a clock rollback [id={id}]");
                    None
                } else if let Err(error) = self.validate_compaction(&job) {
                    warn!("discarding obsolete embedded output [id={id}, error={error}]");
                    if materialized {
                        rejected_ssts.extend(new_ssts.cloned());
                    }
                    None
                } else {
                    Some(output)
                }
            }
            Err(error) => {
                warn!("local compaction failed [id={id}, error={error}]");
                None
            }
        };

        self.latest_finished_ms = self
            .latest_finished_ms
            .max(now_ms)
            .max(self.state().manifest().value.quiet_compaction_floor_ms);
        let floor = self.local_floor(self.latest_finished_ms);
        if let Some(output) = output {
            if materialized {
                self.state_mut().set_quiet_floor(floor);
                self.state_mut().finish_compaction(id, output);
            } else {
                self.state_mut().add_compaction(job)?;
                self.state_mut().finish_quiet_compaction(id, output, floor);
            }
            self.stats
                .last_compaction_ts
                .set(self.system_clock.now().timestamp());
            self.state_writer.write_manifest_safely().await?;
        } else {
            if materialized {
                self.state_mut()
                    .update_compaction(&id, |job| job.fail_with_output(rejected_ssts));
            }
            self.state_writer.write_quiet_floor(floor).await?;
        }
        if materialized {
            self.state_writer
                .write_compactions_retaining(Some(id))
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
