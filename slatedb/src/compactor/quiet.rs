//! In-process scheduling and manifest version notifications.

use super::*;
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
    // Without a durable terminal job, an external manifest update invalidates this attempt.
    expected_version: Option<u64>,
    task: AbortOnDropHandle<()>,
}

fn conflicts(a: &CompactionSpec, b: &CompactionSpec) -> bool {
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

    pub(super) fn scheduling_view(&self) -> CompactorStateView {
        let mut view = CompactorStateView::from(self.state());
        if let Some(state) = &mut view.compactions {
            for local in self.local_jobs.values() {
                state.compactions.insert(local.job.clone());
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
        let args =
            CompactionWorkerHandler::build_job_args(&job, self.state().db_state(), "embedded")?;
        let inputs = args
            .l0_sst_views
            .iter()
            .chain(args.sorted_runs.iter().flat_map(SortedRun::sst_views))
            .map(|v| v.sst.id)
            .collect();
        let allow_trivial = self.options.enable_trivial_move
            && self
                .options
                .worker
                .as_ref()
                .is_some_and(|w| w.min_spliced_sst_size == 0);
        let trivial = allow_trivial
            .then(|| job.trivial_move_output(self.state().db_state()))
            .flatten();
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
                expected_version: anchor
                    .is_none()
                    .then_some(self.state_writer.manifest_version()),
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
        let Some(local) = self.local_jobs.remove(&id) else {
            return Ok(());
        };
        let output = match result {
            Ok(sr) => sr,
            Err(error) => {
                warn!("local compaction failed [id={id}, error={error}]");
                return Ok(());
            }
        };
        if output.sst_views().iter().any(|v| {
            !local.inputs.contains(&v.sst.id) && v.sst.id.value().timestamp_ms() < id.timestamp_ms()
        }) {
            warn!("discarding embedded output after a clock rollback [id={id}]");
            return Ok(());
        }
        let completed = self
            .latest_finished_ms
            .max(id.timestamp_ms())
            .max(self.state().manifest().value.quiet_compaction_floor_ms);
        let floor = self.local_floor(completed);
        let mut job = local.job;
        job.set_status(CompactionStatus::Compacted);
        if self.validate_compaction(&job).is_err() {
            return Ok(());
        }
        if let Some(version) = local.expected_version {
            if !self
                .state_writer
                .try_finish_unanchored(&job, output, version, floor)
                .await?
            {
                self.cancel_local_jobs().await;
                self.state_writer.refresh().await?;
                job.set_status(CompactionStatus::Submitted);
                if self.validate_compaction(&job).is_ok()
                    && self.state_mut().add_compaction(job).is_ok()
                {
                    self.state_writer.write_compactions_safely().await?;
                    self.maybe_validate_submitted_compactions().await?;
                    self.quiet
                        .as_ref()
                        .expect("quiet job")
                        .poll_worker
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                return Ok(());
            }
            // Only our checkpoint and its exact CAS advanced this version.
            let l0_floor = self
                .state()
                .db_state()
                .max_l0_ulid_timestamp_across_trees()
                .map_or(0, |id| id.timestamp_ms());
            for remaining in self.local_jobs.values_mut() {
                if remaining.expected_version == Some(version)
                    && l0_floor <= remaining.job.id().timestamp_ms()
                {
                    remaining.expected_version = Some(self.state_writer.manifest_version());
                }
            }
        } else {
            self.state_mut().add_compaction(job)?;
            self.state_mut().finish_quiet_compaction(id, output, floor);
            self.state_writer.write_manifest_safely().await?;
        }
        self.latest_finished_ms = completed;
        self.stats
            .last_compaction_ts
            .set(self.system_clock.now().timestamp());
        Ok(())
    }
}

#[cfg(all(test, feature = "compaction_filters"))]
mod tests;
