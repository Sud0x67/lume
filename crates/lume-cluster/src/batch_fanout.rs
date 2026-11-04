//! Partition-local materialization followed by a single publishing task.
//! Accepted artifacts are immutable, independently validated and durably named.
use crate::{
    batch_store::{BatchStore, Intent},
    client::RemoteRuntime,
    parallel_wire::Run,
    protocol::{Identity, v5, v9},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{batch_compute, partitioned_shuffle};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Mutex, mpsc},
    time::{Duration, Instant},
};

pub(crate) struct Computation<'a> {
    pub pool: &'a RemoteRuntime,
    pub store: &'a BatchStore,
    pub plan: &'a PhysicalPlan,
    pub config: &'a SessionConfig,
    pub context: &'a ExecutionContext,
    pub hash: &'a HashPartitioning,
    pub producer: &'a str,
}
impl Computation<'_> {
    fn spec(&self, stage: v9::Stage) -> v9::Spec {
        v9::Spec {
            version: 1,
            producer: self.producer.into(),
            hash: self.hash.into(),
            stage,
        }
    }
    fn artifact(
        &self,
        partition: u16,
        attempt: &str,
        control: &dyn ExecutionControl,
    ) -> Result<batch_compute::Artifact> {
        let root = Path::new(self.context.checkpoint_root.as_deref().unwrap())
            .join(&self.context.job_id)
            .join("shuffle");
        batch_compute::inspect(
            &root,
            self.context,
            self.plan,
            self.config,
            self.hash,
            (
                self.producer,
                &v9::ShardRef {
                    partition,
                    attempt: attempt.into(),
                },
            ),
            control,
        )
    }
    fn view(
        &self,
        observer: &mut dyn ExecutionObserver,
        live: &Mutex<BTreeMap<u16, u64>>,
        graph: &BatchDag,
    ) {
        if let Some(f) = self.store.fanout(&self.context.job_id) {
            let mut view = f.view(graph.clone());
            for task in &mut view.tasks {
                if let Some(rows) = live.lock().unwrap().get(&task.partition) {
                    task.input_rows = *rows;
                }
            }
            observer.batch_fanout(&view);
        }
    }
    pub fn execute(
        &self,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        let graph = BatchDag::partitioned(self.plan, self.hash)?;
        let mode = PartitionComputePlan::build(self.plan, self.hash)?
            .mode
            .as_str();
        self.store.update_fanout(&self.context.job_id, |_, f| {
            if f.producer.as_deref() != Some(self.producer) {
                f.accepted.clear();
                f.gather = None;
            }
            f.producer = Some(self.producer.into());
            f.mode = mode.into();
            Ok(())
        })?;
        // Validate input before launching tasks. Corrupt Source members require
        // rematerialization of the whole set under the existing stage budget.
        let root = Path::new(self.context.checkpoint_root.as_deref().unwrap())
            .join(&self.context.job_id)
            .join("shuffle");
        partitioned_shuffle::validate_files(
            &root,
            &self.context.job_id,
            self.producer,
            self.plan,
            self.config,
            self.hash,
            control,
        )
        .map_err(|e| {
            if control.cancelled() {
                e
            } else {
                Error::new(ErrorCode::Io, format!("sealed Source set unavailable: {e}"))
            }
        })?;
        let f = self.store.fanout(&self.context.job_id).unwrap();
        let mut accepted = BTreeMap::new();
        // Includes artifacts sealed before a lost completion report. Deployment
        // intents, persisted before RPC, are the only candidates for adoption.
        for run in f.runs.iter().filter(|r| r.producer == self.producer) {
            if let Ok(a) = self.artifact(run.partition, &run.attempt, control) {
                accepted.insert(run.partition, (run.attempt.clone(), a));
            }
        }
        self.store.update_fanout(&self.context.job_id, |_, f| {
            f.accepted.clear();
            for (index, (attempt, a)) in &accepted {
                let run = f.runs.iter_mut().find(|r| r.attempt == *attempt).unwrap();
                run.phase = "completed".into();
                run.rows = a.input_rows;
                run.bytes = a.bytes();
                run.pid = Some(a.worker_pid);
                run.worker = Some(run.identity.worker_instance.clone());
                run.error = None;
                f.accepted.insert(*index, attempt.clone());
            }
            Ok(())
        })?;
        let mut completed = std::collections::BTreeSet::from([0]);
        completed.extend(accepted.keys().map(|p| p + 1));
        let missing = graph
            .ready(&completed)?
            .into_iter()
            .filter_map(|stage| match stage.kind {
                BatchStageKind::Compute { partition: Some(p) } => Some(p),
                _ => None,
            })
            .collect::<Vec<_>>();
        let capacity = self.pool.partition_capacity(self.plan, self.config);
        if capacity == 0 {
            return Err(Error::unsupported(
                "no v9 Worker can fit this partition task",
            ));
        }
        let parallelism = usize::from(f.parallelism).min(capacity);
        let live = Mutex::new(BTreeMap::new());
        self.view(observer, &live, &graph);
        for wave in missing.chunks(parallelism) {
            let (sender, receiver) = mpsc::sync_channel(32);
            let mut first_error = None;
            std::thread::scope(|scope| {
                for partition in wave.iter().copied() {
                    let sender = sender.clone();
                    let live = &live;
                    scope.spawn(move || {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let mut tap = Tap {
                                job: self,
                                partition,
                                attempt: None,
                                error: None,
                                inner: None,
                                live,
                            };
                            let deadline = Instant::now() + Duration::from_secs(8);
                            loop {
                                let result = self.pool.run_partitioned(
                                    self.plan,
                                    self.config,
                                    self.context,
                                    control,
                                    &mut tap,
                                    self.spec(v9::Stage::Partition { partition }),
                                );
                                if result
                                    .as_ref()
                                    .is_err_and(|e| e.code == ErrorCode::ResourceExhausted)
                                    && tap.attempt.is_none()
                                    && Instant::now() < deadline
                                    && !control.cancelled()
                                {
                                    std::thread::sleep(Duration::from_millis(50));
                                    continue;
                                }
                                return (tap.attempt, tap.error.map_or(result, Err));
                            }
                        }))
                        .unwrap_or_else(|_| {
                            (
                                None,
                                Err(Error::new(ErrorCode::Internal, "partition driver panicked")),
                            )
                        });
                        let _ = sender.send((partition, result));
                    });
                }
                drop(sender);
                let mut remaining = wave.len();
                while remaining > 0 {
                    match receiver.recv_timeout(Duration::from_millis(100)) {
                        Ok((partition, (attempt, result))) => {
                            remaining -= 1;
                            let verified = result.and_then(|_| {
                                self.artifact(
                                    partition,
                                    attempt.as_deref().ok_or_else(|| {
                                        Error::validation("partition did not report admission")
                                    })?,
                                    control,
                                )
                            });
                            let saved = self.store.update_fanout(&self.context.job_id, |_, f| {
                                if let Some(attempt) = &attempt {
                                    let run = f
                                        .runs
                                        .iter_mut()
                                        .find(|r| r.attempt == *attempt)
                                        .ok_or_else(|| {
                                            Error::validation("partition intent disappeared")
                                        })?;
                                    match &verified {
                                        Ok(a) => {
                                            run.phase = "completed".into();
                                            run.rows = a.input_rows;
                                            run.bytes = a.bytes();
                                            run.error = None;
                                            f.accepted.insert(partition, attempt.clone());
                                        }
                                        Err(e) => {
                                            run.phase = "failed".into();
                                            run.error = Some(e.into());
                                        }
                                    }
                                }
                                Ok(())
                            });
                            if let Err(e) = saved {
                                first_error.get_or_insert(e);
                            }
                            if let Err(e) = verified {
                                first_error.get_or_insert(e);
                            }
                            self.view(observer, &live, &graph);
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => self.view(observer, &live, &graph),
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            first_error.get_or_insert_with(|| {
                                Error::new(ErrorCode::Internal, "partition drivers disconnected")
                            });
                            break;
                        }
                    }
                }
            });
            if let Some(error) = first_error {
                return Err(error);
            }
        }
        let f = self.store.fanout(&self.context.job_id).unwrap();
        completed.extend(f.accepted.keys().map(|p| p + 1));
        let ready = graph.ready(&completed)?;
        if ready.len() != 1 || ready[0].kind != BatchStageKind::Finalize {
            return Err(Error::validation("Finalize dependencies are not satisfied"));
        }
        let results = (0..self.hash.partitions)
            .map(|partition| {
                Ok(v9::ShardRef {
                    partition,
                    attempt: f
                        .accepted
                        .get(&partition)
                        .cloned()
                        .ok_or_else(|| Error::validation("partition not accepted"))?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut stage = BatchStageProgress {
            stage: 2,
            generation: self.store.get(&self.context.job_id).unwrap().generation,
            phase: "deploying".into(),
            attempt: None,
            partition: None,
            rows: 0,
            bytes: 0,
            error: None,
        };
        observer.batch_stage(&stage);
        let mut tap = Tap {
            job: self,
            partition: self.hash.partitions,
            attempt: None,
            error: None,
            inner: Some(observer),
            live: &live,
        };
        let result = self.pool.run_partitioned(
            self.plan,
            self.config,
            self.context,
            control,
            &mut tap,
            self.spec(v9::Stage::Finalize { results }),
        );
        stage.attempt = tap.attempt.clone();
        let result = tap.error.take().map_or(result, Err);
        self.store.update_fanout(&self.context.job_id, |_, f| {
            if let Some(run) = &mut f.gather {
                run.phase = if result.is_ok() {
                    "completed"
                } else {
                    "failed"
                }
                .into();
                run.error = result.as_ref().err().map(Into::into);
            }
            Ok(())
        })?;
        stage.rows = result.as_ref().map_or(0, |r| r.metrics.input_rows);
        stage.phase = if result.is_ok() {
            "completed"
        } else {
            "failed"
        }
        .into();
        stage.error = result.as_ref().err().cloned();
        observer.batch_stage(&stage);
        result
    }
}
struct Tap<'a, 'b> {
    job: &'a Computation<'b>,
    partition: u16,
    attempt: Option<String>,
    error: Option<Error>,
    inner: Option<&'a mut dyn ExecutionObserver>,
    live: &'a Mutex<BTreeMap<u16, u64>>,
}
impl Tap<'_, '_> {
    fn placement(&mut self, p: &TaskPlacement) {
        self.attempt = Some(p.attempt_id.clone());
        let update = self
            .job
            .store
            .update_fanout(&self.job.context.job_id, |_, f| {
                let run = if self.partition == f.partitions {
                    f.gather.as_mut()
                } else {
                    f.runs.iter_mut().find(|r| r.attempt == p.attempt_id)
                }
                .ok_or_else(|| Error::validation("admission lacks dispatch intent"))?;
                run.worker = Some(p.worker_id.clone());
                run.pid = Some(p.process_id);
                run.phase = "running".into();
                Ok(())
            });
        if let Err(e) = update {
            self.error = Some(e);
        }
    }
}
impl ExecutionObserver for Tap<'_, '_> {
    fn checkpoint_maintenance(&mut self, handle: std::sync::Arc<dyn CheckpointMaintenance>) {
        if let Some(inner) = self.inner.as_mut() {
            inner.checkpoint_maintenance(handle);
        }
    }

    fn deployment_requested(&mut self, i: &DeploymentIntent) -> Result<()> {
        self.job
            .store
            .update_fanout(&self.job.context.job_id, |g, f| {
                if g.cancelled {
                    return Err(Error::new(
                        ErrorCode::Cancelled,
                        "durable batch cancellation requested",
                    ));
                }
                if g.intents.len() >= 1024 {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "partition dispatch journal full",
                    ));
                }
                let identity = Identity {
                    worker_instance: i.worker_instance.clone(),
                    coordinator_id: i.coordinator_id.clone(),
                };
                if !g
                    .intents
                    .iter()
                    .any(|old| old.attempt == i.attempt_id && old.endpoint == i.endpoint)
                {
                    g.intents.push(Intent {
                        endpoint: i.endpoint.clone(),
                        identity: identity.clone(),
                        attempt: i.attempt_id.clone(),
                        stage: v5::Stage::Consume {
                            producer: self.job.producer.into(),
                        },
                    });
                }
                let run = Run {
                    partition: self.partition,
                    producer: self.job.producer.into(),
                    attempt: i.attempt_id.clone(),
                    endpoint: i.endpoint.clone(),
                    identity,
                    phase: "deploying".into(),
                    worker: None,
                    pid: None,
                    rows: 0,
                    bytes: 0,
                    error: None,
                };
                if self.partition == f.partitions {
                    f.gather = Some(run);
                } else if let Some(old) = f.runs.iter_mut().find(|r| r.attempt == i.attempt_id) {
                    *old = run;
                } else {
                    f.runs.push(run);
                }
                Ok(())
            })
    }
    fn task_deployed(&mut self, p: &TaskPlacement) {
        self.placement(p);
        if let Some(i) = &mut self.inner {
            i.task_deployed(p);
        }
    }
    fn deployment(&mut self, p: &TaskPlacement) {
        if self.attempt.is_none() {
            self.placement(p);
        }
        if let Some(i) = &mut self.inner {
            i.deployment(p);
        }
    }
    fn changes(&mut self, c: &[Change]) {
        if let Some(i) = &mut self.inner {
            i.changes(c);
        }
    }
    fn metrics(&mut self, m: &Metrics) {
        self.live
            .lock()
            .unwrap()
            .insert(self.partition, m.input_rows);
        if let Some(i) = &mut self.inner {
            i.metrics(m);
        }
    }
    fn sort_progress(&mut self, p: &SortProgress) {
        if let Some(i) = &mut self.inner {
            i.sort_progress(p);
        }
    }
    fn checkpoint_reported(&mut self, p: &CheckpointInfo) -> Result<()> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        self.inner
            .as_mut()
            .map_or(Ok(()), |i| i.checkpoint_reported(p))
    }
    fn snapshot_progress(&mut self, p: &SnapshotAttempt) -> Result<()> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        self.inner
            .as_mut()
            .map_or(Ok(()), |i| i.snapshot_progress(p))
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        self.inner
            .as_mut()
            .map_or(Ok(()), |i| i.checkpoint_decided(p))
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        self.inner
            .as_mut()
            .map_or(Ok(()), |i| i.checkpoint_committed(p))
    }
    fn checkpoint_external_ready(&mut self, p: &CheckpointInfo) -> Result<()> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        self.inner
            .as_mut()
            .map_or(Ok(()), |i| i.checkpoint_external_ready(p))
    }
    fn checkpoint_cleanup(&mut self, p: &CheckpointCleanup) {
        if let Some(i) = &mut self.inner {
            i.checkpoint_cleanup(p);
        }
    }
    fn restored(&mut self, r: &[Vec<Value>], m: &Metrics) {
        if let Some(i) = &mut self.inner {
            i.restored(r, m);
        }
    }
}
