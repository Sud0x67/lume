//! Durable blocking execution of a port-typed relation DAG on independent Workers.
use crate::{
    client::RemoteRuntime,
    protocol::Identity,
    rel_store::{Record, RelStore, Run},
    retirement,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    checkpoint,
    rel_stage::{self, Action, ArtifactRef},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
struct Never;
impl ExecutionControl for Never {
    fn cancelled(&self) -> bool {
        false
    }
}
pub(crate) fn view(r: &Record) -> Result<RelBatchView> {
    let graph = RelBatchPlan::build_layout(&r.plan()?, r.config()?.parallelism, r.layout())?;
    let stages = graph
        .stages
        .keys()
        .map(|id| {
            let accepted = r.accepted.get(id).map(|r| r.attempt.as_str());
            let run = r.runs.iter().rev().find(|run| {
                (matches!(&run.action,Action::Execute{stage,..} if stage==id)
                    || matches!(run.action, Action::RestoreFinal) && *id == graph.final_id)
                    && accepted.is_none_or(|a| a == run.attempt)
            });
            RelStageView {
                id: *id,
                partition: match graph.dag.stages[usize::from(*id)].kind {
                    BatchStageKind::Compute { partition } => partition,
                    _ => None,
                },
                label: graph.label(*id).into(),
                phase: run.map_or("pending", |r| r.phase.as_str()).into(),
                attempt: run.map(|r| r.attempt.clone()),
                worker_id: run.map(|r| r.identity.worker_instance.clone()),
                process_id: run.and_then(|r| r.pid),
                rows: run.map_or(0, |r| r.rows),
                bytes: run.map_or(0, |r| r.bytes),
            }
        })
        .collect();
    Ok(RelBatchView {
        graph: graph.dag,
        stages,
    })
}
pub(crate) struct Execution<'a> {
    pub pool: &'a RemoteRuntime,
    pub store: &'a RelStore,
    pub job: &'a str,
    pub layout: RelBatchLayout,
}
impl Execution<'_> {
    fn report(&self, observer: &mut dyn ExecutionObserver) -> Result<()> {
        observer.relational_batch(&view(
            &self
                .store
                .get(self.job)
                .ok_or_else(|| Error::validation("relational admission missing"))?,
        )?);
        Ok(())
    }
    fn retire(&self) -> Result<()> {
        let r = self
            .store
            .get(self.job)
            .ok_or_else(|| Error::validation("relational admission missing"))?;
        retirement::retire(
            &self.pool.http,
            r.runs
                .iter()
                .map(|r| DeploymentIntent {
                    endpoint: r.endpoint.clone(),
                    worker_instance: r.identity.worker_instance.clone(),
                    coordinator_id: r.identity.coordinator_id.clone(),
                    attempt_id: r.attempt.clone(),
                })
                .collect(),
        )
    }
    fn final_point(&self, r: &Record) -> Result<Option<String>> {
        if let Some(location) = &r.restore_from {
            return Ok(Some(location.clone()));
        }
        retirement::latest(&r.context(), &Never)
    }
    pub fn run(
        &self,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.retire()?;
        self.store.update(self.job, |r| {
            if r.owner != self.pool.coordinator_id {
                r.recoveries = r
                    .recoveries
                    .checked_add(1)
                    .ok_or_else(|| Error::validation("recovery count overflow"))?;
                r.owner = self.pool.coordinator_id.clone();
            }
            Ok(())
        })?;
        self.pool.refresh_for_restart();
        loop {
            let r = self.store.get(self.job).unwrap();
            if r.restore_from.is_some() && control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "queued relational restore cancelled",
                ));
            }
            if let Some(location) = self.final_point(&r)? {
                let d = checkpoint::descriptor(&location)?;
                let mut context = r.context();
                context.restore_from = Some(location);
                self.store.update(self.job, |r| {
                    r.phase = "reconciling".into();
                    Ok(())
                })?;
                let action = Action::RestoreFinal;
                let mut tap = Tap {
                    execution: self,
                    action,
                    attempt: None,
                    inner: observer,
                    publish: true,
                };
                let result = self.pool.run_relation(
                    &d.plan,
                    &d.config,
                    &context,
                    &Never,
                    &mut tap,
                    (Action::RestoreFinal, self.layout),
                );
                if let Ok(done) = &result {
                    self.completed(&tap.attempt, Some((done.metrics.output_rows, 0)))?;
                }
                self.report(observer)?;
                return result;
            }
            if control.cancelled() || r.cancelled {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "relational graph cancelled",
                ));
            }
            match self.once(control, observer) {
                Ok(result) => return Ok(result),
                Err(error) => {
                    let cancelled = control.cancelled();
                    self.store.update(self.job, |r| {
                        for run in &mut r.runs {
                            if matches!(run.phase.as_str(), "running" | "deploying") {
                                run.phase = if cancelled { "cancelled" } else { "failed" }.into();
                            }
                        }
                        Ok(())
                    })?;
                    self.report(observer)?;
                    self.retire()?;
                    let r = self.store.get(self.job).unwrap();
                    if self.final_point(&r)?.is_some() {
                        continue;
                    }
                    if control.cancelled() || r.cancelled {
                        return Err(Error::new(
                            ErrorCode::Cancelled,
                            "relational graph cancelled",
                        ));
                    }
                    if error.code != ErrorCode::Io || r.retries >= r.retry_limit {
                        return Err(error);
                    }
                    self.store.update(self.job, |r| {
                        r.retries += 1;
                        r.phase = "retrying".into();
                        Ok(())
                    })?;
                    self.pool.refresh_for_restart();
                }
            }
        }
    }
    fn once(
        &self,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        let r = self.store.get(self.job).unwrap();
        let plan = r.plan()?;
        let config = r.config()?;
        let context = r.context();
        let graph = RelBatchPlan::build_layout(&plan, config.parallelism, self.layout)?;
        let generation = if let Some(g) = r.generation {
            rel_stage::initial_layout(&plan, &config, &context, &g, self.layout)?;
            g
        } else {
            let mut captured = None;
            for run in &r.runs {
                if matches!(run.action, Action::Prepare) {
                    let path = Path::new(&r.root)
                        .join(&r.job)
                        .join("relations")
                        .join(format!("source-{}.json", run.attempt));
                    if path.symlink_metadata().is_ok() {
                        rel_stage::initial_layout(
                            &plan,
                            &config,
                            &context,
                            &run.attempt,
                            self.layout,
                        )?;
                        captured = Some(run.attempt.clone());
                        break;
                    }
                }
            }
            if let Some(g) = captured {
                g
            } else {
                let mut tap = Tap {
                    execution: self,
                    action: Action::Prepare,
                    attempt: None,
                    inner: observer,
                    publish: false,
                };
                self.pool.run_relation(
                    &plan,
                    &config,
                    &context,
                    control,
                    &mut tap,
                    (Action::Prepare, self.layout),
                )?;
                let attempt = tap
                    .attempt
                    .clone()
                    .ok_or_else(|| Error::validation("Source capture lacks deployment intent"))?;
                rel_stage::initial_layout(&plan, &config, &context, &attempt, self.layout)?;
                self.completed(&Some(attempt.clone()), None)?;
                attempt
            }
        };
        self.store.update(self.job, |r| {
            r.generation = Some(generation.clone());
            r.phase = "running".into();
            Ok(())
        })?;
        let mut accepted = BTreeMap::new();
        for id in graph.dag.validate()? {
            if id == graph.final_id {
                continue;
            }
            let parents = graph.parents(id)?;
            let expected = parents
                .iter()
                .map(|p| accepted.get(p).cloned())
                .collect::<Option<Vec<ArtifactRef>>>();
            let Some(expected) = expected else { continue };
            let r = self.store.get(self.job).unwrap();
            for run in r.runs.iter().rev().filter(|run|matches!(&run.action,Action::Execute{generation:g,stage,..}if g==&generation&&*stage==id)) {
                let reference=ArtifactRef{stage:id,attempt:run.attempt.clone()};
                if let Ok(a)=rel_stage::inspect_layout(&plan,&config,&context,&generation,&reference,control,self.layout)
                    && a.inputs()==expected.as_slice(){
                    self.completed(&Some(run.attempt.clone()),Some((a.rows(),a.bytes())))?;
                    accepted.insert(id,reference);break;
                }
            }
        }
        self.store.update(self.job, |r| {
            r.accepted = accepted.clone();
            Ok(())
        })?;
        self.report(observer)?;
        self.private_stages(
            (&plan, &config, &context, &graph, &generation),
            &mut accepted,
            control,
            observer,
        )?;
        let ready = graph.dag.ready(&accepted.keys().copied().collect())?;
        if ready.len() != 1 || ready[0].id != graph.final_id {
            return Err(Error::validation(
                "relational Final dependencies are not satisfied",
            ));
        }
        // Finalize alone owns user-visible output and commit callbacks. It never
        // shares the private drivers' cancellation flag or event relay.
        let action = Action::Execute {
            generation,
            stage: graph.final_id,
            inputs: graph
                .parents(graph.final_id)?
                .iter()
                .map(|p| accepted[p].clone())
                .collect(),
        };
        let mut tap = Tap {
            execution: self,
            action: action.clone(),
            attempt: None,
            inner: observer,
            publish: true,
        };
        let result = self.pool.run_relation(
            &plan,
            &config,
            &context,
            control,
            &mut tap,
            (action, self.layout),
        )?;
        self.completed(&tap.attempt, Some((result.metrics.output_rows, 0)))?;
        self.report(observer)?;
        Ok(result)
    }

    fn private_stages(
        &self,
        spec: (
            &PhysicalPlan,
            &SessionConfig,
            &ExecutionContext,
            &RelBatchPlan,
            &str,
        ),
        accepted: &mut BTreeMap<StageId, ArtifactRef>,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<()> {
        let (plan, config, context, graph, generation) = spec;
        let capacity = self.pool.relational_capacity(plan, config, self.layout);
        if capacity == 0 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "no capable Worker can fit a relational stage",
            ));
        }
        let abort = AtomicBool::new(false);
        let group = GroupControl {
            parent: control,
            abort: &abort,
        };
        // Only the owning thread calls the application observer. A bounded relay
        // prevents slow management consumers from growing driver memory.
        let (sender, receiver) = mpsc::sync_channel(32);
        std::thread::scope(|scope| {
            let mut running = BTreeSet::new();
            let mut first_error = None;
            let mut next_report = Instant::now();
            loop {
                if control.cancelled() && first_error.is_none() {
                    first_error = Some(Error::new(
                        ErrorCode::Cancelled,
                        "relational graph cancelled",
                    ));
                }
                if first_error.is_none() {
                    let ready = graph.dag.ready(&accepted.keys().copied().collect());
                    match ready {
                        Err(e) => {
                            first_error = Some(e);
                        }
                        Ok(ready) => {
                            for stage in ready {
                                if running.len() == capacity {
                                    break;
                                }
                                if stage.id == graph.final_id || !running.insert(stage.id) {
                                    continue;
                                }
                                let id = stage.id;
                                let inputs = match graph.parents(id) {
                                    Ok(parents) => {
                                        parents.iter().map(|p| accepted[p].clone()).collect()
                                    }
                                    Err(e) => {
                                        running.remove(&id);
                                        first_error = Some(e);
                                        break;
                                    }
                                };
                                let action = Action::Execute {
                                    generation: generation.into(),
                                    stage: id,
                                    inputs,
                                };
                                let sender = sender.clone();
                                let group = &group;
                                scope.spawn(move || {
                                    let mut relay = Relay {
                                        sender: sender.clone(),
                                    };
                                    let mut tap = Tap {
                                        execution: self,
                                        action: action.clone(),
                                        attempt: None,
                                        inner: &mut relay,
                                        publish: false,
                                    };
                                    let result = std::panic::catch_unwind(
                                        std::panic::AssertUnwindSafe(|| {
                                            self.pool.run_relation(
                                                plan,
                                                config,
                                                context,
                                                group,
                                                &mut tap,
                                                (action, self.layout),
                                            )
                                        }),
                                    )
                                    .unwrap_or_else(|_| {
                                        Err(Error::new(
                                            ErrorCode::Internal,
                                            "relational stage driver panicked",
                                        ))
                                    });
                                    let _ =
                                        sender.send(DriverEvent::Finished(id, tap.attempt, result));
                                });
                            }
                        }
                    }
                }
                if first_error.is_some() {
                    abort.store(true, Ordering::Release);
                }
                if running.is_empty() {
                    return first_error.map_or(Ok(()), Err);
                }
                match receiver.recv_timeout(Duration::from_millis(100)) {
                    Ok(DriverEvent::Deployed(p)) => observer.deployment(&p),
                    Ok(DriverEvent::Join(p)) => observer.join_progress(&p),
                    Ok(DriverEvent::JournalFailed(e)) => {
                        first_error.get_or_insert(e);
                    }
                    Ok(DriverEvent::Finished(stage, attempt, result)) => {
                        next_report = Instant::now();
                        running.remove(&stage);
                        let verified = result.and_then(|_| {
                            let reference = ArtifactRef {
                                stage,
                                attempt: attempt.ok_or_else(|| {
                                    Error::validation("relational task lacks durable intent")
                                })?,
                            };
                            let artifact = rel_stage::inspect_layout(
                                plan,
                                config,
                                context,
                                generation,
                                &reference,
                                control,
                                self.layout,
                            )?;
                            self.completed(
                                &Some(reference.attempt.clone()),
                                Some((artifact.rows(), artifact.bytes())),
                            )?;
                            accepted.insert(stage, reference);
                            self.store.update(self.job, |r| {
                                r.accepted = accepted.clone();
                                Ok(())
                            })
                        });
                        if let Err(e) = verified {
                            first_error.get_or_insert(e);
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        first_error.get_or_insert_with(|| {
                            Error::new(ErrorCode::Internal, "relational drivers disconnected")
                        });
                    }
                }
                if Instant::now() >= next_report {
                    if let Err(e) = self.report(observer) {
                        first_error.get_or_insert(e);
                    }
                    next_report = Instant::now() + Duration::from_millis(250);
                }
            }
        })
    }
    fn completed(&self, attempt: &Option<String>, sizes: Option<(u64, u64)>) -> Result<()> {
        if let Some(attempt) = attempt {
            self.store.update(self.job, |r| {
                for run in r.runs.iter_mut().filter(|r| &r.attempt == attempt) {
                    run.phase = "completed".into();
                    if let Some((rows, bytes)) = sizes {
                        run.rows = rows;
                        run.bytes = bytes;
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}
struct GroupControl<'a> {
    parent: &'a dyn ExecutionControl,
    abort: &'a AtomicBool,
}
impl ExecutionControl for GroupControl<'_> {
    fn cancelled(&self) -> bool {
        self.parent.cancelled() || self.abort.load(Ordering::Acquire)
    }
}
enum DriverEvent {
    Deployed(TaskPlacement),
    Join(JoinProgress),
    JournalFailed(Error),
    Finished(StageId, Option<String>, Result<ExecutionResult>),
}
struct Relay {
    sender: mpsc::SyncSender<DriverEvent>,
}
impl ExecutionObserver for Relay {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn deployment(&mut self, p: &TaskPlacement) {
        let _ = self.sender.send(DriverEvent::Deployed(p.clone()));
    }
    fn join_progress(&mut self, p: &JoinProgress) {
        let _ = self.sender.send(DriverEvent::Join(p.clone()));
    }
    fn checkpoint_cleanup(&mut self, p: &CheckpointCleanup) {
        // A failed deployment-fact publication fences the registry. Interrupt
        // long-running siblings now rather than waiting for their normal EOF.
        if let Some(error) = &p.error {
            let _ = self.sender.send(DriverEvent::JournalFailed(error.clone()));
        }
    }
}
struct Tap<'a, 'b> {
    execution: &'a Execution<'a>,
    action: Action,
    attempt: Option<String>,
    inner: &'b mut dyn ExecutionObserver,
    publish: bool,
}
impl ExecutionObserver for Tap<'_, '_> {
    fn checkpoint_maintenance(&mut self, handle: std::sync::Arc<dyn CheckpointMaintenance>) {
        if self.publish {
            self.inner.checkpoint_maintenance(handle);
        }
    }

    fn deployment_requested(&mut self, i: &DeploymentIntent) -> Result<()> {
        self.execution.store.update(self.execution.job, |r| {
            r.runs.push(Run {
                action: self.action.clone(),
                attempt: i.attempt_id.clone(),
                endpoint: i.endpoint.clone(),
                identity: Identity {
                    worker_instance: i.worker_instance.clone(),
                    coordinator_id: i.coordinator_id.clone(),
                },
                pid: None,
                phase: "deploying".into(),
                rows: 0,
                bytes: 0,
            });
            Ok(())
        })?;
        self.attempt = Some(i.attempt_id.clone());
        // Private drivers are relayed by the owning scheduler. Do not rebuild
        // the entire graph independently in every concurrent driver callback.
        if self.publish {
            self.execution.report(self.inner)
        } else {
            Ok(())
        }
    }
    fn deployment(&mut self, p: &TaskPlacement) {
        if let Err(e) = self.execution.store.update(self.execution.job, |r| {
            if let Some(run) = r.runs.iter_mut().rev().find(|r| r.attempt == p.attempt_id) {
                run.pid = Some(p.process_id);
                run.phase = "running".into();
            }
            Ok(())
        }) {
            // The next registry mutation will fail closed if publication was uncertain.
            self.inner.checkpoint_cleanup(&CheckpointCleanup {
                error: Some(e),
                ..Default::default()
            });
        }
        self.inner.deployment(p);
        if self.publish {
            let _ = self.execution.report(self.inner);
        }
    }
    fn changes(&mut self, c: &[Change]) {
        if self.publish {
            self.inner.changes(c)
        }
    }
    fn metrics(&mut self, m: &Metrics) {
        if self.publish {
            self.inner.metrics(m)
        }
    }
    fn join_progress(&mut self, p: &JoinProgress) {
        self.inner.join_progress(p)
    }
    fn sort_progress(&mut self, p: &SortProgress) {
        if self.publish {
            self.inner.sort_progress(p)
        }
    }
    fn checkpoint(&mut self, p: &CheckpointInfo) {
        if self.publish {
            self.inner.checkpoint(p)
        }
    }
    fn checkpoint_cleanup(&mut self, p: &CheckpointCleanup) {
        if self.publish {
            self.inner.checkpoint_cleanup(p)
        }
    }
    fn snapshot_attempt(&mut self, p: &SnapshotAttempt) {
        if self.publish {
            self.inner.snapshot_attempt(p)
        }
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.publish {
            self.inner.checkpoint_decided(p)
        } else {
            Ok(())
        }
    }
    fn checkpoint_external_ready(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.publish {
            self.inner.checkpoint_external_ready(p)
        } else {
            Ok(())
        }
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.publish {
            self.inner.checkpoint_committed(p)
        } else {
            Ok(())
        }
    }
    fn restored(&mut self, r: &[Vec<Value>], m: &Metrics) {
        if self.publish {
            self.inner.restored(r, m)
        }
    }
}
