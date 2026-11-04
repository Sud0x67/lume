//! Durable job management is an adapter around existing execution ports. SQL,
//! application lifecycle and core consistency state machines remain independent.
use crate::{
    client::RemoteRuntime,
    durable_store::{Admission, Store, now},
    keyed_runtime::KeyedRuntime,
    pipeline::PipelineRuntime,
    protocol::{self, v7},
    retirement,
    staged_runtime::StagedRuntime,
};
use lume_application::*;
use lume_core::*;
use lume_engine::checkpoint;
use std::{path::Path, sync::Arc};
enum Layout {
    Whole(RemoteRuntime),
    Pipeline(PipelineRuntime),
    Stages(StagedRuntime),
    Keyed(KeyedRuntime),
}
impl Layout {
    fn runtime(&self) -> &dyn ExecutionRuntime {
        match self {
            Self::Whole(r) => r,
            Self::Pipeline(r) => r,
            Self::Stages(r) => r,
            Self::Keyed(r) => r,
        }
    }
    fn owner(&self) -> &str {
        match self {
            Self::Whole(r) => &r.coordinator_id,
            Self::Pipeline(r) => &r.pool.coordinator_id,
            Self::Stages(r) => &r.owner,
            Self::Keyed(r) => &r.owner,
        }
    }
    fn http(&self) -> &crate::client::Http {
        match self {
            Self::Whole(r) => &r.http,
            Self::Pipeline(r) => &r.pool.http,
            Self::Stages(r) => &r.http,
            Self::Keyed(r) => &r.http,
        }
    }
    fn refresh_for_restart(&self) {
        match self {
            Self::Keyed(r) => r.refresh_for_restart(),
            Self::Whole(r) => r.refresh_for_restart(),
            Self::Pipeline(r) => r.pool.refresh_for_restart(),
            Self::Stages(r) => {
                let _ = r.refresh();
            }
        }
    }
    fn require(&self, url: &str) -> Result<()> {
        if let Self::Keyed(r) = self {
            return r.require(url);
        }
        if matches!(self, Self::Stages(_)) {
            if let Self::Stages(r) = self
                && r.profile == 30
            {
                return crate::staged_runtime::require30(self.http(), url);
            }
            let cap: serde_json::Value = self.http().get(format!("{url}/rpc/v29/info"))?;
            if cap["version"] != 29
                || cap["staged_sql_changes"] != true
                || cap["owner_heartbeat"] != true
                || cap["initial_epoch"] != 1
                || cap["source_initial_floor"] != 1
                || cap["release_receipt_version"] != 1
            {
                return Err(Error::unsupported(
                    "durable staged jobs require Worker29 initial-cut, owner heartbeat and committed release capabilities",
                ));
            }
            Ok(())
        } else {
            require(self.http(), url)
        }
    }
    fn describe(&self, location: &str, changes: bool) -> Result<CheckpointInfo> {
        if matches!(self, Self::Keyed(_)) {
            let d = lume_engine::keyed_sql_commit::read(location, &ContinueCommit)?;
            lume_engine::keyed_sql_commit::describe(&d, Path::new(location))
        } else if matches!(self, Self::Stages(_)) {
            let d = lume_engine::change_stages_commit::read(location, &ContinueCommit)?;
            lume_engine::change_stages_commit::describe(&d, Path::new(location))
        } else if changes {
            let d = lume_engine::change_task_checkpoint::read(location)?;
            lume_engine::change_task_checkpoint::describe(&d, Path::new(location))
        } else {
            checkpoint::describe(&checkpoint::read(location)?, location)
        }
    }
    fn execute(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
        options: v7::Options,
    ) -> Result<ExecutionResult> {
        match self {
            Self::Whole(r) => r.run_durable(p, c, x, k, o, options),
            Self::Pipeline(r) => r.run_durable(p, c, x, k, o, options),
            Self::Stages(r) => r.run_durable(p, c, x, k, o, options.decode()?),
            Self::Keyed(r) => r.run_durable(p, c, x, k, o, options.decode()?),
        }
    }
}
pub struct DurableRuntime {
    layout: Layout,
    store: Arc<Store>,
}
struct ContinueCommit;
impl ExecutionControl for ContinueCommit {
    fn cancelled(&self) -> bool {
        false
    }
}
impl DurableRuntime {
    pub fn connect_keyed(
        urls: Vec<String>,
        owner: String,
        root: &Path,
        groups: u16,
    ) -> Result<Self> {
        let mut r = KeyedRuntime::connect(urls, groups)?;
        r.owner = owner;
        Self::from_layout(Layout::Keyed(r), root)
    }
    pub fn connect(urls: Vec<String>, owner: String, pipeline: bool, root: &Path) -> Result<Self> {
        let layout = if pipeline {
            Layout::Pipeline(PipelineRuntime::connect(urls, owner)?)
        } else {
            Layout::Whole(RemoteRuntime::connect(urls, owner)?)
        };
        Self::from_layout(layout, root)
    }
    pub fn connect_stages(urls: Vec<String>, owner: String, root: &Path) -> Result<Self> {
        Self::connect_stages_profile(urls, owner, root, 30)
    }
    pub fn connect_stages_profile(
        urls: Vec<String>,
        owner: String,
        root: &Path,
        profile: u32,
    ) -> Result<Self> {
        let mut runtime = StagedRuntime::connect_profile(urls, profile)?;
        runtime.owner = owner;
        Self::from_layout(Layout::Stages(runtime), root)
    }
    fn from_layout(mut layout: Layout, root: &Path) -> Result<Self> {
        if !layout.runtime().correlates_snapshots() {
            return Err(Error::unsupported(
                "durable jobs require correlated snapshot controls",
            ));
        }
        for worker in layout.runtime().workers() {
            layout.require(
                worker
                    .endpoint
                    .as_deref()
                    .ok_or_else(|| Error::validation("durable Worker has no endpoint"))?,
            )?;
        }
        let profile = if matches!(layout, Layout::Keyed(_)) {
            32
        } else if let Layout::Stages(r) = &layout {
            r.profile
        } else {
            29
        };
        let store = Arc::new(Store::open_spec(
            root,
            layout.runtime().execution_layout(),
            profile,
            layout.runtime().state_key_groups(),
        )?);
        if let Layout::Stages(r) = &mut layout {
            r.profile = store.admission_profile;
        }
        Ok(Self { layout, store })
    }
    fn retire(&self, x: &ExecutionContext) -> Result<()> {
        let job = self
            .store
            .get(&x.job_id)
            .ok_or_else(|| Error::validation("execution was not durably admitted"))?;
        retirement::retire_profile(
            self.layout.http(),
            job.intents.iter().map(|i| i.application()).collect(),
            job.admission_profile.unwrap_or(29),
        )
    }
    fn terminal(&self, x: &ExecutionContext, point: &CheckpointInfo) -> bool {
        point.kind == SnapshotKind::Final
            || (point.kind == SnapshotKind::Stop && self.store.stop_decided(&x.job_id, point.id))
    }
    fn latest(
        &self,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
    ) -> Result<Option<(String, CheckpointInfo)>> {
        let saved = self
            .store
            .get(&x.job_id)
            .ok_or_else(|| Error::validation("execution was not durably admitted"))?;
        let changes = matches!(saved.plan, lume_engine::plan_wire::Plan::V9(_));
        let latest = if matches!(self.layout, Layout::Keyed(_)) {
            retirement::latest_keyed(x, k)?
        } else if matches!(self.layout, Layout::Stages(_)) {
            retirement::latest_stages(x, k)?
        } else if changes {
            retirement::latest_changes(x, k)?
        } else {
            retirement::latest(x, k)?
                .map(|location| -> Result<_> {
                    let point = checkpoint::describe(&checkpoint::read(&location)?, &location)?;
                    Ok((location, point))
                })
                .transpose()?
        };
        let point = latest.as_ref().map(|(_, point)| point);
        if latest.is_none() && saved.restore_from.is_some() {
            return Err(Error::validation(
                "restored lineage lost its decision; refusing Source reselection",
            ));
        }
        if let Some(expected) = saved.last_point.map(protocol::Point::decode).transpose()?
            && point.is_none_or(|p| p.id < expected.id)
        {
            return Err(Error::validation(
                "latest recorded decision is missing; refusing an older cut or Source reselection",
            ));
        }
        Ok(latest)
    }
    fn invoke(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
        execution: Invocation,
    ) -> Result<ExecutionResult> {
        let Invocation { options, point } = execution;
        if options.reconcile_only {
            self.store.clear_placements(&x.job_id)?;
        }
        o.attempt_reset();
        let mut tap = Observer {
            store: &self.store,
            id: &x.job_id,
            layout: &self.layout,
            inner: o,
            reconcile: options.reconcile_only,
            point,
        };
        self.layout.execute(p, c, x, k, &mut tap, options)
    }
    fn reconcile(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        o: &mut dyn ExecutionObserver,
        location: String,
        point: CheckpointInfo,
    ) -> Result<ExecutionResult> {
        let mut context = x.clone();
        context.restore_from = Some(location);
        self.store.point(&x.job_id, &point)?;
        self.invoke(
            p,
            c,
            &context,
            &ContinueCommit,
            o,
            Invocation {
                options: v7::Options {
                    reconcile_only: true,
                    ..Default::default()
                },
                point: Some(point),
            },
        )
    }
    fn run(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        let saved = self
            .store
            .get(&x.job_id)
            .ok_or_else(|| Error::validation("execution was not durably admitted"))?;
        if saved.outcome.is_some() {
            return Err(Error::new(
                ErrorCode::Conflict,
                "durable execution is already terminal",
            ));
        }
        let plan: PhysicalPlan = saved.plan.clone().decode()?;
        let config = saved.config()?;
        if *p != plan {
            let (normalized, _, _) = crate::client::normalize(p, c, x)?;
            if normalized != plan
                && checkpoint::durable_plan(&normalized)? != checkpoint::durable_plan(&plan)?
            {
                return Err(Error::validation("durable execution plan changed"));
            }
        }
        let mut context = saved.context();
        let cold = saved.owner != self.layout.owner();
        if !cold {
            context.restore_from = if plan.is_streaming_changes() {
                crate::client::normalize(&plan, &config, x)?.2.restore_from
            } else {
                x.restore_from.clone()
            };
        }
        let mut point = None;
        if cold {
            self.retire(&context)?;
            let latest = self.latest(&context, &ContinueCommit)?;
            let current = self.store.get(&x.job_id).unwrap();
            if let Some((location, latest_point)) = &latest {
                let terminal = self.terminal(&context, latest_point);
                let charge = !terminal
                    && !current.cancelled
                    && current.stop.is_none()
                    && !current.intents.is_empty();
                if let Some(restart) =
                    self.store
                        .adopt(&x.job_id, self.layout.owner(), Some(location), charge)?
                {
                    o.restart(&restart);
                }
                if terminal || current.cancelled {
                    let result = self.reconcile(
                        &plan,
                        &config,
                        &context,
                        o,
                        location.clone(),
                        latest_point.clone(),
                    )?;
                    return if terminal {
                        Ok(result)
                    } else {
                        Err(Error::new(
                            ErrorCode::Cancelled,
                            "durable cancellation survived Coordinator restart",
                        ))
                    };
                }
                context.restore_from = Some(location.clone());
                point = Some(latest_point.clone());
            } else {
                let charge =
                    !current.cancelled && current.stop.is_none() && !current.intents.is_empty();
                if let Some(restart) =
                    self.store
                        .adopt(&x.job_id, self.layout.owner(), None, charge)?
                {
                    o.restart(&restart);
                }
                if current.cancelled {
                    return Err(Error::new(
                        ErrorCode::Cancelled,
                        "durable cancellation survived Coordinator restart",
                    ));
                }
                // v7 never polls streaming input before the initial decision ACK.
                // A pinned genesis is reused if selected before the old process died.
                context.restore_from = None;
            }
        }
        if let Some(location) = context.restore_from.as_deref() {
            let actual = self
                .layout
                .describe(location, plan.is_streaming_changes())?;
            self.store.point(&x.job_id, &actual)?;
            point = Some(actual);
        }
        let current = self.store.get(&x.job_id).unwrap();
        if current.cancelled || k.cancelled() {
            self.retire(&context)?;
            if let Some((location, point)) = self.latest(&context, &ContinueCommit)? {
                let terminal = self.terminal(&context, &point);
                let result = self.reconcile(&plan, &config, &context, o, location, point)?;
                if terminal {
                    return Ok(result);
                }
            }
            return Err(Error::new(
                ErrorCode::Cancelled,
                "durable cancellation requested",
            ));
        }
        self.store.update(&x.job_id, |job| {
            job.phase = if context.restore_from.is_some() {
                "restoring"
            } else {
                "initializing"
            }
            .into();
            Ok(())
        })?;
        let options = v7::Options {
            pin_source: true,
            initial_checkpoint: plan.mode == ExecutionMode::Streaming
                && context.restore_from.is_none(),
            stop_before_input: current.stop,
            reconcile_only: false,
        };
        let result = self.invoke(
            &plan,
            &config,
            &context,
            k,
            o,
            Invocation { options, point },
        );
        if result
            .as_ref()
            .is_err_and(|e| e.code == ErrorCode::Cancelled)
        {
            self.retire(&context)?;
            if let Some((location, point)) = self.latest(&context, &ContinueCommit)? {
                let terminal = self.terminal(&context, &point);
                let reconciled = self.reconcile(&plan, &config, &context, o, location, point)?;
                if terminal {
                    return Ok(reconciled);
                }
            }
        }
        result
    }
}
struct Invocation {
    options: v7::Options,
    point: Option<CheckpointInfo>,
}
fn require(http: &crate::client::Http, url: &str) -> Result<()> {
    let caps = http.get::<serde_json::Value>(format!("{url}/rpc/v7/info"))?;
    if caps["version"] != 7
        || caps["durable_jobs"] != true
        || caps["genesis_source"] != 1
        || caps["pre_input_checkpoint"] != true
        || caps["reconcile_only"] != true
    {
        return Err(Error::unsupported(
            "durable jobs require v7 initial-cut and reconciliation capabilities",
        ));
    }
    Ok(())
}
impl ExecutionRuntime for DurableRuntime {
    fn state_key_groups(&self) -> Option<u16> {
        self.layout.runtime().state_key_groups()
    }
    fn supports_pre_input_stop(&self) -> bool {
        self.layout.runtime().supports_pre_input_stop()
    }
    fn fences_admission(&self) -> bool {
        self.layout.runtime().fences_admission()
    }
    fn checkpoint_lineage(&self, location: &str, roots: &[String]) -> Result<String> {
        self.layout.runtime().checkpoint_lineage(location, roots)
    }
    fn dispose_savepoint(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        self.layout.runtime().dispose_savepoint(location, key)
    }
    fn disposed_savepoints(&self, context: &ExecutionContext) -> Result<Vec<String>> {
        self.layout.runtime().disposed_savepoints(context)
    }

    fn explain_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
    ) -> Result<ExecutionExplanation> {
        self.validate_execution(p, c)?;
        self.layout.runtime().explain_execution(p, c)
    }

    fn sql_journal(&self) -> Option<Arc<dyn SqlJournal>> {
        Some(self.store.clone())
    }
    fn control_journal(&self) -> Option<Arc<dyn ControlJournal>> {
        Some(self.store.clone())
    }
    fn admit_controlled_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        created_at: u64,
        policy: RestartPolicy,
        control: &ControlAdmission,
    ) -> Result<()> {
        self.validate_execution(p, c)?;
        self.store.admit_controlled(
            Admission {
                plan: p,
                config: c,
                context: x,
                created_at,
                owner: self.layout.owner(),
                policy,
            },
            Some(control),
        )
    }

    fn durable_jobs(&self) -> bool {
        true
    }
    fn durable_recovery(&self, x: &ExecutionContext) -> Option<DurableRecoveryStatus> {
        self.store.get(&x.job_id).map(|job| DurableRecoveryStatus {
            revision: job.revision,
            phase: job.phase,
            coordinator_recoveries: job.recoveries,
            attempts_used: job.restarts.len(),
            attempt_limit: job.restart_attempts,
            cancellation_requested: job.cancelled,
            stop_requested: job.stop.is_some(),
            last_decision: job
                .last_point
                .and_then(|p| p.decode().ok())
                .map(|p| p.location),
        })
    }

    fn admit_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        created_at: u64,
        policy: RestartPolicy,
    ) -> Result<()> {
        self.validate_execution(p, c)?;
        self.store.admit(Admission {
            plan: p,
            config: c,
            context: x,
            created_at,
            owner: self.layout.owner(),
            policy,
        })
    }
    fn recover_executions(&self) -> Result<Vec<RecoveredExecution>> {
        let mut executions = self
            .store
            .list()
            .iter()
            .map(|j| j.recovered())
            .collect::<Result<Vec<_>>>()?;
        let mut latest = std::collections::BTreeMap::new();
        for execution in &executions {
            for point in &execution.checkpoints {
                let parent = Path::new(&point.location).parent().map(Path::to_owned);
                latest
                    .entry(parent)
                    .and_modify(|id: &mut u64| *id = (*id).max(point.id))
                    .or_insert(point.id);
            }
        }
        for execution in &mut executions {
            for point in &mut execution.checkpoints {
                point.is_latest = latest
                    .get(&Path::new(&point.location).parent().map(Path::to_owned))
                    == Some(&point.id);
            }
        }
        Ok(executions)
    }
    fn restart_scheduled(&self, x: &ExecutionContext, restart: &RestartAttempt) -> Result<()> {
        self.store.scheduled(&x.job_id, restart)
    }
    fn snapshot_requested(&self, x: &ExecutionContext, command: &SnapshotCommand) -> Result<()> {
        if command.kind == SnapshotKind::Stop {
            self.store.update(&x.job_id, |job| {
                if job.outcome.is_some() {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "durable job already finished",
                    ));
                }
                job.stop = Some(command.into());
                job.phase = "stopping".into();
                Ok(())
            })?;
        }
        Ok(())
    }
    fn cancel_execution(&self, x: &ExecutionContext) -> Result<()> {
        self.store.update(&x.job_id, |job| {
            if job.outcome.is_none() {
                job.cancelled = true;
                job.phase = "cancelling".into();
            }
            Ok(())
        })
    }
    fn finish_execution(
        &self,
        x: &ExecutionContext,
        result: &Result<ExecutionResult>,
    ) -> Result<()> {
        self.store.update(&x.job_id, |job| {
            job.outcome = Some(result.as_ref().map(Into::into).map_err(Into::into));
            job.finished_at = Some(now());
            job.phase = match result {
                Ok(r) if r.stopped => "stopped",
                Ok(_) => "succeeded",
                Err(e) if e.code == ErrorCode::Cancelled => "cancelled",
                Err(_) => "failed",
            }
            .into();
            if let Some(restart) = job.restarts.last_mut() {
                let mut r = restart.decode(matches!(
                    job.layout.as_str(),
                    "change_stages" | "keyed_stages"
                ))?;
                r.phase = match result {
                    Ok(_) => "completed",
                    Err(e) if e.code == ErrorCode::Cancelled => "cancelled",
                    Err(_) => "failed",
                };
                *restart = (&r).into();
            }
            Ok(())
        })
    }
    fn supports_restore(&self) -> bool {
        self.layout.runtime().supports_restore()
    }
    fn supports_snapshots(&self) -> bool {
        self.layout.runtime().supports_snapshots()
    }
    fn supports_automatic_restart(&self) -> bool {
        true
    }
    fn restart_checkpoint(&self, x: &ExecutionContext, k: &dyn ExecutionControl) -> Result<String> {
        self.retire(x)?;
        self.layout.runtime().restart_checkpoint(x, k)
    }
    fn restart_position(
        &self,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
    ) -> Result<Option<String>> {
        self.retire(x)?;
        let point = self.latest(x, k)?;
        self.layout.refresh_for_restart();
        if let Some((location, _)) = point {
            Ok(Some(location))
        } else if x.restore_from.is_none() {
            Ok(None)
        } else {
            Err(Error::validation(
                "restored lineage lost its decision before recovery",
            ))
        }
    }
    fn checkpoint_scope(&self) -> &'static str {
        self.layout.runtime().checkpoint_scope()
    }
    fn correlates_snapshots(&self) -> bool {
        self.layout.runtime().correlates_snapshots()
    }
    fn execution_layout(&self) -> &'static str {
        self.layout.runtime().execution_layout()
    }
    fn reports_deployment(&self) -> bool {
        true
    }
    fn workers(&self) -> Vec<WorkerView> {
        self.layout.runtime().workers()
    }
    fn validate_execution(&self, p: &PhysicalPlan, c: &SessionConfig) -> Result<()> {
        if p.is_streaming_changes()
            && let Layout::Whole(pool) = &self.layout
            && !pool.endpoints.iter().any(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.sql_changes && e.durable_changes
            })
        {
            return Err(Error::unsupported(
                "durable SQL change tasks require Worker26 lifecycle capability",
            ));
        }
        if matches!(p.source, SourcePlan::Relational(_)) && !p.is_streaming_relational() {
            return Err(Error::unsupported(
                "durable Coordinator relational admission requires a versioned relational journal",
            ));
        }
        self.layout.runtime().validate_execution(p, c)
    }
    fn recovery_descriptor(&self, location: &str) -> Result<RecoveryDescriptor> {
        let d = self.layout.runtime().recovery_descriptor(location)?;
        self.validate_execution(&d.plan, &d.config)?;
        Ok(d)
    }
    fn execute(
        &self,
        _: &PhysicalPlan,
        _: &SessionConfig,
        _: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        Err(Error::validation(
            "durable runtime requires admitted execution context",
        ))
    }
    fn execute_with_context(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run(p, c, x, k, o)
    }
}
struct Observer<'a> {
    store: &'a Store,
    id: &'a str,
    layout: &'a Layout,
    inner: &'a mut dyn ExecutionObserver,
    reconcile: bool,
    point: Option<CheckpointInfo>,
}
impl ExecutionObserver for Observer<'_> {
    fn checkpoint_maintenance(&mut self, handle: std::sync::Arc<dyn CheckpointMaintenance>) {
        self.inner.checkpoint_maintenance(handle);
    }

    fn snapshot_progress(&mut self, a: &SnapshotAttempt) -> Result<()> {
        self.inner.snapshot_progress(a)
    }
    fn checkpoint_reported(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.inner.checkpoint_reported(p)
    }

    fn deployment_requested(&mut self, intent: &DeploymentIntent) -> Result<()> {
        self.layout.require(&intent.endpoint)?;
        self.store.intent(self.id, intent, self.reconcile)?;
        self.inner.deployment_requested(intent)
    }
    fn deployment(&mut self, p: &TaskPlacement) {
        self.store.cache_placement(self.id, p);
        self.inner.deployment(p)
    }
    fn task_deployed(&mut self, p: &TaskPlacement) {
        self.store.cache_placement(self.id, p);
        self.inner.task_deployed(p)
    }
    fn started(&mut self) {
        self.inner.started()
    }
    fn changes(&mut self, c: &[Change]) {
        self.inner.changes(c)
    }
    fn metrics(&mut self, m: &Metrics) {
        self.inner.metrics(m)
    }
    fn join_progress(&mut self, p: &JoinProgress) {
        self.inner.join_progress(p)
    }
    fn checkpoint(&mut self, p: &CheckpointInfo) {
        self.inner.checkpoint(p)
    }
    fn checkpoint_cleanup(&mut self, p: &CheckpointCleanup) {
        self.inner.checkpoint_cleanup(p)
    }
    fn snapshot_attempt(&mut self, p: &SnapshotAttempt) {
        self.inner.snapshot_attempt(p)
    }
    fn snapshot_started(&mut self, c: &SnapshotCommand) {
        self.inner.snapshot_started(c)
    }
    fn sort_progress(&mut self, p: &SortProgress) {
        self.inner.sort_progress(p)
    }
    fn shuffle_progress(&mut self, p: &ShuffleProgress) {
        self.inner.shuffle_progress(p)
    }
    fn batch_stage(&mut self, p: &BatchStageProgress) {
        self.inner.batch_stage(p)
    }
    fn exchange_metrics(&mut self, p: &ExchangeMetrics) {
        self.inner.exchange_metrics(p)
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.store.point(self.id, p)?;
        self.inner.checkpoint_decided(p)
    }
    fn checkpoint_external_ready(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.inner.checkpoint_external_ready(p)
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.store.point(self.id, p)?;
        self.store.ready(self.id)?;
        if let Some(restart) = self
            .store
            .get(self.id)
            .map(|j| j.restarts())
            .transpose()?
            .and_then(|mut r| r.pop())
        {
            self.inner.restart(&restart);
        }
        self.inner.checkpoint_committed(p)
    }
    fn restored(&mut self, r: &[Vec<Value>], m: &Metrics) {
        self.inner.restored(r, m)
    }
    fn recovery_ready(&mut self, r: &[Vec<Value>], m: &Metrics) -> Result<()> {
        self.store.ready(self.id)?;
        if let Some(point) = self.point.take() {
            self.inner.checkpoint_reported(&point)?;
        }
        self.inner.recovery_ready(r, m)
    }
}
