//! Lifecycle use cases. Scheduling and wall clock are injected ports.
use crate::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

pub trait BackgroundExecutor: Send + Sync {
    fn spawn(&self, task: Box<dyn FnOnce() + Send>);
}
pub trait Clock: Send + Sync {
    fn now_millis(&self) -> u64;
}
#[derive(Clone, Debug)]
pub enum StatementResult {
    Acknowledged(String),
    Data {
        schema: Schema,
        rows: Vec<Vec<Value>>,
    },
    /// Historical logical-only receipt, preserved when reading old journals.
    Explain(Box<PhysicalPlan>),
    ExecutionExplain(Box<ExplainedPlan>),
}
#[derive(Clone, Debug)]
pub struct Submission {
    pub id: String,
    pub job_ids: Vec<String>,
    pub results: Vec<StatementResult>,
    pub error: Option<Error>,
}
#[derive(Clone, Debug)]
pub struct OperationView {
    pub submission: Submission,
    pub state: OperationState,
    pub control: Option<ControlOperation>,
}
#[derive(Clone, Debug)]
pub struct JobView {
    pub durable_recovery: Option<DurableRecoveryStatus>,
    pub batch_recovery: Option<BatchRecoveryStatus>,
    pub stages: Vec<BatchStageProgress>,
    pub stage_failures: Vec<BatchStageProgress>,
    pub shuffle: Option<ShuffleProgress>,
    pub hash_shuffle: Option<HashShuffleProgress>,
    pub batch_fanout: Option<BatchFanoutView>,
    pub relational_graph: Option<RelBatchView>,
    pub sort: Option<SortProgress>,
    pub joins: Vec<JoinProgress>,
    pub restart_policy: RestartPolicy,
    pub restarts: Vec<RestartAttempt>,
    pub placements: Vec<TaskPlacement>,
    pub exchanges: Vec<ExchangeMetrics>,
    pub recovery_supported: bool,
    pub checkpoint_scope: &'static str,
    pub key_groups: Option<u16>,
    pub placement: Option<TaskPlacement>,
    pub id: String,
    pub state: JobState,
    pub plan: Arc<PhysicalPlan>,
    pub sql: String,
    pub config: SessionConfig,
    pub metrics: Metrics,
    pub created_at: u64,
    pub finished_at: Option<u64>,
    pub error: Option<Error>,
    pub rows: Vec<Vec<Value>>,
    pub output_files: Vec<String>,
    pub preview_truncated: bool,
    pub checkpoints: Vec<CheckpointInfo>,
    pub checkpoint_cleanup: Option<CheckpointCleanup>,
    pub checkpoint_retention: usize,
    pub snapshot_attempts: Vec<SnapshotAttempt>,
    pub restored_from: Option<String>,
}
struct Job {
    maintenance: Mutex<Option<Arc<dyn CheckpointMaintenance>>>,
    control_journal: Option<Arc<dyn ControlJournal>>,
    control_records: Mutex<Vec<ControlRecord>>,
    control_failure: Mutex<Option<Error>>,
    recovered_controls: AtomicBool,
    strict_correlation: bool,
    record: Mutex<JobView>,
    cancel: AtomicBool,
    commands: Mutex<Commands>,
    clock: Arc<dyn Clock>,
    context: ExecutionContext,
}
type ControlRecord = Arc<Mutex<ControlOperation>>;
/// Preserve the historical restore identity when no rescale is requested.
/// A changed parallelism is a different control payload, even for one location.
pub fn restore_payload(location: &str, parallelism: Option<u16>) -> String {
    match parallelism {
        None => location.to_owned(),
        Some(p) => format!("restore-parallelism:{p}\0{location}"),
    }
}
/// Validate the canonical restore identity when replaying a durable admission.
pub fn restore_payload_parallelism(location: &str, payload: &str) -> Result<Option<u16>> {
    if payload == location {
        return Ok(None);
    }
    let p = payload
        .strip_prefix("restore-parallelism:")
        .and_then(|s| s.split_once('\0'))
        .and_then(|(p, _)| p.parse::<u16>().ok())
        .filter(|p| *p > 0)
        .ok_or_else(|| Error::validation("invalid restore payload"))?;
    if restore_payload(location, Some(p)) != payload {
        return Err(Error::validation(
            "restore payload location or parallelism changed",
        ));
    }
    Ok(Some(p))
}
struct PendingSnapshot {
    operation: ControlRecord,
    claimed: bool,
    runtime_started: bool,
}
#[derive(Default)]
struct Commands {
    snapshot: Option<PendingSnapshot>,
    cancel: Option<ControlRecord>,
    restore: Option<ControlRecord>,
}
fn kind_snapshot(kind: OperationKind) -> Option<SnapshotKind> {
    match kind {
        OperationKind::Checkpoint => Some(SnapshotKind::Checkpoint),
        OperationKind::Savepoint => Some(SnapshotKind::Savepoint),
        OperationKind::Stop => Some(SnapshotKind::Stop),
        _ => None,
    }
}
fn checked_key(key: Option<&str>) -> Result<()> {
    if key.is_some_and(|key| {
        key.is_empty() || key.len() > 200 || !key.bytes().all(|b| (33..=126).contains(&b))
    }) {
        return Err(Error::validation(
            "Idempotency-Key must contain 1..200 visible ASCII characters",
        ));
    }
    Ok(())
}
fn replay(
    r: &Registry,
    scope: &str,
    key: Option<&str>,
    payload: &str,
) -> Result<Option<ControlOperation>> {
    if let Some(key) = key
        && let Some((previous, id)) = r.control_keys.get(&(scope.into(), key.into()))
    {
        if previous != payload {
            return Err(Error::new(
                ErrorCode::Conflict,
                "idempotency key reused with a different control request",
            ));
        }
        return Ok(Some(
            r.controls
                .get(id)
                .expect("registered operation")
                .lock()
                .unwrap()
                .clone(),
        ));
    }
    Ok(None)
}
fn admission_capacity(r: &Registry, key: Option<&str>) -> Result<()> {
    if r.operations.len() + r.controls.len() >= 4096
        || key.is_some() && r.control_keys.len() >= 8192
    {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "control registry capacity reached",
        ));
    }
    Ok(())
}
fn register_control(
    r: &mut Registry,
    record: ControlRecord,
    scope: &str,
    key: Option<&str>,
    payload: &str,
    instance: &str,
) {
    let id = record.lock().unwrap().id.clone();
    r.controls.insert(id.clone(), record);
    r.control_origins
        .entry(id.clone())
        .or_insert_with(|| instance.into());
    if let Some(key) = key {
        r.key_origins
            .insert((scope.into(), key.into()), instance.into());
        r.control_keys
            .insert((scope.into(), key.into()), (payload.into(), id));
    }
}
fn finish_controls(job: &Job) {
    let _ = job.reconcile_controls(None, false);
    let view = job.record.lock().unwrap();
    let mut commands = job.commands.lock().unwrap();
    let now = job.clock.now_millis();
    if let Some(record) = commands.cancel.take() {
        let mut op = record.lock().unwrap();
        let (state, outcome) = if view.state == JobState::Cancelled {
            (OperationState::Succeeded, ControlOutcome::Cancelled)
        } else if view.state == JobState::Failed {
            (OperationState::Failed, ControlOutcome::Failed)
        } else {
            (OperationState::Superseded, ControlOutcome::Superseded)
        };
        op.finish(state, outcome, now, view.state, view.error.clone());
    }
    if let Some(record) = commands.restore.take() {
        let mut op = record.lock().unwrap();
        op.finish(
            if view.state == JobState::Cancelled {
                OperationState::Cancelled
            } else {
                OperationState::Failed
            },
            ControlOutcome::Failed,
            now,
            view.state,
            view.error.clone().or_else(|| {
                Some(Error::new(
                    if view.state == JobState::Cancelled {
                        ErrorCode::Cancelled
                    } else {
                        ErrorCode::Internal
                    },
                    "restore ended before recovery was ready",
                ))
            }),
        );
    }
    if let Some(pending) = commands.snapshot.take() {
        let mut op = pending.operation.lock().unwrap();
        if op.snapshot.is_some() && view.state == JobState::Stopped {
            op.finish(
                OperationState::Succeeded,
                ControlOutcome::Stopped,
                now,
                view.state,
                None,
            );
        } else if op.attempt.as_ref().is_some_and(|a| {
            matches!(
                a.phase,
                SnapshotAttemptPhase::CommitDecided | SnapshotAttemptPhase::RecoveryRequired
            )
        }) && op.snapshot.is_none()
        {
            op.finish(
                OperationState::RecoveryRequired,
                ControlOutcome::RecoveryRequired,
                now,
                view.state,
                view.error.clone(),
            );
        } else if view.state == JobState::Failed {
            op.finish(
                OperationState::Failed,
                ControlOutcome::Failed,
                now,
                view.state,
                view.error.clone(),
            );
        } else {
            let state = if view.state == JobState::Cancelled {
                OperationState::Cancelled
            } else {
                OperationState::Superseded
            };
            op.finish(
                state,
                ControlOutcome::Superseded,
                now,
                view.state,
                Some(Error::new(
                    ErrorCode::Conflict,
                    "job finished before the requested snapshot completed",
                )),
            );
        }
    }
    drop(commands);
    drop(view);
    let _ = job.persist_controls();
}
impl Job {
    fn persist_controls(&self) -> Result<()> {
        let Some(journal) = &self.control_journal else {
            return Ok(());
        };
        let records = self.control_records.lock().unwrap().clone();
        for record in records {
            // Serialize publication with mutation of this record: another caller
            // must not publish revision N+1 before this caller publishes N.
            let op = record.lock().unwrap();
            if let Err(error) = journal.save(&op) {
                *self.control_failure.lock().unwrap() = Some(error.clone());
                return Err(error);
            }
        }
        Ok(())
    }
    fn reconcile_controls(&self, latest: Option<&CheckpointInfo>, ready: bool) -> Result<()> {
        if !self.recovered_controls.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(journal) = &self.control_journal else {
            return Ok(());
        };
        let state = self.record.lock().unwrap().state;
        let mut commands = self.commands.lock().unwrap();
        let mut release = false;
        if let Some(pending) = commands.snapshot.as_mut() {
            let mut op = pending.operation.lock().unwrap();
            if !op.state.terminal() && op.kind != OperationKind::Stop {
                let point = op
                    .snapshot_id
                    .map(|id| journal.checkpoint(&op.job_id, id))
                    .transpose();
                match point {
                    Ok(Some(Some(point))) if ready && latest.is_some_and(|last|last.id>=point.id) && kind_snapshot(op.kind)==Some(point.kind)=> {
                        op.snapshot=Some(point.clone());
                        if let Some(attempt)=&mut op.attempt {attempt.phase=SnapshotAttemptPhase::Completed;attempt.finished_at=Some(self.clock.now_millis());}
                        op.finish(OperationState::Succeeded,ControlOutcome::SnapshotCreated,self.clock.now_millis(),state,None);
                    }
                    Ok(Some(None)) if ready && latest.is_some_and(|p|op.snapshot_id.is_some_and(|id|id>p.id))=> {
                        op.finish(OperationState::Failed,ControlOutcome::Failed,self.clock.now_millis(),state,Some(Error::new(ErrorCode::Io,"previous snapshot did not reach a durable decision before Coordinator loss")));
                    }
                    _=>op.finish(OperationState::RecoveryRequired,ControlOutcome::RecoveryRequired,self.clock.now_millis(),state,Some(Error::new(ErrorCode::Io,"Coordinator lost before the original snapshot result could be proven; the request was not reissued"))),
                }
                release = true;
            } else if op.kind == OperationKind::Stop
                && !ready
                && !op.state.terminal()
                && let Some(id) = op.snapshot_id
                && journal.checkpoint(&op.job_id, id).ok().flatten().is_some()
                && let Some(attempt) = &mut op.attempt
            {
                attempt.phase = SnapshotAttemptPhase::CommitDecided;
            }
        }
        if release {
            commands.snapshot = None;
        }
        drop(commands);
        if ready {
            self.recovered_controls.store(false, Ordering::Release);
        }
        self.persist_controls()
    }
}
impl ExecutionControl for Job {
    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Acquire) || self.control_failure.lock().unwrap().is_some()
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        self.snapshot_command().map(|command| command.kind)
    }
    fn snapshot_command(&self) -> Option<SnapshotCommand> {
        let mut commands = self.commands.lock().unwrap();
        let pending = commands.snapshot.as_mut()?;
        if pending.claimed {
            return None;
        }
        pending.claimed = true;
        let mut operation = pending.operation.lock().unwrap();
        operation.begin(self.clock.now_millis());
        let command = kind_snapshot(operation.kind).map(|kind| SnapshotCommand {
            kind,
            correlation_id: Some(operation.id.clone()),
        });
        drop(operation);
        drop(commands);
        if self.persist_controls().is_err() {
            return None;
        }
        command
    }
}
struct Observer(Arc<Job>, Arc<Mutex<Registry>>);
fn execute_restarting(
    job: &Arc<Job>,
    registry: &Arc<Mutex<Registry>>,
    runtime: &dyn ExecutionRuntime,
    plan: &PhysicalPlan,
    config: &SessionConfig,
    timer: Option<&dyn RestartTimer>,
) -> Result<ExecutionResult> {
    let mut context = job.context.clone();
    loop {
        let error = match runtime.execute_with_context(
            plan,
            config,
            &context,
            job.as_ref(),
            &mut Observer(job.clone(), registry.clone()),
        ) {
            Ok(result) => return Ok(result),
            Err(error) => error,
        };
        let delay;
        {
            // Same lock order as control admission, so Cancel/Stop wins atomically.
            let mut view = job.record.lock().unwrap();
            let mut commands = job.commands.lock().unwrap();
            let stopping = commands.snapshot.as_ref().is_some_and(|pending| {
                pending.operation.lock().unwrap().kind == OperationKind::Stop
            });
            if error.code != ErrorCode::Io
                || job.cancelled()
                || stopping
                || plan.mode != ExecutionMode::Streaming
                || view.restarts.len() >= view.restart_policy.attempts as usize
                || timer.is_none()
            {
                return Err(error);
            }
            if let Some(restart) = view.restarts.last_mut() {
                restart.phase = "failed";
            }
            let restart = RestartAttempt {
                number: view.restarts.len() as u16 + 1,
                phase: "waiting",
                scheduled_at: job.clock.now_millis(),
                started_at: None,
                ready_at: None,
                restore_from: None,
                failure: error.clone(),
                previous_placements: view.placements.clone(),
            };
            runtime.restart_scheduled(&job.context, &restart)?;
            view.state = view.state.transition(JobState::Recovering)?;
            // An accepted old command is never silently executed on a new Attempt.
            if let Some(pending) = commands.snapshot.take() {
                let mut op = pending.operation.lock().unwrap();
                if !op.state.terminal() {
                    let decided = op.attempt.as_ref().is_some_and(|a| {
                        matches!(
                            a.phase,
                            SnapshotAttemptPhase::CommitDecided
                                | SnapshotAttemptPhase::RecoveryRequired
                        )
                    });
                    op.finish(
                        if decided {
                            OperationState::RecoveryRequired
                        } else {
                            OperationState::Failed
                        },
                        if decided {
                            ControlOutcome::RecoveryRequired
                        } else {
                            ControlOutcome::Failed
                        },
                        job.clock.now_millis(),
                        view.state,
                        Some(error.clone()),
                    );
                }
            }
            view.placements.clear();
            view.placement = None;
            view.exchanges.clear();
            view.restarts.push(restart);
            delay = view.restart_policy.delay_ms;
        }
        job.persist_controls()?;
        if !timer.expect("restart timer").wait(delay, job.as_ref()) || job.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "cancelled during restart delay",
            ));
        }
        let location = runtime.restart_position(&context, job.as_ref())?;
        if let Some(location) = &location {
            Observer(job.clone(), registry.clone()).latest_decision(location);
        }
        context.restore_from = location.clone();
        {
            let mut view = job.record.lock().unwrap();
            if job.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "cancelled before restart deployment",
                ));
            }
            let restart = view.restarts.last_mut().expect("scheduled restart");
            restart.phase = "restoring";
            restart.started_at = Some(job.clock.now_millis());
            restart.restore_from = location.clone();
            view.restored_from = location;
            view.state = view.state.transition(JobState::Deploying)?;
            if !runtime.reports_deployment() {
                view.state = view.state.transition(JobState::Running)?;
            }
        }
    }
}
impl Observer {
    fn latest_decision(&self, location: &str) {
        let parent = std::path::Path::new(location).parent();
        let jobs: Vec<_> = self.1.lock().unwrap().jobs.values().cloned().collect();
        for job in jobs {
            let mut view = job.record.lock().unwrap();
            for point in &mut view.checkpoints {
                if std::path::Path::new(&point.location).parent() == parent {
                    point.is_latest = point.location == location;
                }
            }
        }
    }
}
impl ExecutionObserver for Observer {
    fn checkpoint_maintenance(&mut self, handle: Arc<dyn CheckpointMaintenance>) {
        *self.0.maintenance.lock().unwrap() = Some(handle);
    }
    fn relational_batch(&mut self, p: &RelBatchView) {
        self.0.record.lock().unwrap().relational_graph = Some(p.clone());
    }
    fn batch_fanout(&mut self, p: &BatchFanoutView) {
        let mut view = self.0.record.lock().unwrap();
        if let Some(stage) = view.stages.iter_mut().find(|s| s.stage == 1) {
            stage.rows = p.tasks.iter().map(|t| t.input_rows).sum();
            stage.bytes = p.tasks.iter().map(|t| t.bytes).sum();
            stage.phase = if p.tasks.iter().all(|t| t.phase == "completed") {
                "completed"
            } else {
                "running"
            }
            .into();
        }
        view.batch_fanout = Some(p.clone());
    }
    fn hash_shuffle_progress(&mut self, p: &HashShuffleProgress) {
        self.0.record.lock().unwrap().hash_shuffle = Some(p.clone());
    }
    fn snapshot_progress(&mut self, attempt: &SnapshotAttempt) -> Result<()> {
        self.snapshot_attempt(attempt);
        self.0.persist_controls()
    }
    fn checkpoint_reported(&mut self, point: &CheckpointInfo) -> Result<()> {
        if point.kind == SnapshotKind::Stop
            && self.0.recovered_controls.load(Ordering::Acquire)
            && let Some(journal) = &self.0.control_journal
            && let Some(pending) = self.0.commands.lock().unwrap().snapshot.as_ref()
        {
            let mut op = pending.operation.lock().unwrap();
            if op.kind == OperationKind::Stop
                && op.snapshot_id.is_none()
                && journal.owns_stop_snapshot(&op.job_id, &op.id, point.id)?
            {
                op.snapshot_id = Some(point.id);
                op.changed();
            }
        }
        self.checkpoint(point);
        self.0.persist_controls()
    }
    fn checkpoint_decided(&mut self, _: &CheckpointInfo) -> Result<()> {
        self.0.persist_controls()
    }
    fn checkpoint_committed(&mut self, point: &CheckpointInfo) -> Result<()> {
        if point.kind == SnapshotKind::Checkpoint && point.source_offset == 0 {
            self.0.reconcile_controls(Some(point), true)?;
        }
        self.0.persist_controls()
    }
    fn recovery_ready(&mut self, rows: &[Vec<Value>], metrics: &Metrics) -> Result<()> {
        let latest = self
            .0
            .record
            .lock()
            .unwrap()
            .checkpoints
            .iter()
            .max_by_key(|p| p.id)
            .cloned();
        self.0.reconcile_controls(latest.as_ref(), true)?;
        self.restored(rows, metrics);
        self.0.persist_controls()
    }

    fn attempt_reset(&mut self) {
        let mut view = self.0.record.lock().unwrap();
        view.placements.clear();
        view.placement = None;
        view.exchanges.clear();
        view.rows.clear();
        view.metrics = Metrics::default();
        view.preview_truncated = false;
        view.sort = None;
        view.joins.clear();
    }

    fn restart(&mut self, restart: &RestartAttempt) {
        let mut view = self.0.record.lock().unwrap();
        if let Some(old) = view
            .restarts
            .iter_mut()
            .find(|r| r.number == restart.number)
        {
            *old = restart.clone();
        } else {
            view.restarts.push(restart.clone());
            view.placements.clear();
            view.placement = None;
            view.exchanges.clear();
        }
        if let Some(location) = &restart.restore_from {
            view.restored_from = Some(location.clone());
        }
    }
    fn batch_stage(&mut self, stage: &BatchStageProgress) {
        let mut view = self.0.record.lock().unwrap();
        if stage.phase == "deploying" {
            let role = if stage.stage == 0 {
                TaskRole::Source
            } else {
                TaskRole::Compute
            };
            view.placements.retain(|p| p.role != role);
            view.rows.clear();
            view.metrics = Metrics::default();
            view.preview_truncated = false;
            if stage.stage == 1 {
                view.sort = None;
                view.joins.clear();
            } else if stage.stage == 0 {
                view.hash_shuffle = None;
                view.shuffle = None;
            }
        }
        view.stages.retain(|s| s.stage != stage.stage);
        view.stages.push(stage.clone());
        if stage.phase == "failed" && stage.error.is_some() {
            if view.stage_failures.len() == 100 {
                view.stage_failures.remove(0);
            }
            view.stage_failures.push(stage.clone());
        }
    }
    fn shuffle_progress(&mut self, progress: &ShuffleProgress) {
        self.0.record.lock().unwrap().shuffle = Some(progress.clone());
    }
    fn join_progress(&mut self, progress: &JoinProgress) {
        let mut view = self.0.record.lock().unwrap();
        if let Some(old) = view.joins.iter_mut().find(|p| p.path == progress.path) {
            *old = progress.clone();
        } else {
            view.joins.push(progress.clone());
        }
    }
    fn sort_progress(&mut self, progress: &SortProgress) {
        self.0.record.lock().unwrap().sort = Some(progress.clone());
    }
    fn snapshot_started(&mut self, command: &SnapshotCommand) {
        if let Some(pending) = self.0.commands.lock().unwrap().snapshot.as_mut()
            && pending.claimed
            && command.correlation_id.as_deref()
                == Some(pending.operation.lock().unwrap().id.as_str())
        {
            pending.runtime_started = true;
        }
    }
    fn task_deployed(&mut self, placement: &TaskPlacement) {
        let mut view = self.0.record.lock().unwrap();
        view.placements
            .retain(|p| p.attempt_id != placement.attempt_id);
        view.placements.push(placement.clone());
    }
    fn exchange_metrics(&mut self, metrics: &ExchangeMetrics) {
        let mut view = self.0.record.lock().unwrap();
        view.exchanges.retain(|m| m.edge_id != metrics.edge_id);
        view.exchanges.push(metrics.clone());
    }
    fn deployment(&mut self, placement: &TaskPlacement) {
        self.task_deployed(placement);
        self.0.record.lock().unwrap().placement = Some(placement.clone());
        self.started();
    }
    fn started(&mut self) {
        let mut view = self.0.record.lock().unwrap();
        if view.state == JobState::Deploying {
            view.state = view
                .state
                .transition(JobState::Running)
                .expect("deployed job");
        }
    }
    fn changes(&mut self, changes: &[Change]) {
        let mut view = self.0.record.lock().unwrap();
        for change in changes {
            match change.op {
                RowOp::Insert | RowOp::UpdateAfter => {
                    if view.rows.len() < 1000 {
                        view.rows.push(change.row.clone());
                    } else {
                        view.preview_truncated = true;
                    }
                }
                RowOp::UpdateBefore | RowOp::Delete => {
                    if let Some(i) = view
                        .rows
                        .iter()
                        .position(|r| same_row_payload(r, &change.row))
                        .or_else(|| view.rows.iter().position(|r| r == &change.row))
                    {
                        view.rows.remove(i);
                    }
                }
            }
        }
    }
    fn metrics(&mut self, metrics: &Metrics) {
        self.0.record.lock().unwrap().metrics = metrics.clone();
    }
    fn checkpoint(&mut self, info: &CheckpointInfo) {
        self.latest_decision(&info.location);
        let mut view = self.0.record.lock().unwrap();
        if let Some(existing) = view
            .checkpoints
            .iter_mut()
            .find(|p| p.location == info.location)
        {
            *existing = info.clone();
        } else {
            view.checkpoints.push(info.clone());
        }
        drop(view);
        let mut commands = self.0.commands.lock().unwrap();
        let mut completed = false;
        if let Some(pending) = &commands.snapshot
            && pending.claimed
            && pending.runtime_started
        {
            let mut op = pending.operation.lock().unwrap();
            if op.snapshot_id == Some(info.id) {
                op.snapshot = Some(info.clone());
                op.changed();
                if let Some(attempt) = &mut op.attempt {
                    attempt.phase = SnapshotAttemptPhase::Completed;
                    attempt.finished_at = Some(self.0.clock.now_millis());
                }
                if op.kind != OperationKind::Stop {
                    op.finish(
                        OperationState::Succeeded,
                        ControlOutcome::SnapshotCreated,
                        self.0.clock.now_millis(),
                        JobState::Running,
                        None,
                    );
                    completed = true;
                }
            }
        }
        if completed {
            commands.snapshot = None;
        }
    }
    fn checkpoint_cleanup(&mut self, cleanup: &CheckpointCleanup) {
        if !cleanup.removed_locations.is_empty() {
            let jobs: Vec<_> = self.1.lock().unwrap().jobs.values().cloned().collect();
            for job in jobs {
                job.record
                    .lock()
                    .unwrap()
                    .checkpoints
                    .retain(|point| !cleanup.removed_locations.contains(&point.location));
            }
        }
        let mut view = self.0.record.lock().unwrap();

        let total = view.checkpoint_cleanup.get_or_insert_with(Default::default);
        total.unlinked_bytes = total.unlinked_bytes.saturating_add(cleanup.unlinked_bytes);
        total.unlinked_files = total.unlinked_files.saturating_add(cleanup.unlinked_files);
        total.error = cleanup.error.clone();
    }
    fn snapshot_attempt(&mut self, attempt: &SnapshotAttempt) {
        if matches!(
            attempt.phase,
            SnapshotAttemptPhase::CommitDecided | SnapshotAttemptPhase::RecoveryRequired
        ) && let Some(location) = &attempt.location
        {
            self.latest_decision(location);
        }
        let mut view = self.0.record.lock().unwrap();
        if let Some(previous) = view
            .snapshot_attempts
            .iter_mut()
            .find(|a| a.id == attempt.id)
        {
            *previous = attempt.clone();
        } else {
            if view.snapshot_attempts.len() == 100 {
                view.snapshot_attempts.remove(0);
            }
            view.snapshot_attempts.push(attempt.clone());
        }
        drop(view);
        let commands = self.0.commands.lock().unwrap();
        if let Some(pending) = &commands.snapshot
            && pending.claimed
            && pending.runtime_started
        {
            let mut op = pending.operation.lock().unwrap();
            if kind_snapshot(op.kind) == Some(attempt.kind)
                && (op.snapshot_id.is_none() || op.snapshot_id == Some(attempt.id))
            {
                op.snapshot_id = Some(attempt.id);
                op.attempt = Some(attempt.clone());
                op.changed();
                match attempt.phase {
                    SnapshotAttemptPhase::Failed => op.finish(
                        OperationState::Failed,
                        ControlOutcome::Failed,
                        self.0.clock.now_millis(),
                        JobState::Running,
                        attempt.error.clone(),
                    ),
                    SnapshotAttemptPhase::RecoveryRequired => op.finish(
                        OperationState::RecoveryRequired,
                        ControlOutcome::RecoveryRequired,
                        self.0.clock.now_millis(),
                        JobState::Running,
                        attempt.error.clone(),
                    ),
                    _ => {}
                }
            }
        }
    }
    fn restored(&mut self, rows: &[Vec<Value>], metrics: &Metrics) {
        let mut view = self.0.record.lock().unwrap();
        view.rows = rows.iter().take(1000).cloned().collect();
        view.metrics = metrics.clone();
        if let Some(restart) = view.restarts.last_mut() {
            restart.phase = "running";
            restart.ready_at = Some(self.0.clock.now_millis());
        }
        drop(view);
        if let Some(op) = self.0.commands.lock().unwrap().restore.take() {
            op.lock().unwrap().finish(
                OperationState::Succeeded,
                ControlOutcome::Restored,
                self.0.clock.now_millis(),
                JobState::Running,
                None,
            );
        }
    }
}
#[derive(Default)]
struct Registry {
    sessions: BTreeMap<String, Session>,
    session_leases: BTreeMap<String, SqlSessionLease>,
    closed_sessions: BTreeMap<String, ClosedSqlSession>,
    receipt_sessions: BTreeSet<String>,
    jobs: BTreeMap<String, Arc<Job>>,
    operations: BTreeMap<String, Submission>,
    idempotency: BTreeMap<String, (String, Submission)>,
    sql_key_origins: BTreeMap<String, String>,
    sql_origins: BTreeMap<String, String>,
    controls: BTreeMap<String, Arc<Mutex<ControlOperation>>>,
    control_keys: BTreeMap<(String, String), (String, String)>,
    key_origins: BTreeMap<(String, String), String>,
    control_origins: BTreeMap<String, String>,
}
struct DisposalPermit(Arc<AtomicUsize>);
impl Drop for DisposalPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
pub struct JobService {
    disposals_inflight: Arc<AtomicUsize>,
    sql_session_idle_timeout_ms: Option<u64>,
    sql_journal: Option<Arc<dyn SqlJournal>>,
    control_journal: Option<Arc<dyn ControlJournal>>,
    registry: Arc<Mutex<Registry>>,
    frontend: Arc<dyn SqlFrontend>,
    runtime: Arc<dyn ExecutionRuntime>,
    background: Arc<dyn BackgroundExecutor>,
    clock: Arc<dyn Clock>,
    sequence: AtomicU64,
    checkpoint_root: Option<String>,
    retention: CheckpointRetention,
    instance_id: String,
    restart_policy: RestartPolicy,
    restart_timer: Option<Arc<dyn RestartTimer>>,
}
impl JobService {
    pub fn new(
        frontend: Arc<dyn SqlFrontend>,
        runtime: Arc<dyn ExecutionRuntime>,
        background: Arc<dyn BackgroundExecutor>,
        clock: Arc<dyn Clock>,
        instance_id: String,
    ) -> Self {
        Self {
            disposals_inflight: Arc::new(AtomicUsize::new(0)),
            sql_session_idle_timeout_ms: None,
            sql_journal: runtime.sql_journal(),
            control_journal: runtime.control_journal(),
            registry: Arc::new(Mutex::new(Registry::default())),
            frontend,
            runtime,
            background,
            clock,
            sequence: AtomicU64::new(1),
            checkpoint_root: None,
            retention: CheckpointRetention::default(),
            instance_id,
            restart_policy: RestartPolicy::default(),
            restart_timer: None,
        }
    }
    pub fn with_checkpoint_root(mut self, root: String) -> Self {
        self.checkpoint_root = Some(root);
        self
    }
    pub fn with_sql_session_idle_timeout(mut self, timeout: Option<u64>) -> Result<Self> {
        if timeout == Some(0) {
            return Err(Error::validation(
                "SQL session idle timeout must be positive",
            ));
        }
        self.sql_session_idle_timeout_ms = timeout;
        Ok(self)
    }
    fn close_sessions_locked(&self, r: &mut Registry, close: Vec<ClosedSqlSession>) -> Result<()> {
        if close.is_empty() {
            return Ok(());
        }
        let mut retained = r.closed_sessions.clone();
        for closed in &close {
            closed.validate()?;
            retained.insert(closed.id.clone(), closed.clone());
        }
        let mut forget = vec![];
        while retained.len() > 4096 {
            let id = retained
                .values()
                .filter(|c| !r.receipt_sessions.contains(&c.id))
                .min_by_key(|c| (c.closed_at, &c.id))
                .map(|c| c.id.clone())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ResourceExhausted,
                        "SQL session closure capacity reached",
                    )
                })?;
            retained.remove(&id);
            forget.push(id);
        }
        if let Some(journal) = &self.sql_journal {
            journal.close_sessions(&SqlSessionClosure {
                close: close.clone(),
                forget,
            })?;
        }
        for closed in &close {
            r.sessions.remove(&closed.id);
            r.session_leases.remove(&closed.id);
        }
        r.closed_sessions = retained;
        Ok(())
    }
    fn expire_sessions_locked(&self, r: &mut Registry) -> Result<usize> {
        let now = self.clock.now_millis();
        let close: Vec<_> = r
            .session_leases
            .iter()
            .filter(|(_, lease)| lease.expired(now))
            .map(|(id, lease)| ClosedSqlSession {
                id: id.clone(),
                lease: lease.clone(),
                closed_at: now,
                reason: SqlSessionCloseReason::IdleTimeout,
            })
            .collect();
        let count = close.len();
        self.close_sessions_locked(r, close)?;
        Ok(count)
    }
    pub fn expire_sql_sessions(&self) -> Result<usize> {
        self.expire_sessions_locked(&mut self.registry.lock().unwrap())
    }
    pub fn sql_session_counts(&self) -> (usize, usize) {
        let r = self.registry.lock().unwrap();
        (r.sessions.len(), r.closed_sessions.len())
    }
    pub fn sql_session_view(&self, id: &str) -> Result<SqlSessionView> {
        let mut r = self.registry.lock().unwrap();
        self.expire_sessions_locked(&mut r)?;
        if let Some(session) = r.sessions.get(id) {
            return Ok(SqlSessionView {
                id: id.into(),
                lease: r.session_leases[id].clone(),
                session: Some(session.clone()),
                closed: None,
            });
        }
        let closed = r
            .closed_sessions
            .get(id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown SQL session"))?;
        Ok(SqlSessionView {
            id: id.into(),
            lease: closed.lease.clone(),
            session: None,
            closed: Some(closed),
        })
    }
    pub fn close_sql_session(&self, id: &str, instance: Option<&str>) -> Result<ClosedSqlSession> {
        let mut r = self.registry.lock().unwrap();
        self.expire_sessions_locked(&mut r)?;
        if let Some(closed) = r.closed_sessions.get(id) {
            return Ok(closed.clone());
        }
        if instance.is_some_and(|i| i != self.instance_id) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "SQL session close targets another service instance",
            ));
        }
        let lease = r
            .session_leases
            .get(id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown SQL session"))?;
        let closed = ClosedSqlSession {
            id: id.into(),
            closed_at: self.clock.now_millis().max(lease.last_activity_at),
            lease,
            reason: SqlSessionCloseReason::Manual,
        };
        self.close_sessions_locked(&mut r, vec![closed.clone()])?;
        Ok(closed)
    }
    pub fn with_restart_policy(
        mut self,
        policy: RestartPolicy,
        timer: Arc<dyn RestartTimer>,
    ) -> Result<Self> {
        if policy.attempts > 100 || policy.delay_ms > 600_000 {
            return Err(Error::validation(
                "restart policy requires at most 100 attempts and 600000 ms delay",
            ));
        }
        if policy.attempts > 0
            && (!self.recovery_enabled() || !self.runtime.supports_automatic_restart())
        {
            return Err(Error::unsupported(
                "automatic restart requires a durable runtime with correlated recovery",
            ));
        }
        self.restart_policy = policy;
        self.restart_timer = Some(timer);
        Ok(self)
    }
    pub fn restart_policy(&self) -> RestartPolicy {
        self.restart_policy
    }
    pub fn recovery_enabled(&self) -> bool {
        self.checkpoint_root.is_some() && self.runtime.supports_snapshots()
    }
    pub fn restore_enabled(&self) -> bool {
        self.checkpoint_root.is_some() && self.runtime.supports_restore()
    }
    fn plan_checkpoint_scope(&self, plan: &PhysicalPlan) -> &'static str {
        if plan.is_streaming_changes() {
            if self.runtime.execution_layout() == "keyed_stages" {
                "keyed_stage_aligned"
            } else if self.runtime.execution_layout() == "change_stages" {
                "multi_stage_change_aligned"
            } else if self.runtime.execution_layout() == "source_compute" {
                "multi_source_change_aligned"
            } else {
                "sql_change_task"
            }
        } else if plan.is_streaming_relational() {
            if self.runtime.execution_layout() == "source_compute" {
                "multi_source_aligned"
            } else {
                "streaming_input_vector"
            }
        } else if matches!(plan.source, SourcePlan::Relational(_)) {
            "relational_batch_final"
        } else {
            self.checkpoint_scope()
        }
    }
    pub fn checkpoint_scope(&self) -> &'static str {
        if self.restore_enabled() {
            self.runtime.checkpoint_scope()
        } else {
            "terminal_commit_only"
        }
    }
    pub fn execution_layout(&self) -> &'static str {
        self.runtime.execution_layout()
    }
    pub fn state_key_groups(&self) -> Option<u16> {
        self.runtime.state_key_groups()
    }
    pub fn fences_admission(&self) -> bool {
        self.runtime.fences_admission()
    }
    pub fn with_checkpoint_retention(mut self, retention: CheckpointRetention) -> Self {
        self.retention = retention;
        self
    }
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }
    pub fn workers(&self) -> Vec<WorkerView> {
        self.runtime.workers()
    }
    pub fn durable_jobs(&self) -> bool {
        self.runtime.durable_jobs()
    }
    pub fn external_workers(&self) -> bool {
        self.runtime.reports_deployment()
    }
    fn id(&self, prefix: &str) -> String {
        format!(
            "{prefix}-{}-{:x}",
            self.instance_id,
            self.sequence.fetch_add(1, Ordering::Relaxed)
        )
    }
    pub fn create_session(&self) -> Result<String> {
        let mut r = self.registry.lock().unwrap();
        self.expire_sessions_locked(&mut r)?;
        if r.sessions.len() >= 512 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "session limit reached",
            ));
        }
        let id = self.id("session");
        let mut lease = SqlSessionLease::unlimited(self.clock.now_millis());
        lease.idle_timeout_ms = self.sql_session_idle_timeout_ms;
        let session = match &self.sql_journal {
            Some(journal) => journal.create_session(&id, &Session::default(), &lease)?,
            None => Session::default(),
        };
        r.sessions.insert(id.clone(), session);
        r.session_leases.insert(id.clone(), lease);
        Ok(id)
    }
    pub fn session(&self, id: &str) -> Result<Session> {
        self.sql_session_view(id)?
            .session
            .ok_or_else(|| Error::new(ErrorCode::Conflict, "SQL session is closed"))
    }
    pub fn submit(&self, session_id: &str, sql: &str, key: Option<&str>) -> Result<Submission> {
        checked_key(key)?;
        if let Some(key) = key {
            let r = self.registry.lock().unwrap();
            if let Some((previous, receipt)) = r.idempotency.get(&format!("{session_id}:{key}")) {
                if previous != sql {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "idempotency key reused with different SQL",
                    ));
                }
                return Ok(receipt.clone());
            }
        }
        let parsed = self.frontend.parse(sql)?;
        let mut r = self.registry.lock().unwrap();
        self.expire_sessions_locked(&mut r)?;
        let scoped_key = key.map(|k| format!("{session_id}:{k}"));
        if let Some(key) = &scoped_key
            && let Some((body, submission)) = r.idempotency.get(key)
        {
            if body != sql {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "idempotency key reused with different SQL",
                ));
            }
            return Ok(submission.clone());
        }
        if r.jobs.len() >= 1024 || r.operations.len() + r.controls.len() >= 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "local registry capacity reached",
            ));
        }
        let mut submission = Submission {
            id: self.id("operation"),
            job_ids: vec![],
            results: vec![],
            error: None,
        };
        let mut pending = vec![];
        let mut session = r.sessions.get(session_id).cloned().ok_or_else(|| {
            Error::new(
                if r.closed_sessions.contains_key(session_id) {
                    ErrorCode::Conflict
                } else {
                    ErrorCode::NotFound
                },
                "SQL session is closed or unknown",
            )
        })?;
        for statement in parsed {
            match session.prepare(statement) {
                Ok(Prepared::Acknowledged(message)) => submission
                    .results
                    .push(StatementResult::Acknowledged(message)),
                Ok(Prepared::Data { schema, rows }) => submission
                    .results
                    .push(StatementResult::Data { schema, rows }),
                Ok(Prepared::Explain(plan)) => match self.explain_plan(plan, &session.config) {
                    Ok(explained) => submission
                        .results
                        .push(StatementResult::ExecutionExplain(Box::new(explained))),
                    Err(error) => {
                        submission.error = Some(error);
                        break;
                    }
                },
                Ok(Prepared::Plan(plan)) => {
                    if r.jobs.len() + pending.len() >= 1024 {
                        submission.error = Some(Error::new(
                            ErrorCode::ResourceExhausted,
                            "job registry capacity reached",
                        ));
                        break;
                    }
                    let config = session.config.clone();
                    if let Err(error) = self.runtime.validate_execution(&plan, &config) {
                        submission.error = Some(error);
                        break;
                    }
                    let id = self.id("job");
                    let job = Arc::new(Job {
                        control_journal: self.control_journal.clone(),
                        maintenance: Mutex::new(None),
                        control_records: Mutex::new(vec![]),
                        control_failure: Mutex::new(None),
                        recovered_controls: AtomicBool::new(false),
                        strict_correlation: self.runtime.correlates_snapshots(),
                        cancel: AtomicBool::new(false),
                        commands: Mutex::new(Commands::default()),
                        clock: self.clock.clone(),
                        context: ExecutionContext {
                            job_id: id.clone(),
                            checkpoint_root: self.checkpoint_root.clone(),
                            retention: self.retention,
                            restore_from: None,
                            sql: sql.into(),
                        },
                        record: Mutex::new(JobView {
                            durable_recovery: None,
                            batch_recovery: None,
                            stages: vec![],
                            stage_failures: vec![],
                            hash_shuffle: None,
                            batch_fanout: None,
                            relational_graph: None,
                            shuffle: None,
                            sort: None,
                            joins: vec![],
                            restart_policy: self.restart_policy,
                            restarts: vec![],
                            placement: None,
                            placements: vec![],
                            exchanges: vec![],
                            recovery_supported: self.runtime.supports_restore(),
                            checkpoint_scope: self.plan_checkpoint_scope(&plan),
                            key_groups: self.runtime.state_key_groups(),
                            id: id.clone(),
                            state: JobState::Created,
                            plan: Arc::new(plan),
                            sql: sql.into(),
                            config,
                            metrics: Metrics::default(),
                            created_at: self.clock.now_millis(),
                            finished_at: None,
                            error: None,
                            rows: vec![],
                            output_files: vec![],
                            preview_truncated: false,
                            checkpoints: vec![],
                            checkpoint_cleanup: None,
                            snapshot_attempts: vec![],
                            checkpoint_retention: self.retention.periodic.get(),
                            restored_from: None,
                        }),
                    });
                    {
                        let view = job.record.lock().unwrap();
                        if let Err(error) = if self.sql_journal.is_none() {
                            self.runtime.admit_execution(
                                &view.plan,
                                &view.config,
                                &job.context,
                                view.created_at,
                                self.restart_policy,
                            )
                        } else {
                            Ok(())
                        } {
                            submission.error = Some(error);
                            break;
                        }
                    }
                    submission.job_ids.push(id);
                    pending.push(job);
                }
                Err(error) => {
                    submission.error = Some(error);
                    break;
                }
            }
        }
        let mut lease = r.session_leases[session_id].clone();
        lease.touch(self.clock.now_millis());
        if let Some(journal) = &self.sql_journal {
            let executions = pending
                .iter()
                .map(|job: &Arc<Job>| {
                    let view = job.record.lock().unwrap();
                    SqlExecution {
                        plan: (*view.plan).clone(),
                        config: view.config.clone(),
                        context: job.context.clone(),
                        created_at: view.created_at,
                        policy: view.restart_policy,
                    }
                })
                .collect();
            session = journal.commit(&SqlTransaction {
                record: SqlRecord {
                    session_id: session_id.into(),
                    sql: sql.into(),
                    key: key.map(str::to_owned),
                    origin_instance: self.instance_id.clone(),
                    submission: submission.clone(),
                },
                session,
                lease: lease.clone(),
                executions,
            })?;
        }
        r.sessions.insert(session_id.into(), session);
        r.session_leases.insert(session_id.into(), lease);
        r.receipt_sessions.insert(session_id.into());
        for job in &pending {
            r.jobs.insert(job.context.job_id.clone(), job.clone());
        }
        r.sql_origins
            .insert(submission.id.clone(), self.instance_id.clone());
        if let Some(key) = &scoped_key {
            r.sql_key_origins
                .insert(key.clone(), self.instance_id.clone());
        }
        r.operations
            .insert(submission.id.clone(), submission.clone());
        if let Some(key) = scoped_key {
            r.idempotency.insert(key, (sql.into(), submission.clone()));
        }
        drop(r);
        for job in pending {
            self.launch(job);
        }
        Ok(submission)
    }
    fn launch(&self, job: Arc<Job>) {
        let registry = self.registry.clone();
        let runtime = self.runtime.clone();
        let clock = self.clock.clone();
        let timer = self.restart_timer.clone();
        self.background.spawn(Box::new(move || {
            let (plan, config) = {
                let mut view = job.record.lock().unwrap();
                if job.cancelled() {
                    if !view.state.terminal() {
                        view.state = JobState::Cancelled;
                        view.finished_at = Some(clock.now_millis());
                    }
                    let outcome = Err(Error::new(
                        ErrorCode::Cancelled,
                        "cancelled before deployment",
                    ));
                    if let Err(error) = runtime.finish_execution(&job.context, &outcome) {
                        view.state = JobState::Failed;
                        view.error = Some(error);
                    }
                    drop(view);
                    finish_controls(&job);
                    return;
                }
                view.state = view.state.transition(JobState::Deploying).expect("new job");
                if !runtime.reports_deployment() {
                    view.state = view
                        .state
                        .transition(JobState::Running)
                        .expect("deployed job");
                }
                (view.plan.clone(), view.config.clone())
            };
            if let Some(op) = job.commands.lock().unwrap().restore.clone() {
                op.lock().unwrap().begin(clock.now_millis());
            }
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                job.persist_controls()?;
                execute_restarting(
                    &job,
                    &registry,
                    runtime.as_ref(),
                    &plan,
                    &config,
                    timer.as_deref(),
                )
            }));
            let result = result.unwrap_or_else(|_| {
                Err(Error::new(ErrorCode::Internal, "execution task panicked"))
            });
            let result = match runtime.finish_execution(&job.context, &result) {
                Ok(()) => result,
                Err(error) => Err(error),
            };
            let mut view = job.record.lock().unwrap();
            view.finished_at = Some(clock.now_millis());
            match result {
                Ok(result) => {
                    view.state = view
                        .state
                        .transition(if result.stopped {
                            JobState::Stopped
                        } else {
                            JobState::Succeeded
                        })
                        .expect("completion transition");
                    view.metrics = result.metrics;
                    view.rows = result.rows;
                    view.output_files = result.output_files;
                    view.preview_truncated = result.preview_truncated;
                }
                Err(error) => {
                    if error.code == ErrorCode::Cancelled && view.state != JobState::Cancelling {
                        view.state = view
                            .state
                            .transition(JobState::Cancelling)
                            .expect("runtime cancellation");
                    }
                    let state = if error.code == ErrorCode::Cancelled {
                        JobState::Cancelled
                    } else {
                        JobState::Failed
                    };
                    view.state = view.state.transition(state).expect("failure transition");
                    view.error = Some(error);
                }
            }
            let state = view.state;
            if matches!(state, JobState::Failed | JobState::Cancelled) {
                for stage in &mut view.stages {
                    if matches!(stage.phase.as_str(), "pending" | "deploying" | "running") {
                        stage.phase = if state == JobState::Cancelled {
                            "cancelled"
                        } else {
                            "failed"
                        }
                        .into();
                    }
                }
            }
            if let Some(sort) = &mut view.sort {
                if state == JobState::Failed && sort.phase != "completed" {
                    sort.phase = "failed".into();
                }
                if state == JobState::Cancelled && sort.phase != "completed" {
                    sort.phase = "cancelled".into();
                }
                sort.active_spill_bytes = 0;
            }
            if let Some(restart) = view.restarts.last_mut() {
                restart.phase = match state {
                    JobState::Succeeded | JobState::Stopped => "completed",
                    JobState::Cancelled => "cancelled",
                    _ => "failed",
                };
            }
            drop(view);
            finish_controls(&job);
        }));
    }
    /// Called once before accepting HTTP requests. Validate the complete durable
    /// registry before launching any reconstructed execution.
    pub fn recover_durable_jobs(&self) -> Result<usize> {
        let executions = self.runtime.recover_executions()?;
        let count = executions.len();
        let mut registry = self.registry.lock().unwrap();
        if !registry.jobs.is_empty() {
            return Err(Error::new(
                ErrorCode::Conflict,
                "startup recovery requires an empty job registry",
            ));
        }
        if count > 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "durable job registry exceeds capacity",
            ));
        }
        let mut pending = vec![];
        for execution in executions {
            let RecoveredExecution {
                plan,
                config,
                context,
                created_at,
                finished_at,
                outcome,
                checkpoints,
                restart_policy,
                restarts,
                placements,
            } = execution;
            let mut view = JobView {
                durable_recovery: None,
                batch_recovery: None,
                stages: vec![],
                stage_failures: vec![],
                hash_shuffle: None,
                batch_fanout: None,
                relational_graph: None,
                shuffle: None,
                sort: None,
                joins: vec![],
                restart_policy,
                restarts,
                placements,
                exchanges: vec![],
                recovery_supported: self.runtime.supports_restore(),
                checkpoint_scope: self.plan_checkpoint_scope(&plan),
                key_groups: self.runtime.state_key_groups(),
                placement: None,
                id: context.job_id.clone(),
                state: JobState::Created,
                plan: Arc::new(plan),
                sql: context.sql.clone(),
                config,
                metrics: Metrics::default(),
                created_at,
                finished_at,
                error: None,
                rows: vec![],
                output_files: vec![],
                preview_truncated: false,
                checkpoints: vec![],
                checkpoint_cleanup: None,
                checkpoint_retention: context.retention.periodic.get(),
                snapshot_attempts: vec![],
                restored_from: context.restore_from.clone(),
            };
            view.checkpoints = checkpoints;
            let active = outcome.is_none();
            if let Some(outcome) = outcome {
                match outcome {
                    Ok(result) => {
                        view.state = if result.stopped {
                            JobState::Stopped
                        } else {
                            JobState::Succeeded
                        };
                        view.metrics = result.metrics;
                        view.rows = result.rows;
                        view.output_files = result.output_files;
                        view.preview_truncated = result.preview_truncated;
                    }
                    Err(error) => {
                        view.state = if error.code == ErrorCode::Cancelled {
                            JobState::Cancelled
                        } else {
                            JobState::Failed
                        };
                        view.error = Some(error);
                    }
                }
            }
            let job = Arc::new(Job {
                control_journal: self.control_journal.clone(),
                maintenance: Mutex::new(None),
                control_records: Mutex::new(vec![]),
                control_failure: Mutex::new(None),
                recovered_controls: AtomicBool::new(false),
                strict_correlation: self.runtime.correlates_snapshots(),
                record: Mutex::new(view),
                cancel: AtomicBool::new(false),
                commands: Mutex::new(Commands::default()),
                clock: self.clock.clone(),
                context,
            });
            if registry
                .jobs
                .insert(job.context.job_id.clone(), job.clone())
                .is_some()
            {
                return Err(Error::validation("duplicate recovered job identity"));
            }
            if active {
                pending.push(job);
            }
        }
        if let Some(journal) = &self.sql_journal {
            let recovered = journal.recover()?;
            if recovered.sessions.len() > 512
                || recovered.closed_sessions.len() > 4096
                || recovered.records.len() > 4096
            {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "recovered SQL registry exceeds capacity",
                ));
            }
            if !registry.sessions.is_empty()
                || !registry.closed_sessions.is_empty()
                || !registry.operations.is_empty()
            {
                return Err(Error::validation(
                    "SQL startup recovery requires an empty registry",
                ));
            }
            for (id, session, lease) in recovered.sessions {
                lease.validate()?;
                registry.session_leases.insert(id.clone(), lease);
                if registry.sessions.insert(id, session).is_some() {
                    return Err(Error::validation("duplicate recovered session"));
                }
            }
            for closed in recovered.closed_sessions {
                closed.validate()?;
                if registry.sessions.contains_key(&closed.id)
                    || registry
                        .closed_sessions
                        .insert(closed.id.clone(), closed)
                        .is_some()
                {
                    return Err(Error::validation("duplicate recovered closed SQL session"));
                }
            }
            for record in recovered.records {
                if !(registry.sessions.contains_key(&record.session_id)
                    || registry.closed_sessions.contains_key(&record.session_id))
                    || record
                        .submission
                        .job_ids
                        .iter()
                        .any(|id| !registry.jobs.contains_key(id))
                {
                    return Err(Error::validation(
                        "SQL receipt references missing session or job",
                    ));
                }
                registry.receipt_sessions.insert(record.session_id.clone());
                registry
                    .sql_origins
                    .insert(record.submission.id.clone(), record.origin_instance.clone());
                if let Some(key) = record.key {
                    let key = format!("{}:{key}", record.session_id);
                    if registry
                        .idempotency
                        .insert(key.clone(), (record.sql, record.submission.clone()))
                        .is_some()
                    {
                        return Err(Error::validation("duplicate recovered SQL key"));
                    }
                    registry.sql_key_origins.insert(key, record.origin_instance);
                }
                if registry
                    .operations
                    .insert(record.submission.id.clone(), record.submission)
                    .is_some()
                {
                    return Err(Error::validation("duplicate recovered SQL identity"));
                }
            }
        }
        if let Some(journal) = &self.control_journal {
            let admissions = journal.recover()?;
            if admissions.len() + registry.operations.len() > 4096 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "durable control registry exceeds capacity",
                ));
            }
            for admission in admissions {
                let ControlAdmission {
                    operation,
                    scope,
                    payload,
                    origin_instance,
                    keys,
                } = admission;
                let job = registry
                    .jobs
                    .get(&operation.job_id)
                    .cloned()
                    .ok_or_else(|| {
                        Error::validation("durable control references an unknown execution")
                    })?;
                let record = Arc::new(Mutex::new(operation.clone()));
                if registry.controls.contains_key(&operation.id)
                    || registry.operations.contains_key(&operation.id)
                {
                    return Err(Error::validation("duplicate recovered control identity"));
                }
                register_control(
                    &mut registry,
                    record.clone(),
                    &scope,
                    None,
                    &payload,
                    &origin_instance,
                );
                for key in keys {
                    let scoped = (scope.clone(), key.key);
                    if registry
                        .control_keys
                        .insert(scoped.clone(), (payload.clone(), operation.id.clone()))
                        .is_some()
                    {
                        return Err(Error::validation("duplicate recovered control key"));
                    }
                    registry.key_origins.insert(scoped, key.instance_id);
                }
                job.control_records.lock().unwrap().push(record.clone());
                if !operation.state.terminal() {
                    job.recovered_controls.store(true, Ordering::Release);
                    let mut commands = job.commands.lock().unwrap();
                    if operation.kind.snapshot() {
                        if commands.snapshot.is_some() {
                            return Err(Error::validation(
                                "multiple active recovered snapshot controls",
                            ));
                        }
                        commands.snapshot = Some(PendingSnapshot {
                            operation: record,
                            claimed: true,
                            runtime_started: operation.snapshot_id.is_some()
                                || operation.kind == OperationKind::Stop,
                        });
                    } else if operation.kind == OperationKind::Cancel {
                        if commands.cancel.replace(record).is_some() {
                            return Err(Error::validation(
                                "multiple active recovered cancellation controls",
                            ));
                        }
                    } else if operation.kind == OperationKind::Restore
                        && commands.restore.replace(record).is_some()
                    {
                        return Err(Error::validation(
                            "multiple active recovered Restore controls",
                        ));
                    }
                }
            }
        }
        self.expire_sessions_locked(&mut registry)?;
        drop(registry);
        let completed: Vec<_> = self
            .registry
            .lock()
            .unwrap()
            .jobs
            .values()
            .filter(|job| job.record.lock().unwrap().state.terminal())
            .cloned()
            .collect();
        for job in completed {
            finish_controls(&job);
        }
        for job in pending {
            self.launch(job);
        }
        Ok(count)
    }
    fn explain_plan(&self, plan: PhysicalPlan, config: &SessionConfig) -> Result<ExplainedPlan> {
        let mut execution = self.runtime.explain_execution(&plan, config)?;
        execution.describe_query(&plan);
        let explained = ExplainedPlan { plan, execution };
        explained.validate()?;
        Ok(explained)
    }
    pub fn explain(&self, session_id: Option<&str>, sql: &str) -> Result<Vec<ExplainedPlan>> {
        let mut session = if let Some(id) = session_id {
            self.session(id)?
        } else {
            Session::default()
        };
        let mut plans = vec![];
        for statement in self.frontend.parse(sql)? {
            if let Prepared::Plan(plan) | Prepared::Explain(plan) = session.prepare(statement)? {
                plans.push(self.explain_plan(plan, &session.config)?);
            }
        }
        Ok(plans)
    }
    pub fn jobs(&self) -> Vec<JobView> {
        self.registry
            .lock()
            .unwrap()
            .jobs
            .values()
            .rev()
            .map(|job| {
                let v = job.record.lock().unwrap();
                JobView {
                    durable_recovery: v.durable_recovery.clone(),
                    batch_recovery: v.batch_recovery.clone(),
                    stages: v.stages.clone(),
                    stage_failures: v.stage_failures.clone(),
                    shuffle: v.shuffle.clone(),
                    hash_shuffle: v.hash_shuffle.clone(),
                    batch_fanout: v
                        .batch_fanout
                        .clone()
                        .or_else(|| self.runtime.batch_fanout(&job.context)),
                    relational_graph: v
                        .relational_graph
                        .clone()
                        .or_else(|| self.runtime.relational_batch(&job.context)),
                    sort: v.sort.clone(),
                    joins: v.joins.clone(),
                    restart_policy: v.restart_policy,
                    restarts: v.restarts.clone(),
                    placement: None,
                    placements: v.placements.clone(),
                    exchanges: v.exchanges.clone(),
                    recovery_supported: v.recovery_supported,
                    checkpoint_scope: v.checkpoint_scope,
                    key_groups: v.key_groups,
                    id: v.id.clone(),
                    state: v.state,
                    plan: v.plan.clone(),
                    sql: String::new(),
                    config: v.config.clone(),
                    metrics: v.metrics.clone(),
                    created_at: v.created_at,
                    finished_at: v.finished_at,
                    error: v.error.clone(),
                    rows: vec![],
                    output_files: vec![],
                    preview_truncated: v.preview_truncated,
                    checkpoints: vec![],
                    checkpoint_cleanup: None,
                    snapshot_attempts: vec![],
                    checkpoint_retention: self.retention.periodic.get(),
                    restored_from: v.restored_from.clone(),
                }
            })
            .collect()
    }
    pub fn job(&self, id: &str) -> Result<JobView> {
        let job = self
            .registry
            .lock()
            .unwrap()
            .jobs
            .get(id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown job"))?;
        let mut view = job.record.lock().unwrap().clone();
        view.relational_graph = self
            .runtime
            .relational_batch(&job.context)
            .or(view.relational_graph);
        view.batch_recovery = self.runtime.batch_recovery(&job.context);
        view.durable_recovery = self.runtime.durable_recovery(&job.context);
        self.refresh_disposed(&mut view, &job.context);
        Ok(view)
    }
    pub fn dispatch_disposal(
        self: &Arc<Self>,
        location: String,
        key: String,
        reply: Box<dyn FnOnce(Result<SavepointDisposal>) + Send>,
    ) -> Result<()> {
        let mut count = self.disposals_inflight.load(Ordering::Acquire);
        loop {
            if count >= 32 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "checkpoint disposal concurrency limit reached",
                ));
            }
            match self.disposals_inflight.compare_exchange_weak(
                count,
                count + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => count = current,
            }
        }
        let service = self.clone();
        let permit = DisposalPermit(self.disposals_inflight.clone());
        self.background.spawn(Box::new(move || {
            let result = service.dispose_savepoint(&location, &key);
            drop(permit);
            reply(result);
        }));
        Ok(())
    }
    pub fn dispose_savepoint(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        if key.is_empty() || key.len() > 200 || !key.bytes().all(|b| (33..=126).contains(&b)) {
            return Err(Error::validation("invalid savepoint disposal key"));
        }
        let jobs = self
            .registry
            .lock()
            .unwrap()
            .jobs
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut roots = self.checkpoint_root.iter().cloned().collect::<Vec<_>>();
        let mut active = vec![];
        for job in &jobs {
            if let Some(location) = &job.context.restore_from
                && let Some(parent) = std::path::Path::new(location).parent()
            {
                roots.push(parent.to_string_lossy().into_owned());
            }
            if !job.record.lock().unwrap().state.terminal()
                && let Some(handle) = job.maintenance.lock().unwrap().clone()
            {
                roots.push(handle.lineage().into());
                active.push(handle);
            }
        }
        let lineage = self.runtime.checkpoint_lineage(location, &roots)?;
        let canonical_location = std::path::Path::new(&lineage)
            .join(
                std::path::Path::new(location)
                    .file_name()
                    .ok_or_else(|| Error::validation("savepoint filename missing"))?,
            )
            .to_string_lossy()
            .into_owned();
        let location = canonical_location.as_str();
        let result = if let Some(handle) = active.into_iter().find(|h| h.lineage() == lineage) {
            handle.dispose(location, key)?
        } else {
            self.runtime.dispose_savepoint(location, key)?
        };
        for job in jobs {
            job.record
                .lock()
                .unwrap()
                .checkpoints
                .retain(|p| p.location != result.location);
        }
        Ok(result)
    }
    fn refresh_disposed(&self, view: &mut JobView, context: &ExecutionContext) {
        match self.runtime.disposed_savepoints(context) {
            Ok(locations) => view
                .checkpoints
                .retain(|p| !locations.contains(&p.location)),
            Err(error) => {
                view.checkpoint_cleanup
                    .get_or_insert_with(Default::default)
                    .error = Some(error)
            }
        }
    }
    pub fn cancel(&self, id: &str) -> Result<JobState> {
        self.control(id, OperationKind::Cancel, None)?;
        Ok(self.job(id)?.state)
    }
    pub fn request_snapshot(&self, id: &str, kind: SnapshotKind) -> Result<()> {
        let action = match kind {
            SnapshotKind::Checkpoint => OperationKind::Checkpoint,
            SnapshotKind::Savepoint => OperationKind::Savepoint,
            SnapshotKind::Stop => OperationKind::Stop,
            _ => return Err(Error::validation("final commit is managed by the runtime")),
        };
        self.control(id, action, None).map(|_| ())
    }
    pub fn restore(&self, location: &str) -> Result<Submission> {
        self.restore_control(location, None).map(|op| Submission {
            id: op.id,
            job_ids: vec![op.job_id],
            results: vec![],
            error: None,
        })
    }
    fn control_admission(
        &self,
        op: &ControlOperation,
        scope: &str,
        payload: &str,
        key: Option<&str>,
    ) -> ControlAdmission {
        ControlAdmission {
            operation: op.clone(),
            scope: scope.into(),
            payload: payload.into(),
            origin_instance: self.instance_id.clone(),
            keys: key
                .map(|key| ControlKey {
                    key: key.into(),
                    instance_id: self.instance_id.clone(),
                })
                .into_iter()
                .collect(),
        }
    }
    fn authoritative_control(&self, op: ControlOperation) -> Result<ControlOperation> {
        self.control_journal
            .as_ref()
            .map_or(Ok(op.clone()), |j| j.operation(&op.id))
    }
    pub fn sql_persistent(&self) -> bool {
        self.sql_journal.is_some()
    }
    pub fn sql_origin(&self, id: &str) -> Option<String> {
        self.registry.lock().unwrap().sql_origins.get(id).cloned()
    }
    pub fn check_sql_instance(
        &self,
        instance: Option<&str>,
        session: &str,
        sql: &str,
        key: Option<&str>,
    ) -> Result<()> {
        if instance.is_none_or(|i| i == self.instance_id) {
            return Ok(());
        }
        if self.sql_journal.is_some()
            && let Some(key) = key
        {
            let r = self.registry.lock().unwrap();
            let scoped = format!("{session}:{key}");
            if r.sql_key_origins.get(&scoped).map(String::as_str) == instance
                && r.idempotency
                    .get(&scoped)
                    .is_some_and(|(body, _)| body == sql)
            {
                return Ok(());
            }
        }
        Err(Error::new(
            ErrorCode::Conflict,
            "service instance changed; only an exact durably admitted SQL key may be replayed",
        ))
    }
    pub fn controls_persistent(&self) -> bool {
        self.control_journal.is_some()
    }
    pub fn control_origin(&self, id: &str) -> Option<String> {
        self.registry
            .lock()
            .unwrap()
            .control_origins
            .get(id)
            .cloned()
    }
    pub fn check_control_instance(
        &self,
        instance: Option<&str>,
        scope: &str,
        payload: &str,
        key: Option<&str>,
    ) -> Result<()> {
        let Some(instance) = instance else {
            return Ok(());
        };
        if instance == self.instance_id {
            return Ok(());
        }
        if self.control_journal.is_some()
            && let Some(key) = key
        {
            let r = self.registry.lock().unwrap();
            let scoped = (scope.into(), key.into());
            if r.key_origins
                .get(&scoped)
                .is_some_and(|original| original == instance)
                && r.control_keys
                    .get(&scoped)
                    .is_some_and(|(body, _)| body == payload)
            {
                return Ok(());
            }
        }
        Err(Error::new(
            ErrorCode::Conflict,
            "service instance changed; only an exact durably admitted control key may be replayed",
        ))
    }
    pub fn control(
        &self,
        id: &str,
        kind: OperationKind,
        key: Option<&str>,
    ) -> Result<ControlOperation> {
        checked_key(key)?;
        if !kind.snapshot() && kind != OperationKind::Cancel {
            return Err(Error::validation("invalid job control kind"));
        }
        let scope = format!("job:{id}");
        let payload = format!("{kind:?}");
        let mut r = self.registry.lock().unwrap();
        if let Some(op) = replay(&r, &scope, key, &payload)? {
            return self.authoritative_control(op);
        }
        admission_capacity(&r, key)?;
        let job = r
            .jobs
            .get(id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown job"))?;
        let mut view = job.record.lock().unwrap();
        let mut commands = job.commands.lock().unwrap();
        if kind.snapshot() {
            if !self.recovery_enabled() {
                return Err(Error::unsupported(
                    "snapshot controls are unavailable for this runtime or checkpoint root",
                ));
            }
            let pre_input_stop = kind == OperationKind::Stop
                && self.runtime.supports_pre_input_stop()
                && matches!(view.state, JobState::Created | JobState::Deploying);
            if view.state != JobState::Running && !pre_input_stop {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "snapshot requires a running job",
                ));
            }
            if view.plan.mode != ExecutionMode::Streaming {
                return Err(Error::unsupported("batch jobs use terminal commits"));
            }
            if commands.snapshot.is_some() {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "a snapshot operation is already queued or in progress",
                ));
            }
        } else if let Some(record) = &commands.cancel {
            let record = record.clone();
            let op = record.lock().unwrap().clone();
            if let (Some(journal), Some(key)) = (&self.control_journal, key) {
                journal.alias(
                    &op.id,
                    &ControlKey {
                        key: key.into(),
                        instance_id: self.instance_id.clone(),
                    },
                )?;
            }
            register_control(&mut r, record, &scope, key, &payload, &self.instance_id);
            return self.authoritative_control(op);
        }
        let now = self.clock.now_millis();
        let mut op = ControlOperation::new(self.id("operation"), kind, id.into(), now);
        if kind == OperationKind::Cancel {
            if view.state.terminal() {
                op.finish(
                    OperationState::Succeeded,
                    ControlOutcome::AlreadyTerminal,
                    now,
                    view.state,
                    None,
                );
            } else {
                op.begin(now);
                if view.state == JobState::Created {
                    op.finish(
                        OperationState::Succeeded,
                        ControlOutcome::Cancelled,
                        now,
                        JobState::Cancelled,
                        None,
                    );
                }
            }
        }
        if let Some(journal) = &self.control_journal {
            journal.admit(&self.control_admission(&op, &scope, &payload, key))?;
        } else {
            if kind == OperationKind::Cancel && !view.state.terminal() {
                self.runtime.cancel_execution(&job.context)?;
            }
            if let Some(kind) = kind_snapshot(kind) {
                self.runtime.snapshot_requested(
                    &job.context,
                    &SnapshotCommand {
                        kind,
                        correlation_id: Some(op.id.clone()),
                    },
                )?;
            }
        }
        if kind == OperationKind::Cancel && !view.state.terminal() {
            job.cancel.store(true, Ordering::Release);
            if view.state == JobState::Created {
                view.state = view.state.transition(JobState::Cancelled)?;
                view.finished_at = Some(now);
            } else if view.state != JobState::Cancelling {
                view.state = view.state.transition(JobState::Cancelling)?;
            }
        }
        let record = Arc::new(Mutex::new(op.clone()));
        job.control_records.lock().unwrap().push(record.clone());
        if kind.snapshot() {
            commands.snapshot = Some(PendingSnapshot {
                operation: record.clone(),
                claimed: false,
                runtime_started: !job.strict_correlation,
            });
        } else if !op.state.terminal() {
            commands.cancel = Some(record.clone());
        }
        register_control(&mut r, record, &scope, key, &payload, &self.instance_id);
        let terminal = view.state.terminal();
        drop(commands);
        drop(view);
        drop(r);
        if terminal {
            finish_controls(&job);
        }
        self.authoritative_control(op)
    }
    pub fn restore_control(&self, location: &str, key: Option<&str>) -> Result<ControlOperation> {
        self.restore_control_with_parallelism(location, key, None)
    }
    pub fn restore_control_with_parallelism(
        &self,
        location: &str,
        key: Option<&str>,
        parallelism: Option<u16>,
    ) -> Result<ControlOperation> {
        checked_key(key)?;
        if let Some(p) = parallelism {
            let groups = self.runtime.state_key_groups().ok_or_else(|| {
                Error::unsupported("this execution layout cannot rescale keyed state")
            })?;
            KeyGroupLayout::new(groups, p)?;
        }
        if !self.restore_enabled() {
            return Err(Error::unsupported(
                "no durable checkpoint directory configured",
            ));
        }
        let payload = restore_payload(location, parallelism);
        {
            let r = self.registry.lock().unwrap();
            if let Some(op) = replay(&r, "restore", key, &payload)? {
                return self.authoritative_control(op);
            }
            admission_capacity(&r, key)?;
        }
        // Read-only validation can be expensive. Do it outside the admission
        // lock, then recheck the key before creating any job or scheduling work.
        let descriptor = self
            .runtime
            .recovery_descriptor(location)
            .and_then(|mut d| {
                if let Some(p) = parallelism {
                    d.config.parallelism = p.into();
                    self.runtime.validate_execution(&d.plan, &d.config)?;
                }
                Ok(d)
            });
        let mut r = self.registry.lock().unwrap();
        if let Some(op) = replay(&r, "restore", key, &payload)? {
            return self.authoritative_control(op);
        }
        admission_capacity(&r, key)?;
        if r.jobs.len() >= 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "job registry limit reached",
            ));
        }
        let descriptor = descriptor?;
        let id = self.id("job");
        let mut op = ControlOperation::new(
            self.id("operation"),
            OperationKind::Restore,
            id.clone(),
            self.clock.now_millis(),
        );
        op.restore_from = Some(location.into());
        let record = Arc::new(Mutex::new(op.clone()));
        let job = Arc::new(Job {
            control_journal: self.control_journal.clone(),
            maintenance: Mutex::new(None),
            control_records: Mutex::new(vec![record.clone()]),
            control_failure: Mutex::new(None),
            recovered_controls: AtomicBool::new(false),
            strict_correlation: self.runtime.correlates_snapshots(),
            cancel: AtomicBool::new(false),
            commands: Mutex::new(Commands {
                restore: Some(record.clone()),
                ..Default::default()
            }),
            clock: self.clock.clone(),
            context: ExecutionContext {
                job_id: id.clone(),
                checkpoint_root: self.checkpoint_root.clone(),
                retention: self.retention,
                restore_from: Some(location.into()),
                sql: descriptor.sql.clone(),
            },
            record: Mutex::new(JobView {
                durable_recovery: None,
                batch_recovery: None,
                stages: vec![],
                stage_failures: vec![],
                hash_shuffle: None,
                batch_fanout: None,
                relational_graph: None,
                shuffle: None,
                sort: None,
                joins: vec![],
                restart_policy: self.restart_policy,
                restarts: vec![],
                placement: None,
                placements: vec![],
                exchanges: vec![],
                recovery_supported: self.runtime.supports_restore(),
                checkpoint_scope: self.plan_checkpoint_scope(&descriptor.plan),
                key_groups: self.runtime.state_key_groups(),
                id: id.clone(),
                state: JobState::Created,
                plan: Arc::new(descriptor.plan),
                sql: descriptor.sql,
                config: descriptor.config,
                metrics: Metrics::default(),
                created_at: self.clock.now_millis(),
                finished_at: None,
                error: None,
                rows: vec![],
                output_files: vec![],
                preview_truncated: false,
                checkpoints: vec![],
                checkpoint_cleanup: None,
                checkpoint_retention: self.retention.periodic.get(),
                snapshot_attempts: vec![],
                restored_from: Some(location.into()),
            }),
        });
        {
            let view = job.record.lock().unwrap();
            let admission = self.control_admission(&op, "restore", &payload, key);
            self.runtime.admit_controlled_execution(
                &view.plan,
                &view.config,
                &job.context,
                view.created_at,
                self.restart_policy,
                &admission,
            )?;
        }
        r.jobs.insert(id, job.clone());
        register_control(&mut r, record, "restore", key, &payload, &self.instance_id);
        drop(r);
        self.launch(job);
        Ok(op)
    }
    pub fn cancel_all(&self) {
        let jobs: Vec<_> = self
            .registry
            .lock()
            .unwrap()
            .jobs
            .values()
            .cloned()
            .collect();
        for job in jobs {
            let mut view = job.record.lock().unwrap();
            if !view.state.terminal() {
                if let Err(error) = self.runtime.cancel_execution(&job.context) {
                    view.error = Some(error);
                }
                job.cancel.store(true, Ordering::Release);
                if view.state == JobState::Created {
                    view.state = JobState::Cancelled;
                    view.finished_at = Some(self.clock.now_millis());
                } else if view.state != JobState::Cancelling {
                    view.state = view
                        .state
                        .transition(JobState::Cancelling)
                        .expect("active job cancellation");
                }
            }
            let terminal = view.state.terminal();
            drop(view);
            if terminal {
                finish_controls(&job);
            }
        }
    }
    pub fn operation(&self, id: &str) -> Result<OperationView> {
        let r = self.registry.lock().unwrap();
        if let Some(operation) = r.controls.get(id) {
            let op = self.authoritative_control(operation.lock().unwrap().clone())?;
            return Ok(OperationView {
                submission: Submission {
                    id: op.id.clone(),
                    job_ids: vec![op.job_id.clone()],
                    results: vec![],
                    error: op.error.clone(),
                },
                state: op.state,
                control: Some(op),
            });
        }
        let submission = r
            .operations
            .get(id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown operation"))?;
        let states = submission
            .job_ids
            .iter()
            .filter_map(|id| r.jobs.get(id))
            .map(|j| j.record.lock().unwrap().state)
            .collect::<Vec<_>>();
        let state = if submission.error.is_some() || states.contains(&JobState::Failed) {
            OperationState::Failed
        } else if states.iter().any(|s| !s.terminal()) {
            OperationState::Running
        } else if states.contains(&JobState::Cancelled) {
            OperationState::Cancelled
        } else {
            OperationState::Succeeded
        };
        Ok(OperationView {
            submission,
            state,
            control: None,
        })
    }
}
