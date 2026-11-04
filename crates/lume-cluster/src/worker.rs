use crate::{
    channel::{self, Channel, Pull, Stage, StageDeployment, StageReceipt},
    client::Http,
    protocol::*,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

pub struct WorkerConfig {
    pub instance_id: String,
    pub slots: usize,
    pub memory_bytes: u64,
}
struct AdmissionPlan {
    fingerprint: [u8; 32],
    actual: Option<PhysicalPlan>,
}
struct KernelSpec {
    parallelism: u16,
    stage: KernelStage,
}
impl From<KernelStage> for KernelSpec {
    fn from(stage: KernelStage) -> Self {
        Self {
            parallelism: 1,
            stage,
        }
    }
}
enum KernelStage {
    KeyedPending(Box<crate::keyed_wire::Deployment>),
    StagedPending(Box<crate::stage_wire::Deployment>),
    Staged(
        Box<crate::stage_wire::Deployment>,
        Option<Box<lume_engine::change_stages_checkpoint::Decision>>,
    ),
    Multi(crate::multi_wire::Stage),
    Legacy(v5::Stage, Option<HashPartitioning>),
    Partitioned(v9::Spec),
    Relational(Box<PhysicalPlan>),
    RelationStage(
        Box<PhysicalPlan>,
        lume_engine::rel_stage::Action,
        RelBatchLayout,
    ),
}
struct Worker {
    admissions: crate::admission::Ledger,
    config: WorkerConfig,
    tasks: Mutex<BTreeMap<String, Arc<Task>>>,
    shutting_down: AtomicBool,
    http: Http,
}
struct Task {
    keyed: Option<Arc<crate::keyed_control::Control>>,
    staged: Option<Arc<crate::stage_task::Control>>,
    change_channel: Option<Arc<crate::change_channel::ChangeChannel>>,
    staged_incoming: u64,
    strict_change_callbacks: bool,
    durable_change_callbacks: bool,
    maintenance: Mutex<Option<Arc<dyn CheckpointMaintenance>>>,
    coordinator_id: String,
    fingerprint: [u8; 32],
    budget: u64,
    validation_bytes: AtomicU64,
    channel: Option<Arc<Channel>>,
    network_consumer: bool,
    pipeline_version: u32,
    multi_source: Option<Arc<crate::multi_source::Control>>,
    cancel: AtomicBool,
    lease: Mutex<Instant>,
    state: Mutex<TaskState>,
    changed: Condvar,
}
struct TaskState {
    joins: Vec<v11::Join>,
    hash_shuffle: Option<v8::Progress>,
    shuffle: Option<v5::Shuffle>,
    sort: Option<v4::Sort>,
    expired: bool,
    done: bool,
    ack: u64,
    sequence: u64,
    queue: VecDeque<(Frame, usize)>,
    bytes: usize,
    terminal: Option<Frame>,
    command_ack: u64,
    command_kind: String,
    snapshot: Option<SnapshotKind>,
    claimed: bool,
    callback_error: Option<(u64, Failure)>,
    reporting_error: Option<Error>,
    command_correlation: Option<String>,
    active_snapshot: Option<SnapshotCommand>,
    current_snapshot: Option<SnapshotCommand>,
    correlations: BTreeMap<u64, v3::Snapshot>,
}
impl Task {
    fn retire(&self) -> bool {
        self.cancel.store(true, Ordering::Release);
        if let Some(keyed) = &self.keyed {
            keyed.abort(Error::new(ErrorCode::Cancelled, "keyed attempt retired"));
        }
        let mut state = self.state.lock().unwrap();
        self.expire(&mut state);
        if state.done {
            // The kernel has exited; its old owner no longer needs retained
            // reports. Permanently retire admission and release reporting bytes.
            state.expired = true;
            state.queue.clear();
            state.bytes = 0;
            state.terminal = None;
            state.correlations.clear();
        }
        self.changed.notify_all();
        state.done
    }

    fn expire(&self, s: &mut TaskState) {
        if !s.expired && self.lease.lock().unwrap().elapsed() >= Duration::from_millis(LEASE_MS) {
            s.expired = true;
            if let Some(channel) = &self.channel {
                channel.abort(Error::new(
                    ErrorCode::Io,
                    "Source channel owner lease expired",
                ));
            }
            if let Some(channel) = &self.change_channel {
                channel.abort(Error::new(
                    ErrorCode::Io,
                    "Compute channel owner lease expired",
                ));
            }
            if let Some(keyed) = &self.keyed {
                keyed.abort(Error::new(ErrorCode::Io, "keyed owner lease expired"));
            }
            self.cancel.store(true, Ordering::Release);
            s.correlations.clear();
            s.queue.clear();
            s.bytes = 0;
            s.terminal = None;
            self.changed.notify_all();
        }
    }
    fn push(&self, event: Event, gated: bool) -> Result<()> {
        let size = serde_json::to_vec(&event).map_err(io_error)?.len() + 64;
        let mut s = self.state.lock().unwrap();
        if size > QUEUE_BYTES {
            let error = Error::new(
                ErrorCode::ResourceExhausted,
                "Worker event exceeds reporting frame budget",
            );
            s.reporting_error = Some(error.clone());
            self.cancel.store(true, Ordering::Release);
            self.changed.notify_all();
            return Err(error);
        }
        while s.bytes + size > QUEUE_BYTES && !s.expired {
            s = self
                .changed
                .wait_timeout(s, Duration::from_millis(100))
                .unwrap()
                .0;
            self.expire(&mut s);
        }
        self.expire(&mut s);
        if s.expired {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "Worker reporting lease expired",
            ));
        }
        s.sequence += 1;
        let sequence = s.sequence;
        if matches!(&event,Event::Attempt(attempt) if attempt.preparing())
            && let Some(command) = s.current_snapshot.clone()
        {
            s.correlations.insert(sequence, (&command).into());
        }
        s.bytes += size;
        s.queue.push_back((Frame { sequence, event }, size));
        self.changed.notify_all();
        if gated {
            while s.ack < sequence && !s.expired {
                s = self
                    .changed
                    .wait_timeout(s, Duration::from_millis(100))
                    .unwrap()
                    .0;
                self.expire(&mut s);
            }
            if s.ack < sequence {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "Worker callback acknowledgement unavailable",
                ));
            }
            if let Some((id, error)) = &s.callback_error
                && *id == sequence
            {
                return Err(error.clone().into());
            }
        }
        Ok(())
    }
    fn request_cancel(&self) {
        self.cancel.store(true, Ordering::Release);
        if let Some(keyed) = &self.keyed {
            keyed.abort(Error::new(ErrorCode::Cancelled, "keyed task cancelled"));
        }
        if let Some(channel) = &self.channel {
            channel.abort(Error::new(ErrorCode::Cancelled, "Source stage cancelled"));
        }
        if let Some(channel) = &self.change_channel {
            channel.abort(Error::new(ErrorCode::Cancelled, "Compute stage cancelled"));
        }
        self.changed.notify_all();
    }
    fn complete(&self, result: Result<ExecutionResult>) {
        let mut s = self.state.lock().unwrap();
        if self.pipeline_version == 32 && self.keyed.as_ref().is_some_and(|k| !k.view().initialized)
        {
            self.validation_bytes.store(0, Ordering::Release);
        }
        let result = if let Some(error) = s.reporting_error.take() {
            Err(error)
        } else {
            result
        };
        if let Err(error) = &result
            && let Some(channel) = &self.channel
        {
            channel.abort(error.clone());
        }
        if let Err(error) = &result
            && let Some(channel) = &self.change_channel
        {
            channel.abort(error.clone());
        }
        if let Err(error) = &result
            && let Some(keyed) = &self.keyed
        {
            keyed.abort(error.clone());
        }
        let mut event = match result {
            Ok(r) => Event::Finished((&r).into()),
            Err(e) => Event::Failed((&e).into()),
        };
        if serde_json::to_vec(&event).map_or(true, |b| b.len() > QUEUE_BYTES) {
            event = Event::Failed(
                (&Error::new(
                    ErrorCode::ResourceExhausted,
                    "Worker result exceeds reporting frame budget",
                ))
                    .into(),
            );
        }
        s.done = true;
        s.sequence += 1;
        if !s.expired {
            s.terminal = Some(Frame {
                sequence: s.sequence,
                event,
            });
        }
        self.changed.notify_all();
    }
    fn snapshot_done(&self, kind: SnapshotKind) {
        let mut s = self.state.lock().unwrap();
        if s.active_snapshot
            .as_ref()
            .is_some_and(|command| command.kind == kind)
        {
            s.active_snapshot = None;
            s.claimed = false;
        }
    }
}
impl ExecutionControl for Task {
    fn cancelled(&self) -> bool {
        // Channel methods may hold their own mutex when checking cancellation.
        // Never acquire TaskState here: expire() holds it while aborting Channel.
        if self.lease.lock().unwrap().elapsed() >= Duration::from_millis(LEASE_MS) {
            self.cancel.store(true, Ordering::Release);
        }
        self.cancel.load(Ordering::Acquire)
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        self.snapshot_command().map(|command| command.kind)
    }
    fn snapshot_command(&self) -> Option<SnapshotCommand> {
        let mut s = self.state.lock().unwrap();
        let kind = s.snapshot.take()?;
        let command = SnapshotCommand {
            kind,
            correlation_id: s.command_correlation.clone(),
        };
        s.active_snapshot = Some(command.clone());
        s.claimed = true;
        Some(command)
    }
    fn snapshot_completed(&self, command: &SnapshotCommand) {
        let mut s = self.state.lock().unwrap();
        if s.active_snapshot.as_ref() == Some(command) {
            s.active_snapshot = None;
            s.claimed = false;
        }
    }
}

struct Observer(Arc<Task>);
impl ExecutionObserver for Observer {
    fn checkpoint_maintenance(&mut self, handle: Arc<dyn CheckpointMaintenance>) {
        *self.0.maintenance.lock().unwrap() = Some(handle);
    }
    fn join_progress(&mut self, p: &JoinProgress) {
        let mut s = self.0.state.lock().unwrap();
        if !s.expired {
            if let Some(old) = s.joins.iter_mut().find(|old| old.path == p.path) {
                *old = p.into()
            } else if s.joins.len() < 256 {
                s.joins.push(p.into())
            }
        }
    }
    fn hash_shuffle_progress(&mut self, p: &HashShuffleProgress) {
        let mut s = self.0.state.lock().unwrap();
        if !s.expired {
            s.hash_shuffle = Some(p.into());
        }
    }
    fn shuffle_progress(&mut self, progress: &ShuffleProgress) {
        let mut s = self.0.state.lock().unwrap();
        if !s.expired {
            s.shuffle = Some(progress.into());
        }
    }
    fn sort_progress(&mut self, progress: &SortProgress) {
        let mut s = self.0.state.lock().unwrap();
        if !s.expired {
            s.sort = Some(progress.into());
        }
    }
    fn snapshot_started(&mut self, command: &SnapshotCommand) {
        self.0.state.lock().unwrap().current_snapshot = Some(command.clone());
    }
    fn changes(&mut self, changes: &[Change]) {
        let changes = changes
            .iter()
            .map(|c| {
                (
                    match c.op {
                        RowOp::Insert => 0,
                        RowOp::UpdateBefore => 1,
                        RowOp::UpdateAfter => 2,
                        RowOp::Delete => 3,
                    },
                    c.row.iter().map(Into::into).collect(),
                )
            })
            .collect();
        let _ = self.0.push(Event::Changes(changes), false);
    }
    fn metrics(&mut self, m: &Metrics) {
        let _ = self.0.push(Event::Metrics(m.into()), false);
    }
    fn checkpoint(&mut self, p: &CheckpointInfo) {
        self.0.snapshot_done(p.kind);
        let _ = self.0.push(Event::Checkpoint(p.into()), false);
    }
    fn checkpoint_reported(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.0.strict_change_callbacks {
            self.0.push(Event::Checkpoint(p.into()), true)?;
            self.0.snapshot_done(p.kind);
        } else {
            self.checkpoint(p);
        }
        Ok(())
    }
    fn checkpoint_cleanup(&mut self, c: &CheckpointCleanup) {
        let _ = self.0.push(Event::Cleanup(c.into()), false);
    }
    fn snapshot_attempt(&mut self, a: &SnapshotAttempt) {
        if matches!(
            a.phase,
            SnapshotAttemptPhase::Failed | SnapshotAttemptPhase::RecoveryRequired
        ) {
            self.0.snapshot_done(a.kind);
        }
        let _ = self.0.push(Event::Attempt(a.into()), false);
    }
    fn snapshot_progress(&mut self, a: &SnapshotAttempt) -> Result<()> {
        if self.0.durable_change_callbacks {
            self.0.push(Event::Attempt(a.into()), true)
        } else {
            self.snapshot_attempt(a);
            Ok(())
        }
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.0.push(Event::Decided(p.into()), true)
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.0.push(Event::Committed(p.into()), true)
    }
    fn checkpoint_external_ready(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.0.push(Event::ExternalReady(p.into()), true)
    }
    fn restored(&mut self, rows_: &[Vec<Value>], m: &Metrics) {
        let _ = self.0.push(
            Event::Restored {
                rows: rows(rows_),
                metrics: m.into(),
            },
            true,
        );
    }
    fn recovery_ready(&mut self, rows_: &[Vec<Value>], m: &Metrics) -> Result<()> {
        if self.0.strict_change_callbacks {
            self.0.push(
                Event::Restored {
                    rows: rows(rows_),
                    metrics: m.into(),
                },
                true,
            )
        } else {
            self.restored(rows_, m);
            Ok(())
        }
    }
}
#[derive(Debug)]
struct RpcError(Error);
impl From<Error> for RpcError {
    fn from(e: Error) -> Self {
        Self(e)
    }
}
impl IntoResponse for RpcError {
    fn into_response(self) -> Response {
        let status = match self.0.code {
            ErrorCode::Conflict => StatusCode::CONFLICT,
            ErrorCode::NotFound => StatusCode::NOT_FOUND,
            ErrorCode::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::Validation | ErrorCode::Syntax => StatusCode::BAD_REQUEST,
            ErrorCode::UnsupportedFeature => StatusCode::UNPROCESSABLE_ENTITY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(Failure::from(&self.0))).into_response()
    }
}
fn io_error(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, e.to_string())
}
fn conflict(s: &str) -> Error {
    Error::new(ErrorCode::Conflict, s)
}
fn valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 200
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}
fn validate_mode(plan: &PhysicalPlan, config: &SessionConfig) -> Result<()> {
    let expected = match config.mode {
        ExecutionMode::Auto if plan.boundedness == Boundedness::Bounded => ExecutionMode::Batch,
        ExecutionMode::Auto => ExecutionMode::Streaming,
        mode => mode,
    };
    if plan.mode != expected {
        return Err(Error::validation("plan/config execution mode mismatch"));
    }
    Ok(())
}
impl Worker {
    fn reap_admissions(&self) {
        for (id, identity) in self.admissions.reap() {
            if let Ok(task) = self.task(&id, &identity) {
                task.retire();
            }
        }
        self.tasks.lock().unwrap().retain(|_, task| {
            if task.pipeline_version != 32 {
                return true;
            }
            let done = task.state.lock().unwrap().done;
            if done
                && task.validation_bytes.load(Ordering::Acquire) == 0
                && (task.cancel.load(Ordering::Acquire)
                    || task.lease.lock().unwrap().elapsed() >= Duration::from_millis(LEASE_MS))
            {
                task.retire();
                return false;
            }
            true
        });
    }
    fn instance(&self, instance: &str) -> Result<()> {
        if instance != self.config.instance_id {
            Err(conflict("Worker instance changed"))
        } else {
            Ok(())
        }
    }
    fn info_locked(&self, tasks: &BTreeMap<String, Arc<Task>>) -> Info {
        let mut active_tasks = 0;
        let mut queued_event_bytes = 0;
        let mut reserved_bytes = 0;
        for task in tasks.values() {
            let s = task.state.lock().unwrap();
            queued_event_bytes += s.bytes as u64;
            if let Some(channel) = &task.channel
                && (task.staged.is_none() || !s.done || channel.stats().pending_bytes != 0)
            {
                reserved_bytes += channel.reserved();
            }
            if let Some(channel) = &task.change_channel {
                let stats = channel.stats();
                if !stats.released && (!s.done || stats.pending_bytes != 0) {
                    reserved_bytes += channel::RESERVATION;
                }
            }
            if !s.done {
                reserved_bytes += task.staged_incoming;
            }
            if task.network_consumer && !s.done {
                reserved_bytes += channel::RESERVATION;
            }
            let validation = task.validation_bytes.load(Ordering::Acquire);
            if !s.done || task.pipeline_version == 32 && validation > 0 {
                active_tasks += 1;
                reserved_bytes += validation + if s.done { 0 } else { task.budget };
            }
            if !s.expired && (!s.done || s.terminal.is_some()) {
                reserved_bytes += REPORT_RESERVATION;
            }
        }
        Info {
            version: VERSION,
            instance_id: self.config.instance_id.clone(),
            process_id: std::process::id(),
            slots: self.config.slots,
            active_tasks,
            memory_bytes: self.config.memory_bytes,
            reserved_bytes,
            admitted_tasks: tasks.len(),
            queued_event_bytes,
        }
    }
    fn info(&self) -> Info {
        self.info_locked(&self.tasks.lock().unwrap())
    }
    fn task(&self, id: &str, identity: &Identity) -> Result<Arc<Task>> {
        self.instance(&identity.worker_instance)?;
        let task = self
            .tasks
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown Worker attempt"))?;
        if task.coordinator_id != identity.coordinator_id {
            return Err(conflict("attempt belongs to another Coordinator"));
        }
        Ok(task)
    }
}
async fn info(State(worker): State<Arc<Worker>>) -> Json<Info> {
    Json(worker.info())
}
async fn deploy(
    State(worker): State<Arc<Worker>>,
    Json(deployment): Json<Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    let fingerprint = Sha256::digest(serde_json::to_vec(&deployment).map_err(io_error)?).into();
    Ok(Json(deploy_inner(
        &worker,
        deployment,
        None,
        AdmissionPlan {
            fingerprint,
            actual: None,
        },
        1,
        None,
        None,
    )?))
}
async fn deploy_stage(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<StageDeployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 2 {
        return Err(Error::unsupported("v2 endpoint requires v2 deployment").into());
    }
    deploy_stage_inner(worker, request)
}
async fn deploy_stage3(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<StageDeployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 3 {
        return Err(Error::unsupported("v3 endpoint requires v3 deployment").into());
    }
    deploy_stage_inner(worker, request)
}
fn deploy_stage_inner(
    worker: Arc<Worker>,
    request: StageDeployment,
) -> std::result::Result<Json<Info>, RpcError> {
    deploy_stage_options(worker, request, None, None, None)
}
fn deploy_stage_options(
    worker: Arc<Worker>,
    request: StageDeployment,
    options: Option<lume_engine::ExecutionOptions>,
    fingerprint: Option<[u8; 32]>,
    actual_plan: Option<PhysicalPlan>,
) -> std::result::Result<Json<Info>, RpcError> {
    if !matches!(request.version, 2 | 3) {
        return Err(Error::unsupported("unknown stage deployment version").into());
    }
    let binding = request.stage.binding();
    let base = &request.base;
    if binding.job_id != base.job_id
        || binding.coordinator_id != base.coordinator_id
        || !valid_id(&binding.edge_id)
        || !valid_id(&binding.consumer_attempt)
        || !valid_id(&binding.producer_attempt)
        || binding.consumer_instance == binding.producer_instance
    {
        return Err(Error::validation("invalid pipeline graph binding").into());
    }
    let (instance, attempt) = match &request.stage {
        Stage::Source { .. } => (&binding.producer_instance, &binding.producer_attempt),
        Stage::Compute { producer_url, .. } => {
            let url = reqwest::Url::parse(producer_url).map_err(io_error)?;
            if !matches!(url.scheme(), "http" | "https")
                || url.path() != "/"
                || url.query().is_some()
                || url.fragment().is_some()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(Error::validation("Source endpoint must be an HTTP(S) origin").into());
            }
            (&binding.consumer_instance, &binding.consumer_attempt)
        }
    };
    if instance != &base.worker_instance || attempt != &base.attempt_id {
        return Err(conflict("stage identity differs from channel owner").into());
    }
    if request.version == 2
        && (base.config.checkpoint_interval_ms.is_some() || base.restore_from.is_some())
    {
        return Err(Error::unsupported(
            "pipeline nonterminal snapshots require distributed Barriers",
        )
        .into());
    }
    if base.config.memory_limit_bytes < 2 * 1024 * 1024 {
        return Err(Error::validation("pipeline stage memory must be at least 2 MiB").into());
    }
    let fingerprint = match fingerprint {
        Some(f) => f,
        None => Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into(),
    };
    Ok(Json(deploy_inner(
        &worker,
        request.base,
        Some(request.stage),
        AdmissionPlan {
            fingerprint,
            actual: actual_plan,
        },
        request.version,
        None,
        options,
    )?))
}
fn deploy_inner(
    worker: &Arc<Worker>,
    deployment: Deployment,
    stage: Option<Stage>,
    admission: AdmissionPlan,
    version: u32,
    batch: Option<KernelSpec>,
    options: Option<lume_engine::ExecutionOptions>,
) -> std::result::Result<Info, RpcError> {
    let AdmissionPlan {
        fingerprint,
        actual: actual_plan,
    } = admission;
    worker.instance(&deployment.worker_instance)?;
    if deployment.version != VERSION {
        return Err(Error::unsupported("unknown Worker protocol version").into());
    }
    if !valid_id(&deployment.attempt_id)
        || !valid_id(&deployment.coordinator_id)
        || !valid_id(&deployment.job_id)
    {
        return Err(Error::validation("invalid deployment identity").into());
    }
    if !matches!(version, 30 | 32)
        && (deployment.attempt_id.starts_with("a30-") || deployment.attempt_id.starts_with("a32-"))
    {
        return Err(Error::unsupported("Worker-issued attempts require admission30").into());
    }
    let mut tasks = worker.tasks.lock().unwrap();
    if let Some(previous) = tasks.get(&deployment.attempt_id) {
        if previous.fingerprint != fingerprint {
            return Err(conflict("attempt identity reused with different deployment").into());
        }
        return Ok(worker.info_locked(&tasks));
    }
    let mut config = deployment.config()?;
    if let Some(kernel) = &batch {
        config.parallelism = usize::from(kernel.parallelism);
    }
    let budget = u64::try_from(config.memory_limit_bytes).map_err(io_error)?;
    let usage = worker.info_locked(&tasks);
    let staged = match batch.as_ref().map(|b| &b.stage) {
        Some(KernelStage::Staged(d, saved)) => Some((d.as_ref(), saved.as_deref())),
        Some(KernelStage::StagedPending(d)) => Some((d.as_ref(), None)),
        _ => None,
    };
    let keyed = match batch.as_ref().map(|b| &b.stage) {
        Some(KernelStage::KeyedPending(d)) => Some(d.as_ref()),
        _ => None,
    };
    let staged_incoming = staged
        .map(|(d, _)| d.incoming_reservation())
        .transpose()?
        .unwrap_or(0)
        + keyed.map(|d| d.io_reservation()).transpose()?.unwrap_or(0);
    let staged_output = staged.map(|(d, _)| d.output()).transpose()?.flatten();
    let deferred = matches!(
        batch.as_ref().map(|b| &b.stage),
        Some(KernelStage::StagedPending(_) | KernelStage::KeyedPending(_))
    );
    let validation_bytes = if let Some(d) = keyed {
        d.spec.config()?.memory_limit_bytes as u64 + 16 * 1024 * 1024
    } else if deferred {
        crate::admission_wire::VALIDATION_BYTES
    } else {
        0
    };
    WorkerCapacity {
        slots: worker.config.slots,
        memory_bytes: worker.config.memory_bytes,
        admission_limit: 512,
    }
    .admit(
        WorkerLoad {
            active_tasks: usage.active_tasks,
            reserved_bytes: usage.reserved_bytes,
            retained_admissions: tasks.len(),
        },
        budget,
        REPORT_RESERVATION
            + validation_bytes
            + staged_incoming
            + if staged_output.is_some() {
                channel::RESERVATION
            } else {
                0
            }
            + if stage.is_some()
                || matches!(
                    batch.as_ref().map(|b| &b.stage),
                    Some(KernelStage::Multi(_))
                )
            {
                channel::RESERVATION
            } else {
                0
            },
    )?;
    if worker.shutting_down.load(Ordering::Acquire) {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "Worker slots, memory reservation or admission capacity exhausted",
        )
        .into());
    }
    let context = deployment.context();
    let plan: PhysicalPlan = if let Some(plan) = actual_plan {
        plan
    } else {
        match &batch {
            Some(KernelSpec {
                stage: KernelStage::Relational(plan) | KernelStage::RelationStage(plan, _, _),
                ..
            }) => plan.as_ref().clone(),
            _ => deployment.plan.clone().into(),
        }
    };
    if matches!(plan.source, SourcePlan::Relational(_)) && keyed.is_none() {
        if let Some(KernelStage::RelationStage(_, _, layout)) = batch.as_ref().map(|s| &s.stage) {
            lume_engine::rel_stage::validate_layout(&plan, &config, *layout)?;
        } else {
            LocalRuntime.validate_execution(&plan, &config)?;
        }
    }
    validate_mode(&plan, &config)?;
    let multi = batch.as_ref().and_then(|b| {
        if let KernelStage::Multi(s) = &b.stage {
            Some(s)
        } else {
            None
        }
    });
    let source_binding = match (&stage, multi) {
        (Some(Stage::Source { binding }), _) => Some(binding),
        (_, Some(crate::multi_wire::Stage::Source { binding, .. })) => Some(binding),
        _ => None,
    };
    let source_binding = source_binding.or_else(|| {
        staged_output.as_ref().filter(|_| {
            staged
                .as_ref()
                .is_some_and(|(d, _)| d.stage().is_ok_and(|s| s.is_none()))
        })
    });
    let staged_control = staged
        .map(|(d, saved)| {
            if deferred {
                crate::stage_task::Control::deferred(d.clone()).map(Arc::new)
            } else {
                crate::stage_task::Control::new(d.clone(), saved).map(Arc::new)
            }
        })
        .transpose()?;
    let change_channel = if let Some((d, _)) = staged {
        if let (Some(stage), Some(binding)) = (d.stage()?, staged_output.clone()) {
            let schema = stage.program.nodes[stage.program.root].schema.clone();
            let mode = stage.program.changelogs()?[stage.program.root].clone();
            Some(Arc::new(crate::change_channel::ChangeChannel::new(
                binding, schema, mode,
            )?))
        } else {
            None
        }
    } else {
        None
    };
    let task = Arc::new(Task {
        keyed: keyed.map(|d| Arc::new(crate::keyed_control::Control::deferred(d.clone()))),
        staged: staged_control,
        change_channel,
        staged_incoming,
        strict_change_callbacks: plan.is_streaming_changes(),
        durable_change_callbacks: plan.is_streaming_changes() && options.is_some(),
        maintenance: Mutex::new(None),
        coordinator_id: deployment.coordinator_id.clone(),
        fingerprint,
        budget,
        validation_bytes: AtomicU64::new(validation_bytes),
        channel: source_binding.map(|b| Arc::new(Channel::new(b.clone()))),
        multi_source: if multi.is_some() {
            source_binding.map(|b| Arc::new(crate::multi_source::Control::new(b.clone())))
        } else {
            None
        },
        network_consumer: matches!(&stage, Some(Stage::Compute { .. }))
            || matches!(multi, Some(crate::multi_wire::Stage::Compute { .. })),
        pipeline_version: if keyed.is_some() {
            32
        } else if deferred {
            30
        } else if staged.is_some() {
            29
        } else if multi.is_some() {
            21
        } else if batch.is_some() {
            5
        } else if stage.is_some() {
            version
        } else {
            0
        },
        cancel: AtomicBool::new(false),
        lease: Mutex::new(Instant::now()),
        changed: Condvar::new(),
        state: Mutex::new(TaskState {
            joins: vec![],
            hash_shuffle: None,
            shuffle: None,
            sort: None,
            expired: false,
            done: false,
            ack: 0,
            sequence: 0,
            queue: VecDeque::new(),
            bytes: 0,
            terminal: None,
            command_ack: 0,
            command_kind: String::new(),
            snapshot: None,
            claimed: false,
            callback_error: None,
            reporting_error: None,
            command_correlation: None,
            active_snapshot: None,
            current_snapshot: None,
            correlations: BTreeMap::new(),
        }),
    });
    let attempt = deployment.attempt_id.clone();
    tasks.insert(deployment.attempt_id, task.clone());
    drop(tasks);
    // One execution thread per reserved slot; CPU work never occupies the HTTP reactor.
    let http = worker.http.clone();
    let started = std::thread::Builder::new().name("lume-task".into()).spawn({
        let task = task.clone();
        move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if !deferred {
                    task.push(Event::Started, false)?;
                }
                if let Some(kernel) = batch {
                    let (batch, hash) = match kernel.stage {
                        KernelStage::KeyedPending(deployment) => {
                            let saved = crate::keyed_io::validate(&deployment, task.as_ref())?;
                            let _leases = crate::keyed_io::leases(&deployment, task.as_ref())?;
                            if task.cancelled() {
                                return Err(Error::new(
                                    ErrorCode::Cancelled,
                                    "keyed admission retired during validation",
                                ));
                            }
                            let commands = task.keyed.as_ref().unwrap().clone();
                            commands.initialize(saved.as_ref())?;
                            task.validation_bytes.store(0, Ordering::Release);
                            task.push(Event::Started, false)?;
                            let peer = crate::keyed_io::Peer {
                                http: http.clone(),
                                d: deployment.as_ref().clone(),
                                emit: {
                                    let reporter = task.clone();
                                    Arc::new(move |change: &Change| {
                                        reporter.push(
                                            Event::Changes(vec![(
                                                match change.op {
                                                    RowOp::Insert => 0,
                                                    RowOp::UpdateBefore => 1,
                                                    RowOp::UpdateAfter => 2,
                                                    RowOp::Delete => 3,
                                                },
                                                change.row.iter().map(Into::into).collect(),
                                            )]),
                                            false,
                                        )
                                    })
                                },
                                metrics: {
                                    let reporter = task.clone();
                                    Arc::new(move |m: &Metrics| {
                                        reporter.push(Event::Metrics(m.into()), false)
                                    })
                                },
                            };
                            return match deployment.role()? {
                                lume_engine::keyed_sql_checkpoint::Role::Source { port } => {
                                    crate::keyed_source::run(
                                        &deployment,
                                        saved.as_ref(),
                                        port,
                                        &commands,
                                        task.as_ref(),
                                        &mut Observer(task.clone()),
                                    )
                                }
                                lume_engine::keyed_sql_checkpoint::Role::Owner { stage, owner } => {
                                    crate::keyed_owner_task::run(
                                        &deployment,
                                        saved.as_ref(),
                                        stage,
                                        owner,
                                        &commands,
                                        &peer,
                                        task.as_ref(),
                                    )
                                }
                                lume_engine::keyed_sql_checkpoint::Role::Stage { stage } => {
                                    crate::keyed_host::run(
                                        &deployment,
                                        saved.as_ref(),
                                        stage,
                                        &commands,
                                        &peer,
                                        task.clone(),
                                    )
                                }
                            };
                        }
                        KernelStage::StagedPending(deployment) => {
                            let saved =
                                crate::stage_task::validate_controlled(&deployment, task.as_ref())?;
                            if task.cancelled() {
                                return Err(Error::new(
                                    ErrorCode::Cancelled,
                                    "admission retired during validation",
                                ));
                            }
                            task.staged
                                .as_ref()
                                .expect("staged control")
                                .initialize(saved.as_ref())?;
                            task.validation_bytes.store(0, Ordering::Release);
                            task.push(Event::Started, false)?;
                            return crate::stage_task::Task {
                                profile: 30,
                                deployment: *deployment,
                                saved,
                                commands: task.staged.as_ref().unwrap().clone(),
                                raw: task.channel.clone(),
                                changes: task.change_channel.clone(),
                                http: http.clone(),
                                control: task.clone(),
                                observer: &mut Observer(task.clone()),
                            }
                            .run();
                        }
                        KernelStage::Staged(deployment, saved) => {
                            return crate::stage_task::Task {
                                profile: 29,
                                deployment: *deployment,
                                saved: saved.map(|d| *d),
                                commands: task.staged.as_ref().expect("staged control").clone(),
                                raw: task.channel.clone(),
                                changes: task.change_channel.clone(),
                                http: http.clone(),
                                control: task.clone(),
                                observer: &mut Observer(task.clone()),
                            }
                            .run();
                        }
                        KernelStage::Multi(stage) => {
                            let options = options.clone().unwrap_or_default();
                            return match stage {
                                crate::multi_wire::Stage::Source { leaf, .. } => {
                                    crate::multi_source::SourceTask {
                                        plan: &plan,
                                        leaf: usize::from(leaf),
                                        config: &config,
                                        context: &context,
                                        channel: task
                                            .channel
                                            .as_ref()
                                            .expect("multi-Source channel"),
                                        commands: task
                                            .multi_source
                                            .as_ref()
                                            .expect("multi-Source control"),
                                        control: task.as_ref(),
                                        options: &options,
                                    }
                                    .run()
                                }
                                crate::multi_wire::Stage::Compute { inputs } => {
                                    let input = crate::multi_input::MultiInput::new(
                                        http.clone(),
                                        &plan,
                                        &config,
                                        &context,
                                        inputs,
                                        task.clone(),
                                        &options,
                                    )?;
                                    if plan.is_streaming_changes() {
                                        LocalRuntime.execute_change_input(
                                            &plan,
                                            &config,
                                            &context,
                                            task.as_ref(),
                                            &mut Observer(task.clone()),
                                            Box::new(input),
                                            options,
                                        )
                                    } else {
                                        LocalRuntime.execute_input(
                                            &plan,
                                            &config,
                                            &context,
                                            task.as_ref(),
                                            &mut Observer(task.clone()),
                                            Box::new(input),
                                        )
                                    }
                                }
                            };
                        }
                        KernelStage::RelationStage(actual, action, layout) => {
                            return lume_engine::rel_stage::Task {
                                plan: &actual,
                                config: &config,
                                context: &context,
                                attempt: &attempt,
                                control: task.as_ref(),
                                observer: &mut Observer(task.clone()),
                                kernel: &LocalRuntime,
                            }
                            .execute_layout(&action, layout);
                        }
                        KernelStage::Relational(actual) => {
                            return LocalRuntime.execute_with_context(
                                &actual,
                                &config,
                                &context,
                                task.as_ref(),
                                &mut Observer(task.clone()),
                            );
                        }
                        KernelStage::Legacy(stage, hash) => (stage, hash),
                        KernelStage::Partitioned(spec) => {
                            let hash = spec
                                .hash
                                .decode(&lume_engine::shuffle::source_schema(&plan))?;
                            return match spec.stage {
                                v9::Stage::Partition { partition } => {
                                    lume_engine::batch_compute::compute(
                                        &plan,
                                        &config,
                                        &context,
                                        (&spec.producer, partition, &hash, &attempt),
                                        task.clone(),
                                        &mut Observer(task.clone()),
                                        &LocalRuntime,
                                    )
                                }
                                v9::Stage::Finalize { results } => {
                                    lume_engine::batch_compute::finalize(
                                        &plan,
                                        &config,
                                        &context,
                                        (&spec.producer, &hash, &results),
                                        task.clone(),
                                        &mut Observer(task.clone()),
                                        &LocalRuntime,
                                    )
                                }
                            };
                        }
                    };
                    let root =
                        std::path::Path::new(context.checkpoint_root.as_deref().ok_or_else(
                            || Error::validation("blocking stages need a checkpoint root"),
                        )?)
                        .join(&context.job_id)
                        .join("shuffle");
                    return match batch {
                        v5::Stage::Produce => {
                            let _lineage =
                                lume_engine::checkpoint::Lineage::acquire(&context, None)?
                                    .ok_or_else(|| {
                                        Error::validation("shuffle requires durable context")
                                    })?;
                            if task.cancelled() {
                                return Err(Error::new(
                                    ErrorCode::Cancelled,
                                    "producer retired before writer acquisition",
                                ));
                            }
                            if let Some(hash) = &hash {
                                return lume_engine::partitioned_shuffle::produce(
                                    &plan,
                                    &config,
                                    &root,
                                    (&context.job_id, &attempt),
                                    hash,
                                    task.as_ref(),
                                    &mut Observer(task.clone()),
                                );
                            }
                            lume_engine::shuffle::produce(
                                &plan,
                                &config,
                                &root,
                                &context.job_id,
                                &attempt,
                                task.as_ref(),
                                &mut Observer(task.clone()),
                            )
                        }
                        v5::Stage::Consume { producer } => {
                            if let Some(hash) = &hash {
                                let input =
                                    lume_engine::partitioned_shuffle::PartitionSetInput::open(
                                        &root,
                                        (&context.job_id, &producer),
                                        &plan,
                                        &config,
                                        hash,
                                        task.clone(),
                                    )?;
                                return LocalRuntime.execute_input(
                                    &plan,
                                    &config,
                                    &context,
                                    task.as_ref(),
                                    &mut Observer(task.clone()),
                                    Box::new(input),
                                );
                            }
                            let input = lume_engine::shuffle::ShuffleInput::open(
                                &root,
                                &context.job_id,
                                &producer,
                                &plan,
                                &config,
                                task.as_ref(),
                            )?;
                            LocalRuntime.execute_input(
                                &plan,
                                &config,
                                &context,
                                task.as_ref(),
                                &mut Observer(task.clone()),
                                Box::new(input),
                            )
                        }
                        v5::Stage::RestoreFinal => LocalRuntime.execute_with_context(
                            &plan,
                            &config,
                            &context,
                            task.as_ref(),
                            &mut Observer(task.clone()),
                        ),
                    };
                }
                match &stage {
                    Some(Stage::Source { .. }) if version == 3 && options.is_some() => {
                        channel::produce7(
                            &plan,
                            &config,
                            &context,
                            task.channel.as_ref().expect("Source channel"),
                            task.as_ref(),
                            options.as_ref(),
                        )
                    }
                    Some(Stage::Source { .. }) if version == 3 => channel::produce3(
                        &plan,
                        &config,
                        &context,
                        task.channel.as_ref().expect("Source channel"),
                        task.as_ref(),
                    ),
                    Some(Stage::Source { .. }) => channel::produce(
                        &plan,
                        &config,
                        task.channel.as_ref().expect("Source channel"),
                        task.as_ref(),
                    ),
                    Some(Stage::Compute {
                        binding,
                        producer_url,
                    }) => {
                        let input = channel::RemoteInput::new(
                            http,
                            producer_url.clone(),
                            binding.clone(),
                            channel::source_schema(&plan),
                            task.clone(),
                        );
                        let input: Box<dyn lume_engine::task_input::TaskInput> = if version == 3 {
                            Box::new(crate::barrier::RemoteInput3::new(input))
                        } else {
                            Box::new(input)
                        };
                        LocalRuntime.execute_input(
                            &plan,
                            &config,
                            &context,
                            task.as_ref(),
                            &mut Observer(task.clone()),
                            input,
                        )
                    }
                    None if options.is_some() => LocalRuntime.execute_options(
                        &plan,
                        &config,
                        &context,
                        task.as_ref(),
                        &mut Observer(task.clone()),
                        options.clone().unwrap(),
                    ),
                    None => LocalRuntime.execute_with_context(
                        &plan,
                        &config,
                        &context,
                        task.as_ref(),
                        &mut Observer(task.clone()),
                    ),
                }
            }))
            .unwrap_or_else(|_| Err(Error::new(ErrorCode::Internal, "Worker task panicked")));
            task.validation_bytes.store(0, Ordering::Release);
            task.complete(result);
        }
    });
    if let Err(error) = started {
        task.validation_bytes.store(0, Ordering::Release);
        task.complete(Err(io_error(error)));
    }
    Ok(worker.info())
}
async fn exchange(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Exchange>,
) -> std::result::Result<Json<Receipt>, RpcError> {
    if worker.task(&id, &request.identity)?.pipeline_version == 30 {
        return Err(Error::unsupported("admission30 task reports require v30 status").into());
    }
    Ok(Json(exchange_inner(&worker, &id, request, None)?.0))
}
fn exchange_inner(
    worker: &Arc<Worker>,
    id: &str,
    request: Exchange,
    command3: Option<v3::Command>,
) -> std::result::Result<(Receipt, Vec<(u64, v3::Snapshot)>), RpcError> {
    let task = worker.task(id, &request.identity)?;
    if task.staged.is_some() && (request.command.is_some() || command3.is_some()) {
        return Err(Error::unsupported("Worker29 controls require explicit global rounds").into());
    }
    if (request.command.is_some() && (task.network_consumer || task.channel.is_some()))
        || (command3.is_some() && task.network_consumer && task.pipeline_version != 21)
    {
        return Err(Error::unsupported("pipeline snapshots require distributed Barriers").into());
    }
    let mut s = task.state.lock().unwrap();
    task.expire(&mut s);
    if s.expired {
        return Err(conflict("attempt lease expired; this attempt cannot resume").into());
    }
    if request.ack < s.ack || request.ack > s.sequence {
        return Err(conflict("event acknowledgement cursor is invalid").into());
    }
    if let Some((sequence, error)) = &request.callback_error {
        let gate = s.queue.iter().any(|(frame, _)| {
            frame.sequence == *sequence
                && (matches!(
                    frame.event,
                    Event::Decided(_)
                        | Event::ExternalReady(_)
                        | Event::Committed(_)
                        | Event::Restored { .. }
                ) || task.strict_change_callbacks
                    && matches!(frame.event, Event::Checkpoint(_))
                    || task.durable_change_callbacks && matches!(frame.event, Event::Attempt(_)))
        });
        if *sequence > request.ack
            || !gate && s.callback_error.as_ref().map(|(id, _)| id) != Some(sequence)
        {
            return Err(conflict("callback error does not identify an acknowledged gate").into());
        }
        let _ = error;
    }
    let command = command3
        .as_ref()
        .map(|command| (command.id, command.snapshot.clone(), true))
        .or_else(|| {
            request.command.as_ref().map(|command| {
                (
                    command.id,
                    v3::Snapshot {
                        kind: command.kind.clone(),
                        correlation_id: None,
                    },
                    false,
                )
            })
        });
    if task.pipeline_version == 5 && command.is_some() {
        return Err(Error::unsupported(
            "blocking batch stages use Final decisions, not manual snapshots",
        )
        .into());
    }
    let mut admitted = None;
    if let Some((id, snapshot, modern)) = command {
        let decoded = snapshot.decode()?;
        if decoded.kind == SnapshotKind::Final {
            return Err(Error::validation("Final is runtime owned").into());
        }
        if snapshot
            .correlation_id
            .as_ref()
            .is_some_and(|id| !valid_id(id))
        {
            return Err(Error::validation("invalid snapshot correlation identity").into());
        }
        if id == s.command_ack {
            if snapshot.kind != s.command_kind || snapshot.correlation_id != s.command_correlation {
                return Err(conflict("command replay changed payload").into());
            }
        } else if Some(id) == s.command_ack.checked_add(1)
            && (s.done || s.snapshot.is_none() && (modern || !s.claimed))
        {
            admitted = Some((id, snapshot, decoded.kind));
        } else {
            return Err(conflict("command cursor invalid or snapshot already pending").into());
        }
    }
    // All validation precedes command admission, callback ACK and cursor updates.
    if let Some((id, snapshot, kind)) = admitted {
        s.command_ack = id;
        s.command_kind = snapshot.kind;
        s.command_correlation = snapshot.correlation_id;
        if !s.done {
            s.snapshot = Some(kind);
        }
    }
    if let Some(error) = &request.callback_error {
        s.callback_error = Some(error.clone());
    }
    s.correlations.retain(|sequence, _| *sequence > request.ack);
    *task.lease.lock().unwrap() = Instant::now();
    s.ack = request.ack;
    while s
        .queue
        .front()
        .is_some_and(|(frame, _)| frame.sequence <= request.ack)
    {
        let (_, bytes) = s.queue.pop_front().unwrap();
        s.bytes -= bytes;
    }
    if s.terminal
        .as_ref()
        .is_some_and(|frame| frame.sequence <= request.ack)
    {
        s.terminal = None;
    }
    if request.cancel {
        task.request_cancel();
    }
    task.changed.notify_all();
    let mut events = s
        .queue
        .iter()
        .map(|(frame, _)| frame.clone())
        .collect::<Vec<_>>();
    // The terminal frame follows all preceding events; send separately to keep responses bounded.
    if events.is_empty()
        && let Some(frame) = &s.terminal
    {
        events.push(frame.clone());
    }
    let correlations = s
        .correlations
        .iter()
        .map(|(sequence, command)| (*sequence, command.clone()))
        .collect();
    let command_ack = s.command_ack;
    drop(s);
    Ok((
        Receipt {
            info: worker.info(),
            command_ack,
            events,
        },
        correlations,
    ))
}
// Existing RPC versions must not expose a newer local SQL profile implicitly.
fn worker_descriptor(location: &str) -> Result<RecoveryDescriptor> {
    let d = LocalRuntime.recovery_descriptor(location)?;
    if d.plan.is_streaming_changes() {
        return Err(Error::unsupported(
            "Plan9 SQL change recovery requires a new Worker profile",
        ));
    }
    Ok(d)
}
async fn descriptor(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    Ok(Json(Descriptor {
        plan: (&descriptor.plan).try_into()?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}
pub async fn serve_worker(
    address: &str,
    config: WorkerConfig,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    if !valid_id(&config.instance_id)
        || config.slots == 0
        || config.slots > 64
        || config.memory_bytes <= REPORT_RESERVATION
    {
        return Err("invalid Worker instance, slots or memory".into());
    }
    let worker = Arc::new(Worker {
        admissions: crate::admission::Ledger::new(),
        config,
        tasks: Mutex::new(BTreeMap::new()),
        shutting_down: AtomicBool::new(false),
        http: Http::new()?,
    });
    let app = Router::new()
        .route("/rpc/v32/info",get(info32))
        .route("/rpc/v32/tasks/prepare",post(prepare32))
        .route("/rpc/v32/tasks/deploy",post(deploy32))
        .route("/rpc/v32/heartbeat",post(heartbeat32))
        .route("/rpc/v32/tasks/{id}/status",post(status32))
        .route("/rpc/v32/tasks/{id}/round",post(round32))
        .route("/rpc/v32/tasks/{id}/release",post(release32))
        .route("/rpc/v32/tasks/{id}/pull",post(pull32))
        .route("/rpc/v32/tasks/{id}/retire",post(retire32))
        .route("/rpc/v30/info",get(info30))
        .route("/rpc/v30/tasks/prepare",post(prepare30))
        .route("/rpc/v30/tasks/deploy",post(deploy30))
        .route("/rpc/v30/heartbeat",post(heartbeat30))
        .route("/rpc/v30/tasks/{id}/status",post(status30))
        .route("/rpc/v30/tasks/{id}/round",post(round30))
        .route("/rpc/v30/tasks/{id}/release",post(release30))
        .route("/rpc/v30/tasks/{id}/pull",post(pull30))
        .route("/rpc/v30/tasks/{id}/retire",post(retire30))
        .route("/rpc/v29/info",get(||async{Json(crate::stage_wire::capabilities())}))
        .route("/rpc/v29/tasks/deploy",post(deploy29))
        .route("/rpc/v29/heartbeat",post(heartbeat29))
        .route("/rpc/v29/tasks/{id}/status",post(status29))
        .route("/rpc/v29/tasks/{id}/round",post(round29))
        .route("/rpc/v29/tasks/{id}/release",post(release29))
        .route("/rpc/v29/tasks/{id}/pull",post(pull29))
        .route("/rpc/v29/recovery/descriptor",post(descriptor29))
        .route("/rpc/v12/info",get(||async{Json(serde_json::json!({"version":12,"relational_stages":true,"dag_version":1,"artifact_version":1}))}))
        .route("/rpc/v12/tasks/deploy",post(deploy12))
        .route("/rpc/v13/info",get(||async{Json(serde_json::json!({"version":13,"partitioned_relational_stages":true,"dag_version":2,"artifact_version":2,"max_partitions":32}))}))
        .route("/rpc/v13/tasks/deploy",post(deploy13))
        .route("/rpc/v20/info",get(||async{Json(serde_json::json!({"version":20,"streaming_relational":true,"plan_wire_versions":[1,2,3,4,5,6],"checkpoint_payloads":[4,5,6,7,8,9]}))}))
        .route("/rpc/v20/tasks/deploy",post(deploy20))
        .route("/rpc/v20/recovery/descriptor",post(descriptor20))
        .route("/rpc/v21/info",get(||async{Json(serde_json::json!({"version":21,"multi_source_streaming":true,"plan_wire_versions":[6],"checkpoint_payloads":[9],"max_sources":64,"frame_limit":channel::FRAME_LIMIT,"capacity_bytes":channel::CAPACITY}))}))
        .route("/rpc/v21/tasks/deploy",post(deploy21))
        .route("/rpc/v22/info",get(||async{Json(serde_json::json!({"version":22,"relational_event_time":true,"plan_wire_versions":[7],"checkpoint_payloads":[10,11],"data_protocol":21}))}))
        .route("/rpc/v22/tasks/deploy",post(deploy22))
        .route("/rpc/v22/recovery/descriptor",post(descriptor22))
        .route("/rpc/v23/info",get(||async{Json(serde_json::json!({"version":23,"relational_batch_windows":true,"profile":7,"dag_version":7,"artifact_version":7,"journal_version":11,"plan_wire_versions":[7],"checkpoint_payloads":[11],"max_partitions":32}))}))
        .route("/rpc/v23/tasks/deploy",post(deploy23))
        .route("/rpc/v24/info",get(||async{Json(serde_json::json!({"version":24,"incremental_joins":true,"plan_wire_versions":[8],"checkpoint_payloads":[12],"data_protocol":21}))}))
        .route("/rpc/v24/tasks/deploy",post(deploy24))
        .route("/rpc/v24/recovery/descriptor",post(descriptor24))
        .route("/rpc/v25/info",get(||async{Json(crate::change_wire::capabilities())}))
        .route("/rpc/v25/tasks/deploy",post(deploy25))
        .route("/rpc/v25/recovery/descriptor",post(descriptor25))
        .route("/rpc/v26/info",get(||async{Json(crate::change_wire::durable_capabilities())}))
        .route("/rpc/v26/tasks/deploy",post(deploy26))
        .route("/rpc/v27/info",get(||async{Json(crate::change_wire::network_capabilities())}))
        .route("/rpc/v27/tasks/deploy",post(deploy27))
        .route("/rpc/v21/tasks/{id}/exchange",post(exchange21))
        .route("/rpc/v21/tasks/{id}/pull",post(pull21))
        .route("/rpc/v21/tasks/{id}/initialize",post(initialize21))
        .route("/rpc/v21/tasks/{id}/barrier",post(barrier21))
        .route("/rpc/v19/info",get(||async{Json(serde_json::json!({"version":19,"cumulate_windows":true,"plan_wire_versions":[1,2,3,4,5]}))}))
        .route("/rpc/v19/tasks/deploy",post(deploy19))
        .route("/rpc/v19/recovery/descriptor",post(descriptor19))
        .route("/rpc/v18/info",get(||async{Json(serde_json::json!({"version":18,"savepoint_disposal":true,"maintenance_log":1}))}))
        .route("/rpc/v18/tasks/{id}/dispose-savepoint",post(dispose_savepoint18))
        .route("/rpc/v17/info",get(||async{Json(serde_json::json!({"version":17,"parallel_distinct":true,"dag_version":6,"artifact_version":6,"profile":6,"plan_wire_versions":[2,3,4],"checkpoint_payloads":[6,7,8],"max_partitions":32}))}))
        .route("/rpc/v17/tasks/deploy",post(deploy17))
        .route("/rpc/v17/recovery/descriptor",post(descriptor17))
        .route("/rpc/v16/info",get(||async{Json(serde_json::json!({"version":16,"shared_relational":true,"plan_wire_version":4,"checkpoint_payload":8,"dag_version":5,"artifact_version":5,"cut_version":3,"max_partitions":32}))}))
        .route("/rpc/v16/tasks/deploy",post(deploy16))
        .route("/rpc/v16/recovery/descriptor",post(descriptor16))
        .route("/rpc/v15/info",get(||async{Json(serde_json::json!({"version":15,"union_relational":true,"plan_wire_version":3,"checkpoint_payload":7,"dag_version":4,"artifact_version":4,"max_partitions":32}))}))
        .route("/rpc/v15/tasks/deploy",post(deploy15))
        .route("/rpc/v15/recovery/descriptor",post(descriptor15))
        .route("/rpc/v14/info",get(||async{Json(serde_json::json!({"version":14,"broadcast_relational_stages":true,"dag_version":3,"artifact_version":3,"max_partitions":32}))}))
        .route("/rpc/v14/tasks/deploy",post(deploy14))
        .route("/rpc/v11/info",get(||async{Json(serde_json::json!({"version":11,"relational_batch":true,"plan_wire_version":2,"checkpoint_payload":6}))}))
        .route("/rpc/v11/tasks/deploy",post(deploy11))
        .route("/rpc/v11/tasks/{id}/resources",post(resources11))
        .route("/rpc/v11/recovery/descriptor",post(descriptor11))
        .route("/rpc/v7/info",get(||async {Json(serde_json::json!({"version":7,"durable_jobs":true,"genesis_source":1,"pre_input_checkpoint":true,"reconcile_only":true}))}))
        .route("/rpc/v7/tasks/deploy",post(deploy7))
        .route("/rpc/v8/info",get(||async{Json(serde_json::json!({"version":8,"hash_partition_sets":true,"hash_version":1,"max_partitions":32}))}))
        .route("/rpc/v8/tasks/deploy",post(deploy8))
        .route("/rpc/v9/info",get(||async{Json(serde_json::json!({"version":9,"materialized_batch":true,"split_version":1}))}))
        .route("/rpc/v9/tasks/deploy",post(deploy9))
        .route("/rpc/v10/info",get(||async{Json(serde_json::json!({"version":10,"sql_batch_parallelism":true,"dag_version":1}))}))
        .route("/rpc/v10/tasks/deploy",post(deploy10))
        .route("/rpc/v8/tasks/{id}/resources",post(resources8))
        .route(
            "/rpc/v6/info",
            get(|| async { Json(serde_json::json!({"version":6,"batch_retirement":true})) }),
        )
        .route("/rpc/v6/tasks/{id}/retire", post(retire))
        .route("/rpc/v5/info", get(info_v5))
        .route("/rpc/v5/tasks/deploy", post(deploy_batch))
        .route("/rpc/v5/tasks/{id}/resources", post(resources5))
        .route("/rpc/v4/info", get(info_v4))
        .route("/rpc/v4/tasks/{id}/resources", post(resources))
        .route("/rpc/v3/info", get(info_v3))
        .route("/rpc/v3/tasks/deploy", post(deploy_stage3))
        .route("/rpc/v3/tasks/{id}/exchange", post(exchange3))
        .route("/rpc/v3/tasks/{id}/pull", post(pull3))
        .route("/rpc/v2/info", get(info_v2))
        .route("/rpc/v2/tasks/deploy", post(deploy_stage))
        .route("/rpc/v2/tasks/{id}/exchange", post(exchange_stage))
        .route("/rpc/v2/tasks/{id}/pull", post(pull))
        .route("/rpc/v1/info", get(info))
        .route("/rpc/v1/tasks/deploy", post(deploy))
        .route("/rpc/v1/tasks/{id}/exchange", post(exchange))
        .route("/rpc/v1/recovery/descriptor", post(descriptor))
        .layer(DefaultBodyLimit::max(QUEUE_BYTES))
        .with_state(worker.clone());
    let listener = tokio::net::TcpListener::bind(address).await?;
    println!("Lume Worker http://{}", listener.local_addr()?);
    let watcher = tokio::spawn({
        let worker = worker.clone();
        async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                worker.reap_admissions();
                let tasks: Vec<_> = worker.tasks.lock().unwrap().values().cloned().collect();
                for task in tasks {
                    let mut s = task.state.lock().unwrap();
                    task.expire(&mut s);
                }
            }
        }
    });
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    worker.shutting_down.store(true, Ordering::Release);
    let tasks: Vec<_> = worker.tasks.lock().unwrap().values().cloned().collect();
    for task in &tasks {
        task.request_cancel();
        task.changed.notify_all();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while tasks.iter().any(|task| !task.state.lock().unwrap().done) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    watcher.abort();
    Ok(())
}

async fn info_v2() -> Json<serde_json::Value> {
    Json(
        serde_json::json!({"version":2,"frame_limit":channel::FRAME_LIMIT,"capacity_bytes":channel::CAPACITY}),
    )
}
async fn exchange_stage(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Exchange>,
) -> std::result::Result<Json<StageReceipt>, RpcError> {
    if request.command.is_some() {
        return Err(Error::unsupported("pipeline snapshots require distributed Barriers").into());
    }
    let task = worker.task(&id, &request.identity)?;
    let receipt = exchange(State(worker), Path(id), Json(request)).await?.0;
    Ok(Json(StageReceipt {
        receipt,
        channel: task.channel.as_ref().map(|channel| channel.stats()),
    }))
}
async fn pull(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Pull>,
) -> std::result::Result<Response, RpcError> {
    let task = worker.task(
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    if task.pipeline_version == 30 {
        return Err(Error::unsupported("admission30 data requires v30 pull").into());
    }
    {
        let mut state = task.state.lock().unwrap();
        task.expire(&mut state);
        if state.expired {
            return Err(conflict("producer lease expired").into());
        }
    }
    let channel = task
        .channel
        .as_ref()
        .ok_or_else(|| Error::validation("attempt has no Source data channel"))?;
    Ok(match channel.pull(&request)? {
        Some(frame) => (
            [("content-type", "application/vnd.lume.arrow-channel-v2")],
            frame.as_ref().clone(),
        )
            .into_response(),
        None => StatusCode::NO_CONTENT.into_response(),
    })
}

async fn info_v3() -> Json<serde_json::Value> {
    Json(
        serde_json::json!({"version":3,"frame_limit":channel::FRAME_LIMIT,"capacity_bytes":channel::CAPACITY}),
    )
}
async fn info_v4() -> Json<serde_json::Value> {
    Json(serde_json::json!({"version":4,"resources":true}))
}
async fn info_v5() -> Json<serde_json::Value> {
    Json(serde_json::json!({"version":5,"blocking_forward":true,"computed_columns":true}))
}
async fn deploy_batch(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v5::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    let plan: lume_core::PhysicalPlan = request.base.plan.clone().into();
    if request.version != 5
        || plan.mode != ExecutionMode::Batch
        || plan.boundedness != Boundedness::Bounded
        || request.base.checkpoint_root.is_none()
    {
        return Err(Error::validation("v5 requires a durable bounded batch").into());
    }
    if matches!(request.stage, v5::Stage::RestoreFinal) {
        let location = request
            .base
            .restore_from
            .as_deref()
            .ok_or_else(|| Error::validation("Final restore path is missing"))?;
        if !lume_engine::checkpoint::read(location)?.terminal {
            return Err(Error::unsupported("blocking layout only restores Final decisions").into());
        }
    } else if request.base.restore_from.is_some() {
        return Err(Error::validation("new batch stage cannot restore nonterminal state").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    Ok(Json(deploy_inner(
        &worker,
        request.base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: None,
        },
        5,
        Some(KernelStage::Legacy(request.stage, None).into()),
        None,
    )?))
}
async fn deploy10(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v10::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    let plan: PhysicalPlan = request.base.plan.clone().into();
    if request.version != 10
        || !(2..=32).contains(&request.parallelism)
        || plan.mode != ExecutionMode::Batch
        || plan.boundedness != Boundedness::Bounded
        || request.base.checkpoint_root.is_none()
    {
        return Err(Error::validation(
            "v10 requires bounded batch, durable root and SQL parallelism 2..32",
        )
        .into());
    }
    let stage = match &request.stage {
        v10::Stage::Produce { hash } => {
            if request.base.restore_from.is_some() {
                return Err(Error::validation("SQL Source cannot restore Final").into());
            }
            let hash = hash.decode(&lume_engine::shuffle::source_schema(&plan))?;
            KernelStage::Legacy(v5::Stage::Produce, Some(hash))
        }
        v10::Stage::Compute { spec } => {
            if request.base.restore_from.is_some() || spec.version != 1 || !valid_id(&spec.producer)
            {
                return Err(Error::validation("invalid SQL compute specification").into());
            }
            let hash = spec
                .hash
                .decode(&lume_engine::shuffle::source_schema(&plan))?;
            BatchDag::partitioned(&plan, &hash)?;
            if matches!(spec.stage,v9::Stage::Partition{partition} if partition>=hash.partitions) {
                return Err(Error::validation("invalid SQL compute partition").into());
            }
            KernelStage::Partitioned(spec.clone())
        }
        v10::Stage::RestoreFinal => {
            let location = request
                .base
                .restore_from
                .as_deref()
                .ok_or_else(|| Error::validation("SQL Final restore location missing"))?;
            if !lume_engine::checkpoint::read(location)?.terminal {
                return Err(Error::unsupported("SQL batch restores Final only").into());
            }
            KernelStage::Legacy(v5::Stage::RestoreFinal, None)
        }
    };
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    Ok(Json(deploy_inner(
        &worker,
        request.base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: None,
        },
        5,
        Some(KernelSpec {
            parallelism: request.parallelism,
            stage,
        }),
        None,
    )?))
}
async fn deploy9(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v9::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    let plan: PhysicalPlan = request.base.plan.clone().into();
    let hash = request
        .spec
        .hash
        .decode(&lume_engine::shuffle::source_schema(&plan))?;
    if request.version != 9
        || request.spec.version != 1
        || request.base.restore_from.is_some()
        || request.base.checkpoint_root.is_none()
        || !valid_id(&request.spec.producer)
    {
        return Err(Error::validation("invalid partition task envelope").into());
    }
    PartitionComputePlan::build(&plan, &hash)?;
    if matches!(&request.spec.stage,v9::Stage::Partition{partition} if *partition>=hash.partitions)
    {
        return Err(Error::validation("invalid partition ordinal").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    Ok(Json(deploy_inner(
        &worker,
        request.base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: None,
        },
        5,
        Some(KernelStage::Partitioned(request.spec).into()),
        None,
    )?))
}
async fn deploy8(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v8::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    let plan: PhysicalPlan = request.base.plan.clone().into();
    let hash = request
        .hash
        .decode(&lume_engine::shuffle::source_schema(&plan))?;
    if request.version != 8
        || plan.mode != ExecutionMode::Batch
        || plan.boundedness != Boundedness::Bounded
        || request.base.checkpoint_root.is_none()
        || request.base.restore_from.is_some()
        || matches!(request.stage, v5::Stage::RestoreFinal)
        || request.base.config.memory_limit_bytes < 1024 * 1024
    {
        return Err(Error::validation("v8 needs a bounded hash batch without restore").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    Ok(Json(deploy_inner(
        &worker,
        request.base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: None,
        },
        5,
        Some(KernelStage::Legacy(request.stage, Some(hash)).into()),
        None,
    )?))
}
async fn resources8(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(identity): Json<Identity>,
) -> std::result::Result<Json<v8::Resources>, RpcError> {
    let task = worker.task(&id, &identity)?;
    let hash_shuffle = task.state.lock().unwrap().hash_shuffle.clone();
    Ok(Json(v8::Resources {
        version: 8,
        hash_shuffle,
    }))
}
async fn retire(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(identity): Json<Identity>,
) -> std::result::Result<Json<v6::Retirement>, RpcError> {
    let task = worker.task(&id, &identity)?;
    if task.pipeline_version == 30 {
        return Err(Error::unsupported("admission30 retirement must revoke its ticket").into());
    }
    Ok(Json(v6::Retirement {
        version: 6,
        done: task.retire(),
    }))
}
async fn deploy7(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v7::Deployment<StageDeployment>>,
) -> std::result::Result<Json<Info>, RpcError> {
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let validate =
        |base: &Deployment, options: &v7::Options| -> Result<lume_engine::ExecutionOptions> {
            let decoded = options.decode()?;
            let plan: PhysicalPlan = base.plan.clone().into();
            if base.checkpoint_root.is_none()
                || (options.reconcile_only
                    && (base.restore_from.is_none()
                        || options.initial_checkpoint
                        || options.stop_before_input.is_some()))
            {
                return Err(Error::validation("invalid durable execution options"));
            }
            if (options.initial_checkpoint || options.stop_before_input.is_some())
                && plan.mode != ExecutionMode::Streaming
            {
                return Err(Error::validation(
                    "pre-input checkpoints require streaming mode",
                ));
            }
            Ok(decoded)
        };
    match request {
        v7::Deployment::Whole { base, options } => {
            let options = validate(&base, &options)?;
            Ok(Json(deploy_inner(
                &worker,
                *base,
                None,
                AdmissionPlan {
                    fingerprint,
                    actual: None,
                },
                1,
                None,
                Some(options),
            )?))
        }
        v7::Deployment::Pipeline { stage, options } => {
            if stage.version != 3
                || options.reconcile_only
                || (matches!(stage.stage, Stage::Compute { .. })
                    && (options.initial_checkpoint
                        || options.pin_source
                        || options.stop_before_input.is_some()))
            {
                return Err(Error::validation(
                    "durable pipeline requires a v3 graph and Source-side cuts",
                )
                .into());
            }
            let options = validate(&stage.base, &options)?;
            deploy_stage_options(worker, stage, Some(options), Some(fingerprint), None)
        }
    }
}
async fn resources5(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(identity): Json<Identity>,
) -> std::result::Result<Json<v5::Resources>, RpcError> {
    let task = worker.task(&id, &identity)?;
    let s = task.state.lock().unwrap();
    Ok(Json(v5::Resources {
        version: 5,
        sort: s.sort.clone(),
        shuffle: s.shuffle.clone(),
    }))
}
async fn resources(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(identity): Json<Identity>,
) -> std::result::Result<Json<v4::Resources>, RpcError> {
    let task = worker.task(&id, &identity)?;
    let sort = task.state.lock().unwrap().sort.clone();
    Ok(Json(v4::Resources { version: 4, sort }))
}
async fn exchange3(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<v3::Control>,
) -> std::result::Result<Json<channel::Receipt3>, RpcError> {
    if request.request.command.is_some() {
        return Err(Error::validation("v3 command must use its correlated envelope").into());
    }
    let task = worker.task(&id, &request.request.identity)?;
    if task.pipeline_version == 30 {
        return Err(Error::unsupported("admission30 task reports require v30 status").into());
    }
    if task.pipeline_version == 21 {
        return Err(Error::unsupported("multi-Source control requires v21").into());
    }
    if task.pipeline_version == 2 && request.command.is_some() {
        return Err(Error::unsupported("v2 pipeline has no Barrier support").into());
    }
    let (receipt, correlations) = exchange_inner(&worker, &id, request.request, request.command)?;
    Ok(Json(channel::Receipt3 {
        receipt,
        correlations,
        channel: task.channel.as_ref().map(|channel| channel.stats()),
    }))
}
async fn pull3(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Pull>,
) -> std::result::Result<Response, RpcError> {
    let task = worker.task(
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    if task.pipeline_version != 3 {
        return Err(Error::validation("attempt is not a v3 Source").into());
    }
    pull(State(worker), Path(id), Json(request)).await
}

async fn deploy11(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v11::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let (base, plan) = request.decode()?;
    let config = base.config()?;
    LocalRuntime.validate_execution(&plan, &config)?;
    validate_mode(&plan, &config)?;
    if config.checkpoint_interval_ms.is_some() {
        return Err(Error::validation(
            "relational batch requires matching batch configuration without periodic checkpoints",
        )
        .into());
    }
    Ok(Json(deploy_inner(
        &worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: None,
        },
        11,
        Some(KernelStage::Relational(Box::new(plan)).into()),
        None,
    )?))
}
async fn resources11(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(identity): Json<Identity>,
) -> std::result::Result<Json<v11::Resources>, RpcError> {
    let task = worker.task(&id, &identity)?;
    let joins = task.state.lock().unwrap().joins.clone();
    Ok(Json(v11::Resources { version: 11, joins }))
}
async fn descriptor11(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    if descriptor.plan.contains_union() || descriptor.plan.contains_shared() {
        return Err(Error::unsupported("UNION recovery requires v15").into());
    }
    Ok(Json(v11::Descriptor {
        version: 11,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}

async fn deploy12(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v12::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 12 {
        return Err(Error::unsupported("unknown relational Stage version").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    deploy_relation(
        &worker,
        request.base.decode()?,
        request.action,
        1,
        fingerprint,
        12,
        RelBatchLayout::Hash,
    )
}
async fn deploy13(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v13::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 13 || !(2..=32).contains(&request.parallelism) {
        return Err(Error::validation("v13 requires relational parallelism 2..32").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    deploy_relation(
        &worker,
        request.base.decode()?,
        request.action,
        request.parallelism,
        fingerprint,
        13,
        RelBatchLayout::Hash,
    )
}
async fn deploy17(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v17::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 17 || request.profile != 6 || !(2..=32).contains(&request.parallelism) {
        return Err(
            Error::validation("v17 requires DISTINCT profile 6 and parallelism 2..32").into(),
        );
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let layout = match request.layout {
        v17::Layout::Hash => RelBatchLayout::HashDistinct,
        v17::Layout::Broadcast => RelBatchLayout::BroadcastDistinct,
    };
    deploy_relation(
        &worker,
        request.base.decode()?,
        request.action,
        request.parallelism,
        fingerprint,
        17,
        layout,
    )
}
async fn descriptor17(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    Ok(Json(v11::Descriptor {
        version: 17,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}
async fn deploy16(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v16::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 16 || !(1..=32).contains(&request.parallelism) {
        return Err(Error::validation("v16 requires shared parallelism 1..32").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let (base, plan) = request.base.decode()?;
    let layout = match request.layout {
        v16::Layout::Hash => RelBatchLayout::Hash,
        v16::Layout::Broadcast => RelBatchLayout::Broadcast,
    };
    if let Some(action) = request.action {
        deploy_relation(
            &worker,
            (base, plan),
            action,
            request.parallelism,
            fingerprint,
            16,
            layout,
        )
    } else {
        worker.instance(&base.worker_instance)?;
        let config = base.config()?;
        if request.parallelism != 1
            || config.parallelism != 1
            || config.checkpoint_interval_ms.is_some()
            || layout != RelBatchLayout::Hash
        {
            return Err(Error::validation(
                "whole shared plan requires parallelism 1 and no periodic checkpoints",
            )
            .into());
        }
        LocalRuntime.validate_execution(&plan, &config)?;
        validate_mode(&plan, &config)?;
        Ok(Json(deploy_inner(
            &worker,
            base,
            None,
            AdmissionPlan {
                fingerprint,
                actual: None,
            },
            16,
            Some(KernelStage::Relational(Box::new(plan)).into()),
            None,
        )?))
    }
}
async fn descriptor16(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    Ok(Json(v11::Descriptor {
        version: 16,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}
async fn deploy15(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v15::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 15 || !(1..=32).contains(&request.parallelism) {
        return Err(Error::validation("v15 requires UNION parallelism 1..32").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let (base, plan) = request.base.decode()?;
    let layout = match request.layout {
        v15::Layout::Hash => RelBatchLayout::Hash,
        v15::Layout::Broadcast => RelBatchLayout::Broadcast,
    };
    if let Some(action) = request.action {
        deploy_relation(
            &worker,
            (base, plan),
            action,
            request.parallelism,
            fingerprint,
            15,
            layout,
        )
    } else {
        worker.instance(&base.worker_instance)?;
        let config = base.config()?;
        if request.parallelism != 1
            || config.parallelism != 1
            || config.checkpoint_interval_ms.is_some()
            || layout != RelBatchLayout::Hash
        {
            return Err(Error::validation(
                "whole UNION requires parallelism 1 and no periodic checkpoints",
            )
            .into());
        }
        LocalRuntime.validate_execution(&plan, &config)?;
        validate_mode(&plan, &config)?;
        Ok(Json(deploy_inner(
            &worker,
            base,
            None,
            AdmissionPlan {
                fingerprint,
                actual: None,
            },
            15,
            Some(KernelStage::Relational(Box::new(plan)).into()),
            None,
        )?))
    }
}
async fn descriptor15(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    if descriptor.plan.contains_shared() {
        return Err(Error::unsupported("shared recovery requires v16").into());
    }
    Ok(Json(v11::Descriptor {
        version: 15,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}
async fn deploy14(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v14::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 14 || !(1..=32).contains(&request.parallelism) {
        return Err(Error::validation("v14 requires broadcast parallelism 1..32").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    deploy_relation(
        &worker,
        request.base.decode()?,
        request.action,
        request.parallelism,
        fingerprint,
        14,
        RelBatchLayout::Broadcast,
    )
}
fn deploy_relation(
    worker: &Arc<Worker>,
    decoded: (Deployment, PhysicalPlan),
    action: lume_engine::rel_stage::Action,
    parallelism: u16,
    fingerprint: [u8; 32],
    version: u32,
    layout: RelBatchLayout,
) -> std::result::Result<Json<Info>, RpcError> {
    let (base, plan) = decoded;
    worker.instance(&base.worker_instance)?;
    let mut config = base.config()?;
    config.parallelism = usize::from(parallelism);
    if [
        &base.worker_instance,
        &base.coordinator_id,
        &base.attempt_id,
        &base.job_id,
    ]
    .iter()
    .any(|id| !valid_id(id) || id.contains('.'))
    {
        return Err(Error::validation("invalid relational Stage identity").into());
    }
    lume_engine::rel_stage::validate_layout(&plan, &config, layout)?;
    validate_mode(&plan, &config)?;
    if base.checkpoint_root.is_none()
        || (base.restore_from.is_some()
            != matches!(action, lume_engine::rel_stage::Action::RestoreFinal))
        || config.checkpoint_interval_ms.is_some()
    {
        return Err(Error::validation("relational stages require durable root and no task-level restore or periodic checkpoints").into());
    }
    let graph = RelBatchPlan::build_layout(&plan, config.parallelism, layout)?;
    if let lume_engine::rel_stage::Action::Execute {
        stage,
        inputs,
        generation,
    } = &action
        && ((!valid_id(generation) || generation.contains('.'))
            || inputs
                .iter()
                .any(|i| !valid_id(&i.attempt) || i.attempt.contains('.'))
            || inputs.iter().map(|i| i.stage).collect::<Vec<_>>() != graph.parents(*stage)?)
    {
        return Err(Error::validation("invalid relational Stage ports or identities").into());
    }
    Ok(Json(deploy_inner(
        worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: None,
        },
        version,
        Some(KernelSpec {
            parallelism,
            stage: KernelStage::RelationStage(Box::new(plan), action, layout),
        }),
        None,
    )?))
}

async fn dispose_savepoint18(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<v18::Dispose>,
) -> std::result::Result<Json<v18::Disposed>, RpcError> {
    if request.version != 18 {
        return Err(Error::validation("savepoint disposal requires v18").into());
    }
    let task = worker.task(&id, &request.identity)?;
    {
        let mut state = task.state.lock().unwrap();
        task.expire(&mut state);
        if state.expired {
            return Err(Error::new(
                ErrorCode::Conflict,
                "checkpoint maintenance owner has retired",
            )
            .into());
        }
    }
    let handle = task
        .maintenance
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| Error::unsupported("task has no checkpoint maintenance handle"))?;
    let report =
        tokio::task::spawn_blocking(move || handle.dispose(&request.location, &request.key))
            .await
            .map_err(io_error)??;
    Ok(Json(report.into()))
}

async fn deploy19(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v19::Deployment<Stage>>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    if request.version != 19 || !(1..=32).contains(&request.parallelism) {
        return Err(Error::validation("invalid v19 deployment version or parallelism").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let plan = request.base.plan.clone().decode()?;
    if !matches!(request.base.plan, lume_engine::plan_wire::Plan::V5(_)) {
        return Err(
            Error::validation("v19 flat admission requires explicit CUMULATE plan 5").into(),
        );
    }
    let base = request.base.carrier();
    let options = request
        .options
        .as_ref()
        .map(|o| -> Result<_> {
            if base.checkpoint_root.is_none()
                || o.reconcile_only
                    && (base.restore_from.is_none()
                        || o.initial_checkpoint
                        || o.stop_before_input.is_some())
                || (o.initial_checkpoint || o.stop_before_input.is_some())
                    && plan.mode != ExecutionMode::Streaming
            {
                return Err(Error::validation("invalid extended-plan durable options"));
            }
            o.decode()
        })
        .transpose()?;
    if let Some(stage) = request.pipeline {
        if request.batch.is_some()
            || request.parallelism != 1
            || options.as_ref().is_some_and(|o| o.reconcile_only)
            || matches!(stage, Stage::Compute { .. })
                && options.as_ref().is_some_and(|o| {
                    o.initial_checkpoint || o.pin_source || o.stop_before_input.is_some()
                })
        {
            return Err(Error::validation("invalid CUMULATE pipeline execution options").into());
        }
        return deploy_stage_options(
            worker,
            StageDeployment {
                version: 3,
                base,
                stage,
            },
            options,
            Some(fingerprint),
            Some(plan),
        );
    }
    let config = base.config()?;
    let batch=request.batch.map(|batch|->Result<KernelSpec>{
        if plan.mode!=ExecutionMode::Batch || plan.boundedness!=Boundedness::Bounded || base.checkpoint_root.is_none() || options.is_some() {return Err(Error::validation("CUMULATE blocking execution requires a durable bounded batch"));}
        let stage=match batch {
            v19::Batch::Legacy{stage,hash}=>{
                if matches!(stage,v5::Stage::RestoreFinal) {
                    if hash.is_some() || !lume_engine::checkpoint::read(base.restore_from.as_deref().ok_or_else(||Error::validation("missing Final restore"))?)?.terminal {return Err(Error::validation("extended batch restores Final only"));}
                } else if base.restore_from.is_some(){return Err(Error::validation("new batch stage cannot carry restore"));}
                KernelStage::Legacy(stage,hash.map(|h|h.decode(&lume_engine::shuffle::source_schema(&plan))).transpose()?)
            }
            v19::Batch::Partitioned{spec}=>{
                if spec.version!=1 || !valid_id(&spec.producer) || base.restore_from.is_some(){return Err(Error::validation("invalid extended partition specification"));}
                let hash=spec.hash.decode(&lume_engine::shuffle::source_schema(&plan))?;
                BatchDag::partitioned(&plan,&hash)?;
                if matches!(spec.stage,v9::Stage::Partition{partition} if partition>=hash.partitions){return Err(Error::validation("invalid extended partition ordinal"));}
                KernelStage::Partitioned(spec)
            }
        };
        Ok(KernelSpec{parallelism:request.parallelism,stage})
    }).transpose()?;
    if batch.is_none() {
        if request.parallelism != 1 {
            return Err(Error::validation("whole CUMULATE execution has parallelism one").into());
        }
        LocalRuntime.validate_execution(&plan, &config)?;
    }
    Ok(Json(deploy_inner(
        &worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: Some(plan),
        },
        1,
        batch,
        options,
    )?))
}
fn binding21(binding: &Binding21, base: &Deployment, leaf: usize) -> Result<()> {
    if binding.job_id != base.job_id
        || binding.coordinator_id != base.coordinator_id
        || binding.edge_id != format!("stream-input-{leaf}")
        || !valid_id(&binding.producer_attempt)
        || !valid_id(&binding.consumer_attempt)
        || !valid_id(&binding.producer_instance)
        || !valid_id(&binding.consumer_instance)
        || binding.producer_instance == binding.consumer_instance
        || binding.producer_attempt == binding.consumer_attempt
    {
        return Err(Error::validation("invalid multi-Source edge binding"));
    }
    Ok(())
}
type Binding21 = channel::Binding;
async fn deploy21(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::multi_wire::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    deploy_multi(worker, request, 21).await
}
async fn deploy_multi(
    worker: Arc<Worker>,
    request: crate::multi_wire::Deployment,
    version: u32,
) -> std::result::Result<Json<Info>, RpcError> {
    deploy_multi_inner(worker, request, version)
}
fn deploy_multi_inner(
    worker: Arc<Worker>,
    request: crate::multi_wire::Deployment,
    version: u32,
) -> std::result::Result<Json<Info>, RpcError> {
    use crate::multi_wire::Stage as Multi;
    worker.instance(&request.base.worker_instance)?;
    if request.version != version
        || !matches!(
            (&request.base.plan, version),
            (lume_engine::plan_wire::Plan::V6(_), 21)
                | (lume_engine::plan_wire::Plan::V7(_), 22)
                | (lume_engine::plan_wire::Plan::V8(_), 24)
                | (lume_engine::plan_wire::Plan::V9(_), 27)
        )
    {
        return Err(Error::validation("multi-Source deployment plan/profile mismatch").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let plan = request.base.plan.clone().decode()?;
    let graph = if version == 27 {
        ExecutionGraph::changing_inputs(&plan)?
    } else {
        ExecutionGraph::streaming_inputs(&plan)?
    };
    let count = graph.exchanges.len();
    let base = request.base.carrier();
    match &request.stage {
        Multi::Source { leaf, binding } => {
            let index = usize::from(*leaf);
            if index >= count {
                return Err(Error::validation("unknown multi-Source leaf").into());
            }
            binding21(binding, &base, index)?;
            if binding.producer_instance != base.worker_instance
                || binding.producer_attempt != base.attempt_id
            {
                return Err(conflict("Source deployment differs from its edge owner").into());
            }
        }
        Multi::Compute { inputs } => {
            if inputs.len() != count {
                return Err(Error::validation("Compute Source vector width mismatch").into());
            }
            let mut attempts = std::collections::BTreeSet::new();
            for (i, source) in inputs.iter().enumerate() {
                if usize::from(source.leaf) != i
                    || !attempts.insert(&source.binding.producer_attempt)
                {
                    return Err(Error::validation(
                        "invalid Source endpoint order or duplicate attempt",
                    )
                    .into());
                }
                binding21(&source.binding, &base, i)?;
                if source.binding.consumer_instance != base.worker_instance
                    || source.binding.consumer_attempt != base.attempt_id
                {
                    return Err(conflict("Compute deployment differs from its edge owner").into());
                }
                let url = reqwest::Url::parse(&source.producer_url).map_err(io_error)?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.path() != "/"
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || !url.username().is_empty()
                    || url.password().is_some()
                {
                    return Err(Error::validation(
                        "multi-Source endpoint must be an HTTP(S) origin",
                    )
                    .into());
                }
            }
        }
    }
    LocalRuntime.validate_execution(&plan, &base.config()?)?;
    let options = request
        .options
        .as_ref()
        .map(|o| -> Result<_> {
            if base.checkpoint_root.is_none() || o.reconcile_only {
                return Err(Error::validation(
                    "multi-Source durable options require storage and execution",
                ));
            }
            o.decode()
        })
        .transpose()?;
    if version == 27 {
        let o = options
            .as_ref()
            .ok_or_else(|| Error::validation("network changes require lifecycle options"))?;
        if !o.pin_source || base.config()?.memory_limit_bytes / count / 16 < 65536 {
            return Err(Error::validation(
                "network changes require pinned Sources and 64 KiB per reader",
            )
            .into());
        }
        LocalRuntime.validate_change_task_deployment(&plan, &base.config()?, &base.context(), o)?;
    }
    Ok(Json(deploy_inner(
        &worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: Some(plan),
        },
        21,
        Some(KernelStage::Multi(request.stage).into()),
        options,
    )?))
}
async fn exchange21(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<v3::Control>,
) -> std::result::Result<Json<channel::Receipt3>, RpcError> {
    let task = worker.task(&id, &request.request.identity)?;
    if task.pipeline_version != 21 || request.request.command.is_some() {
        return Err(Error::validation("attempt/control is not a v21 multi-Source task").into());
    }
    if task.channel.is_some() && request.command.is_some() {
        return Err(Error::validation("global snapshot commands target the Compute task").into());
    }
    let (receipt, correlations) = exchange_inner(&worker, &id, request.request, request.command)?;
    Ok(Json(channel::Receipt3 {
        receipt,
        correlations,
        channel: task.channel.as_ref().map(|c| c.stats()),
    }))
}
async fn pull21(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Pull>,
) -> std::result::Result<Response, RpcError> {
    let task = worker.task(
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    if task.pipeline_version != 21 || task.multi_source.is_none() {
        return Err(Error::validation("attempt is not a v21 Source").into());
    }
    pull(State(worker), Path(id), Json(request)).await
}
async fn initialize21(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::multi_wire::Initialize>,
) -> std::result::Result<Json<crate::multi_wire::SourceReply>, RpcError> {
    let task = worker.task(
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    let control = task
        .multi_source
        .as_ref()
        .ok_or_else(|| Error::validation("attempt has no v21 Source initializer"))?;
    Ok(Json(control.initialize(&request)?))
}
async fn barrier21(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::multi_wire::RequestBarrier>,
) -> std::result::Result<Json<crate::multi_wire::SourceReply>, RpcError> {
    let task = worker.task(
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    let control = task
        .multi_source
        .as_ref()
        .ok_or_else(|| Error::validation("attempt has no v21 Source Barrier controller"))?;
    Ok(Json(control.barrier(&request)?))
}

async fn deploy23(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::rel_time_wire::BatchDeployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 23
        || request.profile != 7
        || !(1..=32).contains(&request.parallelism)
        || !matches!(request.base.plan, lume_engine::plan_wire::Plan::V7(_))
    {
        return Err(Error::validation("v23 requires bounded window Plan7 and profile 7").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let plan = request.base.plan.clone().decode()?;
    if plan.mode != ExecutionMode::Batch {
        return Err(Error::validation("v23 requires batch mode").into());
    }
    let mut layout = match request.layout {
        v17::Layout::Hash => RelBatchLayout::Hash,
        v17::Layout::Broadcast => RelBatchLayout::Broadcast,
    };
    if request.parallel_distinct {
        layout = layout.with_parallel_distinct();
    }
    let base = request.base.carrier();
    deploy_relation(
        &worker,
        (base, plan),
        request.action,
        request.parallelism,
        fingerprint,
        23,
        layout,
    )
}

async fn deploy25(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::change_wire::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    tokio::task::spawn_blocking(move || {
        worker.instance(&request.base.worker_instance)?;
        if request.version != crate::change_wire::VERSION
            || !matches!(request.base.plan, lume_engine::plan_wire::Plan::V9(_))
        {
            return Err(Error::validation("v25 requires Plan9 changing SQL").into());
        }
        let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
        let plan = request.base.plan.clone().decode()?;
        let base = request.base.carrier();
        LocalRuntime.validate_change_task_submission(&plan, &base.config()?, &base.context())?;
        Ok(Json(deploy_inner(
            &worker,
            base,
            None,
            AdmissionPlan {
                fingerprint,
                actual: Some(plan),
            },
            1,
            None,
            None,
        )?))
    })
    .await
    .map_err(io_error)?
}
async fn descriptor25(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<crate::change_wire::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let d =
        tokio::task::spawn_blocking(move || LocalRuntime.recovery_descriptor(&request.location))
            .await
            .map_err(io_error)??;
    Ok(Json(crate::change_wire::Descriptor {
        version: crate::change_wire::VERSION,
        plan: lume_engine::plan_wire::Plan::encode(&d.plan)?,
        config: (&d.config).into(),
        state: (&d.config.state).into(),
        sql: d.sql,
    }))
}

async fn deploy27(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::multi_wire::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    tokio::task::spawn_blocking(move || deploy_multi_inner(worker, request, 27))
        .await
        .map_err(io_error)?
}

async fn deploy26(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::change_wire::DurableDeployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    tokio::task::spawn_blocking(move || {
        worker.instance(&request.base.worker_instance)?;
        if request.version != 26
            || !matches!(request.base.plan, lume_engine::plan_wire::Plan::V9(_))
        {
            return Err(Error::validation("v26 requires Plan9 durable SQL").into());
        }
        let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
        let plan = request.base.plan.clone().decode()?;
        let base = request.base.carrier();
        let options = request.options.decode()?;
        if !options.reconcile_only && !options.pin_source {
            return Err(Error::validation("durable change SQL requires pinned Sources").into());
        }
        LocalRuntime.validate_change_task_deployment(
            &plan,
            &base.config()?,
            &base.context(),
            &options,
        )?;
        Ok(Json(deploy_inner(
            &worker,
            base,
            None,
            AdmissionPlan {
                fingerprint,
                actual: Some(plan),
            },
            1,
            None,
            Some(options),
        )?))
    })
    .await
    .map_err(io_error)?
}

async fn deploy24(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::rel_time_wire::Deployment<crate::multi_wire::Stage>>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    if request.version != 24 || !matches!(request.base.plan, lume_engine::plan_wire::Plan::V8(_)) {
        return Err(Error::validation("v24 requires Plan8 streaming Join").into());
    }
    if let Some(stage) = &request.stage {
        return deploy_multi(
            worker,
            crate::multi_wire::Deployment {
                version: 24,
                base: request.base.clone(),
                stage: stage.clone(),
                options: request.options.clone(),
            },
            24,
        )
        .await;
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let plan = request.base.plan.clone().decode()?;
    let base = request.base.carrier();
    let options = request
        .options
        .as_ref()
        .map(|o| -> Result<_> {
            if base.checkpoint_root.is_none()
                || o.reconcile_only
                    && (base.restore_from.is_none()
                        || o.initial_checkpoint
                        || o.stop_before_input.is_some())
            {
                return Err(Error::validation("invalid event-time durable options"));
            }
            o.decode()
        })
        .transpose()?;
    LocalRuntime.validate_execution(&plan, &base.config()?)?;
    Ok(Json(deploy_inner(
        &worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: Some(plan),
        },
        1,
        None,
        options,
    )?))
}
async fn descriptor24(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    Ok(Json(v11::Descriptor {
        version: 24,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}

async fn deploy22(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::rel_time_wire::Deployment<crate::multi_wire::Stage>>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    if request.version != 22 || !matches!(request.base.plan, lume_engine::plan_wire::Plan::V7(_)) {
        return Err(Error::validation("v22 requires Plan7 relational event time").into());
    }
    if let Some(stage) = &request.stage {
        return deploy_multi(
            worker,
            crate::multi_wire::Deployment {
                version: 22,
                base: request.base.clone(),
                stage: stage.clone(),
                options: request.options.clone(),
            },
            22,
        )
        .await;
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let plan = request.base.plan.clone().decode()?;
    let base = request.base.carrier();
    let options = request
        .options
        .as_ref()
        .map(|o| -> Result<_> {
            if base.checkpoint_root.is_none()
                || o.reconcile_only
                    && (base.restore_from.is_none()
                        || o.initial_checkpoint
                        || o.stop_before_input.is_some())
            {
                return Err(Error::validation("invalid event-time durable options"));
            }
            o.decode()
        })
        .transpose()?;
    LocalRuntime.validate_execution(&plan, &base.config()?)?;
    Ok(Json(deploy_inner(
        &worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: Some(plan),
        },
        1,
        None,
        options,
    )?))
}
async fn descriptor22(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    Ok(Json(v11::Descriptor {
        version: 22,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}

async fn deploy20(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<v20::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    worker.instance(&request.base.worker_instance)?;
    if request.version != 20 || !matches!(request.base.plan, lume_engine::plan_wire::Plan::V6(_)) {
        return Err(Error::validation("v20 requires a streaming relational plan 6").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let plan = request.base.plan.clone().decode()?;
    let base = request.base.carrier();
    let options = request
        .options
        .as_ref()
        .map(|o| -> Result<_> {
            if base.checkpoint_root.is_none()
                || o.reconcile_only
                    && (base.restore_from.is_none()
                        || o.initial_checkpoint
                        || o.stop_before_input.is_some())
            {
                return Err(Error::validation(
                    "invalid streaming relational durable options",
                ));
            }
            o.decode()
        })
        .transpose()?;
    LocalRuntime.validate_execution(&plan, &base.config()?)?;
    Ok(Json(deploy_inner(
        &worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: Some(plan),
        },
        1,
        None,
        options,
    )?))
}
async fn descriptor20(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    if matches!(descriptor.plan.source, SourcePlan::Relational(_))
        && descriptor.plan.window.is_some()
    {
        return Err(Error::unsupported("relational event-time recovery requires v22").into());
    }
    Ok(Json(v11::Descriptor {
        version: 20,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}
async fn descriptor19(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<v11::Descriptor>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let descriptor = tokio::task::spawn_blocking(move || worker_descriptor(&request.location))
        .await
        .map_err(io_error)??;
    if descriptor.plan.is_streaming_relational() {
        return Err(Error::unsupported("streaming relational recovery requires v20").into());
    }
    Ok(Json(v11::Descriptor {
        version: 19,
        plan: lume_engine::plan_wire::Plan::encode(&descriptor.plan)?,
        config: (&descriptor.config).into(),
        state: (&descriptor.config.state).into(),
        sql: descriptor.sql,
    }))
}

async fn info30(State(worker): State<Arc<Worker>>) -> Json<serde_json::Value> {
    worker.reap_admissions();
    let mut value = crate::admission_wire::capabilities();
    value["tickets"] = worker.admissions.count().into();
    let tasks = worker.tasks.lock().unwrap();
    value["validating_tasks"] = tasks
        .values()
        .filter(|t| {
            t.validation_bytes.load(Ordering::Acquire) > 0
                && t.staged.as_ref().is_some_and(|c| !c.initialized())
        })
        .count()
        .into();
    value["validation_reserved_bytes"] = tasks
        .values()
        .map(|t| t.validation_bytes.load(Ordering::Acquire))
        .sum::<u64>()
        .into();
    Json(value)
}
async fn prepare30(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::admission_wire::Prepare>,
) -> std::result::Result<Json<crate::admission_wire::Ticket>, RpcError> {
    if request.version != 30 {
        return Err(Error::validation("prepare30 requires version30").into());
    }
    worker.instance(&request.identity.worker_instance)?;
    worker.reap_admissions();
    if worker.shutting_down.load(Ordering::Acquire) {
        return Err(Error::new(ErrorCode::ResourceExhausted, "Worker is shutting down").into());
    }
    Ok(Json(worker.admissions.prepare(request)?))
}
async fn deploy30(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::admission_wire::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    if request.version != 30 {
        return Err(Error::validation("admission30 deployment requires version30").into());
    }
    let d = &request.task;
    let p = d
        .placement
        .participants
        .get(d.task_id)
        .ok_or_else(|| Error::validation("unknown staged task"))?;
    worker.instance(&p.worker_instance)?;
    crate::stage_task::validate_shape(d)?;
    let hash: [u8; 32] = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let config = d.spec.config()?;
    let plan = d.spec.submission.plan.clone().decode()?;
    let base = Deployment {
        version: VERSION,
        worker_instance: p.worker_instance.clone(),
        coordinator_id: d.placement.coordinator_id.clone(),
        attempt_id: p.attempt_id.clone(),
        job_id: d.spec.job_id.clone(),
        plan: d.spec.submission.plan.kernel().clone(),
        config: d.spec.config.clone(),
        state: (&config.state).into(),
        checkpoint_root: Some(d.directory.clone()),
        restore_from: d.restore_from.clone(),
        sql: d.spec.submission.sql.clone(),
        checkpoint_retain: 3,
    };
    let info = worker.admissions.admit(d, hash, |previous| {
        if previous {
            let task = worker.task(
                &p.attempt_id,
                &Identity {
                    worker_instance: p.worker_instance.clone(),
                    coordinator_id: d.placement.coordinator_id.clone(),
                },
            )?;
            if task.cancelled() {
                return Err(conflict("admission task has retired"));
            }
        }
        deploy_inner(
            &worker,
            base,
            None,
            AdmissionPlan {
                fingerprint: hash,
                actual: Some(plan),
            },
            30,
            Some(KernelStage::StagedPending(Box::new(d.clone())).into()),
            None,
        )
        .map_err(|e| e.0)
    })?;
    Ok(Json(info))
}
async fn heartbeat30(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::stage_wire::Heartbeat>,
) -> std::result::Result<Json<crate::stage_wire::HeartbeatAck>, RpcError> {
    worker.instance(&request.identity.worker_instance)?;
    worker.reap_admissions();
    if request.attempts.is_empty()
        || request.attempts.len() > 256
        || request.attempts.iter().any(|id| !id.starts_with("a30-"))
    {
        return Err(Error::validation("invalid admission30 heartbeat").into());
    }
    let renewed = worker
        .admissions
        .renew(&request.attempts, &request.identity)?;
    for id in &renewed {
        if let Ok(task) = worker.task(id, &request.identity) {
            if task.pipeline_version != 30 {
                return Err(Error::validation("heartbeat task profile mismatch").into());
            }
            let mut state = task.state.lock().unwrap();
            task.expire(&mut state);
            if !state.expired && !task.cancel.load(Ordering::Acquire) {
                *task.lease.lock().unwrap() = Instant::now();
            }
        }
    }
    Ok(Json(crate::stage_wire::HeartbeatAck {
        version: 30,
        renewed: renewed.len(),
    }))
}
async fn retire30(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(identity): Json<Identity>,
) -> std::result::Result<Json<crate::admission_wire::Retirement>, RpcError> {
    worker.instance(&identity.worker_instance)?;
    if !id.starts_with("a30-") || !valid_id(&identity.coordinator_id) {
        return Err(Error::validation("invalid admission30 retirement identity").into());
    }
    worker.admissions.retire(&id, &identity)?;
    let (done, validating) = match worker.task(&id, &identity) {
        Ok(task) => {
            if task.pipeline_version != 30 {
                return Err(Error::unsupported("not an admission30 task").into());
            }
            let done = task.retire();
            (done, task.validation_bytes.load(Ordering::Acquire) > 0)
        }
        Err(e) if e.code == ErrorCode::NotFound => (true, false),
        Err(e) => return Err(e.into()),
    };
    Ok(Json(crate::admission_wire::Retirement {
        version: 30,
        fenced: true,
        done,
        validating,
    }))
}
async fn status30(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::StatusRequest>,
) -> std::result::Result<Json<crate::admission_wire::Status>, RpcError> {
    worker.admissions.live(&id, &request.identity)?;
    if request.cancel {
        worker.admissions.retire(&id, &request.identity)?;
    }
    let task = status_staged(worker.clone(), id.clone(), request, 30)
        .await?
        .0;
    let validating = worker.tasks.lock().unwrap().get(&id).is_some_and(|t| {
        t.validation_bytes.load(Ordering::Acquire) > 0
            && t.staged.as_ref().is_some_and(|c| !c.initialized())
    });
    Ok(Json(crate::admission_wire::Status {
        version: 30,
        validating,
        task,
    }))
}
async fn round30(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::RoundRequest>,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    worker.admissions.live(&id, &request.identity)?;
    let mut ack = round_staged(worker, id, request, 30).await?.0;
    ack.version = 30;
    Ok(Json(ack))
}
async fn release30(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::ReleaseRequest>,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    worker.admissions.live(&id, &request.identity)?;
    let mut ack = release_staged(worker, id, request, 30).await?.0;
    ack.version = 30;
    Ok(Json(ack))
}
async fn pull30(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Pull>,
) -> std::result::Result<Response, RpcError> {
    worker.admissions.live(
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    pull_staged(worker, id, request, 30).await
}

async fn heartbeat29(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::stage_wire::Heartbeat>,
) -> std::result::Result<Json<crate::stage_wire::HeartbeatAck>, RpcError> {
    worker.instance(&request.identity.worker_instance)?;
    if request.attempts.is_empty()
        || request.attempts.len() > 256
        || request.attempts.iter().any(|a| !valid_id(a))
    {
        return Err(Error::validation("invalid staged heartbeat attempts").into());
    }
    let tasks = worker.tasks.lock().unwrap();
    let known = request
        .attempts
        .iter()
        .filter_map(|a| tasks.get(a).cloned())
        .collect::<Vec<_>>();
    drop(tasks);
    if known.iter().any(|t| {
        t.coordinator_id != request.identity.coordinator_id
            || t.staged.is_none()
            || t.pipeline_version != 29
    }) {
        return Err(conflict("heartbeat targets another owner/profile").into());
    }
    let mut renewed = 0;
    for task in known {
        let mut state = task.state.lock().unwrap();
        task.expire(&mut state);
        if !state.expired {
            *task.lease.lock().unwrap() = Instant::now();
            renewed += 1;
        }
    }
    Ok(Json(crate::stage_wire::HeartbeatAck {
        version: 29,
        renewed,
    }))
}

async fn deploy29(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::stage_wire::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    let participant = request
        .placement
        .participants
        .get(request.task_id)
        .ok_or_else(|| Error::validation("unknown staged task"))?;
    if participant.attempt_id.starts_with("a30-") {
        return Err(Error::unsupported("Worker-issued attempts require admission30").into());
    }
    worker.instance(&participant.worker_instance)?;
    if !valid_id(&participant.attempt_id)
        || !valid_id(&request.placement.coordinator_id)
        || !valid_id(&request.spec.job_id)
        || request
            .placement
            .participants
            .iter()
            .any(|p| !valid_id(&p.worker_instance) || !valid_id(&p.attempt_id))
    {
        return Err(Error::validation("invalid staged Worker identity").into());
    }
    let fingerprint = Sha256::digest(serde_json::to_vec(&request).map_err(io_error)?).into();
    let copy = request.clone();
    let saved = tokio::task::spawn_blocking(move || crate::stage_task::validate(&copy))
        .await
        .map_err(io_error)??;
    let config = request.spec.config()?;
    let plan = request.spec.submission.plan.clone().decode()?;
    let base = Deployment {
        version: VERSION,
        worker_instance: participant.worker_instance.clone(),
        coordinator_id: request.placement.coordinator_id.clone(),
        attempt_id: participant.attempt_id.clone(),
        job_id: request.spec.job_id.clone(),
        plan: request.spec.submission.plan.kernel().clone(),
        config: request.spec.config.clone(),
        state: (&config.state).into(),
        checkpoint_root: Some(request.directory.clone()),
        restore_from: request.restore_from.clone(),
        sql: request.spec.submission.sql.clone(),
        checkpoint_retain: 3,
    };
    Ok(Json(deploy_inner(
        &worker,
        base,
        None,
        AdmissionPlan {
            fingerprint,
            actual: Some(plan),
        },
        29,
        Some(KernelStage::Staged(Box::new(request), saved.map(Box::new)).into()),
        None,
    )?))
}
async fn status29(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::StatusRequest>,
) -> std::result::Result<Json<crate::stage_wire::Status>, RpcError> {
    status_staged(worker, id, request, 29).await
}
async fn status_staged(
    worker: Arc<Worker>,
    id: String,
    request: crate::stage_wire::StatusRequest,
    profile: u32,
) -> std::result::Result<Json<crate::stage_wire::Status>, RpcError> {
    let task = worker.task(&id, &request.identity)?;
    if task.pipeline_version != profile {
        return Err(Error::unsupported("staged task control profile mismatch").into());
    }
    let control = task
        .staged
        .as_ref()
        .ok_or_else(|| Error::validation("not a staged task"))?;
    let report = exchange_inner(
        &worker,
        &id,
        Exchange {
            identity: request.identity,
            ack: request.ack,
            cancel: request.cancel,
            command: None,
            callback_error: None,
        },
        None,
    )?
    .0;
    let v = control.view();
    Ok(Json(crate::stage_wire::Status {
        version: 29,
        ready: v.ready,
        ended: v.ended,
        prepared: v.prepared,
        channel: task
            .channel
            .as_ref()
            .map(|c| c.stats())
            .or_else(|| task.change_channel.as_ref().map(|c| c.stats())),
        report,
    }))
}
async fn round29(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::RoundRequest>,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    round_staged(worker, id, request, 29).await
}
async fn round_staged(
    worker: Arc<Worker>,
    id: String,
    request: crate::stage_wire::RoundRequest,
    profile: u32,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    let task = worker.task(&id, &request.identity)?;
    if task.pipeline_version != profile {
        return Err(Error::unsupported("staged task control profile mismatch").into());
    }
    if task.cancelled() {
        return Err(conflict("staged task is cancelled or expired").into());
    }
    let control = task
        .staged
        .as_ref()
        .ok_or_else(|| Error::validation("not a staged task"))?;
    let epoch = request.round.epoch;
    control.request_round(request.round)?;
    Ok(Json(crate::stage_wire::Ack { version: 29, epoch }))
}
async fn release29(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::ReleaseRequest>,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    release_staged(worker, id, request, 29).await
}
async fn release_staged(
    worker: Arc<Worker>,
    id: String,
    request: crate::stage_wire::ReleaseRequest,
    profile: u32,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    let task = worker.task(&id, &request.identity)?;
    if task.pipeline_version != profile {
        return Err(Error::unsupported("staged task control profile mismatch").into());
    }
    let token = tokio::task::spawn_blocking(move || {
        lume_engine::change_stages_commit::read_committed(&request.location, &NeverCancelled)
    })
    .await
    .map_err(io_error)??;
    if task.cancelled() {
        return Err(conflict("staged task is cancelled or expired").into());
    }
    let epoch = token.epoch();
    task.staged
        .as_ref()
        .ok_or_else(|| Error::validation("not a staged task"))?
        .release(token)?;
    Ok(Json(crate::stage_wire::Ack { version: 29, epoch }))
}
struct NeverCancelled;
impl ExecutionControl for NeverCancelled {
    fn cancelled(&self) -> bool {
        false
    }
}
async fn pull29(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Pull>,
) -> std::result::Result<Response, RpcError> {
    pull_staged(worker, id, request, 29).await
}
async fn pull_staged(
    worker: Arc<Worker>,
    id: String,
    request: Pull,
    profile: u32,
) -> std::result::Result<Response, RpcError> {
    let task = worker.task(
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    if task.pipeline_version != profile {
        return Err(Error::validation("not a staged data channel").into());
    }
    let bytes = if let Some(c) = &task.channel {
        c.pull(&request)?
    } else if let Some(c) = &task.change_channel {
        c.pull(&request)?
    } else {
        return Err(Error::validation("root Compute has no outbound data channel").into());
    };
    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        bytes.map_or_else(Vec::new, |b| b.as_ref().clone()),
    )
        .into_response())
}
async fn descriptor29(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<DescriptorRequest>,
) -> std::result::Result<Json<serde_json::Value>, RpcError> {
    worker.instance(&request.worker_instance)?;
    let saved = tokio::task::spawn_blocking(move || {
        lume_engine::change_stages_commit::read(&request.location, &NeverCancelled)
    })
    .await
    .map_err(io_error)??;
    Ok(Json(serde_json::json!({"version":29,"spec":saved.spec})))
}

async fn info32(State(worker): State<Arc<Worker>>) -> Json<serde_json::Value> {
    worker.reap_admissions();
    let mut value = crate::keyed_wire::capabilities();
    value["worker"] = serde_json::to_value(worker.info()).unwrap();
    value["tickets"] = worker.admissions.count().into();
    Json(value)
}
async fn prepare32(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::admission_wire::Prepare>,
) -> std::result::Result<Json<crate::admission_wire::Ticket>, RpcError> {
    if request.version != 32 {
        return Err(Error::validation("prepare32 requires version32").into());
    }
    worker.instance(&request.identity.worker_instance)?;
    worker.reap_admissions();
    if worker.shutting_down.load(Ordering::Acquire) {
        return Err(Error::new(ErrorCode::ResourceExhausted, "Worker shutting down").into());
    }
    Ok(Json(worker.admissions.prepare(request)?))
}
async fn deploy32(
    State(worker): State<Arc<Worker>>,
    Json(d): Json<crate::keyed_wire::Deployment>,
) -> std::result::Result<Json<Info>, RpcError> {
    d.validate_shape()?;
    let p = &d.placement.participants[d.task_id];
    worker.instance(&p.worker_instance)?;
    if !p.attempt_id.starts_with("a32-") {
        return Err(Error::validation("Worker32 requires a32 ticket").into());
    }
    let hash: [u8; 32] = Sha256::digest(serde_json::to_vec(&d).map_err(io_error)?).into();
    let mut config = d.spec.config()?;
    config.memory_limit_bytes = d.budget()?;
    config.parallelism = 1;
    config.state.cache_bytes = config.state.cache_bytes.min(config.memory_limit_bytes / 4);
    let plan = d.spec.submission.plan.clone().decode()?;
    let base = Deployment {
        version: VERSION,
        worker_instance: p.worker_instance.clone(),
        coordinator_id: d.placement.coordinator_id.clone(),
        attempt_id: p.attempt_id.clone(),
        job_id: d.spec.job_id.clone(),
        plan: d.spec.submission.plan.kernel().clone(),
        config: (&config).into(),
        state: (&config.state).into(),
        checkpoint_root: Some(d.directory.clone()),
        restore_from: d.restore_from.clone(),
        sql: d.spec.submission.sql.clone(),
        checkpoint_retain: 3,
    };
    let info = worker.admissions.admit_keyed(&d, hash, |previous| {
        if previous {
            let task = worker.task(
                &p.attempt_id,
                &Identity {
                    worker_instance: p.worker_instance.clone(),
                    coordinator_id: d.placement.coordinator_id.clone(),
                },
            )?;
            if task.cancelled() {
                return Err(conflict("keyed admission retired"));
            }
        }
        deploy_inner(
            &worker,
            base,
            None,
            AdmissionPlan {
                fingerprint: hash,
                actual: Some(plan),
            },
            32,
            Some(KernelStage::KeyedPending(Box::new(d.clone())).into()),
            None,
        )
        .map_err(|e| e.0)
    })?;
    Ok(Json(info))
}
fn keyed_task(worker: &Worker, id: &str, identity: &Identity) -> Result<Arc<Task>> {
    worker.admissions.live(id, identity)?;
    let task = worker.task(id, identity)?;
    if task.pipeline_version != 32 || task.keyed.is_none() {
        return Err(Error::unsupported("not a Worker32 task"));
    }
    Ok(task)
}
async fn status32(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::StatusRequest>,
) -> std::result::Result<Json<crate::keyed_wire::Status>, RpcError> {
    let task = keyed_task(&worker, &id, &request.identity)?;
    if request.cancel {
        worker.admissions.retire(&id, &request.identity)?;
    }
    let report = exchange_inner(
        &worker,
        &id,
        Exchange {
            identity: request.identity,
            ack: request.ack,
            cancel: request.cancel,
            command: None,
            callback_error: None,
        },
        None,
    )?
    .0;
    let control = task.keyed.as_ref().unwrap();
    let view = control.view();
    Ok(Json(crate::keyed_wire::Status {
        version: 32,
        validating: task.validation_bytes.load(Ordering::Acquire) > 0,
        ready: view.ready,
        ended: view.ended,
        prepared: view.prepared,
        channels: control.stats(),
        report,
    }))
}
async fn heartbeat32(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<crate::stage_wire::Heartbeat>,
) -> std::result::Result<Json<crate::stage_wire::HeartbeatAck>, RpcError> {
    worker.instance(&request.identity.worker_instance)?;
    worker.reap_admissions();
    if request.attempts.is_empty()
        || request.attempts.len() > 256
        || request.attempts.iter().any(|s| !s.starts_with("a32-"))
    {
        return Err(Error::validation("invalid keyed heartbeat").into());
    }
    for id in &request.attempts {
        if let Ok(task) = worker.task(id, &request.identity)
            && task.pipeline_version != 32
        {
            return Err(Error::validation("keyed heartbeat profile mismatch").into());
        }
    }
    let ids = worker
        .admissions
        .renew(&request.attempts, &request.identity)?;
    for id in &ids {
        if let Ok(task) = worker.task(id, &request.identity) {
            let mut state = task.state.lock().unwrap();
            task.expire(&mut state);
            if !state.expired && !task.cancel.load(Ordering::Acquire) {
                *task.lease.lock().unwrap() = Instant::now();
            }
        }
    }
    Ok(Json(crate::stage_wire::HeartbeatAck {
        version: 32,
        renewed: ids.len(),
    }))
}
async fn round32(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::keyed_wire::RoundRequest>,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    let task = keyed_task(&worker, &id, &request.identity)?;
    if task.cancelled() {
        return Err(conflict("keyed attempt retired").into());
    }
    let epoch = request.round.epoch;
    task.keyed.as_ref().unwrap().request(request.round)?;
    Ok(Json(crate::stage_wire::Ack { version: 32, epoch }))
}
struct ValidationGuard(Arc<Task>);
impl Drop for ValidationGuard {
    fn drop(&mut self) {
        self.0.validation_bytes.store(0, Ordering::Release);
    }
}
async fn release32(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<crate::stage_wire::ReleaseRequest>,
) -> std::result::Result<Json<crate::stage_wire::Ack>, RpcError> {
    let task = keyed_task(&worker, &id, &request.identity)?;
    let bytes = task
        .keyed
        .as_ref()
        .unwrap()
        .deployment
        .spec
        .config()?
        .memory_limit_bytes as u64
        + 16 * 1024 * 1024;
    {
        let tasks = worker.tasks.lock().unwrap();
        let current = worker.info_locked(&tasks).reserved_bytes;
        if current
            .checked_add(bytes)
            .is_none_or(|b| b > worker.config.memory_bytes)
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "keyed release validation budget unavailable",
            )
            .into());
        }
        task.validation_bytes
            .compare_exchange(0, bytes, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| conflict("keyed validation already running"))?;
    }
    let guard = ValidationGuard(task.clone());
    let target = task.clone();
    let (token, decision) = tokio::task::spawn_blocking(move || {
        let _guard = guard;
        lume_engine::keyed_sql_commit::read_prepared_commit(&request.location, target.as_ref())
    })
    .await
    .map_err(io_error)??;
    if task.cancelled() {
        return Err(conflict("keyed task retired during release validation").into());
    }
    let epoch = token.epoch();
    task.keyed.as_ref().unwrap().release(token, &decision)?;
    Ok(Json(crate::stage_wire::Ack { version: 32, epoch }))
}
async fn pull32(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(request): Json<Pull>,
) -> std::result::Result<Response, RpcError> {
    let task = keyed_task(
        &worker,
        &id,
        &Identity {
            worker_instance: request.binding.producer_instance.clone(),
            coordinator_id: request.binding.coordinator_id.clone(),
        },
    )?;
    let data = task.keyed.as_ref().unwrap().pull(&request)?;
    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        data.map_or_else(Vec::new, |b| b.as_ref().clone()),
    )
        .into_response())
}
async fn retire32(
    State(worker): State<Arc<Worker>>,
    Path(id): Path<String>,
    Json(identity): Json<Identity>,
) -> std::result::Result<Json<crate::admission_wire::Retirement>, RpcError> {
    worker.instance(&identity.worker_instance)?;
    if !id.starts_with("a32-") {
        return Err(Error::validation("keyed retirement requires a32 attempt").into());
    }
    let task = match worker.task(&id, &identity) {
        Ok(t) => {
            if t.pipeline_version != 32 {
                return Err(Error::unsupported("not a keyed task").into());
            }
            Some(t)
        }
        Err(e) if e.code == ErrorCode::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    worker.admissions.retire(&id, &identity)?;
    let (done, validating) = task.map_or((true, false), |t| {
        let exited = t.retire();
        let validating = t.validation_bytes.load(Ordering::Acquire) > 0;
        (exited && !validating, validating)
    });
    if done {
        worker.tasks.lock().unwrap().remove(&id);
    }

    Ok(Json(crate::admission_wire::Retirement {
        version: 32,
        fenced: true,
        done,
        validating,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn automatic_config_is_checked_against_resolved_physical_boundedness() {
        use lume_sql::FlinkSqlFrontend;
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Auto;
        let Prepared::Plan(mut batch) = session
            .prepare(FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        assert_eq!(batch.mode, ExecutionMode::Batch);
        validate_mode(&batch, &session.config).unwrap();
        batch.mode = ExecutionMode::Streaming;
        assert!(validate_mode(&batch, &session.config).is_err());
        let statements = FlinkSqlFrontend
            .parse("CREATE TABLE t(k INT) WITH ('connector'='datagen');SELECT k FROM t")
            .unwrap();
        for s in statements {
            if let Prepared::Plan(p) = session.prepare(s).unwrap() {
                assert_eq!(p.mode, ExecutionMode::Streaming);
                validate_mode(&p, &session.config).unwrap();
            }
        }
    }
    #[test]
    fn retirement_does_not_renew_a_lease_or_confuse_expiration_with_kernel_exit() {
        let task = task();
        let lease = Instant::now() - Duration::from_millis(LEASE_MS + 1);
        *task.lease.lock().unwrap() = lease;
        assert!(!task.retire());
        {
            let state = task.state.lock().unwrap();
            assert!(state.expired);
            assert_eq!(*task.lease.lock().unwrap(), lease);
            assert!(!state.done);
        }
        task.complete(Err(Error::new(ErrorCode::Cancelled, "retired")));
        assert!(task.retire());
    }
    #[test]
    fn kernel_cancellation_checks_its_lease_even_without_the_worker_sweeper() {
        let task = task();
        *task.lease.lock().unwrap() = Instant::now() - Duration::from_millis(LEASE_MS + 1);
        assert!(!task.cancel.load(Ordering::Acquire));
        assert!(task.cancelled());
        task.expire(&mut task.state.lock().unwrap());
        assert!(task.state.lock().unwrap().expired);
    }
    #[test]
    fn cancellation_can_be_checked_with_task_state_already_held_by_another_thread() {
        let task = task();
        let state = task.state.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let other = task.clone();
        let handle = std::thread::spawn(move || {
            tx.send(other.cancelled()).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(1));
        drop(state);
        handle.join().unwrap();
        assert!(!result.unwrap());
    }
    fn task() -> Arc<Task> {
        Arc::new(Task {
            keyed: None,
            staged: None,
            change_channel: None,
            staged_incoming: 0,
            strict_change_callbacks: false,
            durable_change_callbacks: false,
            maintenance: Mutex::new(None),
            coordinator_id: "owner".into(),
            fingerprint: [0; 32],
            budget: 1,
            validation_bytes: AtomicU64::new(0),
            channel: None,
            network_consumer: false,
            pipeline_version: 0,
            multi_source: None,
            cancel: AtomicBool::new(false),
            lease: Mutex::new(Instant::now()),
            changed: Condvar::new(),
            state: Mutex::new(TaskState {
                joins: vec![],
                hash_shuffle: None,
                shuffle: None,
                sort: None,
                expired: false,
                done: false,
                ack: 0,
                sequence: 0,
                queue: VecDeque::new(),
                bytes: 0,
                terminal: None,
                command_ack: 0,
                command_kind: String::new(),
                snapshot: None,
                claimed: false,
                callback_error: None,
                reporting_error: None,
                command_correlation: None,
                active_snapshot: None,
                current_snapshot: None,
                correlations: BTreeMap::new(),
            }),
        })
    }
    fn point() -> Point {
        (&CheckpointInfo {
            id: 1,
            location: "/durable/point.json".into(),
            kind: SnapshotKind::Stop,
            source_offset: 10,
            source_partitions: vec![],
            bytes: 1,
            metadata_bytes: 1,
            state_bytes: 0,
            sink_bytes: 0,
            created_at: 0,
            is_latest: true,
        })
            .into()
    }
    fn published(task: &Task, sequence: u64) {
        let mut state = task.state.lock().unwrap();
        while state.sequence < sequence {
            let (next, timed) = task
                .changed
                .wait_timeout(state, Duration::from_secs(3))
                .unwrap();
            state = next;
            assert!(
                !timed.timed_out(),
                "producer did not reach its callback gate"
            );
        }
    }
    #[test]
    fn correlated_control_validates_before_admission_and_retains_the_active_token() {
        let task = task();
        let worker = Arc::new(Worker {
            admissions: crate::admission::Ledger::new(),
            config: WorkerConfig {
                instance_id: "worker".into(),
                slots: 1,
                memory_bytes: 64 * 1024 * 1024,
            },
            tasks: Mutex::new(BTreeMap::from([("attempt".into(), task.clone())])),
            shutting_down: AtomicBool::new(false),
            http: Http::new().unwrap(),
        });
        let request = Exchange {
            identity: Identity {
                worker_instance: "worker".into(),
                coordinator_id: "owner".into(),
            },
            ack: 0,
            cancel: false,
            command: None,
            callback_error: None,
        };
        let first = v3::Command {
            id: 1,
            snapshot: v3::Snapshot {
                kind: "checkpoint".into(),
                correlation_id: Some("op1".into()),
            },
        };
        assert!(
            exchange_inner(
                &worker,
                "attempt",
                Exchange {
                    ack: 99,
                    ..request.clone()
                },
                Some(first.clone())
            )
            .is_err()
        );
        assert!(
            exchange_inner(
                &worker,
                "attempt",
                Exchange {
                    callback_error: Some((
                        1,
                        Failure {
                            code: "Io".into(),
                            message: "invalid gate".into()
                        }
                    )),
                    ..request.clone()
                },
                Some(first.clone())
            )
            .is_err()
        );
        assert_eq!(task.state.lock().unwrap().command_ack, 0);
        exchange_inner(&worker, "attempt", request.clone(), Some(first.clone())).unwrap();
        assert!(
            exchange_inner(
                &worker,
                "attempt",
                request.clone(),
                Some(v3::Command {
                    snapshot: v3::Snapshot {
                        correlation_id: Some("different".into()),
                        ..first.snapshot.clone()
                    },
                    ..first
                })
            )
            .is_err()
        );
        let active = task.snapshot_command().unwrap();
        assert_eq!(active.correlation_id.as_deref(), Some("op1"));
        let second = v3::Command {
            id: 2,
            snapshot: v3::Snapshot {
                kind: "stop".into(),
                correlation_id: Some("op2".into()),
            },
        };
        exchange_inner(&worker, "attempt", request.clone(), Some(second)).unwrap();
        task.snapshot_completed(&active);
        let next = task.snapshot_command().unwrap();
        assert_eq!(next.kind, SnapshotKind::Stop);
        assert_eq!(next.correlation_id.as_deref(), Some("op2"));
        let mut observer = Observer(task.clone());
        observer.snapshot_started(&next);
        observer.snapshot_attempt(&SnapshotAttempt {
            id: 1,
            kind: SnapshotKind::Stop,
            phase: SnapshotAttemptPhase::Preparing,
            started_at: 0,
            finished_at: None,
            location: None,
            error: None,
        });
        let (receipt, correlations) = exchange_inner(&worker, "attempt", request, None).unwrap();
        assert_eq!(correlations.len(), 1);
        assert_eq!(correlations[0].0, receipt.events[0].sequence);
        assert_eq!(correlations[0].1.correlation_id.as_deref(), Some("op2"));
    }
    #[test]
    fn cancellation_preserves_decided_commit_events_and_waits_for_ack() {
        let task = task();
        let writer = task.clone();
        let thread = std::thread::spawn(move || writer.push(Event::Decided(point()), true));
        published(&task, 1);
        task.request_cancel();
        {
            let mut state = task.state.lock().unwrap();
            assert!(matches!(state.queue[0].0.event, Event::Decided(_)));
            state.ack = 1;
            task.changed.notify_all();
        }
        assert!(thread.join().unwrap().is_ok());
        task.push(Event::Committed(point()), false).unwrap();
        assert!(matches!(
            task.state.lock().unwrap().queue[1].0.event,
            Event::Committed(_)
        ));
    }
    #[test]
    fn callback_failure_returns_to_the_worker_at_the_same_gate() {
        let task = task();
        let writer = task.clone();
        let thread = std::thread::spawn(move || writer.push(Event::Decided(point()), true));
        published(&task, 1);
        {
            let mut state = task.state.lock().unwrap();
            state.ack = 1;
            state.callback_error = Some((
                1,
                Failure {
                    code: "Io".into(),
                    message: "coordinator rejected boundary".into(),
                },
            ));
            task.changed.notify_all();
        }
        let error = thread.join().unwrap().unwrap_err();
        assert_eq!(error.code, ErrorCode::Io);
        assert_eq!(error.message, "coordinator rejected boundary");
    }
    #[test]
    fn change_task_report_and_readiness_propagate_callback_rejection() {
        for ready in [false, true] {
            let mut task = task();
            Arc::get_mut(&mut task).unwrap().strict_change_callbacks = true;
            let writer = task.clone();
            let thread = std::thread::spawn(move || {
                let mut observer = Observer(writer);
                if ready {
                    observer.recovery_ready(&[], &Metrics::default())
                } else {
                    observer.checkpoint_reported(&point().decode().unwrap())
                }
            });
            published(&task, 1);
            {
                let state = task.state.lock().unwrap();
                assert!(if ready {
                    matches!(state.queue[0].0.event, Event::Restored { .. })
                } else {
                    matches!(state.queue[0].0.event, Event::Checkpoint(_))
                });
            }
            let worker = Arc::new(Worker {
                admissions: crate::admission::Ledger::new(),
                config: WorkerConfig {
                    instance_id: "worker".into(),
                    slots: 1,
                    memory_bytes: 64 * 1024 * 1024,
                },
                tasks: Mutex::new(BTreeMap::from([("attempt".into(), task.clone())])),
                shutting_down: AtomicBool::new(false),
                http: Http::new().unwrap(),
            });
            exchange_inner(
                &worker,
                "attempt",
                Exchange {
                    identity: Identity {
                        worker_instance: "worker".into(),
                        coordinator_id: "owner".into(),
                    },
                    ack: 1,
                    cancel: false,
                    command: None,
                    callback_error: Some((
                        1,
                        Failure {
                            code: "Io".into(),
                            message: "rejected boundary".into(),
                        },
                    )),
                },
                None,
            )
            .unwrap();
            assert_eq!(
                thread.join().unwrap().unwrap_err().message,
                "rejected boundary"
            );
        }
    }
    #[test]
    fn durable_change_attempt_ack_is_fallible_and_legacy_attempts_remain_notifications() {
        for durable in [false, true] {
            let mut task = task();
            Arc::get_mut(&mut task).unwrap().strict_change_callbacks = true;
            Arc::get_mut(&mut task).unwrap().durable_change_callbacks = durable;
            let writer = task.clone();
            let thread = std::thread::spawn(move || {
                Observer(writer).snapshot_progress(&SnapshotAttempt {
                    id: 1,
                    kind: SnapshotKind::Checkpoint,
                    phase: SnapshotAttemptPhase::Preparing,
                    started_at: 0,
                    finished_at: None,
                    location: None,
                    error: None,
                })
            });
            published(&task, 1);
            let worker = Arc::new(Worker {
                admissions: crate::admission::Ledger::new(),
                config: WorkerConfig {
                    instance_id: "worker".into(),
                    slots: 1,
                    memory_bytes: 64 * 1024 * 1024,
                },
                tasks: Mutex::new(BTreeMap::from([("attempt".into(), task.clone())])),
                shutting_down: AtomicBool::new(false),
                http: Http::new().unwrap(),
            });
            let ack = exchange_inner(
                &worker,
                "attempt",
                Exchange {
                    identity: Identity {
                        worker_instance: "worker".into(),
                        coordinator_id: "owner".into(),
                    },
                    ack: 1,
                    cancel: false,
                    command: None,
                    callback_error: Some((
                        1,
                        Failure {
                            code: "Io".into(),
                            message: "attempt rejected".into(),
                        },
                    )),
                },
                None,
            );
            assert_eq!(ack.is_ok(), durable);
            let result = thread.join().unwrap();
            if durable {
                assert_eq!(result.unwrap_err().message, "attempt rejected");
            } else {
                assert!(result.is_ok());
            }
        }
    }
    #[test]
    fn lease_expiration_releases_a_blocked_gate_and_discards_unowned_reports() {
        let task = task();
        let writer = task.clone();
        let thread = std::thread::spawn(move || writer.push(Event::Decided(point()), true));
        published(&task, 1);
        {
            let mut state = task.state.lock().unwrap();
            *task.lease.lock().unwrap() = Instant::now() - Duration::from_millis(LEASE_MS + 1);
            task.expire(&mut state);
        }
        assert!(thread.join().unwrap().is_err());
        assert!(task.cancelled());
        let state = task.state.lock().unwrap();
        assert_eq!(state.bytes, 0);
        assert!(state.queue.is_empty());
        assert!(state.expired);
    }
    #[test]
    fn oversized_event_is_a_resource_failure_with_a_bounded_terminal_report() {
        let task = task();
        let event = Event::Changes(vec![(
            0,
            vec![lume_engine::wire::v1::Value::String(
                "x".repeat(QUEUE_BYTES),
            )],
        )]);
        assert_eq!(
            task.push(event, false).unwrap_err().code,
            ErrorCode::ResourceExhausted
        );
        task.complete(Err(Error::new(
            ErrorCode::Cancelled,
            "cancel observed by compute",
        )));
        let state = task.state.lock().unwrap();
        assert!(state.done);
        assert_eq!(state.bytes, 0);
        match &state.terminal.as_ref().unwrap().event {
            Event::Failed(error) => assert_eq!(error.code, "ResourceExhausted"),
            _ => panic!("must preserve original reporting failure"),
        }
    }
}
