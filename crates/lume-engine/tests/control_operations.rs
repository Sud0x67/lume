//! Deterministic admission and observer races, without HTTP, timers or storage.
use lume_application::*;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
use std::sync::{
    Arc, Barrier, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
};
use std::{thread, time::Duration};
struct ClockPort(AtomicU64);
impl Clock for ClockPort {
    fn now_millis(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed)
    }
}
#[derive(Default)]
struct Threads(Mutex<Vec<thread::JoinHandle<()>>>);
impl BackgroundExecutor for Threads {
    fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
        self.0.lock().unwrap().push(thread::spawn(task));
    }
}
impl Threads {
    fn join(&self) {
        for thread in std::mem::take(&mut *self.0.lock().unwrap()) {
            thread.join().unwrap();
        }
    }
}
#[derive(Clone, Copy)]
enum Scenario {
    Periodic,
    Correlated,
    Stop,
    Eof,
    CancelWinsCompletion,
    Uncertain,
    Panic,
    PreparationFailure,
}
struct Runtime {
    scenario: Scenario,
    events: Sender<&'static str>,
    gate: Mutex<Receiver<()>>,
}
impl Runtime {
    fn phase(&self, name: &'static str) {
        self.events.send(name).unwrap();
        self.gate
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
    }
}
fn point(id: u64, kind: SnapshotKind) -> CheckpointInfo {
    CheckpointInfo {
        id,
        kind,
        location: format!("/virtual/lineage/checkpoint-{id:020}.json"),
        source_offset: id * 4,
        source_partitions: vec![],
        bytes: 10,
        metadata_bytes: 10,
        state_bytes: 0,
        sink_bytes: 0,
        created_at: 100,
        is_latest: true,
    }
}
fn attempt(id: u64, kind: SnapshotKind, phase: SnapshotAttemptPhase) -> SnapshotAttempt {
    SnapshotAttempt {
        id,
        kind,
        phase,
        started_at: 100,
        finished_at: matches!(
            phase,
            SnapshotAttemptPhase::Completed
                | SnapshotAttemptPhase::Failed
                | SnapshotAttemptPhase::RecoveryRequired
        )
        .then_some(101),
        location: (!matches!(
            phase,
            SnapshotAttemptPhase::Preparing | SnapshotAttemptPhase::Failed
        ))
        .then(|| point(id, kind).location),
        error: (phase == SnapshotAttemptPhase::Failed)
            .then(|| Error::new(ErrorCode::Io, "preparation failed")),
    }
}
fn result(plan: &PhysicalPlan, stopped: bool) -> ExecutionResult {
    ExecutionResult {
        stopped,
        schema: plan.output_schema.clone(),
        rows: vec![vec![Value::Int(1)]],
        metrics: Metrics::default(),
        output_files: vec![],
        preview_truncated: false,
    }
}
impl ExecutionRuntime for Runtime {
    fn correlates_snapshots(&self) -> bool {
        matches!(self.scenario, Scenario::Correlated)
    }
    fn execute(
        &self,
        plan: &PhysicalPlan,
        _: &SessionConfig,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        if matches!(self.scenario, Scenario::Correlated) {
            self.phase("waiting");
            let command = control
                .snapshot_command()
                .expect("dispatched manual request");
            self.phase("dispatched");
            observer.snapshot_started(&SnapshotCommand {
                kind: SnapshotKind::Checkpoint,
                correlation_id: None,
            });
            observer.snapshot_attempt(&attempt(
                1,
                SnapshotKind::Checkpoint,
                SnapshotAttemptPhase::Preparing,
            ));
            observer.checkpoint(&point(1, SnapshotKind::Checkpoint));
            self.phase("periodic_done");
            observer.snapshot_started(&command);
            observer.snapshot_attempt(&attempt(2, command.kind, SnapshotAttemptPhase::Preparing));
            observer.checkpoint(&point(2, command.kind));
            self.phase("manual_done");
            return Err(Error::new(ErrorCode::Cancelled, "cancelled"));
        }
        if matches!(self.scenario, Scenario::Periodic) {
            assert!(control.snapshot_request().is_none());
            observer.snapshot_attempt(&attempt(
                1,
                SnapshotKind::Checkpoint,
                SnapshotAttemptPhase::Preparing,
            ));
            self.phase("periodic");
            observer.checkpoint(&point(1, SnapshotKind::Checkpoint));
            observer.snapshot_attempt(&attempt(
                1,
                SnapshotKind::Checkpoint,
                SnapshotAttemptPhase::Completed,
            ));
            self.phase("periodic_done");
        } else {
            self.phase("running");
        }
        if matches!(
            self.scenario,
            Scenario::Eof | Scenario::CancelWinsCompletion
        ) {
            observer.snapshot_attempt(&attempt(
                9,
                SnapshotKind::Final,
                SnapshotAttemptPhase::Preparing,
            ));
            observer.checkpoint(&point(9, SnapshotKind::Final));
            return Ok(result(plan, false));
        }
        let kind = control.snapshot_request().expect("manual request");
        observer.snapshot_attempt(&attempt(2, kind, SnapshotAttemptPhase::Preparing));
        self.phase("manual");
        if matches!(self.scenario, Scenario::PreparationFailure) {
            observer.snapshot_attempt(&attempt(2, kind, SnapshotAttemptPhase::Failed));
            return Err(Error::new(ErrorCode::Io, "preparation failed"));
        }
        observer.snapshot_attempt(&attempt(2, kind, SnapshotAttemptPhase::CommitDecided));
        if matches!(self.scenario, Scenario::Uncertain) {
            return Err(Error::new(ErrorCode::Io, "lost commit acknowledgement"));
        }
        if matches!(self.scenario, Scenario::Panic) {
            panic!("simulated post-decision panic");
        }
        observer.checkpoint(&point(2, kind));
        observer.snapshot_attempt(&attempt(2, kind, SnapshotAttemptPhase::Completed));
        self.phase("committed");
        if kind == SnapshotKind::Stop {
            Ok(result(plan, true))
        } else {
            assert!(control.cancelled());
            Err(Error::new(ErrorCode::Cancelled, "cancelled"))
        }
    }
}
fn setup(
    scenario: Scenario,
) -> (
    JobService,
    Arc<Threads>,
    Receiver<&'static str>,
    Sender<()>,
    String,
) {
    let (events, rx) = mpsc::channel();
    let (tx, gate) = mpsc::channel();
    let threads = Arc::new(Threads::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        Arc::new(Runtime {
            scenario,
            events,
            gate: Mutex::new(gate),
        }),
        threads.clone(),
        Arc::new(ClockPort(AtomicU64::new(1000))),
        "control-test".into(),
    )
    .with_checkpoint_root("/virtual".into());
    let session = service.create_session().unwrap();
    let id = service.submit(&session, "SELECT 1", None).unwrap().job_ids[0].clone();
    (service, threads, rx, tx, id)
}
fn expect(rx: &Receiver<&str>, phase: &str) {
    assert_eq!(rx.recv_timeout(Duration::from_secs(10)).unwrap(), phase);
}
fn operation(service: &JobService, id: &str) -> ControlOperation {
    service.operation(id).unwrap().control.unwrap()
}
#[test]
fn periodic_snapshots_cannot_complete_a_queued_manual_operation() {
    let (service, threads, events, gate, job) = setup(Scenario::Periodic);
    expect(&events, "periodic");
    let first = service
        .control(&job, OperationKind::Checkpoint, Some("manual"))
        .unwrap();
    assert_eq!(first.state, OperationState::Accepted);
    assert_eq!(
        service
            .control(&job, OperationKind::Checkpoint, Some("manual"))
            .unwrap()
            .id,
        first.id
    );
    assert_eq!(
        service
            .control(&job, OperationKind::Stop, Some("manual"))
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    gate.send(()).unwrap();
    expect(&events, "periodic_done");
    assert_eq!(
        operation(&service, &first.id).state,
        OperationState::Accepted
    );
    assert!(operation(&service, &first.id).snapshot_id.is_none());
    gate.send(()).unwrap();
    expect(&events, "manual");
    assert_eq!(
        operation(&service, &first.id).state,
        OperationState::Running
    );
    assert_eq!(operation(&service, &first.id).snapshot_id, Some(2));
    assert_eq!(
        service
            .control(&job, OperationKind::Savepoint, Some("other"))
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    gate.send(()).unwrap();
    expect(&events, "committed");
    let complete = operation(&service, &first.id);
    assert_eq!(complete.state, OperationState::Succeeded);
    assert_eq!(complete.snapshot.unwrap().id, 2);
    assert_eq!(
        complete.attempt.unwrap().phase,
        SnapshotAttemptPhase::Completed
    );
    assert_eq!(service.job(&job).unwrap().state, JobState::Running);
    let cancel = service
        .control(&job, OperationKind::Cancel, Some("cancel"))
        .unwrap();
    gate.send(()).unwrap();
    threads.join();
    assert_eq!(
        operation(&service, &cancel.id).outcome,
        Some(ControlOutcome::Cancelled)
    );
    assert_eq!(
        service
            .control(&job, OperationKind::Checkpoint, Some("manual"))
            .unwrap()
            .id,
        first.id
    );
    assert_eq!(service.job(&job).unwrap().checkpoints.len(), 2);
}
#[test]
fn stop_waits_for_task_termination_after_committed_snapshot() {
    let (service, threads, events, gate, job) = setup(Scenario::Stop);
    expect(&events, "running");
    let op = service
        .control(&job, OperationKind::Stop, Some("stop"))
        .unwrap();
    gate.send(()).unwrap();
    expect(&events, "manual");
    gate.send(()).unwrap();
    expect(&events, "committed");
    let committed = operation(&service, &op.id);
    assert_eq!(committed.state, OperationState::Running);
    assert!(committed.snapshot.is_some());
    assert_eq!(
        service
            .control(&job, OperationKind::Stop, Some("another"))
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    gate.send(()).unwrap();
    threads.join();
    let stopped = operation(&service, &op.id);
    assert_eq!(stopped.state, OperationState::Succeeded);
    assert_eq!(stopped.outcome, Some(ControlOutcome::Stopped));
    assert_eq!(service.job(&job).unwrap().state, JobState::Stopped);
    assert_eq!(
        service
            .control(&job, OperationKind::Stop, Some("stop"))
            .unwrap()
            .id,
        op.id
    );
}
#[test]
fn final_commit_does_not_masquerade_as_requested_savepoint() {
    let (service, threads, events, gate, job) = setup(Scenario::Eof);
    expect(&events, "running");
    let op = service
        .control(&job, OperationKind::Savepoint, Some("save"))
        .unwrap();
    gate.send(()).unwrap();
    threads.join();
    let op = operation(&service, &op.id);
    assert_eq!(op.state, OperationState::Superseded);
    assert!(op.snapshot.is_none());
    assert!(op.snapshot_id.is_none());
    assert_eq!(service.job(&job).unwrap().state, JobState::Succeeded);
}
#[test]
fn cancellation_race_reports_committed_completion_instead_of_false_cancellation() {
    let (service, threads, events, gate, job) = setup(Scenario::CancelWinsCompletion);
    expect(&events, "running");
    let op = service
        .control(&job, OperationKind::Cancel, Some("cancel"))
        .unwrap();
    gate.send(()).unwrap();
    threads.join();
    assert_eq!(
        operation(&service, &op.id).state,
        OperationState::Superseded
    );
    let noop = service
        .control(&job, OperationKind::Cancel, Some("later"))
        .unwrap();
    assert_eq!(noop.outcome, Some(ControlOutcome::AlreadyTerminal));
    assert_eq!(noop.job_state, Some(JobState::Succeeded));
    assert_eq!(
        service
            .control(&job, OperationKind::Cancel, Some("cancel"))
            .unwrap()
            .id,
        op.id
    );
}
#[test]
fn post_decision_errors_and_panics_require_recovery_but_preparation_failure_does_not() {
    for scenario in [
        Scenario::Uncertain,
        Scenario::Panic,
        Scenario::PreparationFailure,
    ] {
        let (service, threads, events, gate, job) = setup(scenario);
        expect(&events, "running");
        let op = service
            .control(&job, OperationKind::Savepoint, Some("save"))
            .unwrap();
        gate.send(()).unwrap();
        expect(&events, "manual");
        gate.send(()).unwrap();
        threads.join();
        let failed = operation(&service, &op.id);
        assert!(failed.error.is_some());
        assert_eq!(
            failed.state,
            if matches!(scenario, Scenario::PreparationFailure) {
                OperationState::Failed
            } else {
                OperationState::RecoveryRequired
            }
        );
        assert_eq!(
            failed.attempt.unwrap().location.is_some(),
            !matches!(scenario, Scenario::PreparationFailure)
        );
        assert_eq!(
            service
                .control(&job, OperationKind::Savepoint, Some("save"))
                .unwrap()
                .id,
            op.id
        );
    }
}
#[derive(Default)]
struct Queue(Mutex<Vec<Box<dyn FnOnce() + Send>>>);
impl BackgroundExecutor for Queue {
    fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
        self.0.lock().unwrap().push(task);
    }
}
struct RestoreRuntime {
    ready: bool,
    runs: AtomicUsize,
    descriptor: RecoveryDescriptor,
    barrier: Barrier,
    loads: AtomicUsize,
    unavailable: AtomicBool,
}
impl ExecutionRuntime for RestoreRuntime {
    fn execute(
        &self,
        plan: &PhysicalPlan,
        _: &SessionConfig,
        _: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.runs.fetch_add(1, Ordering::Relaxed);
        if self.ready {
            observer.restored(&[], &Metrics::default());
        }
        Ok(result(plan, false))
    }
    fn recovery_descriptor(&self, _: &str) -> Result<RecoveryDescriptor> {
        self.loads.fetch_add(1, Ordering::Relaxed);
        if self.unavailable.load(Ordering::Acquire) {
            return Err(Error::validation("snapshot no longer exists"));
        }
        self.barrier.wait();
        Ok(self.descriptor.clone())
    }
}
#[test]
fn concurrent_restore_retries_admit_one_job_and_replay_without_revalidating_source() {
    let mut session = Session::default();
    let statement = FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0);
    let Prepared::Plan(plan) = session.prepare(statement).unwrap() else {
        panic!("plan")
    };
    let runtime = Arc::new(RestoreRuntime {
        ready: true,
        runs: AtomicUsize::new(0),
        descriptor: RecoveryDescriptor {
            plan,
            config: session.config,
            sql: "SELECT 1".into(),
        },
        barrier: Barrier::new(2),
        loads: AtomicUsize::new(0),
        unavailable: AtomicBool::new(false),
    });
    let queue = Arc::new(Queue::default());
    let service = Arc::new(
        JobService::new(
            Arc::new(FlinkSqlFrontend),
            runtime.clone(),
            queue.clone(),
            Arc::new(ClockPort(AtomicU64::new(1))),
            "restore-test".into(),
        )
        .with_checkpoint_root("/virtual".into()),
    );
    let handles = (0..2)
        .map(|_| {
            let service = service.clone();
            thread::spawn(move || {
                service
                    .restore_control("/old-point", Some("restore"))
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    let receipts = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(receipts[0].id, receipts[1].id);
    assert_eq!(service.jobs().len(), 1);
    assert_eq!(queue.0.lock().unwrap().len(), 1);
    runtime.unavailable.store(true, Ordering::Release);
    assert_eq!(
        service
            .restore_control("/old-point", Some("restore"))
            .unwrap()
            .id,
        receipts[0].id
    );
    assert_eq!(runtime.loads.load(Ordering::Relaxed), 2);
    assert_eq!(
        service
            .restore_control("/different", Some("restore"))
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let tasks = std::mem::take(&mut *queue.0.lock().unwrap());
    for task in tasks {
        task();
    }
    assert_eq!(
        operation(&service, &receipts[0].id).state,
        OperationState::Succeeded
    );
}
fn immediate_restore(ready: bool) -> (JobService, Arc<Queue>, Arc<RestoreRuntime>) {
    let mut session = Session::default();
    let Prepared::Plan(plan) = session
        .prepare(FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0))
        .unwrap()
    else {
        panic!("plan")
    };
    let runtime = Arc::new(RestoreRuntime {
        ready,
        runs: AtomicUsize::new(0),
        descriptor: RecoveryDescriptor {
            plan,
            config: session.config,
            sql: "SELECT 1".into(),
        },
        barrier: Barrier::new(1),
        loads: AtomicUsize::new(0),
        unavailable: AtomicBool::new(false),
    });
    let queue = Arc::new(Queue::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        runtime.clone(),
        queue.clone(),
        Arc::new(ClockPort(AtomicU64::new(1))),
        "queue-test".into(),
    )
    .with_checkpoint_root("/virtual".into());
    (service, queue, runtime)
}
#[test]
fn restore_requires_recovery_readiness_and_queued_cancellation_runs_no_user_code() {
    for cancel in [false, true] {
        let (service, queue, runtime) = immediate_restore(false);
        let op = service.restore_control("/point", Some("restore")).unwrap();
        if cancel {
            service
                .control(&op.job_id, OperationKind::Cancel, Some("cancel"))
                .unwrap();
        }
        for task in std::mem::take(&mut *queue.0.lock().unwrap()) {
            task();
        }
        let state = operation(&service, &op.id);
        assert_eq!(
            state.state,
            if cancel {
                OperationState::Cancelled
            } else {
                OperationState::Failed
            }
        );
        assert_eq!(
            state.error.unwrap().code,
            if cancel {
                ErrorCode::Cancelled
            } else {
                ErrorCode::Internal
            }
        );
        assert_eq!(runtime.runs.load(Ordering::Relaxed), usize::from(!cancel));
    }
}
#[test]
fn registry_limit_preserves_replay_and_does_not_disable_shutdown_cancellation() {
    let (service, queue, runtime) = immediate_restore(true);
    let session = service.create_session().unwrap();
    let first = service.submit(&session, "SELECT 1", None).unwrap().job_ids[0].clone();
    let other = service.submit(&session, "SELECT 1", None).unwrap().job_ids[0].clone();
    let original = service
        .control(&first, OperationKind::Cancel, Some("first"))
        .unwrap();
    let mut bounded = false;
    for _ in 0..5000 {
        match service.control(&first, OperationKind::Cancel, None) {
            Ok(_) => {}
            Err(error) => {
                assert_eq!(error.code, ErrorCode::ResourceExhausted);
                bounded = true;
                break;
            }
        }
    }
    assert!(bounded);
    assert_eq!(
        service
            .control(&first, OperationKind::Cancel, Some("first"))
            .unwrap()
            .id,
        original.id
    );
    service.cancel_all();
    assert_eq!(service.job(&other).unwrap().state, JobState::Cancelled);
    for task in std::mem::take(&mut *queue.0.lock().unwrap()) {
        task();
    }
    assert_eq!(runtime.runs.load(Ordering::Relaxed), 0);
}

#[test]
fn dispatched_manual_checkpoint_waits_for_its_own_correlated_runtime_start() {
    let (service, threads, events, gate, job) = setup(Scenario::Correlated);
    expect(&events, "waiting");
    let manual = service
        .control(&job, OperationKind::Checkpoint, Some("manual"))
        .unwrap();
    gate.send(()).unwrap();
    expect(&events, "dispatched");
    assert_eq!(
        operation(&service, &manual.id).state,
        OperationState::Running
    );
    gate.send(()).unwrap();
    expect(&events, "periodic_done");
    let pending = operation(&service, &manual.id);
    assert_eq!(pending.state, OperationState::Running);
    assert!(pending.snapshot_id.is_none());
    gate.send(()).unwrap();
    expect(&events, "manual_done");
    let completed = operation(&service, &manual.id);
    assert_eq!(completed.state, OperationState::Succeeded);
    assert_eq!(completed.snapshot_id, Some(2));
    service.cancel(&job).unwrap();
    gate.send(()).unwrap();
    threads.join();
}
