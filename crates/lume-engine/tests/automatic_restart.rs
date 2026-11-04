//! Restart scheduling is an application use case; no network or filesystem is
//! needed to prove cancellation, retry limits and control-command isolation.
use lume_application::*;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[derive(Default)]
struct Queue(Mutex<Vec<Box<dyn FnOnce() + Send>>>);
impl BackgroundExecutor for Queue {
    fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
        self.0.lock().unwrap().push(task);
    }
}
impl Queue {
    fn run(&self) {
        let task = self.0.lock().unwrap().pop().unwrap();
        task();
    }
}
struct Time(AtomicU64);
impl Clock for Time {
    fn now_millis(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed)
    }
}
struct Timer;
impl RestartTimer for Timer {
    fn wait(&self, _: u64, control: &dyn ExecutionControl) -> bool {
        !control.cancelled()
    }
}
struct Runtime {
    calls: AtomicUsize,
    fail: ErrorCode,
    always: bool,
    contexts: Mutex<Vec<ExecutionContext>>,
    hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    stop: AtomicBool,
}
impl Runtime {
    fn new(code: ErrorCode, always: bool) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            fail: code,
            always,
            contexts: Mutex::new(vec![]),
            hook: Mutex::new(None),
            stop: AtomicBool::new(false),
        }
    }
}
impl ExecutionRuntime for Runtime {
    fn supports_automatic_restart(&self) -> bool {
        true
    }
    fn correlates_snapshots(&self) -> bool {
        true
    }
    fn reports_deployment(&self) -> bool {
        true
    }
    fn restart_checkpoint(
        &self,
        _: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<String> {
        assert!(!control.cancelled());
        Ok("/durable/newest-decided-not-yet-reported.json".into())
    }
    fn execute(
        &self,
        _: &PhysicalPlan,
        _: &SessionConfig,
        _: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        unreachable!()
    }
    fn execute_with_context(
        &self,
        plan: &PhysicalPlan,
        _: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        self.contexts.lock().unwrap().push(context.clone());
        observer.task_deployed(&TaskPlacement {
            task_id: None,
            role: TaskRole::Whole,
            worker_id: "worker".into(),
            attempt_id: format!("a{call}"),
            process_id: 12,
        });
        observer.started();
        if let Some(hook) = self.hook.lock().unwrap().take() {
            hook();
        }
        if call == 0 {
            // A manual command from the first attempt must not survive its failure.
            if let Some(command) = control.snapshot_command() {
                self.stop
                    .store(command.kind == SnapshotKind::Stop, Ordering::Relaxed);
            }
        } else {
            assert!(control.snapshot_command().is_none());
            assert_eq!(
                context.restore_from.as_deref(),
                Some("/durable/newest-decided-not-yet-reported.json")
            );
            observer.restored(
                &[vec![Value::Int(7)]],
                &Metrics {
                    input_rows: 7,
                    ..Default::default()
                },
            );
        }
        if call == 0 || self.always {
            return Err(Error::new(self.fail.clone(), "injected task failure"));
        }
        Ok(ExecutionResult {
            stopped: false,
            schema: plan.output_schema.clone(),
            rows: vec![vec![Value::Int(8)]],
            metrics: Metrics {
                input_rows: 8,
                ..Default::default()
            },
            output_files: vec![],
            preview_truncated: false,
        })
    }
}
fn setup(
    runtime: Arc<Runtime>,
    attempts: u16,
    timer: Arc<dyn RestartTimer>,
) -> (Arc<JobService>, Arc<Queue>, String) {
    let queue = Arc::new(Queue::default());
    let service = Arc::new(
        JobService::new(
            Arc::new(FlinkSqlFrontend),
            runtime,
            queue.clone(),
            Arc::new(Time(AtomicU64::new(1))),
            "restart-test".into(),
        )
        .with_checkpoint_root("/durable".into())
        .with_restart_policy(
            RestartPolicy {
                attempts,
                delay_ms: 100,
            },
            timer,
        )
        .unwrap(),
    );
    let session = service.create_session().unwrap();
    let id = service
        .submit(&session, "SELECT v FROM (VALUES (1)) AS t(v)", None)
        .unwrap()
        .job_ids[0]
        .clone();
    (service, queue, id)
}
#[test]
fn io_failure_restarts_same_job_from_durable_cut_with_new_placements_and_settles_old_commands() {
    let runtime = Arc::new(Runtime::new(ErrorCode::Io, false));
    let (service, queue, id) = setup(runtime.clone(), 2, Arc::new(Timer));
    let op = Arc::new(Mutex::new(None));
    let (s, j, o) = (service.clone(), id.clone(), op.clone());
    *runtime.hook.lock().unwrap() = Some(Box::new(move || {
        *o.lock().unwrap() = Some(
            s.control(&j, OperationKind::Savepoint, Some("save"))
                .unwrap()
                .id,
        );
    }));
    queue.run();
    let view = service.job(&id).unwrap();
    assert_eq!(view.state, JobState::Succeeded);
    assert_eq!(view.rows, vec![vec![Value::Int(8)]]);
    assert_eq!(view.metrics.input_rows, 8);
    assert_eq!(view.restarts.len(), 1);
    assert!(view.restarts[0].ready_at.is_some());
    assert_eq!(view.restarts[0].previous_placements[0].attempt_id, "a0");
    assert_eq!(view.placements.len(), 1);
    assert_eq!(view.placements[0].attempt_id, "a1");
    assert_eq!(service.jobs().len(), 1);
    let operation = service
        .operation(op.lock().unwrap().as_ref().unwrap())
        .unwrap();
    assert_eq!(operation.state, OperationState::Failed);
}
#[test]
fn retries_are_bounded_and_validation_errors_are_not_retried() {
    for (code, calls) in [
        (ErrorCode::Io, 3),
        (ErrorCode::Validation, 1),
        (ErrorCode::Internal, 1),
        (ErrorCode::ResourceExhausted, 1),
    ] {
        let runtime = Arc::new(Runtime::new(code, true));
        let (service, queue, id) = setup(runtime.clone(), 2, Arc::new(Timer));
        queue.run();
        assert_eq!(service.job(&id).unwrap().state, JobState::Failed);
        assert_eq!(runtime.calls.load(Ordering::Relaxed), calls);
    }
}
struct CancelTimer(Mutex<Option<Box<dyn FnOnce() + Send>>>);
impl RestartTimer for CancelTimer {
    fn wait(&self, _: u64, control: &dyn ExecutionControl) -> bool {
        self.0.lock().unwrap().take().unwrap()();
        assert!(control.cancelled());
        false
    }
}
#[test]
fn cancellation_during_backoff_never_deploys_another_attempt() {
    let timer = Arc::new(CancelTimer(Mutex::new(None)));
    let runtime = Arc::new(Runtime::new(ErrorCode::Io, false));
    let (service, queue, id) = setup(runtime.clone(), 3, timer.clone());
    let (s, j) = (service.clone(), id.clone());
    *timer.0.lock().unwrap() = Some(Box::new(move || {
        assert_eq!(s.job(&j).unwrap().state, JobState::Recovering);
        s.control(&j, OperationKind::Cancel, None).unwrap();
    }));
    queue.run();
    assert_eq!(service.job(&id).unwrap().state, JobState::Cancelled);
    assert_eq!(runtime.calls.load(Ordering::Relaxed), 1);
}
#[test]
fn stop_intent_prevents_automatic_restart() {
    let runtime = Arc::new(Runtime::new(ErrorCode::Io, false));
    let (service, queue, id) = setup(runtime.clone(), 3, Arc::new(Timer));
    let (s, j) = (service.clone(), id.clone());
    *runtime.hook.lock().unwrap() = Some(Box::new(move || {
        s.control(&j, OperationKind::Stop, None).unwrap();
    }));
    queue.run();
    assert!(runtime.stop.load(Ordering::Relaxed));
    assert!(service.job(&id).unwrap().restarts.is_empty());
    assert_eq!(runtime.calls.load(Ordering::Relaxed), 1);
}

struct CommitFailure {
    failed: AtomicBool,
    selected: AtomicU64,
}
struct CommitObserver<'a> {
    inner: &'a mut dyn ExecutionObserver,
    failed: &'a AtomicBool,
}
impl ExecutionObserver for CommitObserver<'_> {
    fn changes(&mut self, c: &[Change]) {
        self.inner.changes(c);
    }
    fn metrics(&mut self, m: &Metrics) {
        self.inner.metrics(m);
    }
    fn checkpoint(&mut self, p: &CheckpointInfo) {
        self.inner.checkpoint(p);
    }
    fn checkpoint_cleanup(&mut self, c: &CheckpointCleanup) {
        self.inner.checkpoint_cleanup(c);
    }
    fn snapshot_attempt(&mut self, a: &SnapshotAttempt) {
        self.inner.snapshot_attempt(a);
    }
    fn restored(&mut self, r: &[Vec<Value>], m: &Metrics) {
        self.inner.restored(r, m);
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        if p.id == 2 && !self.failed.swap(true, Ordering::Relaxed) {
            return Err(Error::new(
                ErrorCode::Io,
                "injected lost decision callback before publish",
            ));
        }
        Ok(())
    }
}
impl ExecutionRuntime for CommitFailure {
    fn supports_automatic_restart(&self) -> bool {
        true
    }
    fn correlates_snapshots(&self) -> bool {
        true
    }
    fn execute(
        &self,
        _: &PhysicalPlan,
        _: &SessionConfig,
        _: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        unreachable!()
    }
    fn restart_checkpoint(
        &self,
        c: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<String> {
        let location = lume_engine::LocalRuntime.restart_checkpoint(c, control)?;
        self.selected.store(
            lume_engine::checkpoint::read(&location)?.id,
            Ordering::Relaxed,
        );
        Ok(location)
    }
    fn execute_with_context(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        control: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        lume_engine::LocalRuntime.execute_with_context(
            p,
            c,
            x,
            control,
            &mut CommitObserver {
                inner: o,
                failed: &self.failed,
            },
        )
    }
}
#[test]
fn real_commit_failure_recovers_the_unreported_newest_decision_and_rejects_corruption_or_live_writer()
 {
    let root = std::env::temp_dir().join(format!(
        "lume-auto-commit-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let runtime = Arc::new(CommitFailure {
        failed: AtomicBool::new(false),
        selected: AtomicU64::new(0),
    });
    let queue = Arc::new(Queue::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        runtime.clone(),
        queue.clone(),
        Arc::new(Time(AtomicU64::new(1))),
        "real-commit".into(),
    )
    .with_checkpoint_root(root.join("state").to_string_lossy().into_owned())
    .with_restart_policy(
        RestartPolicy {
            attempts: 1,
            delay_ms: 0,
        },
        Arc::new(Timer),
    )
    .unwrap();
    let session = service.create_session().unwrap();
    let sql = format!(
        "SET 'execution.checkpointing.interval'='5 ms'; CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','rows-per-second'='500','number-of-rows'='60'); CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json'); INSERT INTO output SELECT id FROM events",
        root.join("out").display()
    );
    let submission = service.submit(&session, &sql, None).unwrap();
    assert!(submission.error.is_none(), "{:?}", submission.error);
    let id = &submission.job_ids[0];
    queue.run();
    let job = service.job(id).unwrap();
    assert_eq!(job.state, JobState::Succeeded, "{:?}", job.error);
    assert_eq!(runtime.selected.load(Ordering::Relaxed), 2);
    assert_eq!(job.restarts.len(), 1);
    let mut rows = std::fs::read_dir(root.join("out"))
        .unwrap()
        .map(|p| p.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .flat_map(|p| {
            std::fs::read_to_string(p)
                .unwrap()
                .lines()
                .map(|line| {
                    serde_json::from_str::<serde_json::Value>(line).unwrap()["id"]
                        .as_str()
                        .unwrap()
                        .parse::<i64>()
                        .unwrap()
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    rows.sort();
    assert_eq!(rows, (1..=60).collect::<Vec<_>>());
    let context = ExecutionContext {
        job_id: id.clone(),
        checkpoint_root: Some(root.join("state").to_string_lossy().into_owned()),
        ..Default::default()
    };
    let location = lume_engine::checkpoint::restart_checkpoint(&context).unwrap();
    let checkpoint = lume_engine::checkpoint::read(&location).unwrap();
    let lease = lume_engine::checkpoint::Lineage::acquire(&context, Some((&checkpoint, &location)))
        .unwrap();
    assert_eq!(
        lume_engine::checkpoint::restart_checkpoint(&context)
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    drop(lease);
    std::fs::write(&location, "corrupt newest manifest").unwrap();
    assert!(lume_engine::checkpoint::restart_checkpoint(&context).is_err());
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn certified_genesis_recovery_uses_no_fabricated_checkpoint_and_records_budget_before_redeployment()
{
    struct Genesis {
        calls: AtomicUsize,
        scheduled: AtomicUsize,
    }
    impl ExecutionRuntime for Genesis {
        fn supports_automatic_restart(&self) -> bool {
            true
        }
        fn correlates_snapshots(&self) -> bool {
            true
        }
        fn restart_checkpoint(
            &self,
            _: &ExecutionContext,
            _: &dyn ExecutionControl,
        ) -> Result<String> {
            panic!("a certified genesis has no checkpoint path")
        }
        fn restart_position(
            &self,
            _: &ExecutionContext,
            _: &dyn ExecutionControl,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        fn restart_scheduled(&self, _: &ExecutionContext, r: &RestartAttempt) -> Result<()> {
            assert_eq!(r.number, 1);
            self.scheduled.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn execute(
            &self,
            _: &PhysicalPlan,
            _: &SessionConfig,
            _: &dyn ExecutionControl,
            _: &mut dyn ExecutionObserver,
        ) -> Result<ExecutionResult> {
            unreachable!()
        }
        fn execute_with_context(
            &self,
            p: &PhysicalPlan,
            _: &SessionConfig,
            x: &ExecutionContext,
            _: &dyn ExecutionControl,
            o: &mut dyn ExecutionObserver,
        ) -> Result<ExecutionResult> {
            assert!(x.restore_from.is_none());
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                return Err(Error::new(
                    ErrorCode::Io,
                    "Worker exited before initial cut",
                ));
            }
            assert_eq!(self.scheduled.load(Ordering::SeqCst), 1);
            o.restored(&[], &Metrics::default());
            Ok(ExecutionResult {
                stopped: false,
                schema: p.output_schema.clone(),
                rows: vec![vec![Value::Int(1)]],
                metrics: Metrics {
                    input_rows: 1,
                    ..Default::default()
                },
                output_files: vec![],
                preview_truncated: false,
            })
        }
    }
    let runtime = Arc::new(Genesis {
        calls: AtomicUsize::new(0),
        scheduled: AtomicUsize::new(0),
    });
    let queue = Arc::new(Queue::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        runtime.clone(),
        queue.clone(),
        Arc::new(Time(AtomicU64::new(1))),
        "genesis".into(),
    )
    .with_checkpoint_root("/durable".into())
    .with_restart_policy(
        RestartPolicy {
            attempts: 1,
            delay_ms: 0,
        },
        Arc::new(Timer),
    )
    .unwrap();
    let session = service.create_session().unwrap();
    let id = service
        .submit(&session, "SELECT 1", None)
        .unwrap()
        .job_ids
        .remove(0);
    queue.run();
    let result = service.job(&id).unwrap();
    assert_eq!(result.state, JobState::Succeeded);
    assert_eq!(result.restarts.len(), 1);
    assert!(result.restarts[0].restore_from.is_none());
    assert_eq!(runtime.calls.load(Ordering::SeqCst), 2);
}
