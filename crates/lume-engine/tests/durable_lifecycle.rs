//! Application contracts: a durable adapter cannot be bypassed by API admission,
//! queued cancellation or startup reconstruction. No transport/storage DTOs here.
use lume_application::*;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
#[derive(Default)]
struct Background(Mutex<Vec<Box<dyn FnOnce() + Send>>>);
impl BackgroundExecutor for Background {
    fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
        self.0.lock().unwrap().push(task)
    }
}
impl Background {
    fn run(&self) {
        let tasks = std::mem::take(&mut *self.0.lock().unwrap());
        for task in tasks {
            task();
        }
    }
}
struct Time;
impl Clock for Time {
    fn now_millis(&self) -> u64 {
        100
    }
}
#[derive(Default)]
struct Durable {
    fail_admission: AtomicBool,
    fail_cancel: AtomicBool,
    admissions: Mutex<Vec<String>>,
    cancels: Mutex<Vec<String>>,
    outcomes: Mutex<Vec<Result<ExecutionResult>>>,
    recovered: Mutex<Vec<RecoveredExecution>>,
    executions: AtomicUsize,
}
impl ExecutionRuntime for Durable {
    fn admit_execution(
        &self,
        _: &PhysicalPlan,
        _: &SessionConfig,
        x: &ExecutionContext,
        _: u64,
        _: RestartPolicy,
    ) -> Result<()> {
        if self.fail_admission.load(Ordering::Acquire) {
            return Err(Error::new(ErrorCode::Io, "admission journal unavailable"));
        }
        self.admissions.lock().unwrap().push(x.job_id.clone());
        Ok(())
    }
    fn cancel_execution(&self, x: &ExecutionContext) -> Result<()> {
        if self.fail_cancel.load(Ordering::Acquire) {
            return Err(Error::new(
                ErrorCode::Io,
                "cancellation journal unavailable",
            ));
        }
        self.cancels.lock().unwrap().push(x.job_id.clone());
        Ok(())
    }
    fn finish_execution(&self, _: &ExecutionContext, r: &Result<ExecutionResult>) -> Result<()> {
        self.outcomes.lock().unwrap().push(r.clone());
        Ok(())
    }
    fn recover_executions(&self) -> Result<Vec<RecoveredExecution>> {
        Ok(self.recovered.lock().unwrap().clone())
    }
    fn execute(
        &self,
        p: &PhysicalPlan,
        _: &SessionConfig,
        _: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.executions.fetch_add(1, Ordering::Relaxed);
        Ok(result(p))
    }
}
fn result(p: &PhysicalPlan) -> ExecutionResult {
    ExecutionResult {
        stopped: false,
        schema: p.output_schema.clone(),
        rows: vec![vec![Value::Int(1)]],
        metrics: Metrics::default(),
        output_files: vec![],
        preview_truncated: false,
    }
}
fn service(runtime: Arc<Durable>, background: Arc<Background>) -> JobService {
    JobService::new(
        Arc::new(FlinkSqlFrontend),
        runtime,
        background,
        Arc::new(Time),
        "boot".into(),
    )
    .with_checkpoint_root("unused".into())
}
#[test]
fn admission_failure_never_acknowledges_or_enqueues_a_job() {
    let runtime = Arc::new(Durable::default());
    runtime.fail_admission.store(true, Ordering::Release);
    let background = Arc::new(Background::default());
    let service = service(runtime.clone(), background.clone());
    let session = service.create_session().unwrap();
    let receipt = service.submit(&session, "SELECT 1", None).unwrap();
    assert_eq!(receipt.error.unwrap().code, ErrorCode::Io);
    assert!(receipt.job_ids.is_empty());
    assert!(service.jobs().is_empty());
    background.run();
    assert_eq!(runtime.executions.load(Ordering::Acquire), 0);
}
#[test]
fn queued_cancel_is_acknowledged_only_after_durable_intent_and_never_runs_the_kernel() {
    let runtime = Arc::new(Durable::default());
    let background = Arc::new(Background::default());
    let service = service(runtime.clone(), background.clone());
    let session = service.create_session().unwrap();
    let receipt = service.submit(&session, "SELECT 1", None).unwrap();
    let id = &receipt.job_ids[0];
    assert_eq!(&*runtime.admissions.lock().unwrap(), &receipt.job_ids);
    runtime.fail_cancel.store(true, Ordering::Release);
    assert_eq!(service.cancel(id).unwrap_err().code, ErrorCode::Io);
    assert_eq!(service.job(id).unwrap().state, JobState::Created);
    runtime.fail_cancel.store(false, Ordering::Release);
    assert_eq!(service.cancel(id).unwrap(), JobState::Cancelled);
    assert_eq!(&*runtime.cancels.lock().unwrap(), &receipt.job_ids);
    background.run();
    assert_eq!(runtime.executions.load(Ordering::Acquire), 0);
    assert!(
        runtime.outcomes.lock().unwrap()[0]
            .as_ref()
            .is_err_and(|e| e.code == ErrorCode::Cancelled)
    );
}
#[test]
fn startup_reconstructs_same_job_and_terminal_history_through_the_application_lifecycle() {
    let runtime = Arc::new(Durable::default());
    let background = Arc::new(Background::default());
    let mut session = Session::default();
    let Prepared::Plan(plan) = session
        .prepare(FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0))
        .unwrap()
    else {
        panic!("plan")
    };
    let recovered = RecoveredExecution {
        plan: plan.clone(),
        config: session.config,
        context: ExecutionContext {
            job_id: "original-job".into(),
            ..Default::default()
        },
        created_at: 42,
        finished_at: None,
        outcome: None,
        checkpoints: vec![],
        restart_policy: RestartPolicy::default(),
        restarts: vec![],
        placements: vec![],
    };
    let mut terminal = recovered.clone();
    terminal.context.job_id = "finished-job".into();
    terminal.finished_at = Some(73);
    terminal.outcome = Some(Ok(result(&plan)));
    runtime
        .recovered
        .lock()
        .unwrap()
        .extend([recovered, terminal]);
    let service = service(runtime.clone(), background.clone());
    assert_eq!(service.recover_durable_jobs().unwrap(), 2);
    assert_eq!(
        service.job("finished-job").unwrap().state,
        JobState::Succeeded
    );
    assert_eq!(service.job("finished-job").unwrap().finished_at, Some(73));
    assert_eq!(
        service.job("original-job").unwrap().state,
        JobState::Created
    );
    background.run();
    let view = service.job("original-job").unwrap();
    assert_eq!(view.state, JobState::Succeeded);
    assert_eq!(view.created_at, 42);
    assert_eq!(runtime.executions.load(Ordering::Acquire), 1);
    assert!(runtime.admissions.lock().unwrap().is_empty());
    assert_eq!(
        service.recover_durable_jobs().unwrap_err().code,
        ErrorCode::Conflict
    );
}
