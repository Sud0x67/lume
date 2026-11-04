//! Exercise lifecycle use cases with deterministic ports, without HTTP or a live worker.
use lume_application::*;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
#[derive(Default)]
struct Queue(Mutex<Vec<Box<dyn FnOnce() + Send>>>);
impl BackgroundExecutor for Queue {
    fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
        self.0.lock().unwrap().push(task)
    }
}
impl Queue {
    fn run(&self) {
        let tasks = std::mem::take(&mut *self.0.lock().unwrap());
        for task in tasks {
            task();
        }
    }
}
struct FixedClock;
impl Clock for FixedClock {
    fn now_millis(&self) -> u64 {
        1234
    }
}
#[derive(Default)]
struct Runtime {
    runs: AtomicUsize,
}
impl ExecutionRuntime for Runtime {
    fn execute(
        &self,
        plan: &PhysicalPlan,
        _: &SessionConfig,
        _: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        Ok(ExecutionResult {
            stopped: false,
            schema: plan.output_schema.clone(),
            rows: vec![vec![Value::Int(1)]],
            metrics: Metrics::default(),
            output_files: vec![],
            preview_truncated: false,
        })
    }
}
fn service() -> (JobService, Arc<Queue>, Arc<Runtime>) {
    let queue = Arc::new(Queue::default());
    let runtime = Arc::new(Runtime::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        runtime.clone(),
        queue.clone(),
        Arc::new(FixedClock),
        "test-instance".into(),
    );
    (service, queue, runtime)
}
#[test]
fn idempotent_submission_queues_one_job_and_separates_result_views() {
    let (service, queue, runtime) = service();
    let session = service.create_session().unwrap();
    let first = service
        .submit(&session, "SELECT 1", Some("request-1"))
        .unwrap();
    let retry = service
        .submit(&session, "SELECT 1", Some("request-1"))
        .unwrap();
    assert_eq!(first.id, retry.id);
    assert_eq!(first.job_ids, retry.job_ids);
    assert!(
        service
            .submit(&session, "SELECT 2", Some("request-1"))
            .is_err()
    );
    assert_eq!(
        service.job(&first.job_ids[0]).unwrap().state,
        JobState::Created
    );
    queue.run();
    assert_eq!(runtime.runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        service.operation(&first.id).unwrap().state,
        OperationState::Succeeded
    );
    let view = service.job(&first.job_ids[0]).unwrap();
    assert_eq!(view.created_at, 1234);
    assert_eq!(view.finished_at, Some(1234));
    assert_eq!(view.rows, vec![vec![Value::Int(1)]]);
    assert!(service.jobs()[0].rows.is_empty());
}
#[test]
fn cancellation_before_deployment_prevents_user_code_from_running() {
    let (service, queue, runtime) = service();
    let session = service.create_session().unwrap();
    let submitted = service.submit(&session, "SELECT 1", None).unwrap();
    let id = &submitted.job_ids[0];
    assert_eq!(service.cancel(id).unwrap(), JobState::Cancelled);
    queue.run();
    assert_eq!(runtime.runs.load(Ordering::SeqCst), 0);
    assert_eq!(service.cancel(id).unwrap(), JobState::Cancelled);
    assert_eq!(
        service.operation(&submitted.id).unwrap().state,
        OperationState::Cancelled
    );
}
#[test]
fn failed_script_preserves_and_launches_preceding_work_and_retries_the_same_receipt() {
    let (service, queue, runtime) = service();
    let session = service.create_session().unwrap();
    let sql =
        "CREATE TABLE t(id BIGINT) WITH ('connector'='datagen');SELECT 1;SELECT missing_column;";
    let receipt = service.submit(&session, sql, Some("script")).unwrap();
    assert!(receipt.error.is_some());
    assert_eq!(receipt.job_ids.len(), 1);
    assert!(
        service
            .session(&session)
            .unwrap()
            .catalog
            .table("t")
            .is_some()
    );
    queue.run();
    assert_eq!(runtime.runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        service.job(&receipt.job_ids[0]).unwrap().state,
        JobState::Succeeded
    );
    assert_eq!(
        service.operation(&receipt.id).unwrap().state,
        OperationState::Failed
    );
    let retry = service.submit(&session, sql, Some("script")).unwrap();
    assert_eq!(retry.id, receipt.id);
    queue.run();
    assert_eq!(runtime.runs.load(Ordering::SeqCst), 1);
}

#[test]
fn durable_sql_publication_failure_does_not_launch_jobs_or_mutate_the_session() {
    struct FailingJournal;
    impl SqlJournal for FailingJournal {
        fn create_session(&self, _: &str, s: &Session, _: &SqlSessionLease) -> Result<Session> {
            Ok(s.clone())
        }
        fn commit(&self, _: &SqlTransaction) -> Result<Session> {
            Err(Error::new(ErrorCode::Io, "publication failed"))
        }
        fn close_sessions(&self, _: &SqlSessionClosure) -> Result<()> {
            Err(Error::new(ErrorCode::Io, "publication failed"))
        }
        fn recover(&self) -> Result<SqlRegistry> {
            Ok(SqlRegistry::default())
        }
    }
    struct Durable;
    impl ExecutionRuntime for Durable {
        fn sql_journal(&self) -> Option<Arc<dyn SqlJournal>> {
            Some(Arc::new(FailingJournal))
        }
        fn admit_execution(
            &self,
            _: &PhysicalPlan,
            _: &SessionConfig,
            _: &ExecutionContext,
            _: u64,
            _: RestartPolicy,
        ) -> Result<()> {
            panic!("must use atomic SQL admission")
        }
        fn execute(
            &self,
            _: &PhysicalPlan,
            _: &SessionConfig,
            _: &dyn ExecutionControl,
            _: &mut dyn ExecutionObserver,
        ) -> Result<ExecutionResult> {
            panic!("must not execute")
        }
    }
    let queue = Arc::new(Queue::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        Arc::new(Durable),
        queue.clone(),
        Arc::new(FixedClock),
        "sql-test".into(),
    );
    let id = service.create_session().unwrap();
    assert!(service.submit(&id,"SET 'execution.runtime-mode'='batch';CREATE TABLE events(v BIGINT) WITH ('connector'='datagen');SELECT 1",Some("failed-request")).is_err());
    assert_eq!(
        service.session(&id).unwrap().config.mode,
        ExecutionMode::Streaming
    );
    assert!(service.session(&id).unwrap().catalog.tables().is_empty());
    assert!(service.jobs().is_empty());
    assert!(queue.0.lock().unwrap().is_empty());
    assert!(service.close_sql_session(&id, None).is_err());
    assert!(service.sql_session_view(&id).unwrap().closed.is_none());
}

#[test]
fn change_preview_retracts_the_exact_float_payload_before_equal_zero_fallbacks() {
    struct Changing;
    impl ExecutionRuntime for Changing {
        fn execute(
            &self,
            _: &PhysicalPlan,
            _: &SessionConfig,
            _: &dyn ExecutionControl,
            o: &mut dyn ExecutionObserver,
        ) -> Result<ExecutionResult> {
            let nan = f64::from_bits(0x7ff8000000000001);
            for (op, value) in [
                (RowOp::Insert, -0.0),
                (RowOp::Insert, 0.0),
                (RowOp::Delete, 0.0),
                (RowOp::Insert, nan),
                (RowOp::Delete, nan),
            ] {
                o.changes(&[Change {
                    op,
                    row: vec![Value::Float(value)],
                }]);
            }
            // Keep the incremental preview visible rather than replacing it
            // with an engine-provided final materialization.
            Err(Error::new(ErrorCode::Io, "test task failure after changes"))
        }
    }
    let queue = Arc::new(Queue::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        Arc::new(Changing),
        queue.clone(),
        Arc::new(FixedClock),
        "float-view".into(),
    );
    let session = service.create_session().unwrap();
    let submitted = service
        .submit(&session, "SELECT CAST(0 AS DOUBLE)", None)
        .unwrap();
    queue.run();
    let view = service.job(&submitted.job_ids[0]).unwrap();
    assert_eq!(view.state, JobState::Failed);
    assert_eq!(view.rows.len(), 1);
    let Value::Float(value) = view.rows[0][0] else {
        panic!("float")
    };
    assert_eq!(value.to_bits(), (-0.0f64).to_bits());
}
