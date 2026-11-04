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
        self.0.lock().unwrap().push(task);
    }
}
struct ClockPort;
impl Clock for ClockPort {
    fn now_millis(&self) -> u64 {
        100
    }
}
struct Runtime {
    groups: Option<u16>,
    reads: AtomicUsize,
}
impl ExecutionRuntime for Runtime {
    fn supports_pre_input_stop(&self) -> bool {
        self.groups.is_some()
    }
    fn state_key_groups(&self) -> Option<u16> {
        self.groups
    }
    fn recovery_descriptor(&self, _: &str) -> Result<RecoveryDescriptor> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let mut session = Session::default();
        session.config.parallelism = 3;
        let Prepared::Plan(plan) =
            session.prepare(FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0))?
        else {
            panic!("plan")
        };
        Ok(RecoveryDescriptor {
            plan,
            config: session.config,
            sql: "frozen SQL".into(),
        })
    }
    fn execute(
        &self,
        _: &PhysicalPlan,
        _: &SessionConfig,
        _: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        unreachable!("queued only")
    }
}
fn setup(groups: Option<u16>) -> (JobService, Arc<Runtime>, Arc<Queue>) {
    let runtime = Arc::new(Runtime {
        groups,
        reads: AtomicUsize::new(0),
    });
    let queue = Arc::new(Queue::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        runtime.clone(),
        queue.clone(),
        Arc::new(ClockPort),
        "restore-test".into(),
    )
    .with_checkpoint_root("/virtual".into());
    (service, runtime, queue)
}
#[test]
fn rescale_control_freezes_parallelism_and_binds_it_to_the_idempotency_key() {
    let (service, runtime, queue) = setup(Some(8));
    let first = service
        .restore_control_with_parallelism("/virtual/point", Some("restore"), Some(5))
        .unwrap();
    let retry = service
        .restore_control_with_parallelism("/virtual/point", Some("restore"), Some(5))
        .unwrap();
    assert_eq!(first.id, retry.id);
    assert_eq!(runtime.reads.load(Ordering::Relaxed), 1);
    assert_eq!(queue.0.lock().unwrap().len(), 1);
    assert!(
        service
            .restore_control_with_parallelism("/virtual/point", Some("restore"), Some(3))
            .is_err()
    );
    assert!(
        service
            .restore_control("/virtual/point", Some("restore"))
            .is_err()
    );
    let job = service.job(&first.job_id).unwrap();
    assert_eq!(job.config.parallelism, 5);
    assert_eq!(job.sql, "frozen SQL");
    assert_eq!(job.key_groups, Some(8));
    service
        .check_control_instance(
            Some("restore-test"),
            "restore",
            &restore_payload("/virtual/point", Some(5)),
            Some("restore"),
        )
        .unwrap();
}
#[test]
fn unsupported_or_out_of_range_rescale_does_not_read_state_or_enqueue_work() {
    for (groups, p) in [(None, 3), (Some(8), 0), (Some(8), 9)] {
        let (service, runtime, queue) = setup(groups);
        assert!(
            service
                .restore_control_with_parallelism("/virtual/point", None, Some(p))
                .is_err()
        );
        assert_eq!(runtime.reads.load(Ordering::Relaxed), 0);
        assert!(queue.0.lock().unwrap().is_empty());
        assert!(service.jobs().is_empty());
    }
}
#[test]
fn default_restore_preserves_the_saved_configuration_and_historical_identity() {
    let (service, _, _) = setup(Some(8));
    let op = service
        .restore_control("/virtual/point", Some("legacy"))
        .unwrap();
    assert_eq!(service.job(&op.job_id).unwrap().config.parallelism, 3);
    assert_eq!(restore_payload("/virtual/point", None), "/virtual/point");
    assert_ne!(
        restore_payload("/virtual/point", Some(3)),
        restore_payload("/virtual/point", Some(5))
    );
}
#[test]
fn durable_restore_payload_requires_the_canonical_parallelism_and_location() {
    assert_eq!(
        restore_payload_parallelism("/point", "/point").unwrap(),
        None
    );
    assert_eq!(
        restore_payload_parallelism("/point", &restore_payload("/point", Some(5))).unwrap(),
        Some(5)
    );
    for payload in [
        "restore-parallelism:05\0/point",
        "restore-parallelism:0\0/point",
        "restore-parallelism:5\0/other",
        "arbitrary",
    ] {
        assert!(restore_payload_parallelism("/point", payload).is_err());
    }
}
#[test]
fn pre_input_stop_is_queued_only_for_an_explicitly_capable_runtime() {
    let (service, _, queue) = setup(Some(8));
    let session = service.create_session().unwrap();
    let job = service.submit(&session, "SELECT 1", None).unwrap().job_ids[0].clone();
    assert!(
        service
            .control(&job, OperationKind::Savepoint, None)
            .is_err()
    );
    let stop = service
        .control(&job, OperationKind::Stop, Some("early-stop"))
        .unwrap();
    assert_eq!(
        stop.id,
        service
            .control(&job, OperationKind::Stop, Some("early-stop"))
            .unwrap()
            .id
    );
    assert!(!stop.state.terminal());
    assert_eq!(service.job(&job).unwrap().state, JobState::Created);
    assert!(service.job(&job).unwrap().checkpoints.is_empty());
    assert_eq!(queue.0.lock().unwrap().len(), 1);
    let (legacy, _, _) = setup(None);
    let session = legacy.create_session().unwrap();
    let job = legacy.submit(&session, "SELECT 1", None).unwrap().job_ids[0].clone();
    assert!(legacy.control(&job, OperationKind::Stop, None).is_err());
}
