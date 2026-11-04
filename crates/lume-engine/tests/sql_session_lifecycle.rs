use lume_application::*;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
use std::sync::{
    Arc, Barrier, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
#[derive(Default)]
struct Time(AtomicU64);
impl Clock for Time {
    fn now_millis(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}
impl Time {
    fn set(&self, n: u64) {
        self.0.store(n, Ordering::SeqCst)
    }
}
#[derive(Default)]
struct Queue(Mutex<Vec<Box<dyn FnOnce() + Send>>>);
impl BackgroundExecutor for Queue {
    fn spawn(&self, f: Box<dyn FnOnce() + Send>) {
        self.0.lock().unwrap().push(f)
    }
}
impl Queue {
    fn run(&self) {
        for f in std::mem::take(&mut *self.0.lock().unwrap()) {
            f();
        }
    }
}
#[derive(Default)]
struct Runtime(AtomicUsize);
impl ExecutionRuntime for Runtime {
    fn execute(
        &self,
        p: &PhysicalPlan,
        _: &SessionConfig,
        c: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        assert!(!c.cancelled());
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ExecutionResult {
            stopped: false,
            schema: p.output_schema.clone(),
            rows: vec![vec![Value::Int(1)]],
            metrics: Metrics::default(),
            output_files: vec![],
            preview_truncated: false,
        })
    }
}
fn setup(timeout: Option<u64>) -> (Arc<JobService>, Arc<Time>, Arc<Queue>, Arc<Runtime>) {
    let clock = Arc::new(Time::default());
    clock.set(100);
    let queue = Arc::new(Queue::default());
    let runtime = Arc::new(Runtime::default());
    let service = JobService::new(
        Arc::new(FlinkSqlFrontend),
        runtime.clone(),
        queue.clone(),
        clock.clone(),
        "session-test".into(),
    )
    .with_sql_session_idle_timeout(timeout)
    .unwrap();
    (Arc::new(service), clock, queue, runtime)
}
#[test]
fn close_releases_catalog_but_keeps_partial_receipt_and_queued_job() {
    let (s, _, q, r) = setup(None);
    let id = s.create_session().unwrap();
    let text = "SET 'execution.runtime-mode'='batch';CREATE TABLE t(k INT) WITH ('connector'='datagen');SELECT 1;SELECT absent";
    let receipt = s.submit(&id, text, Some("original")).unwrap();
    assert!(receipt.error.is_some());
    assert_eq!(receipt.job_ids.len(), 1);
    assert_eq!(
        s.close_sql_session(&id, Some("other")).unwrap_err().code,
        ErrorCode::Conflict
    );
    assert!(s.session(&id).unwrap().catalog.table("t").is_some());
    let closed = s.close_sql_session(&id, Some("session-test")).unwrap();
    assert_eq!(closed.reason, SqlSessionCloseReason::Manual);
    assert_eq!(
        s.close_sql_session(&id, Some("old-instance")).unwrap(),
        closed
    );
    let info = s.sql_session_view(&id).unwrap();
    assert!(info.session.is_none());
    assert_eq!(info.closed, Some(closed));
    assert_eq!(s.session(&id).err().unwrap().code, ErrorCode::Conflict);
    assert!(s.explain(Some(&id), "SELECT 1").is_err());
    assert!(s.submit(&id, "SELECT 2", Some("new")).is_err());
    assert_eq!(
        s.submit(&id, text, Some("original")).unwrap().id,
        receipt.id
    );
    assert_eq!(
        s.submit(&id, "SELECT 2", Some("original"))
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    q.run();
    assert_eq!(r.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        s.job(&receipt.job_ids[0]).unwrap().state,
        JobState::Succeeded
    );
    assert_eq!(
        s.operation(&receipt.id).unwrap().state,
        OperationState::Failed
    );
    let fresh = s.create_session().unwrap();
    assert!(s.session(&fresh).unwrap().catalog.tables().is_empty());
}
#[test]
fn idle_deadline_uses_new_admissions_and_is_not_extended_by_reads_or_replay() {
    let (s, t, q, r) = setup(Some(100));
    let id = s.create_session().unwrap();
    assert_eq!(
        s.sql_session_view(&id).unwrap().lease.expires_at(),
        Some(200)
    );
    t.set(150);
    let receipt = s.submit(&id, "SELECT 1", Some("key")).unwrap();
    assert_eq!(
        s.sql_session_view(&id).unwrap().lease.expires_at(),
        Some(250)
    );
    t.set(200);
    assert_eq!(
        s.submit(&id, "SELECT 1", Some("key")).unwrap().id,
        receipt.id
    );
    t.set(149);
    assert_eq!(s.sql_session_view(&id).unwrap().lease.last_activity_at, 150);
    t.set(249);
    assert!(s.sql_session_view(&id).unwrap().closed.is_none());
    t.set(250);
    assert_eq!(s.expire_sql_sessions().unwrap(), 1);
    let c = s.sql_session_view(&id).unwrap().closed.unwrap();
    assert_eq!(c.reason, SqlSessionCloseReason::IdleTimeout);
    assert_eq!(c.closed_at, 250);
    assert_eq!(s.expire_sql_sessions().unwrap(), 0);
    assert!(s.submit(&id, "SELECT 2", None).is_err());
    assert_eq!(
        s.submit(&id, "SELECT 1", Some("key")).unwrap().id,
        receipt.id
    );
    q.run();
    assert_eq!(r.0.load(Ordering::SeqCst), 1);
    let fresh = s.create_session().unwrap();
    assert_eq!(
        s.sql_session_view(&fresh).unwrap().lease.expires_at(),
        Some(350)
    );
    let mut extreme = SqlSessionLease {
        created_at: 1,
        last_activity_at: u64::MAX - 2,
        idle_timeout_ms: Some(10),
    };
    assert_eq!(extreme.expires_at(), Some(u64::MAX));
    extreme.touch(1);
    assert!(extreme.expired(u64::MAX));
}
#[test]
fn active_capacity_is_reclaimed_and_only_unreferenced_closures_are_evicted() {
    let (s, t, _, _) = setup(None);
    let protected = s.create_session().unwrap();
    let receipt = s.submit(&protected, "SHOW TABLES", Some("retain")).unwrap();
    s.close_sql_session(&protected, None).unwrap();
    let ids: Vec<_> = (0..512).map(|_| s.create_session().unwrap()).collect();
    assert_eq!(
        s.create_session().unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    s.close_sql_session(&ids[0], None).unwrap();
    for i in 0..4100 {
        t.set(200 + i);
        let id = s.create_session().unwrap();
        s.close_sql_session(&id, None).unwrap();
    }
    assert_eq!(
        s.sql_session_view(&ids[0]).err().unwrap().code,
        ErrorCode::NotFound
    );
    assert!(s.sql_session_view(&protected).unwrap().closed.is_some());
    assert_eq!(
        s.submit(&protected, "SHOW TABLES", Some("retain"))
            .unwrap()
            .id,
        receipt.id
    );
    let final_id = s.create_session().unwrap();
    assert_eq!(
        s.create_session().unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    s.close_sql_session(&final_id, None).unwrap();
}
#[test]
fn simultaneous_close_and_submit_linearize_without_cancelling_accepted_work() {
    let (s, _, q, r) = setup(None);
    let mut accepted = 0;
    for _ in 0..32 {
        let id = s.create_session().unwrap();
        let gate = Arc::new(Barrier::new(3));
        let a = {
            let s = s.clone();
            let id = id.clone();
            let gate = gate.clone();
            std::thread::spawn(move || {
                gate.wait();
                s.submit(&id, "SELECT 1", Some("race"))
            })
        };
        let b = {
            let s = s.clone();
            let id = id.clone();
            let gate = gate.clone();
            std::thread::spawn(move || {
                gate.wait();
                s.close_sql_session(&id, None).unwrap()
            })
        };
        gate.wait();
        let receipt = a.join().unwrap();
        b.join().unwrap();
        match receipt {
            Ok(receipt) => {
                accepted += 1;
                assert_eq!(
                    s.submit(&id, "SELECT 1", Some("race")).unwrap().id,
                    receipt.id
                )
            }
            Err(e) => assert_eq!(e.code, ErrorCode::Conflict),
        }
        assert!(s.submit(&id, "SELECT 2", Some("later")).is_err());
    }
    q.run();
    assert_eq!(r.0.load(Ordering::SeqCst), accepted);
}
