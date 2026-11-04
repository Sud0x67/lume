//! Checkpoint maintenance port, independent of storage and task transport.
use lume_core::*;
#[derive(Clone, Debug)]
pub struct SavepointDisposal {
    pub key: String,
    pub location: String,
    pub checkpoint_id: u64,
    pub completed_at: u64,
    /// Immutable receipt counts, not incremental per-request counters.
    pub reclaimed_files: u64,
    pub reclaimed_bytes: u64,
    pub retained_files: Vec<String>,
}
pub trait CheckpointMaintenance: Send + Sync {
    fn lineage(&self) -> &str;
    fn dispose(&self, location: &str, key: &str) -> Result<SavepointDisposal>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::*;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    type Task = Box<dyn FnOnce() + Send>;
    #[derive(Default)]
    struct Queued(Mutex<Vec<Task>>);
    impl BackgroundExecutor for Queued {
        fn spawn(&self, t: Task) {
            self.0.lock().unwrap().push(t);
        }
    }
    struct Front;
    impl SqlFrontend for Front {
        fn parse(&self, _: &str) -> Result<Vec<Statement>> {
            Ok(vec![])
        }
    }
    struct Clock;
    impl crate::Clock for Clock {
        fn now_millis(&self) -> u64 {
            0
        }
    }
    struct Runtime;
    impl ExecutionRuntime for Runtime {
        fn execute(
            &self,
            _: &PhysicalPlan,
            _: &SessionConfig,
            _: &dyn ExecutionControl,
            _: &mut dyn ExecutionObserver,
        ) -> Result<ExecutionResult> {
            Err(Error::unsupported("execution is not used in this test"))
        }
    }
    #[test]
    fn disposal_admission_is_bounded_and_errors_return_the_background_capacity() {
        let background = Arc::new(Queued::default());
        let service = Arc::new(JobService::new(
            Arc::new(Front),
            Arc::new(Runtime),
            background.clone(),
            Arc::new(Clock),
            "owner".into(),
        ));
        let replies = Arc::new(AtomicUsize::new(0));
        for n in 0..32 {
            let done = replies.clone();
            service
                .dispatch_disposal(
                    "unused".into(),
                    format!("key-{n}"),
                    Box::new(move |r| {
                        assert_eq!(r.unwrap_err().code, ErrorCode::UnsupportedFeature);
                        done.fetch_add(1, Ordering::Relaxed);
                    }),
                )
                .unwrap();
        }
        assert_eq!(
            service
                .dispatch_disposal(
                    "unused".into(),
                    "overflow".into(),
                    Box::new(|_| panic!("rejected request ran"))
                )
                .unwrap_err()
                .code,
            ErrorCode::ResourceExhausted
        );
        assert!(service.jobs().is_empty());
        let tasks = std::mem::take(&mut *background.0.lock().unwrap());
        for t in tasks {
            t();
        }
        assert_eq!(replies.load(Ordering::Relaxed), 32);
        service
            .dispatch_disposal(
                "unused".into(),
                "after-drain".into(),
                Box::new(|r| assert!(r.is_err())),
            )
            .unwrap();
        for t in std::mem::take(&mut *background.0.lock().unwrap()) {
            t();
        }
    }
}
