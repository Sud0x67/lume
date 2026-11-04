use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint};
use lume_sql::FlinkSqlFrontend;
use std::{fs, path::PathBuf};
struct Stop;
impl ExecutionControl for Stop {
    fn cancelled(&self) -> bool {
        false
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        Some(SnapshotKind::Stop)
    }
}
struct Observer {
    attempts: Vec<SnapshotAttempt>,
    phase: &'static str,
    output: PathBuf,
}
impl ExecutionObserver for Observer {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn snapshot_attempt(&mut self, a: &SnapshotAttempt) {
        self.attempts.push(a.clone());
        if a.phase == SnapshotAttemptPhase::Preparing && self.phase == "prepare" {
            fs::remove_dir_all(&self.output).unwrap();
        }
    }
    fn checkpoint_decided(&mut self, _: &CheckpointInfo) -> Result<()> {
        if self.phase == "decision" {
            return Err(Error::new(
                ErrorCode::Io,
                "injected decision acknowledgement loss",
            ));
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, _: &CheckpointInfo) -> Result<()> {
        if self.phase == "commit" {
            return Err(Error::new(
                ErrorCode::Io,
                "injected external acknowledgement loss",
            ));
        }
        Ok(())
    }
}
fn scenario(phase: &'static str) {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).unwrap();
    let root = std::env::temp_dir().join(format!("lume-attempt-{:x}", u128::from_le_bytes(id)));
    fs::create_dir_all(&root).unwrap();
    let output = root.join("output");
    let sql = format!(
        "CREATE TABLE t(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); CREATE TABLE o(v BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json'); INSERT INTO o SELECT v FROM t;",
        output.display()
    );
    let mut session = Session::default();
    let mut plan = None;
    for s in FlinkSqlFrontend.parse(&sql).unwrap() {
        if let Prepared::Plan(p) = session.prepare(s).unwrap() {
            plan = Some(p)
        }
    }
    let plan = plan.unwrap();
    let mut context = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(root.join("checkpoints").to_string_lossy().into_owned()),
        sql,
        ..Default::default()
    };
    let mut observer = Observer {
        attempts: vec![],
        phase,
        output: output.clone(),
    };
    let result =
        LocalRuntime.execute_with_context(&plan, &session.config, &context, &Stop, &mut observer);
    let attempts = &observer.attempts;
    assert_eq!(
        attempts.first().unwrap().phase,
        SnapshotAttemptPhase::Preparing
    );
    assert!(attempts.first().unwrap().finished_at.is_none());
    let last = attempts.last().unwrap();
    assert!(last.finished_at.unwrap() >= last.started_at);
    if phase == "prepare" {
        assert!(result.is_err());
        assert_eq!(last.phase, SnapshotAttemptPhase::Failed);
        assert!(last.location.is_none());
        assert!(last.error.is_some());
    } else {
        assert!(
            attempts
                .iter()
                .any(|a| a.phase == SnapshotAttemptPhase::CommitDecided)
        );
        if phase == "success" {
            assert!(result.is_ok());
            assert_eq!(last.phase, SnapshotAttemptPhase::Completed);
            assert!(last.error.is_none());
        } else {
            assert!(result.is_err());
            assert_eq!(last.phase, SnapshotAttemptPhase::RecoveryRequired);
            assert!(last.error.is_some());
        }
        let location = last.location.clone().unwrap();
        assert!(std::path::Path::new(&location).exists());
        let snapshot = checkpoint::read(&location).unwrap();
        assert_eq!(snapshot.state.source.offset, 4);
        context.restore_from = Some(location);
        let descriptor = checkpoint::descriptor(context.restore_from.as_ref().unwrap()).unwrap();
        let resumed = LocalRuntime
            .execute_with_context(
                &descriptor.plan,
                &descriptor.config,
                &context,
                &Stop,
                &mut NoopObserver,
            )
            .unwrap();
        assert_eq!(resumed.metrics.input_rows, 8);
        let mut values = Vec::new();
        for path in fs::read_dir(output).unwrap() {
            let path = path.unwrap().path();
            if path.extension().is_some_and(|e| e == "json") {
                for line in fs::read_to_string(path).unwrap().lines() {
                    let row: serde_json::Value = serde_json::from_str(line).unwrap();
                    values.push(row["v"].as_str().unwrap().parse::<i64>().unwrap());
                }
            }
        }
        values.sort_unstable();
        assert_eq!(values, (1..=8).collect::<Vec<_>>());
    }
    fs::remove_dir_all(root).unwrap();
}
#[test]
fn completed_snapshot_reports_all_phases() {
    scenario("success")
}
#[test]
fn preparation_failure_has_no_commit_decision() {
    scenario("prepare")
}
#[test]
fn decision_ack_loss_reports_recovery_required_and_resumes_once() {
    scenario("decision")
}
#[test]
fn external_ack_loss_reports_recovery_required_and_resumes_once() {
    scenario("commit")
}
