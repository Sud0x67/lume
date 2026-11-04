//! Exercise a real remote observer failure after durable decision, before publish.
use lume_application::*;
use lume_cluster::RemoteRuntime;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
#[derive(Default)]
struct Fault {
    location: Option<String>,
    recovery_required: bool,
}
impl ExecutionObserver for Fault {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, point: &CheckpointInfo) -> Result<()> {
        self.location = Some(point.location.clone());
        Err(Error::new(
            ErrorCode::Io,
            "injected remote decision callback loss",
        ))
    }
    fn snapshot_attempt(&mut self, attempt: &SnapshotAttempt) {
        self.recovery_required |= attempt.phase == SnapshotAttemptPhase::RecoveryRequired;
    }
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let root = std::path::PathBuf::from(&args[1]);
    let output = root.join("output");
    let sql = format!(
        "SET 'execution.checkpointing.interval'='1 ms'; CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','rows-per-second'='100','number-of-rows'='40'); CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json'); INSERT INTO output SELECT id FROM events",
        output.display()
    );
    let mut session = Session::default();
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(p) = session.prepare(statement)? {
            plan = Some(p);
        }
    }
    let runtime = RemoteRuntime::connect(vec![args[0].clone()], "callback-fault-owner".into())?;
    let context = ExecutionContext {
        job_id: "callback-fault".into(),
        checkpoint_root: Some(root.join("checkpoints").to_string_lossy().into()),
        sql: sql.clone(),
        ..Default::default()
    };
    let mut fault = Fault::default();
    let error = runtime
        .execute_with_context(
            &plan.unwrap(),
            &session.config,
            &context,
            &Control,
            &mut fault,
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Io);
    assert!(fault.recovery_required);
    assert!(
        std::fs::read_dir(&output)?.all(|entry| entry
            .unwrap()
            .path()
            .extension()
            .is_none_or(|ext| ext != "json")),
        "publish crossed rejected decision callback"
    );
    let location = fault.location.unwrap();
    let descriptor = runtime.recovery_descriptor(&location)?;
    let restored = ExecutionContext {
        job_id: "callback-restored".into(),
        restore_from: Some(location),
        ..context
    };
    runtime.execute_with_context(
        &descriptor.plan,
        &descriptor.config,
        &restored,
        &Control,
        &mut NoopObserver,
    )?;
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(output)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "json") {
            for line in std::fs::read_to_string(path)?.lines() {
                let value: serde_json::Value = serde_json::from_str(line)?;
                ids.push(value["id"].as_str().unwrap().parse::<i64>()?);
            }
        }
    }
    ids.sort_unstable();
    assert_eq!(ids, (1..=40).collect::<Vec<_>>());
    println!(
        "remote rejected commit gate preserved decision; recovery published exactly 40 unique rows"
    );
    Ok(())
}
