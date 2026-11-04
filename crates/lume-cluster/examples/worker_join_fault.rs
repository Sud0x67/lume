//! Remote CPF6 failure gate and source-free terminal reconciliation.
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
    required: bool,
}
impl ExecutionObserver for Fault {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.location = Some(p.location.clone());
        Err(Error::new(
            ErrorCode::Io,
            "injected relational decision callback loss",
        ))
    }
    fn snapshot_attempt(&mut self, a: &SnapshotAttempt) {
        self.required |= a.phase == SnapshotAttemptPhase::RecoveryRequired
    }
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let root = std::path::PathBuf::from(&args[1]);
    std::fs::create_dir_all(&root)?;
    let left = root.join("left.jsonl");
    let right = root.join("right.jsonl");
    let output = root.join("output");
    std::fs::write(&left, "{\"k\":1}\n{\"k\":2}\n")?;
    std::fs::write(&right, "{\"k\":1}\n{\"k\":3}\n")?;
    let sql = format!(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE l(k INT) WITH ('connector'='filesystem','path'='{}','format'='json');CREATE TABLE r(k INT) WITH ('connector'='filesystem','path'='{}','format'='json');CREATE TABLE o(a INT,b INT,d DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{}','format'='json');INSERT INTO o SELECT l.k,r.k,CAST('12345678901234567890.12' AS DECIMAL(38,2)) FROM l FULL JOIN r ON l.k=r.k",
        left.display(),
        right.display(),
        output.display()
    );
    let mut session = Session::default();
    let mut plan = None;
    for s in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(p) = session.prepare(s)? {
            plan = Some(p)
        }
    }
    let runtime = RemoteRuntime::connect(vec![args[0].clone()], "join-fault-owner".into())?;
    let context = ExecutionContext {
        job_id: "join-fault".into(),
        sql,
        checkpoint_root: Some(root.join("checkpoints").to_string_lossy().into()),
        ..Default::default()
    };
    let mut fault = Fault::default();
    assert_eq!(
        runtime
            .execute_with_context(
                &plan.unwrap(),
                &session.config,
                &context,
                &Control,
                &mut fault
            )
            .unwrap_err()
            .code,
        ErrorCode::Io
    );
    assert!(fault.required);
    assert!(std::fs::read_dir(&output)?.all(|e| {
        e.unwrap()
            .path()
            .extension()
            .is_none_or(|ext| ext != "json")
    }));
    let location = fault.location.unwrap();
    assert_eq!(lume_engine::checkpoint::read(&location)?.version, 6);
    std::fs::remove_file(left)?;
    std::fs::remove_file(right)?;
    let descriptor = runtime.recovery_descriptor(&location)?;
    let restored = ExecutionContext {
        restore_from: Some(location),
        ..context
    };
    let first = runtime.execute_with_context(
        &descriptor.plan,
        &descriptor.config,
        &restored,
        &Control,
        &mut NoopObserver,
    )?;
    let second = runtime.execute_with_context(
        &descriptor.plan,
        &descriptor.config,
        &restored,
        &Control,
        &mut NoopObserver,
    )?;
    assert_eq!(first.output_files, second.output_files);
    assert_eq!(first.output_files.len(), 1);
    let data = std::fs::read_to_string(&first.output_files[0])?;
    assert_eq!(data.lines().count(), 3);
    assert_eq!(data.matches("12345678901234567890.12").count(), 3);
    assert_eq!(first.metrics.input_rows, 4);
    assert_eq!(first.metrics.output_rows, 3);
    println!(
        "remote CPF6 rejects publish before ACK; source-free replay twice publishes exactly 3 rows"
    );
    Ok(())
}
