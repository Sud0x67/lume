//! Exercise a real remote observer failure after durable decision, before publish.
use lume_application::*;
use lume_cluster::PipelineRuntime;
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
    mode: String,
}
impl ExecutionObserver for Fault {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, point: &CheckpointInfo) -> Result<()> {
        if point.source_offset > 0 && self.mode != "committed" {
            self.location = Some(point.location.clone());
            return Err(Error::new(
                ErrorCode::Io,
                "injected decided Barrier callback loss",
            ));
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, point: &CheckpointInfo) -> Result<()> {
        if point.source_offset > 0 && self.mode == "committed" {
            self.location = Some(point.location.clone());
            return Err(Error::new(
                ErrorCode::Io,
                "injected committed Barrier callback loss",
            ));
        }
        Ok(())
    }
    fn snapshot_attempt(&mut self, attempt: &SnapshotAttempt) {
        self.recovery_required |= attempt.phase == SnapshotAttemptPhase::RecoveryRequired;
    }
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let root = std::path::PathBuf::from(&args[2]);
    let mode = args[3].clone();
    std::fs::create_dir_all(&root)?;
    let input = root.join("input.jsonl");
    let contents = (1..=2048)
        .map(|id| format!("{{\"id\":{id},\"payload\":\"{}\"}}\n", "x".repeat(2048)))
        .collect::<String>();
    std::fs::write(&input, &contents)?;
    let output = root.join("output");
    let sql = format!(
        "SET 'lume.memory.limit'='8388608'; SET 'lume.state.backend'='disk'; SET 'execution.checkpointing.interval'='1 ms'; CREATE TABLE events(id BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{}','format'='json'); CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json'); INSERT INTO output SELECT id FROM events",
        input.display(),
        output.display()
    );
    let mut session = Session::default();
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(p) = session.prepare(statement)? {
            plan = Some(p);
        }
    }
    let runtime = PipelineRuntime::connect(
        vec![args[0].clone(), args[1].clone()],
        format!("barrier-{mode}-owner"),
    )?;
    let context = ExecutionContext {
        job_id: format!("barrier-{mode}-fault"),
        checkpoint_root: Some(root.join("checkpoints").to_string_lossy().into()),
        sql: sql.clone(),
        ..Default::default()
    };
    let mut fault = Fault {
        mode: mode.clone(),
        ..Default::default()
    };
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
    let physical = || -> std::result::Result<Vec<i64>, Box<dyn std::error::Error>> {
        let mut ids = vec![];
        for entry in std::fs::read_dir(&output)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "json") {
                for line in std::fs::read_to_string(path)?.lines() {
                    let value: serde_json::Value = serde_json::from_str(line)?;
                    ids.push(value["id"].as_str().unwrap().parse()?);
                }
            }
        }
        ids.sort_unstable();
        Ok(ids)
    };
    if mode != "committed" {
        assert!(
            physical()?.is_empty(),
            "publish crossed rejected decision callback"
        );
    } else {
        assert!(!physical()?.is_empty());
    }
    let location = fault.location.unwrap();
    let cut = lume_engine::checkpoint::read(&location)?
        .state
        .source
        .offset;
    assert!(cut > 0 && cut < 2048);
    let descriptor = runtime.recovery_descriptor(&location)?;
    let restored = ExecutionContext {
        job_id: format!("barrier-{mode}-restored"),
        restore_from: Some(location),
        ..context
    };
    if mode == "missing-source" {
        std::fs::remove_file(&input)?;
        assert!(
            runtime
                .execute_with_context(
                    &descriptor.plan,
                    &descriptor.config,
                    &restored,
                    &Control,
                    &mut NoopObserver
                )
                .is_err()
        );
        assert_eq!(
            physical()?,
            (1..=cut as i64).collect::<Vec<_>>(),
            "pending output must commit before Source initialization fails"
        );
        std::fs::write(&input, &contents)?;
    }
    let restored = ExecutionContext {
        job_id: format!("barrier-{mode}-continued"),
        ..restored
    };
    runtime.execute_with_context(
        &descriptor.plan,
        &descriptor.config,
        &restored,
        &Control,
        &mut NoopObserver,
    )?;
    assert_eq!(physical()?, (1..=2048).collect::<Vec<_>>());
    println!("Barrier {mode}: decided cut {cut}, exact 2048 unique physical rows after recovery");
    Ok(())
}
