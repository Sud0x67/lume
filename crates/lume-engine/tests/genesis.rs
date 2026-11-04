use lume_application::*;
use lume_core::*;
use lume_engine::{ExecutionOptions, LocalRuntime, checkpoint, genesis, source::InputPoll};
use lume_sql::FlinkSqlFrontend;
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "lume-genesis-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        Self(root)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut session = Session::default();
    for statement in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
            return (p, session.config);
        }
    }
    panic!("no plan")
}
fn spec(root: &Temp) -> (PhysicalPlan, SessionConfig, ExecutionContext) {
    let inputs = root.0.join("inputs");
    fs::create_dir(&inputs).unwrap();
    fs::write(inputs.join("first.json"), "{\"v\":1}\n{\"v\":2}\n").unwrap();
    let (p, c) = prepare(&format!(
        "CREATE TABLE t(v INT) WITH ('connector'='filesystem','format'='json','path'='{}');SELECT * FROM t",
        inputs.display()
    ));
    let x = ExecutionContext {
        job_id: "original-job".into(),
        checkpoint_root: Some(root.0.join("state").to_string_lossy().into_owned()),
        ..Default::default()
    };
    (p, c, x)
}
#[test]
fn pinned_genesis_excludes_files_discovered_after_the_first_durable_selection() {
    let root = Temp::new();
    let (p, c, x) = spec(&root);
    {
        let _lease = genesis::reader_lease(&x, &Control).unwrap();
        let input = genesis::open(&p, &c, &x, &Control, c.memory_limit_bytes).unwrap();
        assert_eq!(input.snapshot().offset, 0);
        assert_eq!(input.snapshot().files.len(), 1);
        assert!(genesis::reader_lease(&x, &Control).is_err());
    }
    fs::write(root.0.join("inputs/later.json"), "{\"v\":999}\n").unwrap();
    let _lease = genesis::reader_lease(&x, &Control).unwrap();
    let mut input = genesis::open(&p, &c, &x, &Control, c.memory_limit_bytes).unwrap();
    let mut count = 0;
    while let InputPoll::Batch(batch) = input.poll().unwrap() {
        count += batch.num_rows();
    }
    assert_eq!(count, 2);
    let path = genesis::directory(&x).unwrap().join("genesis-source.json");
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    value["sha256"] = "0".repeat(64).into();
    fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    assert!(
        genesis::open(&p, &c, &x, &Control, c.memory_limit_bytes)
            .err()
            .unwrap()
            .message
            .contains("checksum")
    );
}
struct FailDecision {
    location: Option<String>,
}
impl ExecutionObserver for FailDecision {
    fn changes(&mut self, _: &[Change]) {
        panic!("input was consumed before the first durable decision ACK")
    }
    fn metrics(&mut self, m: &Metrics) {
        assert_eq!(m.input_rows, 0)
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.location = Some(p.location.clone());
        assert_eq!(p.source_offset, 0);
        Err(Error::new(
            ErrorCode::Io,
            "Coordinator lost before initial decision ACK",
        ))
    }
}
#[test]
fn initial_checkpoint_precedes_all_input_and_restores_the_original_zero_offset_cut() {
    let root = Temp::new();
    let (p, c, x) = spec(&root);
    let mut observer = FailDecision { location: None };
    assert!(
        LocalRuntime
            .execute_options(
                &p,
                &c,
                &x,
                &Control,
                &mut observer,
                ExecutionOptions {
                    initial_checkpoint: true,
                    ..Default::default()
                }
            )
            .is_err()
    );
    let location = observer.location.unwrap();
    let saved = checkpoint::read(&location).unwrap();
    assert_eq!(saved.state.source.offset, 0);
    assert_eq!(saved.state.source.files.len(), 1);
    fs::write(root.0.join("inputs/later.json"), "{\"v\":999}\n").unwrap();
    let restored = ExecutionContext {
        restore_from: Some(location),
        ..x
    };
    let result = LocalRuntime
        .execute_with_context(&p, &c, &restored, &Control, &mut NoopObserver)
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(1)], vec![Value::Int(2)]]);
}
#[test]
fn stop_before_input_and_reconcile_only_never_reopen_a_missing_source() {
    let root = Temp::new();
    let (p, c, x) = spec(&root);
    let stopped = LocalRuntime
        .execute_options(
            &p,
            &c,
            &x,
            &Control,
            &mut NoopObserver,
            ExecutionOptions {
                pin_source: true,
                stop_before_input: Some(SnapshotCommand {
                    kind: SnapshotKind::Stop,
                    correlation_id: Some("stop-original".into()),
                }),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(stopped.stopped);
    assert_eq!(stopped.metrics.input_rows, 0);
    let location = checkpoint::restart_checkpoint(&x).unwrap();
    assert!(matches!(
        checkpoint::read(&location).unwrap().kind,
        checkpoint::Kind::Stop
    ));
    fs::remove_dir_all(root.0.join("inputs")).unwrap();
    let restored = ExecutionContext {
        restore_from: Some(location),
        ..x
    };
    let result = LocalRuntime
        .execute_options(
            &p,
            &c,
            &restored,
            &Control,
            &mut NoopObserver,
            ExecutionOptions {
                reconcile_only: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(result.stopped);
    assert_eq!(result.metrics.input_rows, 0);
}
