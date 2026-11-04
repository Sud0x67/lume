use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn execute(sql: &str) -> Result<ExecutionResult> {
    let mut s = Session::default();
    for statement in
        FlinkSqlFrontend.parse(&format!("SET 'execution.runtime-mode'='batch';{sql}"))?
    {
        if let Prepared::Plan(p) = s.prepare(statement)? {
            return LocalRuntime.execute(&p, &s.config, &Control, &mut NoopObserver);
        }
    }
    panic!("plan")
}
#[test]
fn inner_outer_residual_and_null_keys_keep_multiplicities() {
    let source = "FROM (VALUES (1,'a'),(1,'b'),(2,'c'),(CAST(NULL AS INT),'n')) AS l(k,v)";
    let right = "(VALUES (1,'x'),(1,'y'),(3,'z'),(CAST(NULL AS INT),'m')) AS r(k,v)";
    for (kind, count) in [
        ("JOIN", 4),
        ("LEFT JOIN", 6),
        ("RIGHT JOIN", 6),
        ("FULL JOIN", 8),
    ] {
        let sql = format!("SELECT COUNT(*) {source} {kind} {right} ON l.k=r.k");
        let result = execute(&sql).unwrap();
        assert_eq!(result.rows, vec![vec![Value::Int(count)]], "{kind}");
        assert_eq!(result.metrics.input_rows, 8);
    }
    let result = execute(&format!(
        "SELECT l.v,r.v {source} LEFT JOIN {right} ON l.k=r.k AND r.v='x' ORDER BY l.v,r.v"
    ))
    .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::String("a".into()), Value::String("x".into())],
            vec![Value::String("b".into()), Value::String("x".into())],
            vec![Value::String("c".into()), Value::Null],
            vec![Value::String("n".into()), Value::Null]
        ]
    );
}
#[test]
fn cross_nested_loops_empty_inputs_and_grouped_derived_relations() {
    assert_eq!(
        execute(
            "SELECT a.k,b.k FROM ((VALUES (1),(2)) AS a(k) JOIN (VALUES (2)) AS b(k) ON a.k=b.k)"
        )
        .unwrap()
        .rows,
        vec![vec![Value::Int(2), Value::Int(2)]]
    );
    assert_eq!(execute("SELECT u.n,r.k FROM ((SELECT 1 AS n UNION ALL SELECT 2) u JOIN (VALUES (2)) r(k) ON u.n=r.k)").unwrap().rows,vec![vec![Value::Int(2),Value::Int(2)]]);

    assert_eq!(
        execute(
            "SELECT COUNT(*) FROM (VALUES (1),(2)) AS a(x) CROSS JOIN (VALUES (3),(4),(5)) AS b(y)"
        )
        .unwrap()
        .rows,
        vec![vec![Value::Int(6)]]
    );
    assert_eq!(execute("SELECT a.x,b.y FROM (VALUES (1),(2)) AS a(x) FULL JOIN (VALUES (2),(3)) AS b(y) ON a.x<b.y ORDER BY a.x,b.y").unwrap().rows,vec![vec![Value::Int(1),Value::Int(2)],vec![Value::Int(1),Value::Int(3)],vec![Value::Int(2),Value::Int(3)]]);
    assert_eq!(execute("SELECT COUNT(*) FROM (SELECT k,COUNT(*) AS n FROM (VALUES (1),(1),(2)) AS t(k) GROUP BY k) AS a CROSS JOIN (VALUES (3),(4)) AS b(v)").unwrap().rows,vec![vec![Value::Int(4)]]);
    assert_eq!(execute("SELECT COUNT(*) FROM (SELECT k FROM (VALUES (1)) AS t(k) WHERE FALSE) AS a FULL JOIN (VALUES (2),(3)) AS b(k) ON a.k=b.k").unwrap().rows,vec![vec![Value::Int(2)]]);
    assert_eq!(execute("SELECT COUNT(*) FROM (SELECT DISTINCT k FROM (VALUES (1),(1),(2)) AS t(k)) AS a CROSS JOIN (VALUES (3),(4)) AS b(v)").unwrap().rows,vec![vec![Value::Int(4)]]);
}
#[test]
fn mixed_numeric_keys_use_predicate_semantics_and_projection_sorting_keeps_sides() {
    let result=execute("SELECT a.k,b.k FROM (VALUES (1),(2)) AS a(k) JOIN (VALUES (CAST(1 AS DECIMAL(10,2))),(CAST(2 AS DECIMAL(10,2)))) AS b(k) ON a.k=b.k ORDER BY b.k DESC").unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int(2), Value::Decimal(200, 2)],
            vec![Value::Int(1), Value::Decimal(100, 2)]
        ]
    );
}
#[test]
fn generated_unused_computed_columns_are_pruned_before_reading() {
    assert_eq!(execute("CREATE TABLE a(id BIGINT,bad AS CAST('invalid' AS BIGINT)) WITH ('connector'='datagen','number-of-rows'='2');SELECT COUNT(*) FROM a AS l CROSS JOIN (VALUES (1),(2)) AS r(v)").unwrap().rows,vec![vec![Value::Int(4)]]);
}

struct Temp(std::path::PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "lume-join-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    let mut plan = None;
    for statement in FlinkSqlFrontend
        .parse(&format!("SET 'execution.runtime-mode'='batch';{sql}"))
        .unwrap()
    {
        if let Prepared::Plan(p) = s.prepare(statement).unwrap() {
            plan = Some(p)
        }
    }
    (plan.unwrap(), s.config)
}
#[derive(Default)]
struct Seen {
    location: Option<String>,
    fail_decision: bool,
    joins: Vec<JoinProgress>,
    changes: usize,
}
impl ExecutionObserver for Seen {
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.location = Some(p.location.clone());
        if self.fail_decision {
            return Err(Error::new(
                ErrorCode::Io,
                "injected lost commit decision acknowledgement",
            ));
        }
        Ok(())
    }
    fn join_progress(&mut self, p: &JoinProgress) {
        if let Some(old) = self.joins.iter_mut().find(|old| old.path == p.path) {
            *old = p.clone()
        } else {
            self.joins.push(p.clone())
        }
    }
    fn changes(&mut self, c: &[Change]) {
        self.changes += c.len()
    }
}
#[test]
fn final_decision_retains_all_source_cuts_and_replays_without_inputs_or_spools() {
    use lume_engine::checkpoint;
    let temp = Temp::new();
    let left = temp.0.join("left.jsonl");
    let right = temp.0.join("right.jsonl");
    std::fs::write(&left, "{\"k\":1}\n{\"k\":2}\n").unwrap();
    std::fs::write(&right, "{\"k\":1}\n{\"k\":3}\n{\"k\":4}\n").unwrap();
    let sink = temp.0.join("out");
    let sql = format!(
        "CREATE TABLE l(k INT) WITH ('connector'='filesystem','path'='{}','format'='json');CREATE TABLE r(k INT) WITH ('connector'='filesystem','path'='{}','format'='json');CREATE TABLE o(a INT,b INT,amount DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{}','format'='json');INSERT INTO o SELECT l.k,r.k,CAST('12345678901234567890.12' AS DECIMAL(38,2)) FROM l FULL JOIN r ON l.k=r.k",
        left.display(),
        right.display(),
        sink.display()
    );
    let (plan, config) = prepare(&sql);
    let ctx = ExecutionContext {
        job_id: "join".into(),
        sql,
        checkpoint_root: Some(temp.0.join("snapshots").to_string_lossy().into()),
        ..Default::default()
    };
    let mut seen = Seen {
        fail_decision: true,
        ..Default::default()
    };
    assert_eq!(
        LocalRuntime
            .execute_with_context(&plan, &config, &ctx, &Control, &mut seen)
            .unwrap_err()
            .code,
        ErrorCode::Io
    );
    let location = seen.location.unwrap();
    let saved = checkpoint::read(&location).unwrap();
    assert_eq!(saved.version, 6);
    let cut = saved.relation_cut.as_ref().unwrap();
    assert_eq!(
        cut.inputs
            .iter()
            .map(|l| l.state.offset)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert_eq!(cut.rows, 4);
    assert_eq!(cut.input_rows, 5);
    assert!(saved.plan.legacy().is_none());
    let lineage = std::path::Path::new(&location).parent().unwrap();
    assert_eq!(
        std::fs::read_dir(lineage.join("working-relations"))
            .unwrap()
            .count(),
        0
    );
    std::fs::remove_file(left).unwrap();
    std::fs::remove_file(right).unwrap();
    let desc = checkpoint::descriptor(&location).unwrap();
    let restore = ExecutionContext {
        restore_from: Some(location),
        ..ctx
    };
    let mut seen = Seen::default();
    let first = LocalRuntime
        .execute_with_context(&desc.plan, &desc.config, &restore, &Control, &mut seen)
        .unwrap();
    let second = LocalRuntime
        .execute_with_context(&desc.plan, &desc.config, &restore, &Control, &mut seen)
        .unwrap();
    assert_eq!(first.rows, second.rows);
    assert_eq!(first.metrics.input_rows, 5);
    assert_eq!(first.metrics.output_rows, 4);
    assert_eq!(first.output_files.len(), 1);
    assert_eq!(first.output_files, second.output_files);
    assert!(seen.joins.is_empty());
    assert_eq!(seen.changes, 0);
    let output = std::fs::read_to_string(&first.output_files[0]).unwrap();
    assert_eq!(output.lines().count(), 4);
    assert!(output.contains("12345678901234567890.12"));
}
#[test]
fn cpf6_rejects_forged_topology_positions_counts_and_legacy_extensions() {
    use lume_engine::checkpoint;
    let temp = Temp::new();
    let (plan, config) = prepare(
        "SELECT COUNT(*) FROM (VALUES (1),(2)) AS a(k) LEFT JOIN (VALUES (1)) AS b(k) ON a.k=b.k",
    );
    let ctx = ExecutionContext {
        job_id: "cut".into(),
        checkpoint_root: Some(temp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let mut seen = Seen::default();
    LocalRuntime
        .execute_with_context(&plan, &config, &ctx, &Control, &mut seen)
        .unwrap();
    let saved = checkpoint::read(seen.location.as_ref().unwrap()).unwrap();
    for case in 0..8 {
        let mut forged = saved.clone();
        match case {
            0 => forged.version = 4,
            1 => forged.relation_cut.as_mut().unwrap().inputs.swap(0, 1),
            2 => forged.relation_cut.as_mut().unwrap().inputs[0].state.offset = 3,
            3 => forged.relation_cut.as_mut().unwrap().input_rows = 90,
            4 => forged.relation_cut.as_mut().unwrap().rows = 90,
            5 => forged.relation_cut = None,
            6 => forged.kind = checkpoint::Kind::Checkpoint,
            _ => {
                forged.version = 4;
                forged.relation_cut = None;
            }
        }
        let payload = serde_json::to_string(&forged).unwrap();
        let envelope = serde_json::json!({"version":1,"sha256":checkpoint::hash_bytes(payload.as_bytes()),"payload":payload});
        let path = temp.0.join(format!("bad-{case}.json"));
        std::fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(
            checkpoint::read(&path.to_string_lossy()).is_err(),
            "case {case}"
        );
    }
    // An explicit null is still an extension of the frozen old payload.
    let mut legacy = saved;
    legacy.version = 4;
    legacy.relation_cut = None;
    let payload = serde_json::to_string(&legacy).unwrap();
    let payload = payload.replacen("\"version\":4", "\"version\":4,\"relation_cut\":null", 1);
    assert!(serde_json::from_str::<checkpoint::Snapshot>(&payload).is_err());
}
#[test]
fn oversized_hash_build_spills_and_skew_uses_bounded_loop() {
    let temp = Temp::new();
    let file = temp.0.join("right.jsonl");
    let payload = "x".repeat(512);
    let mut data = String::new();
    for k in 0..6000 {
        data.push_str(&format!("{{\"k\":{k},\"v\":\"{payload}\"}}\n"));
    }
    std::fs::write(&file, &data).unwrap();
    let sql = format!(
        "CREATE TABLE r(k INT,v STRING) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT COUNT(r.v) FROM (VALUES (0),(1),(7000)) AS l(k) FULL JOIN r ON l.k=r.k",
        file.display()
    );
    let (plan, mut config) = prepare(&sql);
    config.memory_limit_bytes = 2 * 1024 * 1024;
    let mut seen = Seen::default();
    let result = LocalRuntime
        .execute(&plan, &config, &Control, &mut seen)
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(6000)]]);
    assert_eq!(result.metrics.input_rows, 6003);
    assert_eq!(seen.changes, 1);
    assert_eq!(seen.joins.len(), 1);
    assert_eq!(seen.joins[0].algorithm, "partitioned_hash");
    assert!(seen.joins[0].spill_bytes > 0);
    assert!(seen.joins[0].peak_build_bytes <= config.memory_limit_bytes / 2);
    // One huge key bucket must not escape the same build limit.
    std::fs::write(
        &file,
        data.lines()
            .map(|line| {
                let mut v: serde_json::Value = serde_json::from_str(line).unwrap();
                v["k"] = 1.into();
                serde_json::to_string(&v).unwrap() + "\n"
            })
            .collect::<String>(),
    )
    .unwrap();
    let mut seen = Seen::default();
    let result = LocalRuntime
        .execute(&plan, &config, &Control, &mut seen)
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(6000)]]);
    assert_eq!(seen.joins[0].algorithm, "partitioned_hash_with_skew_loop");
}

#[test]
fn cancellation_during_join_materialization_publishes_nothing_and_cleans_workspace() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Flag(Arc<AtomicBool>);
    impl ExecutionControl for Flag {
        fn cancelled(&self) -> bool {
            self.0.load(Ordering::Relaxed)
        }
    }
    struct CancelAtJoin(Arc<AtomicBool>);
    impl ExecutionObserver for CancelAtJoin {
        fn metrics(&mut self, _: &Metrics) {}
        fn changes(&mut self, _: &[Change]) {
            panic!("private input leaked user changes")
        }
        fn join_progress(&mut self, _: &JoinProgress) {
            self.0.store(true, Ordering::Relaxed)
        }
    }
    let temp = Temp::new();
    let (plan, config) = prepare(
        "SELECT COUNT(*) FROM (VALUES (1),(2)) AS a(k) CROSS JOIN (VALUES (3),(4)) AS b(k)",
    );
    let ctx = ExecutionContext {
        job_id: "cancel".into(),
        checkpoint_root: Some(temp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let flag = Arc::new(AtomicBool::new(false));
    let error = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &ctx,
            &Flag(flag.clone()),
            &mut CancelAtJoin(flag),
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    assert_eq!(
        std::fs::read_dir(temp.0.join("cancel/working-relations"))
            .unwrap()
            .count(),
        0
    );
    assert!(
        !temp
            .0
            .join("cancel/checkpoint-00000000000000000001.json")
            .exists()
    );
    let mut too_small = config;
    too_small.memory_limit_bytes = 1024 * 1024;
    assert_eq!(
        LocalRuntime
            .validate_execution(&plan, &too_small)
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
}

#[test]
fn union_multiset_global_distinct_and_branch_cardinality_are_separate() {
    for (sql, n, raw) in [
        (
            "SELECT COUNT(*) FROM (VALUES (1),(1) UNION ALL VALUES (2),(2),(2)) u",
            5,
            5,
        ),
        (
            "SELECT COUNT(*) FROM (VALUES (1),(1) UNION VALUES (1),(2)) u",
            2,
            4,
        ),
        (
            "SELECT COUNT(*) FROM (VALUES (1),(1) UNION VALUES (2),(2) UNION ALL VALUES (1),(3)) u",
            4,
            6,
        ),
        (
            "SELECT COUNT(*) FROM (SELECT DISTINCT k FROM (VALUES (CAST(9007199254740992 AS BIGINT)),(CAST(9007199254740993 AS BIGINT))) a(k) UNION ALL SELECT CAST(0 AS DOUBLE)) u",
            3,
            3,
        ),
        (
            "SELECT COUNT(*) FROM ((SELECT k FROM (VALUES (1),(1),(2)) a(k) ORDER BY k LIMIT 2) UNION SELECT 2) u",
            2,
            4,
        ),
    ] {
        let r = execute(sql).unwrap();
        assert_eq!(r.rows, vec![vec![Value::Int(n)]], "{sql}");
        assert_eq!(r.metrics.input_rows, raw, "{sql}");
    }
}
#[test]
fn union_final_cpf7_replays_without_original_files_and_rejects_cpf6_relabeling() {
    use lume_engine::checkpoint;
    let tmp = Temp::new();
    let input = tmp.0.join("input.jsonl");
    std::fs::write(&input, "{\"k\":1}\n{\"k\":1}\n").unwrap();
    let sql = format!(
        "CREATE TABLE t(k INT) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT k FROM t UNION SELECT 2 ORDER BY 1",
        input.display()
    );
    let (p, c) = prepare(&sql);
    let context = ExecutionContext {
        job_id: "union".into(),
        checkpoint_root: Some(tmp.0.join("checkpoints").to_string_lossy().into()),
        sql,
        ..Default::default()
    };
    let mut seen = Seen::default();
    let expected = LocalRuntime
        .execute_with_context(&p, &c, &context, &Control, &mut seen)
        .unwrap();
    let location = seen.location.unwrap();
    let saved = checkpoint::read(&location).unwrap();
    assert_eq!(saved.version, 7);
    let cut = saved.relation_cut.unwrap();
    assert_eq!(cut.version, 2);
    assert_eq!(cut.input_rows, 3);
    assert_eq!(cut.inputs.len(), 2);
    std::fs::remove_file(input).unwrap();
    let restored = ExecutionContext {
        restore_from: Some(location.clone()),
        ..context
    };
    assert_eq!(
        LocalRuntime
            .execute_with_context(&p, &c, &restored, &Control, &mut NoopObserver)
            .unwrap()
            .rows,
        expected.rows
    );
    let path = std::path::Path::new(&location);
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let payload =
        envelope["payload"]
            .as_str()
            .unwrap()
            .replacen("\"version\":7", "\"version\":6", 1);
    envelope["sha256"] = checkpoint::hash_bytes(payload.as_bytes()).into();
    envelope["payload"] = payload.into();
    std::fs::write(path, serde_json::to_vec(&envelope).unwrap()).unwrap();
    assert!(checkpoint::read(&location).is_err());
}
