use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint, plan_wire, wire};
use lume_sql::FlinkSqlFrontend;
use std::{fs, path::PathBuf};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let mut id = [0; 16];
        getrandom::fill(&mut id).unwrap();
        let p = std::env::temp_dir().join(format!(
            "lume-stream-union-{:032x}",
            u128::from_le_bytes(id)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Control(bool);
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        self.0.then_some(SnapshotKind::Stop)
    }
}
fn prepare(sql: &str) -> Result<(PhysicalPlan, SessionConfig)> {
    let mut s = Session::default();
    let mut p = None;
    for statement in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(plan) = s.prepare(statement)? {
            p = Some(plan);
        }
    }
    Ok((p.unwrap(), s.config))
}
fn execute(sql: &str) -> ExecutionResult {
    let (p, c) = prepare(sql).unwrap();
    LocalRuntime
        .execute(&p, &c, &Control(false), &mut NoopObserver)
        .unwrap()
}

#[test]
fn stateless_streaming_inputs_align_types_filter_and_preserve_zero_column_cardinality() {
    let result = execute(
        "SELECT n FROM (VALUES (1),(2)) a(n) WHERE n>1 UNION ALL SELECT CAST(3 AS BIGINT) AS other",
    );
    assert_eq!(result.schema[0].data_type, LogicalType::Int64);
    assert_eq!(result.rows, vec![vec![Value::Int(2)], vec![Value::Int(3)]]);
    let result = execute("SELECT COUNT(*) AS n FROM (SELECT 1 AS k UNION ALL SELECT 2 AS k) u");
    assert_eq!(result.rows, vec![vec![Value::Int(2)]]);
    let result = execute(
        "SELECT SUM(n) FROM (SELECT n FROM (VALUES (1),(2)) a(n) WHERE n>9 UNION ALL SELECT 3 AS n) u",
    );
    assert_eq!(result.rows, vec![vec![Value::Int(3)]]);
}

#[test]
fn stream_plan_has_an_explicit_version_and_legacy_batch_envelopes_reject_relabels() {
    let (p, _) = prepare("SELECT 1 AS n UNION ALL SELECT 2 AS n").unwrap();
    assert!(p.is_streaming_relational());
    let encoded = plan_wire::Plan::encode(&p).unwrap();
    let value = serde_json::to_value(&encoded).unwrap();
    assert_eq!(value["wire_version"], 6);
    assert_eq!(encoded.decode().unwrap(), p);
    let mut invalid = p.clone();
    invalid.aggregate = true;
    assert!(plan_wire::Plan::encode(&invalid).is_err());
    invalid = p.clone();
    invalid.changelog = ChangelogMode::Retract;
    assert!(plan_wire::Plan::encode(&invalid).is_err());
    assert!(wire::v1::PhysicalPlan::try_from(&p).is_err());
    for version in [2, 3, 4, 5, 99] {
        let mut v = value.clone();
        v["wire_version"] = version.into();
        let decoded = serde_json::from_value::<plan_wire::Plan>(v);
        assert!(decoded.is_err() || decoded.unwrap().decode().is_err());
    }
    for sql in [
        "SELECT 1 AS n UNION SELECT 2 AS n",
        "SELECT 1 AS n UNION ALL SELECT 2 AS n ORDER BY n",
    ] {
        assert!(prepare(sql).is_err(), "{sql}");
    }
    for sql in [
        "SELECT a.n FROM (VALUES (1))a(n) LEFT JOIN (VALUES (1))b(n) ON a.n=b.n",
        "SELECT n FROM (SELECT COUNT(*) AS n FROM (VALUES (1))a(n))u UNION ALL SELECT 1",
    ] {
        let (p, _) = prepare(sql).unwrap();
        assert!(matches!(
            plan_wire::Plan::encode(&p).unwrap(),
            plan_wire::Plan::V9(_)
        ));
        assert!(plan_wire::v6::PhysicalPlan::encode(&p).is_err());
    }
}

#[test]
fn stopped_streaming_union_retains_each_raw_position_and_mapping_cursor_in_both_state_backends() {
    for backend in ["memory", "disk"] {
        let t = Temp::new();
        let out = t.0.join("out");
        let sql = format!(
            "SET 'lume.state.backend'='{backend}';SET 'lume.memory.limit'='4194304';CREATE TABLE a(id BIGINT) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');CREATE TABLE b(id BIGINT) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');CREATE TABLE o(id BIGINT,src INT) WITH ('connector'='filesystem','path'='{}','format'='json');INSERT INTO o SELECT id,1 FROM a WHERE id%2=0 UNION ALL SELECT id,2 FROM b WHERE id%3=0",
            out.display()
        );
        let (p, c) = prepare(&sql).unwrap();
        let mut x = ExecutionContext {
            job_id: "job".into(),
            checkpoint_root: Some(t.0.join("checkpoints").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let stopped = LocalRuntime
            .execute_with_context(&p, &c, &x, &Control(true), &mut NoopObserver)
            .unwrap();
        assert!(stopped.stopped);
        let path =
            t.0.join("checkpoints/job/checkpoint-00000000000000000001.json");
        let snapshot = checkpoint::read(&path.to_string_lossy()).unwrap();
        assert_eq!(snapshot.version, 9);
        let cut = snapshot.stream_cut.unwrap();
        assert_eq!(cut.inputs.len(), 2);
        assert!(cut.inputs[0].state.offset > 0);
        assert_eq!(cut.inputs[0].delivered * 2, cut.inputs[0].state.offset);
        assert_eq!(cut.inputs[1].state.offset, 0);
        assert_eq!(cut.cursor, 1);
        x.restore_from = Some(path.to_string_lossy().into_owned());
        let result = LocalRuntime
            .execute_with_context(&p, &c, &x, &Control(false), &mut NoopObserver)
            .unwrap();
        assert_eq!(result.metrics.input_rows, 100);
        let mut actual = vec![];
        for entry in fs::read_dir(&out).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|s| s == "json") {
                for line in fs::read_to_string(path).unwrap().lines() {
                    let r: serde_json::Value = serde_json::from_str(line).unwrap();
                    actual.push((
                        r["id"].as_str().unwrap().parse::<u64>().unwrap(),
                        r["src"].as_str().unwrap().parse::<i64>().unwrap(),
                    ));
                }
            }
        }
        actual.sort();
        let mut expected = (1..=120)
            .filter(|n| n % 2 == 0)
            .map(|n| (n, 1))
            .chain((1..=120).filter(|n| n % 3 == 0).map(|n| (n, 2)))
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(actual, expected);
    }
}

#[test]
fn an_ended_source_is_not_reopened_and_the_other_source_continues_after_restore() {
    let t = Temp::new();
    let file = t.0.join("empty.json");
    fs::write(&file, "").unwrap();
    let sql = format!(
        "CREATE TABLE a(id BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');CREATE TABLE b(id BIGINT) WITH ('connector'='datagen','number-of-rows'='4');SELECT id FROM a UNION ALL SELECT id FROM b",
        file.display()
    );
    let (p, c) = prepare(&sql).unwrap();
    let mut x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(t.0.join("checkpoints").to_string_lossy().into_owned()),
        ..Default::default()
    };
    let stopped = LocalRuntime
        .execute_with_context(&p, &c, &x, &Control(true), &mut NoopObserver)
        .unwrap();
    assert!(stopped.stopped);
    let path =
        t.0.join("checkpoints/job/checkpoint-00000000000000000001.json");
    let snap = checkpoint::read(&path.to_string_lossy()).unwrap();
    let cut = snap.stream_cut.unwrap();
    assert!(cut.inputs[0].ended);
    assert!(!cut.inputs[1].ended);
    fs::remove_file(file).unwrap();
    x.restore_from = Some(path.to_string_lossy().into_owned());
    let result = LocalRuntime
        .execute_with_context(&p, &c, &x, &Control(false), &mut NoopObserver)
        .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(4)]
        ]
    );
}

#[test]
fn cpf9_keeps_an_ended_source_in_owned_sink_staging_during_orphan_collection() {
    use lume_engine::{columnar, sink::Sink};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct AfterThree(AtomicUsize);
    impl ExecutionControl for AfterThree {
        fn cancelled(&self) -> bool {
            false
        }
        fn snapshot_request(&self) -> Option<SnapshotKind> {
            (self.0.fetch_add(1, Ordering::Relaxed) >= 2).then_some(SnapshotKind::Stop)
        }
    }
    let t = Temp::new();
    let out = t.0.join("out");
    let ddl = format!(
        "CREATE TABLE o(id BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');",
        out.display()
    );
    let (seed, _) =
        prepare(&(ddl.clone() + "INSERT INTO o SELECT CAST(1 AS BIGINT) AS id")).unwrap();
    let mut x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(t.0.join("checkpoints").to_string_lossy().into_owned()),
        ..Default::default()
    };
    // Establish a real owned Sink namespace, then place an external Source
    // there. A name-based orphan sweep would destroy this input.
    let lineage = checkpoint::Lineage::acquire(&x, None).unwrap().unwrap();
    let mut sink = Sink::open(seed.sink.as_ref().unwrap(), Some(&lineage.directory))
        .unwrap()
        .unwrap();
    sink.write(&columnar::to_batch(&seed.output_schema, &[vec![Value::Int(1)]]).unwrap())
        .unwrap();
    let lume_engine::sink::PreparedSink::File(pending) = sink.prepare(1).unwrap().unwrap() else {
        panic!("file Sink expected")
    };
    let stage = std::path::Path::new(&pending.pending).parent().unwrap();
    let source = stage.join(".pending-123-456");
    let orphan = stage.join(".pending-123-457");
    fs::write(&source, "{\"id\":100}\n").unwrap();
    drop(sink);
    drop(lineage);
    let sql = format!(
        "SET 'lume.memory.limit'='4194304';{ddl}CREATE TABLE a(id BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');CREATE TABLE b(id BIGINT) WITH ('connector'='datagen','number-of-rows'='4','rows-per-second'='40');INSERT INTO o SELECT id FROM a UNION ALL SELECT id FROM b",
        source.display()
    );
    let (p, c) = prepare(&sql).unwrap();
    let stopped = LocalRuntime
        .execute_with_context(
            &p,
            &c,
            &x,
            &AfterThree(AtomicUsize::new(0)),
            &mut NoopObserver,
        )
        .unwrap();
    assert!(stopped.stopped);
    let path =
        t.0.join("checkpoints/job/checkpoint-00000000000000000001.json");
    let snapshot = checkpoint::read(&path.to_string_lossy()).unwrap();
    assert!(snapshot.stream_cut.as_ref().unwrap().inputs[0].ended);
    fs::write(&orphan, b"unreferenced").unwrap();
    let lineage = checkpoint::Lineage::acquire(&x, Some((&snapshot, path.to_str().unwrap())))
        .unwrap()
        .unwrap();
    let cleanup = lineage.clear_orphan_file_sink(&[]);
    assert!(cleanup.error.is_none(), "{:?}", cleanup.error);
    assert_eq!(cleanup.unlinked_files, 1);
    assert!(!orphan.exists());
    assert_eq!(fs::read_to_string(&source).unwrap(), "{\"id\":100}\n");
    drop(lineage);
    x.restore_from = Some(path.to_string_lossy().into_owned());
    let done = LocalRuntime
        .execute_with_context(&p, &c, &x, &Control(false), &mut NoopObserver)
        .unwrap();
    assert_eq!(done.metrics.input_rows, 5);
    assert!(source.exists());
}
