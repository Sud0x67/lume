use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime,
    change_graph::{ChangeGraphRuntime, ChangeGraphSnapshot},
};
use lume_sql::FlinkSqlFrontend;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
struct Control(bool);
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        self.0
    }
}
static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "lume-change-graph-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn plan(dir: &Directory, query: &str) -> PhysicalPlan {
    let sql=['a','b','c'].iter().map(|name|format!("CREATE TABLE {name}(k BIGINT,v BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');",dir.0.join(format!("{name}.json")).display())).collect::<String>()+query;
    let mut session = Session::default();
    session.config.mode = ExecutionMode::Batch;
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(&sql).unwrap() {
        if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
            plan = Some(p);
        }
    }
    plan.unwrap()
}
fn row(k: Option<i64>, v: Option<i64>) -> Vec<Value> {
    vec![
        k.map_or(Value::Null, Value::Int),
        v.map_or(Value::Null, Value::Int),
    ]
}
fn key(row: &[Value]) -> Vec<String> {
    row.iter().map(Value::key).collect()
}
fn apply(out: &mut BTreeMap<Vec<String>, i64>, c: &Change) {
    let k = key(&c.row);
    let next = out.get(&k).copied().unwrap_or(0) + if c.op.is_add() { 1 } else { -1 };
    assert!(next >= 0, "{c:?}");
    if next == 0 {
        out.remove(&k);
    } else {
        out.insert(k, next);
    }
}
fn drain(runtime: &mut ChangeGraphRuntime, out: &mut BTreeMap<Vec<String>, i64>) -> Vec<Change> {
    let mut changes = vec![];
    for _ in 0..1000000 {
        if let Some(c) = runtime.next(&Control(false)).unwrap() {
            apply(out, &c);
            changes.push(c);
        }
        if runtime.idle() {
            return changes;
        }
    }
    panic!("graph did not drain")
}
fn ports(runtime: &ChangeGraphRuntime, table: &str) -> Vec<usize> {
    runtime
        .graph()
        .ports
        .iter()
        .enumerate()
        .filter_map(|(i, p)| {
            matches!(&p.source,SourcePlan::Table(t) if t.name.eq_ignore_ascii_case(table))
                .then_some(i)
        })
        .collect()
}
fn send(
    runtime: &mut ChangeGraphRuntime,
    table: &str,
    op: RowOp,
    row: Vec<Value>,
    out: &mut BTreeMap<Vec<String>, i64>,
) {
    let ports = ports(runtime, table);
    for port in ports {
        let next = runtime.port_cuts()[port].sequence + 1;
        runtime
            .push(
                port,
                next,
                Change {
                    op,
                    row: row.clone(),
                },
                &Control(false),
            )
            .unwrap();
        drain(runtime, out);
    }
}
fn expected(
    p: &PhysicalPlan,
    dir: &Directory,
    inputs: &BTreeMap<String, Vec<Vec<Value>>>,
) -> BTreeMap<Vec<String>, i64> {
    for name in ["a", "b", "c"] {
        let rows = inputs.get(name).cloned().unwrap_or_default();
        let text=rows.iter().map(|r|serde_json::json!({"k":match r[0]{Value::Int(v)=>Some(v),_=>None},"v":match r[1]{Value::Int(v)=>Some(v),_=>None}}).to_string()+"\n").collect::<String>();
        std::fs::write(dir.0.join(format!("{name}.json")), text).unwrap();
    }
    let r = LocalRuntime
        .execute(
            p,
            &SessionConfig::default(),
            &Control(false),
            &mut NoopObserver,
        )
        .unwrap();
    let mut result = BTreeMap::new();
    for row in r.rows {
        *result.entry(key(&row)).or_default() += 1;
    }
    result
}
fn events() -> Vec<(&'static str, RowOp, Vec<Value>)> {
    use RowOp::*;
    vec![
        ("a", Insert, row(Some(1), Some(2))),
        ("b", Insert, row(Some(1), Some(3))),
        ("b", Insert, row(Some(1), Some(3))),
        ("c", Insert, row(Some(1), Some(4))),
        ("a", Insert, row(None, Some(9))),
        ("b", Insert, row(None, Some(10))),
        ("a", Insert, row(Some(2), None)),
        ("b", Delete, row(Some(1), Some(3))),
        ("b", UpdateBefore, row(Some(1), Some(3))),
        ("b", UpdateAfter, row(Some(3), Some(4))),
        ("a", UpdateBefore, row(Some(1), Some(2))),
        ("a", UpdateAfter, row(Some(3), Some(3))),
        ("c", Delete, row(Some(1), Some(4))),
        ("b", Delete, row(None, Some(10))),
        ("a", Delete, row(None, Some(9))),
        ("a", Delete, row(Some(2), None)),
        ("a", Delete, row(Some(3), Some(3))),
        ("b", Delete, row(Some(3), Some(4))),
    ]
}
#[test]
fn full_relation_graph_prefixes_match_batch_with_maps_unions_nested_joins_and_private_aggregates() {
    let dir = Directory::new();
    for query in [
        "SELECT a.k AS ak,a.v AS av,b.k AS bk,b.v AS bv FROM a FULL JOIN b ON a.k=b.k",
        "SELECT a.k AS ak,b.v AS bv FROM a LEFT JOIN b ON a.k=b.k AND a.v<b.v WHERE b.v IS NULL OR b.v>2",
        "SELECT a.k AS ak,b.v AS bv,c.v AS cv FROM a FULL JOIN b ON a.k=b.k LEFT JOIN c ON b.k=c.k",
        "SELECT x.k,y.v FROM (SELECT k,v FROM a UNION ALL SELECT k,v FROM c) x FULL JOIN b y ON x.k=y.k",
        "SELECT a.k FROM a LEFT JOIN b ON a.k=b.k UNION ALL SELECT k FROM c",
        "SELECT a.k,COUNT(*) AS n,COUNT(b.v) AS matched,SUM(b.v) AS total,MIN(b.v) AS lo,MAX(b.v) AS hi FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k",
        "SELECT x.k,x.n,b.v FROM (SELECT k,COUNT(*) AS n FROM a GROUP BY k) x FULL JOIN b ON x.k=b.k",
        "SELECT COUNT(*) AS n,AVG(a.v) AS mean FROM a FULL JOIN b ON a.k=b.k",
        "SELECT x.k,y.v FROM a x FULL JOIN a y ON x.k=y.k",
    ] {
        let p = plan(&dir, query);
        let graph = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
        let mut runtime = ChangeGraphRuntime::open(
            graph,
            &SessionConfig::default(),
            Some(&dir.0),
            None,
            &Control(false),
        )
        .unwrap();
        let mut out = BTreeMap::new();
        let mut inputs: BTreeMap<String, Vec<Vec<Value>>> = BTreeMap::new();
        for (table, op, r) in events() {
            let rows = inputs.entry(table.into()).or_default();
            if op.is_add() {
                rows.push(r.clone());
            } else {
                let i = rows.iter().position(|v| *v == r).unwrap();
                rows.remove(i);
            }
            send(&mut runtime, table, op, r, &mut out);
            assert_eq!(out, expected(&p, &dir, &inputs), "{query}");
        }
    }
}
#[test]
fn one_cut_restores_all_states_and_source_ports_after_each_complete_transition() {
    let dir = Directory::new();
    let p = plan(
        &dir,
        "SELECT a.k,COUNT(*) AS n,COUNT(b.v) AS matches,SUM(b.v) AS total FROM a FULL JOIN b ON a.k=b.k LEFT JOIN c ON b.k=c.k GROUP BY a.k HAVING COUNT(*)>0",
    );
    let graph = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let mut config = SessionConfig::default();
        config.state.backend = backend;
        let mut runtime =
            ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir.0), None, &Control(false))
                .unwrap();
        let mut out = BTreeMap::new();
        let mut inputs: BTreeMap<String, Vec<Vec<Value>>> = BTreeMap::new();
        for (i, (table, op, r)) in events().into_iter().enumerate() {
            let rows = inputs.entry(table.into()).or_default();
            if op.is_add() {
                rows.push(r.clone());
            } else {
                let index = rows.iter().position(|v| *v == r).unwrap();
                rows.remove(index);
            }
            send(&mut runtime, table, op, r, &mut out);
            let snapshot = runtime.snapshot(&dir.0, i as u64, &Control(false)).unwrap();
            let json = serde_json::to_vec(&snapshot).unwrap();
            let snapshot: ChangeGraphSnapshot = serde_json::from_slice(&json).unwrap();
            drop(runtime);
            config.state.backend = if config.state.backend == StateBackend::Memory {
                StateBackend::Disk
            } else {
                StateBackend::Memory
            };
            runtime = ChangeGraphRuntime::open(
                graph.clone(),
                &config,
                Some(&dir.0),
                Some(&snapshot),
                &Control(false),
            )
            .unwrap();
            assert_eq!(runtime.emitted(), snapshot.emitted);
            assert_eq!(out, expected(&p, &dir, &inputs));
        }
        for port in 0..runtime.graph().ports.len() {
            let seq = runtime.port_cuts()[port].sequence;
            runtime.end(port, seq).unwrap();
            runtime.end(port, seq).unwrap();
        }
        assert!(runtime.complete());
        let snapshot = runtime.snapshot(&dir.0, 100, &Control(false)).unwrap();
        drop(runtime);
        assert!(
            ChangeGraphRuntime::open(
                graph.clone(),
                &config,
                Some(&dir.0),
                Some(&snapshot),
                &Control(false)
            )
            .unwrap()
            .complete()
        );
    }
}
#[test]
fn source_ledger_rejects_hidden_absent_retractions_and_sequence_or_append_violations() {
    let dir = Directory::new();
    let p = plan(&dir, "SELECT k FROM a WHERE v>0");
    let graph = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    let config = SessionConfig::default();
    let mut runtime =
        ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir.0), None, &Control(false))
            .unwrap();
    let port = 0;
    let empty = runtime.snapshot(&dir.0, 0, &Control(false)).unwrap();
    assert_eq!(
        runtime
            .push(
                port,
                1,
                Change {
                    op: RowOp::Delete,
                    row: row(Some(1), Some(-1))
                },
                &Control(false)
            )
            .unwrap_err()
            .code,
        ErrorCode::Validation
    );
    assert!(!runtime.idle());
    assert!(runtime.snapshot(&dir.0, 1, &Control(false)).is_err());
    for (sequence, op) in [(2, RowOp::Insert), (0, RowOp::Insert), (1, RowOp::Delete)] {
        let mode = if op == RowOp::Delete {
            ChangelogMode::Append
        } else {
            ChangelogMode::Retract
        };
        let g = ChangeGraph::compile(&p, mode.clone()).unwrap();
        let saved = if mode == ChangelogMode::Retract {
            Some(&empty)
        } else {
            None
        };
        let mut rt =
            ChangeGraphRuntime::open(g, &config, Some(&dir.0), saved, &Control(false)).unwrap();
        assert!(
            rt.push(
                0,
                sequence,
                Change {
                    op,
                    row: row(Some(1), Some(2))
                },
                &Control(false)
            )
            .is_err()
        );
    }
    let mut rt =
        ChangeGraphRuntime::open(graph, &config, Some(&dir.0), Some(&empty), &Control(false))
            .unwrap();
    rt.end(0, 0).unwrap();
    assert!(
        rt.push(
            0,
            1,
            Change {
                op: RowOp::Insert,
                row: row(Some(1), Some(1))
            },
            &Control(false)
        )
        .is_err()
    );
}
#[test]
fn partial_nested_work_is_never_a_checkpoint_or_an_eof_boundary() {
    let dir = Directory::new();
    let p = plan(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k");
    let graph = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    let config = SessionConfig::default();
    let mut rt =
        ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir.0), None, &Control(false))
            .unwrap();
    let mut out = BTreeMap::new();
    for n in 0..50 {
        send(&mut rt, "a", RowOp::Insert, row(Some(1), Some(n)), &mut out);
    }
    let saved = rt.snapshot(&dir.0, 1, &Control(false)).unwrap();
    let port = ports(&rt, "b")[0];
    rt.push(
        port,
        1,
        Change {
            op: RowOp::Insert,
            row: row(Some(1), Some(2)),
        },
        &Control(false),
    )
    .unwrap();
    let first = loop {
        if let Some(c) = rt.next(&Control(false)).unwrap() {
            break c;
        }
    };
    assert_eq!(first.op, RowOp::Delete);
    assert!(!rt.idle());
    assert!(rt.snapshot(&dir.0, 2, &Control(false)).is_err());
    assert!(rt.end(port, 1).is_err());
    assert_eq!(
        rt.next(&Control(true)).unwrap_err().code,
        ErrorCode::Cancelled
    );
    assert!(rt.snapshot(&dir.0, 2, &Control(false)).is_err());
    drop(rt);
    let restored =
        ChangeGraphRuntime::open(graph, &config, Some(&dir.0), Some(&saved), &Control(false))
            .unwrap();
    assert_eq!(restored.port_cuts()[port].sequence, 0);
}
#[test]
fn individually_valid_component_cuts_cannot_be_mixed_between_source_vectors() {
    let dir = Directory::new();
    let p = plan(
        &dir,
        "SELECT a.k,COUNT(*) AS n,SUM(b.v) AS total FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k",
    );
    let graph = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    let config = SessionConfig::default();
    let make = |value| {
        let mut rt =
            ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir.0), None, &Control(false))
                .unwrap();
        let mut out = BTreeMap::new();
        send(
            &mut rt,
            "a",
            RowOp::Insert,
            row(Some(1), Some(value)),
            &mut out,
        );
        send(
            &mut rt,
            "b",
            RowOp::Insert,
            row(Some(1), Some(value)),
            &mut out,
        );
        rt.snapshot(&dir.0, value as u64, &Control(false)).unwrap()
    };
    let a = make(3);
    let b = make(4);
    for id in a.operators.keys() {
        let mut mixed = a.clone();
        mixed.operators.insert(*id, b.operators[id].clone());
        assert!(
            ChangeGraphRuntime::open(
                graph.clone(),
                &config,
                Some(&dir.0),
                Some(&mixed),
                &Control(false)
            )
            .is_err(),
            "mixed component {id}"
        );
    }
    let mut mixed = a.clone();
    mixed.ledger = b.ledger.clone();
    assert!(
        ChangeGraphRuntime::open(
            graph.clone(),
            &config,
            Some(&dir.0),
            Some(&mixed),
            &Control(false)
        )
        .is_err()
    );
    for mutation in ["output", "edge", "sequence", "emitted", "spec", "missing"] {
        let mut bad = a.clone();
        match mutation {
            "output" => bad.outputs[graph.root].fingerprint[0] ^= 1,
            "edge" => bad.inputs[graph.root][0].added += 1,
            "sequence" => bad.ports[0].sequence += 1,
            "emitted" => bad.emitted += 1,
            "spec" => bad.spec_sha256 = "0".repeat(64),
            "missing" => {
                bad.operators.pop_first();
            }
            _ => unreachable!(),
        };
        assert!(
            ChangeGraphRuntime::open(
                graph.clone(),
                &config,
                Some(&dir.0),
                Some(&bad),
                &Control(false)
            )
            .is_err(),
            "{mutation}"
        );
    }
}
#[test]
fn graph_budget_and_untrusted_typed_topology_are_checked_before_execution() {
    let dir = Directory::new();
    let p = plan(
        &dir,
        "SELECT a.k,COUNT(*) AS n FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k",
    );
    let graph = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    let config = SessionConfig {
        memory_limit_bytes: 786432,
        ..Default::default()
    };
    assert_eq!(
        ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir.0), None, &Control(false))
            .err()
            .unwrap()
            .code,
        ErrorCode::ResourceExhausted
    );
    for kind in ["cycle", "schema", "group", "path"] {
        let mut bad = graph.clone();
        match kind {
            "cycle" => {
                let root = bad.root;
                if let ChangeOp::Map { input, .. } = &mut bad.nodes[root].op {
                    *input = root;
                }
            }
            "schema" => bad.nodes[bad.root].schema.clear(),
            "group" => bad.ports[0].initial_group = 1,
            "path" => bad.ports[1].path = bad.ports[0].path.clone(),
            _ => unreachable!(),
        };
        assert!(
            ChangeGraphRuntime::open(
                bad,
                &SessionConfig::default(),
                Some(&dir.0),
                None,
                &Control(false)
            )
            .is_err(),
            "{kind}"
        );
    }
}

#[test]
fn one_source_eof_survives_restore_while_the_other_continues_matching() {
    let dir = Directory::new();
    let p = plan(&dir, "SELECT a.k,a.v,b.k,b.v FROM a FULL JOIN b ON a.k=b.k");
    let g = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    let c = SessionConfig::default();
    let mut rt =
        ChangeGraphRuntime::open(g.clone(), &c, Some(&dir.0), None, &Control(false)).unwrap();
    let mut out = BTreeMap::new();
    send(&mut rt, "a", RowOp::Insert, row(Some(1), Some(2)), &mut out);
    let a = ports(&rt, "a")[0];
    rt.end(a, 1).unwrap();
    let saved = rt.snapshot(&dir.0, 1, &Control(false)).unwrap();
    drop(rt);
    let mut rt =
        ChangeGraphRuntime::open(g, &c, Some(&dir.0), Some(&saved), &Control(false)).unwrap();
    send(&mut rt, "b", RowOp::Insert, row(Some(1), Some(3)), &mut out);
    assert!(rt.port_cuts()[a].ended);
    assert_eq!(
        out,
        BTreeMap::from([(
            key(&[Value::Int(1), Value::Int(2), Value::Int(1), Value::Int(3)]),
            1
        )])
    );
}
#[test]
fn root_global_empty_has_no_initial_row_but_retains_zero_after_real_retractions() {
    let dir = Directory::new();
    let p = plan(&dir, "SELECT COUNT(*) AS n FROM a JOIN b ON a.k=b.k");
    let g = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    let c = SessionConfig::default();
    let mut rt =
        ChangeGraphRuntime::open(g.clone(), &c, Some(&dir.0), None, &Control(false)).unwrap();
    let mut out = BTreeMap::new();
    send(&mut rt, "a", RowOp::Insert, row(Some(1), Some(2)), &mut out);
    assert!(out.is_empty());
    let saved = rt.snapshot(&dir.0, 1, &Control(false)).unwrap();
    drop(rt);
    let mut rt =
        ChangeGraphRuntime::open(g, &c, Some(&dir.0), Some(&saved), &Control(false)).unwrap();
    send(&mut rt, "b", RowOp::Insert, row(Some(1), Some(3)), &mut out);
    assert_eq!(out, BTreeMap::from([(key(&[Value::Int(1)]), 1)]));
    send(&mut rt, "b", RowOp::Delete, row(Some(1), Some(3)), &mut out);
    assert_eq!(out, BTreeMap::from([(key(&[Value::Int(0)]), 1)]));
}
#[test]
fn graph_memory_budget_is_shared_and_disk_can_hold_more_than_the_combined_state_budget() {
    let dir = Directory::new();
    let p = plan(&dir, "SELECT a.k,a.v,b.k,b.v FROM a FULL JOIN b ON a.k=b.k");
    let g = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let mut config = SessionConfig {
            memory_limit_bytes: 2097152,
            ..Default::default()
        };
        config.state.backend = backend;
        let mut rt =
            ChangeGraphRuntime::open(g.clone(), &config, Some(&dir.0), None, &Control(false))
                .unwrap();
        let port = ports(&rt, "a")[0];
        let mut failed = false;
        let mut emitted = 0;
        for n in 0..9000 {
            if let Err(error) = rt.push(
                port,
                n + 1,
                Change {
                    op: RowOp::Insert,
                    row: row(Some(n as i64), Some(n as i64)),
                },
                &Control(false),
            ) {
                assert_eq!(backend, StateBackend::Memory);
                assert_eq!(error.code, ErrorCode::ResourceExhausted);
                assert!(rt.snapshot(&dir.0, 1, &Control(false)).is_err());
                failed = true;
                break;
            }
            while !rt.idle() {
                if rt.next(&Control(false)).unwrap().is_some() {
                    emitted += 1;
                }
            }
        }
        if backend == StateBackend::Memory {
            assert!(failed);
        } else {
            assert!(!failed);
            assert_eq!(emitted, 9000);
            assert!(rt.stats().unwrap().logical_bytes > config.memory_limit_bytes as u64 / 2);
            let saved = rt.snapshot(&dir.0, 2, &Control(false)).unwrap();
            drop(rt);
            assert_eq!(
                ChangeGraphRuntime::open(
                    g.clone(),
                    &config,
                    Some(&dir.0),
                    Some(&saved),
                    &Control(false)
                )
                .unwrap()
                .emitted(),
                9000
            );
        }
    }
}
#[test]
fn typed_float_and_string_ports_normalize_zero_identity_without_losing_retractions() {
    let dir = Directory::new();
    let text = "CREATE TABLE a(k DOUBLE,v STRING) WITH ('connector'='filesystem','path'='/not/read/a','format'='json');CREATE TABLE b(k DOUBLE,v STRING) WITH ('connector'='filesystem','path'='/not/read/b','format'='json');SELECT COALESCE(a.k,b.k) AS k,a.v AS av,b.v AS bv FROM a FULL JOIN b ON a.k=b.k";
    let mut session = Session::default();
    session.config.mode = ExecutionMode::Streaming;
    let mut session_batch = Session::default();
    session_batch.config.mode = ExecutionMode::Batch;
    let mut p = None;
    for stmt in FlinkSqlFrontend.parse(text).unwrap() {
        if let Prepared::Plan(plan) = session_batch.prepare(stmt).unwrap() {
            p = Some(plan);
        }
    }
    let g = ChangeGraph::compile(&p.unwrap(), ChangelogMode::Retract).unwrap();
    let config = SessionConfig::default();
    let mut rt =
        ChangeGraphRuntime::open(g.clone(), &config, Some(&dir.0), None, &Control(false)).unwrap();
    let mut out = BTreeMap::new();
    send(
        &mut rt,
        "a",
        RowOp::Insert,
        vec![Value::Float(-0.0), Value::String("A".into())],
        &mut out,
    );
    send(
        &mut rt,
        "b",
        RowOp::Insert,
        vec![Value::Float(0.0), Value::String("B".into())],
        &mut out,
    );
    let saved = rt.snapshot(&dir.0, 1, &Control(false)).unwrap();
    drop(rt);
    let mut rt =
        ChangeGraphRuntime::open(g, &config, Some(&dir.0), Some(&saved), &Control(false)).unwrap();
    send(
        &mut rt,
        "a",
        RowOp::Delete,
        vec![Value::Float(0.0), Value::String("A".into())],
        &mut out,
    );
    assert_eq!(
        out,
        BTreeMap::from([(
            key(&[Value::Float(0.0), Value::Null, Value::String("B".into())]),
            1
        )])
    );
    // SQL now has an explicit change profile; it cannot use the frozen Plan8.
    for statement in FlinkSqlFrontend.parse(text).unwrap() {
        if let Prepared::Plan(plan) = session.prepare(statement).unwrap() {
            assert!(plan.is_streaming_changes());
            assert!(matches!(
                lume_engine::plan_wire::Plan::encode(&plan).unwrap(),
                lume_engine::plan_wire::Plan::V9(_)
            ));
            assert!(lume_engine::plan_wire::v8::PhysicalPlan::encode(&plan).is_err());
            LocalRuntime.validate_execution(&plan, &config).unwrap();
        }
    }
}

#[test]
fn zero_column_ports_preserve_cartesian_multiplicity_through_restore_and_delete() {
    let dir = Directory::new();
    let p = plan(&dir, "SELECT COUNT(*) AS n FROM a CROSS JOIN b");
    let graph = ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap();
    assert!(graph.nodes.iter().any(|n| n.schema.is_empty()));
    let config = SessionConfig::default();
    let mut rt =
        ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir.0), None, &Control(false))
            .unwrap();
    let mut out = BTreeMap::new();
    for (i, (table, op, k)) in [
        ("a", RowOp::Insert, 1),
        ("a", RowOp::Insert, 2),
        ("b", RowOp::Insert, 3),
        ("b", RowOp::Insert, 4),
        ("a", RowOp::Delete, 2),
        ("b", RowOp::Delete, 3),
    ]
    .into_iter()
    .enumerate()
    {
        send(&mut rt, table, op, row(Some(k), Some(k)), &mut out);
        let wanted = match i {
            0 | 1 => None,
            2 => Some(2),
            3 => Some(4),
            4 => Some(2),
            _ => Some(1),
        };
        assert_eq!(
            out,
            wanted.map_or_else(BTreeMap::new, |n| BTreeMap::from([(
                key(&[Value::Int(n)]),
                1
            )]))
        );
        let saved = rt.snapshot(&dir.0, i as u64, &Control(false)).unwrap();
        drop(rt);
        rt = ChangeGraphRuntime::open(
            graph.clone(),
            &config,
            Some(&dir.0),
            Some(&saved),
            &Control(false),
        )
        .unwrap();
    }
}

#[test]
fn signed_zero_payloads_survive_casts_before_and_after_stateful_operators() {
    let dir = Directory::new();
    let queries = [
        "SELECT CAST(a.k AS STRING) AS s FROM a",
        "SELECT CAST(a.k AS STRING) AS s,b.v FROM a LEFT JOIN b ON a.v=b.v",
        "SELECT COUNT(DISTINCT CAST(a.k AS STRING)) AS n FROM a",
    ];
    for query in queries {
        let ddl = "CREATE TABLE a(k DOUBLE,v BIGINT) WITH ('connector'='filesystem','path'='/not/read/a','format'='json');CREATE TABLE b(k DOUBLE,v BIGINT) WITH ('connector'='filesystem','path'='/not/read/b','format'='json');";
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let mut p = None;
        for stmt in FlinkSqlFrontend.parse(&(ddl.to_string() + query)).unwrap() {
            if let Prepared::Plan(plan) = session.prepare(stmt).unwrap() {
                p = Some(plan);
            }
        }
        let graph = ChangeGraph::compile(&p.unwrap(), ChangelogMode::Retract).unwrap();
        let config = SessionConfig::default();
        let mut rt =
            ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir.0), None, &Control(false))
                .unwrap();
        let mut out = BTreeMap::new();
        for (i, (op, n)) in [
            (RowOp::Insert, 0.0),
            (RowOp::Insert, -0.0),
            (RowOp::Delete, -0.0),
            (RowOp::Delete, -0.0),
        ]
        .into_iter()
        .enumerate()
        {
            send(
                &mut rt,
                "a",
                op,
                vec![Value::Float(n), Value::Int(1)],
                &mut out,
            );
            let saved = rt.snapshot(&dir.0, i as u64, &Control(false)).unwrap();
            drop(rt);
            rt = ChangeGraphRuntime::open(
                graph.clone(),
                &config,
                Some(&dir.0),
                Some(&saved),
                &Control(false),
            )
            .unwrap();
            if query.starts_with("SELECT COUNT") {
                let n = match i {
                    0 | 2 => 1,
                    1 => 2,
                    _ => 0,
                };
                assert_eq!(out, BTreeMap::from([(key(&[Value::Int(n)]), 1)]));
            } else {
                assert_eq!(
                    out.values().sum::<i64>(),
                    match i {
                        0 | 2 => 1,
                        1 => 2,
                        _ => 0,
                    }
                );
                if i == 2 {
                    assert!(out.keys().all(|row| !row[0].contains("-0")));
                }
            }
        }
    }
}
