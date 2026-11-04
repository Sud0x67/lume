use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_batch,
    change_graph::{ChangeGraphRuntime, ChangeProgramRuntime},
    change_stages::ChangeStagesRuntime,
};
use lume_sql::FlinkSqlFrontend;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "lume-stages-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn graph(query: &str) -> ChangeGraph {
    let text="CREATE TABLE a(k BIGINT,v BIGINT) WITH('connector'='datagen');CREATE TABLE b(k BIGINT,v BIGINT) WITH('connector'='datagen');CREATE TABLE c(k BIGINT,v BIGINT) WITH('connector'='datagen');".to_owned()+query;
    let mut session = Session::default();
    let mut result = None;
    for statement in FlinkSqlFrontend.parse(&text).unwrap() {
        if let Prepared::Plan(mut p) = session.prepare(statement).unwrap() {
            p.sink = None;
            result = Some(ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap());
        }
    }
    result.unwrap()
}
fn keys(c: &[Change]) -> Vec<(RowOp, Vec<String>)> {
    c.iter()
        .map(|c| (c.op, c.row.iter().map(Value::key).collect()))
        .collect()
}
fn drain_whole(r: &mut ChangeGraphRuntime) -> Vec<Change> {
    let mut out = vec![];
    for _ in 0..100000 {
        if let Some(c) = r.next(&Control).unwrap() {
            out.push(c);
        }
        if r.idle() {
            return out;
        }
    }
    panic!("whole did not drain")
}
fn drain(r: &mut ChangeStagesRuntime, transfers: &mut usize) -> Vec<Change> {
    let mut out = vec![];
    for _ in 0..100000 {
        let mut wire = |_: usize, _: usize, schema: &Schema, c: Change| {
            *transfers += 1;
            let bytes = change_batch::encode(schema, &[c], 262144)?;
            Ok(change_batch::decode(schema, &bytes, 262144)?.remove(0))
        };
        if let Some(c) = r.next_via(&mut wire, &Control).unwrap() {
            out.push(c);
        }
        if r.idle() {
            return out;
        }
    }
    panic!("stages did not drain")
}
fn row(k: i64, v: i64) -> Vec<Value> {
    vec![Value::Int(k), Value::Int(v)]
}
#[test]
fn typed_stages_have_unique_ownership_and_retracting_compute_boundaries() {
    let g = graph(
        "WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k),COUNT(*) FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)",
    );
    let s = ChangeStages::compile(&g).unwrap();
    assert_eq!(s.stages.len(), 3);
    let mut owners = vec![];
    let mut edges = 0;
    for stage in &s.stages {
        stage.program.validate().unwrap();
        let mut stateful = 0;
        for global in &stage.owned {
            owners.push(*global);
            if matches!(
                g.nodes[*global].op,
                ChangeOp::Aggregate { .. } | ChangeOp::Join { .. }
            ) {
                stateful += 1;
            }
        }
        assert!(stateful <= 1);
        for (port, input) in stage.inputs.iter().enumerate() {
            if let ChangeStageInput::Stage(producer) = input {
                assert!(*producer < stage.id);
                assert_eq!(stage.program.ports[port].mode, ChangelogMode::Retract);
                edges += 1;
            }
        }
    }
    owners.sort();
    assert_eq!(
        owners,
        g.nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| (!matches!(n.op, ChangeOp::Source { .. })).then_some(i))
            .collect::<Vec<_>>()
    );
    assert_eq!(edges, 2);
}
#[test]
fn stage_prefixes_and_each_restored_cut_match_whole_graph_through_actual_rowop_arrow() {
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        for query in [
            "SELECT COALESCE(a.k,b.k) AS k,COUNT(*) AS n,SUM(b.v) AS total FROM a FULL JOIN b ON a.k=b.k GROUP BY COALESCE(a.k,b.k)",
            "WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT q.k,q.n,b.v FROM q FULL JOIN b ON q.k=b.k WHERE q.n IS NULL OR q.n>5",
            "SELECT x.k,COUNT(*) FROM(SELECT a.k FROM a LEFT JOIN b ON a.k=b.k UNION ALL SELECT c.k FROM c) x GROUP BY x.k",
        ] {
            let dir = Dir::new();
            let g = graph(query);
            let mut cfg = SessionConfig {
                memory_limit_bytes: 33554432,
                ..Default::default()
            };
            cfg.state.backend = backend;
            let mut whole = ChangeGraphRuntime::open(
                g.clone(),
                &cfg,
                Some(&dir.0.join("whole")),
                None,
                &Control,
            )
            .unwrap();
            let mut stages =
                ChangeStagesRuntime::open(&g, &cfg, &dir.0.join("parts"), None, &Control).unwrap();
            assert!(stages.layout().stages.len() > 1);
            let mut seq = vec![0; g.ports.len()];
            let mut expected = vec![];
            let mut actual = vec![];
            let mut transfers = 0;
            for (step, (table, op, values)) in [
                ("a", RowOp::Insert, row(1, 10)),
                ("a", RowOp::Insert, row(1, 10)),
                ("b", RowOp::Insert, row(1, 3)),
                ("c", RowOp::Insert, row(2, 4)),
                ("a", RowOp::UpdateBefore, row(1, 10)),
                ("a", RowOp::UpdateAfter, row(1, 1)),
                ("b", RowOp::Delete, row(1, 3)),
                ("a", RowOp::Delete, row(1, 10)),
                ("a", RowOp::Delete, row(1, 1)),
            ]
            .into_iter()
            .enumerate()
            {
                for (port, spec) in g.ports.iter().enumerate() {
                    if matches!(&spec.source,SourcePlan::Table(t) if t.name==table) {
                        seq[port] += 1;
                        let c = Change {
                            op,
                            row: values.clone(),
                        };
                        whole.push(port, seq[port], c.clone(), &Control).unwrap();
                        stages.push(port, seq[port], c, &Control).unwrap();
                        expected.extend(drain_whole(&mut whole));
                        actual.extend(drain(&mut stages, &mut transfers));
                        assert_eq!(keys(&actual), keys(&expected), "{query} step{step}");
                    }
                }
                let cut = stages
                    .snapshot(&dir.0.join("cuts"), step as u64 + 1, &Control)
                    .unwrap();
                assert!(cut.stages.iter().all(|c| c.version == 2));
                drop(stages);
                stages =
                    ChangeStagesRuntime::open(&g, &cfg, &dir.0.join("parts"), Some(&cut), &Control)
                        .unwrap();
                assert_eq!(
                    stages
                        .port_cuts()
                        .iter()
                        .map(|c| c.sequence)
                        .collect::<Vec<_>>(),
                    seq
                );
            }
            assert!(transfers > 0);
            assert_eq!(stages.emitted(), whole.emitted());
            for (port, n) in seq.into_iter().enumerate() {
                whole.end(port, n).unwrap();
                stages.end(port, n).unwrap();
            }
            assert!(stages.complete() && whole.complete());
            let cut = stages
                .snapshot(&dir.0.join("final"), 100, &Control)
                .unwrap();
            let restored =
                ChangeStagesRuntime::open(&g, &cfg, &dir.0.join("replay"), Some(&cut), &Control)
                    .unwrap();
            assert!(restored.complete());
        }
    }
}
#[test]
fn stage_cut_rejects_partial_transitions_mixed_edges_and_failed_transfers() {
    let dir = Dir::new();
    let g = graph("SELECT a.k,COUNT(*) FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k");
    let cfg = SessionConfig {
        memory_limit_bytes: 16777216,
        ..Default::default()
    };
    let mut r = ChangeStagesRuntime::open(&g, &cfg, &dir.0, None, &Control).unwrap();
    let zero = r.snapshot(&dir.0.join("cuts"), 1, &Control).unwrap();
    r.push(
        0,
        1,
        Change {
            op: RowOp::Insert,
            row: row(1, 2),
        },
        &Control,
    )
    .unwrap();
    assert!(r.snapshot(&dir.0, 2, &Control).is_err());
    let mut reject = |_: usize, _: usize, _: &Schema, _: Change| -> Result<Change> {
        Err(Error::new(ErrorCode::Io, "injected transfer failure"))
    };
    let mut failed = false;
    for _ in 0..1000 {
        if r.next_via(&mut reject, &Control).is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed);
    assert!(r.snapshot(&dir.0, 2, &Control).is_err());
    drop(r);
    let mut r = ChangeStagesRuntime::open(&g, &cfg, &dir.0, Some(&zero), &Control).unwrap();
    r.push(
        0,
        1,
        Change {
            op: RowOp::Insert,
            row: row(1, 2),
        },
        &Control,
    )
    .unwrap();
    drain(&mut r, &mut 0);
    let new = r.snapshot(&dir.0.join("cuts"), 2, &Control).unwrap();
    let mut mixed = zero.clone();
    mixed.stages[0] = new.stages[0].clone();
    assert!(
        ChangeStagesRuntime::open(&g, &cfg, &dir.0.join("bad"), Some(&mixed), &Control).is_err()
    );
    let mut relabel = new.clone();
    relabel.stages[0].version = 1;
    assert!(
        ChangeStagesRuntime::open(&g, &cfg, &dir.0.join("bad2"), Some(&relabel), &Control).is_err()
    );
    let mut legacy =
        ChangeGraphRuntime::open(g.clone(), &cfg, Some(&dir.0.join("legacy")), None, &Control)
            .unwrap();
    let old = legacy
        .snapshot(&dir.0.join("legacycut"), 1, &Control)
        .unwrap();
    assert_eq!(old.version, 1);
    assert!(
        ChangeProgramRuntime::open(
            g.program(),
            &cfg,
            Some(&dir.0.join("wrong")),
            Some(&old),
            &Control
        )
        .is_err()
    );
}
#[test]
fn rowop_arrow_is_lossless_strict_and_handles_zero_column_multiplicity() {
    let schema = vec![Field {
        name: "x".into(),
        data_type: LogicalType::Float64,
        nullable: true,
        computed: None,
    }];
    let changes = vec![
        Change {
            op: RowOp::Insert,
            row: vec![Value::Float(-0.0)],
        },
        Change {
            op: RowOp::UpdateBefore,
            row: vec![Value::Float(f64::from_bits(0x7ff8000000001234))],
        },
        Change {
            op: RowOp::UpdateAfter,
            row: vec![Value::Null],
        },
        Change {
            op: RowOp::Delete,
            row: vec![Value::Float(f64::INFINITY)],
        },
    ];
    let bytes = change_batch::encode(&schema, &changes, 262144).unwrap();
    let decoded = change_batch::decode(&schema, &bytes, 262144).unwrap();
    assert_eq!(decoded.len(), 4);
    for (a, b) in decoded.iter().zip(changes) {
        assert_eq!(a.op, b.op);
        match (&a.row[0], &b.row[0]) {
            (Value::Float(a), Value::Float(b)) => assert_eq!(a.to_bits(), b.to_bits()),
            (a, b) => assert_eq!(a, b),
        }
    }
    let mut tail = bytes.clone();
    tail.extend([0, 0]);
    assert!(change_batch::decode(&schema, &tail, 262144).is_err());
    assert!(change_batch::decode(&vec![], &bytes, 262144).is_err());
    assert!(change_batch::encode(&schema, &decoded, 16).is_err());
    let zero = vec![
        Change {
            op: RowOp::Insert,
            row: vec![],
        },
        Change {
            op: RowOp::Delete,
            row: vec![],
        },
    ];
    let bytes = change_batch::encode(&vec![], &zero, 262144).unwrap();
    assert_eq!(
        keys(&change_batch::decode(&vec![], &bytes, 262144).unwrap()),
        keys(&zero)
    );
}

#[test]
fn non_reflexive_source_literals_do_not_panic_source_group_validation() {
    let mut g = graph(
        "SELECT l.x,r.x FROM(VALUES(CAST(0.0 AS DOUBLE)))l(x) FULL JOIN(VALUES(CAST(1.0 AS DOUBLE)))r(x) ON l.x=r.x",
    );
    let SourcePlan::Values { rows, .. } = &mut g.ports[0].source else {
        panic!()
    };
    rows[0][0] = Expr::Literal(Value::Float(f64::from_bits(0x7ff8000000001234)));
    g.validate().unwrap();
    ChangeStages::compile(&g).unwrap();
}

#[test]
fn stage_cut_rejects_equal_multisets_with_different_ordered_wire_histories() {
    let dir = Dir::new();
    let g = graph("SELECT a.k,COUNT(*) FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k");
    let cfg = SessionConfig {
        memory_limit_bytes: 16777216,
        ..Default::default()
    };
    let mut snapshots = vec![];
    for (name, values) in [("forward", [1, 2]), ("reverse", [2, 1])] {
        let mut r = ChangeStagesRuntime::open(&g, &cfg, &dir.0.join(name), None, &Control).unwrap();
        for (i, k) in values.into_iter().enumerate() {
            r.push(
                0,
                i as u64 + 1,
                Change {
                    op: RowOp::Insert,
                    row: row(k, 10),
                },
                &Control,
            )
            .unwrap();
            drain(&mut r, &mut 0);
        }
        snapshots.push(r.snapshot(&dir.0.join(name), 1, &Control).unwrap());
    }
    let mut mixed = snapshots[0].clone();
    mixed.stages[1] = snapshots[1].stages[1].clone();
    assert_eq!(
        snapshots[0].stages[0].outputs,
        snapshots[1].stages[0].outputs
    );
    assert_eq!(
        snapshots[0].stages[1].ports[0].tally,
        snapshots[1].stages[1].ports[0].tally
    );
    assert_ne!(snapshots[0].stages[0].flows, snapshots[1].stages[0].flows);
    assert!(
        ChangeStagesRuntime::open(&g, &cfg, &dir.0.join("mixed"), Some(&mixed), &Control).is_err()
    );
}
