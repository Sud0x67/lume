use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_batch, change_graph::ChangeProgramRuntime, keyed_stages::KeyedStagesRuntime,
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
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "lume-keyed-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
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
fn graph(query: &str, float: bool) -> ChangeGraph {
    let mut session = Session::default();
    let mut graph = None;
    let key = if float { "DOUBLE" } else { "BIGINT" };
    let ddl = (['a', 'b', 'c']
        .into_iter()
        .map(|n| format!("CREATE TABLE {n}(k {key},v BIGINT) WITH('connector'='datagen');"))
        .collect::<String>())
        + query;
    for stmt in FlinkSqlFrontend.parse(&ddl).unwrap() {
        if let Prepared::Plan(mut p) = session.prepare(stmt).unwrap() {
            p.sink = None;
            graph = Some(ChangeGraph::compile(&p, ChangelogMode::Retract).unwrap());
        }
    }
    graph.unwrap()
}
fn config(backend: StateBackend) -> SessionConfig {
    let mut c = SessionConfig {
        memory_limit_bytes: 96 * 1024 * 1024,
        ..Default::default()
    };
    c.state.backend = backend;
    c
}
fn changes(c: &[Change]) -> Vec<(RowOp, Vec<String>)> {
    c.iter()
        .map(|c| (c.op, c.row.iter().map(Value::key).collect()))
        .collect()
}
fn drain(r: &mut KeyedStagesRuntime) -> Vec<Change> {
    let mut out = vec![];
    for _ in 0..100000 {
        if let Some(c) = r
            .next_via(
                &mut |_, _, schema, c| {
                    let wire = change_batch::encode(schema, &[c], 262144)?;
                    Ok(change_batch::decode(schema, &wire, 262144)?.remove(0))
                },
                &Control(false),
            )
            .unwrap()
        {
            out.push(c);
        }
        if r.idle() {
            return out;
        }
    }
    panic!("keyed stages did not drain")
}
fn drain_whole(r: &mut ChangeProgramRuntime) -> Vec<Change> {
    let mut out = vec![];
    for _ in 0..100000 {
        if let Some(c) = r.next(&Control(false)).unwrap() {
            out.push(c);
        }
        if r.idle() {
            return out;
        }
    }
    panic!("whole did not drain")
}
fn materialize_keyed(r: &mut KeyedStagesRuntime) -> BTreeMap<Vec<String>, u64> {
    let mut rows = BTreeMap::new();
    r.materialized_rows(
        &mut |row, n| {
            *rows
                .entry(row.iter().map(Value::key).collect())
                .or_default() += n;
            Ok(())
        },
        &Control(false),
    )
    .unwrap();
    rows
}
fn materialize_whole(r: &mut ChangeProgramRuntime) -> BTreeMap<Vec<String>, u64> {
    let mut rows = BTreeMap::new();
    r.materialized_rows(
        &mut |row, n| {
            *rows
                .entry(row.iter().map(Value::key).collect())
                .or_default() += n;
            Ok(())
        },
        &Control(false),
    )
    .unwrap();
    rows
}
fn events(ports: usize, float: bool) -> Vec<(usize, Change)> {
    use RowOp::*;
    [
        (0, Insert, Some(1), 10),
        (1, Insert, Some(1), 3),
        (0, Insert, Some(2), 20),
        (1, Insert, Some(3), 0),
        (0, Insert, Some(1), 10),
        (2, Insert, Some(2), 7),
        (0, UpdateBefore, Some(1), 10),
        (0, UpdateAfter, Some(5), 11),
        (1, Delete, Some(1), 3),
        (0, Delete, Some(1), 10),
        (1, Insert, Some(2), 5),
        (0, Insert, None, 0),
        (0, Delete, None, 0),
        (1, Insert, Some(1), 1),
        (2, Insert, None, 9),
        (0, Insert, Some(0), 10),
        (1, Insert, Some(0), 20),
    ]
    .into_iter()
    .filter(|(p, _, _, _)| *p < ports)
    .map(|(p, op, k, v)| {
        let k = match k {
            None => Value::Null,
            Some(k) if float => Value::Float(if k == 0 && p == 1 { -0.0 } else { k as f64 }),
            Some(k) => Value::Int(k),
        };
        (
            p,
            Change {
                op,
                row: vec![k, Value::Int(v)],
            },
        )
    })
    .collect()
}

#[test]
fn ownership_covers_nondivisible_ranges_and_does_not_change_key_groups_on_rescale() {
    for groups in 1..=49 {
        for p in 1..=groups {
            let layout = KeyGroupLayout::new(groups, p).unwrap();
            let mut assigned = vec![0; groups as usize];
            for owner in 0..p {
                let range = layout.range(owner).unwrap();
                for group in range.first..=range.last {
                    assert_eq!(layout.owner(group).unwrap(), owner);
                    assigned[group as usize] += 1;
                }
            }
            assert!(assigned.iter().all(|n| *n == 1));
            for key in -20..20 {
                assert_eq!(
                    layout.key_group(&[Value::Int(key)]).unwrap(),
                    KeyGroupLayout::new(groups, 1)
                        .unwrap()
                        .key_group(&[Value::Int(key)])
                        .unwrap()
                );
            }
        }
    }
    let l = KeyGroupLayout::new(128, 7).unwrap();
    for (values, group) in [
        (vec![Value::Int(1)], 111),
        (vec![Value::Int(-1)], 109),
        (vec![Value::Null], 56),
        (vec![Value::Float(0.0)], 80),
        (vec![Value::String("a:b".into())], 102),
    ] {
        assert_eq!(l.key_group(&values).unwrap(), group);
    }
    assert_eq!(
        l.key_group(&[Value::Float(-0.0)]).unwrap(),
        l.key_group(&[Value::Float(0.0)]).unwrap()
    );
    assert!(l.key_group(&[Value::Float(f64::NAN)]).is_err());
    assert!(KeyGroupLayout::new(8, 9).is_err());
    assert!(KeyGroupLayout::new(0, 1).is_err());
    assert!(l.owner(128).is_err());
}

#[test]
fn keyed_prefixes_match_whole_program_with_updates_outer_joins_union_and_rescaling() {
    let queries = [
        "SELECT k,COUNT(*) AS n,SUM(v) AS total FROM a GROUP BY k HAVING COUNT(*)>0",
        "WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)",
        "SELECT x.k,COUNT(*) AS n,SUM(x.v) AS total FROM(SELECT k,CAST(100/v AS BIGINT) AS v FROM a WHERE v<>0 UNION ALL SELECT k,v FROM b) x GROUP BY x.k",
        "SELECT COALESCE(a.k,b.k) AS k,COUNT(*) AS n FROM a FULL JOIN b ON a.k=b.k GROUP BY COALESCE(a.k,b.k)",
        "SELECT a.k,COUNT(*) AS n FROM a CROSS JOIN b GROUP BY a.k",
        "SELECT COALESCE(a.k,b.k) AS k,COUNT(*) AS n FROM a FULL JOIN b ON a.k<b.k GROUP BY COALESCE(a.k,b.k)",
        "SELECT COUNT(*) AS n,SUM(v) AS total FROM a",
        "SELECT k,v FROM a UNION ALL SELECT k,v FROM b",
    ];
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        for (case, query) in queries.iter().enumerate() {
            let dir = Dir::new();
            let g = graph(query, case == 3);
            let mut cfg = config(backend);
            let mut whole = ChangeProgramRuntime::open(
                g.program(),
                &cfg,
                Some(&dir.0.join("whole")),
                None,
                &Control(false),
            )
            .unwrap();
            let mut keyed = KeyedStagesRuntime::open(
                &g,
                KeyGroupLayout::new(8, 3).unwrap(),
                &cfg,
                &dir.0.join("keyed"),
                None,
                &Control(false),
            )
            .unwrap();
            let mut seq = vec![0u64; g.ports.len()];
            for (index, (port, c)) in events(g.ports.len(), case == 3).into_iter().enumerate() {
                seq[port] += 1;
                whole
                    .push(port, seq[port], c.clone(), &Control(false))
                    .unwrap();
                keyed.push(port, seq[port], c, &Control(false)).unwrap();
                let want = drain_whole(&mut whole);
                let got = drain(&mut keyed);
                assert_eq!(
                    changes(&got),
                    changes(&want),
                    "case{case} prefix{index} backend{backend:?}"
                );
                assert_eq!(materialize_keyed(&mut keyed), materialize_whole(&mut whole));
                assert_eq!(keyed.emitted(), whole.emitted());
                if matches!(index, 2 | 7 | 11) {
                    let snap = keyed
                        .snapshot(
                            &dir.0.join(format!("cut-{index}")),
                            index as u64,
                            &Control(false),
                        )
                        .unwrap();
                    let next_p = match index {
                        2 => 5,
                        7 => 2,
                        _ => 7,
                    };
                    cfg.state.backend = if cfg.state.backend == StateBackend::Memory {
                        StateBackend::Disk
                    } else {
                        StateBackend::Memory
                    };
                    drop(keyed);
                    keyed = KeyedStagesRuntime::open(
                        &g,
                        KeyGroupLayout::new(8, next_p).unwrap(),
                        &cfg,
                        &dir.0.join(format!("rescaled-{index}")),
                        Some(&snap),
                        &Control(false),
                    )
                    .unwrap();
                    assert_eq!(materialize_keyed(&mut keyed), materialize_whole(&mut whole));
                }
            }
            for (port, n) in seq.iter().enumerate() {
                keyed.end(port, *n, &Control(false)).unwrap();
                whole.end(port, *n).unwrap();
            }
            assert!(keyed.complete() && whole.complete());
            let snap = keyed
                .snapshot(&dir.0.join("final"), 100, &Control(false))
                .unwrap();
            let mut replay = KeyedStagesRuntime::open(
                &g,
                KeyGroupLayout::new(8, 4).unwrap(),
                &cfg,
                &dir.0.join("final-replay"),
                Some(&snap),
                &Control(false),
            )
            .unwrap();
            assert!(replay.complete());
            assert_eq!(
                materialize_keyed(&mut replay),
                materialize_whole(&mut whole)
            );
        }
    }
}

#[test]
fn group_binding_routing_conservation_and_frozen_grammar_reject_corrupt_cuts() {
    let dir = Dir::new();
    let g = graph("SELECT k,COUNT(*) AS n FROM a GROUP BY k", false);
    let cfg = config(StateBackend::Disk);
    let l = KeyGroupLayout::new(8, 3).unwrap();
    let mut r =
        KeyedStagesRuntime::open(&g, l, &cfg, &dir.0.join("run"), None, &Control(false)).unwrap();
    for (i, key) in [1, 2, 3, 4, 5, 6, 7, 8].into_iter().enumerate() {
        r.push(
            0,
            i as u64 + 1,
            Change {
                op: RowOp::Insert,
                row: vec![Value::Int(key), Value::Int(1)],
            },
            &Control(false),
        )
        .unwrap();
        drain(&mut r);
    }
    let original = r
        .snapshot(&dir.0.join("saved"), 1, &Control(false))
        .unwrap();
    assert!(original.stages[0].groups.len() > 1);
    for change in 0..8 {
        let mut bad = original.clone();
        let s = &mut bad.stages[0];
        match change {
            0 => s.groups[0].owner = 7,
            1 => {
                s.groups.remove(0);
            }
            2 => s.groups[0].state.version = 2,
            3 => {
                let state = s.groups[0].state.clone();
                s.groups[1].state = state;
            }
            4 => s.filtered[0].count = 1,
            5 => s.groups[0].routed[0].sha256[0] ^= 1,
            6 => s.ports[0].ended = true,
            _ => bad.profile = "change_stages".into(),
        }
        assert!(
            KeyedStagesRuntime::open(
                &g,
                l,
                &cfg,
                &dir.0.join(format!("bad-{change}")),
                Some(&bad),
                &Control(false)
            )
            .is_err(),
            "mutation {change}"
        );
    }
    assert!(
        KeyedStagesRuntime::open(
            &g,
            KeyGroupLayout::new(9, 3).unwrap(),
            &cfg,
            &dir.0.join("rehash"),
            Some(&original),
            &Control(false)
        )
        .is_err()
    );
    assert!(
        KeyedStagesRuntime::open(
            &g,
            l,
            &cfg,
            &dir.0.join("cancel"),
            Some(&original),
            &Control(true)
        )
        .is_err()
    );
    let low = SessionConfig {
        memory_limit_bytes: 1024 * 1024,
        ..cfg.clone()
    };
    assert!(
        KeyedStagesRuntime::open(&g, l, &low, &dir.0.join("budget"), None, &Control(false))
            .is_err()
    );
    assert!(!dir.0.join("budget").exists());
}

#[test]
fn filtered_input_cannot_hide_invalid_retractions_or_lose_deleted_group_history() {
    let dir = Dir::new();
    let g = graph("SELECT k,COUNT(*) AS n FROM a WHERE v>0 GROUP BY k", false);
    let cfg = config(StateBackend::Memory);
    let l = KeyGroupLayout::new(8, 3).unwrap();
    let mut r =
        KeyedStagesRuntime::open(&g, l, &cfg, &dir.0.join("run"), None, &Control(false)).unwrap();
    r.push(
        0,
        1,
        Change {
            op: RowOp::Insert,
            row: vec![Value::Int(1), Value::Int(1)],
        },
        &Control(false),
    )
    .unwrap();
    drain(&mut r);
    r.push(
        0,
        2,
        Change {
            op: RowOp::Delete,
            row: vec![Value::Int(1), Value::Int(1)],
        },
        &Control(false),
    )
    .unwrap();
    drain(&mut r);
    let mut s = r.snapshot(&dir.0.join("cut"), 1, &Control(false)).unwrap();
    assert_eq!(s.stages[0].groups.len(), 1);
    s.stages[0].groups.clear();
    s.stages[0].output.count = 0;
    s.stages[0].output.sha256 = [0; 32];
    assert!(
        KeyedStagesRuntime::open(&g, l, &cfg, &dir.0.join("lost"), Some(&s), &Control(false))
            .is_err()
    );
    assert!(
        r.push(
            0,
            3,
            Change {
                op: RowOp::Delete,
                row: vec![Value::Int(9), Value::Int(0)]
            },
            &Control(false)
        )
        .is_err()
    );
    assert!(!r.idle());
    assert!(
        r.snapshot(&dir.0.join("bad-cut"), 2, &Control(false))
            .is_err()
    );
}

#[test]
fn new_groups_after_one_source_eof_preserve_union_and_join_input_completion() {
    for query in [
        "SELECT x.k,COUNT(*) FROM(SELECT k FROM a UNION ALL SELECT k FROM b)x GROUP BY x.k",
        "SELECT a.k,b.v FROM a FULL JOIN b ON a.k=b.k",
    ] {
        let dir = Dir::new();
        let g = graph(query, false);
        let cfg = config(StateBackend::Disk);
        let l = KeyGroupLayout::new(8, 3).unwrap();
        let mut whole = ChangeProgramRuntime::open(
            g.program(),
            &cfg,
            Some(&dir.0.join("whole")),
            None,
            &Control(false),
        )
        .unwrap();
        let mut r =
            KeyedStagesRuntime::open(&g, l, &cfg, &dir.0.join("run"), None, &Control(false))
                .unwrap();
        for (port, key) in [(0, 1), (1, 7)] {
            let c = Change {
                op: RowOp::Insert,
                row: vec![Value::Int(key), Value::Int(1)],
            };
            r.push(port, 1, c.clone(), &Control(false)).unwrap();
            whole.push(port, 1, c, &Control(false)).unwrap();
            assert_eq!(changes(&drain(&mut r)), changes(&drain_whole(&mut whole)));
            r.end(port, 1, &Control(false)).unwrap();
            whole.end(port, 1).unwrap();
            let s = r
                .snapshot(
                    &dir.0.join(format!("cut-{port}")),
                    port as u64,
                    &Control(false),
                )
                .unwrap();
            drop(r);
            r = KeyedStagesRuntime::open(
                &g,
                KeyGroupLayout::new(8, 5).unwrap(),
                &cfg,
                &dir.0.join(format!("restore-{port}")),
                Some(&s),
                &Control(false),
            )
            .unwrap();
        }
        assert!(r.complete());
        assert_eq!(materialize_keyed(&mut r), materialize_whole(&mut whole));
    }
}

#[test]
fn changed_interstage_payload_cannot_be_published_as_an_aligned_keyed_cut() {
    let dir = Dir::new();
    let g = graph(
        "WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT k,COUNT(*) FROM q GROUP BY k",
        false,
    );
    let cfg = config(StateBackend::Memory);
    let mut r = KeyedStagesRuntime::open(
        &g,
        KeyGroupLayout::new(8, 3).unwrap(),
        &cfg,
        &dir.0.join("run"),
        None,
        &Control(false),
    )
    .unwrap();
    r.push(
        0,
        1,
        Change {
            op: RowOp::Insert,
            row: vec![Value::Int(1), Value::Int(10)],
        },
        &Control(false),
    )
    .unwrap();
    while !r.idle() {
        r.next_via(
            &mut |_, _, schema, mut c| {
                c.row[0] = Value::Int(99);
                let bytes = change_batch::encode(schema, &[c], 262144)?;
                Ok(change_batch::decode(schema, &bytes, 262144)?.remove(0))
            },
            &Control(false),
        )
        .unwrap();
    }
    assert!(
        r.snapshot(&dir.0.join("rejected"), 1, &Control(false))
            .is_err()
    );
    assert!(!dir.0.join("rejected").exists());
}
