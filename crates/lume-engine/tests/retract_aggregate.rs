use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime,
    retract_aggregate::{AggregateSpec, RetractAggregate},
    retract_join::{JoinSpec, RetractJoin},
};
use lume_sql::FlinkSqlFrontend;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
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
            "lume-retract-aggregate-{}-{}",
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
fn plan(path: &Path, query: &str) -> PhysicalPlan {
    let sql = format!(
        "CREATE TABLE t(g BIGINT,v BIGINT,d DECIMAL(10,2),s STRING,f DOUBLE) WITH ('connector'='filesystem','path'='{}','format'='json');{query}",
        path.display()
    );
    let mut session = Session::default();
    session.config.mode = ExecutionMode::Batch;
    let mut result = None;
    for s in FlinkSqlFrontend.parse(&sql).unwrap() {
        if let Prepared::Plan(p) = session.prepare(s).unwrap() {
            result = Some(p);
        }
    }
    result.unwrap()
}
fn row(
    g: Option<i64>,
    v: Option<i64>,
    d: Option<i128>,
    s: Option<&str>,
    f: Option<f64>,
) -> Vec<Value> {
    vec![
        g.map_or(Value::Null, Value::Int),
        v.map_or(Value::Null, Value::Int),
        d.map_or(Value::Null, |n| Value::Decimal(n, 2)),
        s.map_or(Value::Null, |s| Value::String(s.into())),
        f.map_or(Value::Null, Value::Float),
    ]
}
fn events() -> Vec<Change> {
    use RowOp::*;
    let a = row(Some(1), Some(10), Some(125), Some("b"), Some(1.5));
    let b = row(Some(1), Some(5), Some(50), Some("a"), Some(0.5));
    let c = row(Some(2), None, None, None, None);
    let d = row(None, Some(-2), Some(-225), Some("c"), Some(-2.0));
    let e = row(Some(3), Some(7), Some(525), Some("d"), Some(2.0));
    vec![
        (Insert, a.clone()),
        (Insert, a.clone()),
        (Insert, b.clone()),
        (Insert, c.clone()),
        (Insert, d.clone()),
        (Delete, a.clone()),
        (UpdateBefore, a),
        (UpdateAfter, e.clone()),
        (Delete, b),
        (Delete, c),
        (Delete, d),
        (Delete, e),
    ]
    .into_iter()
    .map(|(op, row)| Change { op, row })
    .collect()
}
fn key(row: &[Value]) -> Vec<String> {
    row.iter().map(Value::key).collect()
}
fn materialize(out: &mut BTreeMap<Vec<String>, i64>, c: &Change) {
    let k = key(&c.row);
    let n = out.get(&k).copied().unwrap_or(0)
        + if matches!(c.op, RowOp::Insert | RowOp::UpdateAfter) {
            1
        } else {
            -1
        };
    assert!(n >= 0, "{c:?}");
    if n == 0 {
        out.remove(&k);
    } else {
        out.insert(k, n);
    }
}
fn drain(agg: &mut RetractAggregate, out: &mut BTreeMap<Vec<String>, i64>) -> Vec<Change> {
    let mut changes = vec![];
    for _ in 0..1000000 {
        if let Some(c) = agg.next(&Control(false)).unwrap() {
            materialize(out, &c);
            changes.push(c);
        }
        if agg.idle() {
            return changes;
        }
    }
    panic!("aggregate did not drain")
}
fn write(path: &Path, rows: &[Vec<Value>]) {
    let bytes=rows.iter().map(|r|serde_json::json!({"g":match r[0]{Value::Int(n)=>Some(n),_=>None},"v":match r[1]{Value::Int(n)=>Some(n),_=>None},"d":match r[2]{Value::Decimal(n,s)=>Some(lume_engine::scalar::decimal_text(n,s)),_=>None},"s":match &r[3]{Value::String(s)=>Some(s.clone()),_=>None},"f":match r[4]{Value::Float(n)=>Some(n),_=>None}}).to_string()+"\n").collect::<String>();
    std::fs::write(path, bytes).unwrap();
}
fn batch(
    p: &PhysicalPlan,
    config: &SessionConfig,
    rows: &[Vec<Value>],
    path: &Path,
) -> BTreeMap<Vec<String>, i64> {
    write(path, rows);
    let r = LocalRuntime
        .execute(p, config, &Control(false), &mut NoopObserver)
        .unwrap();
    let mut out = BTreeMap::new();
    for row in r.rows {
        *out.entry(key(&row)).or_default() += 1;
    }
    out
}
fn mutate(rows: &mut Vec<Vec<Value>>, c: &Change) {
    if matches!(c.op, RowOp::Insert | RowOp::UpdateAfter) {
        rows.push(c.row.clone());
    } else {
        let i = rows.iter().position(|r| *r == c.row).unwrap();
        rows.remove(i);
    }
}
#[test]
fn every_grouped_and_global_prefix_matches_batch_for_all_aggregate_families() {
    let dir = Directory::new();
    let path = dir.0.join("rows.json");
    for query in [
        "SELECT g,COUNT(*),COUNT(v),SUM(v),AVG(v),MIN(v),MAX(v),MIN(s),MAX(s) FROM t GROUP BY g",
        "SELECT g,COUNT(DISTINCT v),SUM(DISTINCT v),AVG(DISTINCT v),MIN(DISTINCT d),MAX(DISTINCT d) FROM t GROUP BY g",
        "SELECT COUNT(*),COUNT(d),SUM(d),AVG(d),SUM(f),AVG(f),MIN(s),MAX(s) FROM t",
        "SELECT g,CASE WHEN COUNT(*)>1 THEN SUM(d) ELSE CAST(NULL AS DECIMAL(38,2)) END FROM t WHERE v IS NOT NULL GROUP BY g HAVING COUNT(*)>=1",
        "SELECT g FROM t GROUP BY g HAVING COUNT(*)>1",
        "SELECT COUNT(*) FROM t HAVING COUNT(*)>1",
    ] {
        let p = plan(&path, query);
        let spec = AggregateSpec::from_plan(&p).unwrap();
        let config = SessionConfig::default();
        let mut agg =
            RetractAggregate::open(spec, &config, Some(&dir.0), None, &Control(false)).unwrap();
        let mut rows = vec![];
        let mut out = BTreeMap::new();
        for c in events() {
            mutate(&mut rows, &c);
            agg.push(c, &Control(false)).unwrap();
            drain(&mut agg, &mut out);
            assert_eq!(out, batch(&p, &config, &rows, &path), "{query}");
        }
    }
}
#[test]
fn every_complete_transition_survives_alternating_memory_disk_snapshots() {
    let dir = Directory::new();
    let path = dir.0.join("rows.json");
    let p = plan(
        &path,
        "SELECT g,COUNT(DISTINCT v),SUM(d),AVG(d),MIN(s),MAX(s) FROM t GROUP BY g HAVING COUNT(*)>0",
    );
    let spec = AggregateSpec::from_plan(&p).unwrap();
    for start in [StateBackend::Memory, StateBackend::Disk] {
        let mut config = SessionConfig::default();
        config.state.backend = start;
        let mut agg =
            RetractAggregate::open(spec.clone(), &config, Some(&dir.0), None, &Control(false))
                .unwrap();
        let mut out = BTreeMap::new();
        let mut rows = vec![];
        for (i, c) in events().into_iter().enumerate() {
            mutate(&mut rows, &c);
            agg.push(c, &Control(false)).unwrap();
            assert!(agg.snapshot(&dir.0, i as u64, &Control(false)).is_err());
            drain(&mut agg, &mut out);
            let saved = agg.snapshot(&dir.0, i as u64, &Control(false)).unwrap();
            drop(agg);
            config.state.backend = if config.state.backend == StateBackend::Memory {
                StateBackend::Disk
            } else {
                StateBackend::Memory
            };
            agg = RetractAggregate::open(
                spec.clone(),
                &config,
                Some(&dir.0),
                Some(&saved),
                &Control(false),
            )
            .unwrap();
            assert_eq!(out, batch(&p, &config, &rows, &path));
            assert_eq!(agg.emitted(), saved.emitted);
        }
    }
}
#[test]
fn distinct_membership_and_extrema_survive_partial_duplicate_deletion() {
    let dir = Directory::new();
    let p = plan(
        &dir.0.join("rows"),
        "SELECT g,COUNT(DISTINCT v),SUM(DISTINCT v),MIN(v),MAX(v) FROM t GROUP BY g",
    );
    let mut agg = RetractAggregate::open(
        AggregateSpec::from_plan(&p).unwrap(),
        &SessionConfig::default(),
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    let r = row(Some(1), Some(3), None, None, None);
    for op in [RowOp::Insert, RowOp::Insert, RowOp::Delete] {
        agg.push(Change { op, row: r.clone() }, &Control(false))
            .unwrap();
        let changes = drain(&mut agg, &mut out);
        if op == RowOp::Delete {
            assert!(changes.is_empty());
        }
    }
    assert_eq!(out.values().sum::<i64>(), 1);
    agg.push(
        Change {
            op: RowOp::Delete,
            row: r,
        },
        &Control(false),
    )
    .unwrap();
    let changes = drain(&mut agg, &mut out);
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].op, RowOp::Delete);
    assert!(out.is_empty());
    assert_eq!(agg.groups(), 0);
}
#[test]
fn global_last_retraction_emits_zero_count_and_null_sum_without_an_initial_row() {
    let dir = Directory::new();
    let p = plan(
        &dir.0.join("rows"),
        "SELECT COUNT(*),SUM(v),AVG(v),MIN(v),MAX(v) FROM t",
    );
    let mut agg = RetractAggregate::open(
        AggregateSpec::from_plan(&p).unwrap(),
        &SessionConfig::default(),
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    assert!(agg.next(&Control(false)).unwrap().is_none());
    assert_eq!(agg.groups(), 0);
    let mut out = BTreeMap::new();
    let r = row(Some(1), Some(9), None, None, None);
    for op in [RowOp::Insert, RowOp::Delete] {
        agg.push(Change { op, row: r.clone() }, &Control(false))
            .unwrap();
        let changes = drain(&mut agg, &mut out);
        if op == RowOp::Delete {
            assert_eq!(
                changes.iter().map(|c| c.op).collect::<Vec<_>>(),
                [RowOp::UpdateBefore, RowOp::UpdateAfter]
            );
            assert_eq!(
                changes[1].row,
                vec![
                    Value::Int(0),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null
                ]
            );
        }
    }
    assert_eq!(agg.rows(), 0);
    assert_eq!(agg.groups(), 1);
    let saved = agg.snapshot(&dir.0, 1, &Control(false)).unwrap();
    assert!(
        RetractAggregate::open(
            AggregateSpec::from_plan(&p).unwrap(),
            &SessionConfig::default(),
            Some(&dir.0),
            Some(&saved),
            &Control(false)
        )
        .unwrap()
        .idle()
    );
}
#[test]
fn having_visibility_uses_insert_update_pairs_and_delete() {
    let dir = Directory::new();
    let p = plan(
        &dir.0.join("rows"),
        "SELECT g,COUNT(*) FROM t GROUP BY g HAVING COUNT(*)>1",
    );
    let mut agg = RetractAggregate::open(
        AggregateSpec::from_plan(&p).unwrap(),
        &SessionConfig::default(),
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    let r = row(Some(1), Some(9), None, None, None);
    for (op, want) in [
        (RowOp::Insert, vec![]),
        (RowOp::Insert, vec![RowOp::Insert]),
        (RowOp::Insert, vec![RowOp::UpdateBefore, RowOp::UpdateAfter]),
        (RowOp::Delete, vec![RowOp::UpdateBefore, RowOp::UpdateAfter]),
        (RowOp::Delete, vec![RowOp::Delete]),
    ] {
        agg.push(Change { op, row: r.clone() }, &Control(false))
            .unwrap();
        assert_eq!(
            drain(&mut agg, &mut out)
                .iter()
                .map(|c| c.op)
                .collect::<Vec<_>>(),
            want
        );
    }
}
#[test]
fn absent_full_row_retraction_and_mid_scan_cancellation_require_the_prior_cut() {
    let dir = Directory::new();
    let p = plan(
        &dir.0.join("rows"),
        "SELECT g,COUNT(DISTINCT v),MIN(v) FROM t GROUP BY g",
    );
    let spec = AggregateSpec::from_plan(&p).unwrap();
    let config = SessionConfig::default();
    let mut agg =
        RetractAggregate::open(spec.clone(), &config, Some(&dir.0), None, &Control(false)).unwrap();
    let mut out = BTreeMap::new();
    for n in 0..160 {
        agg.push(
            Change {
                op: RowOp::Insert,
                row: row(Some(1), Some(n), None, Some("valid"), None),
            },
            &Control(false),
        )
        .unwrap();
        drain(&mut agg, &mut out);
    }
    let saved = agg.snapshot(&dir.0, 1, &Control(false)).unwrap();
    assert_eq!(
        agg.push(
            Change {
                op: RowOp::Delete,
                row: row(Some(1), Some(1), None, Some("absent"), None)
            },
            &Control(false)
        )
        .unwrap_err()
        .code,
        ErrorCode::Validation
    );
    assert!(agg.snapshot(&dir.0, 2, &Control(false)).is_err());
    drop(agg);
    let mut agg = RetractAggregate::open(
        spec.clone(),
        &config,
        Some(&dir.0),
        Some(&saved),
        &Control(false),
    )
    .unwrap();
    agg.push(
        Change {
            op: RowOp::Insert,
            row: row(Some(1), Some(200), None, None, None),
        },
        &Control(false),
    )
    .unwrap();
    assert!(agg.next(&Control(false)).unwrap().is_none());
    assert!(!agg.idle());
    assert_eq!(
        agg.next(&Control(true)).unwrap_err().code,
        ErrorCode::Cancelled
    );
    assert!(agg.snapshot(&dir.0, 2, &Control(false)).is_err());
    drop(agg);
    let restored =
        RetractAggregate::open(spec, &config, Some(&dir.0), Some(&saved), &Control(false)).unwrap();
    assert_eq!(restored.rows(), 160);
}
#[test]
fn outer_join_null_extension_changes_feed_a_retractable_grouped_aggregate() {
    let dir = Directory::new();
    let path = dir.0.join("rows");
    let sql = format!(
        "CREATE TABLE x(ak BIGINT,av BIGINT,bk BIGINT,bv BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT ak,COUNT(*),COUNT(bv),SUM(bv),MIN(bv),MAX(bv) FROM x GROUP BY ak",
        path.display()
    );
    let mut session = Session::default();
    let mut p = None;
    for stmt in FlinkSqlFrontend.parse(&sql).unwrap() {
        if let Prepared::Plan(v) = session.prepare(stmt).unwrap() {
            p = Some(v);
        }
    }
    let p = p.unwrap();
    let spec = AggregateSpec::from_plan(&p).unwrap();
    let config = SessionConfig::default();
    let mut agg =
        RetractAggregate::open(spec.clone(), &config, Some(&dir.0), None, &Control(false)).unwrap();
    let schema = |prefix: &str| {
        ["k", "v"]
            .iter()
            .map(|n| Field {
                name: format!("{prefix}.{n}"),
                data_type: LogicalType::Int64,
                nullable: true,
                computed: None,
            })
            .collect()
    };
    let js = JoinSpec {
        left: schema("a"),
        right: schema("b"),
        kind: JoinKind::Full,
        condition: Some(Expr::Binary {
            left: Box::new(Expr::InputRef(0)),
            op: BinaryOp::Eq,
            right: Box::new(Expr::InputRef(2)),
        }),
    };
    let mut join =
        RetractJoin::open(js.clone(), &config, Some(&dir.0), None, &Control(false)).unwrap();
    let mut out = BTreeMap::new();
    for (i, (side, op, v)) in [
        (JoinSide::Left, RowOp::Insert, 5),
        (JoinSide::Right, RowOp::Insert, 6),
        (JoinSide::Right, RowOp::Insert, 6),
        (JoinSide::Right, RowOp::Delete, 6),
        (JoinSide::Right, RowOp::Delete, 6),
        (JoinSide::Left, RowOp::Delete, 5),
    ]
    .into_iter()
    .enumerate()
    {
        join.push(
            side,
            Change {
                op,
                row: vec![Value::Int(1), Value::Int(v)],
            },
            &Control(false),
        )
        .unwrap();
        while !join.idle() {
            if let Some(c) = join.next(&Control(false)).unwrap() {
                agg.push(c, &Control(false)).unwrap();
                drain(&mut agg, &mut out);
            }
        }
        let j = join.snapshot(&dir.0, i as u64, &Control(false)).unwrap();
        let a = agg
            .snapshot(&dir.0, (i + 100) as u64, &Control(false))
            .unwrap();
        drop(join);
        drop(agg);
        join = RetractJoin::open(js.clone(), &config, Some(&dir.0), Some(&j), &Control(false))
            .unwrap();
        agg = RetractAggregate::open(
            spec.clone(),
            &config,
            Some(&dir.0),
            Some(&a),
            &Control(false),
        )
        .unwrap();
        let expected = match i {
            0 | 4 => vec![
                Value::Int(1),
                Value::Int(1),
                Value::Int(0),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
            1 | 3 => vec![
                Value::Int(1),
                Value::Int(1),
                Value::Int(1),
                Value::Int(6),
                Value::Int(6),
                Value::Int(6),
            ],
            2 => vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(2),
                Value::Int(12),
                Value::Int(6),
                Value::Int(6),
            ],
            _ => vec![],
        };
        if expected.is_empty() {
            assert!(out.is_empty());
        } else {
            assert_eq!(out, BTreeMap::from([(key(&expected), 1)]));
        }
    }
}

#[test]
fn checksum_correct_state_tampering_cannot_change_members_rows_or_cached_output() {
    use sha2::{Digest, Sha256};
    let dir = Directory::new();
    let p = plan(
        &dir.0.join("rows"),
        "SELECT g,COUNT(*),MIN(v) FROM t GROUP BY g",
    );
    let spec = AggregateSpec::from_plan(&p).unwrap();
    let config = SessionConfig::default();
    let mut agg =
        RetractAggregate::open(spec.clone(), &config, Some(&dir.0), None, &Control(false)).unwrap();
    let mut out = BTreeMap::new();
    agg.push(
        Change {
            op: RowOp::Insert,
            row: row(Some(1), Some(3), None, None, None),
        },
        &Control(false),
    )
    .unwrap();
    drain(&mut agg, &mut out);
    let saved = agg.snapshot(&dir.0, 1, &Control(false)).unwrap();
    for field in ["version", "rows", "groups", "processed", "emitted", "spec"] {
        let mut bad = saved.clone();
        match field {
            "version" => bad.version = 3,
            "rows" => bad.rows += 1,
            "groups" => bad.groups += 1,
            "processed" => bad.processed = 0,
            "emitted" => bad.emitted = 0,
            "spec" => bad.spec_sha256 = "0".repeat(64),
            _ => unreachable!(),
        };
        assert!(
            RetractAggregate::open(
                spec.clone(),
                &config,
                Some(&dir.0),
                Some(&bad),
                &Control(false)
            )
            .is_err(),
            "{field}"
        );
    }
    let original = std::fs::read_to_string(&saved.state.path).unwrap();
    for mutation in [
        "member_count",
        "row_count",
        "row_payload",
        "cached_output",
        "missing_member",
        "group_count",
    ] {
        let mut entries = original
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        let namespace = if mutation.starts_with("member") || mutation == "missing_member" {
            b'V'
        } else if mutation.starts_with("row") {
            b'R'
        } else {
            b'G'
        };
        let index = entries
            .iter()
            .position(|e| {
                serde_json::from_value::<Vec<u8>>(e["key"].clone()).unwrap()[0] == namespace
            })
            .unwrap();
        if mutation == "missing_member" {
            entries.remove(index);
        } else {
            let mut record: serde_json::Value = serde_json::from_slice(
                &serde_json::from_value::<Vec<u8>>(entries[index]["value"].clone()).unwrap(),
            )
            .unwrap();
            match mutation {
                "member_count" | "row_count" => record["count"] = 2.into(),
                "row_payload" => record["row"][1] = serde_json::json!({"String":"invalid"}),
                "cached_output" => record["previous"][1] = serde_json::json!({"Int":9}),
                "group_count" => record["rows"] = 2.into(),
                _ => unreachable!(),
            }
            entries[index]["value"] =
                serde_json::to_value(serde_json::to_vec(&record).unwrap()).unwrap();
        }
        let bytes = entries
            .iter()
            .map(|e| serde_json::to_string(e).unwrap() + "\n")
            .collect::<String>()
            .into_bytes();
        let path = dir.0.join(format!("tampered-{mutation}.jsonl"));
        std::fs::write(&path, &bytes).unwrap();
        let mut bad = saved.clone();
        bad.state.path = path.to_string_lossy().into();
        bad.state.bytes = bytes.len() as u64;
        bad.state.sha256 = format!("{:x}", Sha256::digest(&bytes));
        bad.state.entries = entries.len() as u64;
        bad.state.logical_bytes = entries
            .iter()
            .map(|e| {
                serde_json::from_value::<Vec<u8>>(e["key"].clone())
                    .unwrap()
                    .len()
                    + serde_json::from_value::<Vec<u8>>(e["value"].clone())
                        .unwrap()
                        .len()
            })
            .sum::<usize>() as u64;
        let error = RetractAggregate::open(
            spec.clone(),
            &config,
            Some(&dir.0),
            Some(&bad),
            &Control(false),
        )
        .err()
        .expect(mutation);
        assert_eq!(error.code, ErrorCode::Validation, "{mutation}: {error}");
    }
}
#[test]
fn disk_group_state_exceeds_memory_budget_and_memory_failure_cannot_be_snapshotted() {
    let dir = Directory::new();
    let p = plan(&dir.0.join("rows"), "SELECT g,COUNT(*) FROM t GROUP BY g");
    let spec = AggregateSpec::from_plan(&p).unwrap();
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let mut config = SessionConfig {
            memory_limit_bytes: 786432,
            ..Default::default()
        };
        config.state.cache_bytes = 65536;
        config.state.backend = backend;
        let mut agg =
            RetractAggregate::open(spec.clone(), &config, Some(&dir.0), None, &Control(false))
                .unwrap();
        let mut failed = false;
        for n in 0..1600 {
            let result = agg.push(
                Change {
                    op: RowOp::Insert,
                    row: row(Some(n), Some(n), None, None, None),
                },
                &Control(false),
            );
            if let Err(error) = result {
                assert_eq!(backend, StateBackend::Memory);
                assert_eq!(error.code, ErrorCode::ResourceExhausted);
                assert!(agg.snapshot(&dir.0, 1, &Control(false)).is_err());
                failed = true;
                break;
            }
            while !agg.idle() {
                agg.next(&Control(false)).unwrap();
            }
        }
        if backend == StateBackend::Memory {
            assert!(failed);
        } else {
            assert!(!failed);
            assert_eq!(agg.rows(), 1600);
            assert!(agg.stats().unwrap().logical_bytes > config.memory_limit_bytes as u64 / 3);
            let saved = agg.snapshot(&dir.0, 2, &Control(false)).unwrap();
            drop(agg);
            assert_eq!(
                RetractAggregate::open(
                    spec.clone(),
                    &config,
                    Some(&dir.0),
                    Some(&saved),
                    &Control(false)
                )
                .unwrap()
                .groups(),
                1600
            );
        }
    }
}
#[test]
fn integer_sum_wraps_and_decimal_average_rounds_at_the_declared_scale() {
    let dir = Directory::new();
    let p = plan(&dir.0.join("rows"), "SELECT SUM(v),AVG(v),AVG(d) FROM t");
    let mut agg = RetractAggregate::open(
        AggregateSpec::from_plan(&p).unwrap(),
        &SessionConfig::default(),
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    let a = row(Some(1), Some(i64::MAX), Some(-50), None, None);
    let b = row(Some(1), Some(1), Some(0), None, None);
    let c = row(Some(1), Some(0), Some(0), None, None);
    for r in [a.clone(), b.clone(), c.clone()] {
        agg.push(
            Change {
                op: RowOp::Insert,
                row: r,
            },
            &Control(false),
        )
        .unwrap();
        drain(&mut agg, &mut out);
    }
    let expected = vec![
        Value::Int(i64::MIN),
        Value::Int(i64::MIN / 3),
        Value::Decimal(-166667, 6),
    ];
    assert_eq!(out, BTreeMap::from([(key(&expected), 1)]));
    agg.push(
        Change {
            op: RowOp::Delete,
            row: b,
        },
        &Control(false),
    )
    .unwrap();
    drain(&mut agg, &mut out);
    let expected = vec![
        Value::Int(i64::MAX),
        Value::Int(i64::MAX / 2),
        Value::Decimal(-250000, 6),
    ];
    assert_eq!(out, BTreeMap::from([(key(&expected), 1)]));
}

#[test]
fn new_decimal_avg_lowering_rounds_while_frozen_unlowered_plans_keep_their_meaning() {
    let dir = Directory::new();
    let path = dir.0.join("input.json");
    let new = plan(&path, "SELECT AVG(d) AS mean FROM t");
    let rows = vec![
        row(None, None, Some(-50), None, None),
        row(None, None, Some(0), None, None),
        row(None, None, Some(0), None, None),
    ];
    write(&path, &rows);
    let result = LocalRuntime
        .execute(
            &new,
            &SessionConfig::default(),
            &Control(false),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Decimal(-166667, 6)]]);
    let mut legacy = new.clone();
    legacy.projection[0].expr = Expr::Call {
        name: "AVG".into(),
        args: vec![Expr::InputRef(2)],
        distinct: false,
    };
    let encoded =
        serde_json::to_vec(&lume_engine::plan_wire::Plan::encode(&legacy).unwrap()).unwrap();
    let restored: lume_engine::plan_wire::Plan = serde_json::from_slice(&encoded).unwrap();
    let legacy = restored.decode().unwrap();
    let result = LocalRuntime
        .execute(
            &legacy,
            &SessionConfig::default(),
            &Control(false),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Decimal(-166666, 6)]]);
    let mut agg = RetractAggregate::open(
        AggregateSpec::from_plan(&legacy).unwrap(),
        &SessionConfig::default(),
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    for row in rows {
        agg.push(
            Change {
                op: RowOp::Insert,
                row,
            },
            &Control(false),
        )
        .unwrap();
        drain(&mut agg, &mut out);
    }
    assert_eq!(
        out,
        BTreeMap::from([(key(&[Value::Decimal(-166667, 6)]), 1)])
    );
}
