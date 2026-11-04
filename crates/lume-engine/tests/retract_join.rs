use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime,
    retract_join::{JoinSpec, RetractJoin, RetractJoinSnapshot},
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
            "lume-retract-join-{}-{}",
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
fn schema(prefix: &str) -> Schema {
    ["k", "n"]
        .iter()
        .map(|name| Field {
            name: format!("{prefix}.{name}"),
            data_type: LogicalType::Int64,
            nullable: true,
            computed: None,
        })
        .collect()
}
fn cmp(a: usize, op: BinaryOp, b: usize) -> Expr {
    Expr::Binary {
        left: Box::new(Expr::InputRef(a)),
        op,
        right: Box::new(Expr::InputRef(b)),
    }
}
fn spec(kind: JoinKind, residual: bool) -> JoinSpec {
    let eq = cmp(0, BinaryOp::Eq, 2);
    JoinSpec {
        left: schema("a"),
        right: schema("b"),
        kind,
        condition: if kind == JoinKind::Cross {
            None
        } else if residual {
            Some(Expr::Binary {
                left: Box::new(eq),
                op: BinaryOp::And,
                right: Box::new(cmp(1, BinaryOp::Lt, 3)),
            })
        } else {
            Some(eq)
        },
    }
}
fn row(k: Option<i64>, n: Option<i64>) -> Vec<Value> {
    vec![
        k.map_or(Value::Null, Value::Int),
        n.map_or(Value::Null, Value::Int),
    ]
}
fn change(op: RowOp, k: Option<i64>, n: Option<i64>) -> Change {
    Change { op, row: row(k, n) }
}
fn key(row: &[Value]) -> Vec<String> {
    row.iter().map(Value::key).collect()
}
fn apply(out: &mut BTreeMap<Vec<String>, i64>, c: &Change) {
    let k = key(&c.row);
    let next = out.get(&k).copied().unwrap_or(0)
        + if matches!(c.op, RowOp::Insert | RowOp::UpdateAfter) {
            1
        } else {
            -1
        };
    assert!(
        next >= 0,
        "retraction without an existing output row: {:?}",
        c
    );
    if next == 0 {
        out.remove(&k);
    } else {
        out.insert(k, next);
    }
}
fn drain(join: &mut RetractJoin, out: &mut BTreeMap<Vec<String>, i64>) -> Vec<Change> {
    let mut changes = vec![];
    for _ in 0..1000000 {
        if let Some(c) = join.next(&Control(false)).unwrap() {
            apply(out, &c);
            changes.push(c);
        }
        if join.idle() {
            assert_eq!(join.live_output(), out.values().sum::<i64>() as u64);
            return changes;
        }
    }
    panic!("Join did not drain")
}
fn relation(rows: &[Vec<Value>]) -> String {
    if rows.is_empty() {
        return "(SELECT CAST(NULL AS BIGINT) AS k,CAST(NULL AS BIGINT) AS n WHERE FALSE)".into();
    }
    let values = rows
        .iter()
        .map(|r| {
            format!(
                "({})",
                r.iter()
                    .map(|v| format!(
                        "CAST({} AS BIGINT)",
                        match v {
                            Value::Int(n) => n.to_string(),
                            Value::Null => "NULL".into(),
                            _ => unreachable!(),
                        }
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("(VALUES {values})")
}
fn batch(
    kind: JoinKind,
    residual: bool,
    inputs: &[Vec<Vec<Value>>; 2],
) -> BTreeMap<Vec<String>, i64> {
    let join = match kind {
        JoinKind::Inner => "INNER JOIN",
        JoinKind::Left => "LEFT JOIN",
        JoinKind::Right => "RIGHT JOIN",
        JoinKind::Full => "FULL JOIN",
        JoinKind::Cross => "CROSS JOIN",
    };
    let on = if kind == JoinKind::Cross {
        ""
    } else if residual {
        " ON a.k=b.k AND a.n<b.n"
    } else {
        " ON a.k=b.k"
    };
    let sql = format!(
        "SELECT a.k,a.n,b.k,b.n FROM {} a(k,n) {join} {} b(k,n){on}",
        relation(&inputs[0]),
        relation(&inputs[1])
    );
    let mut session = Session::default();
    session.config.mode = ExecutionMode::Batch;
    let statement = FlinkSqlFrontend.parse(&sql).unwrap().remove(0);
    let Prepared::Plan(plan) = session.prepare(statement).unwrap() else {
        panic!("not a query")
    };
    let result = LocalRuntime
        .execute(&plan, &session.config, &Control(false), &mut NoopObserver)
        .unwrap();
    let mut expected = BTreeMap::new();
    for r in result.rows {
        *expected.entry(key(&r)).or_default() += 1;
    }
    expected
}
fn mutate(inputs: &mut [Vec<Vec<Value>>; 2], side: JoinSide, c: &Change) {
    let rows = &mut inputs[side.index()];
    if matches!(c.op, RowOp::Insert | RowOp::UpdateAfter) {
        rows.push(c.row.clone());
    } else {
        let i = rows.iter().position(|r| r == &c.row).unwrap();
        rows.remove(i);
    }
}
fn events() -> Vec<(JoinSide, Change)> {
    use JoinSide::*;
    use RowOp::*;
    vec![
        (Left, change(Insert, Some(1), Some(2))),
        (Right, change(Insert, Some(1), Some(3))),
        (Right, change(Insert, Some(1), Some(3))),
        (Left, change(Insert, Some(1), Some(2))),
        (Left, change(Insert, None, Some(9))),
        (Right, change(Insert, None, Some(10))),
        (Left, change(Insert, Some(2), None)),
        (Right, change(Insert, Some(2), Some(5))),
        (Right, change(Delete, Some(1), Some(3))),
        (Right, change(UpdateBefore, Some(1), Some(3))),
        (Right, change(UpdateAfter, Some(3), Some(4))),
        (Left, change(Delete, Some(1), Some(2))),
        (Left, change(UpdateBefore, Some(1), Some(2))),
        (Left, change(UpdateAfter, Some(3), Some(3))),
        (Right, change(Delete, None, Some(10))),
        (Left, change(Delete, None, Some(9))),
        (Right, change(Delete, Some(2), Some(5))),
        (Left, change(Delete, Some(2), None)),
        (Left, change(Delete, Some(3), Some(3))),
        (Right, change(Delete, Some(3), Some(4))),
    ]
}
#[test]
fn every_inner_outer_and_cross_prefix_matches_batch_with_duplicates_nulls_and_updates() {
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
        JoinKind::Cross,
    ] {
        for residual in [false, true] {
            if kind == JoinKind::Cross && residual {
                continue;
            }
            let mut join = RetractJoin::open(
                spec(kind, residual),
                &SessionConfig::default(),
                None,
                None,
                &Control(false),
            )
            .unwrap();
            let mut inputs = [vec![], vec![]];
            let mut out = BTreeMap::new();
            for (side, c) in events() {
                mutate(&mut inputs, side, &c);
                join.push(side, c, &Control(false)).unwrap();
                drain(&mut join, &mut out);
                assert_eq!(
                    out,
                    batch(kind, residual, &inputs),
                    "{kind:?} residual={residual}"
                );
            }
            assert_eq!(join.counts(), [0, 0]);
            assert_eq!(join.live_output(), 0);
        }
    }
}
#[test]
fn outer_null_rows_change_only_at_first_and_last_match() {
    let mut join = RetractJoin::open(
        spec(JoinKind::Full, false),
        &SessionConfig::default(),
        None,
        None,
        &Control(false),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    let mut run = |side, c| {
        join.push(side, c, &Control(false)).unwrap();
        drain(&mut join, &mut out)
            .iter()
            .map(|c| c.op)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        run(JoinSide::Left, change(RowOp::Insert, Some(1), Some(5))),
        [RowOp::Insert]
    );
    assert_eq!(
        run(JoinSide::Right, change(RowOp::Insert, Some(1), Some(6))),
        [RowOp::Delete, RowOp::Insert]
    );
    assert_eq!(
        run(JoinSide::Right, change(RowOp::Insert, Some(1), Some(6))),
        [RowOp::Insert]
    );
    assert_eq!(
        run(JoinSide::Right, change(RowOp::Delete, Some(1), Some(6))),
        [RowOp::Delete]
    );
    assert_eq!(
        run(JoinSide::Right, change(RowOp::Delete, Some(1), Some(6))),
        [RowOp::Delete, RowOp::Insert]
    );
    assert_eq!(
        run(JoinSide::Left, change(RowOp::Delete, Some(1), Some(5))),
        [RowOp::Delete]
    );
}
#[test]
fn memory_disk_snapshots_resume_each_transition_and_cross_backend() {
    let dir = Directory::new();
    for start in [StateBackend::Memory, StateBackend::Disk] {
        let mut config = SessionConfig::default();
        config.state.backend = start;
        let mut join = RetractJoin::open(
            spec(JoinKind::Full, true),
            &config,
            Some(&dir.0),
            None,
            &Control(false),
        )
        .unwrap();
        let mut out = BTreeMap::new();
        let mut inputs = [vec![], vec![]];
        for (id, (side, c)) in events().into_iter().enumerate() {
            mutate(&mut inputs, side, &c);
            join.push(side, c, &Control(false)).unwrap();
            assert!(join.snapshot(&dir.0, id as u64, &Control(false)).is_err());
            drain(&mut join, &mut out);
            let snap = join.snapshot(&dir.0, id as u64, &Control(false)).unwrap();
            let json = serde_json::to_vec(&snap).unwrap();
            let snap: RetractJoinSnapshot = serde_json::from_slice(&json).unwrap();
            config.state.backend = if config.state.backend == StateBackend::Disk {
                StateBackend::Memory
            } else {
                StateBackend::Disk
            };
            drop(join);
            join = RetractJoin::open(
                spec(JoinKind::Full, true),
                &config,
                Some(&dir.0),
                Some(&snap),
                &Control(false),
            )
            .unwrap();
            assert_eq!(out, batch(JoinKind::Full, true, &inputs));
            assert_eq!(join.emitted(), snap.emitted);
        }
    }
}
#[test]
fn deterministic_update_sequences_keep_association_multiplicity() {
    let dir = Directory::new();
    let mut config = SessionConfig::default();
    config.state.backend = StateBackend::Disk;
    let mut join = RetractJoin::open(
        spec(JoinKind::Full, true),
        &config,
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    let mut seed = 73491u64;
    let mut inputs: [Vec<Vec<Value>>; 2] = [vec![], vec![]];
    let mut out = BTreeMap::new();
    for i in 0..240 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let side = if seed & 32 == 0 {
            JoinSide::Left
        } else {
            JoinSide::Right
        };
        let rows = &inputs[side.index()];
        let c = if rows.len() > 12 || !rows.is_empty() && seed.is_multiple_of(3) {
            Change {
                op: RowOp::Delete,
                row: rows[seed as usize % rows.len()].clone(),
            }
        } else {
            change(
                RowOp::Insert,
                if seed.is_multiple_of(7) {
                    None
                } else {
                    Some((seed % 4) as i64)
                },
                Some((seed % 9) as i64),
            )
        };
        mutate(&mut inputs, side, &c);
        join.push(side, c, &Control(false)).unwrap();
        drain(&mut join, &mut out);
        assert_eq!(out, batch(JoinKind::Full, true, &inputs), "prefix {i}");
        if i % 23 == 0 {
            let snap = join.snapshot(&dir.0, i, &Control(false)).unwrap();
            drop(join);
            join = RetractJoin::open(
                spec(JoinKind::Full, true),
                &config,
                Some(&dir.0),
                Some(&snap),
                &Control(false),
            )
            .unwrap();
        }
    }
}
#[test]
fn cancellation_and_invalid_retraction_poison_only_the_current_attempt() {
    let dir = Directory::new();
    let config = SessionConfig::default();
    let mut join = RetractJoin::open(
        spec(JoinKind::Full, false),
        &config,
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    join.push(
        JoinSide::Left,
        change(RowOp::Insert, Some(1), Some(1)),
        &Control(false),
    )
    .unwrap();
    drain(&mut join, &mut out);
    let saved = join.snapshot(&dir.0, 1, &Control(false)).unwrap();
    assert_eq!(
        join.push(
            JoinSide::Left,
            change(RowOp::Delete, Some(3), Some(3)),
            &Control(false)
        )
        .unwrap_err()
        .code,
        ErrorCode::Validation
    );
    assert!(!join.idle());
    assert!(join.snapshot(&dir.0, 2, &Control(false)).is_err());
    drop(join);
    let mut join = RetractJoin::open(
        spec(JoinKind::Full, false),
        &config,
        Some(&dir.0),
        Some(&saved),
        &Control(false),
    )
    .unwrap();
    join.push(
        JoinSide::Right,
        change(RowOp::Insert, Some(1), Some(2)),
        &Control(false),
    )
    .unwrap();
    assert_eq!(
        join.next(&Control(true)).unwrap_err().code,
        ErrorCode::Cancelled
    );
    assert!(join.snapshot(&dir.0, 2, &Control(false)).is_err());
    let resumed = RetractJoin::open(
        spec(JoinKind::Full, false),
        &config,
        Some(&dir.0),
        Some(&saved),
        &Control(false),
    )
    .unwrap();
    assert_eq!(resumed.counts(), [1, 0]);
}
#[test]
fn snapshot_binds_predicate_join_kind_schema_and_cached_associations() {
    use sha2::{Digest, Sha256};
    let dir = Directory::new();
    let config = SessionConfig::default();
    let mut join = RetractJoin::open(
        spec(JoinKind::Full, false),
        &config,
        Some(&dir.0),
        None,
        &Control(false),
    )
    .unwrap();
    let mut out = BTreeMap::new();
    for side in [JoinSide::Left, JoinSide::Right] {
        join.push(
            side,
            change(RowOp::Insert, Some(1), Some(1)),
            &Control(false),
        )
        .unwrap();
        drain(&mut join, &mut out);
    }
    let saved = join.snapshot(&dir.0, 1, &Control(false)).unwrap();
    let mut changed_schema = spec(JoinKind::Full, false);
    changed_schema.left[0].nullable = false;
    for other in [
        spec(JoinKind::Inner, false),
        spec(JoinKind::Full, true),
        changed_schema,
    ] {
        assert!(
            RetractJoin::open(other, &config, Some(&dir.0), Some(&saved), &Control(false)).is_err()
        );
    }
    for field in ["version", "count", "sequence", "live", "emitted"] {
        let mut bad = saved.clone();
        match field {
            "version" => bad.version = 2,
            "count" => bad.counts[0] += 1,
            "sequence" => bad.sequences[0] = 0,
            "live" => bad.live_output += 1,
            "emitted" => bad.emitted = 0,
            _ => unreachable!(),
        }
        assert!(
            RetractJoin::open(
                spec(JoinKind::Full, false),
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
    for mutation in ["matches", "payload", "owner", "ordinal"] {
        let mut entries = original
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        let mut record: serde_json::Value = serde_json::from_slice(
            &serde_json::from_value::<Vec<u8>>(entries[0]["value"].clone()).unwrap(),
        )
        .unwrap();
        let mut k: Vec<u8> = serde_json::from_value(entries[0]["key"].clone()).unwrap();
        match mutation {
            "matches" => record["matches"] = 0.into(),
            "payload" => record["row"][1] = serde_json::json!({"String":"invalid"}),
            "owner" => k[0] = b'X',
            "ordinal" => *k.last_mut().unwrap() = 99,
            _ => unreachable!(),
        }
        entries[0]["key"] = serde_json::to_value(k).unwrap();
        entries[0]["value"] = serde_json::to_value(serde_json::to_vec(&record).unwrap()).unwrap();
        let bytes = entries
            .iter()
            .map(|entry| serde_json::to_string(entry).unwrap() + "\n")
            .collect::<String>()
            .into_bytes();
        let path = dir.0.join(format!("tampered-{mutation}.jsonl"));
        std::fs::write(&path, &bytes).unwrap();
        let mut bad = saved.clone();
        bad.state.path = path.to_string_lossy().into();
        bad.state.bytes = bytes.len() as u64;
        bad.state.sha256 = format!("{:x}", Sha256::digest(&bytes));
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
        let error = RetractJoin::open(
            spec(JoinKind::Full, false),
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
fn association_transitions_are_checked_and_null_extension_is_side_specific() {
    assert_eq!(
        JoinAssociation::change(0, true, true).unwrap(),
        JoinAssociation {
            matches: 1,
            null_delta: -1
        }
    );
    assert_eq!(
        JoinAssociation::change(1, false, true).unwrap(),
        JoinAssociation {
            matches: 0,
            null_delta: 1
        }
    );
    assert_eq!(
        JoinAssociation::change(2, false, true).unwrap().null_delta,
        0
    );
    assert_eq!(
        JoinAssociation::change(0, true, false).unwrap().null_delta,
        0
    );
    assert!(JoinAssociation::change(0, false, true).is_err());
    assert!(JoinAssociation::change(u64::MAX, true, false).is_err());
    assert!(JoinKind::Left.preserves(JoinSide::Left));
    assert!(!JoinKind::Left.preserves(JoinSide::Right));
}

#[test]
fn outer_join_retractions_propagate_through_a_second_stateful_join() {
    let config = SessionConfig::default();
    let mut first = RetractJoin::open(
        spec(JoinKind::Full, false),
        &config,
        None,
        None,
        &Control(false),
    )
    .unwrap();
    let second_spec = JoinSpec {
        left: [schema("a"), schema("b")].concat(),
        right: schema("c"),
        kind: JoinKind::Full,
        condition: Some(cmp(2, BinaryOp::Eq, 4)),
    };
    let mut second = RetractJoin::open(second_spec, &config, None, None, &Control(false)).unwrap();
    let mut middle = BTreeMap::new();
    let mut result = BTreeMap::new();
    second
        .push(
            JoinSide::Right,
            change(RowOp::Insert, Some(1), Some(8)),
            &Control(false),
        )
        .unwrap();
    drain(&mut second, &mut result);
    for (side, c) in [
        (JoinSide::Left, change(RowOp::Insert, Some(1), Some(5))),
        (JoinSide::Right, change(RowOp::Insert, Some(1), Some(6))),
        (JoinSide::Right, change(RowOp::Delete, Some(1), Some(6))),
        (JoinSide::Left, change(RowOp::Delete, Some(1), Some(5))),
    ] {
        first.push(side, c, &Control(false)).unwrap();
        for c in drain(&mut first, &mut middle) {
            second.push(JoinSide::Left, c, &Control(false)).unwrap();
            drain(&mut second, &mut result);
        }
    }
    assert!(middle.is_empty());
    assert_eq!(
        result,
        BTreeMap::from([(
            vec![Value::Null.key(); 4]
                .into_iter()
                .chain(key(&row(Some(1), Some(8))))
                .collect(),
            1
        )])
    );
    assert_eq!(second.counts(), [0, 1]);
}

#[test]
fn disk_join_exceeds_the_state_budget_while_memory_fails_without_a_cut() {
    let dir = Directory::new();
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let mut config = SessionConfig {
            memory_limit_bytes: 786432,
            ..Default::default()
        };
        config.state.cache_bytes = 65536;
        config.state.backend = backend;
        let mut join = RetractJoin::open(
            spec(JoinKind::Inner, false),
            &config,
            Some(&dir.0),
            None,
            &Control(false),
        )
        .unwrap();
        let mut failed = false;
        for n in 0..5000 {
            let pushed = join.push(
                JoinSide::Left,
                change(RowOp::Insert, Some(n), Some(n)),
                &Control(false),
            );
            if let Err(error) = pushed {
                assert_eq!(backend, StateBackend::Memory);
                assert_eq!(error.code, ErrorCode::ResourceExhausted);
                assert!(join.snapshot(&dir.0, 1, &Control(false)).is_err());
                failed = true;
                break;
            }
            while !join.idle() {
                assert!(join.next(&Control(false)).unwrap().is_none());
            }
        }
        if backend == StateBackend::Memory {
            assert!(failed);
        } else {
            assert!(!failed);
            assert_eq!(join.counts(), [5000, 0]);
            assert!(join.stats().unwrap().logical_bytes > config.memory_limit_bytes as u64 / 3);
            let snapshot = join.snapshot(&dir.0, 2, &Control(false)).unwrap();
            drop(join);
            assert_eq!(
                RetractJoin::open(
                    spec(JoinKind::Inner, false),
                    &config,
                    Some(&dir.0),
                    Some(&snapshot),
                    &Control(false)
                )
                .unwrap()
                .counts(),
                [5000, 0]
            );
        }
    }
}

#[test]
fn zero_signed_float_keys_match_and_deletion_uses_the_stored_representation() {
    let schema = vec![Field {
        name: "k".into(),
        data_type: LogicalType::Float64,
        nullable: false,
        computed: None,
    }];
    let spec = JoinSpec {
        left: schema.clone(),
        right: schema,
        kind: JoinKind::Full,
        condition: Some(cmp(0, BinaryOp::Eq, 1)),
    };
    let mut join =
        RetractJoin::open(spec, &SessionConfig::default(), None, None, &Control(false)).unwrap();
    let mut out = BTreeMap::new();
    for (side, op, n) in [
        (JoinSide::Left, RowOp::Insert, -0.0),
        (JoinSide::Right, RowOp::Insert, 0.0),
        (JoinSide::Left, RowOp::Delete, 0.0),
        (JoinSide::Right, RowOp::Delete, -0.0),
    ] {
        join.push(
            side,
            Change {
                op,
                row: vec![Value::Float(n)],
            },
            &Control(false),
        )
        .unwrap();
        drain(&mut join, &mut out);
    }
    assert!(out.is_empty());
    assert_eq!(
        join.push(
            JoinSide::Left,
            Change {
                op: RowOp::Insert,
                row: vec![Value::Float(f64::NAN)]
            },
            &Control(false)
        )
        .unwrap_err()
        .code,
        ErrorCode::Validation
    );
}
