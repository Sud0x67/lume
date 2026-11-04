use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_graph::ChangeFlow, keyed_merge::KeyedOutputMerge, keyed_owner::KeyedOwner,
    keyed_plan::KeyedStagePlan, keyed_router::KeyedRouter, keyed_stage::KeyedStageRuntime,
};
use lume_sql::FlinkSqlFrontend;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "lume-owners-{}-{}",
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
fn graph(query: &str) -> ChangeGraph {
    let mut session = Session::default();
    let mut result = None;
    for s in FlinkSqlFrontend.parse(&("CREATE TABLE a(k BIGINT,v BIGINT) WITH('connector'='datagen');CREATE TABLE b(k BIGINT,v BIGINT) WITH('connector'='datagen');".to_owned()+query)).unwrap(){if let Prepared::Plan(p)=session.prepare(s).unwrap(){result=Some(ChangeGraph::compile(&p,ChangelogMode::Retract).unwrap());}}
    let g = result.unwrap();
    assert_eq!(ChangeStages::compile(&g).unwrap().stages.len(), 1);
    g
}
fn cfg() -> SessionConfig {
    let mut c = SessionConfig {
        memory_limit_bytes: 96 * 1024 * 1024,
        ..Default::default()
    };
    c.state.backend = StateBackend::Disk;
    c
}
fn rows(owner: &mut KeyedOwner) -> BTreeMap<Vec<String>, u64> {
    let mut r = BTreeMap::new();
    owner
        .materialized_rows(
            &mut |row, n| {
                *r.entry(row.iter().map(Value::key).collect()).or_default() += n;
                Ok(())
            },
            &Control,
        )
        .unwrap();
    r
}
#[test]
fn independent_owners_reassemble_valid_state_and_resume_group_cursors_across_rescale() {
    for query in [
        "SELECT a.k,a.v,b.v FROM a FULL JOIN b ON a.k=b.k",
        "SELECT k,COUNT(*),SUM(v) FROM a GROUP BY k",
        "SELECT x.k,COUNT(*) FROM(SELECT k FROM a WHERE v>0 UNION ALL SELECT k FROM b)x GROUP BY x.k",
    ] {
        let dir = Dir::new();
        let g = graph(query);
        let c = cfg();
        let plan = KeyedStagePlan::new(&g, 0, KeyGroupLayout::new(8, 3).unwrap(), &c).unwrap();
        let mut router =
            KeyedRouter::open(plan.clone(), &dir.0.join("router"), None, &Control).unwrap();
        let mut owners = (0..plan.spec().layout.parallelism)
            .map(|i| {
                KeyedOwner::open(
                    plan.clone(),
                    i,
                    &dir.0.join(format!("owner-{i}")),
                    None,
                    &Control,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let mut merge = KeyedOutputMerge::new(plan.clone(), None).unwrap();
        let mut seq = vec![0; g.ports.len()];
        let mut expected = KeyedStageRuntime::open(
            &g,
            0,
            plan.spec().layout,
            &c,
            &dir.0.join("whole"),
            None,
            &Control,
        )
        .unwrap();
        let mut point = None;
        for (index, (port, op, k, v)) in [
            (0, RowOp::Insert, 1, 10),
            (1, RowOp::Insert, 1, 20),
            (0, RowOp::Insert, 2, 30),
            (1, RowOp::Insert, 4, 40),
            (0, RowOp::UpdateBefore, 1, 10),
            (0, RowOp::UpdateAfter, 7, 15),
            (1, RowOp::Delete, 1, 20),
        ]
        .into_iter()
        .filter(|(p, _, _, _)| *p < g.ports.len())
        .enumerate()
        {
            seq[port] += 1;
            let change = Change {
                op,
                row: vec![Value::Int(k), Value::Int(v)],
            };
            expected
                .push(port, seq[port], change.clone(), &Control)
                .unwrap();
            while !expected.idle() {
                expected.next(&Control).unwrap();
            }
            if let Some(r) = router.route(port, seq[port], change, &Control).unwrap() {
                let owner = router.plan().spec().layout.owner(r.group).unwrap();
                owners[owner as usize].push(r, &Control).unwrap();
                while !owners[owner as usize].idle() {
                    if let Some(out) = owners[owner as usize].next(&Control).unwrap() {
                        merge.accept(owner, &out).unwrap();
                    }
                }
            }
            let rs = router
                .snapshot(&dir.0.join(format!("r-{index}")), index as u64, &Control)
                .unwrap();
            let os = owners
                .iter_mut()
                .enumerate()
                .map(|(i, o)| {
                    o.snapshot(
                        &dir.0.join(format!("o-{index}-{i}")),
                        index as u64,
                        &Control,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            let image = merge.assemble(&rs, &os).unwrap();
            let mut validated = KeyedStageRuntime::open(
                &g,
                0,
                router.plan().spec().layout,
                &c,
                &dir.0.join(format!("validated-{index}")),
                Some(&image),
                &Control,
            )
            .unwrap();
            let mut want: BTreeMap<Vec<String>, u64> = BTreeMap::new();
            let mut got: BTreeMap<Vec<String>, u64> = BTreeMap::new();
            expected
                .materialized_rows(
                    &mut |r, n| {
                        *want
                            .entry(r.iter().map(Value::key).collect::<Vec<_>>())
                            .or_default() += n;
                        Ok(())
                    },
                    &Control,
                )
                .unwrap();
            validated
                .materialized_rows(
                    &mut |r, n| {
                        *got.entry(r.iter().map(Value::key).collect::<Vec<_>>())
                            .or_default() += n;
                        Ok(())
                    },
                    &Control,
                )
                .unwrap();
            assert_eq!(got, want);
            if index == 2 {
                let new =
                    KeyedStagePlan::new(&g, 0, KeyGroupLayout::new(8, 5).unwrap(), &c).unwrap();
                router =
                    KeyedRouter::open(new.clone(), &dir.0.join("r-new"), Some(&image), &Control)
                        .unwrap();
                owners = (0..new.spec().layout.parallelism)
                    .map(|i| {
                        KeyedOwner::open(
                            new.clone(),
                            i,
                            &dir.0.join(format!("o-new-{i}")),
                            Some(&image),
                            &Control,
                        )
                        .unwrap()
                    })
                    .collect();
                merge = KeyedOutputMerge::new(new, Some(&image)).unwrap();
                assert!(merge.received().iter().all(|f| f.count == 0));
                assert!(router.sent().iter().all(|f| f.count == 0));
            }
            point = Some(image);
        }
        let image = point.unwrap();
        let mut total: BTreeMap<Vec<String>, u64> = BTreeMap::new();
        for o in &mut owners {
            for (row, n) in rows(o) {
                *total.entry(row).or_default() += n;
            }
        }
        assert!(!total.is_empty());
        assert!(image.groups.iter().all(|g| g.state.version == 3));
    }
}
#[test]
fn missing_input_or_output_receipts_cannot_be_prepared_and_output_replay_is_atomic() {
    let dir = Dir::new();
    let g = graph("SELECT k,COUNT(*) FROM a GROUP BY k");
    let c = cfg();
    let plan = KeyedStagePlan::new(&g, 0, KeyGroupLayout::new(8, 3).unwrap(), &c).unwrap();
    let mut router = KeyedRouter::open(plan.clone(), &dir.0.join("r"), None, &Control).unwrap();
    let mut merge = KeyedOutputMerge::new(plan.clone(), None).unwrap();
    let mut owners = (0..3)
        .map(|i| {
            KeyedOwner::open(
                plan.clone(),
                i,
                &dir.0.join(format!("o-{i}")),
                None,
                &Control,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let record = router
        .route(
            0,
            1,
            Change {
                op: RowOp::Insert,
                row: vec![Value::Int(1), Value::Int(2)],
            },
            &Control,
        )
        .unwrap()
        .unwrap();
    let owner = plan.spec().layout.owner(record.group).unwrap();
    let rs = router
        .snapshot(&dir.0.join("router-cut"), 1, &Control)
        .unwrap();
    let mut os = owners
        .iter_mut()
        .enumerate()
        .map(|(i, o)| {
            o.snapshot(&dir.0.join(format!("initial-{i}")), 1, &Control)
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert!(merge.assemble(&rs, &os).is_err());
    owners[owner as usize].push(record, &Control).unwrap();
    let mut outputs = vec![];
    while !owners[owner as usize].idle() {
        if let Some(r) = owners[owner as usize].next(&Control).unwrap() {
            outputs.push(r);
        }
    }
    os[owner as usize] = owners[owner as usize]
        .snapshot(&dir.0.join("changed"), 2, &Control)
        .unwrap();
    assert!(merge.assemble(&rs, &os).is_err());
    for output in &outputs {
        merge.accept(owner, output).unwrap();
    }
    let before = merge.output_flow().clone();
    assert!(merge.accept(owner, &outputs[0]).is_err());
    assert_eq!(merge.output_flow(), &before);
    let point = merge.assemble(&rs, &os).unwrap();
    assert_eq!(point.output.count, 1);
    let mut corrupt = os.clone();
    corrupt[owner as usize].received.sha256[0] ^= 1;
    assert!(merge.assemble(&rs, &corrupt).is_err());
    let mut wrong = outputs[0].clone();
    wrong.sequence += 1;
    wrong.group_sequence += 1;
    wrong.group = (wrong.group + 1) % 8;
    let mut invalid = KeyedOutputMerge::new(plan, Some(&point)).unwrap();
    assert!(invalid.accept(owner, &wrong).is_err());
    assert_eq!(invalid.output_flow(), &point.output);
    assert_ne!(point.output, ChangeFlow::default());
}

#[test]
fn owner_restores_without_router_ledger_or_foreign_group_files() {
    let dir = Dir::new();
    let g = graph("SELECT k,COUNT(*) FROM a GROUP BY k");
    let c = cfg();
    let layout = KeyGroupLayout::new(8, 3).unwrap();
    let plan = KeyedStagePlan::new(&g, 0, layout, &c).unwrap();
    let mut all =
        KeyedStageRuntime::open(&g, 0, layout, &c, &dir.0.join("all"), None, &Control).unwrap();
    for n in 1..=32 {
        all.push(
            0,
            n,
            Change {
                op: RowOp::Insert,
                row: vec![Value::Int(n as i64), Value::Int(1)],
            },
            &Control,
        )
        .unwrap();
        while !all.idle() {
            all.next(&Control).unwrap();
        }
    }
    let image = all.snapshot(&dir.0.join("cut"), 1, &Control).unwrap();
    assert!(image.groups.iter().any(|g| g.owner == 1));
    assert!(image.groups.iter().any(|g| g.owner == 0));
    fn remove_paths(v: &serde_json::Value) {
        match v {
            serde_json::Value::Object(o) => {
                if let Some(serde_json::Value::String(p)) = o.get("path") {
                    std::fs::remove_file(p).unwrap();
                }
                for v in o.values() {
                    remove_paths(v);
                }
            }
            serde_json::Value::Array(a) => {
                for v in a {
                    remove_paths(v);
                }
            }
            _ => {}
        }
    }
    std::fs::remove_file(&image.ledger.path).unwrap();
    for group in image.groups.iter().filter(|g| g.owner != 1) {
        remove_paths(&serde_json::to_value(&group.state).unwrap());
    }
    let mut own = KeyedOwner::open(
        plan.clone(),
        1,
        &dir.0.join("only-owner-1"),
        Some(&image),
        &Control,
    )
    .unwrap();
    assert!(!rows(&mut own).is_empty());
    let point = own.snapshot(&dir.0.join("own-cut"), 2, &Control).unwrap();
    assert!(point.groups.iter().all(|g| g.owner == 1));
    assert_eq!(
        point.groups.len(),
        image.groups.iter().filter(|g| g.owner == 1).count()
    );
    assert!(
        KeyedOwner::open(
            plan,
            0,
            &dir.0.join("missing-owner-0"),
            Some(&image),
            &Control
        )
        .is_err()
    );
}
