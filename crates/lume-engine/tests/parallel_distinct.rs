use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime, plan_wire,
    rel_stage::{self, Action, ArtifactRef},
};
use lume_sql::FlinkSqlFrontend;
use std::{collections::BTreeMap, path::PathBuf};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "lume-pdistinct-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn try_prepare(sql: &str) -> lume_core::Result<(PhysicalPlan, SessionConfig)> {
    let mut s = Session::default();
    s.config.mode = ExecutionMode::Batch;
    s.config.parallelism = 4;
    for st in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(p) = s.prepare(st)? {
            return Ok((p, s.config));
        }
    }
    Err(Error::validation("no query"))
}
#[derive(Default)]
struct Seen {
    point: Option<String>,
    changes: usize,
}
impl ExecutionObserver for Seen {
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, c: &CheckpointInfo) {
        self.point = Some(c.location.clone());
    }
    fn changes(&mut self, c: &[Change]) {
        self.changes += c.len();
    }
}
fn execute(p: &PhysicalPlan, c: &SessionConfig) -> ExecutionResult {
    let mut c = c.clone();
    c.parallelism = 1;
    LocalRuntime
        .execute(p, &c, &Control, &mut NoopObserver)
        .unwrap()
}
fn run_graph(
    p: &PhysicalPlan,
    c: &SessionConfig,
    tmp: &Temp,
    kernel: &dyn lume_engine::materialize::Kernel,
) -> (ExecutionResult, Seen) {
    let x = ExecutionContext {
        job_id: "distinct".into(),
        checkpoint_root: Some(tmp.0.join("checkpoints").to_string_lossy().into()),
        ..Default::default()
    };
    let layout = RelBatchLayout::HashDistinct;
    let g = RelBatchPlan::build_layout(p, c.parallelism, layout).unwrap();
    let mut seen = Seen::default();
    let mut refs: BTreeMap<StageId, ArtifactRef> = BTreeMap::new();
    let mut run = |attempt: &str, action: &Action| {
        rel_stage::Task {
            plan: p,
            config: c,
            context: &x,
            attempt,
            control: &Control,
            observer: &mut seen,
            kernel,
        }
        .execute_layout(action, layout)
        .unwrap()
    };
    run("pin", &Action::Prepare);
    let mut result = None;
    for id in g.dag.validate().unwrap() {
        let inputs = g
            .parents(id)
            .unwrap()
            .iter()
            .map(|p| refs[p].clone())
            .collect();
        let attempt = format!("a-{id}");
        let r = run(
            &attempt,
            &Action::Execute {
                generation: "pin".into(),
                stage: id,
                inputs,
            },
        );
        if id == g.final_id {
            result = Some(r);
        } else {
            refs.insert(id, ArtifactRef { stage: id, attempt });
        }
    }
    (result.unwrap(), seen)
}

#[derive(Default)]
struct SpillKernel(std::sync::Mutex<Vec<SortProgress>>);
impl lume_engine::materialize::Kernel for SpillKernel {
    fn run<'a>(
        &self,
        plan: &'a PhysicalPlan,
        config: &'a SessionConfig,
        context: &ExecutionContext,
        control: &'a dyn ExecutionControl,
        observer: &'a mut dyn ExecutionObserver,
        execution: lume_engine::materialize::MaterializedExecution<'a>,
    ) -> lume_core::Result<ExecutionResult> {
        struct Private(SortProgress);
        impl ExecutionObserver for Private {
            fn metrics(&mut self, _: &Metrics) {}
            fn checkpoint(&mut self, _: &CheckpointInfo) {
                panic!("private reducer published a checkpoint");
            }
            fn changes(&mut self, _: &[Change]) {
                panic!("private reducer published rows");
            }
            fn sort_progress(&mut self, p: &SortProgress) {
                self.0 = p.clone();
            }
        }
        use lume_engine::materialize::Kernel;
        if plan.distinct && execution.output.is_some() {
            assert_eq!(config.parallelism, 1);
            assert!(config.checkpoint_interval_ms.is_none());
            let mut private = Private(SortProgress::default());
            let lume_engine::materialize::MaterializedExecution {
                input,
                mut output,
                checkpoint_plan,
            } = execution;
            let r = Kernel::run(
                &LocalRuntime,
                plan,
                config,
                context,
                control,
                &mut private,
                lume_engine::materialize::MaterializedExecution {
                    input,
                    output: output
                        .as_mut()
                        .map(|o| &mut **o as &mut dyn lume_engine::materialize::BatchOutput),
                    checkpoint_plan,
                },
            )?;
            assert!(r.rows.is_empty() && r.output_files.is_empty());
            self.0.lock().unwrap().push(private.0);
            Ok(r)
        } else {
            Kernel::run(
                &LocalRuntime,
                plan,
                config,
                context,
                control,
                observer,
                execution,
            )
        }
    }
}

#[test]
fn private_reducers_spill_before_global_order_limit_and_keep_the_logical_checkpoint() {
    use std::io::Write;
    let tmp = Temp::new();
    let source = tmp.0.join("rows.jsonl");
    let blob = "x".repeat(256);
    let mut file = std::io::BufWriter::new(std::fs::File::create(&source).unwrap());
    for i in 0..65536 {
        writeln!(file, "{{\"k\":{},\"payload\":\"{blob}\"}}", i % 8192).unwrap();
    }
    drop(file);
    let (p, c) = prepare(&format!(
        "SET 'lume.memory.limit'='4194304';CREATE TABLE s(k BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT DISTINCT k,payload FROM s ORDER BY k DESC LIMIT 10",
        source.display()
    ));
    let kernel = SpillKernel::default();
    let (r, seen) = run_graph(&p, &c, &tmp, &kernel);
    assert_eq!(
        r.rows,
        (8182..=8191)
            .rev()
            .map(|k| vec![Value::Int(k), Value::String(blob.clone())])
            .collect::<Vec<_>>()
    );
    assert_eq!(r.metrics.input_rows, 65536);
    let progress = kernel.0.lock().unwrap();
    assert_eq!(progress.len(), 4);
    assert!(progress.iter().all(|p| p.spill_bytes > 0
        && p.active_spill_bytes == 0
        && p.peak_buffer_bytes <= p.buffer_budget_bytes));
    assert_eq!(progress.iter().map(|p| p.input_rows).sum::<u64>(), 65536);
    assert_eq!(progress.iter().map(|p| p.output_rows).sum::<u64>(), 8192);
    let saved = lume_engine::checkpoint::read(&seen.point.unwrap()).unwrap();
    assert_eq!(saved.version, 6);
    assert_eq!(saved.plan.decode().unwrap(), p);
}

#[test]
fn window_aggregation_runs_before_whole_row_partitioning() {
    let tmp = Temp::new();
    let source = tmp.0.join("rows.jsonl");
    std::fs::write(
        &source,
        concat!(
            "{\"n\":1,\"ts\":\"2026-01-01 12:00:10\"}\n",
            "{\"n\":2,\"ts\":\"2026-01-01 12:00:20\"}\n",
            "{\"n\":1,\"ts\":\"2026-01-01 12:01:10\"}\n",
            "{\"n\":2,\"ts\":\"2026-01-01 12:01:20\"}\n"
        ),
    )
    .unwrap();
    let (p, c) = prepare(&format!(
        "CREATE TABLE s(n INT NOT NULL,ts TIMESTAMP(3) NOT NULL) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT DISTINCT SUM(n) AS total FROM TABLE(TUMBLE(TABLE s,DESCRIPTOR(ts),INTERVAL '1' MINUTE)) GROUP BY window_start,window_end",
        source.display()
    ));
    let expected = execute(&p, &c);
    assert_eq!(expected.rows.len(), 1);
    let (r, _) = run_graph(&p, &c, &tmp, &LocalRuntime);
    assert_eq!(r.rows, expected.rows);
    assert_eq!(r.rows[0][0], Value::Int(3));
    assert_eq!(r.metrics.input_rows, 4);
}
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    try_prepare(sql).unwrap()
}
#[test]
fn new_sql_nullable_inference_distinguishes_nonempty_groups_and_preserves_frozen_metadata() {
    for (sql, wanted) in [
        (
            "SELECT DISTINCT SUM(v) FROM (VALUES (1,2),(2,2)) t(k,v) GROUP BY k",
            false,
        ),
        (
            "SELECT DISTINCT SUM(v) FROM (VALUES (1,CAST(NULL AS INT))) t(k,v) GROUP BY k",
            true,
        ),
        (
            "SELECT DISTINCT SUM(k) FROM (VALUES (1)) t(k) WHERE FALSE",
            true,
        ),
        (
            "SELECT DISTINCT COUNT(*) FROM (VALUES (1)) t(k) WHERE FALSE",
            false,
        ),
    ] {
        let (p, _) = prepare(sql);
        assert_eq!(p.output_schema[0].nullable, wanted, "{sql}");
    }
    let (mut legacy, _) = prepare("SELECT DISTINCT 1 AS n");
    legacy.output_schema[0].nullable = true;
    let decoded = plan_wire::Plan::encode(&legacy).unwrap().decode().unwrap();
    assert!(decoded.output_schema[0].nullable);
}
#[test]
fn whole_row_router_preserves_typed_identity_and_accepts_the_empty_tuple() {
    for partitions in [2, 4, 32] {
        let h = DistinctPartitioning {
            version: 1,
            partitions,
        };
        for row in [
            vec![],
            vec![Value::Null],
            vec![Value::Int(7), Value::String("你好".into())],
            vec![Value::Float(-0.0)],
            vec![Value::Float(f64::NAN)],
            vec![Value::Decimal(123456789012345678901234567890123456, 2)],
        ] {
            assert_eq!(h.partition(&row).unwrap(), h.partition(&row).unwrap());
            assert!(h.partition(&row).unwrap() < usize::from(partitions));
        }
    }
    assert!(
        DistinctPartitioning {
            version: 2,
            partitions: 4
        }
        .partition(&[])
        .is_err()
    );
    assert!(
        DistinctPartitioning {
            version: 1,
            partitions: 1
        }
        .partition(&[])
        .is_err()
    );
}
#[test]
fn new_flat_planning_and_legacy_graphs_keep_separate_contracts() {
    let (p, c) =
        prepare("SELECT DISTINCT k FROM (VALUES (1),(1),(2)) t(k) ORDER BY k DESC LIMIT 1");
    let SourcePlan::Relational(_) = &p.source else {
        panic!("flat source lifted into relation kernel")
    };
    let old = RelBatchPlan::build_layout(&p, 4, RelBatchLayout::Hash).unwrap();
    assert!(
        !old.stages
            .values()
            .any(|s| matches!(s.op, RelStageOp::PartitionDistinct { .. }))
    );
    let new = RelBatchPlan::build_layout(&p, 4, RelBatchLayout::HashDistinct).unwrap();
    assert_eq!(new.dag.stages.len(), 8);
    assert_eq!(execute(&p, &c).rows, vec![vec![Value::Int(2)]]);
    assert!(RelBatchPlan::build_layout(&p, 1, RelBatchLayout::HashDistinct).is_err());
    let (mut plain, _) = prepare("SELECT DISTINCT 1");
    plain.distinct = false;
    assert!(RelBatchPlan::build_layout(&plain, 4, RelBatchLayout::HashDistinct).is_err());
    let wire = plan_wire::Plan::encode(&p).unwrap();
    assert!(matches!(wire, plan_wire::Plan::V2(_)));
    assert_eq!(wire.decode().unwrap(), p);
}
#[test]
fn checksummed_but_misrouted_distinct_members_are_rejected() {
    let values = (0..128)
        .map(|n| format!("({n})"))
        .collect::<Vec<_>>()
        .join(",");
    let (p, c) = prepare(&format!("SELECT DISTINCT k FROM (VALUES {values}) t(k)"));
    let tmp = Temp::new();
    let x = ExecutionContext {
        job_id: "routing".into(),
        checkpoint_root: Some(tmp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let layout = RelBatchLayout::HashDistinct;
    let mut observer = NoopObserver;
    let mut task = rel_stage::Task {
        plan: &p,
        config: &c,
        context: &x,
        attempt: "pin",
        control: &Control,
        observer: &mut observer,
        kernel: &LocalRuntime,
    };
    task.execute_layout(&Action::Prepare, layout).unwrap();
    task.attempt = "source";
    task.execute_layout(
        &Action::Execute {
            generation: "pin".into(),
            stage: 0,
            inputs: vec![],
        },
        layout,
    )
    .unwrap();
    task.attempt = "exchange";
    task.execute_layout(
        &Action::Execute {
            generation: "pin".into(),
            stage: 1,
            inputs: vec![ArtifactRef {
                stage: 0,
                attempt: "source".into(),
            }],
        },
        layout,
    )
    .unwrap();
    let path = tmp.0.join("routing/relations/stage-1-exchange/sealed.json");
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let mut payload: serde_json::Value =
        serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
    assert_eq!(payload["version"], 6);
    payload["data"]["hash"].as_array_mut().unwrap().swap(0, 1);
    let text = serde_json::to_string(&payload).unwrap();
    envelope["sha256"] = lume_engine::checkpoint::hash_bytes(text.as_bytes()).into();
    envelope["payload"] = text.into();
    std::fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
    let error = rel_stage::inspect_layout(
        &p,
        &c,
        &x,
        "pin",
        &ArtifactRef {
            stage: 1,
            attempt: "exchange".into(),
        },
        &Control,
        layout,
    )
    .unwrap_err();
    assert!(error.message.contains("whole-row routing"), "{error}");
}
#[test]
fn partition_distinct_all_supported_cases_preserve_results_and_terminal_replay() {
    let cases: serde_json::Value = serde_json::from_str(include_str!(
        "../../../compatibility/parallel-distinct-cases.json"
    ))
    .unwrap();
    for case in cases.as_array().unwrap() {
        if case["accepted"] == false {
            continue;
        }
        let (p, mut c) = prepare(case["sql"].as_str().unwrap());
        if !p.distinct {
            continue;
        }
        let expected = execute(&p, &c);
        for layout in [
            RelBatchLayout::HashDistinct,
            RelBatchLayout::BroadcastDistinct,
        ] {
            c.parallelism = 4;
            let tmp = Temp::new();
            let x = ExecutionContext {
                job_id: "shared".into(),
                checkpoint_root: Some(tmp.0.to_string_lossy().into()),
                ..Default::default()
            };
            let g = RelBatchPlan::build_layout(&p, 4, layout).unwrap();
            assert_eq!(
                g.stages
                    .values()
                    .filter(|s| matches!(s.op, RelStageOp::PartitionDistinct { .. }))
                    .count(),
                4
            );
            let RelStageOp::Finalize { plan: final_plan } = &g.stages[&g.final_id].op else {
                panic!("final")
            };
            assert!(!final_plan.distinct);
            let mut seen = Seen::default();
            let mut refs: BTreeMap<StageId, ArtifactRef> = BTreeMap::new();
            let run = |a: &str, action: &Action, o: &mut Seen| {
                rel_stage::Task {
                    plan: &p,
                    config: &c,
                    context: &x,
                    attempt: a,
                    control: &Control,
                    observer: o,
                    kernel: &LocalRuntime,
                }
                .execute_layout(action, layout)
            };
            run("pin", &Action::Prepare, &mut seen).unwrap();
            let mut result = None;
            for id in g.dag.validate().unwrap() {
                let inputs = g
                    .parents(id)
                    .unwrap()
                    .iter()
                    .map(|p| refs[p].clone())
                    .collect();
                let attempt = format!("a-{id}");
                let r = run(
                    &attempt,
                    &Action::Execute {
                        generation: "pin".into(),
                        stage: id,
                        inputs,
                    },
                    &mut seen,
                )
                .unwrap();
                if id == g.final_id {
                    result = Some(r);
                } else {
                    assert_eq!(seen.changes, 0);
                    let ar = ArtifactRef { stage: id, attempt };
                    rel_stage::inspect_layout(&p, &c, &x, "pin", &ar, &Control, layout).unwrap();

                    refs.insert(id, ar);
                }
            }
            let r = result.unwrap();
            let key = |rows: &[Vec<Value>]| {
                let mut k = rows
                    .iter()
                    .map(|r| r.iter().map(Value::key).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                k.sort();
                k
            };
            assert_eq!(
                key(&r.rows),
                key(&expected.rows),
                "{} {layout:?}",
                case["id"]
            );
            assert_eq!(r.metrics.input_rows, expected.metrics.input_rows);
            let location = seen.point.unwrap();
            let saved = lume_engine::checkpoint::read(&location).unwrap();
            assert_eq!(
                saved.version,
                if p.contains_shared() {
                    8
                } else if p.contains_union() {
                    7
                } else {
                    6
                }
            );
            assert_eq!(
                saved.relation_cut.unwrap().version,
                if p.contains_shared() {
                    3
                } else if p.contains_union() {
                    2
                } else {
                    1
                }
            );
            std::fs::remove_dir_all(tmp.0.join("shared/relations")).unwrap();
            let restore = ExecutionContext {
                restore_from: Some(location),
                ..x
            };
            let replay = rel_stage::Task {
                plan: &p,
                config: &c,
                context: &restore,
                attempt: "restore",
                control: &Control,
                observer: &mut NoopObserver,
                kernel: &LocalRuntime,
            }
            .execute_layout(&Action::RestoreFinal, layout)
            .unwrap();
            assert_eq!(key(&replay.rows), key(&expected.rows));
        }
    }
}
