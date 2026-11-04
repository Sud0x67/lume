use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime, checkpoint,
    source::{InputPoll, SourceState},
    stream_state::{StreamCut, StreamLeafCut},
    task_input::TaskInput,
};
use lume_sql::FlinkSqlFrontend;
use std::{fs, path::PathBuf, time::Duration};

fn plan(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    for st in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = s.prepare(st).unwrap() {
            return (p, s.config);
        }
    }
    panic!("no query")
}

#[test]
fn network_sources_keep_raw_schema_and_computed_columns_while_compute_owns_branch_kernels() {
    let (p, _) = plan(
        "CREATE TABLE a(n BIGINT,p AS n+1) WITH ('connector'='datagen');CREATE TABLE b(n BIGINT) WITH ('connector'='datagen','number-of-rows'='4');SELECT p AS k FROM a WHERE n%2=0 UNION ALL SELECT n AS k FROM b UNION ALL SELECT p AS k FROM a",
    );
    let SourcePlan::Relational(input) = &p.source else {
        panic!()
    };
    let leaves = input.stream_leaves().unwrap();
    assert_eq!(leaves.len(), 3);
    assert_eq!(
        leaves.iter().map(|l| l.initial_group).collect::<Vec<_>>(),
        [0, 1, 0]
    );
    assert!(
        leaves
            .iter()
            .all(|l| l.transforms.last().unwrap().schema == p.input_schema)
    );
    let g = ExecutionGraph::streaming_inputs(&p).unwrap();
    assert_eq!(g.tasks.len(), 4);
    assert_eq!(g.exchanges.len(), 3);
    for (i, (leaf, edge)) in leaves.iter().zip(&g.exchanges).enumerate() {
        assert_eq!((edge.producer, edge.consumer), (i, 3));
        assert_eq!(edge.schema, leaf.kernel.source.schema());
        assert_eq!(edge.boundedness, leaf.kernel.boundedness);
        assert_eq!(g.tasks[i].role, TaskRole::Source);
        let raw = leaf.raw_plan().unwrap();
        assert_eq!(raw.output_schema, edge.schema);
        assert!(raw.filter.is_none() && raw.sink.is_none());
        assert!(
            raw.projection
                .iter()
                .enumerate()
                .all(|(i, p)| p.expr == Expr::InputRef(i))
        );
        for id in &g.tasks[i].operator_ids {
            let n = p.nodes.iter().find(|n| n.id == *id).unwrap();
            assert!(n.inputs.is_empty() || n.label == "ComputedColumns");
        }
    }
    assert_eq!(g.exchanges[0].schema.len(), 2);
    assert_eq!(g.exchanges[1].schema.len(), 1);
    let compute = &g.tasks[3];
    assert_eq!(compute.role, TaskRole::Compute);
    assert!(
        compute
            .operator_ids
            .iter()
            .any(|id| p.nodes[*id].label == "Filter")
    );
    assert_eq!(
        compute
            .operator_ids
            .iter()
            .filter(|id| p.nodes[**id].label == "Union All")
            .count(),
        2
    );
    let mut all = g
        .tasks
        .iter()
        .flat_map(|t| t.operator_ids.clone())
        .collect::<Vec<_>>();
    all.sort();
    assert_eq!(all, p.nodes.iter().map(|n| n.id).collect::<Vec<_>>());
    for mutate in [0, 1, 2] {
        let mut bad = p.clone();
        match mutate {
            0 => bad.nodes[1].id = bad.nodes[0].id,
            1 => bad.nodes[1].inputs = vec![usize::MAX],
            _ => bad.nodes[1].inputs = vec![1],
        }
        assert!(ExecutionGraph::streaming_inputs(&bad).is_err());
    }
    let (finite, config) = plan(
        "CREATE TABLE a(n BIGINT,p AS n+1) WITH ('connector'='datagen','number-of-rows'='4');CREATE TABLE b(n BIGINT) WITH ('connector'='datagen','number-of-rows'='4');SELECT p AS k FROM a WHERE n%2=0 UNION ALL SELECT n AS k FROM b UNION ALL SELECT p AS k FROM a",
    );
    let result = LocalRuntime
        .execute(&finite, &config, &Control, &mut NoopObserver)
        .unwrap();
    let mut values = result
        .rows
        .iter()
        .map(|r| {
            let Value::Int(n) = r[0] else {
                panic!("BIGINT expected")
            };
            n
        })
        .collect::<Vec<_>>();
    values.sort();
    assert_eq!(values, [1, 2, 2, 3, 3, 3, 4, 4, 5, 5]);
}

struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
struct EpochInput {
    epoch: u64,
    command: Option<SnapshotCommand>,
    cut: StreamCut,
}
impl TaskInput for EpochInput {
    fn stream_cut(&self) -> Option<StreamCut> {
        Some(self.cut.clone())
    }
    fn coordinates_checkpoints(&self) -> bool {
        true
    }
    fn snapshot_command(&mut self) -> Option<SnapshotCommand> {
        self.command.take()
    }
    fn checkpoint_epoch(&self) -> Option<u64> {
        Some(self.epoch)
    }
    fn poll(&mut self) -> Result<InputPoll> {
        Ok(InputPoll::Idle)
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(SourceState {
            offset: 0,
            files: vec![],
            kafka: None,
        })
    }
    fn is_partitioned(&self) -> bool {
        false
    }
    fn partition_watermark(&self, _: i64) -> Option<i64> {
        None
    }
    fn delay(&self, _: usize) -> Duration {
        Duration::ZERO
    }
}

#[test]
fn an_external_epoch_must_equal_the_next_durable_decision_before_any_manifest_is_written() {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).unwrap();
    let temp = std::env::temp_dir().join(format!(
        "lume-network-epoch-{:032x}",
        u128::from_le_bytes(id)
    ));
    struct Temp(PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let t = Temp(temp);
    let (p, c) = plan("SELECT 1 AS n UNION ALL SELECT 2 AS n");
    let SourcePlan::Relational(input) = &p.source else {
        panic!()
    };
    let cut = StreamCut {
        version: 1,
        rows: 0,
        input_rows: 0,
        cursor: 0,
        inputs: input
            .stream_leaves()
            .unwrap()
            .iter()
            .map(|l| StreamLeafCut {
                path: l.path.clone(),
                state: SourceState {
                    offset: 0,
                    files: vec![],
                    kafka: None,
                },
                delivered: 0,
                max_event: None,
                watermark: None,
                ended: false,
            })
            .collect(),
    };
    let mut x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(t.0.to_string_lossy().into_owned()),
        ..Default::default()
    };
    for expected in [1, 2] {
        for epoch in [expected + 1, expected] {
            let input = Box::new(EpochInput {
                epoch,
                cut: cut.clone(),
                command: Some(SnapshotCommand {
                    kind: SnapshotKind::Stop,
                    correlation_id: None,
                }),
            });
            let result = LocalRuntime.execute_input(&p, &c, &x, &Control, &mut NoopObserver, input);
            let path = t.0.join(format!("job/checkpoint-{expected:020}.json"));
            if epoch != expected {
                assert!(
                    result
                        .unwrap_err()
                        .message
                        .contains("Barrier epoch differs")
                );
                assert!(!path.exists());
            } else {
                assert!(result.unwrap().stopped);
                let point = checkpoint::read(path.to_str().unwrap()).unwrap();
                assert_eq!(point.id, expected);
                x.restore_from = Some(path.to_string_lossy().into_owned());
            }
        }
    }
    let previous = x.restore_from.as_deref().unwrap();
    let mut exhausted = checkpoint::read(previous).unwrap();
    let lineage = checkpoint::Lineage::acquire(&x, Some((&exhausted, previous)))
        .unwrap()
        .unwrap();
    exhausted.id = u64::MAX;
    let point = lineage.write(&exhausted).unwrap();
    drop(lineage);
    x.restore_from = Some(point.location);
    let input = Box::new(EpochInput {
        epoch: 1,
        cut,
        command: Some(SnapshotCommand {
            kind: SnapshotKind::Stop,
            correlation_id: None,
        }),
    });
    let error = LocalRuntime
        .execute_input(&p, &c, &x, &Control, &mut NoopObserver, input)
        .unwrap_err();
    assert!(error.message.contains("checkpoint ID exhausted"));
    assert!(
        !t.0.join("job/checkpoint-00000000000000000000.json")
            .exists()
    );
}
