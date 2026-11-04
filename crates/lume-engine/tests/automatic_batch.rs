use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, batch_compute, checkpoint, partitioned_shuffle};
use lume_sql::FlinkSqlFrontend;
use std::sync::Arc;
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn plan(query: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    for st in FlinkSqlFrontend
        .parse(&format!(
            "SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='3';{query}"
        ))
        .unwrap()
    {
        if let Prepared::Plan(p) = s.prepare(st).unwrap() {
            return (p, s.config);
        }
    }
    panic!("no plan")
}
#[test]
fn compilation_preserves_requested_parallelism_and_runtime_checks_its_own_capability() {
    let (p, c) = plan("SELECT k FROM (VALUES (1),(2)) AS t(k)");
    assert_eq!(c.parallelism, 3);
    assert_eq!(
        LocalRuntime.validate_execution(&p, &c).unwrap_err().code,
        ErrorCode::UnsupportedFeature
    );
    assert!(
        LocalRuntime
            .execute(&p, &c, &Control, &mut NoopObserver)
            .is_err()
    );
    let hash = automatic_batch_hash(&p, 3).unwrap();
    assert_eq!(hash.keys, vec![0]);
    let dag = BatchDag::partitioned(&p, &hash).unwrap();
    assert_eq!(dag.stages.len(), 5);
    assert_eq!(dag.edges.len(), 6);
    assert_eq!(dag.ready(&[0].into_iter().collect()).unwrap().len(), 3);
}
#[test]
fn automatic_keys_follow_direct_grouping_and_keep_global_operators_in_finalize() {
    let (p, _) = plan(
        "SELECT b,COUNT(*) AS n FROM (VALUES (1,4),(2,4),(3,5)) AS t(a,b) GROUP BY b ORDER BY b LIMIT 1",
    );
    let hash = automatic_batch_hash(&p, 3).unwrap();
    assert_eq!(hash.keys, vec![1]);
    let split = PartitionComputePlan::build(&p, &hash).unwrap();
    assert_eq!(split.mode, BatchMergeMode::CompleteRows);
    assert!(split.local.order_by.is_empty());
    assert_eq!(split.final_plan.limit, Some(1));
    let (p, _) = plan("SELECT b+1,AVG(a) FROM (VALUES (1,4),(2,4),(3,5)) AS t(a,b) GROUP BY b+1");
    let hash = automatic_batch_hash(&p, 3).unwrap();
    assert_eq!(hash.keys, vec![0]);
    assert_eq!(
        PartitionComputePlan::build(&p, &hash).unwrap().mode,
        BatchMergeMode::FilteredInput
    );
    let (p, _) = plan("SELECT COUNT(*) FROM (VALUES (1),(2)) AS t(k)");
    assert_eq!(
        PartitionComputePlan::build(&p, &automatic_batch_hash(&p, 3).unwrap())
            .unwrap()
            .mode,
        BatchMergeMode::FilteredInput
    );
    let (p, _) = plan("SELECT 1");
    assert!(automatic_batch_hash(&p, 3).is_err());
}
#[test]
fn parallel_job_config_survives_final_checkpoint_and_offline_single_kernel_replay() {
    let (p, c) = plan(
        "SELECT b,COUNT(*) AS n FROM (VALUES (1,4),(2,4),(3,5)) AS t(a,b) GROUP BY b ORDER BY b",
    );
    let hash = automatic_batch_hash(&p, 3).unwrap();
    let root = std::env::temp_dir().join(format!(
        "lume-auto-batch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(root.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let shuffle = root.join("job/shuffle");
    partitioned_shuffle::produce(
        &p,
        &c,
        &shuffle,
        ("job", "source"),
        &hash,
        &Control,
        &mut NoopObserver,
    )
    .unwrap();
    let mut refs = vec![];
    for partition in 0..3 {
        let attempt = format!("p{partition}");
        batch_compute::compute(
            &p,
            &c,
            &x,
            ("source", partition, &hash, &attempt),
            Arc::new(Control),
            &mut NoopObserver,
            &LocalRuntime,
        )
        .unwrap();
        refs.push(batch_compute::ShardRef { partition, attempt });
    }
    let result = batch_compute::finalize(
        &p,
        &c,
        &x,
        ("source", &hash, &refs),
        Arc::new(Control),
        &mut NoopObserver,
        &LocalRuntime,
    )
    .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int(4), Value::Int(2)],
            vec![Value::Int(5), Value::Int(1)]
        ]
    );
    let location = root.join("job/checkpoint-00000000000000000001.json");
    let saved = checkpoint::read(&location.to_string_lossy()).unwrap();
    assert_eq!(saved.version, 5);
    assert_eq!(saved.config.parallelism, 3);
    for (name, mut forged) in [
        ("legacy-v4", saved.clone()),
        ("non-final-v5", saved.clone()),
    ] {
        if name == "legacy-v4" {
            forged.version = 4;
        } else {
            forged.terminal = false;
            forged.kind = checkpoint::Kind::Checkpoint;
        }
        let payload = serde_json::to_string(&forged).unwrap();
        let bytes=serde_json::to_vec(&serde_json::json!({"version":1,"sha256":checkpoint::hash_bytes(payload.as_bytes()),"payload":payload})).unwrap();
        let path = root.join(format!("{name}.json"));
        std::fs::write(&path, bytes).unwrap();
        assert!(checkpoint::read(&path.to_string_lossy()).is_err());
    }
    std::fs::remove_dir_all(shuffle).unwrap();
    let restored = LocalRuntime
        .execute_with_context(
            &p,
            &c,
            &ExecutionContext {
                restore_from: Some(
                    root.join("job/checkpoint-00000000000000000001.json")
                        .to_string_lossy()
                        .into_owned(),
                ),
                ..x
            },
            &Control,
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(restored.rows, result.rows);
    std::fs::remove_dir_all(root).unwrap();
}
