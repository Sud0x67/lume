use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, batch_compute, checkpoint, partitioned_shuffle};
use lume_sql::FlinkSqlFrontend;
use std::{path::PathBuf, sync::Arc};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn plan(query: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    for st in FlinkSqlFrontend
        .parse(&format!("SET 'execution.runtime-mode'='batch';{query}"))
        .unwrap()
    {
        if let Prepared::Plan(p) = s.prepare(st).unwrap() {
            return (p, s.config);
        }
    }
    panic!("no plan")
}
fn root() -> PathBuf {
    std::env::temp_dir().join(format!(
        "lume-batch-compute-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}
fn compare(query: &str, key: usize, mode: BatchMergeMode, disk: bool) {
    let (p, mut c) = plan(query);
    if disk {
        c.state.backend = StateBackend::Disk;
    }
    let expected = LocalRuntime
        .execute(&p, &c, &Control, &mut NoopObserver)
        .unwrap();
    let root = root();
    let context = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(root.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let shuffle = root.join("job/shuffle");
    let hash = HashPartitioning {
        version: 1,
        partitions: 4,
        keys: vec![key],
    };
    assert_eq!(PartitionComputePlan::build(&p, &hash).unwrap().mode, mode);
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
    for partition in 0..4 {
        let attempt = format!("part-{partition}");
        let r = batch_compute::compute(
            &p,
            &c,
            &context,
            ("source", partition, &hash, &attempt),
            Arc::new(Control),
            &mut NoopObserver,
            &LocalRuntime,
        )
        .unwrap();
        assert!(r.rows.is_empty());
        assert_eq!(r.output_files.len(), 1);
        refs.push(batch_compute::ShardRef { partition, attempt });
    }
    // Intermediate work cannot publish the external result or a checkpoint.
    assert!(
        !root
            .join("job/checkpoint-00000000000000000001.json")
            .exists()
    );
    let got = batch_compute::finalize(
        &p,
        &c,
        &context,
        ("source", &hash, &refs),
        Arc::new(Control),
        &mut NoopObserver,
        &LocalRuntime,
    )
    .unwrap();
    assert_eq!(got.rows, expected.rows, "{query}");
    assert_eq!(got.metrics.input_rows, expected.metrics.input_rows);
    let location = root
        .join("job/checkpoint-00000000000000000001.json")
        .to_string_lossy()
        .into_owned();
    let saved = checkpoint::read(&location).unwrap();
    assert!(saved.terminal);
    assert_eq!(
        saved.plan.decode().unwrap(),
        checkpoint::durable_plan(&p).unwrap()
    );
    std::fs::remove_dir_all(shuffle).unwrap();
    let replay = LocalRuntime
        .execute_with_context(
            &p,
            &c,
            &ExecutionContext {
                restore_from: Some(location),
                ..context
            },
            &Control,
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(replay.rows, got.rows);
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn grouped_partition_results_merge_once_with_having_avg_distinct_and_global_limit() {
    compare(
        "SELECT DISTINCT k,COUNT(DISTINCT v) AS n,AVG(v) AS a FROM (VALUES (1,2),(1,4),(2,9),(2,9),(3,1)) AS t(k,v) GROUP BY k HAVING COUNT(*)>1 ORDER BY k DESC LIMIT 1",
        0,
        BatchMergeMode::CompleteRows,
        true,
    )
}
#[test]
fn global_aggregates_and_unsafe_group_keys_keep_global_semantics() {
    compare(
        "SELECT COUNT(*) AS n,AVG(v) AS a,COUNT(DISTINCT v) AS d FROM (VALUES (1,2),(1,4),(2,4),(3,1)) AS t(k,v) WHERE v>1",
        0,
        BatchMergeMode::FilteredInput,
        false,
    );
    compare(
        "SELECT v,COUNT(*) AS n FROM (VALUES (1,2),(2,2),(3,1)) AS t(k,v) GROUP BY v ORDER BY v",
        0,
        BatchMergeMode::FilteredInput,
        false,
    );
}
#[test]
fn empty_global_aggregate_is_emitted_once() {
    compare(
        "SELECT COUNT(*) AS n FROM (VALUES (1),(2)) AS t(k) WHERE FALSE",
        0,
        BatchMergeMode::FilteredInput,
        true,
    )
}
#[test]
fn projection_distinct_sort_and_limit_are_global() {
    compare(
        "SELECT DISTINCT v FROM (VALUES (1,4),(2,4),(3,1),(4,2)) AS t(k,v) ORDER BY v LIMIT 2",
        0,
        BatchMergeMode::CompleteRows,
        false,
    )
}
#[test]
fn window_grouping_is_safe_only_when_it_contains_the_routing_key() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/data/orders.jsonl");
    let ddl = format!(
        "CREATE TABLE t(order_id BIGINT,user_id BIGINT,amount DECIMAL(18,2),event_time TIMESTAMP(3)) WITH ('connector'='filesystem','format'='json','path'='{}');",
        path.display()
    );
    compare(
        &format!(
            "{ddl}SELECT user_id,window_start,window_end,SUM(amount) AS total FROM TABLE(TUMBLE(TABLE t,DESCRIPTOR(event_time),INTERVAL '1' MINUTE)) GROUP BY user_id,window_start,window_end ORDER BY user_id"
        ),
        1,
        BatchMergeMode::CompleteRows,
        false,
    );
    compare(
        &format!(
            "{ddl}SELECT window_start,window_end,COUNT(*) AS n FROM TABLE(TUMBLE(TABLE t,DESCRIPTOR(event_time),INTERVAL '1' MINUTE)) WHERE window_start=TIMESTAMP '2025-01-01 00:00:00' GROUP BY window_start,window_end ORDER BY window_start"
        ),
        1,
        BatchMergeMode::FilteredInput,
        false,
    );
}
#[test]
fn result_integrity_identity_and_complete_coverage_are_required() {
    let (p, c) = plan("SELECT k FROM (VALUES (1),(2),(3)) AS t(k)");
    let root = root();
    let context = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(root.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let shuffle = root.join("job/shuffle");
    let hash = HashPartitioning {
        version: 1,
        partitions: 2,
        keys: vec![0],
    };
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
    batch_compute::compute(
        &p,
        &c,
        &context,
        ("source", 0, &hash, "p0"),
        Arc::new(Control),
        &mut NoopObserver,
        &LocalRuntime,
    )
    .unwrap();
    let reference = batch_compute::ShardRef {
        partition: 0,
        attempt: "p0".into(),
    };
    assert!(
        batch_compute::inspect(
            &shuffle,
            &context,
            &p,
            &c,
            &hash,
            ("foreign", &reference),
            &Control
        )
        .is_err()
    );
    assert!(
        batch_compute::finalize(
            &p,
            &c,
            &context,
            ("source", &hash, std::slice::from_ref(&reference)),
            Arc::new(Control),
            &mut NoopObserver,
            &LocalRuntime
        )
        .is_err()
    );
    let file = batch_compute::directory(&shuffle, "p0").join("data-result.lshuf");
    let mut bytes = std::fs::read(&file).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(file, bytes).unwrap();
    assert!(
        batch_compute::inspect(
            &shuffle,
            &context,
            &p,
            &c,
            &hash,
            ("source", &reference),
            &Control
        )
        .is_err()
    );
    assert!(
        !root
            .join("job/checkpoint-00000000000000000001.json")
            .exists()
    );
    std::fs::remove_dir_all(root).unwrap();
}
