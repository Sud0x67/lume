use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;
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
fn single_kernel_explanation_does_not_change_the_query_or_open_a_missing_input() {
    let (p, c) = plan(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE s(k BIGINT) WITH ('connector'='filesystem','path'='/nonexistent/lume-explain-test','format'='json');SELECT SUM(k) FROM s",
    );
    let before = format!("{p:?}");
    let x = LocalRuntime.explain_execution(&p, &c).unwrap();
    assert_eq!(x.nodes.len(), 1);
    assert_eq!(x.nodes[0].label, "Query Kernel");
    assert!(x.edges.is_empty());
    assert_eq!(before, format!("{p:?}"));
    ExplainedPlan {
        plan: p,
        execution: x,
    }
    .validate()
    .unwrap();
}
#[test]
fn pipeline_and_batch_diagnostics_preserve_schema_ports_partitions_and_logical_membership() {
    let (p, c) =
        plan("CREATE TABLE s(k BIGINT,p AS k%3) WITH ('connector'='datagen');SELECT SUM(p) FROM s");
    let x = ExecutionExplanation::pipeline(&p, &c).unwrap();
    assert_eq!(x.nodes.len(), 2);
    assert!(!x.edges[0].blocking);
    assert_eq!(
        x.nodes[0].operator_ids,
        ExecutionGraph::source_operator_ids(&p)
    );
    assert!(x.nodes[0].detail.contains("ComputedColumns"));
    ExplainedPlan {
        plan: p,
        execution: x,
    }
    .validate()
    .unwrap();
    let (p, c) = plan(
        "SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SELECT DISTINCT k FROM (VALUES (1),(1),(2)) t(k)",
    );
    let g = RelBatchPlan::build_layout(&p, 4, RelBatchLayout::HashDistinct).unwrap();
    let x = ExecutionExplanation::batch(
        &g.dag,
        |id| g.label(id).into(),
        "relational_hash_distinct",
        4,
        &c,
    )
    .unwrap();
    assert_eq!(
        x.nodes
            .iter()
            .filter(|n| n.label == "Partition Distinct")
            .count(),
        4
    );
    assert_eq!(
        x.edges
            .iter()
            .filter(|e| e.distribution == "hash_member")
            .count(),
        4
    );
    assert!(x.edges.iter().all(|e| e.blocking));
    ExplainedPlan {
        plan: p,
        execution: x,
    }
    .validate()
    .unwrap();
}
#[test]
fn invalid_diagnostic_graphs_and_capability_mismatches_fail_without_execution() {
    let (p, c) = plan("CREATE TABLE s(k BIGINT) WITH ('connector'='datagen');SELECT k FROM s");
    let x = ExecutionExplanation::pipeline(&p, &c).unwrap();
    let mut bad = x.clone();
    bad.edges[0].schema.clear();
    assert!(bad.validate().is_err());
    let mut bad = x.clone();
    bad.edges[0].consumer = "missing".into();
    assert!(bad.validate().is_err());
    let mut bad = x.clone();
    bad.edges.push(bad.edges[0].clone());
    bad.edges[1].id = "other".into();
    assert!(bad.validate().is_err());
    let mut bad = x.clone();
    bad.nodes[0].inputs = vec![p.output_schema.clone()];
    bad.edges.push(ExecutionPlanEdge {
        id: "back".into(),
        producer: "task-1".into(),
        consumer: "task-0".into(),
        input_port: 0,
        distribution: "forward".into(),
        partition: None,
        blocking: false,
        schema: p.output_schema.clone(),
    });
    assert!(bad.validate().is_err());
    let mut bad = x.clone();
    bad.nodes.push(ExecutionPlanNode {
        id: "orphan".into(),
        label: "Orphan".into(),
        detail: String::new(),
        partition: None,
        inputs: vec![],
        output: p.output_schema.clone(),
        operator_ids: vec![],
    });
    assert!(bad.validate().is_err());
    let mut bad = x.clone();
    bad.nodes[1].operator_ids.push(9999);
    assert!(
        ExplainedPlan {
            plan: p.clone(),
            execution: bad
        }
        .validate()
        .is_err()
    );
    let mut c = c;
    c.parallelism = 4;
    assert!(LocalRuntime.explain_execution(&p, &c).is_err());
}
