//! Versioned immutable diagnostics; never a task deployment or execution input.
use lume_application::*;
use lume_core::*;
use lume_engine::{plan_wire, wire::v1};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Explained {
    version: u32,
    plan: plan_wire::Plan,
    layout: String,
    parallelism: u16,
    task_memory_bytes: usize,
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    notes: Vec<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    id: String,
    label: String,
    detail: String,
    partition: Option<u16>,
    inputs: Vec<v1::Schema>,
    output: v1::Schema,
    operator_ids: Vec<usize>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Edge {
    id: String,
    producer: String,
    consumer: String,
    input_port: usize,
    distribution: String,
    partition: Option<u16>,
    blocking: bool,
    schema: v1::Schema,
}
fn schema(v: &Schema) -> v1::Schema {
    v.iter().map(Into::into).collect()
}
fn decoded(v: &v1::Schema) -> Schema {
    v.iter().cloned().map(Into::into).collect()
}
impl Explained {
    pub fn encode(e: &ExplainedPlan) -> Result<Self> {
        e.validate()?;
        let x = &e.execution;
        Ok(Self {
            version: 1,
            plan: plan_wire::Plan::encode(&e.plan)?,
            layout: x.layout.clone(),
            parallelism: x.parallelism,
            task_memory_bytes: x.task_memory_bytes,
            nodes: x
                .nodes
                .iter()
                .map(|n| Node {
                    id: n.id.clone(),
                    label: n.label.clone(),
                    detail: n.detail.clone(),
                    partition: n.partition,
                    inputs: n.inputs.iter().map(schema).collect(),
                    output: schema(&n.output),
                    operator_ids: n.operator_ids.clone(),
                })
                .collect(),
            edges: x
                .edges
                .iter()
                .map(|e| Edge {
                    id: e.id.clone(),
                    producer: e.producer.clone(),
                    consumer: e.consumer.clone(),
                    input_port: e.input_port,
                    distribution: e.distribution.clone(),
                    partition: e.partition,
                    blocking: e.blocking,
                    schema: schema(&e.schema),
                })
                .collect(),
            notes: x.notes.clone(),
        })
    }
    pub fn decode(&self) -> Result<ExplainedPlan> {
        if self.version != 1 {
            return Err(Error::validation("unknown execution explanation version"));
        }
        let execution = ExecutionExplanation {
            layout: self.layout.clone(),
            parallelism: self.parallelism,
            task_memory_bytes: self.task_memory_bytes,
            nodes: self
                .nodes
                .iter()
                .map(|n| ExecutionPlanNode {
                    id: n.id.clone(),
                    label: n.label.clone(),
                    detail: n.detail.clone(),
                    partition: n.partition,
                    inputs: n.inputs.iter().map(decoded).collect(),
                    output: decoded(&n.output),
                    operator_ids: n.operator_ids.clone(),
                })
                .collect(),
            edges: self
                .edges
                .iter()
                .map(|e| ExecutionPlanEdge {
                    id: e.id.clone(),
                    producer: e.producer.clone(),
                    consumer: e.consumer.clone(),
                    input_port: e.input_port,
                    distribution: e.distribution.clone(),
                    partition: e.partition,
                    blocking: e.blocking,
                    schema: decoded(&e.schema),
                })
                .collect(),
            notes: self.notes.clone(),
        };
        execution.validate()?;
        let plan = self.plan.clone().decode()?;
        let explained = ExplainedPlan { plan, execution };
        explained.validate()?;
        Ok(explained)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lume_sql::FlinkSqlFrontend;
    pub(super) fn examples() -> Vec<ExplainedPlan> {
        [
   "SELECT a.n FROM (VALUES (CAST(12345678901234567890.12 AS DECIMAL(38,2)))) a(n) CROSS JOIN (VALUES (1)) b(k)",
   "SELECT CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS n UNION ALL SELECT CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS n",
   "WITH c(n) AS (VALUES (CAST(12345678901234567890.12 AS DECIMAL(38,2)))) SELECT n FROM c UNION ALL SELECT n FROM c",
  ].iter().map(|sql|{
   let mut s=Session::default();s.config.mode=ExecutionMode::Batch;
   let p=FlinkSqlFrontend.parse(sql).unwrap().into_iter().find_map(|st|match s.prepare(st).unwrap(){Prepared::Plan(p)=>Some(p),_=>None}).unwrap();
   let execution=ExecutionExplanation::single(&p,&s.config,"single_task");
   ExplainedPlan{plan:p,execution}
  }).collect()
    }
    #[test]
    fn typed_explanation_roundtrips_all_composite_plan_versions_and_rejects_invalid_graphs() {
        for (i, p) in examples().iter().enumerate() {
            let wire = Explained::encode(p).unwrap();
            let bytes = serde_json::to_vec(&wire).unwrap();
            assert!(
                String::from_utf8(bytes.clone())
                    .unwrap()
                    .contains("1234567890123456789012")
            );
            let mut decoded: Explained = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                serde_json::to_value(&decoded.plan).unwrap()["wire_version"],
                i + 2
            );
            assert_eq!(decoded.decode().unwrap().plan, p.plan);
            decoded.version = 99;
            assert!(decoded.decode().is_err());
            decoded.version = 1;
            decoded.nodes[0].operator_ids.push(9999);
            assert!(decoded.decode().is_err());
            decoded.nodes[0].operator_ids.pop();
            decoded.nodes[0].output.clear();
            assert!(decoded.decode().is_err());
        }
    }
}
