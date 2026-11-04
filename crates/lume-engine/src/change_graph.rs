//! Drain-to-cut executor for a typed relation graph. No task/HTTP DTOs or I/O
//! live in the domain graph; this adapter composes bounded state components.
pub use crate::change_tally::ChangeTally;
use crate::{
    change_ledger::Ledger,
    columnar::arrow_error,
    retract_aggregate::{AggregateSpec, RetractAggregate, RetractAggregateSnapshot},
    retract_join::{JoinSpec, RetractJoin, RetractJoinSnapshot},
    scalar::eval,
    state,
    state_row::validate_row,
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path};
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortCut {
    pub sequence: u64,
    pub ended: bool,
    pub tally: ChangeTally,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OperatorSnapshot {
    Join(RetractJoinSnapshot),
    Aggregate(RetractAggregateSnapshot),
}
/// Exact ordered wire history. SQL row balances normalize numeric equality;
/// an exchange also has to preserve RowOp kind, payload bits and event order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeFlow {
    pub count: u64,
    pub sha256: [u8; 32],
}
impl ChangeFlow {
    pub fn observe(&mut self, change: &Change) -> Result<()> {
        let count = self
            .count
            .checked_add(1)
            .ok_or_else(|| Error::validation("change flow count overflow"))?;
        let kind = match change.op {
            RowOp::Insert => 0u8,
            RowOp::UpdateBefore => 1,
            RowOp::UpdateAfter => 2,
            RowOp::Delete => 3,
        };
        let bytes = serde_json::to_vec(&(
            1u32,
            "change_flow",
            count,
            self.sha256,
            kind,
            change.row.iter().map(v1::Value::from).collect::<Vec<_>>(),
        ))
        .map_err(arrow_error)?;
        self.sha256 = Sha256::digest(&bytes).into();
        self.count = count;
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProgramFlows {
    pub inputs: Vec<ChangeFlow>,
    pub output: ChangeFlow,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeGraphSnapshot {
    pub version: u32,
    pub spec_sha256: String,
    pub ports: Vec<PortCut>,
    pub inputs: Vec<Vec<ChangeTally>>,
    pub outputs: Vec<ChangeTally>,
    pub emitted: u64,
    pub operators: BTreeMap<usize, OperatorSnapshot>,
    pub ledger: state::StateSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flows: Option<ProgramFlows>,
}
enum Operator {
    Join(RetractJoin),
    Aggregate(RetractAggregate),
}
enum Work {
    Emit { node: usize, change: Change },
    Poll { node: usize },
}
pub struct ChangeProgramRuntime {
    program: ChangeProgram,
    identity: String,
    snapshot_version: u32,
    flows: Option<ProgramFlows>,
    parents: Vec<Option<(usize, usize)>>,
    operators: Vec<Option<Operator>>,
    ledger: Ledger,
    ports: Vec<PortCut>,
    inputs: Vec<Vec<ChangeTally>>,
    outputs: Vec<ChangeTally>,
    emitted: u64,
    work: Vec<Work>,
    work_bytes: usize,
    work_budget: usize,
    failed: bool,
}
fn cancelled(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "change graph cancelled"))
    } else {
        Ok(())
    }
}
fn row_bytes(row: &[Value]) -> usize {
    row.iter()
        .map(|v| match v {
            Value::String(s) => s.len() + 32,
            _ => 32,
        })
        .sum()
}
fn cost(w: &Work) -> usize {
    match w {
        Work::Emit { change, .. } => row_bytes(&change.row) + 64,
        Work::Poll { .. } => 64,
    }
}
fn schema_wire(s: &Schema) -> Vec<v1::Field> {
    s.iter().map(v1::Field::from).collect()
}
fn node_descriptors(graph_nodes: &[ChangeNode]) -> Result<Vec<serde_json::Value>> {
    let mut nodes = vec![];
    for n in graph_nodes {
        let op = match &n.op {
            ChangeOp::Source { port } => serde_json::json!({"source":port}),
            ChangeOp::Map {
                input,
                transform: t,
            } => {
                serde_json::json!({"map":input,"projection":t.projection.iter().map(v1::NamedExpr::from).collect::<Vec<_>>(),"filter":t.filter.as_ref().map(v1::Expr::from),"columns":t.columns,"schema":schema_wire(&t.schema)})
            }
            ChangeOp::Union { left, right } => serde_json::json!({"union":[left,right]}),
            ChangeOp::Join {
                left,
                right,
                kind,
                condition,
            } => {
                serde_json::json!({"join":[left,right],"kind":match kind{JoinKind::Inner=>"inner",JoinKind::Left=>"left",JoinKind::Right=>"right",JoinKind::Full=>"full",JoinKind::Cross=>"cross"},"condition":condition.as_ref().map(v1::Expr::from)})
            }
            ChangeOp::Aggregate { input, kernel } => {
                serde_json::json!({"aggregate":input,"kernel":v1::PhysicalPlan::try_from(kernel.as_ref())?})
            }
        };
        nodes.push(serde_json::json!({"schema":schema_wire(&n.schema),"op":op}));
    }
    Ok(nodes)
}
fn program_digest(p: &ChangeProgram) -> Result<String> {
    let ports = p
        .ports
        .iter()
        .map(|p| {
            Ok(serde_json::json!({"node":p.node,"mode":match p.mode {
                ChangelogMode::Append=>"append", ChangelogMode::Retract=>"retract",
                _=>return Err(Error::unsupported("Upsert is not normalized"))
            }}))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(
                2u32,
                "change_program",
                p.root,
                node_descriptors(&p.nodes)?,
                ports
            ))
            .map_err(arrow_error)?
        )
    ))
}
pub(crate) fn graph_fingerprint(g: &ChangeGraph) -> Result<String> {
    let nodes = node_descriptors(&g.nodes)?;
    let ports=g.ports.iter().map(|p|Ok(serde_json::json!({"node":p.node,"path":p.path,"source":v1::SourcePlan::try_from(&p.source)?,"initial_group":p.initial_group,"mode":match p.mode{ChangelogMode::Append=>"append",ChangelogMode::Retract=>"retract",_=>return Err(Error::unsupported("Upsert is not normalized"))}}))).collect::<Result<Vec<_>>>()?;
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(1u32, g.root, nodes, ports)).map_err(arrow_error)?)
    ))
}
pub(crate) fn map_row(
    t: &StreamTransform,
    row: &[Value],
    budget: usize,
) -> Result<Option<Vec<Value>>> {
    if t.filter
        .as_ref()
        .map(|e| eval(e, row))
        .transpose()?
        .is_some_and(|v| v != Value::Boolean(true))
    {
        return Ok(None);
    }
    let projected = t
        .projection
        .iter()
        .map(|p| eval(&p.expr, row))
        .collect::<Result<Vec<_>>>()?;
    let mut result = t
        .columns
        .iter()
        .map(|i| projected[*i].clone())
        .collect::<Vec<_>>();
    for (v, f) in result.iter_mut().zip(&t.schema) {
        if f.data_type == LogicalType::Int32
            && let Value::Int(n) = v
        {
            *n = i64::from(*n as i32);
        }
    }
    validate_row(&result, &t.schema)?;
    if row_bytes(&result) > budget / 2 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "change graph projection exceeds work budget",
        ));
    }
    Ok(Some(result))
}
impl ChangeProgramRuntime {
    /// A keyed fragment has a separate profile and identity bound to its
    /// immutable routing domain and key group. Legacy v1/v2 remain unchanged.
    pub(crate) fn open_keyed(
        graph: ChangeProgram,
        config: &SessionConfig,
        working: &Path,
        saved: Option<&ChangeGraphSnapshot>,
        control: &dyn ExecutionControl,
        binding: (&str, u16),
    ) -> Result<Self> {
        let identity = format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&(
                    3u32,
                    "keyed_change_program",
                    binding,
                    program_digest(&graph)?
                ))
                .map_err(arrow_error)?
            )
        );
        Self::open_profile(graph, config, Some(working), saved, control, (3, identity))
    }
    pub(crate) fn visit_inputs(
        &mut self,
        emit: impl FnMut(usize, &[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation("input audit requires a drained program"));
        }
        self.ledger.scan(emit, control)
    }
    pub fn open(
        graph: ChangeProgram,
        config: &SessionConfig,
        working: Option<&Path>,
        saved: Option<&ChangeGraphSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        let identity = program_digest(&graph)?;
        Self::open_profile(graph, config, working, saved, control, (2, identity))
    }
    fn open_profile(
        graph: ChangeProgram,
        config: &SessionConfig,
        working: Option<&Path>,
        saved: Option<&ChangeGraphSnapshot>,
        control: &dyn ExecutionControl,
        profile: (u32, String),
    ) -> Result<Self> {
        graph.validate()?;
        cancelled(control)?;
        Self::validate_types(&graph)?;
        let count = graph
            .nodes
            .iter()
            .filter(|n| matches!(n.op, ChangeOp::Join { .. } | ChangeOp::Aggregate { .. }))
            .count()
            + 1;
        let slice = config.memory_limit_bytes / (count * 2);
        if slice < 262144 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "change graph state components exceed task memory budget",
            ));
        }
        if let Some(s) = saved
            && (s.version != profile.0
                || s.spec_sha256 != profile.1
                || s.ports.len() != graph.ports.len()
                || s.inputs.len() != graph.nodes.len()
                || s.outputs.len() != graph.nodes.len()
                || s.operators.len() != count - 1
                || matches!(profile.0, 2 | 3) != s.flows.is_some()
                || s.flows.as_ref().is_some_and(|f| {
                    f.inputs.len() != graph.ports.len()
                        || f.output.count != s.emitted
                        || f.inputs
                            .iter()
                            .zip(&s.ports)
                            .any(|(f, p)| f.count != p.sequence)
                        || f.inputs
                            .iter()
                            .chain(std::iter::once(&f.output))
                            .any(|f| f.count == 0 && f.sha256 != [0; 32])
                }))
        {
            return Err(Error::validation(
                "change graph snapshot topology/spec mismatch",
            ));
        }
        let ledger = Ledger::open(config, slice, working, saved.map(|s| &s.ledger), control)?;
        let mut operators = vec![];
        let mut parents = vec![None; graph.nodes.len()];
        let mut child_config = config.clone();
        child_config.memory_limit_bytes = slice * 3;
        child_config.state.cache_bytes = child_config.state.cache_bytes.min(slice / 2);
        for (id, node) in graph.nodes.iter().enumerate() {
            for (side, child) in node.op.inputs().into_iter().enumerate() {
                parents[child] = Some((id, side));
            }
            let prior = saved.and_then(|s| s.operators.get(&id));
            let operator = match &node.op {
                ChangeOp::Join {
                    left,
                    right,
                    kind,
                    condition,
                } => {
                    let snapshot = match prior {
                        Some(OperatorSnapshot::Join(s)) => Some(s),
                        None if saved.is_none() => None,
                        _ => {
                            return Err(Error::validation(
                                "missing or relabeled Join component cut",
                            ));
                        }
                    };
                    Some(Operator::Join(RetractJoin::open(
                        JoinSpec {
                            left: graph.nodes[*left].schema.clone(),
                            right: graph.nodes[*right].schema.clone(),
                            kind: *kind,
                            condition: condition.clone(),
                        },
                        &child_config,
                        working,
                        snapshot,
                        control,
                    )?))
                }
                ChangeOp::Aggregate { kernel, .. } => {
                    let snapshot = match prior {
                        Some(OperatorSnapshot::Aggregate(s)) => Some(s),
                        None if saved.is_none() => None,
                        _ => {
                            return Err(Error::validation(
                                "missing or relabeled aggregate component cut",
                            ));
                        }
                    };
                    Some(Operator::Aggregate(RetractAggregate::open(
                        AggregateSpec::from_plan(kernel)?,
                        &child_config,
                        working,
                        snapshot,
                        control,
                    )?))
                }
                _ => {
                    if prior.is_some() {
                        return Err(Error::validation(
                            "stateless node cannot own a component cut",
                        ));
                    }
                    None
                }
            };
            operators.push(operator);
        }
        let mut result = Self {
            ports: saved.map_or_else(
                || vec![PortCut::default(); graph.ports.len()],
                |s| s.ports.clone(),
            ),
            inputs: saved.map_or_else(
                || {
                    graph
                        .nodes
                        .iter()
                        .map(|n| vec![ChangeTally::default(); n.op.inputs().len()])
                        .collect()
                },
                |s| s.inputs.clone(),
            ),
            outputs: saved.map_or_else(
                || vec![ChangeTally::default(); graph.nodes.len()],
                |s| s.outputs.clone(),
            ),
            emitted: saved.map_or(0, |s| s.emitted),
            flows: if matches!(profile.0, 2 | 3) {
                Some(
                    saved
                        .and_then(|s| s.flows.clone())
                        .unwrap_or_else(|| ProgramFlows {
                            inputs: vec![ChangeFlow::default(); graph.ports.len()],
                            output: ChangeFlow::default(),
                        }),
                )
            } else {
                None
            },
            program: graph,
            snapshot_version: profile.0,
            identity: profile.1,
            parents,
            operators,
            ledger,
            work: vec![],
            work_bytes: 0,
            work_budget: config.memory_limit_bytes / 4,
            failed: false,
        };
        if let Some(s) = saved {
            result.validate_cut(s, control)?;
        }
        Ok(result)
    }
    pub(crate) fn validate_types(g: &ChangeProgram) -> Result<()> {
        let mut depths = vec![0; g.nodes.len()];
        for (id, n) in g.nodes.iter().enumerate() {
            let children = n.op.inputs();
            depths[id] = children.iter().map(|i| depths[*i] + 1).max().unwrap_or(0);
            if depths[id] > 64 {
                return Err(Error::validation("change graph exceeds execution depth"));
            }
            match &n.op {
                ChangeOp::Map {
                    input,
                    transform: t,
                } => {
                    let schema = &g.nodes[*input].schema;
                    if t.schema != n.schema || t.columns.len() != n.schema.len() {
                        return Err(Error::validation("change Map output schema mismatch"));
                    }
                    let mut previous = None;
                    for (&i, f) in t.columns.iter().zip(&n.schema) {
                        if i >= t.projection.len()
                            || previous.is_some_and(|p| p >= i)
                            || lume_application::infer(&t.projection[i].expr, schema)?
                                != f.data_type
                        {
                            return Err(Error::validation(
                                "invalid change Map selected projection",
                            ));
                        }
                        previous = Some(i);
                    }
                    for p in &t.projection {
                        if p.expr.aggregate() {
                            return Err(Error::validation("change Map contains aggregate"));
                        }
                        lume_application::infer(&p.expr, schema)?;
                    }
                    if let Some(f) = &t.filter
                        && (f.aggregate()
                            || lume_application::infer(f, schema)? != LogicalType::Boolean)
                    {
                        return Err(Error::validation("invalid change Map filter"));
                    }
                }
                ChangeOp::Union { left, right } => {
                    if n.schema
                        != RelInput::union_schema(&g.nodes[*left].schema, &g.nodes[*right].schema)?
                    {
                        return Err(Error::validation("change Union typed ports mismatch"));
                    }
                }
                ChangeOp::Join {
                    left,
                    right,
                    kind,
                    condition,
                } => {
                    if n.schema
                        != RelInput::join_schema(
                            &g.nodes[*left].schema,
                            &g.nodes[*right].schema,
                            *kind,
                        )
                        || (*kind == JoinKind::Cross) != condition.is_none()
                    {
                        return Err(Error::validation("change Join typed ports mismatch"));
                    }
                    if let Some(c) = condition
                        && (c.aggregate()
                            || lume_application::infer(c, &n.schema)? != LogicalType::Boolean)
                    {
                        return Err(Error::validation(
                            "change Join condition must be scalar BOOLEAN",
                        ));
                    }
                }
                ChangeOp::Aggregate { input, kernel } => {
                    if kernel.input_schema != g.nodes[*input].schema
                        || kernel.output_schema != n.schema
                        || kernel.filter.is_some()
                        || !matches!(kernel.source, SourcePlan::Singleton)
                    {
                        return Err(Error::validation("change aggregate typed ports mismatch"));
                    }
                    AggregateSpec::from_plan(kernel)?;
                }
                ChangeOp::Source { .. } => {}
            }
        }
        Ok(())
    }
    pub fn program(&self) -> &ChangeProgram {
        &self.program
    }
    pub(crate) fn flow_cuts(&self) -> Option<&ProgramFlows> {
        self.flows.as_ref()
    }
    pub fn idle(&self) -> bool {
        !self.failed
            && self.work.is_empty()
            && self.operators.iter().flatten().all(|o| match o {
                Operator::Join(j) => j.idle(),
                Operator::Aggregate(a) => a.idle(),
            })
    }
    pub fn complete(&self) -> bool {
        self.idle() && self.ports.iter().all(|p| p.ended)
    }
    pub fn emitted(&self) -> u64 {
        self.emitted
    }
    pub(crate) fn output_tally(&self) -> &ChangeTally {
        &self.outputs[self.program.root]
    }
    pub fn port_cuts(&self) -> &[PortCut] {
        &self.ports
    }
    fn schedule(&mut self, w: Work) -> Result<()> {
        let n = cost(&w);
        if self.work_bytes + n > self.work_budget {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "change graph pending work exceeds budget",
            ));
        }
        self.work_bytes += n;
        self.work.push(w);
        Ok(())
    }
    pub fn push(
        &mut self,
        port: usize,
        sequence: u64,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation("change graph has pending or failed work"));
        }
        let result = self.begin(port, sequence, change, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn begin(
        &mut self,
        port: usize,
        sequence: u64,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        cancelled(control)?;
        let descriptor = self
            .program
            .ports
            .get(port)
            .ok_or_else(|| Error::validation("unknown change source port"))?;
        let cut = &self.ports[port];
        if cut.ended
            || cut.sequence.checked_add(1) != Some(sequence)
            || descriptor.mode == ChangelogMode::Append && change.op != RowOp::Insert
        {
            return Err(Error::validation(
                "change source sequence/mode or EOF violation",
            ));
        }
        let node = descriptor.node;
        validate_row(&change.row, &self.program.nodes[node].schema)?;
        if row_bytes(&change.row) > self.work_budget / 2 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "change source row exceeds work budget",
            ));
        }
        if let Some(flows) = &mut self.flows {
            flows.inputs[port].observe(&change)?;
        }
        let change = self.ledger.push(port, &change, control)?;
        self.ports[port].tally.observe(&change)?;
        self.ports[port].sequence = sequence;
        self.schedule(Work::Emit { node, change })
    }
    pub fn end(&mut self, port: usize, sequence: u64) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation(
                "change graph cannot end a port with pending work",
            ));
        }
        let p = self
            .ports
            .get_mut(port)
            .ok_or_else(|| Error::validation("unknown EOF source port"))?;
        if p.sequence != sequence {
            return Err(Error::validation("EOF differs from the source sequence"));
        }
        p.ended = true;
        Ok(())
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        if self.failed {
            return Err(Error::validation("change graph attempt has failed"));
        }
        let result = self.poll(control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn poll(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        for _ in 0..128 {
            cancelled(control)?;
            let Some(work) = self.work.pop() else {
                return Ok(None);
            };
            self.work_bytes -= cost(&work);
            match work {
                Work::Poll { node } => {
                    let op = self.operators[node]
                        .as_mut()
                        .ok_or_else(|| Error::validation("change poll has no state owner"))?;
                    let (output, idle) = match op {
                        Operator::Join(j) => {
                            let c = j.next(control)?;
                            (c, j.idle())
                        }
                        Operator::Aggregate(a) => {
                            let c = a.next(control)?;
                            (c, a.idle())
                        }
                    };
                    if !idle {
                        self.schedule(Work::Poll { node })?;
                    }
                    if let Some(change) = output {
                        self.schedule(Work::Emit { node, change })?;
                    } else if !idle {
                        return Ok(None);
                    }
                }
                Work::Emit { node, change } => {
                    validate_row(&change.row, &self.program.nodes[node].schema)?;
                    self.outputs[node].observe(&change)?;
                    let Some((parent, side)) = self.parents[node] else {
                        if let Some(flows) = &mut self.flows {
                            flows.output.observe(&change)?;
                        }
                        self.emitted = self.emitted.checked_add(1).ok_or_else(|| {
                            Error::validation("change graph emitted cursor overflow")
                        })?;
                        return Ok(Some(change));
                    };
                    self.inputs[parent][side].observe(&change)?;
                    match self.program.nodes[parent].op.clone() {
                        ChangeOp::Map { transform, .. } => {
                            if let Some(row) = map_row(&transform, &change.row, self.work_budget)? {
                                self.schedule(Work::Emit {
                                    node: parent,
                                    change: Change { op: change.op, row },
                                })?;
                            }
                        }
                        ChangeOp::Union { .. } => self.schedule(Work::Emit {
                            node: parent,
                            change,
                        })?,
                        ChangeOp::Join { .. } => {
                            let Some(Operator::Join(j)) = &mut self.operators[parent] else {
                                unreachable!()
                            };
                            j.push(
                                if side == 0 {
                                    JoinSide::Left
                                } else {
                                    JoinSide::Right
                                },
                                change,
                                control,
                            )?;
                            self.schedule(Work::Poll { node: parent })?;
                        }
                        ChangeOp::Aggregate { .. } => {
                            let Some(Operator::Aggregate(a)) = &mut self.operators[parent] else {
                                unreachable!()
                            };
                            a.push(change, control)?;
                            self.schedule(Work::Poll { node: parent })?;
                        }
                        ChangeOp::Source { .. } => {
                            return Err(Error::validation("change Source cannot have an input"));
                        }
                    }
                }
            }
        }
        Ok(None)
    }
    pub fn snapshot(
        &mut self,
        path: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<ChangeGraphSnapshot> {
        if !self.idle() {
            return Err(Error::validation(
                "change graph snapshot has pending transitions",
            ));
        }
        cancelled(control)?;
        let mut operators = BTreeMap::new();
        for (node, op) in self.operators.iter_mut().enumerate() {
            if let Some(op) = op {
                let dir = path.join(format!("change-node-{node}"));
                std::fs::create_dir_all(&dir).map_err(arrow_error)?;
                let snapshot = match op {
                    Operator::Join(j) => OperatorSnapshot::Join(j.snapshot(&dir, id, control)?),
                    Operator::Aggregate(a) => {
                        OperatorSnapshot::Aggregate(a.snapshot(&dir, id, control)?)
                    }
                };
                operators.insert(node, snapshot);
            }
        }
        let dir = path.join("change-sources");
        std::fs::create_dir_all(&dir).map_err(arrow_error)?;
        let ledger = self.ledger.snapshot(&dir, id, control)?;
        Ok(ChangeGraphSnapshot {
            version: self.snapshot_version,
            spec_sha256: self.identity.clone(),
            ports: self.ports.clone(),
            inputs: self.inputs.clone(),
            outputs: self.outputs.clone(),
            emitted: self.emitted,
            operators,
            ledger,
            flows: self.flows.clone(),
        })
    }
    pub fn materialized_rows(
        &mut self,
        emit: &mut dyn FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation(
                "materialized result needs a complete graph boundary",
            ));
        }
        self.visit_rows(self.program.root, emit, control)
    }
    fn visit_rows(
        &mut self,
        node: usize,
        emit: &mut dyn FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        cancelled(control)?;
        match self.program.nodes[node].op.clone() {
            ChangeOp::Source { port } => self.ledger.scan(
                |p, row, n| if p == port { emit(row, n) } else { Ok(()) },
                control,
            ),
            ChangeOp::Map { input, transform } => {
                let budget = self.work_budget;
                self.visit_rows(
                    input,
                    &mut |row, n| {
                        if let Some(row) = map_row(&transform, row, budget)? {
                            emit(&row, n)?;
                        }
                        Ok(())
                    },
                    control,
                )
            }
            ChangeOp::Union { left, right } => {
                self.visit_rows(left, emit, control)?;
                self.visit_rows(right, emit, control)
            }
            ChangeOp::Join { .. } => {
                let Some(Operator::Join(j)) = &mut self.operators[node] else {
                    unreachable!()
                };
                j.audit(|_, _, _| Ok(()), emit, control)
            }
            ChangeOp::Aggregate { .. } => {
                let Some(Operator::Aggregate(a)) = &mut self.operators[node] else {
                    unreachable!()
                };
                a.audit(|_, _| Ok(()), emit, control)
            }
        }
    }
    fn validate_cut(
        &mut self,
        s: &ChangeGraphSnapshot,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        let mut source = vec![ChangeTally::default(); self.ports.len()];
        let graph = &self.program;
        let limit = self.work_budget;
        self.ledger.scan(
            |port, row, n| {
                let p = graph
                    .ports
                    .get(port)
                    .ok_or_else(|| Error::validation("source ledger has no graph port"))?;
                validate_row(row, &graph.nodes[p.node].schema)?;
                if row_bytes(row) > limit / 2 {
                    return Err(Error::validation(
                        "source ledger row exceeds graph work budget",
                    ));
                }
                source[port].record(true, row, n)
            },
            control,
        )?;
        for (port, p) in self.ports.iter().enumerate() {
            if p.sequence != p.tally.total()?
                || !p.tally.same_live(&source[port])?
                || p.tally != self.outputs[self.program.ports[port].node]
                || self.program.ports[port].mode == ChangelogMode::Append && p.tally.removed != 0
            {
                return Err(Error::validation(
                    "source vector disagrees with its ledger/cursor",
                ));
            }
        }
        for id in 0..self.program.nodes.len() {
            cancelled(control)?;
            let children = self.program.nodes[id].op.inputs();
            if self.inputs[id].len() != children.len() {
                return Err(Error::validation("change graph input tally arity mismatch"));
            }
            self.outputs[id].live()?;
            self.outputs[id].total()?;
            for (side, child) in children.into_iter().enumerate() {
                if self.inputs[id][side] != self.outputs[child] {
                    return Err(Error::validation("change graph edge cuts disagree"));
                }
            }
            if let Some(op) = &mut self.operators[id] {
                let mut output = ChangeTally::default();
                match op {
                    Operator::Join(j) => {
                        let mut inputs = [ChangeTally::default(), ChangeTally::default()];
                        j.audit(
                            |side, row, n| inputs[side.index()].record(true, row, n),
                            |row, n| output.record(true, row, n),
                            control,
                        )?;
                        let Some(OperatorSnapshot::Join(snapshot)) = s.operators.get(&id) else {
                            unreachable!()
                        };
                        if snapshot.emitted != self.outputs[id].total()?
                            || !output.same_live(&self.outputs[id])?
                        {
                            return Err(Error::validation(
                                "Join output state belongs to another graph cut",
                            ));
                        }
                        for (side, input) in inputs.iter().enumerate() {
                            if !input.same_live(&self.inputs[id][side])?
                                || snapshot.sequences[side] != self.inputs[id][side].added
                            {
                                return Err(Error::validation(
                                    "Join input state belongs to another graph cut",
                                ));
                            }
                        }
                    }
                    Operator::Aggregate(a) => {
                        let mut input = ChangeTally::default();
                        a.audit(
                            |row, n| input.record(true, row, n),
                            |row, n| output.record(true, row, n),
                            control,
                        )?;
                        let Some(OperatorSnapshot::Aggregate(snapshot)) = s.operators.get(&id)
                        else {
                            unreachable!()
                        };
                        if snapshot.processed != self.inputs[id][0].total()?
                            || snapshot.emitted != self.outputs[id].total()?
                            || !input.same_live(&self.inputs[id][0])?
                            || !output.same_live(&self.outputs[id])?
                        {
                            return Err(Error::validation(
                                "aggregate state belongs to another graph cut",
                            ));
                        }
                    }
                }
            }
            let mut actual = ChangeTally::default();
            self.visit_rows(id, &mut |row, n| actual.record(true, row, n), control)?;
            if !actual.same_live(&self.outputs[id])? {
                return Err(Error::validation(
                    "relation output multiset disagrees with graph cut",
                ));
            }
        }
        if self.emitted != self.outputs[self.program.root].total()? {
            return Err(Error::validation(
                "graph output cursor disagrees with root cut",
            ));
        }
        Ok(())
    }
    pub fn stats(&self) -> Result<StateStats> {
        let mut result = self.ledger.stats()?;
        for op in self.operators.iter().flatten() {
            let s = match op {
                Operator::Join(j) => j.stats()?,
                Operator::Aggregate(a) => a.stats()?,
            };
            result.entries = result.entries.saturating_add(s.entries);
            result.logical_bytes = result.logical_bytes.saturating_add(s.logical_bytes);
            result.disk_bytes = result.disk_bytes.saturating_add(s.disk_bytes);
            result.cache_bytes = result.cache_bytes.saturating_add(s.cache_bytes);
        }
        Ok(result)
    }
}

/// The external-Source graph retains its v1 component snapshot and full identity.
/// Connector-free programs use a different snapshot version and digest domain.
pub struct ChangeGraphRuntime {
    graph: ChangeGraph,
    inner: ChangeProgramRuntime,
}
impl ChangeGraphRuntime {
    pub fn open(
        graph: ChangeGraph,
        config: &SessionConfig,
        working: Option<&Path>,
        saved: Option<&ChangeGraphSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        graph.validate()?;
        let identity = graph_fingerprint(&graph)?;
        let inner = ChangeProgramRuntime::open_profile(
            graph.program(),
            config,
            working,
            saved,
            control,
            (1, identity),
        )?;
        Ok(Self { graph, inner })
    }
    pub(crate) fn validate_types(g: &ChangeGraph) -> Result<()> {
        ChangeProgramRuntime::validate_types(&g.program())
    }
    pub fn graph(&self) -> &ChangeGraph {
        &self.graph
    }
    pub fn idle(&self) -> bool {
        self.inner.idle()
    }
    pub fn complete(&self) -> bool {
        self.inner.complete()
    }
    pub fn emitted(&self) -> u64 {
        self.inner.emitted()
    }
    pub fn port_cuts(&self) -> &[PortCut] {
        self.inner.port_cuts()
    }
    pub fn push(
        &mut self,
        port: usize,
        sequence: u64,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        self.inner.push(port, sequence, change, control)
    }
    pub fn end(&mut self, port: usize, sequence: u64) -> Result<()> {
        self.inner.end(port, sequence)
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        self.inner.next(control)
    }
    pub fn snapshot(
        &mut self,
        path: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<ChangeGraphSnapshot> {
        self.inner.snapshot(path, id, control)
    }
    pub(crate) fn materialized_rows(
        &mut self,
        emit: &mut dyn FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        self.inner.materialized_rows(emit, control)
    }
    pub fn stats(&self) -> Result<StateStats> {
        self.inner.stats()
    }
}

#[cfg(test)]
mod flow_tests {
    use super::*;
    #[test]
    fn wire_history_preserves_opcode_and_signed_zero_beyond_sql_balances() {
        let mut negative = ChangeFlow::default();
        let mut positive = ChangeFlow::default();
        let mut update = ChangeFlow::default();
        negative
            .observe(&Change {
                op: RowOp::Insert,
                row: vec![Value::Float(-0.0)],
            })
            .unwrap();
        positive
            .observe(&Change {
                op: RowOp::Insert,
                row: vec![Value::Float(0.0)],
            })
            .unwrap();
        update
            .observe(&Change {
                op: RowOp::UpdateAfter,
                row: vec![Value::Float(0.0)],
            })
            .unwrap();
        assert_ne!(negative, positive);
        assert_ne!(positive, update);
        let mut a = ChangeTally::default();
        let mut b = ChangeTally::default();
        a.observe(&Change {
            op: RowOp::Insert,
            row: vec![Value::Float(-0.0)],
        })
        .unwrap();
        b.observe(&Change {
            op: RowOp::Insert,
            row: vec![Value::Float(0.0)],
        })
        .unwrap();
        assert_eq!(a, b);
    }
}
