//! Multiple connector-free programs, drained across explicit Compute edges.
//! This component cut is not a SQL job decision or a deployment protocol.
use crate::{
    change_graph::{self, ChangeGraphSnapshot, ChangeProgramRuntime, PortCut},
    columnar::arrow_error,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeStagesSnapshot {
    pub version: u32,
    pub spec_sha256: String,
    pub stages: Vec<ChangeGraphSnapshot>,
}
impl ChangeStagesSnapshot {
    /// Assemble independently exported programs into a canonical component cut.
    /// Full state/edge validation still runs on open; no caller-supplied layout
    /// or source plan can override the canonical compiler output.
    pub fn assemble(graph: &ChangeGraph, stages: Vec<ChangeGraphSnapshot>) -> Result<Self> {
        let layout = ChangeStages::compile(graph)?;
        if stages.len() != layout.stages.len() {
            return Err(Error::validation("missing/extra prepared stage state"));
        }
        Ok(Self {
            version: 1,
            spec_sha256: identity(graph, &layout)?,
            stages,
        })
    }
}
enum Work {
    Poll(usize),
    Deliver(usize, usize, Change),
}
pub struct ChangeStagesRuntime {
    layout: ChangeStages,
    programs: Vec<ChangeProgramRuntime>,
    sources: Vec<(usize, usize)>,
    consumers: Vec<Option<(usize, usize)>>,
    work: Vec<Work>,
    identity: String,
    failed: bool,
}
fn check(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        return Err(Error::new(
            ErrorCode::Cancelled,
            "stage execution cancelled",
        ));
    }
    Ok(())
}
fn identity(graph: &ChangeGraph, stages: &ChangeStages) -> Result<String> {
    let descriptor = stages.stages.iter().map(|s|serde_json::json!({
        "id":s.id,"root":s.global_root,"nodes":s.global_nodes,"owned":s.owned,
        "inputs":s.inputs.iter().map(|i|match i {ChangeStageInput::Source(p)=>serde_json::json!({"source":p}),ChangeStageInput::Stage(p)=>serde_json::json!({"stage":p})}).collect::<Vec<_>>()
    })).collect::<Vec<_>>();
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(
                1u32,
                "change_stages",
                change_graph::graph_fingerprint(graph)?,
                descriptor
            ))
            .map_err(arrow_error)?
        )
    ))
}
impl ChangeStagesRuntime {
    pub fn open(
        graph: &ChangeGraph,
        config: &SessionConfig,
        directory: &Path,
        saved: Option<&ChangeStagesSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        check(control)?;
        let layout = ChangeStages::compile(graph)?;
        let identity = identity(graph, &layout)?;
        if saved.is_some_and(|s| {
            s.version != 1 || s.spec_sha256 != identity || s.stages.len() != layout.stages.len()
        }) {
            return Err(Error::validation(
                "stage cut does not belong to this query/topology",
            ));
        }
        // Per-program budgets sum to the caller's total. The individual kernel
        // retains its own ledger, state, expression and pending-work limits.
        let mut config = config.clone();
        config.memory_limit_bytes /= layout.stages.len();
        config.state.cache_bytes = config.state.cache_bytes.min(config.memory_limit_bytes / 4);
        let mut sources = vec![None; graph.ports.len()];
        let mut consumers = vec![None; layout.stages.len()];
        let mut programs = vec![];
        for s in &layout.stages {
            let path = directory.join(format!("stage-{}", s.id));
            for (port, input) in s.inputs.iter().enumerate() {
                let entry = match input {
                    ChangeStageInput::Source(p) => &mut sources[*p],
                    ChangeStageInput::Stage(p) => &mut consumers[*p],
                };
                if entry.replace((s.id, port)).is_some() {
                    return Err(Error::validation("stage input has multiple consumers"));
                }
            }
            programs.push(ChangeProgramRuntime::open(
                s.program.clone(),
                &config,
                Some(&path),
                saved.map(|c| &c.stages[s.id]),
                control,
            )?);
        }
        let sources = sources
            .into_iter()
            .map(|s| s.ok_or_else(|| Error::validation("stage plan lost an external source")))
            .collect::<Result<Vec<_>>>()?;
        let result = Self {
            layout,
            programs,
            sources,
            consumers,
            work: vec![],
            identity,
            failed: false,
        };
        result.validate_edges()?;
        if let Some(saved) = saved {
            validate_tallies(&result.layout, &saved.stages)?;
        }
        Ok(result)
    }
    pub fn layout(&self) -> &ChangeStages {
        &self.layout
    }
    pub fn idle(&self) -> bool {
        !self.failed && self.work.is_empty() && self.programs.iter().all(|p| p.idle())
    }
    pub fn complete(&self) -> bool {
        self.idle() && self.programs.iter().all(|p| p.complete())
    }
    pub fn port_cuts(&self) -> Vec<PortCut> {
        self.sources
            .iter()
            .map(|(s, p)| self.programs[*s].port_cuts()[*p].clone())
            .collect()
    }
    pub fn emitted(&self) -> u64 {
        self.programs[self.layout.root].emitted()
    }
    pub fn push(
        &mut self,
        source: usize,
        sequence: u64,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation("stage input has pending/failed work"));
        }
        let (stage, port) = *self
            .sources
            .get(source)
            .ok_or_else(|| Error::validation("unknown external stage input"))?;
        let result = self.programs[stage].push(port, sequence, change, control);
        if result.is_err() {
            self.failed = true;
        }
        result?;
        self.work.push(Work::Poll(stage));
        Ok(())
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        self.next_via(&mut |_, _, _, change| Ok(change), control)
    }
    pub fn next_via(
        &mut self,
        transfer: &mut dyn FnMut(usize, usize, &Schema, Change) -> Result<Change>,
        control: &dyn ExecutionControl,
    ) -> Result<Option<Change>> {
        if self.failed {
            return Err(Error::validation("stage execution has failed"));
        }
        let result = self.poll(transfer, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn poll(
        &mut self,
        transfer: &mut dyn FnMut(usize, usize, &Schema, Change) -> Result<Change>,
        control: &dyn ExecutionControl,
    ) -> Result<Option<Change>> {
        for _ in 0..128 {
            check(control)?;
            let Some(work) = self.work.pop() else {
                return Ok(None);
            };
            match work {
                Work::Poll(stage) => {
                    let change = self.programs[stage].next(control)?;
                    if !self.programs[stage].idle() {
                        self.work.push(Work::Poll(stage));
                    }
                    if let Some(change) = change {
                        if let Some((consumer, port)) = self.consumers[stage] {
                            self.work.push(Work::Deliver(consumer, port, change));
                        } else if stage == self.layout.root {
                            return Ok(Some(change));
                        } else {
                            return Err(Error::validation("stage output has no consumer"));
                        }
                    }
                }
                Work::Deliver(stage, port, change) => {
                    let ChangeStageInput::Stage(producer) = self.layout.stages[stage].inputs[port]
                    else {
                        return Err(Error::validation(
                            "Compute transfer targets a raw Source port",
                        ));
                    };
                    let input = &self.layout.stages[stage].program.ports[port];
                    let schema = &self.layout.stages[stage].program.nodes[input.node].schema;
                    let change = transfer(producer, stage, schema, change)?;
                    let sequence = self.programs[stage].port_cuts()[port]
                        .sequence
                        .checked_add(1)
                        .ok_or_else(|| Error::validation("stage input sequence overflow"))?;
                    self.programs[stage].push(port, sequence, change, control)?;
                    self.work.push(Work::Poll(stage));
                }
            }
        }
        Ok(None)
    }
    pub fn end(&mut self, source: usize, sequence: u64) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation("stage EOF has pending/failed work"));
        }
        let (mut stage, port) = *self
            .sources
            .get(source)
            .ok_or_else(|| Error::validation("unknown external stage input"))?;
        self.programs[stage].end(port, sequence)?;
        while self.programs[stage].complete() {
            let Some((consumer, port)) = self.consumers[stage] else {
                break;
            };
            let emitted = self.programs[stage].emitted();
            self.programs[consumer].end(port, emitted)?;
            stage = consumer;
        }
        Ok(())
    }
    fn validate_edges(&self) -> Result<()> {
        for (producer, target) in self.consumers.iter().enumerate() {
            if let Some((consumer, port)) = target {
                let a = &self.programs[producer];
                let b = &self.programs[*consumer];
                let cut = &b.port_cuts()[*port];
                let output = a
                    .flow_cuts()
                    .ok_or_else(|| Error::validation("stage output has no wire history"))?;
                let input = b
                    .flow_cuts()
                    .ok_or_else(|| Error::validation("stage input has no wire history"))?;
                if a.emitted() != cut.sequence
                    || a.complete() != cut.ended
                    || output.output != input.inputs[*port]
                {
                    return Err(Error::validation(
                        "stage edge cursor/EOF cuts are not aligned",
                    ));
                }
            }
        }
        Ok(())
    }
    pub fn snapshot(
        &mut self,
        directory: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<ChangeStagesSnapshot> {
        if !self.idle() {
            return Err(Error::validation("stage snapshot has in-flight changes"));
        }
        self.validate_edges()?;
        let mut stages = vec![];
        for (i, p) in self.programs.iter_mut().enumerate() {
            stages.push(p.snapshot(&directory.join(format!("stage-{i}")), id, control)?);
        }
        validate_tallies(&self.layout, &stages)?;
        Ok(ChangeStagesSnapshot {
            version: 1,
            spec_sha256: self.identity.clone(),
            stages,
        })
    }
}
fn validate_tallies(layout: &ChangeStages, cuts: &[ChangeGraphSnapshot]) -> Result<()> {
    for s in &layout.stages {
        for (port, input) in s.inputs.iter().enumerate() {
            if let ChangeStageInput::Stage(producer) = input {
                let a = &cuts[*producer];
                let b = &cuts[s.id].ports[port];
                let output = a
                    .flows
                    .as_ref()
                    .ok_or_else(|| Error::validation("missing output flow cut"))?;
                let input = cuts[s.id]
                    .flows
                    .as_ref()
                    .ok_or_else(|| Error::validation("missing input flow cut"))?;
                if a.outputs[layout.stages[*producer].program.root] != b.tally
                    || a.emitted != b.sequence
                    || output.output != input.inputs[port]
                {
                    return Err(Error::validation(
                        "stage edge RowOp tallies belong to different cuts",
                    ));
                }
            }
        }
    }
    Ok(())
}
