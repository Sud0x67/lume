//! Drained keyed-stage graph cuts, with exact inter-stage history and live-state
//! reconciliation. Ownership is relocatable; network deployment is separate.
use crate::{
    change_graph::{self, PortCut},
    columnar::arrow_error,
    keyed_stage::{KeyedStageRuntime, KeyedStageSnapshot},
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyedStagesSnapshot {
    pub version: u32,
    pub profile: String,
    pub spec_sha256: String,
    pub stages: Vec<KeyedStageSnapshot>,
}
impl KeyedStagesSnapshot {
    /// Canonical independent preparation assembly. Full live-state and edge
    /// history checks still run through KeyedStagesRuntime::open.
    pub fn assemble(
        graph: &ChangeGraph,
        routing: KeyGroupLayout,
        stages: Vec<KeyedStageSnapshot>,
    ) -> Result<Self> {
        routing.validate()?;
        if stages.len() != ChangeStages::compile(graph)?.stages.len() {
            return Err(error("missing/extra prepared keyed stage"));
        }
        Ok(Self {
            version: 1,
            profile: "keyed_change_stages".into(),
            spec_sha256: identity(graph, routing)?,
            stages,
        })
    }
}
fn identity(graph: &ChangeGraph, routing: KeyGroupLayout) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(
                1u32,
                "keyed_change_stages",
                change_graph::graph_fingerprint(graph)?,
                routing.version,
                routing.groups
            ))
            .map_err(arrow_error)?
        )
    ))
}
enum Work {
    Poll(usize),
    Deliver(usize, usize, Change),
}
pub struct KeyedStagesRuntime {
    layout: ChangeStages,
    programs: Vec<KeyedStageRuntime>,
    sources: Vec<(usize, usize)>,
    consumers: Vec<Option<(usize, usize)>>,
    work: Vec<Work>,
    identity: String,
    failed: bool,
}
fn error(message: &str) -> Error {
    Error::validation(message)
}
fn check(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "keyed stages cancelled"))
    } else {
        Ok(())
    }
}
impl KeyedStagesRuntime {
    pub fn open(
        graph: &ChangeGraph,
        routing: KeyGroupLayout,
        config: &SessionConfig,
        directory: &Path,
        saved: Option<&KeyedStagesSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        check(control)?;
        routing.validate()?;
        let layout = ChangeStages::compile(graph)?;
        let identity = identity(graph, routing)?;
        if let Some(s) = saved
            && (s.version != 1
                || s.profile != "keyed_change_stages"
                || s.spec_sha256 != identity
                || s.stages.len() != layout.stages.len())
        {
            return Err(error("keyed stages snapshot profile/spec mismatch"));
        }
        let mut c = config.clone();
        c.memory_limit_bytes /= layout.stages.len();
        c.state.cache_bytes = c.state.cache_bytes.min(c.memory_limit_bytes / 4);
        let mut sources = vec![None; graph.ports.len()];
        let mut consumers = vec![None; layout.stages.len()];
        let mut programs = vec![];
        for stage in &layout.stages {
            for (port, origin) in stage.inputs.iter().enumerate() {
                let entry = match origin {
                    ChangeStageInput::Source(p) => &mut sources[*p],
                    ChangeStageInput::Stage(p) => &mut consumers[*p],
                };
                if entry.replace((stage.id, port)).is_some() {
                    return Err(error("keyed stage has shared consumers"));
                }
            }
            programs.push(KeyedStageRuntime::open(
                graph,
                stage.id,
                routing,
                &c,
                &directory.join(format!("stage-{}", stage.id)),
                saved.map(|s| &s.stages[stage.id]),
                control,
            )?);
        }
        let sources = sources
            .into_iter()
            .map(|s| s.ok_or_else(|| error("keyed stages lost a Source")))
            .collect::<Result<_>>()?;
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
        Ok(result)
    }
    pub fn idle(&self) -> bool {
        !self.failed && self.work.is_empty() && self.programs.iter().all(|p| p.idle())
    }
    pub fn complete(&self) -> bool {
        self.idle() && self.programs.iter().all(|p| p.complete())
    }
    pub fn layout(&self) -> &ChangeStages {
        &self.layout
    }
    pub fn stage(&self, id: usize) -> Result<&KeyedStageRuntime> {
        self.programs
            .get(id)
            .ok_or_else(|| error("unknown keyed stage"))
    }
    pub fn port_cuts(&self) -> Vec<PortCut> {
        self.sources
            .iter()
            .map(|(s, p)| self.programs[*s].port_cuts()[*p].clone())
            .collect()
    }
    pub fn stats(&self) -> Result<StateStats> {
        let mut result = StateStats::default();
        for g in &self.programs {
            let s = g.stats()?;
            result.entries = result.entries.saturating_add(s.entries);
            result.logical_bytes = result.logical_bytes.saturating_add(s.logical_bytes);
            result.disk_bytes = result.disk_bytes.saturating_add(s.disk_bytes);
            result.cache_bytes = result.cache_bytes.saturating_add(s.cache_bytes);
        }
        Ok(result)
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
            return Err(error("keyed stages input has pending/failed work"));
        }
        let (stage, port) = *self
            .sources
            .get(source)
            .ok_or_else(|| error("unknown keyed stages Source"))?;
        let result = self.programs[stage].push(port, sequence, change, control);
        if result.is_err() {
            self.failed = true;
        }
        result?;
        self.work.push(Work::Poll(stage));
        Ok(())
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        self.next_via(&mut |_, _, _, c| Ok(c), control)
    }
    pub fn next_via(
        &mut self,
        transfer: &mut dyn FnMut(usize, usize, &Schema, Change) -> Result<Change>,
        control: &dyn ExecutionControl,
    ) -> Result<Option<Change>> {
        if self.failed {
            return Err(error("keyed stages must restore after failure"));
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
                    let output = self.programs[stage].next(control)?;
                    if !self.programs[stage].idle() {
                        self.work.push(Work::Poll(stage));
                    }
                    if let Some(c) = output {
                        if let Some((consumer, port)) = self.consumers[stage] {
                            self.work.push(Work::Deliver(consumer, port, c));
                        } else if stage == self.layout.root {
                            return Ok(Some(c));
                        } else {
                            return Err(error("keyed output has no consumer"));
                        }
                    }
                }
                Work::Deliver(stage, port, c) => {
                    let ChangeStageInput::Stage(producer) = self.layout.stages[stage].inputs[port]
                    else {
                        return Err(error("keyed edge targets a raw Source"));
                    };
                    let input = &self.layout.stages[stage].program.ports[port];
                    let schema = &self.layout.stages[stage].program.nodes[input.node].schema;
                    let c = transfer(producer, stage, schema, c)?;
                    let sequence = self.programs[stage].port_cuts()[port]
                        .sequence
                        .checked_add(1)
                        .ok_or_else(|| error("keyed input sequence overflow"))?;
                    self.programs[stage].push(port, sequence, c, control)?;
                    self.work.push(Work::Poll(stage));
                }
            }
        }
        Ok(None)
    }
    pub fn end(
        &mut self,
        source: usize,
        sequence: u64,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(error("keyed EOF has pending or failed work"));
        }
        let (mut stage, port) = *self
            .sources
            .get(source)
            .ok_or_else(|| error("unknown keyed EOF Source"))?;
        self.programs[stage].end(port, sequence, control)?;
        while self.programs[stage].complete() {
            let Some((consumer, port)) = self.consumers[stage] else {
                break;
            };
            let emitted = self.programs[stage].emitted();
            self.programs[consumer].end(port, emitted, control)?;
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
                if a.emitted() != cut.sequence
                    || a.complete() != cut.ended
                    || a.output_flow() != &b.received()[*port]
                    || a.output_tally()? != cut.tally
                {
                    return Err(error("keyed stages edge histories are not aligned"));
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
    ) -> Result<KeyedStagesSnapshot> {
        if !self.idle() {
            return Err(error("keyed snapshot has in-flight changes"));
        }
        self.validate_edges()?;
        let mut stages = vec![];
        for (id_stage, p) in self.programs.iter_mut().enumerate() {
            stages.push(p.snapshot(&directory.join(format!("stage-{id_stage}")), id, control)?);
        }
        Ok(KeyedStagesSnapshot {
            version: 1,
            profile: "keyed_change_stages".into(),
            spec_sha256: self.identity.clone(),
            stages,
        })
    }
    pub fn materialized_rows(
        &mut self,
        emit: &mut dyn FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(error("keyed materialization has pending work"));
        }
        self.programs[self.layout.root].materialized_rows(emit, control)
    }
}
