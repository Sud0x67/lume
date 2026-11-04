//! One independently restorable Compute task. It consumes bounded mixed frames,
//! streams outputs, prepares state, and holds input until a matching durable
//! global release token. Deployment/HTTP lifecycle is composed outside this type.
use crate::{
    change_channel::ChangeChannel,
    stage_input::{StageEvent, StageInputs},
    stage_wire::Placement,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_graph::ChangeProgramRuntime,
    change_stages_checkpoint::{Decision, Round, Spec, StagePrepared},
    change_stages_commit::CommittedRound,
    change_stages_output::{Output, StageOutput},
};
use std::{path::Path, sync::Arc};

pub trait StageEmitter {
    fn change(
        &mut self,
        position: u64,
        change: &Change,
        control: &dyn ExecutionControl,
    ) -> Result<()>;
    fn boundary(&mut self, position: u64, control: &dyn ExecutionControl) -> Result<()>;
}
impl StageEmitter for Arc<ChangeChannel> {
    fn change(
        &mut self,
        position: u64,
        change: &Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        self.data(position, std::slice::from_ref(change), false, control)
    }
    fn boundary(&mut self, position: u64, control: &dyn ExecutionControl) -> Result<()> {
        ChangeChannel::boundary(self, position, control)
    }
}
impl StageEmitter for StageOutput {
    fn change(&mut self, _: u64, change: &Change, _: &dyn ExecutionControl) -> Result<()> {
        self.write(change)
    }
    fn boundary(&mut self, _: u64, _: &dyn ExecutionControl) -> Result<()> {
        Ok(())
    }
}
pub use crate::stage_wire::PreparedCompute;
struct Held {
    prepared: PreparedCompute,
    round: Round,
    initial: bool,
}
pub struct StageCompute {
    spec: Spec,
    placement: Placement,
    stage: ChangeStage,
    runtime: ChangeProgramRuntime,
    inputs: StageInputs,
    floor: u64,
    initial_identity: String,
    restoring: bool,
    active: Option<Round>,
    held: Option<Held>,
    last_release: Option<(u64, String)>,
    failed: bool,
    terminal: bool,
}
fn error(s: &str) -> Error {
    Error::validation(s)
}
fn mark(round: &Round) -> Result<InputBarrier> {
    let command = round.command()?;
    Ok(InputBarrier {
        epoch: round.epoch,
        purpose: match command.kind {
            SnapshotKind::Checkpoint => BarrierPurpose::Checkpoint,
            SnapshotKind::Savepoint => BarrierPurpose::Savepoint,
            SnapshotKind::Stop => BarrierPurpose::Stop,
            SnapshotKind::Final => return Err(error("Final is not an input Barrier")),
        },
        correlation_id: command.correlation_id,
    })
}
impl StageCompute {
    pub fn open(
        spec: Spec,
        stage: usize,
        placement: Placement,
        directory: &Path,
        saved: Option<&Decision>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        let graph = spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let descriptor = layout
            .stages
            .get(stage)
            .ok_or_else(|| error("unknown Compute stage"))?
            .clone();
        let total_inputs = layout.stages.iter().map(|s| s.inputs.len()).sum::<usize>();
        let mut config = spec.config()?;
        let input_budget = config.memory_limit_bytes / 8 / total_inputs;
        let inputs = StageInputs::new(&spec, stage, &placement, saved, input_budget)?;
        config.memory_limit_bytes = config.memory_limit_bytes / 4 * 3 / layout.stages.len();
        config.state.cache_bytes = config.state.cache_bytes.min(config.memory_limit_bytes / 4);
        let runtime = ChangeProgramRuntime::open(
            descriptor.program.clone(),
            &config,
            Some(directory),
            saved.map(|d| &d.stages[stage].state),
            control,
        )?;
        let initial_identity = match saved {
            Some(d) => d.round.fingerprint(&d.spec)?,
            None => Round::new(
                1,
                &SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None,
                },
                placement.coordinator_id.clone(),
                placement.participants.clone(),
            )
            .fingerprint(&spec)?,
        };
        Ok(Self {
            spec,
            placement,
            stage: descriptor,
            runtime,
            inputs,
            floor: saved.map_or(1, |d| d.round.epoch),
            initial_identity,
            restoring: saved.is_some(),
            active: None,
            held: None,
            last_release: None,
            failed: false,
            terminal: false,
        })
    }
    pub fn inputs(&self) -> &StageInputs {
        &self.inputs
    }
    pub fn emitted(&self) -> u64 {
        self.runtime.emitted()
    }
    pub fn terminal(&self) -> bool {
        self.terminal
    }
    pub fn complete(&self) -> bool {
        !self.failed && self.runtime.complete() && self.inputs.ended()
    }
    pub fn metrics(&self) -> Result<Metrics> {
        let stats = self.runtime.stats()?;
        let input_rows = self.runtime.port_cuts().iter().try_fold(0u64, |n, p| {
            n.checked_add(p.sequence)
                .ok_or_else(|| error("Compute metric input count overflow"))
        })?;
        Ok(Metrics {
            input_rows,
            output_rows: self.runtime.emitted(),
            state_bytes: stats.cache_bytes,
            state_logical_bytes: stats.logical_bytes,
            state_disk_bytes: stats.disk_bytes,
            ..Default::default()
        })
    }
    pub fn result(
        &mut self,
        decision: &Decision,
        control: &dyn ExecutionControl,
    ) -> Result<ExecutionResult> {
        let graph = self.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        if self.stage.id != layout.root {
            return Ok(ExecutionResult {
                stopped: decision.round.kind == "stop",
                schema: vec![],
                rows: vec![],
                metrics: self.metrics()?,
                output_files: vec![],
                preview_truncated: false,
            });
        }
        if decision.spec.fingerprint()? != self.spec.fingerprint()?
            || decision.output()?.flow.count != self.runtime.emitted()
        {
            return Err(error("Compute result belongs to another global decision"));
        }
        let mut rows = vec![];
        let mut bytes = 0usize;
        let budget =
            (self.spec.config()?.memory_limit_bytes / 16).min(crate::protocol::QUEUE_BYTES / 16);
        let mut truncated = false;
        self.runtime.materialized_rows(
            &mut |r, n| {
                let size = r
                    .iter()
                    .map(|v| match v {
                        Value::String(s) => 32 + s.len(),
                        _ => 32,
                    })
                    .sum::<usize>();
                for _ in 0..n {
                    if rows.len() >= 10000 || bytes.saturating_add(size) > budget {
                        truncated = true;
                        break;
                    }
                    bytes += size;
                    rows.push(r.to_vec());
                }
                Ok(())
            },
            control,
        )?;
        let stats = self.runtime.stats()?;
        Ok(ExecutionResult {
            stopped: decision.round.kind == "stop",
            schema: graph.nodes[graph.root].schema.clone(),
            rows,
            metrics: Metrics {
                input_rows: decision.source_cut()?.input_rows,
                output_rows: self.runtime.emitted(),
                state_bytes: stats.cache_bytes,
                state_logical_bytes: stats.logical_bytes,
                state_disk_bytes: stats.disk_bytes,
                ..Default::default()
            },
            output_files: decision
                .output()?
                .files
                .iter()
                .map(|f| f.path.clone())
                .collect(),
            preview_truncated: truncated,
        })
    }
    fn check(&self, control: &dyn ExecutionControl) -> Result<()> {
        if self.failed || self.terminal {
            return Err(error("Compute attempt has failed or is terminal"));
        }
        if control.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "staged Compute cancelled"));
        }
        Ok(())
    }
    pub fn accept(
        &mut self,
        port: usize,
        bytes: &[u8],
        output: &mut dyn StageEmitter,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        let result = self.accept_inner(port, bytes, output, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn accept_inner(
        &mut self,
        port: usize,
        bytes: &[u8],
        output: &mut dyn StageEmitter,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        self.check(control)?;
        let received = self.inputs.accept(port, bytes)?;
        if matches!(received, StageEvent::Replay) {
            return Ok(());
        }
        if self.held.is_some() {
            return Err(error("Compute input advances while global prepare is held"));
        }
        match received {
            StageEvent::Data { event, changes } => {
                for change in changes {
                    let seq = self.runtime.port_cuts()[port]
                        .sequence
                        .checked_add(1)
                        .ok_or_else(|| error("Compute input sequence overflow"))?;
                    self.runtime.push(port, seq, change, control)?;
                    while !self.runtime.idle() {
                        if let Some(change) = self.runtime.next(control)? {
                            output.change(self.runtime.emitted(), &change, control)?;
                        }
                    }
                }
                if event.batch_last {
                    output.boundary(self.runtime.emitted(), control)?;
                }
                self.inputs.applied(port)?;
            }
            StageEvent::Control(event) => match event.kind {
                InputEventKind::Ready | InputEventKind::Barrier(_) => {}
                InputEventKind::TransitionEnd => {
                    output.boundary(self.runtime.emitted(), control)?;
                    self.inputs.applied(port)?;
                }
                InputEventKind::End => {
                    self.runtime
                        .end(port, self.runtime.port_cuts()[port].sequence)?;
                    self.inputs.applied(port)?;
                }
                InputEventKind::Progress => self.inputs.applied(port)?,
                _ => return Err(error("unsupported staged Compute event")),
            },
            StageEvent::Replay => unreachable!(),
        }
        Ok(())
    }
    /// A round may be queued while initial Ready remains held. This enables
    /// Source Stop2 to be installed before releasing the zero/restore cut.
    pub fn expect_round(&mut self, round: Round) -> Result<()> {
        if self.failed || self.terminal || !self.placement.matches(&round) {
            return Err(error(
                "Compute Barrier belongs to another placement/attempt",
            ));
        }
        round.fingerprint(&self.spec)?;
        if let Some(active) = &self.active {
            return if active.fingerprint(&self.spec)? == round.fingerprint(&self.spec)? {
                Ok(())
            } else {
                Err(error("overlapping Compute Barrier rounds"))
            };
        }
        if self.floor.checked_add(1) != Some(round.epoch) {
            return Err(error("unexpected Compute Barrier epoch"));
        }
        self.inputs.expect_barrier(&mark(&round)?)?;
        self.active = Some(round);
        Ok(())
    }
    pub fn prepare_initial(
        &mut self,
        directory: &Path,
        output: Option<Output>,
        control: &dyn ExecutionControl,
    ) -> Result<PreparedCompute> {
        if self.restoring {
            return Err(error("restored Ready reconciles its existing decision"));
        }
        let round = Round::new(
            1,
            &SnapshotCommand {
                kind: SnapshotKind::Checkpoint,
                correlation_id: None,
            },
            self.placement.coordinator_id.clone(),
            self.placement.participants.clone(),
        );
        self.prepare(round, true, directory, output, control)
    }
    pub fn prepare_barrier(
        &mut self,
        directory: &Path,
        output: Option<Output>,
        control: &dyn ExecutionControl,
    ) -> Result<PreparedCompute> {
        let round = self
            .active
            .clone()
            .ok_or_else(|| error("Compute has no global Barrier round"))?;
        self.prepare(round, false, directory, output, control)
    }
    pub fn prepare_final(
        &mut self,
        round: Round,
        directory: &Path,
        output: Option<Output>,
        control: &dyn ExecutionControl,
    ) -> Result<PreparedCompute> {
        if round.kind != "final"
            || !self.placement.matches(&round)
            || self.floor.checked_add(1) != Some(round.epoch)
            || self.active.is_some()
        {
            return Err(error("invalid Compute Final round"));
        }
        self.prepare(round, false, directory, output, control)
    }
    fn prepare(
        &mut self,
        round: Round,
        initial: bool,
        directory: &Path,
        output: Option<Output>,
        control: &dyn ExecutionControl,
    ) -> Result<PreparedCompute> {
        self.check(control)?;
        let fingerprint = round.fingerprint(&self.spec)?;
        if let Some(held) = &self.held {
            if held.round.fingerprint(&self.spec)? != fingerprint {
                return Err(error("Compute already prepared another round"));
            }
            if serde_json::to_vec(&held.prepared.stage.output).map_err(|e| error(&e.to_string()))?
                != serde_json::to_vec(&output).map_err(|e| error(&e.to_string()))?
            {
                return Err(error("Compute prepare retry changed its output"));
            }
            return Ok(held.prepared.clone());
        }
        if initial {
            if !self.inputs.initial_ready()
                || self.runtime.emitted() != 0
                || self.runtime.port_cuts().iter().any(|c| c.sequence != 0)
            {
                return Err(error("initial Compute prepare requires held zero Ready"));
            }
        } else if round.kind == "final" {
            if !self.complete() {
                return Err(error("Compute Final requires every input EOF"));
            }
        } else if !self.inputs.aligned() || self.inputs.aligned_barrier()? != mark(&round)? {
            return Err(error("Compute snapshot requires all matching Barriers"));
        }
        let graph = self.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        if output.is_some() != (self.stage.id == layout.root) {
            return Err(error("only root Compute prepares output"));
        }
        let positions = self.inputs.positions()?;
        for (cut, (position, ended)) in self.runtime.port_cuts().iter().zip(positions) {
            if cut.sequence != position || cut.ended != ended {
                return Err(error("Compute program and input gate cuts differ"));
            }
        }
        let state = match self.runtime.snapshot(directory, round.epoch, control) {
            Ok(s) => s,
            Err(e) => {
                self.failed = true;
                return Err(e);
            }
        };
        let sources = self.inputs.source_prepares(&self.spec, &round)?;
        let stage = StagePrepared {
            round_sha256: fingerprint,
            participant: self.placement.participants[graph.ports.len() + self.stage.id].clone(),
            state,
            output,
        };
        let prepared = PreparedCompute {
            epoch: round.epoch,
            stage,
            sources,
        };
        self.held = Some(Held {
            prepared: prepared.clone(),
            round,
            initial,
        });
        Ok(prepared)
    }
    /// The opaque token is minted only after durable global publication,
    /// external root commit and all fallible coordinator callbacks succeed.
    pub fn release(&mut self, token: &CommittedRound) -> Result<()> {
        if self.failed {
            return Err(error("failed Compute cannot release input"));
        }
        if self
            .last_release
            .as_ref()
            .is_some_and(|(epoch, fp)| *epoch == token.epoch() && fp == token.round_sha256())
        {
            return Ok(());
        }
        if self.inputs.initial_ready() && self.restoring {
            if token.epoch() != self.floor || token.round_sha256() != self.initial_identity {
                return Err(error("Compute restore release names another decision"));
            }
            self.inputs.release_ready()?;
            self.restoring = false;
        } else {
            let held = self
                .held
                .as_ref()
                .ok_or_else(|| error("Compute release has no prepared cut"))?;
            if token.epoch() != held.round.epoch
                || token.round_sha256() != held.prepared.stage.round_sha256
            {
                return Err(error("Compute release does not match prepared round"));
            }
            if held.initial {
                self.inputs.release_ready()?;
            } else if held.round.kind == "final" {
                self.terminal = true;
            } else {
                self.inputs.release_barrier(&mark(&held.round)?)?;
                self.active = None;
                if held.round.kind == "stop" {
                    self.terminal = true;
                }
            }
            self.floor = token.epoch();
            self.held = None;
        }
        self.last_release = Some((token.epoch(), token.round_sha256().into()));
        Ok(())
    }
}
