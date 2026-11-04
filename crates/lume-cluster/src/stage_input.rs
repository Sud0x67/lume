//! Typed raw21/RowOp28 inputs with one task-local aligned gate. All mutations
//! are validated on clones before installing a frame; ACK is a separate action.
use crate::{
    change_channel::{ChangeReceiver, Received as Changes},
    channel::{Binding, FRAME_LIMIT, HEADER_LIMIT},
    stage_source::{RawReceiver, Received as Raw},
    stage_wire::Placement,
};
use lume_core::*;
use lume_engine::{
    change_stages_checkpoint::{Decision, Round, SourcePrepared, Spec},
    stream_state::StreamLeafCut,
};

#[derive(Clone)]
enum Receiver {
    Raw(Box<RawReceiver>),
    Changes(Box<ChangeReceiver>),
}
#[derive(Clone, Debug)]
pub enum StageEvent {
    Control(InputEvent),
    Data {
        event: InputEvent,
        changes: Vec<Change>,
    },
    Replay,
}
#[derive(Clone)]
pub struct StageInputs {
    placement: Option<Placement>,
    spec_identity: String,
    receivers: Vec<Receiver>,
    bindings: Vec<Binding>,
    origins: Vec<ChangeStageInput>,
    gate: InputGate,
    pending: Vec<Option<InputEvent>>,
    expected_ended: Vec<bool>,
    ended_ports: Vec<bool>,
    initial: bool,
    partial: Option<usize>,
    cursor: usize,
    budget: usize,
}
fn error(s: &str) -> Error {
    Error::validation(s)
}
impl StageInputs {
    pub fn new(
        spec: &Spec,
        stage: usize,
        placement: &Placement,
        saved: Option<&Decision>,
        budget: usize,
    ) -> Result<Self> {
        placement.validate(spec)?;
        let graph = spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let s = layout
            .stages
            .get(stage)
            .ok_or_else(|| error("unknown Compute stage"))?;
        if budget < 65536 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "staged input requires at least 64 KiB",
            ));
        }
        if let Some(d) = saved
            && (d.version != 1
                || d.profile != "sql_change_stages"
                || d.round.epoch == 0
                || d.spec.fingerprint()? != spec.fingerprint()?
                || d.sources.len() != graph.ports.len()
                || d.stages.len() != layout.stages.len())
        {
            return Err(error(
                "staged input restore belongs to another query/topology",
            ));
        }
        let prior = saved.map(|d| &d.stages[stage].state);
        if prior.is_some_and(|p| p.version != 2 || p.ports.len() != s.inputs.len()) {
            return Err(error("staged input requires matching program v2 ports"));
        }
        // The initial zero decision is prepared from held Ready frames. New
        // Source drivers start at floor1 and can queue Stop2 before Ready ACK.
        let floor = saved.map_or(1, |d| d.round.epoch);
        let mut receivers = vec![];
        let mut bindings = vec![];
        let mut kinds = vec![];
        let mut expected_ended = vec![];
        for (port, input) in s.inputs.iter().enumerate() {
            let producer = match input {
                ChangeStageInput::Source(p) => *p,
                ChangeStageInput::Stage(p) => graph.ports.len() + p,
            };
            let binding = placement.binding(spec, producer, graph.ports.len() + stage)?;
            let ended = prior.is_some_and(|p| p.ports[port].ended);
            expected_ended.push(ended);
            let receiver = match input {
                ChangeStageInput::Source(p) => {
                    let raw = &graph.ports[*p];
                    let expected = saved.map(|d| d.sources[*p].cut.clone());
                    if let Some(c) = &expected
                        && (prior.unwrap().ports[port].sequence != c.delivered || ended != c.ended)
                    {
                        return Err(error("staged raw restore differs from its program cursor"));
                    }
                    kinds.push((port as u32, InputPositionKind::SourceBatchEnd));
                    Receiver::Raw(Box::new(RawReceiver::new(
                        binding.clone(),
                        raw.source.clone(),
                        raw.path.clone(),
                        expected,
                        floor,
                        budget,
                    )?))
                }
                ChangeStageInput::Stage(_) => {
                    let input = &s.program.ports[port];
                    let schema = s.program.nodes[input.node].schema.clone();
                    kinds.push((port as u32, InputPositionKind::Changes));
                    Receiver::Changes(Box::new(ChangeReceiver::new(
                        binding.clone(),
                        schema,
                        input.mode.clone(),
                        prior.map_or(0, |p| p.ports[port].sequence),
                        floor,
                    )?))
                }
            };
            bindings.push(binding);
            receivers.push(receiver);
        }
        Ok(Self {
            placement: Some(placement.clone()),
            spec_identity: spec.fingerprint()?,
            pending: vec![None; receivers.len()],
            receivers,
            bindings,
            origins: s.inputs.clone(),
            gate: InputGate::resume_typed(&kinds, floor)?,
            ended_ports: vec![false; expected_ended.len()],
            expected_ended,
            initial: true,
            partial: None,
            cursor: 0,
            budget,
        })
    }
    pub(crate) fn keyed(
        d: &crate::keyed_wire::Deployment,
        stage: usize,
        saved: Option<&lume_engine::keyed_sql_checkpoint::Decision>,
        budget: usize,
    ) -> Result<Self> {
        d.placement.initial(&d.spec)?;
        let graph = d.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let descriptor = layout
            .stages
            .get(stage)
            .ok_or_else(|| error("unknown keyed input stage"))?;
        if budget < 65536 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "keyed input below 64 KiB",
            ));
        }
        let relation = saved.map(|p| p.relation()).transpose()?;
        let prior = relation.as_ref().map(|p| &p.stages[stage]);
        let sources = saved.map(|p| p.source_cut()).transpose()?;
        let floor = saved.map_or(1, |p| p.round.epoch);
        let mut receivers = vec![];
        let mut bindings = vec![];
        let mut kinds = vec![];
        let mut expected_ended = vec![];
        for (port, origin) in descriptor.inputs.iter().enumerate() {
            let (_, binding) = d.stage_input(stage, port)?;
            let ended = prior.is_some_and(|p| p.ports[port].ended);
            expected_ended.push(ended);
            let receiver = match origin {
                ChangeStageInput::Source(raw) => {
                    let source = &graph.ports[*raw];
                    let expected = sources.as_ref().map(|s| s.inputs[*raw].clone());
                    if let Some(c) = &expected
                        && (prior.unwrap().ports[port].sequence != c.delivered || c.ended != ended)
                    {
                        return Err(error("keyed raw restore position mismatch"));
                    }
                    kinds.push((port as u32, InputPositionKind::SourceBatchEnd));
                    Receiver::Raw(Box::new(RawReceiver::with_protocol(
                        binding.clone(),
                        source.source.clone(),
                        source.path.clone(),
                        expected,
                        floor,
                        budget,
                        d.raw_protocol(),
                    )?))
                }
                ChangeStageInput::Stage(_) => {
                    let p = &descriptor.program.ports[port];
                    kinds.push((port as u32, InputPositionKind::Changes));
                    Receiver::Changes(Box::new(ChangeReceiver::new(
                        binding.clone(),
                        descriptor.program.nodes[p.node].schema.clone(),
                        p.mode.clone(),
                        prior.map_or(0, |p| p.ports[port].sequence),
                        floor,
                    )?))
                }
            };
            bindings.push(binding);
            receivers.push(receiver);
        }
        Ok(Self {
            placement: None,
            spec_identity: d.spec.fingerprint()?,
            pending: vec![None; receivers.len()],
            receivers,
            bindings,
            origins: descriptor.inputs.clone(),
            gate: InputGate::resume_typed(&kinds, floor)?,
            ended_ports: vec![false; expected_ended.len()],
            expected_ended,
            initial: true,
            partial: None,
            cursor: 0,
            budget,
        })
    }
    pub fn bindings(&self) -> &[Binding] {
        &self.bindings
    }
    pub fn origins(&self) -> &[ChangeStageInput] {
        &self.origins
    }
    pub fn ack(&self, port: usize) -> Result<u64> {
        match self
            .receivers
            .get(port)
            .ok_or_else(|| error("unknown staged input"))?
        {
            Receiver::Raw(r) => Ok(r.ack()),
            Receiver::Changes(r) => Ok(r.ack()),
        }
    }
    pub fn initial_ready(&self) -> bool {
        self.initial && self.gate.initial_cut().is_ok()
    }
    pub fn initialized(&self) -> bool {
        !self.initial && self.gate.initialized()
    }
    pub fn ended(&self) -> bool {
        !self.initial && self.gate.progress().ended
    }
    pub fn boundary(&self) -> bool {
        self.gate.at_batch_boundary() && self.partial.is_none()
    }
    pub fn aligned(&self) -> bool {
        !self.initial && self.gate.aligned() && self.boundary()
    }
    pub fn next_port(&self) -> Option<usize> {
        if let Some(p) = self.partial {
            return self.pending[p].is_none().then_some(p);
        }
        (0..self.receivers.len())
            .map(|n| (self.cursor + n) % self.receivers.len())
            .find(|p| self.pending[*p].is_none() && self.gate.can_poll(*p as u32))
    }
    pub fn accept(&mut self, port: usize, bytes: &[u8]) -> Result<StageEvent> {
        let mut receiver = self
            .receivers
            .get(port)
            .ok_or_else(|| error("unknown staged input"))?
            .clone();
        if bytes.len() > FRAME_LIMIT + HEADER_LIMIT + 4 || bytes.len() > self.budget / 4 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "staged frame exceeds receive budget",
            ));
        }
        let (event, changes) = match &mut receiver {
            Receiver::Raw(r) => {
                let received = r.accept(bytes)?;
                if matches!(received, Raw::Replay) {
                    return Ok(StageEvent::Replay);
                }
                let changes = if let Raw::Data(c) = received {
                    Some(c)
                } else {
                    None
                };
                (r.event().unwrap().clone(), changes)
            }
            Receiver::Changes(r) => {
                let received = r.accept(bytes)?;
                if matches!(received, Changes::Replay) {
                    return Ok(StageEvent::Replay);
                }
                let changes = if let Changes::Data(c) = received {
                    Some(c)
                } else {
                    None
                };
                (r.event().unwrap().clone(), changes)
            }
        };
        if self.partial.is_some_and(|p| p != port) {
            return Err(error("interleaved staged input transition"));
        }
        if self.expected_ended[port]
            && !matches!(event.kind, InputEventKind::Ready | InputEventKind::End)
        {
            return Err(error("decided ended Compute input resumed data"));
        }
        if let Some(changes) = &changes {
            let bytes = changes.iter().try_fold(0usize, |n, c| {
                n.checked_add(
                    32 + c
                        .row
                        .iter()
                        .map(|v| match v {
                            Value::String(s) => 32 + s.len(),
                            _ => 32,
                        })
                        .sum::<usize>(),
                )
                .ok_or_else(|| error("staged decoded size overflow"))
            })?;
            if bytes > self.budget / 2 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "staged changes exceed receive budget",
                ));
            }
        }
        let mut gate = self.gate.clone();
        gate.accept(port as u32, &event)?;
        self.receivers[port] = receiver;
        self.gate = gate;
        self.pending[port] = Some(event.clone());
        if matches!(event.kind, InputEventKind::End) {
            self.ended_ports[port] = true;
        }
        if matches!(event.kind, InputEventKind::Data) {
            self.partial = (!event.batch_last).then_some(port);
        }
        if matches!(event.kind, InputEventKind::TransitionEnd) {
            self.partial = None;
        }
        self.cursor = (port + 1) % self.receivers.len();
        Ok(match changes {
            Some(changes) => StageEvent::Data { event, changes },
            None => StageEvent::Control(event),
        })
    }

    pub(crate) fn applied(&mut self, port: usize) -> Result<()> {
        let event = self
            .pending
            .get(port)
            .and_then(Option::as_ref)
            .ok_or_else(|| error("staged input has no held frame"))?
            .clone();
        if matches!(
            event.kind,
            InputEventKind::Ready | InputEventKind::Barrier(_)
        ) {
            return Err(error("staged Ready/Barrier needs global release"));
        }
        self.apply(port, &event.kind)
    }
    fn apply(&mut self, port: usize, kind: &InputEventKind) -> Result<()> {
        match &mut self.receivers[port] {
            Receiver::Raw(r) => r.applied(kind)?,
            Receiver::Changes(r) => match kind {
                InputEventKind::Ready => r.ready_applied()?,
                InputEventKind::Data => r.data_applied()?,
                InputEventKind::TransitionEnd => r.transition_applied()?,
                InputEventKind::Barrier(b) => r.barrier_committed(b)?,
                InputEventKind::End => r.end_applied()?,
                _ => return Err(error("unsupported Compute ACK kind")),
            },
        }
        self.pending[port] = None;
        Ok(())
    }
    pub fn expect_barrier(&mut self, mark: &InputBarrier) -> Result<()> {
        let mut next = self.clone();
        next.gate.expect_barrier(mark)?;
        for (port, r) in next.receivers.iter_mut().enumerate() {
            if next.ended_ports[port] {
                continue;
            }
            match r {
                Receiver::Raw(r) => r.expect(mark)?,
                Receiver::Changes(r) => r.expect_barrier(mark)?,
            }
        }
        *self = next;
        Ok(())
    }
    pub(crate) fn release_ready(&mut self) -> Result<()> {
        if !self.initial_ready() {
            return Err(error("not all staged Ready frames are held"));
        }
        let mut next = self.clone();
        for p in 0..next.receivers.len() {
            next.apply(p, &InputEventKind::Ready)?;
        }
        next.initial = false;
        *self = next;
        Ok(())
    }
    pub(crate) fn release_barrier(&mut self, mark: &InputBarrier) -> Result<()> {
        if !self.aligned() || &self.gate.aligned_cut()?.barrier != mark {
            return Err(error("staged release mismatches aligned Barrier"));
        }
        let mut next = self.clone();
        for p in 0..next.receivers.len() {
            if let Some(e) = next.pending[p].clone() {
                if e.kind != InputEventKind::Barrier(mark.clone()) {
                    return Err(error("staged release encountered a non-Barrier"));
                }
                next.apply(p, &e.kind)?;
            }
        }
        next.gate.complete(mark)?;
        *self = next;
        Ok(())
    }
    pub fn aligned_barrier(&self) -> Result<InputBarrier> {
        Ok(self.gate.aligned_cut()?.barrier)
    }
    pub fn positions(&self) -> Result<Vec<(u64, bool)>> {
        if !self.boundary() {
            return Err(error("staged cut has an unfinished transition"));
        }
        self.receivers
            .iter()
            .zip(&self.ended_ports)
            .map(|(r, ended)| match r {
                Receiver::Raw(r) => {
                    let c = r
                        .cut()
                        .ok_or_else(|| error("missing staged Source Ready"))?;
                    if c.delivered != c.state.offset {
                        return Err(error("staged Source cursor is ahead of delivered rows"));
                    }
                    Ok((c.delivered, *ended))
                }
                Receiver::Changes(r) => Ok((r.position(), *ended)),
            })
            .collect()
    }
    pub fn source_cuts(&self) -> Vec<(usize, StreamLeafCut)> {
        self.receivers
            .iter()
            .zip(&self.origins)
            .filter_map(|(r, o)| match (r, o) {
                (Receiver::Raw(r), ChangeStageInput::Source(p)) => r.cut().map(|c| (*p, c.clone())),
                _ => None,
            })
            .collect()
    }
    pub fn source_prepares(&self, spec: &Spec, round: &Round) -> Result<Vec<SourcePrepared>> {
        if self.placement.as_ref().is_none_or(|p| !p.matches(round))
            || spec.fingerprint()? != self.spec_identity
        {
            return Err(error(
                "Source prepare belongs to another staged placement/query",
            ));
        }
        let fingerprint = round.fingerprint(spec)?;
        if !self.boundary() {
            return Err(error("Source prepare splits a staged transition"));
        }
        self.source_cuts()
            .into_iter()
            .map(|(p, cut)| {
                Ok(SourcePrepared {
                    round_sha256: fingerprint.clone(),
                    participant: round
                        .participants
                        .get(p)
                        .ok_or_else(|| error("Source prepare has no participant"))?
                        .clone(),
                    cut,
                })
            })
            .collect()
    }
}
