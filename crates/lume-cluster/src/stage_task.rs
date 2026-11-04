//! Worker29 task lifecycle: real pinned Source readers and independent mixed
//! Compute programs. Only the global owner publishes SQL decisions.
use crate::{
    change_channel::ChangeChannel,
    channel::{self, Channel, Packet, Pull},
    client::Http,
    multi_wire::{Barrier, Packet21},
    stage_compute::{PreparedCompute, StageCompute, StageEmitter},
    stage_wire::Deployment,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_stages_checkpoint::{Decision, Round},
    change_stages_commit::{self, CommittedRound},
    change_stages_output::StageOutput,
    genesis,
    source::{Input, InputPoll, SourceState},
};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::Path,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};
#[derive(Clone)]
pub(crate) struct View {
    pub ready: bool,
    pub ended: bool,
    pub prepared: Option<PreparedCompute>,
}
struct State {
    initialized: bool,
    initial: String,
    view: View,
    floor: u64,
    pending: Option<Round>,
    queued: Option<Round>,
    tokens: BTreeMap<u64, CommittedRound>,
    last_token: Option<CommittedRound>,
}
pub(crate) struct Control {
    deployment: Deployment,
    state: Mutex<State>,
    changed: Condvar,
}
fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
fn check(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(
            ErrorCode::Cancelled,
            "staged Worker task cancelled",
        ))
    } else {
        Ok(())
    }
}
impl Control {
    pub fn new(deployment: Deployment, saved: Option<&Decision>) -> Result<Self> {
        let floor = saved.map_or(1, |d| d.round.epoch);
        let initial = if let Some(d) = saved {
            d.round.fingerprint(&d.spec)?
        } else {
            Round::new(
                1,
                &SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None,
                },
                deployment.placement.coordinator_id.clone(),
                deployment.placement.participants.clone(),
            )
            .fingerprint(&deployment.spec)?
        };
        Ok(Self {
            deployment,
            state: Mutex::new(State {
                initialized: true,
                initial,
                view: View {
                    ready: false,
                    ended: false,
                    prepared: None,
                },
                floor,
                pending: None,
                queued: None,
                tokens: BTreeMap::new(),
                last_token: None,
            }),
            changed: Condvar::new(),
        })
    }
    pub fn deferred(deployment: Deployment) -> Result<Self> {
        let control = Self::new(deployment, None)?;
        control.state.lock().unwrap().initialized = false;
        Ok(control)
    }
    pub fn initialize(&self, saved: Option<&Decision>) -> Result<()> {
        let initialized = Self::new(self.deployment.clone(), saved)?;
        let mut state = self.state.lock().unwrap();
        if state.initialized || state.view.ready || state.pending.is_some() {
            return Err(error("staged control already initialized"));
        }
        *state = initialized.state.into_inner().unwrap();
        Ok(())
    }
    pub fn initialized(&self) -> bool {
        self.state.lock().unwrap().initialized
    }
    pub fn view(&self) -> View {
        self.state.lock().unwrap().view.clone()
    }
    pub fn round(&self) -> Option<Round> {
        self.state.lock().unwrap().pending.clone()
    }
    pub fn request_round(&self, round: Round) -> Result<()> {
        if !self.deployment.placement.matches(&round) {
            return Err(error("staged round belongs to another placement"));
        }
        round.fingerprint(&self.deployment.spec)?;
        let mut s = self.state.lock().unwrap();
        if !s.initialized {
            return Err(error("staged metadata has not been validated"));
        }
        if round.kind == "final" && !s.view.ended {
            return Err(error("staged Final precedes local EOF"));
        }
        if s.view.ended && self.deployment.task_id < self.deployment.spec.graph()?.ports.len() {
            return Ok(());
        }
        if s.pending.as_ref().is_some_and(|r| same_round(r, &round))
            || s.queued.as_ref().is_some_and(|r| same_round(r, &round))
        {
            return Ok(());
        }
        if let Some(p) = &s.pending {
            if p.epoch.checked_add(1) != Some(round.epoch) || s.queued.is_some() {
                return Err(error("overlapping staged round"));
            }
            s.queued = Some(round);
        } else if s.floor.checked_add(1) == Some(round.epoch) {
            s.pending = Some(round);
        } else {
            return Err(error("stale/skipped staged epoch"));
        }
        self.changed.notify_all();
        Ok(())
    }
    pub fn release(&self, token: CommittedRound) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if !s.initialized || !s.view.ready {
            return Err(error("staged release precedes local readiness"));
        }
        if s.last_token
            .as_ref()
            .is_some_and(|t| t.epoch() == token.epoch() && t.round_sha256() == token.round_sha256())
        {
            return Ok(());
        }
        let matches = token.epoch() == s.floor && token.round_sha256() == s.initial
            || s.pending.iter().chain(s.queued.iter()).any(|r| {
                r.epoch == token.epoch()
                    && r.fingerprint(&self.deployment.spec)
                        .is_ok_and(|h| h == token.round_sha256())
            });
        if !matches {
            return Err(error("staged release names another round/attempt"));
        }
        if let Some(old) = s.tokens.get(&token.epoch()) {
            if old.round_sha256() != token.round_sha256() {
                return Err(error("conflicting staged release"));
            }
        } else {
            s.tokens.insert(token.epoch(), token);
        }
        self.changed.notify_all();
        Ok(())
    }
    fn ready(&self) {
        self.state.lock().unwrap().view.ready = true;
        self.changed.notify_all();
    }
    fn ended(&self) {
        self.state.lock().unwrap().view.ended = true;
        self.changed.notify_all();
    }
    fn prepared(&self, p: PreparedCompute) -> Result<()> {
        if serde_json::to_vec(&p).map_err(error)?.len() > crate::protocol::QUEUE_BYTES {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "stage prepare exceeds reporting budget",
            ));
        }
        self.state.lock().unwrap().view.prepared = Some(p);
        self.changed.notify_all();
        Ok(())
    }
    fn wait_token(&self, epoch: u64, control: &dyn ExecutionControl) -> Result<CommittedRound> {
        let mut s = self.state.lock().unwrap();
        loop {
            check(control)?;
            if let Some(token) = s.tokens.remove(&epoch) {
                s.last_token = Some(token.clone());
                return Ok(token);
            }
            s = self
                .changed
                .wait_timeout(s, Duration::from_millis(25))
                .unwrap()
                .0;
        }
    }
    fn complete(&self, round: &Round) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if s.pending.as_ref().is_none_or(|r| !same_round(r, round)) {
            return Err(error("staged completion does not match pending round"));
        }
        s.floor = round.epoch;
        s.pending = s.queued.take();
        s.view.prepared = None;
        self.changed.notify_all();
        Ok(())
    }
}
fn same_round(a: &Round, b: &Round) -> bool {
    a.epoch == b.epoch
        && a.kind == b.kind
        && a.correlation_id == b.correlation_id
        && a.coordinator_id == b.coordinator_id
        && a.participants == b.participants
}
/// Validate metadata before any reservation, pinning or source read.
pub(crate) fn validate_shape(d: &Deployment) -> Result<()> {
    if d.version != 29 {
        return Err(error("Worker29 requires staged deployment version29"));
    }
    d.placement.validate(&d.spec)?;
    d.stage()?;
    if d.endpoints.len() != d.placement.participants.len() {
        return Err(error("staged endpoint vector differs from placement"));
    }
    for endpoint in &d.endpoints {
        let u = reqwest::Url::parse(endpoint).map_err(error)?;
        if !matches!(u.scheme(), "http" | "https")
            || u.path() != "/"
            || u.query().is_some()
            || u.fragment().is_some()
            || !u.username().is_empty()
            || u.password().is_some()
        {
            return Err(error("staged endpoint must be an HTTP(S) origin"));
        }
    }
    let directory = fs::canonicalize(&d.directory).map_err(error)?;
    if directory != Path::new(&d.directory) {
        return Err(error("staged directory must be canonical"));
    }
    let graph = d.spec.graph()?;
    let layout = ChangeStages::compile(&graph)?;
    let inputs = layout.stages.iter().map(|s| s.inputs.len()).sum::<usize>();
    if d.spec.config()?.memory_limit_bytes / 8 / inputs < 65536 {
        return Err(error("staged receivers require 64 KiB per edge"));
    }
    Ok(())
}
pub(crate) fn validate(d: &Deployment) -> Result<Option<Decision>> {
    validate_controlled(d, &NeverCancel)
}
pub(crate) fn validate_controlled(
    d: &Deployment,
    control: &dyn ExecutionControl,
) -> Result<Option<Decision>> {
    check(control)?;
    validate_shape(d)?;
    let directory = fs::canonicalize(&d.directory).map_err(error)?;
    let saved = d
        .restore_from
        .as_deref()
        .map(|p| change_stages_commit::read(p, control))
        .transpose()?;
    if let Some(saved) = &saved
        && (saved.spec.fingerprint()? != d.spec.fingerprint()?
            || fs::canonicalize(d.restore_from.as_ref().unwrap())
                .map_err(error)?
                .parent()
                != Some(directory.as_path()))
    {
        return Err(error("staged restore changed SQL/configuration/lineage"));
    }
    Ok(saved)
}
struct NeverCancel;
impl ExecutionControl for NeverCancel {
    fn cancelled(&self) -> bool {
        false
    }
}
fn lease(d: &Deployment, control: &dyn ExecutionControl) -> Result<File> {
    let root = Path::new(&d.directory)
        .join("worker-tasks")
        .join(format!("task-{}", d.task_id));
    fs::create_dir_all(&root).map_err(error)?;
    let lock = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join("writer.lock"))
        .map_err(error)?;
    lock.try_lock().map_err(|e| {
        Error::new(
            ErrorCode::Conflict,
            format!("previous staged task has not retired: {e}"),
        )
    })?;
    check(control)?;
    Ok(lock)
}
fn empty(stopped: bool, metrics: Metrics) -> ExecutionResult {
    ExecutionResult {
        stopped,
        schema: vec![],
        rows: vec![],
        metrics,
        output_files: vec![],
        preview_truncated: false,
    }
}
pub(crate) struct Task<'a> {
    pub profile: u32,
    pub deployment: Deployment,
    pub saved: Option<Decision>,
    pub commands: Arc<Control>,
    pub raw: Option<Arc<Channel>>,
    pub changes: Option<Arc<ChangeChannel>>,
    pub http: Http,
    pub control: Arc<dyn ExecutionControl>,
    pub observer: &'a mut dyn ExecutionObserver,
}
impl Task<'_> {
    pub fn run(self) -> Result<ExecutionResult> {
        let Self {
            profile,
            deployment: d,
            saved,
            commands,
            raw,
            changes,
            http,
            control,
            observer,
        } = self;
        let _lease = lease(&d, control.as_ref())?;
        if d.task_id < d.spec.graph()?.ports.len() {
            source(
                &d,
                saved.as_ref(),
                &commands,
                raw.as_ref()
                    .ok_or_else(|| error("staged Source has no channel"))?,
                control.as_ref(),
                observer,
            )
        } else {
            compute(
                &d,
                saved.as_ref(),
                &commands,
                changes,
                PeerClient { profile, http },
                control.as_ref(),
                observer,
            )
        }
    }
}

fn source(
    d: &Deployment,
    saved: Option<&Decision>,
    commands: &Control,
    channel: &Channel,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
) -> Result<ExecutionResult> {
    let sender = RawSender { channel, control };
    let graph = d.spec.graph()?;
    let port = &graph.ports[d.task_id];
    let cfg = d.spec.config()?;
    let budget = cfg.memory_limit_bytes / graph.ports.len() / 16;
    let old = saved.map(|s| &s.sources[d.task_id].cut);
    let mut input = if old.is_some_and(|c| c.ended) {
        None
    } else if let Some(old) = old {
        Some(Input::restore_with_budget(
            &port.source,
            &old.state,
            budget,
        )?)
    } else {
        let context = ExecutionContext {
            job_id: format!("group-{}", port.initial_group),
            checkpoint_root: Some(
                Path::new(&d.directory)
                    .join("source-genesis")
                    .to_string_lossy()
                    .into(),
            ),
            ..Default::default()
        };
        // The shared selector lease is held only while importing the pinned
        // boundary, not for the lifetime of either independent reader.
        let selector = loop {
            check(control)?;
            match genesis::reader_lease(&context, control) {
                Ok(l) => break l,
                Err(e) if e.code == ErrorCode::Conflict => {
                    channel::wait_delay(Duration::from_millis(10), control)?
                }
                Err(e) => return Err(e),
            }
        };
        let i = genesis::open(
            &graph.ports[port.initial_group].raw_plan(),
            &cfg,
            &context,
            control,
            budget,
        )?;
        drop(selector);
        Some(i)
    };
    let mut state = input
        .as_ref()
        .map(Input::snapshot)
        .or_else(|| old.map(|s| s.state.clone()))
        .unwrap();
    commands.ready();
    sender.send("ready", &state, vec![], true, None, true)?;
    commands.wait_token(saved.map_or(1, |s| s.round.epoch), control)?;
    let mut metrics = Metrics {
        input_rows: state.offset,
        ..Default::default()
    };
    loop {
        check(control)?;
        if let Some(round) = commands.round() {
            if round.kind == "final" {
                return Err(error("live Source received Final instead of EOF"));
            }
            sender.send("barrier", &state, vec![], true, Some(&round), true)?;
            commands.wait_token(round.epoch, control)?;
            commands.complete(&round)?;
            if round.kind == "stop" {
                return Ok(empty(true, metrics));
            }
            continue;
        }
        let event = input.as_mut().map_or(Ok(InputPoll::End), Input::poll)?;
        if let Some(i) = &input {
            state = i.snapshot();
        }
        let count = match &event {
            InputPoll::Batch(b) => b.num_rows(),
            _ => 0,
        };
        match event {
            InputPoll::Batch(batch) => {
                if batch.get_array_memory_size() > budget {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "staged Source batch exceeds reader budget",
                    ));
                }
                let mut offset = 0;
                while offset < batch.num_rows() {
                    let mut take = (batch.num_rows() - offset).min(lume_engine::source::BATCH_SIZE);
                    let bytes = loop {
                        match channel::encode(&batch.slice(offset, take)) {
                            Ok(b) => break b,
                            Err(_) if take > 1 => take /= 2,
                            Err(e) => return Err(e),
                        }
                    };
                    sender.send(
                        "data",
                        &state,
                        bytes,
                        offset + take == batch.num_rows(),
                        None,
                        false,
                    )?;
                    offset += take;
                }
                metrics.input_rows = state.offset;
                metrics.batches += 1;
                observer.metrics(&metrics);
            }
            InputPoll::Idle => sender.send("progress", &state, vec![], true, None, false)?,
            InputPoll::End => {
                commands.ended();
                sender.send("end", &state, vec![], true, None, true)?;
                return Ok(empty(false, metrics));
            }
        }
        let delay = input
            .as_ref()
            .map_or(Duration::ZERO, |i| i.delay(count))
            .max(if count == 0 {
                Duration::from_millis(10)
            } else {
                Duration::ZERO
            });
        channel::wait_delay(delay, control)?;
    }
}
struct RawSender<'a> {
    channel: &'a Channel,
    control: &'a dyn ExecutionControl,
}
impl RawSender<'_> {
    fn send(
        &self,
        kind: &str,
        state: &SourceState,
        payload: Vec<u8>,
        last: bool,
        round: Option<&Round>,
        gated: bool,
    ) -> Result<()> {
        let channel = self.channel;
        let control = self.control;
        let mut state = state.clone();
        if kind != "ready" {
            state.files.clear();
        }
        let packet = Packet {
            version: 2,
            binding: channel.binding().clone(),
            sequence: 0,
            kind: kind.into(),
            batch_last: last,
            partitioned: false,
            watermark: None,
            source: state,
            payload_bytes: 0,
            sha256: String::new(),
        };
        let barrier = round
            .map(|r| Barrier::new(r.epoch, &r.command()?))
            .transpose()?;
        channel.send_envelope(packet, payload, control, gated, |packet| {
            serde_json::to_vec(&Packet21 {
                version: 21,
                packet,
                barrier,
            })
            .map_err(error)
        })
    }
}

struct RootEmitter<'a> {
    output: &'a mut StageOutput,
    observer: &'a mut dyn ExecutionObserver,
}
impl StageEmitter for RootEmitter<'_> {
    fn change(&mut self, _: u64, c: &Change, _: &dyn ExecutionControl) -> Result<()> {
        self.output.write(c)?;
        self.observer.changes(std::slice::from_ref(c));
        Ok(())
    }
    fn boundary(&mut self, _: u64, _: &dyn ExecutionControl) -> Result<()> {
        Ok(())
    }
}
fn install(
    compute: &mut StageCompute,
    commands: &Control,
    installed: &mut Option<u64>,
) -> Result<Option<Round>> {
    let round = commands.round();
    if let Some(r) = &round
        && r.kind != "final"
        && *installed != Some(r.epoch)
    {
        compute.expect_round(r.clone())?;
        *installed = Some(r.epoch);
    }
    Ok(round)
}
fn flush(
    http: &Http,
    d: &Deployment,
    compute: &StageCompute,
    port: usize,
    profile: u32,
) -> Result<Vec<u8>> {
    let binding = &compute.inputs().bindings()[port];
    let producer = d
        .placement
        .participants
        .iter()
        .position(|p| p.attempt_id == binding.producer_attempt)
        .ok_or_else(|| error("missing staged producer"))?;
    http.bytes(
        format!(
            "{}/rpc/v{profile}/tasks/{}/pull",
            d.endpoints[producer], binding.producer_attempt
        ),
        Some(&Pull {
            binding: binding.clone(),
            ack: compute.inputs().ack(port)?,
            credit_bytes: channel::CAPACITY,
        }),
    )
}
struct PeerClient {
    profile: u32,
    http: Http,
}
fn compute(
    d: &Deployment,
    saved: Option<&Decision>,
    commands: &Control,
    mut outgoing: Option<Arc<ChangeChannel>>,
    peer: PeerClient,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
) -> Result<ExecutionResult> {
    let PeerClient { profile, http } = peer;
    let graph = d.spec.graph()?;
    let stage = d.task_id - graph.ports.len();
    let layout = ChangeStages::compile(&graph)?;
    let root = stage == layout.root;
    let work = Path::new(&d.directory)
        .join("worker-tasks")
        .join(format!("task-{}", d.task_id))
        .join(&d.placement.participants[d.task_id].attempt_id);
    let mut compute = StageCompute::open(
        d.spec.clone(),
        stage,
        d.placement.clone(),
        &work,
        saved,
        control,
    )?;
    let mut output = if root {
        Some(StageOutput::open(
            Path::new(&d.directory),
            &d.spec.sink_root,
            graph.nodes[graph.root].schema.clone(),
            saved.map(|s| s.output()).transpose()?,
        )?)
    } else {
        None
    };
    while !compute.inputs().initial_ready() {
        check(control)?;
        let port = compute
            .inputs()
            .next_port()
            .ok_or_else(|| error("staged initialization has no pollable input"))?;
        let bytes = flush(&http, d, &compute, port, profile)?;
        if bytes.is_empty() {
            channel::wait_delay(Duration::from_millis(5), control)?;
            continue;
        }
        accept(
            &mut compute,
            port,
            &bytes,
            &mut output,
            &mut outgoing,
            observer,
            control,
        )?;
    }
    let base = saved.map_or(1, |s| s.round.epoch);
    if saved.is_none() {
        let out = output.take().map(|s| s.prepare(1)).transpose()?;
        let prepared = compute.prepare_initial(&work.join("cuts"), out, control)?;
        observer.metrics(&compute.metrics()?);
        commands.prepared(prepared)?;
    }
    commands.ready();
    if let Some(out) = &outgoing {
        out.ready(compute.emitted(), control)?;
    }
    let mut installed = None;
    install(&mut compute, commands, &mut installed)?;
    let token = commands.wait_token(base, control)?;
    compute.release(&token)?;
    for p in 0..compute.inputs().bindings().len() {
        flush(&http, d, &compute, p, profile)?;
    }
    commands.state.lock().unwrap().view.prepared = None;
    if root && output.is_none() {
        output = Some(StageOutput::open(
            Path::new(&d.directory),
            &d.spec.sink_root,
            graph.nodes[graph.root].schema.clone(),
            Some(
                change_stages_commit::read(
                    &Path::new(&d.directory)
                        .join(format!("change-stages-{base:020}.json"))
                        .to_string_lossy(),
                    control,
                )?
                .output()?,
            ),
        )?);
    }
    let mut sent_end = false;
    loop {
        check(control)?;
        let round = install(&mut compute, commands, &mut installed)?;
        if let Some(round) = round
            && (round.kind == "final" && compute.complete()
                || round.kind != "final" && compute.inputs().aligned())
        {
            let out = output.take().map(|s| s.prepare(round.epoch)).transpose()?;
            let prepared = if round.kind == "final" {
                compute.prepare_final(round.clone(), &work.join("cuts"), out, control)?
            } else {
                compute.prepare_barrier(&work.join("cuts"), out, control)?
            };
            commands.prepared(prepared)?;
            if !sent_end && let Some(out) = &outgoing {
                out.barrier(compute.emitted(), round.epoch, &round.command()?, control)?;
            }
            let token = commands.wait_token(round.epoch, control)?;
            compute.release(&token)?;
            for p in 0..compute.inputs().bindings().len() {
                if compute.inputs().next_port().is_none() && compute.complete() {
                    break;
                }
                flush(&http, d, &compute, p, profile)?;
            }
            commands.complete(&round)?;
            installed = None;
            if matches!(round.kind.as_str(), "final" | "stop") {
                let decision = change_stages_commit::read(
                    &Path::new(&d.directory)
                        .join(format!("change-stages-{:020}.json", round.epoch))
                        .to_string_lossy(),
                    control,
                )?;
                return compute.result(&decision, control);
            }
            if root {
                let decision = change_stages_commit::read(
                    &Path::new(&d.directory)
                        .join(format!("change-stages-{:020}.json", round.epoch))
                        .to_string_lossy(),
                    control,
                )?;
                output = Some(StageOutput::open(
                    Path::new(&d.directory),
                    &d.spec.sink_root,
                    graph.nodes[graph.root].schema.clone(),
                    Some(decision.output()?),
                )?);
            }
            continue;
        }
        if compute.complete() {
            if !sent_end {
                if let Some(out) = &outgoing {
                    out.end(compute.emitted(), control)?;
                }
                sent_end = true;
                commands.ended();
            }
            channel::wait_delay(Duration::from_millis(5), control)?;
            continue;
        }
        if let Some(port) = compute.inputs().next_port() {
            let bytes = flush(&http, d, &compute, port, profile)?;
            install(&mut compute, commands, &mut installed)?;
            if !bytes.is_empty() {
                accept(
                    &mut compute,
                    port,
                    &bytes,
                    &mut output,
                    &mut outgoing,
                    observer,
                    control,
                )?;
                flush(&http, d, &compute, port, profile)?;
            }
        }
        channel::wait_delay(Duration::from_millis(2), control)?;
    }
}
fn accept(
    compute: &mut StageCompute,
    port: usize,
    bytes: &[u8],
    output: &mut Option<StageOutput>,
    outgoing: &mut Option<Arc<ChangeChannel>>,
    observer: &mut dyn ExecutionObserver,
    control: &dyn ExecutionControl,
) -> Result<()> {
    if let Some(out) = output {
        compute.accept(
            port,
            bytes,
            &mut RootEmitter {
                output: out,
                observer,
            },
            control,
        )
    } else {
        compute.accept(
            port,
            bytes,
            outgoing
                .as_mut()
                .ok_or_else(|| error("Compute has no output"))?,
            control,
        )
    }?;
    observer.metrics(&compute.metrics()?);
    Ok(())
}
