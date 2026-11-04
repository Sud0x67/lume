//! Pinned raw Source21 owned by a Worker32 role; no rows before global Ready.
use crate::{
    channel::{self, Channel, Packet},
    keyed_control::{Control, OutputChannel},
    keyed_io as io,
    keyed_wire::Deployment,
    multi_wire::{Barrier, Packet21},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    genesis,
    keyed_sql_checkpoint::{Decision, State},
    source::{Input, InputPoll, SourceState},
    stream_state::StreamLeafCut,
};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
pub(crate) fn run(
    d: &Deployment,
    saved: Option<&Decision>,
    port: usize,
    commands: &Arc<Control>,
    c: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
) -> Result<ExecutionResult> {
    let graph = d.spec.graph()?;
    let raw = &graph.ports[port];
    let config = d.spec.config()?;
    let budget = d.budget()?;
    let prior = saved
        .map(|s| s.source_cut().map(|s| s.inputs[port].clone()))
        .transpose()?;
    let mut input = if prior.as_ref().is_some_and(|p| p.ended) {
        None
    } else if let Some(old) = &prior {
        Some(Input::restore_with_budget(&raw.source, &old.state, budget)?)
    } else {
        let context = ExecutionContext {
            job_id: format!("group-{}", raw.initial_group),
            checkpoint_root: Some(
                Path::new(&d.directory)
                    .join("source-genesis")
                    .to_string_lossy()
                    .into(),
            ),
            ..Default::default()
        };
        let lease = loop {
            io::check(c)?;
            match genesis::reader_lease(&context, c) {
                Ok(l) => break l,
                Err(e) if e.code == ErrorCode::Conflict => {
                    channel::wait_delay(Duration::from_millis(10), c)?
                }
                Err(e) => return Err(e),
            }
        };
        let i = genesis::open(
            &graph.ports[raw.initial_group].raw_plan(),
            &config,
            &context,
            c,
            budget,
        )?;
        drop(lease);
        Some(i)
    };
    let mut state = input
        .as_ref()
        .map(Input::snapshot)
        .or_else(|| prior.as_ref().map(|s| s.state.clone()))
        .unwrap();
    let (_, binding) = d
        .output()?
        .ok_or_else(|| io::error("Source has no consuming host"))?;
    let channel = Arc::new(Channel::new(binding));
    commands.register(vec![OutputChannel::Raw(channel.clone())])?;
    let sender = RawSender {
        channel: &channel,
        protocol: d.raw_protocol(),
    };
    let initial = commands.initial();
    let initial_ended = prior.as_ref().is_some_and(|p| p.ended);
    if saved.is_none() {
        io::prepare(
            d,
            commands,
            &initial,
            State::Source {
                port,
                cut: cut(&raw.path, &state, false),
            },
        )?;
    }
    let ready = sender.send("ready", &state, vec![], true, None, c)?;
    commands.ready();
    commands.wait(&initial, c)?;
    channel.wait_acknowledged(ready, c)?;
    let mut due = Instant::now();
    let mut ended = false;
    // A restored EOF must be delivered before accepting another cut command.
    // Otherwise a queued Stop could regress the durable Source back to live.
    if initial_ended {
        let seq = sender.send("end", &state, vec![], true, None, c)?;
        channel.wait_acknowledged(seq, c)?;
        commands.ended();
        ended = true;
    }
    let mut metrics = Metrics {
        input_rows: state.offset,
        ..Default::default()
    };
    loop {
        io::check(c)?;
        if let Some(r) = commands.round() {
            if r.kind == "final" && !ended {
                return Err(io::error("live Source received Final"));
            }
            io::prepare(
                d,
                commands,
                &r,
                State::Source {
                    port,
                    cut: cut(&raw.path, &state, ended),
                },
            )?;
            let sent = if !ended {
                Some(sender.send("barrier", &state, vec![], true, Some(&r), c)?)
            } else {
                None
            };
            commands.wait(&r, c)?;
            if let Some(seq) = sent {
                channel.wait_acknowledged(seq, c)?;
            }
            commands.complete(&r)?;
            if matches!(r.kind.as_str(), "final" | "stop") {
                return Ok(io::empty(r.kind == "stop"));
            }
            continue;
        }
        if ended {
            io::wait(c)?;
            continue;
        }
        if Instant::now() < due {
            channel::wait_delay(
                due.saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(5)),
                c,
            )?;
            continue;
        }
        let event = if initial_ended {
            InputPoll::End
        } else {
            input.as_mut().map_or(Ok(InputPoll::End), Input::poll)?
        };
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
                        "keyed Source exceeds reader budget",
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
                        c,
                    )?;
                    offset += take;
                }
                metrics.input_rows = state.offset;
                metrics.batches += 1;
                observer.metrics(&metrics);
            }
            InputPoll::Idle => {
                sender.send("progress", &state, vec![], true, None, c)?;
            }
            InputPoll::End => {
                let seq = sender.send("end", &state, vec![], true, None, c)?;
                channel.wait_acknowledged(seq, c)?;
                commands.ended();
                ended = true;
                continue;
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
        due = Instant::now() + delay;
    }
}
fn cut(path: &str, state: &SourceState, ended: bool) -> StreamLeafCut {
    StreamLeafCut {
        path: path.into(),
        state: state.clone(),
        delivered: state.offset,
        max_event: None,
        watermark: None,
        ended,
    }
}
struct RawSender<'a> {
    channel: &'a Channel,
    protocol: u32,
}
impl RawSender<'_> {
    fn send(
        &self,
        kind: &str,
        state: &SourceState,
        payload: Vec<u8>,
        last: bool,
        round: Option<&lume_engine::keyed_sql_checkpoint::Round>,
        c: &dyn ExecutionControl,
    ) -> Result<u64> {
        let mut state = state.clone();
        if kind != "ready" {
            state.files.clear();
        }
        let packet = Packet {
            version: 2,
            binding: self.channel.binding().clone(),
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
        self.channel
            .send_envelope_sequence(packet, payload, c, false, |packet| {
                serde_json::to_vec(&Packet21 {
                    version: self.protocol,
                    packet,
                    barrier,
                })
                .map_err(io::error)
            })
    }
}
