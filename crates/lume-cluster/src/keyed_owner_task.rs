//! One real Worker32 state Owner; ordered data31 input/output and held cuts.
use crate::{
    hash_channel::{HashChannel, HashReceiver, Received, Side, StreamSpec},
    keyed_control::{Control, OutputChannel},
    keyed_io::{self as io, Peer},
    keyed_wire::Deployment,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    keyed_owner::KeyedOwner,
    keyed_sql_checkpoint::{Decision, State},
};
use std::sync::Arc;
pub(crate) fn run(
    d: &Deployment,
    saved: Option<&Decision>,
    stage: usize,
    owner: u16,
    commands: &Arc<Control>,
    peer: &Peer,
    c: &dyn ExecutionControl,
) -> Result<ExecutionResult> {
    let plan = d.spec.stage_plan(stage, d.placement.parallelism)?;
    let image = d.saved_stage(saved, stage)?;
    let dir = io::work(d)?;
    let mut runtime =
        KeyedOwner::open(plan.clone(), owner, &dir.join("working"), image.as_ref(), c)?;
    let eof = image.as_ref().map_or_else(
        || vec![false; plan.spec().original.ports.len()],
        |s| s.ports.iter().map(|p| p.ended).collect(),
    );
    let host = d.id(lume_engine::keyed_sql_checkpoint::Role::Stage { stage })?;
    let output = Arc::new(HashChannel::new(
        d.binding(d.task_id, host)?,
        StreamSpec::new(
            plan.clone(),
            owner,
            Side::Output,
            eof.clone(),
            commands.floor(),
        )?,
    )?);
    commands.register(vec![OutputChannel::Hash(output.clone())])?;
    let ready = output.ready(c)?;
    let binding = d.binding(host, d.task_id)?;
    let mut receiver = HashReceiver::new(
        binding.clone(),
        StreamSpec::new(plan, owner, Side::Input, eof, commands.floor())?,
    )?;
    let initial = commands.initial();
    let mut metric_at = std::time::Instant::now();
    let mut expected = commands.floor();
    let mut ended = false;
    loop {
        io::check(c)?;
        if ended {
            if let Some(r) = commands.round() {
                let state = runtime.snapshot(&dir.join(format!("cut-{}", r.epoch)), r.epoch, c)?;
                io::prepare(d, commands, &r, State::Owner { stage, state })?;
                commands.wait(&r, c)?;
                commands.complete(&r)?;
                if matches!(r.kind.as_str(), "final" | "stop") {
                    return Ok(io::empty(r.kind == "stop"));
                }
            }
            io::wait(c)?;
            continue;
        }
        if let Some(r) = commands.round()
            && r.kind != "final"
            && r.epoch > expected
        {
            receiver.expect_barrier(&io::mark(&r)?)?;
            expected = r.epoch;
        }
        let bytes = peer.pull(host, &binding, receiver.ack(), c)?;
        if bytes.is_empty() {
            io::wait(c)?;
            continue;
        }
        match receiver.accept(&bytes)? {
            Received::Replay => continue,
            Received::Ready => {
                if saved.is_none() {
                    let state = runtime.snapshot(
                        &dir.join(format!("cut-{}", initial.epoch)),
                        initial.epoch,
                        c,
                    )?;
                    io::prepare(d, commands, &initial, State::Owner { stage, state })?;
                }
                commands.ready();
                commands.wait(&initial, c)?;
                receiver.applied()?;
                peer.flush(host, &binding, receiver.ack(), c)?;
                output.wait(ready, c)?;
                continue;
            }
            Received::Input(r) => {
                runtime.push(r, c)?;
                drain(&mut runtime, &output, c)?;
                output.boundary(c)?;
            }
            Received::SourceEnd(port) => {
                runtime.end_source(port, c)?;
                drain(&mut runtime, &output, c)?;
                output.boundary(c)?;
            }
            Received::Barrier(mark) => {
                let r = commands
                    .round()
                    .filter(|r| r.epoch == mark.epoch)
                    .ok_or_else(|| io::error("Owner Barrier has no requested round"))?;
                if io::mark(&r)? != mark {
                    return Err(io::error("Owner Barrier identity mismatch"));
                }
                let state = runtime.snapshot(&dir.join(format!("cut-{}", r.epoch)), r.epoch, c)?;
                io::prepare(d, commands, &r, State::Owner { stage, state })?;
                let seq = output.barrier(&mark, c)?;
                commands.wait(&r, c)?;
                output.wait(seq, c)?;
                receiver.barrier_committed(&mark)?;
                peer.flush(host, &binding, receiver.ack(), c)?;
                commands.complete(&r)?;
                if r.kind == "stop" {
                    return Ok(io::empty(true));
                }
                continue;
            }
            Received::End => {
                if !runtime.complete() {
                    return Err(io::error("Owner End has unfinished state"));
                }
                let seq = output.end(c)?;
                output.wait(seq, c)?;
                receiver.applied()?;
                peer.flush(host, &binding, receiver.ack(), c)?;
                commands.ended();
                ended = true;
                continue;
            }
            _ => return Err(io::error("Owner received an output-side frame")),
        }
        receiver.applied()?;
        if metric_at.elapsed() >= std::time::Duration::from_millis(200) {
            let s = runtime.stats()?;
            (peer.metrics)(&Metrics {
                state_bytes: s.cache_bytes,
                state_logical_bytes: s.logical_bytes,
                state_disk_bytes: s.disk_bytes,
                ..Default::default()
            })?;
            metric_at = std::time::Instant::now();
        }
    }
}
fn drain(runtime: &mut KeyedOwner, output: &HashChannel, c: &dyn ExecutionControl) -> Result<()> {
    while !runtime.idle() {
        if let Some(r) = runtime.next(c)? {
            output.output(&r, c)?;
        }
    }
    Ok(())
}
