//! Concurrent Router and output Merge for one Worker32 stage host. The router
//! can wait on fanout credit while a separate, joined merger drains Owners.
use crate::{
    change_channel::ChangeChannel,
    hash_channel::{HashFanout, HashReceiver, Received, Side, StreamSpec},
    keyed_control::{Control, OutputChannel},
    keyed_io::{self as io, Peer, RunControl},
    keyed_wire::Deployment,
    stage_input::{StageEvent, StageInputs},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_stages_output::{Output, StageOutput},
    keyed_merge::KeyedOutputMerge,
    keyed_router::KeyedRouter,
    keyed_sql_checkpoint::{Decision, Role, Round, State},
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};
struct Merged {
    runtime: KeyedOutputMerge,
    writer: Option<StageOutput>,
    previous: Option<Output>,
    initial_ready: bool,
    aligned: Option<u64>,
    ended: bool,
    error: Option<Error>,
}
struct Context<'a> {
    d: &'a Deployment,
    stage: usize,
    saved: Option<&'a Decision>,
    commands: &'a Arc<Control>,
    peer: &'a Peer,
    c: &'a RunControl,
    fanout: &'a HashFanout,
    output: Option<&'a ChangeChannel>,
    merged: &'a Arc<Mutex<Merged>>,
}
pub(crate) fn run(
    d: &Deployment,
    saved: Option<&Decision>,
    stage: usize,
    commands: &Arc<Control>,
    peer: &Peer,
    external: Arc<dyn ExecutionControl>,
) -> Result<ExecutionResult> {
    let plan = d.spec.stage_plan(stage, d.placement.parallelism)?;
    let image = d.saved_stage(saved, stage)?;
    let directory = io::work(d)?;
    let router = KeyedRouter::open(
        plan.clone(),
        &directory.join("router"),
        image.as_ref(),
        external.as_ref(),
    )?;
    let eof = router
        .port_cuts()
        .iter()
        .map(|p| p.ended)
        .collect::<Vec<_>>();
    let bindings = (0..plan.spec().layout.parallelism)
        .map(|owner| d.binding(d.task_id, d.id(Role::Owner { stage, owner })?))
        .collect::<Result<Vec<_>>>()?;
    let fanout = HashFanout::new(plan.clone(), bindings, eof, commands.floor())?;
    let graph = d.spec.graph()?;
    let layout = ChangeStages::compile(&graph)?;
    let output = d
        .output()?
        .map(|(_, b)| {
            ChangeChannel::new(
                b,
                plan.output_schema().clone(),
                layout.stages[stage].program.changelogs()?[layout.stages[stage].program.root]
                    .clone(),
            )
            .map(Arc::new)
        })
        .transpose()?;
    let previous = if stage == layout.root {
        saved.map(|d| d.output().cloned()).transpose()?
    } else {
        None
    };
    let writer = if stage == layout.root {
        Some(StageOutput::open(
            std::path::Path::new(&d.directory),
            &d.spec.sink_root,
            graph.nodes[graph.root].schema.clone(),
            previous.as_ref(),
        )?)
    } else {
        None
    };
    let merged = Arc::new(Mutex::new(Merged {
        runtime: KeyedOutputMerge::new(plan, image.as_ref())?,
        writer,
        previous,
        initial_ready: false,
        aligned: None,
        ended: false,
        error: None,
    }));
    let mut channels = fanout
        .channels()
        .iter()
        .cloned()
        .map(OutputChannel::Hash)
        .collect::<Vec<_>>();
    if let Some(out) = &output {
        channels.push(OutputChannel::Changes(out.clone()));
    }
    commands.register(channels)?;
    let control = Arc::new(RunControl::new(external));
    std::thread::scope(|scope| {
        let merger = scope.spawn(|| {
            let context = Context {
                d,
                stage,
                saved,
                commands,
                peer,
                c: control.as_ref(),
                fanout: &fanout,
                output: output.as_deref(),
                merged: &merged,
            };
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| merge(&context)))
                .unwrap_or_else(|_| Err(io::error("keyed merger panicked")));
            if let Err(e) = result {
                merged.lock().unwrap().error = Some(e.clone());
                control.stop();
                commands.abort(e);
            }
        });
        let context = Context {
            d,
            stage,
            saved,
            commands,
            peer,
            c: control.as_ref(),
            fanout: &fanout,
            output: output.as_deref(),
            merged: &merged,
        };
        let result = route(&context, router);
        if result.is_err() {
            control.stop();
            commands.abort(result.as_ref().err().unwrap().clone());
        }
        let joined = merger.join();
        if joined.is_err() {
            return Err(io::error("keyed merger thread panicked"));
        }
        if let Some(e) = merged.lock().unwrap().error.clone() {
            return Err(e);
        }
        result
    })
}
fn prepare(
    ctx: &Context<'_>,
    router: &mut KeyedRouter,
    inputs: &StageInputs,
    r: &Round,
) -> Result<()> {
    let path = io::work(ctx.d)?.join(format!("cut-{}", r.epoch));
    let raw = router.snapshot(&path, r.epoch, ctx.c)?;
    let mut m = ctx.merged.lock().unwrap();
    let output = if let Some(writer) = m.writer.take() {
        let out = writer.prepare(r.epoch)?;
        m.previous = Some(out.clone());
        Some(out)
    } else {
        None
    };
    io::prepare(
        ctx.d,
        ctx.commands,
        r,
        State::Stage {
            stage: ctx.stage,
            router: Box::new(raw),
            merge: m.runtime.snapshot(),
            output,
            source_cuts: ctx.d.source_protocol.map(|_| inputs.source_cuts()),
        },
    )
}
fn reopen(ctx: &Context<'_>) -> Result<()> {
    let mut m = ctx.merged.lock().unwrap();
    if ctx.output.is_none() {
        let graph = ctx.d.spec.graph()?;
        m.writer = Some(StageOutput::open(
            std::path::Path::new(&ctx.d.directory),
            &ctx.d.spec.sink_root,
            graph.nodes[graph.root].schema.clone(),
            m.previous.as_ref(),
        )?);
    }
    Ok(())
}
fn route(ctx: &Context<'_>, mut router: KeyedRouter) -> Result<ExecutionResult> {
    let d = ctx.d;
    let c = ctx.c;
    let commands = ctx.commands;
    let graph = d.spec.graph()?;
    let layout = ChangeStages::compile(&graph)?;
    let inputs_count = layout.stages[ctx.stage].inputs.len();
    let mut inputs = StageInputs::keyed(d, ctx.stage, ctx.saved, d.budget()? / inputs_count)?;
    let ready = ctx.fanout.enqueue_ready(c)?;
    while !inputs.initial_ready() {
        io::check(c)?;
        if let Some(port) = inputs.next_port() {
            let (producer, binding) = d.stage_input(ctx.stage, port)?;
            let bytes = ctx.peer.pull(producer, &binding, inputs.ack(port)?, c)?;
            if !bytes.is_empty()
                && !matches!(
                    inputs.accept(port, &bytes)?,
                    StageEvent::Control(InputEvent {
                        kind: InputEventKind::Ready,
                        ..
                    }) | StageEvent::Replay
                )
            {
                return Err(io::error("keyed data precedes initial Ready"));
            }
        }
        io::wait(c)?;
    }
    while !ctx.merged.lock().unwrap().initial_ready {
        io::check(c)?;
        io::wait(c)?;
    }
    let initial = commands.initial();
    if ctx.saved.is_none() {
        prepare(ctx, &mut router, &inputs, &initial)?;
    }
    commands.ready();
    commands.wait(&initial, c)?;
    inputs.release_ready()?;
    for port in 0..inputs_count {
        let (producer, b) = d.stage_input(ctx.stage, port)?;
        ctx.peer.flush(producer, &b, inputs.ack(port)?, c)?;
    }
    ctx.fanout.wait_fence(&ready, c)?;
    let mut metric_at = std::time::Instant::now();
    let mut expected = commands.floor();
    let mut ended = false;
    loop {
        io::check(c)?;
        if metric_at.elapsed() >= std::time::Duration::from_millis(200) {
            let s = router.stats()?;
            (ctx.peer.metrics)(&Metrics {
                state_bytes: s.cache_bytes,
                state_logical_bytes: s.logical_bytes,
                state_disk_bytes: s.disk_bytes,
                ..Default::default()
            })?;
            metric_at = std::time::Instant::now();
        }

        if let Some(r) = commands.round() {
            if r.kind != "final" && r.epoch > expected && !ended {
                inputs.expect_barrier(&io::mark(&r)?)?;
                expected = r.epoch;
            }
            if ended {
                prepare(ctx, &mut router, &inputs, &r)?;
                commands.wait(&r, c)?;
                commands.complete(&r)?;
                if matches!(r.kind.as_str(), "final" | "stop") {
                    return result(ctx, r.kind == "stop");
                }
                reopen(ctx)?;
                continue;
            }
            if r.kind == "final" {
                return Err(io::error("live host received Final"));
            }
            if inputs.aligned() {
                let fence = ctx.fanout.enqueue_barrier(&io::mark(&r)?, c)?;
                while ctx.merged.lock().unwrap().aligned != Some(r.epoch) {
                    io::check(c)?;
                    io::wait(c)?;
                }
                prepare(ctx, &mut router, &inputs, &r)?;
                commands.wait(&r, c)?;
                ctx.fanout.wait_fence(&fence, c)?;
                inputs.release_barrier(&io::mark(&r)?)?;
                for port in 0..inputs_count {
                    let (producer, b) = d.stage_input(ctx.stage, port)?;
                    ctx.peer.flush(producer, &b, inputs.ack(port)?, c)?;
                }
                commands.complete(&r)?;
                if r.kind == "stop" {
                    return result(ctx, true);
                }
                continue;
            }
        }
        if ended {
            io::wait(c)?;
            continue;
        }
        if inputs.ended() {
            let fence = ctx.fanout.enqueue_end(c)?;
            ctx.fanout.wait_fence(&fence, c)?;
            while !ctx.merged.lock().unwrap().ended {
                io::check(c)?;
                io::wait(c)?;
            }
            commands.ended();
            ended = true;
            continue;
        }
        let Some(port) = inputs.next_port() else {
            io::wait(c)?;
            continue;
        };
        let (producer, b) = d.stage_input(ctx.stage, port)?;
        let bytes = ctx.peer.pull(producer, &b, inputs.ack(port)?, c)?;
        if bytes.is_empty() {
            io::wait(c)?;
            continue;
        }
        match inputs.accept(port, &bytes)? {
            StageEvent::Replay => continue,
            StageEvent::Data { changes, .. } => {
                for change in changes {
                    let sequence = router.port_cuts()[port]
                        .sequence
                        .checked_add(1)
                        .ok_or_else(|| io::error("keyed Router cursor overflow"))?;
                    if let Some(r) = router.route(port, sequence, change, c)? {
                        ctx.fanout.input(&r, c)?;
                    }
                }
                inputs.applied(port)?;
            }
            StageEvent::Control(event) => match event.kind {
                InputEventKind::Barrier(_) => {}
                InputEventKind::End => {
                    if !router.port_cuts()[port].ended {
                        let sequence = router.port_cuts()[port].sequence;
                        router.end(port, sequence, c)?;
                        ctx.fanout.source_end(port, c)?;
                    }
                    inputs.applied(port)?;
                    ctx.peer.flush(producer, &b, inputs.ack(port)?, c)?;
                }
                InputEventKind::Progress | InputEventKind::TransitionEnd => inputs.applied(port)?,
                _ => return Err(io::error("unexpected keyed host input control")),
            },
        }
    }
}
fn result(ctx: &Context<'_>, stopped: bool) -> Result<ExecutionResult> {
    if ctx.output.is_some() {
        return Ok(io::empty(stopped));
    }
    let m = ctx.merged.lock().unwrap();
    let output = m
        .previous
        .as_ref()
        .ok_or_else(|| io::error("root has no prepared output"))?;
    let g = ctx.d.spec.graph()?;
    Ok(ExecutionResult {
        stopped,
        schema: g.nodes[g.root].schema.clone(),
        rows: vec![],
        metrics: Metrics {
            output_rows: output.flow.count,
            ..Default::default()
        },
        output_files: output.files.iter().map(|f| f.path.clone()).collect(),
        preview_truncated: true,
    })
}
fn merge(ctx: &Context<'_>) -> Result<()> {
    let d = ctx.d;
    let c = ctx.c;
    let commands = ctx.commands;
    let plan = d.spec.stage_plan(ctx.stage, d.placement.parallelism)?;
    let old = d.saved_stage(ctx.saved, ctx.stage)?;
    let eof = old.as_ref().map_or_else(
        || vec![false; plan.spec().original.ports.len()],
        |p| p.ports.iter().map(|p| p.ended).collect(),
    );
    let p = plan.spec().layout.parallelism;
    let mut receivers = vec![];
    let mut peers = vec![];
    let mut bindings = vec![];
    for owner in 0..p {
        let id = d.id(Role::Owner {
            stage: ctx.stage,
            owner,
        })?;
        let binding = d.binding(id, d.task_id)?;
        receivers.push(HashReceiver::new(
            binding.clone(),
            StreamSpec::new(
                plan.clone(),
                owner,
                Side::Output,
                eof.clone(),
                commands.floor(),
            )?,
        )?);
        peers.push(id);
        bindings.push(binding);
    }
    let mut ready = BTreeSet::new();
    while ready.len() < usize::from(p) {
        for owner in 0..p {
            if ready.contains(&owner) {
                continue;
            }
            let i = usize::from(owner);
            let bytes = ctx
                .peer
                .pull(peers[i], &bindings[i], receivers[i].ack(), c)?;
            if bytes.is_empty() {
                continue;
            }
            match receivers[i].accept(&bytes)? {
                Received::Ready => {
                    ready.insert(owner);
                }
                Received::Replay => {}
                _ => return Err(io::error("Owner output precedes Ready")),
            }
        }
        io::wait(c)?;
    }
    let initial = commands.initial();
    if let Some(out) = ctx.output {
        let count = ctx.merged.lock().unwrap().runtime.output_flow().count;
        out.enqueue_ready(count, c)?;
    }
    ctx.merged.lock().unwrap().initial_ready = true;
    commands.wait(&initial, c)?;
    if ctx.saved.is_none() {
        reopen(ctx)?;
    }
    for owner in 0..usize::from(p) {
        receivers[owner].applied()?;
        ctx.peer
            .flush(peers[owner], &bindings[owner], receivers[owner].ack(), c)?;
    }
    let mut expected = commands.floor();
    let mut cursor = 0;
    let mut partial: Option<usize> = None;
    let mut held: BTreeSet<usize> = BTreeSet::new();
    let mut ended: BTreeSet<usize> = BTreeSet::new();
    loop {
        io::check(c)?;
        if let Some(r) = commands.round()
            && r.kind != "final"
            && r.epoch > expected
        {
            let mark = io::mark(&r)?;
            for (i, receiver) in receivers.iter_mut().enumerate() {
                if !ended.contains(&i) {
                    receiver.expect_barrier(&mark)?;
                }
            }
            expected = r.epoch;
        }
        if held.len() + ended.len() == usize::from(p) && !held.is_empty() {
            let r = commands
                .round()
                .filter(|r| r.epoch == expected)
                .ok_or_else(|| io::error("Owner output Barrier has no round"))?;
            let count = ctx.merged.lock().unwrap().runtime.output_flow().count;
            let sent = ctx
                .output
                .map(|out| out.enqueue_barrier(count, r.epoch, &r.command()?, c))
                .transpose()?;
            ctx.merged.lock().unwrap().aligned = Some(r.epoch);
            commands.wait(&r, c)?;
            if let (Some(out), Some(seq)) = (ctx.output, sent) {
                out.wait(seq, c)?;
            }
            if r.kind != "stop" {
                reopen(ctx)?;
            }
            ctx.merged.lock().unwrap().aligned = None;
            for i in &held {
                receivers[*i].barrier_committed(&io::mark(&r)?)?;
                ctx.peer
                    .flush(peers[*i], &bindings[*i], receivers[*i].ack(), c)?;
            }
            held.clear();
            if r.kind == "stop" {
                return Ok(());
            }
            continue;
        }
        if ended.len() == usize::from(p) {
            if let Some(out) = ctx.output {
                let count = ctx.merged.lock().unwrap().runtime.output_flow().count;
                let seq = out.enqueue_end(count, c)?;
                out.wait(seq, c)?;
            }
            ctx.merged.lock().unwrap().ended = true;
            return Ok(());
        }
        let i = if let Some(i) = partial {
            i
        } else {
            let next = (0..usize::from(p))
                .map(|s| (cursor + s) % usize::from(p))
                .find(|i| !held.contains(i) && !ended.contains(i));
            let Some(i) = next else {
                io::wait(c)?;
                continue;
            };
            i
        };
        let bytes = ctx
            .peer
            .pull(peers[i], &bindings[i], receivers[i].ack(), c)?;
        if bytes.is_empty() {
            cursor = (i + 1) % usize::from(p);
            io::wait(c)?;
            continue;
        }
        match receivers[i].accept(&bytes)? {
            Received::Replay => continue,
            Received::Output(record) => {
                let count = {
                    let mut m = ctx.merged.lock().unwrap();
                    m.runtime.accept(i as u16, &record)?;
                    if let Some(writer) = m.writer.as_mut() {
                        writer.write(&record.change)?;
                    } else if ctx.output.is_none() {
                        return Err(io::error("root writer absent during live output"));
                    }
                    m.runtime.output_flow().count
                };
                if ctx.output.is_none() {
                    (ctx.peer.emit)(&record.change)?;
                }
                if let Some(out) = ctx.output {
                    out.data(count, std::slice::from_ref(&record.change), false, c)?;
                }
                partial = Some(i);
                receivers[i].applied()?;
            }
            Received::Boundary => {
                let count = ctx.merged.lock().unwrap().runtime.output_flow().count;
                if let Some(out) = ctx.output {
                    out.boundary(count, c)?;
                }
                partial = None;
                receivers[i].applied()?;
            }
            Received::Barrier(mark) => {
                if partial.is_some() || mark.epoch != expected {
                    return Err(io::error(
                        "Owner Barrier splits output transition or wrong epoch",
                    ));
                }
                held.insert(i);
            }
            Received::End => {
                if partial.is_some() {
                    return Err(io::error("Owner End splits transition"));
                }
                receivers[i].applied()?;
                ctx.peer
                    .flush(peers[i], &bindings[i], receivers[i].ack(), c)?;
                ended.insert(i);
            }
            _ => return Err(io::error("unexpected Owner output control")),
        }
        cursor = (i + 1) % usize::from(p);
    }
}
