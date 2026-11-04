//! Owned process fixture over real Sources and the production keyed component.
//! Its small source/output envelope is deliberately not a public SQL checkpoint.
use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_batch,
    columnar::batch_rows,
    keyed_stages::{KeyedStagesRuntime, KeyedStagesSnapshot},
    plan_wire,
    source::{Input, InputPoll, SourceState},
    wire::v1,
};
use lume_sql::FlinkSqlFrontend;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    sql: Option<String>,
    backend: String,
    parallelism: u16,
    phase: Option<String>,
    cut_after: Option<u64>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceCut {
    state: SourceState,
    delivered: u64,
    ended: bool,
    pending: Vec<Vec<v1::Value>>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cut {
    version: u32,
    profile: String,
    id: u64,
    plan: plan_wire::Plan,
    sql: String,
    state: KeyedStagesSnapshot,
    sources: Vec<SourceCut>,
    processed: u64,
    output_bytes: u64,
    output_sha256: String,
    final_cut: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    payload: String,
    sha256: String,
}
struct Reader {
    input: Option<Input>,
    cut: SourceCut,
    pending: VecDeque<Vec<Value>>,
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn prefix(path: &Path, size: u64) -> Result<String> {
    let file = File::open(path).map_err(|e| Error::validation(e.to_string()))?;
    if file
        .metadata()
        .map_err(|e| Error::validation(e.to_string()))?
        .len()
        < size
    {
        return Err(Error::validation("fixture output prefix missing"));
    }
    let mut digest = Sha256::new();
    let mut reader = file.take(size);
    let mut buf = [0; 65536];
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|e| Error::validation(e.to_string()))?;
        if n == 0 {
            break;
        }
        digest.update(&buf[..n]);
    }
    Ok(format!("{:x}", digest.finalize()))
}
fn atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let pending = path.with_extension("pending");
    let mut file = File::create(&pending)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&pending, path)?;
    File::open(path.parent().unwrap())?.sync_all()
}
fn hold(root: &Path, phase: &str, location: &Path, processed: u64) {
    atomic(&root.join("gate.json"),serde_json::to_vec(&serde_json::json!({"pid":std::process::id(),"phase":phase,"location":location,"processed":processed})).unwrap().as_slice()).unwrap();
    println!("held {phase}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park_timeout(std::time::Duration::from_millis(50));
    }
}
fn read_cut(root: &Path) -> std::result::Result<Option<Cut>, Box<dyn std::error::Error>> {
    let latest = root.join("LATEST");
    if !latest.exists() {
        return Ok(None);
    }
    let name = fs::read_to_string(latest)?;
    if !name.starts_with("cut-") || !name.ends_with(".json") || name.contains(['/', '\\']) {
        return Err("invalid fixture selector".into());
    }
    let envelope: Envelope = serde_json::from_slice(&fs::read(root.join(name))?)?;
    if envelope.version != 1 || hash(envelope.payload.as_bytes()) != envelope.sha256 {
        return Err("fixture cut checksum mismatch".into());
    }
    let c: Cut = serde_json::from_str(&envelope.payload)?;
    if c.version != 1 || c.profile != "keyed_stages_process_fixture" {
        return Err("not a keyed fixture cut".into());
    }
    Ok(Some(c))
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().collect::<Vec<_>>();
    let root = Path::new(&args[1]);
    fs::create_dir_all(root)?;
    let request: Request = serde_json::from_slice(&fs::read(&args[2])?)?;
    let previous = read_cut(root)?;
    let (plan, sql) = if let Some(c) = &previous {
        (c.plan.clone(), c.sql.clone())
    } else {
        let sql = request.sql.clone().ok_or("missing SQL")?;
        let mut session = Session::default();
        let mut plan = None;
        for statement in FlinkSqlFrontend.parse(&sql)? {
            if let Prepared::Plan(p) = session.prepare(statement)? {
                plan = Some(p);
            }
        }
        (plan_wire::Plan::encode(&plan.ok_or("missing query")?)?, sql)
    };
    let graph = ChangeGraph::compile(&plan.clone().decode()?, ChangelogMode::Append)?;
    let mut config = SessionConfig {
        memory_limit_bytes: 96 * 1024 * 1024,
        ..Default::default()
    };
    config.state.backend = match request.backend.as_str() {
        "memory" => StateBackend::Memory,
        "disk" => StateBackend::Disk,
        _ => return Err("invalid backend".into()),
    };
    let working = root.join(format!("working-{}", std::process::id()));
    let mut runtime = KeyedStagesRuntime::open(
        &graph,
        KeyGroupLayout::new(8, request.parallelism)?,
        &config,
        &working,
        previous.as_ref().map(|c| &c.state),
        &Control,
    )?;
    let mut readers = vec![];
    if let Some(c) = &previous
        && (c.sources.len() != graph.ports.len()
            || c.sources.iter().zip(runtime.port_cuts()).any(|(s, p)| {
                s.delivered != p.sequence
                    || s.ended != p.ended
                    || s.delivered.checked_add(s.pending.len() as u64) != Some(s.state.offset)
                    || s.ended && !s.pending.is_empty()
            }))
    {
        return Err("source buffers do not bind the keyed cut".into());
    }
    for (port, source) in graph.ports.iter().enumerate() {
        let old = previous.as_ref().map(|c| &c.sources[port]);
        let input = match old {
            Some(c) if c.ended => None,
            Some(c) => Some(Input::restore_with_budget(
                &source.source,
                &c.state,
                1024 * 1024,
            )?),
            None => Some(Input::open_with_budget(&source.source, 1024 * 1024)?),
        };
        let cut = old.cloned().unwrap_or_else(|| SourceCut {
            state: input.as_ref().unwrap().snapshot(),
            delivered: 0,
            ended: false,
            pending: vec![],
        });
        let pending = cut
            .pending
            .iter()
            .map(|r| r.iter().cloned().map(Into::into).collect())
            .collect();
        readers.push(Reader {
            input,
            cut,
            pending,
        });
    }
    let output_path = root.join("changes.jsonl");
    let output = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&output_path)?;
    if let Some(c) = &previous {
        if prefix(&output_path, c.output_bytes)? != c.output_sha256 {
            return Err("committed fixture output changed".into());
        }
        output.set_len(c.output_bytes)?;
    } else {
        output.set_len(0)?;
    }
    drop(output);
    let mut output = File::options().append(true).open(&output_path)?;
    let phase = request.phase.unwrap_or_default();
    let cut_after = request.cut_after.unwrap_or(7);
    let mut processed = previous.as_ref().map_or(0, |c| c.processed);
    let mut epoch = previous.as_ref().map_or(0, |c| c.id);
    let mut checkpoint = |runtime: &mut KeyedStagesRuntime,
                          readers: &[Reader],
                          processed: u64,
                          final_cut: bool,
                          output: &mut File|
     -> std::result::Result<PathBuf, Box<dyn std::error::Error>> {
        epoch += 1;
        output.sync_all()?;
        let state = runtime.snapshot(&root.join(format!("states-{epoch}")), epoch, &Control)?;
        let sources = readers
            .iter()
            .map(|r| {
                let mut c = r.cut.clone();
                c.pending = r
                    .pending
                    .iter()
                    .map(|r| r.iter().map(v1::Value::from).collect())
                    .collect();
                c
            })
            .collect();
        let output_bytes = output.metadata()?.len();
        let c = Cut {
            version: 1,
            profile: "keyed_stages_process_fixture".into(),
            id: epoch,
            plan: plan.clone(),
            sql: sql.clone(),
            state,
            sources,
            processed,
            output_bytes,
            output_sha256: prefix(&output_path, output_bytes)?,
            final_cut,
        };
        let payload = serde_json::to_string(&c)?;
        let envelope = Envelope {
            version: 1,
            sha256: hash(payload.as_bytes()),
            payload,
        };
        let path = root.join(format!("cut-{epoch:020}.json"));
        atomic(&path, &serde_json::to_vec(&envelope)?)?;
        if processed >= cut_after && phase == "prepared" {
            hold(root, &phase, &path, processed);
        }
        atomic(
            &root.join("LATEST"),
            path.file_name().unwrap().to_str().unwrap().as_bytes(),
        )?;
        if processed >= cut_after && phase == "committed" || final_cut && phase == "final" {
            hold(root, &phase, &path, processed);
        }
        Ok(path)
    };
    if previous.is_none() {
        checkpoint(&mut runtime, &readers, processed, false, &mut output)?;
    }
    while !runtime.complete() {
        for (port, r) in readers.iter_mut().enumerate() {
            if r.cut.ended {
                continue;
            }
            if r.pending.is_empty() {
                match r.input.as_mut().unwrap().poll()? {
                    InputPoll::Batch(batch) => {
                        r.pending = batch_rows(&batch)?.into();
                        r.cut.state = r.input.as_ref().unwrap().snapshot();
                    }
                    InputPoll::Idle => continue,
                    InputPoll::End => {
                        r.cut.ended = true;
                        runtime.end(port, r.cut.delivered, &Control)?;
                        continue;
                    }
                }
            }
            if let Some(row) = r.pending.pop_front() {
                r.cut.delivered += 1;
                processed += 1;
                runtime.push(
                    port,
                    r.cut.delivered,
                    Change {
                        op: RowOp::Insert,
                        row,
                    },
                    &Control,
                )?;
                while !runtime.idle() {
                    if let Some(c) = runtime.next_via(
                        &mut |_, _, schema, c| {
                            let bytes = change_batch::encode(schema, &[c], 262144)?;
                            Ok(change_batch::decode(schema, &bytes, 262144)?.remove(0))
                        },
                        &Control,
                    )? {
                        serde_json::to_writer(
                            &mut output,
                            &serde_json::json!({"op":match c.op{RowOp::Insert=>"+I",RowOp::UpdateBefore=>"-U",RowOp::UpdateAfter=>"+U",RowOp::Delete=>"-D"},"values":c.row.iter().map(v1::Value::from).collect::<Vec<_>>(),"version":1}),
                        )?;
                        output.write_all(b"\n")?;
                    }
                }
            }
        }
        if processed >= cut_after && phase == "inflight" {
            output.sync_all()?;
            hold(
                root,
                &phase,
                &root.join(fs::read_to_string(root.join("LATEST"))?),
                processed,
            );
        }
        if processed >= cut_after
            && !runtime.complete()
            && matches!(phase.as_str(), "prepared" | "committed")
        {
            checkpoint(&mut runtime, &readers, processed, false, &mut output)?;
        }
    }
    if !previous.as_ref().is_some_and(|c| c.final_cut) {
        checkpoint(&mut runtime, &readers, processed, true, &mut output)?;
    }
    let mut rows = vec![];
    runtime.materialized_rows(
        &mut |row, n| {
            for _ in 0..n {
                rows.push(row.iter().map(v1::Value::from).collect::<Vec<_>>());
            }
            Ok(())
        },
        &Control,
    )?;
    let groups = (0..runtime.layout().stages.len())
        .map(|s| runtime.stage(s)?.group_owners())
        .collect::<Result<Vec<_>>>()?;
    let result = serde_json::json!({"status":"passed","scope":"keyed component fixture, not public SQL/Worker deployment","pid":std::process::id(),"processed":processed,"rows":rows,"schema":plan.clone().decode()?.output_schema.iter().map(v1::Field::from).collect::<Vec<_>>(),"changes":runtime.emitted(),"group_owners":groups,"output":output_path,"output_sha256":prefix(&output_path,output.metadata()?.len())?,"latest":root.join(fs::read_to_string(root.join("LATEST"))?)});
    atomic(
        &root.join("result.json"),
        &serde_json::to_vec_pretty(&result)?,
    )?;
    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}
