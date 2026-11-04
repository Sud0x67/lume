//! Owned multi-process fixture for production keyed owners and data31.
//! Typed RowOp input and local files are test controls, not public SQL admission.
use lume_application::*;
use lume_cluster::hash_channel::*;
use lume_core::*;
use lume_engine::{
    change_graph::ChangeFlow,
    change_record::ChangeRecord,
    keyed_cut::{KeyedStageSnapshot, OwnerSnapshot},
    keyed_merge::KeyedOutputMerge,
    keyed_owner::KeyedOwner,
    keyed_plan::KeyedStagePlan,
    keyed_router::KeyedRouter,
    keyed_stage::KeyedStageRuntime,
    plan_wire,
};
use lume_sql::FlinkSqlFrontend;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
type Any<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
struct Control {
    stop: AtomicBool,
    deadline: Instant,
}
impl Control {
    fn new() -> Self {
        Self {
            stop: AtomicBool::new(false),
            deadline: Instant::now() + Duration::from_secs(100),
        }
    }
}
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        self.stop.load(Ordering::SeqCst) || Instant::now() > self.deadline
    }
}
fn pause(c: &Control) -> Any<()> {
    if c.cancelled() {
        return Err("fixture cancelled/deadline".into());
    }
    thread::sleep(Duration::from_millis(2));
    Ok(())
}
fn hash(b: &[u8]) -> String {
    format!("{:x}", Sha256::digest(b))
}
fn atomic(path: &Path, bytes: &[u8]) -> Any<()> {
    let tmp = path.with_extension("pending");
    let mut f = File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(tmp, path)?;
    File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}
fn put(path: &Path, value: &impl Serialize) -> Any<()> {
    atomic(path, &serde_json::to_vec(value)?)
}
fn get<T: serde::de::DeserializeOwned>(p: &Path) -> Any<T> {
    Ok(serde_json::from_slice(&fs::read(p)?)?)
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    sql: Option<String>,
    backend: String,
    parallelism: u16,
    cut_after: usize,
    hold: Option<String>,
    hold_after: Option<usize>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Event {
    port: usize,
    change: ChangeRecord,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Frozen {
    version: u32,
    plan: plan_wire::Plan,
    backend: String,
    parallelism: u16,
    saved: Option<KeyedStageSnapshot>,
    floor: u64,
    input_addr: String,
    inputs: Vec<Binding>,
    outputs: Vec<Binding>,
}
impl Frozen {
    fn config(&self) -> Any<SessionConfig> {
        let mut c = SessionConfig {
            memory_limit_bytes: 96 * 1024 * 1024,
            ..Default::default()
        };
        c.state.backend = match self.backend.as_str() {
            "memory" => StateBackend::Memory,
            "disk" => StateBackend::Disk,
            _ => return Err("unknown backend".into()),
        };
        Ok(c)
    }
    fn graph(&self) -> Any<ChangeGraph> {
        if self.version != 1 {
            return Err("unknown fixture version".into());
        }
        Ok(ChangeGraph::compile(
            &self.plan.clone().decode()?,
            ChangelogMode::Retract,
        )?)
    }
    fn plan(&self) -> Any<KeyedStagePlan> {
        Ok(KeyedStagePlan::new(
            &self.graph()?,
            0,
            KeyGroupLayout::new(8, self.parallelism)?,
            &self.config()?,
        )?)
    }
    fn eof(&self) -> Vec<bool> {
        self.saved.as_ref().map_or_else(
            || vec![false; self.inputs_width()],
            |s| s.ports.iter().map(|p| p.ended).collect(),
        )
    }
    fn inputs_width(&self) -> usize {
        self.graph().unwrap().ports.len()
    }
    fn spec(&self, owner: u16, side: Side) -> Any<StreamSpec> {
        Ok(StreamSpec::new(
            self.plan()?,
            owner,
            side,
            self.eof(),
            self.floor,
        )?)
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cut {
    version: u32,
    profile: String,
    id: u64,
    plan: plan_wire::Plan,
    image: KeyedStageSnapshot,
    processed: usize,
    events_sha256: String,
    output_bytes: u64,
    output_sha256: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    payload: String,
    sha256: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Round {
    epoch: u64,
}
impl Round {
    fn mark(&self) -> InputBarrier {
        InputBarrier {
            epoch: self.epoch,
            purpose: BarrierPurpose::Checkpoint,
            correlation_id: Some(format!("fixture-{}", self.epoch)),
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PullRequest {
    owner: usize,
    pull: Pull,
}
struct Server {
    addr: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}
impl Server {
    fn start(channels: Vec<Arc<HashChannel>>) -> Any<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?.to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let handle = thread::spawn(move || {
            while !flag.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let result = (|| -> Any<()> {
                            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
                            stream.set_write_timeout(Some(Duration::from_secs(2)))?;
                            let mut line = String::new();
                            BufReader::new((&mut stream).take(16385)).read_line(&mut line)?;
                            if line.len() > 16384 {
                                return Err("oversize fixture pull".into());
                            }
                            let request: PullRequest = serde_json::from_str(&line)?;
                            let data = channels
                                .get(request.owner)
                                .ok_or("unknown fixture channel")?
                                .pull(&request.pull)?;
                            match data {
                                Some(b) => {
                                    stream.write_all(&[1])?;
                                    stream.write_all(&(b.len() as u32).to_le_bytes())?;
                                    stream.write_all(&b)?;
                                }
                                None => stream.write_all(&[0])?,
                            }
                            Ok(())
                        })();
                        if let Err(e) = result {
                            let b = e.to_string().into_bytes();
                            let _ = stream.write_all(&[2]);
                            let _ = stream.write_all(&(b.len() as u32).to_le_bytes());
                            let _ = stream.write_all(&b);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Self {
            addr,
            stop,
            handle: Some(handle),
        })
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}
fn pull(addr: &str, owner: usize, b: &Binding, ack: u64) -> Any<Option<Vec<u8>>> {
    let mut s = TcpStream::connect_timeout(&addr.parse()?, Duration::from_secs(2))?;
    s.set_read_timeout(Some(Duration::from_secs(3)))?;
    s.set_write_timeout(Some(Duration::from_secs(3)))?;
    serde_json::to_writer(
        &mut s,
        &PullRequest {
            owner,
            pull: Pull {
                binding: b.clone(),
                ack,
                credit_bytes: CAPACITY,
            },
        },
    )?;
    s.write_all(b"\n")?;
    let mut tag = [0];
    s.read_exact(&mut tag)?;
    if tag[0] == 0 {
        return Ok(None);
    }
    let mut size = [0; 4];
    s.read_exact(&mut size)?;
    let n = u32::from_le_bytes(size) as usize;
    if n > FRAME_LIMIT + 65540 {
        return Err("oversize fixture response".into());
    }
    let mut data = vec![0; n];
    s.read_exact(&mut data)?;
    if tag[0] != 1 {
        return Err(String::from_utf8_lossy(&data).into_owned().into());
    }
    Ok(Some(data))
}
fn identity(path: &Path, extra: serde_json::Value) -> Any<()> {
    let exe = std::env::current_exe()?;
    put(
        path,
        &serde_json::json!({"pid":std::process::id(),"exe":exe,"sha256":hash(&fs::read(&exe)?),"cmdline":std::env::args().collect::<Vec<_>>(),"extra":extra}),
    )
}
fn owner(attempt: &Path, index: u16) -> Any<()> {
    let frozen: Frozen = get(&attempt.join("frozen.json"))?;
    let plan = frozen.plan()?;
    let c = Control::new();
    let dir = attempt.join(format!("owner-{index}"));
    fs::create_dir_all(&dir)?;
    let mut runtime =
        KeyedOwner::open(plan, index, &dir.join("working"), frozen.saved.as_ref(), &c)?;
    let output = Arc::new(HashChannel::new(
        frozen.outputs[index as usize].clone(),
        frozen.spec(index, Side::Output)?,
    )?);
    let server = Server::start(vec![output.clone()])?;
    identity(
        &dir.join("process.json"),
        serde_json::json!({"owner":index,"addr":server.addr}),
    )?;
    let seq = output.ready(&c)?;
    output.wait(seq, &c)?;
    let mut receiver = HashReceiver::new(
        frozen.inputs[index as usize].clone(),
        frozen.spec(index, Side::Input)?,
    )?;
    let mut expected = frozen.floor;
    loop {
        let Some(bytes) = pull(
            &frozen.input_addr,
            index as usize,
            &frozen.inputs[index as usize],
            receiver.ack(),
        )?
        else {
            pause(&c)?;
            continue;
        };
        if attempt.join("round.json").exists() {
            let r: Round = get(&attempt.join("round.json"))?;
            if r.epoch > expected {
                receiver.expect_barrier(&r.mark())?;
                expected = r.epoch;
            }
        }
        let event = receiver.accept(&bytes)?;
        match event {
            Received::Replay => continue,
            Received::Ready => {}
            Received::Input(r) => {
                runtime.push(r, &c)?;
                drain(&mut runtime, &output, &c)?;
                output.boundary(&c)?;
            }
            Received::SourceEnd(port) => {
                runtime.end_source(port, &c)?;
                drain(&mut runtime, &output, &c)?;
                output.boundary(&c)?;
            }
            Received::Barrier(mark) => {
                let epoch = mark.epoch;
                let point = runtime.snapshot(&dir.join(format!("cut-{epoch}")), epoch, &c)?;
                put(&dir.join(format!("prepared-{epoch}.json")), &point)?;
                let seq = output.barrier(&mark, &c)?;
                output.wait(seq, &c)?;
                let release: Envelope = get(&attempt.join(format!("release-{epoch}.json")))?;
                if release.version != 1 || hash(release.payload.as_bytes()) != release.sha256 {
                    return Err("invalid fixture release".into());
                }
                let committed: Cut = serde_json::from_str(&release.payload)?;
                if committed.id != epoch || committed.profile != "owner_exchange_fixture" {
                    return Err("foreign fixture release".into());
                }
                receiver.barrier_committed(&mark)?;
                continue;
            }
            Received::End => {
                if !runtime.complete() {
                    return Err("owner ended with incomplete state".into());
                }
                let seq = output.end(&c)?;
                output.wait(seq, &c)?;
                receiver.applied()?;
                pull(
                    &frozen.input_addr,
                    index as usize,
                    &frozen.inputs[index as usize],
                    receiver.ack(),
                )?;
                put(
                    &dir.join("done.json"),
                    &serde_json::json!({"owner":index,"input":runtime.received(),"output":runtime.output(),"channel":output.stats()}),
                )?;
                return Ok(());
            }
            _ => return Err("wrong owner stream side".into()),
        }
        receiver.applied()?;
    }
}
fn drain(runtime: &mut KeyedOwner, output: &HashChannel, c: &Control) -> Any<()> {
    while !runtime.idle() {
        if let Some(r) = runtime.next(c)? {
            output.output(&r, c)?;
        }
    }
    Ok(())
}
struct Merged {
    runtime: KeyedOutputMerge,
    log: File,
    barriers: BTreeMap<u64, BTreeSet<u16>>,
    ends: BTreeSet<u16>,
    errors: Vec<String>,
}
fn receive_output(
    attempt: &Path,
    f: &Frozen,
    owner: u16,
    shared: &Arc<Mutex<Merged>>,
    c: &Control,
) -> Any<()> {
    let process = attempt.join(format!("owner-{owner}/process.json"));
    while !process.exists() {
        pause(c)?;
    }
    let proof: serde_json::Value = get(&process)?;
    let addr = proof["extra"]["addr"]
        .as_str()
        .ok_or("missing output address")?;
    let b = &f.outputs[owner as usize];
    let mut receiver = HashReceiver::new(b.clone(), f.spec(owner, Side::Output)?)?;
    let mut expected = f.floor;
    loop {
        let Some(bytes) = pull(addr, 0, b, receiver.ack())? else {
            pause(c)?;
            continue;
        };
        if attempt.join("round.json").exists() {
            let r: Round = get(&attempt.join("round.json"))?;
            if r.epoch > expected {
                receiver.expect_barrier(&r.mark())?;
                expected = r.epoch;
            }
        }
        match receiver.accept(&bytes)? {
            Received::Replay => continue,
            Received::Output(r) => {
                let mut m = shared.lock().unwrap();
                m.runtime.accept(owner, &r)?;
                serde_json::to_writer(&mut m.log, &ChangeRecord::from_change(&r.change))?;
                m.log.write_all(b"\n")?;
            }
            Received::Barrier(mark) => {
                shared
                    .lock()
                    .unwrap()
                    .barriers
                    .entry(mark.epoch)
                    .or_default()
                    .insert(owner);
                let release = attempt.join(format!("release-{}.json", mark.epoch));
                while !release.exists() {
                    pause(c)?;
                }
                receiver.barrier_committed(&mark)?;
                continue;
            }
            Received::End => {
                receiver.applied()?;
                pull(addr, 0, b, receiver.ack())?;
                shared.lock().unwrap().ends.insert(owner);
                return Ok(());
            }
            Received::Ready | Received::Boundary => {}
            _ => return Err("wrong merger stream side".into()),
        }
        receiver.applied()?;
    }
}
struct Children(Vec<Child>);
impl Drop for Children {
    fn drop(&mut self) {
        for c in &mut self.0 {
            if c.try_wait().ok().flatten().is_none() {
                let _ = c.kill();
            }
            let _ = c.wait();
        }
    }
}
fn hold(attempt: &Path, phase: &str, c: &Control) -> Any<()> {
    put(
        &attempt.join("gate.json"),
        &serde_json::json!({"pid":std::process::id(),"phase":phase}),
    )?;
    while !attempt.join("CONTINUE").exists() {
        pause(c)?;
    }
    Ok(())
}
fn check(shared: &Arc<Mutex<Merged>>, children: &mut Children, c: &Control) -> Any<()> {
    let m = shared.lock().unwrap();
    if !m.errors.is_empty() {
        return Err(m.errors.join("; ").into());
    }
    drop(m);
    for child in &mut children.0 {
        if let Some(status) = child.try_wait()?
            && !status.success()
        {
            return Err(format!("owner {} failed {status}", child.id()).into());
        }
    }
    if c.cancelled() {
        return Err("fixture deadline".into());
    }
    Ok(())
}
struct CommitContext<'a> {
    root: &'a Path,
    attempt: &'a Path,
    frozen: &'a Frozen,
    shared: &'a Arc<Mutex<Merged>>,
    fanout: &'a HashFanout,
    request: &'a Request,
    events_sha: &'a str,
    c: &'a Control,
}
impl CommitContext<'_> {
    fn cut(
        &self,
        router: &mut KeyedRouter,
        id: u64,
        processed: usize,
        children: &mut Children,
    ) -> Any<KeyedStageSnapshot> {
        let round = Round { epoch: id };
        put(&self.attempt.join("round.json"), &round)?;
        let prepared =
            router.snapshot(&self.attempt.join(format!("router-cut-{id}")), id, self.c)?;
        let fence = self.fanout.enqueue_barrier(&round.mark(), self.c)?;
        loop {
            check(self.shared, children, self.c)?;
            if self
                .shared
                .lock()
                .unwrap()
                .barriers
                .get(&id)
                .is_some_and(|s| s.len() == self.frozen.parallelism as usize)
            {
                break;
            }
            pause(self.c)?;
        }
        let mut owners = vec![];
        for owner in 0..self.frozen.parallelism {
            owners.push(get::<OwnerSnapshot>(
                &self
                    .attempt
                    .join(format!("owner-{owner}/prepared-{id}.json")),
            )?);
        }
        let image = self
            .shared
            .lock()
            .unwrap()
            .runtime
            .assemble(&prepared, &owners)?;
        let _audit = KeyedStageRuntime::open(
            &self.frozen.graph()?,
            0,
            self.frozen.plan()?.spec().layout,
            &self.frozen.config()?,
            &self.attempt.join(format!("audit-{id}")),
            Some(&image),
            self.c,
        )?;
        if self.request.hold.as_deref() == Some("prepared")
            && processed >= self.request.hold_after.unwrap_or(0)
        {
            hold(self.attempt, "prepared", self.c)?;
        }
        let mut merged = self.shared.lock().unwrap();
        merged.log.flush()?;
        merged.log.sync_all()?;
        let bytes = fs::read(self.root.join("output.jsonl"))?;
        let cut = Cut {
            version: 1,
            profile: "owner_exchange_fixture".into(),
            id,
            plan: self.frozen.plan.clone(),
            image: image.clone(),
            processed,
            events_sha256: self.events_sha.into(),
            output_bytes: bytes.len() as u64,
            output_sha256: hash(&bytes),
        };
        let payload = serde_json::to_string(&cut)?;
        let envelope = Envelope {
            version: 1,
            sha256: hash(payload.as_bytes()),
            payload,
        };
        let name = format!("cut-{id}.json");
        put(&self.root.join(&name), &envelope)?;
        atomic(&self.root.join("LATEST"), name.as_bytes())?;
        drop(merged);
        if self.request.hold.as_deref() == Some("committed")
            && processed >= self.request.hold_after.unwrap_or(0)
        {
            hold(self.attempt, "committed", self.c)?;
        }
        put(&self.attempt.join(format!("release-{id}.json")), &envelope)?;
        self.fanout.wait_fence(&fence, self.c)?;
        Ok(image)
    }
}
fn read_cut(root: &Path) -> Any<Option<Cut>> {
    if !root.join("LATEST").exists() {
        return Ok(None);
    }
    let name = fs::read_to_string(root.join("LATEST"))?;
    if !name.starts_with("cut-") || !name.ends_with(".json") || name.contains(['/', '\\']) {
        return Err("bad fixture latest".into());
    }
    let e: Envelope = get(&root.join(name))?;
    if e.version != 1 || hash(e.payload.as_bytes()) != e.sha256 {
        return Err("fixture cut checksum".into());
    }
    let c: Cut = serde_json::from_str(&e.payload)?;
    if c.version != 1 || c.profile != "owner_exchange_fixture" {
        return Err("wrong fixture cut".into());
    }
    Ok(Some(c))
}
fn run(root: &Path, path: &Path) -> Any<()> {
    fs::create_dir_all(root)?;
    let request: Request = get(path)?;
    let previous = read_cut(root)?;
    let plan = if let Some(s) = &previous {
        s.plan.clone()
    } else {
        let mut s = Session::default();
        let mut p = None;
        for stmt in FlinkSqlFrontend.parse(request.sql.as_ref().ok_or("SQL required")?)? {
            if let Prepared::Plan(plan) = s.prepare(stmt)? {
                p = Some(plan);
            }
        }
        plan_wire::Plan::encode(&p.ok_or("query required")?)?
    };
    let event_bytes = fs::read(root.join("events.json"))?;
    let events: Vec<Event> = serde_json::from_slice(&event_bytes)?;
    let events_sha = hash(&event_bytes);
    let floor = previous.as_ref().map_or(0, |c| c.id);
    let processed = previous.as_ref().map_or(0, |c| c.processed);
    let output = root.join("output.jsonl");
    let log = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&output)?;
    if let Some(c) = &previous {
        let bytes = fs::read(&output)?;
        if c.events_sha256 != events_sha
            || c.processed > events.len()
            || c.image
                .ports
                .iter()
                .map(|p| p.sequence as usize)
                .sum::<usize>()
                != c.processed
            || bytes.len() < (c.output_bytes as usize)
            || hash(&bytes[..c.output_bytes as usize]) != c.output_sha256
        {
            return Err("fixture input/output prefix mismatch".into());
        }
        let mut flow = ChangeFlow::default();
        for line in bytes[..c.output_bytes as usize]
            .split(|b| *b == b'\n')
            .filter(|b| !b.is_empty())
        {
            flow.observe(&serde_json::from_slice::<ChangeRecord>(line)?.decode()?)?;
        }
        if flow != c.image.output {
            return Err("fixture log does not match merged cut".into());
        }
        log.set_len(c.output_bytes)?;
    } else {
        log.set_len(0)?;
    }
    drop(log);
    let attempt = root.join(format!("attempt-{}", std::process::id()));
    fs::create_dir(&attempt)?;
    atomic(&root.join("ATTEMPT"), attempt.to_str().unwrap().as_bytes())?;
    identity(
        &attempt.join("process.json"),
        serde_json::json!({"role":"router_merger"}),
    )?;
    let make = |i: u16, output: bool| Binding {
        job_id: root.file_name().unwrap().to_string_lossy().into(),
        edge_id: format!("{}-{i}", if output { "out" } else { "in" }),
        coordinator_id: format!("coord-{}", std::process::id()),
        producer_instance: if output {
            format!("owner-{i}")
        } else {
            "router".into()
        },
        producer_attempt: if output {
            format!("owner-{}-{i}", std::process::id())
        } else {
            format!("router-{}", std::process::id())
        },
        consumer_instance: if output {
            "merge".into()
        } else {
            format!("owner-{i}")
        },
        consumer_attempt: format!("consumer-{}-{i}-{output}", std::process::id()),
    };
    let mut frozen = Frozen {
        version: 1,
        plan,
        backend: request.backend.clone(),
        parallelism: request.parallelism,
        saved: previous.map(|c| c.image),
        floor,
        input_addr: String::new(),
        inputs: (0..request.parallelism).map(|i| make(i, false)).collect(),
        outputs: (0..request.parallelism).map(|i| make(i, true)).collect(),
    };
    let p = frozen.plan()?;
    let c = Arc::new(Control::new());
    let fanout = HashFanout::new(p.clone(), frozen.inputs.clone(), frozen.eof(), floor)?;
    let server = Server::start(fanout.channels().to_vec())?;
    frozen.input_addr = server.addr.clone();
    put(&attempt.join("frozen.json"), &frozen)?;
    let mut router = KeyedRouter::open(
        p.clone(),
        &attempt.join("router-working"),
        frozen.saved.as_ref(),
        c.as_ref(),
    )?;
    let shared = Arc::new(Mutex::new(Merged {
        runtime: KeyedOutputMerge::new(p, frozen.saved.as_ref())?,
        log: OpenOptions::new().append(true).open(output)?,
        barriers: BTreeMap::new(),
        ends: BTreeSet::new(),
        errors: vec![],
    }));
    let mut children = Children(vec![]);
    let mut threads = vec![];
    for owner in 0..request.parallelism {
        let f = File::create(attempt.join(format!("owner-{owner}.log")))?;
        children.0.push(
            Command::new(std::env::current_exe()?)
                .arg("owner")
                .arg(&attempt)
                .arg(owner.to_string())
                .stdout(f.try_clone()?)
                .stderr(f)
                .spawn()?,
        );
        let a = attempt.clone();
        let f: Frozen = get(&attempt.join("frozen.json"))?;
        let state = shared.clone();
        let ctl = c.clone();
        threads.push(thread::spawn(move || {
            if let Err(e) = receive_output(&a, &f, owner, &state, ctl.as_ref()) {
                state.lock().unwrap().errors.push(e.to_string());
                ctl.stop.store(true, Ordering::SeqCst);
            }
        }));
    }
    fanout.ready(c.as_ref())?;
    let context = CommitContext {
        root,
        attempt: &attempt,
        frozen: &frozen,
        shared: &shared,
        fanout: &fanout,
        request: &request,
        events_sha: &events_sha,
        c: c.as_ref(),
    };
    let mut index = processed;
    let mut epoch = floor;
    for event in events.iter().skip(processed) {
        check(&shared, &mut children, c.as_ref())?;
        let sequence = router
            .port_cuts()
            .get(event.port)
            .ok_or("unknown event port")?
            .sequence
            + 1;
        if let Some(record) = router.route(
            event.port,
            sequence,
            event.change.clone().decode()?,
            c.as_ref(),
        )? {
            fanout.input(&record, c.as_ref())?;
        }
        index += 1;
        if request.hold.as_deref() == Some("inflight") && index == request.hold_after.unwrap_or(0) {
            hold(&attempt, "inflight", c.as_ref())?;
        }
        if index == request.cut_after {
            epoch += 1;
            context.cut(&mut router, epoch, index, &mut children)?;
        }
    }
    for port in 0..router.port_cuts().len() {
        let cut = &router.port_cuts()[port];
        if !cut.ended {
            let sequence = cut.sequence;
            router.end(port, sequence, c.as_ref())?;
            fanout.source_end(port, c.as_ref())?;
        }
    }
    epoch += 1;
    let image = context.cut(&mut router, epoch, index, &mut children)?;
    fanout.end(c.as_ref())?;
    loop {
        check(&shared, &mut children, c.as_ref())?;
        if shared.lock().unwrap().ends.len() == request.parallelism as usize {
            break;
        }
        pause(c.as_ref())?;
    }
    for t in threads {
        t.join().map_err(|_| "merger thread panicked")?;
    }
    for child in &mut children.0 {
        if !child.wait()?.success() {
            return Err("owner exit failed".into());
        }
    }
    let mut audit = KeyedStageRuntime::open(
        &frozen.graph()?,
        0,
        frozen.plan()?.spec().layout,
        &frozen.config()?,
        &attempt.join("result-audit"),
        Some(&image),
        c.as_ref(),
    )?;
    let mut rows = BTreeMap::<Vec<String>, u64>::new();
    audit.materialized_rows(
        &mut |r, n| {
            *rows.entry(r.iter().map(Value::key).collect()).or_default() += n;
            Ok(())
        },
        c.as_ref(),
    )?;
    put(
        &root.join("result.json"),
        &serde_json::json!({"profile":"owner_exchange_fixture","public_parallel_sql_delivered":false,"attempt":attempt,"processed":index,"parallelism":request.parallelism,"schema":frozen.plan()?.output_schema().iter().map(lume_engine::wire::v1::Field::from).collect::<Vec<_>>(),"groups":image.groups.iter().map(|g|(g.key_group,g.owner)).collect::<Vec<_>>(),"rows":rows.into_iter().collect::<Vec<_>>(),"channels":fanout.channels().iter().map(|c|c.stats()).collect::<Vec<_>>(),"output":image.output}),
    )?;
    Ok(())
}
fn main() -> Any<()> {
    let a = std::env::args().collect::<Vec<_>>();
    match a.get(1).map(String::as_str) {
        Some("run") => run(
            Path::new(a.get(2).ok_or("root required")?),
            Path::new(a.get(3).ok_or("request required")?),
        ),
        Some("owner") => owner(
            Path::new(a.get(2).ok_or("attempt required")?),
            a.get(3).ok_or("owner required")?.parse()?,
        ),
        _ => Err("usage: run ROOT REQUEST | owner ATTEMPT INDEX".into()),
    }
}
