//! Native Worker29 global owner. Query data travels directly between Workers;
//! this owner collects prepared cuts and decides one SQL output transaction.
use crate::{
    client::{Http, normalize},
    protocol::{self, Event, Identity, Info, REPORT_RESERVATION},
    stage_compute::StageCompute,
    stage_wire::{self as wire, Deployment, Placement, Status},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_stages_checkpoint::{Collector, Round, Spec},
    change_stages_commit::{self, Lineage},
    change_task_checkpoint::Submission,
    checkpoint, plan_wire,
};
use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[derive(Clone)]
struct Endpoint {
    url: String,
    info: Info,
    observed: u64,
    state: &'static str,
}
pub struct StagedRuntime {
    pub(crate) http: Http,
    endpoints: Mutex<Vec<Endpoint>>,
    pub(crate) owner: String,
    pub(crate) profile: u32,
    sequence: AtomicU64,
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
fn check(k: &dyn ExecutionControl) -> Result<()> {
    if k.cancelled() {
        Err(Error::new(
            ErrorCode::Cancelled,
            "staged SQL execution cancelled",
        ))
    } else {
        Ok(())
    }
}
impl StagedRuntime {
    pub fn connect(urls: Vec<String>) -> Result<Self> {
        Self::connect_profile(urls, 30)
    }
    pub fn connect_profile(urls: Vec<String>, profile: u32) -> Result<Self> {
        if !matches!(profile, 29 | 30) {
            return Err(error("staged admission profile must be29 or30"));
        }
        if urls.is_empty() {
            return Err(error("staged runtime needs Workers"));
        }
        let http = Http::new()?;
        let mut endpoints = vec![];
        let mut seen = BTreeSet::new();
        for url in urls {
            let parsed = reqwest::Url::parse(&url).map_err(error)?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.path() != "/"
                || parsed.query().is_some()
                || parsed.fragment().is_some()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
            {
                return Err(error("Worker must be an HTTP(S) origin"));
            }
            let url = url.trim_end_matches('/').to_owned();
            let info: Info = http.get(format!("{url}/rpc/v1/info"))?;
            let cap: serde_json::Value = http.get(format!("{url}/rpc/v29/info"))?;
            if profile == 30 {
                require30(&http, &url)?;
            }
            if cap["version"] != 29
                || cap["staged_sql_changes"] != true
                || !seen.insert(info.instance_id.clone())
            {
                return Err(Error::unsupported(
                    "distinct Worker29 instances are required",
                ));
            }
            endpoints.push(Endpoint {
                url,
                info,
                observed: now(),
                state: "running",
            });
        }
        Ok(Self {
            http,
            endpoints: Mutex::new(endpoints),
            owner: format!("staged-{}-{}", std::process::id(), now()),
            profile,
            sequence: AtomicU64::new(0),
        })
    }
    pub(crate) fn refresh(&self) -> Result<()> {
        let urls = self
            .endpoints
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.url.clone())
            .collect::<Vec<_>>();
        for url in urls {
            let result = (|| {
                let info: Info = self.http.get(format!("{url}/rpc/v1/info"))?;
                let cap: serde_json::Value = self.http.get(format!("{url}/rpc/v29/info"))?;
                if self.profile == 30 {
                    require30(&self.http, &url)?;
                }
                if cap["version"] != 29 || cap["staged_sql_changes"] != true {
                    return Err(Error::unsupported("Worker no longer supports staged SQL"));
                }
                Ok(info)
            })();
            let mut endpoints = self.endpoints.lock().unwrap();
            let e = endpoints.iter_mut().find(|e| e.url == url).unwrap();
            match result {
                Ok(info) => {
                    e.info = info;
                    e.observed = now();
                    e.state = "running";
                }
                Err(e2) => {
                    e.state = "unavailable";
                    return Err(e2);
                }
            }
        }
        Ok(())
    }
    pub(crate) fn run_durable(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
        options: lume_engine::ExecutionOptions,
    ) -> Result<ExecutionResult> {
        self.validate_execution(p, c)?;
        check(k)?;
        if !options.reconcile_only {
            self.refresh()?;
        }
        let (plan, config, mut context) = normalize(p, c, x)?;
        if context.job_id.is_empty() {
            context.job_id = format!(
                "staged-job-{}-{}",
                std::process::id(),
                self.sequence.fetch_add(1, Ordering::Relaxed)
            );
        }
        let saved = context
            .restore_from
            .as_deref()
            .map(|p| change_stages_commit::read(p, k))
            .transpose()?;
        let (spec, directory) = if let Some(d) = &saved {
            let expected = plan_wire::Plan::encode(&checkpoint::durable_plan(&plan)?)?;
            if serde_json::to_vec(&expected).map_err(error)?
                != serde_json::to_vec(&d.spec.submission.plan).map_err(error)?
                || serde_json::to_vec(&lume_engine::wire::v1::SessionConfig::from(&config))
                    .map_err(error)?
                    != serde_json::to_vec(&d.spec.config).map_err(error)?
                || serde_json::to_vec(&lume_engine::change_task_checkpoint::StateConfig::encode(
                    &config.state,
                ))
                .map_err(error)?
                    != serde_json::to_vec(&d.spec.state_config).map_err(error)?
                || context.sql != d.spec.submission.sql
            {
                return Err(error(
                    "staged restore changed frozen SQL/plan/configuration",
                ));
            }
            (
                d.spec.clone(),
                Path::new(context.restore_from.as_ref().unwrap())
                    .parent()
                    .ok_or_else(|| error("restore has no directory"))?
                    .to_owned(),
            )
        } else {
            if context.job_id.is_empty()
                || context.job_id.contains(['/', '\\'])
                || matches!(context.job_id.as_str(), "." | "..")
            {
                return Err(error("staged execution requires a safe Job ID"));
            }
            let root = change_stages_commit::directory(&context)?;
            fs::create_dir_all(root.join("change-output")).map_err(error)?;
            let root = fs::canonicalize(root).map_err(error)?;
            let sink = root.join("change-output").to_string_lossy().into_owned();
            (
                Spec::new(
                    context.job_id.clone(),
                    Submission {
                        plan: plan_wire::Plan::encode(&checkpoint::durable_plan(&plan)?)?,
                        sql: context.sql.clone(),
                    },
                    &config,
                    sink,
                )?,
                root,
            )
        };
        if options.reconcile_only && saved.is_none() {
            return Err(error("staged reconciliation requires a decided cut"));
        }
        let mut lineage = Lineage::acquire(
            &directory,
            spec.clone(),
            saved.as_ref().map(|d| d.round.epoch),
            k,
        )?;
        let graph = spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let root_id = graph.ports.len() + layout.root;
        let run = self.sequence.fetch_add(1, Ordering::Relaxed);
        let owner = format!("{}-{run}", self.owner);
        let endpoints = self.endpoints.lock().unwrap().clone();
        let count = graph.ports.len() + layout.stages.len();
        if let Some(d) = &saved
            && (d.round.kind == "final" || options.reconcile_only)
        {
            let placement = Placement {
                coordinator_id: owner,
                participants: (0..count)
                    .map(|id| lume_engine::change_stages_checkpoint::Participant {
                        task_id: id,
                        worker_instance: endpoints[id % endpoints.len()].info.instance_id.clone(),
                        attempt_id: format!("reconcile-{run}-{id}-{}", self.owner),
                    })
                    .collect(),
            };
            drop(endpoints);
            lineage.reconcile(k, o)?;
            let mut root = StageCompute::open(
                spec.clone(),
                layout.root,
                placement,
                &directory.join("reconcile"),
                Some(d),
                k,
            )?;
            o.started();
            let result = root.result(d, k)?;
            o.recovery_ready(&result.rows, &result.metrics)?;
            return Ok(result);
        }
        let mut loads = endpoints
            .iter()
            .map(|e| WorkerLoad {
                active_tasks: e.info.active_tasks,
                reserved_bytes: e.info.reserved_bytes,
                retained_admissions: e.info.admitted_tasks,
            })
            .collect::<Vec<_>>();
        let mut assignments = vec![];
        for task in 0..count {
            let stage = task
                .checked_sub(graph.ports.len())
                .map(|i| &layout.stages[i]);
            let outgoing = stage.is_none() || stage.is_some_and(|s| s.id != layout.root);
            let overhead = REPORT_RESERVATION
                + if self.profile == 30 {
                    crate::admission_wire::VALIDATION_BYTES
                } else {
                    0
                }
                + crate::channel::RESERVATION
                    * (stage.map_or(0, |s| s.inputs.len()) as u64 + u64::from(outgoing));
            let candidate = (0..endpoints.len())
                .map(|i| (task + i) % endpoints.len())
                .find(|i| {
                    WorkerCapacity {
                        slots: endpoints[*i].info.slots,
                        memory_bytes: endpoints[*i].info.memory_bytes,
                        admission_limit: 512,
                    }
                    .admit(loads[*i], config.memory_limit_bytes as u64, overhead)
                    .is_ok()
                })
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ResourceExhausted,
                        "not enough Worker29 slots/bytes for the complete staged graph",
                    )
                })?;
            loads[candidate].active_tasks += 1;
            loads[candidate].retained_admissions += 1;
            loads[candidate].reserved_bytes += config.memory_limit_bytes as u64 + overhead;
            assignments.push(candidate);
        }
        let leases = crate::stage_heartbeat::Heartbeats::empty()?;
        let spec_sha256 = spec.fingerprint()?;
        let mut attempts = Vec::new();
        for (task, index) in assignments.iter().enumerate() {
            let identity = Identity {
                worker_instance: endpoints[*index].info.instance_id.clone(),
                coordinator_id: owner.clone(),
            };
            let request_id = format!("staged-{run}-{task}-{}", self.owner);
            let attempt = if self.profile == 30 {
                let until = Instant::now() + Duration::from_millis(protocol::LEASE_MS + 1000);
                let ticket = loop {
                    check(k)?;
                    match self.http.call::<crate::admission_wire::Ticket>(
                        format!("{}/rpc/v30/tasks/prepare", endpoints[*index].url),
                        Some(&crate::admission_wire::Prepare {
                            version: 30,
                            identity: identity.clone(),
                            request_id: request_id.clone(),
                            job_id: spec.job_id.clone(),
                            task_id: task,
                            spec_sha256: spec_sha256.clone(),
                        }),
                    ) {
                        Ok(t) => break t,
                        Err(e)
                            if matches!(e.code, ErrorCode::ResourceExhausted | ErrorCode::Io)
                                && Instant::now() < until =>
                        {
                            std::thread::sleep(Duration::from_millis(30))
                        }
                        Err(e) => return Err(e),
                    }
                };
                if ticket.version != 30 || !ticket.attempt_id.starts_with("a30-") {
                    return Err(error("invalid Worker-issued admission ticket"));
                }
                ticket.attempt_id
            } else {
                request_id
            };
            leases.add(&endpoints[*index].url, self.profile, &identity, &attempt);
            attempts.push(attempt);
        }
        let placement = Placement {
            coordinator_id: owner,
            participants: assignments
                .iter()
                .enumerate()
                .map(
                    |(task, index)| lume_engine::change_stages_checkpoint::Participant {
                        task_id: task,
                        worker_instance: endpoints[*index].info.instance_id.clone(),
                        attempt_id: attempts[task].clone(),
                    },
                )
                .collect(),
        };
        let urls = assignments
            .iter()
            .map(|i| endpoints[*i].url.clone())
            .collect::<Vec<_>>();
        let mut tasks = (0..count)
            .map(|id| Handle {
                deployment: Deployment {
                    version: 29,
                    spec: spec.clone(),
                    placement: placement.clone(),
                    task_id: id,
                    endpoints: urls.clone(),
                    directory: directory.to_string_lossy().into_owned(),
                    restore_from: context.restore_from.clone(),
                },
                url: urls[id].clone(),
                process_id: endpoints[assignments[id]].info.process_id,
                ack: 0,
                possible: false,
                started: false,
                status: None,
                done: None,
                metrics: None,
                changes: 0,
            })
            .collect::<Vec<_>>();
        drop(endpoints);
        if saved.is_some() {
            lineage.reconcile(k, o)?;
        }
        let result = (|| {
            for i in 0..tasks.len() {
                check(k)?;
                o.deployment_requested(&DeploymentIntent {
                    endpoint: tasks[i].url.clone(),
                    worker_instance: tasks[i].deployment.placement.participants[i]
                        .worker_instance
                        .clone(),
                    coordinator_id: placement.coordinator_id.clone(),
                    attempt_id: tasks[i].deployment.placement.participants[i]
                        .attempt_id
                        .clone(),
                })?;
                tasks[i].possible = true;
                let until = Instant::now() + Duration::from_millis(protocol::LEASE_MS + 1000);
                loop {
                    for task in &mut tasks[..i] {
                        self.pump(task, root_id, k, o)?;
                    }
                    let result = if self.profile == 30 {
                        self.http.call_timed::<Info>(
                            format!("{}/rpc/v30/tasks/deploy", tasks[i].url),
                            Some(&crate::admission_wire::Deployment {
                                version: 30,
                                task: tasks[i].deployment.clone(),
                            }),
                            Duration::from_secs(1),
                            k,
                        )
                    } else {
                        self.http.call_timed::<Info>(
                            format!("{}/rpc/v29/tasks/deploy", tasks[i].url),
                            Some(&tasks[i].deployment),
                            Duration::from_secs(30),
                            k,
                        )
                    };
                    match result.map_err(|e| {
                        self.classify_worker_error(
                            &format!("{}/rpc/v{}/tasks/deploy", tasks[i].url, self.profile),
                            e,
                        )
                    }) {
                        Ok(info) => {
                            if info.process_id != tasks[i].process_id {
                                return Err(Error::new(
                                    ErrorCode::Io,
                                    "Worker process changed during staged admission",
                                ));
                            }
                            if info.instance_id != placement.participants[i].worker_instance {
                                return Err(Error::new(
                                    ErrorCode::Io,
                                    "Worker instance replaced during staged admission",
                                ));
                            }
                            break;
                        }
                        Err(e) if e.code == ErrorCode::Io && Instant::now() < until => {
                            check(k)?;
                            std::thread::sleep(Duration::from_millis(10));
                        }
                        Err(e) => {
                            if e.code != ErrorCode::Io {
                                tasks[i].possible = false;
                            }
                            return Err(e);
                        }
                    }
                }
                o.task_deployed(&TaskPlacement {
                    task_id: Some(i),
                    role: if i < graph.ports.len() {
                        TaskRole::Source
                    } else {
                        TaskRole::Compute
                    },
                    worker_id: tasks[i].url.clone(),
                    attempt_id: placement.participants[i].attempt_id.clone(),
                    process_id: tasks[i].process_id,
                });
            }
            let mut began = false;
            let mut finishing = false;
            let mut initial = true;
            let mut active: Option<Active> = if saved.is_none() {
                Some(Active::new(
                    lineage.begin(
                        &SnapshotCommand {
                            kind: SnapshotKind::Checkpoint,
                            correlation_id: None,
                        },
                        placement.coordinator_id.clone(),
                        placement.participants.clone(),
                    )?,
                    make_round(&placement, 1, SnapshotKind::Checkpoint, None),
                    false,
                    o,
                )?)
            } else {
                None
            };
            let mut early = options.stop_before_input;
            if let Some(stop) = &early
                && let Some(claimed) = k.snapshot_command()
                && (claimed.kind != stop.kind || claimed.correlation_id != stop.correlation_id)
            {
                return Err(error(
                    "durable pre-input Stop disagrees with the live control",
                ));
            }
            let mut last = Instant::now();
            loop {
                check(k)?;
                for task in &mut tasks {
                    self.pump(task, root_id, k, o)?;
                }
                let metrics = aggregate(
                    &tasks,
                    graph.ports.len(),
                    saved
                        .as_ref()
                        .map_or(0, |d| d.stages[layout.root].state.emitted),
                    root_id,
                )?;
                o.metrics(&metrics);
                if !began && tasks.iter().all(|t| t.started) {
                    o.started();
                    began = true;
                }
                if tasks.iter().all(|t| t.done.is_some())
                    && let Some(mut r) = tasks[root_id].done.clone()
                {
                    let decision = lineage
                        .latest()
                        .ok_or_else(|| error("Worker completed without a global decision"))?;
                    if !finishing
                        || !matches!(decision.round.kind.as_str(), "stop" | "final")
                        || metrics.input_rows != decision.source_cut()?.input_rows
                        || metrics.output_rows != decision.output()?.flow.count
                        || r.output_files
                            != decision
                                .output()?
                                .files
                                .iter()
                                .map(|f| f.path.clone())
                                .collect::<Vec<_>>()
                        || r.schema != plan.output_schema
                    {
                        return Err(error(
                            "Worker result differs from its global terminal decision",
                        ));
                    }
                    r.metrics = metrics;
                    return Ok(r);
                }
                if initial && early.is_none() {
                    early = k.snapshot_command();
                }
                if initial
                    && let Some(old) = saved.as_ref()
                    && tasks
                        .iter()
                        .all(|t| t.status.as_ref().is_some_and(|s| s.ready))
                {
                    let mut root = StageCompute::open(
                        spec.clone(),
                        layout.root,
                        placement.clone(),
                        &directory.join("recovery-preview"),
                        Some(old),
                        k,
                    )?;
                    let preview = root.result(old, k)?;
                    o.recovery_ready(&preview.rows, &preview.metrics)?;
                    if let Some(command) = early.take() {
                        let r = make_round(
                            &placement,
                            old.round.epoch + 1,
                            command.kind,
                            command.correlation_id.clone(),
                        );
                        self.request_round(&tasks, &r, graph.ports.len(), k)?;
                        active = Some(Active::new(
                            lineage.begin(
                                &command,
                                placement.coordinator_id.clone(),
                                placement.participants.clone(),
                            )?,
                            r,
                            true,
                            o,
                        )?);
                    }
                    self.release(&tasks, &directory, old.round.epoch, k)?;
                    initial = false;
                }
                if let Some(a) = &mut active {
                    for (id, task) in tasks.iter().enumerate().take(count).skip(graph.ports.len()) {
                        if a.seen.contains(&id) {
                            continue;
                        }
                        if let Some(p) = task.status.as_ref().and_then(|s| s.prepared.as_ref()) {
                            if p.stage.participant != placement.participants[id] {
                                return Err(error(
                                    "prepared stage belongs to another task/attempt",
                                ));
                            }
                            if p.epoch < a.round.epoch {
                                if lineage.latest().is_some_and(|d| {
                                    d.round.epoch == p.epoch
                                        && d.round
                                            .fingerprint(&spec)
                                            .is_ok_and(|fp| fp == p.stage.round_sha256)
                                }) {
                                    continue;
                                }
                                return Err(error("unexpected stale stage preparation"));
                            }
                            if p.epoch != a.round.epoch
                                || p.stage.round_sha256 != a.round.fingerprint(&spec)?
                            {
                                return Err(error("stage preparation belongs to another round"));
                            }
                            for source in &p.sources {
                                a.collector.as_mut().unwrap().source(source.clone())?;
                            }
                            a.collector.as_mut().unwrap().stage(p.stage.clone())?;
                            a.seen.insert(id);
                        }
                    }
                    if a.collector.as_ref().is_some_and(Collector::ready) {
                        let mut a = active.take().unwrap();
                        let id = a.round.epoch;
                        let command = a.round.command()?;
                        let info =
                            match lineage.publish_observed(a.collector.take().unwrap(), k, || {
                                a.attempted = true
                            }) {
                                Ok(p) => p,
                                Err(e) => {
                                    a.fail(&e, o);
                                    return Err(e);
                                }
                            };
                        a.attempt.location = Some(info.location);
                        a.attempt.phase = SnapshotAttemptPhase::CommitDecided;
                        o.snapshot_progress(&a.attempt)?;
                        let token = match lineage.reconcile(k, o) {
                            Ok(t) => t,
                            Err(e) => {
                                a.fail(&e, o);
                                return Err(e);
                            }
                        };
                        a.attempt.phase = SnapshotAttemptPhase::Completed;
                        a.attempt.finished_at = Some(now());
                        o.snapshot_progress(&a.attempt)?;
                        if initial {
                            early = early.or_else(|| k.snapshot_command());
                            if let Some(command) = early.take() {
                                let round = make_round(
                                    &placement,
                                    id + 1,
                                    command.kind,
                                    command.correlation_id.clone(),
                                );
                                self.request_round(&tasks, &round, graph.ports.len(), k)?;
                                active = Some(Active::new(
                                    lineage.begin(
                                        &command,
                                        placement.coordinator_id.clone(),
                                        placement.participants.clone(),
                                    )?,
                                    round,
                                    true,
                                    o,
                                )?);
                            }
                        }
                        self.release(&tasks, &directory, token.epoch(), k)?;
                        if a.owned {
                            k.snapshot_completed(&command);
                        }
                        initial = false;
                        finishing =
                            matches!(command.kind, SnapshotKind::Stop | SnapshotKind::Final);
                        last = Instant::now();
                    }
                }
                if !initial && !finishing && active.is_none() {
                    let ended = tasks[graph.ports.len()..]
                        .iter()
                        .all(|t| t.status.as_ref().is_some_and(|s| s.ended));
                    let command = k.snapshot_command().map(|c| (c, true)).or_else(|| {
                        if ended {
                            Some((
                                SnapshotCommand {
                                    kind: SnapshotKind::Final,
                                    correlation_id: None,
                                },
                                false,
                            ))
                        } else {
                            config
                                .checkpoint_interval_ms
                                .filter(|ms| last.elapsed() >= Duration::from_millis(*ms))
                                .map(|_| {
                                    (
                                        SnapshotCommand {
                                            kind: SnapshotKind::Checkpoint,
                                            correlation_id: None,
                                        },
                                        false,
                                    )
                                })
                        }
                    });
                    if let Some((command, owned)) = command {
                        let epoch = lineage.latest().unwrap().round.epoch + 1;
                        let round = make_round(
                            &placement,
                            epoch,
                            command.kind,
                            command.correlation_id.clone(),
                        );
                        self.request_round(&tasks, &round, graph.ports.len(), k)?;
                        active = Some(Active::new(
                            lineage.begin(
                                &command,
                                placement.coordinator_id.clone(),
                                placement.participants.clone(),
                            )?,
                            round,
                            owned,
                            o,
                        )?);
                    }
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        })();
        let cleanup = self.retire(&mut tasks);
        drop(leases);
        let _ = self.refresh();
        match (result, cleanup) {
            (Ok(r), Ok(())) => Ok(r),
            (Err(e), _) => Err(e),
            (Ok(_), Err(e)) => Err(e),
        }
    }
    fn classify_worker_error(&self, url: &str, e: Error) -> Error {
        if e.code != ErrorCode::Conflict {
            return e;
        }
        let Some((origin, _)) = url.split_once("/rpc/") else {
            return e;
        };
        let expected = self
            .endpoints
            .lock()
            .unwrap()
            .iter()
            .find(|p| p.url == origin)
            .map(|p| p.info.instance_id.clone());
        if let Some(expected) = expected
            && self
                .http
                .get::<Info>(format!("{origin}/rpc/v1/info"))
                .is_ok_and(|i| i.instance_id != expected)
        {
            return Error::new(
                ErrorCode::Io,
                "staged Worker instance was replaced; the previous attempt remains fenced",
            );
        }
        e
    }
    // Status ACKs, exact round retries and release receipts are idempotent.
    // A lost response must not turn an already committed decision into failure.
    fn retry_call<T: serde::de::DeserializeOwned>(
        &self,
        url: String,
        body: Option<&impl serde::Serialize>,
        control: &dyn ExecutionControl,
        timeout: Duration,
    ) -> Result<T> {
        let until = Instant::now() + Duration::from_millis(protocol::LEASE_MS);
        loop {
            check(control)?;
            match self.http.call_timed(url.clone(), body, timeout, control) {
                Err(e) if e.code == ErrorCode::Conflict => {
                    return Err(self.classify_worker_error(&url, e));
                }
                Err(e) if e.code == ErrorCode::Io && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(30));
                }
                result => return result,
            }
        }
    }
    fn pump(
        &self,
        h: &mut Handle,
        root: usize,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<()> {
        if !h.possible {
            return Ok(());
        }
        let request = wire::StatusRequest {
            identity: h.identity(),
            ack: h.ack,
            cancel: k.cancelled(),
        };
        let response: Result<Status> = if self.profile == 30 {
            self.retry_call::<crate::admission_wire::Status>(
                format!("{}/rpc/v30/tasks/{}/status", h.url, h.id()),
                Some(&request),
                k,
                Duration::from_secs(1),
            )
            .and_then(|r| {
                if r.version == 30 {
                    Ok(r.task)
                } else {
                    Err(error("admission30 status version mismatch"))
                }
            })
        } else {
            self.retry_call(
                format!("{}/rpc/v29/tasks/{}/status", h.url, h.id()),
                Some(&request),
                k,
                Duration::from_secs(1),
            )
        };
        let status: Status = match response {
            Ok(s) => s,
            Err(e) => {
                if let Some(p) = self
                    .endpoints
                    .lock()
                    .unwrap()
                    .iter_mut()
                    .find(|e| e.url == h.url)
                {
                    p.state = "unavailable";
                }
                return Err(e);
            }
        };
        if status.version != 29 || status.report.info.instance_id != h.identity().worker_instance {
            return Err(Error::new(
                ErrorCode::Io,
                "staged Worker identity/protocol changed",
            ));
        }
        if let Some(p) = self
            .endpoints
            .lock()
            .unwrap()
            .iter_mut()
            .find(|e| e.url == h.url)
        {
            p.info = status.report.info.clone();
            p.observed = now();
            p.state = "running";
        }
        for f in &status.report.events {
            if f.sequence <= h.ack {
                continue;
            }
            if f.sequence != h.ack + 1 {
                return Err(error("staged report sequence skipped"));
            }
            match &f.event {
                Event::Started => h.started = true,
                Event::Changes(changes) if h.deployment.task_id == root => {
                    let changes = changes
                        .iter()
                        .map(|(op, row)| {
                            Ok(Change {
                                op: match op {
                                    0 => RowOp::Insert,
                                    1 => RowOp::UpdateBefore,
                                    2 => RowOp::UpdateAfter,
                                    3 => RowOp::Delete,
                                    _ => return Err(error("unknown staged output RowOp")),
                                },
                                row: row.clone().into_iter().map(Into::into).collect(),
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    h.changes = h
                        .changes
                        .checked_add(changes.len() as u64)
                        .ok_or_else(|| error("staged output count overflow"))?;
                    o.changes(&changes);
                }
                Event::Metrics(m) => h.metrics = Some(m.clone().into()),
                Event::Changes(_) => {}
                Event::Finished(r) => {
                    let result: ExecutionResult = r.clone().into();
                    h.metrics = Some(result.metrics.clone());
                    h.done = Some(result);
                }
                Event::Failed(e) => return Err(e.clone().into()),
                _ => return Err(error("unexpected legacy callback in Worker29 report")),
            }
            h.ack = f.sequence;
        }
        if let Some(c) = &status.channel {
            o.exchange_metrics(&ExchangeMetrics {
                edge_id: c.edge_id.clone(),
                pending_bytes: c.pending_bytes,
                capacity_bytes: c.capacity_bytes,
                granted_bytes: c.granted_bytes,
                produced_frames: c.sequence,
                acknowledged_frames: c.acknowledged,
                backpressure_ms: c.backpressure_ms,
            });
        }
        h.status = Some(status);
        Ok(())
    }
    fn request_round(
        &self,
        tasks: &[Handle],
        round: &Round,
        sources: usize,
        k: &dyn ExecutionControl,
    ) -> Result<()> {
        // Downstream gates are installed before any Source can emit a Barrier.
        for id in (sources..tasks.len()).rev().chain(0..sources) {
            if tasks[id].done.is_some() {
                continue;
            }
            let reply: wire::Ack = self.retry_call(
                format!(
                    "{}/rpc/v{}/tasks/{}/round",
                    tasks[id].url,
                    self.profile,
                    tasks[id].id()
                ),
                Some(&wire::RoundRequest {
                    identity: tasks[id].identity(),
                    round: round.clone(),
                }),
                k,
                Duration::from_secs(1),
            )?;
            if reply.version != self.profile || reply.epoch != round.epoch {
                return Err(error("staged round acknowledgement mismatch"));
            }
        }
        Ok(())
    }
    fn release(
        &self,
        tasks: &[Handle],
        directory: &Path,
        epoch: u64,
        k: &dyn ExecutionControl,
    ) -> Result<()> {
        let location = change_stages_commit::release_location(directory, epoch)
            .to_string_lossy()
            .into_owned();
        for h in tasks {
            if h.done.is_some()
                || h.deployment.stage()?.is_none() && h.status.as_ref().is_some_and(|s| s.ended)
            {
                continue;
            }
            let reply: wire::Ack = self.retry_call(
                format!("{}/rpc/v{}/tasks/{}/release", h.url, self.profile, h.id()),
                Some(&wire::ReleaseRequest {
                    identity: h.identity(),
                    location: location.clone(),
                }),
                k,
                Duration::from_secs(30),
            )?;
            if reply.version != self.profile || reply.epoch != epoch {
                return Err(error("staged release acknowledgement mismatch"));
            }
        }
        Ok(())
    }
    fn retire(&self, tasks: &mut [Handle]) -> Result<()> {
        let until = Instant::now() + Duration::from_millis(protocol::LEASE_MS + 2000);
        let mut waiting = tasks
            .iter()
            .enumerate()
            .filter_map(|(i, t)| (t.possible || self.profile == 30).then_some(i))
            .collect::<BTreeSet<_>>();
        while !waiting.is_empty() {
            for i in waiting.clone() {
                let h = &tasks[i];
                let reply = if self.profile == 30 {
                    self.http
                        .call::<crate::admission_wire::Retirement>(
                            format!("{}/rpc/v30/tasks/{}/retire", h.url, h.id()),
                            Some(&h.identity()),
                        )
                        .and_then(|r| {
                            if r.version == 30 && r.fenced {
                                Ok(r.done)
                            } else {
                                Err(error("unproven admission30 retirement"))
                            }
                        })
                } else {
                    self.http
                        .call::<protocol::v6::Retirement>(
                            format!("{}/rpc/v6/tasks/{}/retire", h.url, h.id()),
                            Some(&h.identity()),
                        )
                        .map(|r| r.version == 6 && r.done)
                };
                match reply {
                    Ok(true) => {
                        waiting.remove(&i);
                    }
                    Err(e) if e.code == ErrorCode::NotFound && self.profile == 29 => {
                        waiting.remove(&i);
                    }
                    Err(e)
                        if e.code == ErrorCode::Conflict
                            && self
                                .http
                                .get::<Info>(format!("{}/rpc/v1/info", h.url))
                                .is_ok_and(|info| {
                                    info.instance_id != h.identity().worker_instance
                                }) =>
                    {
                        waiting.remove(&i);
                    }
                    _ => {}
                }
            }
            if waiting.is_empty() {
                break;
            }
            if Instant::now() >= until {
                return Err(Error::new(
                    ErrorCode::Io,
                    "staged task retirement could not be confirmed",
                ));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }
}
pub(crate) fn require30(http: &Http, url: &str) -> Result<()> {
    let c: serde_json::Value = http.get(format!("{url}/rpc/v30/info"))?;
    if c["version"] != 30
        || c["admission_fencing"] != true
        || c["worker_issued_attempts"] != true
        || c["async_validation"] != true
        || c["validation_reservation_bytes"] != crate::admission_wire::VALIDATION_BYTES
    {
        return Err(Error::unsupported("Worker30 fenced admission is required"));
    }
    Ok(())
}
fn aggregate(tasks: &[Handle], sources: usize, base: u64, root: usize) -> Result<Metrics> {
    let mut m = Metrics::default();
    for t in &tasks[..sources] {
        if let Some(v) = &t.metrics {
            m.input_rows = m
                .input_rows
                .checked_add(v.input_rows)
                .ok_or_else(|| error("global metric input count overflow"))?;
            m.batches = m
                .batches
                .checked_add(v.batches)
                .ok_or_else(|| error("global metric batch count overflow"))?;
        }
    }
    m.output_rows = base
        .checked_add(tasks[root].changes)
        .ok_or_else(|| error("global metric output count overflow"))?;
    for t in &tasks[sources..] {
        if let Some(v) = &t.metrics {
            m.state_bytes = m
                .state_bytes
                .checked_add(v.state_bytes)
                .ok_or_else(|| error("global metric cache count overflow"))?;
            m.state_logical_bytes = m
                .state_logical_bytes
                .checked_add(v.state_logical_bytes)
                .ok_or_else(|| error("global metric state count overflow"))?;
            m.state_disk_bytes = m
                .state_disk_bytes
                .checked_add(v.state_disk_bytes)
                .ok_or_else(|| error("global metric disk count overflow"))?;
        }
    }
    Ok(m)
}

struct Handle {
    deployment: Deployment,
    url: String,
    process_id: u32,
    ack: u64,
    possible: bool,
    started: bool,
    status: Option<Status>,
    done: Option<ExecutionResult>,
    metrics: Option<Metrics>,
    changes: u64,
}
impl Handle {
    fn id(&self) -> &str {
        &self.deployment.placement.participants[self.deployment.task_id].attempt_id
    }
    fn identity(&self) -> Identity {
        Identity {
            worker_instance: self.deployment.placement.participants[self.deployment.task_id]
                .worker_instance
                .clone(),
            coordinator_id: self.deployment.placement.coordinator_id.clone(),
        }
    }
}
fn make_round(
    p: &Placement,
    epoch: u64,
    kind: SnapshotKind,
    correlation_id: Option<String>,
) -> Round {
    Round::new(
        epoch,
        &SnapshotCommand {
            kind,
            correlation_id,
        },
        p.coordinator_id.clone(),
        p.participants.clone(),
    )
}
struct Active {
    round: Round,
    collector: Option<Collector>,
    seen: BTreeSet<usize>,
    attempt: SnapshotAttempt,
    attempted: bool,
    owned: bool,
}
impl Active {
    fn new(c: Collector, r: Round, owned: bool, o: &mut dyn ExecutionObserver) -> Result<Self> {
        let cmd = r.command()?;
        o.snapshot_started(&cmd);
        let attempt = SnapshotAttempt {
            id: r.epoch,
            kind: cmd.kind,
            phase: SnapshotAttemptPhase::Preparing,
            started_at: now(),
            finished_at: None,
            location: None,
            error: None,
        };
        o.snapshot_progress(&attempt)?;
        Ok(Self {
            round: r,
            collector: Some(c),
            seen: BTreeSet::new(),
            attempt,
            attempted: false,
            owned,
        })
    }
    fn fail(&mut self, e: &Error, o: &mut dyn ExecutionObserver) {
        self.attempt.phase = if self.attempted {
            SnapshotAttemptPhase::RecoveryRequired
        } else {
            SnapshotAttemptPhase::Failed
        };
        if !self.attempted {
            self.attempt.location = None;
        }
        self.attempt.finished_at = Some(now());
        self.attempt.error = Some(e.clone());
        o.snapshot_attempt(&self.attempt);
    }
}
impl ExecutionRuntime for StagedRuntime {
    fn fences_admission(&self) -> bool {
        self.profile == 30
    }
    fn reports_deployment(&self) -> bool {
        true
    }
    fn execution_layout(&self) -> &'static str {
        "change_stages"
    }
    fn checkpoint_scope(&self) -> &'static str {
        "multi_stage_change_aligned"
    }
    fn correlates_snapshots(&self) -> bool {
        true
    }
    fn workers(&self) -> Vec<WorkerView> {
        self.endpoints
            .lock()
            .unwrap()
            .iter()
            .map(|e| WorkerView {
                id: e.url.clone(),
                endpoint: Some(e.url.clone()),
                instance_id: Some(e.info.instance_id.clone()),
                process_id: Some(e.info.process_id),
                state: e.state.into(),
                slots: Some(e.info.slots),
                active_tasks: Some(e.info.active_tasks),
                memory_bytes: Some(e.info.memory_bytes),
                reserved_bytes: Some(e.info.reserved_bytes),
                observed_at: Some(e.observed),
            })
            .collect()
    }
    fn explain_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
    ) -> Result<ExecutionExplanation> {
        self.validate_execution(p, c)?;
        ExecutionExplanation::changing_stages(p, c)
    }
    fn validate_execution(&self, p: &PhysicalPlan, c: &SessionConfig) -> Result<()> {
        if !p.is_streaming_changes() {
            return Err(Error::unsupported(
                "staged runtime requires a streaming query with changing relations",
            ));
        }
        Spec::new(
            "planning".into(),
            Submission {
                plan: plan_wire::Plan::encode(p)?,
                sql: String::new(),
            },
            c,
            "/planning/output".into(),
        )?;
        Ok(())
    }
    fn execute(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run_durable(
            p,
            c,
            &ExecutionContext::default(),
            k,
            o,
            lume_engine::ExecutionOptions::default(),
        )
    }
    fn execute_with_context(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run_durable(p, c, x, k, o, lume_engine::ExecutionOptions::default())
    }
    fn recovery_descriptor(&self, location: &str) -> Result<RecoveryDescriptor> {
        let d = change_stages_commit::read(location, &NoCancel)?;
        Ok(RecoveryDescriptor {
            plan: d.spec.submission.plan.clone().decode()?,
            config: d.spec.config()?,
            sql: d.spec.submission.sql,
        })
    }
}
struct NoCancel;
impl ExecutionControl for NoCancel {
    fn cancelled(&self) -> bool {
        false
    }
}
