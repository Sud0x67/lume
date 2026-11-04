//! Native Worker32 coordinator. Source/host/Owner data stays between Workers;
//! the coordinator collects preparations, commits once and releases the round.
use crate::{
    admission_wire::{Prepare, Retirement, Ticket},
    client::{Http, normalize},
    keyed_wire::{Deployment, Placement, Status},
    protocol::{self, Event, Identity, Info},
    stage_heartbeat::Heartbeats,
    stage_wire::{Ack, ReleaseRequest, StatusRequest},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_task_checkpoint::Submission,
    checkpoint,
    keyed_sql_checkpoint::{Collector, Decision, Role, Round, Spec, TaskParticipant},
    keyed_sql_commit::{self, Lineage},
    keyed_stages::KeyedStagesRuntime,
    plan_wire,
};
use std::{
    fs,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
fn check(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "keyed SQL cancelled"))
    } else {
        Ok(())
    }
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
#[derive(Clone)]
struct Endpoint {
    url: String,
    info: Info,
    kafka: bool,
}
pub struct KeyedRuntime {
    pub(crate) http: Http,
    endpoints: Mutex<Vec<Endpoint>>,
    groups: u16,
    pub(crate) owner: String,
    sequence: AtomicU64,
}
struct Active {
    collector: Option<Collector>,
    round: Round,
    attempt: SnapshotAttempt,
    attempted: bool,
    owned: bool,
}
impl Active {
    fn new(collector: Collector, owned: bool, o: &mut dyn ExecutionObserver) -> Result<Self> {
        let round = collector.round().clone();
        o.snapshot_started(&round.command()?);
        let attempt = SnapshotAttempt {
            id: round.epoch,
            kind: round.command()?.kind,
            phase: SnapshotAttemptPhase::Preparing,
            started_at: now(),
            finished_at: None,
            location: None,
            error: None,
        };
        o.snapshot_progress(&attempt)?;
        Ok(Self {
            collector: Some(collector),
            round,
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
        self.attempt.finished_at = Some(now());
        self.attempt.error = Some(e.clone());
        o.snapshot_attempt(&self.attempt);
    }
}
struct Handle {
    d: Deployment,
    url: String,
    process_id: u32,
    ack: u64,
    status: Option<Status>,
    done: bool,
    possible: bool,
    metrics: Metrics,
    changes: u64,
}
impl Handle {
    fn identity(&self) -> Identity {
        Identity {
            worker_instance: self.d.placement.participants[self.d.task_id]
                .worker_instance
                .clone(),
            coordinator_id: self.d.placement.coordinator_id.clone(),
        }
    }
    fn id(&self) -> &str {
        &self.d.placement.participants[self.d.task_id].attempt_id
    }
    fn url(&self, action: &str) -> String {
        format!("{}/rpc/v32/tasks/{}/{action}", self.url, self.id())
    }
}
impl KeyedRuntime {
    pub fn connect(urls: Vec<String>, groups: u16) -> Result<Self> {
        KeyGroupLayout::new(groups, 1)?;
        let http = Http::new()?;
        let owner = format!("keyed-{}-{}", std::process::id(), now());
        let s = Self {
            http,
            endpoints: Mutex::new(vec![]),
            groups,
            owner,
            sequence: AtomicU64::new(0),
        };
        if urls.is_empty() {
            return Err(error("keyed runtime needs Workers"));
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut endpoints = vec![];
        for url in urls {
            let u = reqwest::Url::parse(&url).map_err(error)?;
            if !matches!(u.scheme(), "http" | "https")
                || u.path() != "/"
                || u.query().is_some()
                || u.fragment().is_some()
                || !u.username().is_empty()
                || u.password().is_some()
            {
                return Err(error("Worker must be HTTP(S) origin"));
            }
            let url = url.trim_end_matches('/').to_owned();
            let e = s.endpoint(url)?;
            if !seen.insert(e.info.instance_id.clone()) {
                return Err(error("duplicate Worker instance"));
            }
            endpoints.push(e);
        }
        *s.endpoints.lock().unwrap() = endpoints;
        Ok(s)
    }
    fn endpoint(&self, url: String) -> Result<Endpoint> {
        let v: serde_json::Value = self.http.get(format!("{url}/rpc/v32/info"))?;
        if v["version"] != 32
            || v["keyed_sql_tasks"] != true
            || v["admission_version"] != 32
            || v["snapshot_profile"] != "sql_keyed_change_stages"
        {
            return Err(Error::unsupported(
                "Worker32 keyed capabilities unavailable",
            ));
        }
        let info: Info = serde_json::from_value(v["worker"].clone()).map_err(error)?;
        let kafka = v["kafka_partition_cuts"] == 2
            && v["snapshot_versions"]
                .as_array()
                .is_some_and(|p| p.iter().any(|v| v == 2))
            && v["raw_data_protocols"]
                .as_array()
                .is_some_and(|p| p.iter().any(|v| v == 33));
        Ok(Endpoint { url, info, kafka })
    }
    fn refresh(&self) -> Result<Vec<Endpoint>> {
        let urls = self
            .endpoints
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.url.clone())
            .collect::<Vec<_>>();
        let all = urls
            .into_iter()
            .map(|u| self.endpoint(u))
            .collect::<Result<Vec<_>>>()?;
        *self.endpoints.lock().unwrap() = all.clone();
        Ok(all)
    }
    pub(crate) fn refresh_for_restart(&self) {
        let _ = self.refresh();
    }
    pub(crate) fn require(&self, url: &str) -> Result<()> {
        self.endpoint(url.to_owned()).map(|_| ())
    }
    fn retry<T: serde::de::DeserializeOwned>(
        &self,
        url: String,
        body: &impl serde::Serialize,
        c: &dyn ExecutionControl,
    ) -> Result<T> {
        let until = Instant::now() + Duration::from_millis(protocol::LEASE_MS);
        loop {
            check(c)?;
            match self
                .http
                .call_timed(url.clone(), Some(body), Duration::from_secs(2), c)
            {
                Err(e) if e.code == ErrorCode::Conflict => {
                    let replaced = self
                        .endpoints
                        .lock()
                        .unwrap()
                        .iter()
                        .find(|p| url.starts_with(&format!("{}/", p.url)))
                        .map(|p| (p.url.clone(), p.info.instance_id.clone()));
                    if let Some((origin, instance)) = replaced
                        && self
                            .endpoint(origin)
                            .is_ok_and(|p| p.info.instance_id != instance)
                    {
                        return Err(Error::new(
                            ErrorCode::Io,
                            "keyed Worker incarnation changed",
                        ));
                    }
                    if e.message.contains("validation already running") && Instant::now() < until {
                        std::thread::sleep(Duration::from_millis(15));
                        continue;
                    }
                    return Err(e);
                }
                Err(e)
                    if matches!(e.code, ErrorCode::Io | ErrorCode::ResourceExhausted)
                        && Instant::now() < until =>
                {
                    std::thread::sleep(Duration::from_millis(15))
                }
                v => return v,
            }
        }
    }
    fn pump(
        &self,
        h: &mut Handle,
        c: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<()> {
        let status: Status = self.retry(
            h.url("status"),
            &StatusRequest {
                identity: h.identity(),
                ack: h.ack,
                cancel: false,
            },
            c,
        )?;
        if status.version != 32
            || status.report.info.instance_id != h.identity().worker_instance
            || status.report.info.process_id != h.process_id
        {
            return Err(Error::new(ErrorCode::Io, "keyed Worker identity changed"));
        }
        if let Some(e) = self
            .endpoints
            .lock()
            .unwrap()
            .iter_mut()
            .find(|e| e.url == h.url)
        {
            e.info = status.report.info.clone();
        }
        for frame in &status.report.events {
            if frame.sequence <= h.ack {
                continue;
            }
            if frame.sequence != h.ack + 1 {
                return Err(error("keyed report sequence gap"));
            }
            match &frame.event {
                Event::Failed(e) => return Err(e.clone().into()),
                Event::Finished(_) => h.done = true,
                Event::Metrics(m) => h.metrics = m.clone().into(),
                Event::Changes(changes) => {
                    if !matches!(h.d.role()?,Role::Stage{stage} if stage==ChangeStages::compile(&h.d.spec.graph()?)?.root)
                    {
                        return Err(error("only root host reports SQL changes"));
                    }
                    let changes = changes
                        .iter()
                        .map(|(op, row)| {
                            Ok(Change {
                                op: match op {
                                    0 => RowOp::Insert,
                                    1 => RowOp::UpdateBefore,
                                    2 => RowOp::UpdateAfter,
                                    3 => RowOp::Delete,
                                    _ => return Err(error("unknown keyed SQL RowOp")),
                                },
                                row: row.clone().into_iter().map(Into::into).collect(),
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    h.changes = h
                        .changes
                        .checked_add(changes.len() as u64)
                        .ok_or_else(|| error("keyed output count overflow"))?;
                    o.changes(&changes);
                }
                _ => {}
            }
            h.ack = frame.sequence;
        }
        for channel in &status.channels {
            o.exchange_metrics(&ExchangeMetrics {
                edge_id: channel.edge_id.clone(),
                pending_bytes: channel.pending_bytes,
                capacity_bytes: channel.capacity_bytes,
                granted_bytes: channel.granted_bytes,
                produced_frames: channel.sequence,
                acknowledged_frames: channel.acknowledged,
                backpressure_ms: channel.backpressure_ms,
            });
        }
        h.status = Some(status);
        Ok(())
    }
    fn request(&self, tasks: &[Handle], round: &Round, c: &dyn ExecutionControl) -> Result<()> {
        // Arm every downstream gate before any live Source can send Barrier.
        for source in [false, true] {
            for h in tasks {
                if matches!(h.d.role()?, Role::Source { .. }) != source {
                    continue;
                }
                let ack: Ack = self.retry(
                    h.url("round"),
                    &crate::keyed_wire::RoundRequest {
                        identity: h.identity(),
                        round: round.clone(),
                    },
                    c,
                )?;
                if ack.version != 32 || ack.epoch != round.epoch {
                    return Err(error("keyed round ACK mismatch"));
                }
            }
        }
        Ok(())
    }
    fn release(
        &self,
        tasks: &[Handle],
        directory: &Path,
        epoch: u64,
        c: &dyn ExecutionControl,
    ) -> Result<()> {
        let location = keyed_sql_commit::release_location(directory, epoch)
            .to_string_lossy()
            .into_owned();
        for h in tasks {
            let ack: Ack = self.retry(
                h.url("release"),
                &ReleaseRequest {
                    identity: h.identity(),
                    location: location.clone(),
                },
                c,
            )?;
            if ack.version != 32 || ack.epoch != epoch {
                return Err(error("keyed release ACK mismatch"));
            }
        }
        Ok(())
    }
    fn retire(&self, tasks: &[Handle]) -> Result<()> {
        let deadline = Instant::now() + Duration::from_millis(protocol::LEASE_MS + 2000);
        let mut remaining = (0..tasks.len()).collect::<std::collections::BTreeSet<_>>();
        while !remaining.is_empty() {
            for id in remaining.clone() {
                let h = &tasks[id];
                let response = self
                    .http
                    .call::<Retirement>(h.url("retire"), Some(&h.identity()));
                match response {
                    Ok(r) if r.version == 32 && r.fenced && r.done => {
                        remaining.remove(&id);
                    }
                    Err(e)
                        if e.code == ErrorCode::Conflict
                            && self
                                .http
                                .get::<Info>(format!("{}/rpc/v1/info", h.url))
                                .is_ok_and(|i| i.instance_id != h.identity().worker_instance) =>
                    {
                        remaining.remove(&id);
                    }
                    _ => {}
                }
            }
            if remaining.is_empty() {
                break;
            }
            if Instant::now() > deadline {
                return Err(Error::new(
                    ErrorCode::Io,
                    "keyed task retirement not confirmed",
                ));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }
    pub(crate) fn run_durable(
        &self,
        p: &PhysicalPlan,
        cfg: &SessionConfig,
        x: &ExecutionContext,
        c: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
        options: lume_engine::ExecutionOptions,
    ) -> Result<ExecutionResult> {
        self.validate_execution(p, cfg)?;
        check(c)?;
        if !options.reconcile_only {
            self.refresh()?;
        }
        let endpoints = self.endpoints.lock().unwrap().clone();
        let (plan, config, mut context) = normalize(p, cfg, x)?;
        let run = self.sequence.fetch_add(1, Ordering::Relaxed);
        if context.job_id.is_empty() {
            context.job_id = format!("{}-{run}", self.owner);
        }
        let saved = context
            .restore_from
            .as_deref()
            .map(|p| {
                keyed_sql_commit::read_metadata(p, c)?.validate_runtime_version()?;
                keyed_sql_commit::read(p, c)
            })
            .transpose()?;
        let durable = plan_wire::Plan::encode(&checkpoint::durable_plan(&plan)?)?;
        let (spec, directory) = if let Some(old) = &saved {
            let mut compatible = config.clone();
            compatible.parallelism = old.spec.config()?.parallelism;
            if serde_json::to_vec(&durable).map_err(error)?
                != serde_json::to_vec(&old.spec.submission.plan).map_err(error)?
                || serde_json::to_vec(&lume_engine::wire::v1::SessionConfig::from(&compatible))
                    .map_err(error)?
                    != serde_json::to_vec(&old.spec.config).map_err(error)?
                || serde_json::to_vec(&lume_engine::change_task_checkpoint::StateConfig::encode(
                    &config.state,
                ))
                .map_err(error)?
                    != serde_json::to_vec(&old.spec.state_config).map_err(error)?
                || context.sql != old.spec.submission.sql
                || self.groups != old.spec.groups
            {
                return Err(error("keyed restore changed frozen SQL/configuration"));
            }
            (
                old.spec.clone(),
                Path::new(context.restore_from.as_ref().unwrap())
                    .parent()
                    .unwrap()
                    .to_path_buf(),
            )
        } else {
            let root = keyed_sql_commit::directory(&context)?;
            fs::create_dir_all(root.join("change-output")).map_err(error)?;
            let root = fs::canonicalize(root).map_err(error)?;
            (
                Spec::new(
                    context.job_id.clone(),
                    Submission {
                        plan: durable,
                        sql: context.sql.clone(),
                    },
                    &config,
                    self.groups,
                    root.join("change-output").to_string_lossy().into(),
                )?,
                root,
            )
        };
        if options.reconcile_only && saved.is_none() {
            return Err(error("keyed reconciliation requires a decided cut"));
        }
        if Deployment::source_protocol(&spec)?.is_some() && endpoints.iter().any(|p| !p.kafka) {
            return Err(Error::unsupported(
                "Kafka keyed SQL requires raw33 partition cuts on every Worker",
            ));
        }
        let mut lineage = Lineage::acquire(
            &directory,
            spec.clone(),
            saved.as_ref().map(|d| d.round.epoch),
            c,
        )?;
        // The maintenance handle never takes the keyed writer lease: manual
        // disposal runs under the lineage maintenance lock and cannot disturb
        // an in-flight global round of this writer.
        o.checkpoint_maintenance(lume_engine::keyed_disposal::handle(&directory)?);
        if saved.is_some() {
            lineage.reconcile(c, o)?;
        }
        if saved
            .as_ref()
            .is_some_and(|d| d.round.kind == "final" || options.reconcile_only)
        {
            let epoch = lineage.latest().unwrap().round.epoch;
            let result = materialize(
                lineage.latest().unwrap(),
                &directory,
                config.parallelism as u16,
                c,
            )?;
            o.started();
            o.recovery_ready(&result.rows, &result.metrics)?;
            o.checkpoint_cleanup(&lume_engine::keyed_disposal::collect(
                &directory,
                context.retention,
                epoch,
            ));
            return Ok(result);
        }
        let parallelism = config.parallelism as u16;
        let roles = spec.roles(parallelism)?;
        let owner = format!("{}-{run}", self.owner);
        let placeholder = Placement {
            coordinator_id: owner.clone(),
            parallelism,
            participants: roles
                .iter()
                .enumerate()
                .map(|(id, _)| TaskParticipant {
                    task_id: id,
                    worker_instance: "planning".into(),
                    attempt_id: format!("a32-planning-{id}"),
                })
                .collect(),
        };
        let mut loads = endpoints
            .iter()
            .map(|e| {
                (
                    e.info.active_tasks,
                    e.info.reserved_bytes,
                    e.info.admitted_tasks,
                )
            })
            .collect::<Vec<_>>();
        let mut assignments = vec![];
        for task_id in 0..roles.len() {
            let d = Deployment {
                version: 32,
                source_protocol: Deployment::source_protocol(&spec)?,
                spec: spec.clone(),
                placement: placeholder.clone(),
                task_id,
                endpoints: vec![endpoints[0].url.clone(); roles.len()],
                directory: directory.to_string_lossy().into(),
                restore_from: context.restore_from.clone(),
            };
            let total = d.budget()? as u64
                + d.io_reservation()?
                + protocol::REPORT_RESERVATION
                + spec.config()?.memory_limit_bytes as u64
                + 16 * 1024 * 1024;
            let candidates = (0..endpoints.len())
                .map(|n| (task_id + n) % endpoints.len())
                .filter(|i| {
                    loads[*i].0 < endpoints[*i].info.slots
                        && loads[*i].2 < 512
                        && loads[*i]
                            .1
                            .checked_add(total)
                            .is_some_and(|b| b <= endpoints[*i].info.memory_bytes)
                });
            let index = candidates.min_by_key(|i| loads[*i].0).ok_or_else(|| {
                Error::new(
                    ErrorCode::ResourceExhausted,
                    "Worker pool cannot reserve the complete keyed topology before reading",
                )
            })?;
            loads[index].0 += 1;
            loads[index].1 += total;
            loads[index].2 += 1;
            assignments.push(index);
        }
        let heartbeats = Heartbeats::empty()?;
        let mut tasks = vec![];
        let mut participants = vec![];
        let allocation = (|| {
            for (id, index) in assignments.iter().enumerate() {
                let e = &endpoints[*index];
                let identity = Identity {
                    worker_instance: e.info.instance_id.clone(),
                    coordinator_id: owner.clone(),
                };
                let ticket: Ticket = self.retry(
                    format!("{}/rpc/v32/tasks/prepare", e.url),
                    &Prepare {
                        version: 32,
                        identity: identity.clone(),
                        request_id: format!("{owner}-{id}"),
                        job_id: spec.job_id.clone(),
                        task_id: id,
                        spec_sha256: spec.fingerprint()?,
                    },
                    c,
                )?;
                if ticket.version != 32 || !ticket.attempt_id.starts_with("a32-") {
                    return Err(error("invalid keyed admission ticket"));
                }
                heartbeats.add(&e.url, 32, &identity, &ticket.attempt_id);
                participants.push(TaskParticipant {
                    task_id: id,
                    worker_instance: e.info.instance_id.clone(),
                    attempt_id: ticket.attempt_id,
                });
            }
            Ok::<_, Error>(())
        })();
        if let Err(e) = allocation {
            for (id, p) in participants.iter().enumerate() {
                let _ = self.http.call::<Retirement>(
                    format!(
                        "{}/rpc/v32/tasks/{}/retire",
                        endpoints[assignments[id]].url, p.attempt_id
                    ),
                    Some(&Identity {
                        worker_instance: p.worker_instance.clone(),
                        coordinator_id: owner.clone(),
                    }),
                );
            }
            return Err(e);
        }
        let placement = Placement {
            coordinator_id: owner,
            parallelism,
            participants,
        };
        let urls = assignments
            .iter()
            .map(|i| endpoints[*i].url.clone())
            .collect::<Vec<_>>();
        for id in 0..roles.len() {
            tasks.push(Handle {
                d: Deployment {
                    version: 32,
                    source_protocol: Deployment::source_protocol(&spec)?,
                    spec: spec.clone(),
                    placement: placement.clone(),
                    task_id: id,
                    endpoints: urls.clone(),
                    directory: directory.to_string_lossy().into(),
                    restore_from: context.restore_from.clone(),
                },
                url: urls[id].clone(),
                process_id: endpoints[assignments[id]].info.process_id,
                ack: 0,
                status: None,
                done: false,
                possible: false,
                metrics:Metrics{input_rows:if matches!(roles[id],Role::Source{..}){saved.as_ref().map_or(0,|d|d.source_cut().unwrap().inputs[id].delivered)}else{0},..Default::default()},
                changes:if matches!(roles[id],Role::Stage{stage} if stage==ChangeStages::compile(&spec.graph()?)?.root){saved.as_ref().map_or(0,|d|d.output().unwrap().flow.count)}else{0},
            });
        }
        let result = (|| {
            for i in 0..tasks.len() {
                check(c)?;
                o.deployment_requested(&DeploymentIntent {
                    endpoint: tasks[i].url.clone(),
                    worker_instance: tasks[i].identity().worker_instance.clone(),
                    coordinator_id: placement.coordinator_id.clone(),
                    attempt_id: tasks[i].id().into(),
                })?;
                tasks[i].possible = true;
                let info: Info = self.retry(
                    format!("{}/rpc/v32/tasks/deploy", tasks[i].url),
                    &tasks[i].d,
                    c,
                )?;
                if info.instance_id != tasks[i].identity().worker_instance
                    || info.process_id != tasks[i].process_id
                {
                    return Err(Error::new(
                        ErrorCode::Io,
                        "keyed Worker replaced during admission",
                    ));
                }
                o.task_deployed(&TaskPlacement {
                    task_id: Some(i),
                    role: if matches!(roles[i], Role::Source { .. }) {
                        TaskRole::Source
                    } else {
                        TaskRole::Compute
                    },
                    worker_id: tasks[i].url.clone(),
                    attempt_id: tasks[i].id().into(),
                    process_id: tasks[i].process_id,
                });
            }
            let mut initial = true;
            let mut early = options.stop_before_input;
            if let Some(stop) = &early
                && let Some(claimed) = c.snapshot_command()
                && &claimed != stop
            {
                return Err(error("durable keyed Stop changed correlation"));
            }
            let mut active = if saved.is_none() {
                Some(Active::new(
                    lineage.begin(
                        &SnapshotCommand {
                            kind: SnapshotKind::Checkpoint,
                            correlation_id: None,
                        },
                        placement.coordinator_id.clone(),
                        parallelism,
                        placement.participants.clone(),
                    )?,
                    false,
                    o,
                )?)
            } else {
                None
            };
            let mut finishing = false;
            let mut last = Instant::now();
            let mut started = false;
            let running = (|| {
                loop {
                    check(c)?;
                    for h in &mut tasks {
                        self.pump(h, c, o)?;
                    }
                    let mut aggregate = Metrics::default();
                    for h in &tasks {
                        if matches!(h.d.role()?, Role::Source { .. }) {
                            aggregate.input_rows =
                                aggregate.input_rows.saturating_add(h.metrics.input_rows);
                            aggregate.batches = aggregate.batches.saturating_add(h.metrics.batches);
                        }
                        aggregate.output_rows = aggregate.output_rows.saturating_add(h.changes);
                        aggregate.state_bytes =
                            aggregate.state_bytes.saturating_add(h.metrics.state_bytes);
                        aggregate.state_logical_bytes = aggregate
                            .state_logical_bytes
                            .saturating_add(h.metrics.state_logical_bytes);
                        aggregate.state_disk_bytes = aggregate
                            .state_disk_bytes
                            .saturating_add(h.metrics.state_disk_bytes);
                    }
                    o.metrics(&aggregate);

                    let ready = tasks
                        .iter()
                        .all(|h| h.status.as_ref().is_some_and(|s| s.ready));
                    if ready && !started {
                        o.started();
                        started = true;
                    }
                    if initial
                        && ready
                        && let Some(restored) = &saved
                    {
                        let result = materialize(restored, &directory, parallelism, c)?;
                        o.recovery_ready(&result.rows, &result.metrics)?;
                        if let Some(command) = early.take().or_else(|| c.snapshot_command()) {
                            let collector = lineage.begin(
                                &command,
                                placement.coordinator_id.clone(),
                                parallelism,
                                placement.participants.clone(),
                            )?;
                            self.request(&tasks, collector.round(), c)?;
                            active = Some(Active::new(collector, true, o)?);
                        }
                        self.release(&tasks, &directory, restored.round.epoch, c)?;
                        o.checkpoint_cleanup(&lume_engine::keyed_disposal::collect(
                            &directory,
                            context.retention,
                            restored.round.epoch,
                        ));
                        initial = false;
                        last = Instant::now();
                    }
                    if let Some(a) = &mut active {
                        let collector = a.collector.as_mut().unwrap();
                        for h in &tasks {
                            if let Some(prepared) =
                                h.status.as_ref().and_then(|s| s.prepared.as_ref())
                                && prepared.round_sha256 == collector.round_sha256()
                            {
                                collector.prepare(prepared.clone())?;
                            }
                        }
                        if collector.ready() {
                            let mut a = active.take().unwrap();
                            let round = a.round.clone();
                            let committed = (|| {
                                let info = lineage.publish_observed(
                                    a.collector.take().unwrap(),
                                    c,
                                    || {
                                        a.attempted = true;
                                    },
                                )?;
                                a.attempt.location = Some(info.location);
                                a.attempt.phase = SnapshotAttemptPhase::CommitDecided;
                                o.snapshot_progress(&a.attempt)?;
                                lineage.reconcile(c, o)?;
                                a.attempt.phase = SnapshotAttemptPhase::Completed;
                                a.attempt.finished_at = Some(now());
                                o.snapshot_progress(&a.attempt)?;
                                Ok::<_, Error>(())
                            })();
                            if let Err(e) = committed {
                                a.fail(&e, o);
                                return Err(e);
                            }
                            if initial
                                && let Some(command) = early.take().or_else(|| c.snapshot_command())
                            {
                                let next = lineage.begin(
                                    &command,
                                    placement.coordinator_id.clone(),
                                    parallelism,
                                    placement.participants.clone(),
                                )?;
                                self.request(&tasks, next.round(), c)?;
                                active = Some(Active::new(next, true, o)?);
                            }
                            self.release(&tasks, &directory, round.epoch, c)?;
                            o.checkpoint_cleanup(&lume_engine::keyed_disposal::collect(
                                &directory,
                                context.retention,
                                round.epoch,
                            ));
                            if a.owned {
                                c.snapshot_completed(&round.command()?);
                            }
                            initial = false;
                            finishing = matches!(round.kind.as_str(), "final" | "stop");
                            last = Instant::now();
                        }
                    }
                    if finishing && tasks.iter().all(|h| h.done) {
                        return materialize(lineage.latest().unwrap(), &directory, parallelism, c);
                    }
                    if !initial && !finishing && active.is_none() {
                        let ended = tasks
                            .iter()
                            .all(|h| h.status.as_ref().is_some_and(|s| s.ended));
                        let command = early
                            .take()
                            .or_else(|| c.snapshot_command())
                            .map(|c| (c, true))
                            .or_else(|| {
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
                            let next = lineage.begin(
                                &command,
                                placement.coordinator_id.clone(),
                                parallelism,
                                placement.participants.clone(),
                            )?;
                            self.request(&tasks, next.round(), c)?;
                            active = Some(Active::new(next, owned, o)?);
                        }
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            })();
            if let Err(e) = &running
                && let Some(a) = &mut active
            {
                a.fail(e, o);
            }
            running
        })();
        let cleanup = self.retire(&tasks);
        drop(heartbeats);
        let _ = self.refresh();
        match (result, cleanup) {
            (Ok(r), Ok(())) => Ok(r),
            (Err(e), _) => Err(e),
            (Ok(_), Err(e)) => Err(e),
        }
    }
}
fn materialize(
    d: &Decision,
    directory: &Path,
    p: u16,
    c: &dyn ExecutionControl,
) -> Result<ExecutionResult> {
    let graph = d.spec.graph()?;
    let relation = d.relation()?;
    let work = directory.join(format!("keyed-result-{}-{}", std::process::id(), now()));
    let mut rt = KeyedStagesRuntime::open(
        &graph,
        KeyGroupLayout::new(d.spec.groups, p)?,
        &d.spec.config()?,
        &work,
        Some(&relation),
        c,
    )?;
    let mut rows = vec![];
    let mut truncated = false;
    rt.materialized_rows(
        &mut |row, n| {
            for _ in 0..n {
                if rows.len() < 1000 {
                    rows.push(row.to_vec());
                } else {
                    truncated = true;
                    break;
                }
            }
            Ok(())
        },
        c,
    )?;
    let stats = rt.stats()?;
    drop(rt);
    let _ = fs::remove_dir_all(work);
    Ok(ExecutionResult {
        stopped: d.round.kind == "stop",
        schema: graph.nodes[graph.root].schema.clone(),
        rows,
        metrics: Metrics {
            input_rows: d.source_cut()?.input_rows,
            output_rows: d.output()?.flow.count,
            state_bytes: stats.cache_bytes,
            state_logical_bytes: stats.logical_bytes,
            state_disk_bytes: stats.disk_bytes,
            ..Default::default()
        },
        output_files: d.output()?.files.iter().map(|f| f.path.clone()).collect(),
        preview_truncated: truncated,
    })
}
impl ExecutionRuntime for KeyedRuntime {
    fn checkpoint_lineage(&self, location: &str, roots: &[String]) -> Result<String> {
        lume_engine::keyed_disposal::lineage(location, roots)
    }
    fn dispose_savepoint(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        lume_engine::keyed_disposal::dispose(location, key)
    }
    fn disposed_savepoints(&self, context: &ExecutionContext) -> Result<Vec<String>> {
        lume_engine::keyed_disposal::disposed(context)
    }
    fn supports_pre_input_stop(&self) -> bool {
        true
    }
    fn state_key_groups(&self) -> Option<u16> {
        Some(self.groups)
    }
    fn reports_deployment(&self) -> bool {
        true
    }
    fn fences_admission(&self) -> bool {
        true
    }
    fn execution_layout(&self) -> &'static str {
        "keyed_stages"
    }
    fn checkpoint_scope(&self) -> &'static str {
        "keyed_stage_aligned"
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
                state: "ready".into(),
                slots: Some(e.info.slots),
                active_tasks: Some(e.info.active_tasks),
                memory_bytes: Some(e.info.memory_bytes),
                reserved_bytes: Some(e.info.reserved_bytes),
                observed_at: Some(now()),
            })
            .collect()
    }
    fn validate_execution(&self, p: &PhysicalPlan, c: &SessionConfig) -> Result<()> {
        if !p.is_streaming_changes() {
            return Err(Error::unsupported(
                "keyed runtime currently requires streaming changing relations",
            ));
        }
        if c.parallelism > 32 {
            return Err(Error::unsupported("keyed SQL parallelism exceeds 32"));
        }
        let spec = Spec::new(
            "planning".into(),
            Submission {
                plan: plan_wire::Plan::encode(p)?,
                sql: String::new(),
            },
            c,
            self.groups,
            "/planning/output".into(),
        )?;
        if Deployment::source_protocol(&spec)?.is_some()
            && self.endpoints.lock().unwrap().iter().any(|p| !p.kafka)
        {
            return Err(Error::unsupported(
                "Kafka keyed SQL requires raw33 partition cuts on every Worker",
            ));
        }
        let placement = Placement {
            coordinator_id: "planning".into(),
            parallelism: c.parallelism as u16,
            participants: spec
                .roles(c.parallelism as u16)?
                .iter()
                .enumerate()
                .map(|(id, _)| TaskParticipant {
                    task_id: id,
                    worker_instance: "planning".into(),
                    attempt_id: format!("a32-planning-{id}"),
                })
                .collect(),
        };
        Deployment {
            version: 32,
            source_protocol: Deployment::source_protocol(&spec)?,
            spec,
            placement: placement.clone(),
            task_id: 0,
            endpoints: vec!["http://127.0.0.1:1".into(); placement.participants.len()],
            directory: "/planning".into(),
            restore_from: None,
        }
        .validate_shape()?;
        Ok(())
    }
    fn explain_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
    ) -> Result<ExecutionExplanation> {
        self.validate_execution(p, c)?;
        ExecutionExplanation::keyed_stages(p, c, self.groups)
    }
    fn execute(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run_durable(p, c, &ExecutionContext::default(), k, o, Default::default())
    }
    fn execute_with_context(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run_durable(p, c, x, k, o, Default::default())
    }
    fn recovery_descriptor(&self, location: &str) -> Result<RecoveryDescriptor> {
        keyed_sql_commit::read_metadata(location, &NoCancel)?.validate_runtime_version()?;
        let d = keyed_sql_commit::read(location, &NoCancel)?;
        let mut config = d.spec.config()?;
        config.parallelism = d.round.parallelism.into();
        Ok(RecoveryDescriptor {
            plan: d.spec.submission.plan.clone().decode()?,
            config,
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
