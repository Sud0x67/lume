//! Versioned job facts for opt-in durable whole-plan, v3 and v21 execution.
use crate::{
    client::normalize,
    control_wire::Entry,
    journal::{self, io, valid_id},
    protocol::{self, v3},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{checkpoint::StateConfigWire, wire::v1};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Mutex,
};
const LIMIT: u64 = 8 * 1024 * 1024;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Intent {
    pub endpoint: String,
    pub identity: protocol::Identity,
    pub attempt: String,
}
impl Intent {
    pub fn application(&self) -> DeploymentIntent {
        DeploymentIntent {
            endpoint: self.endpoint.clone(),
            worker_instance: self.identity.worker_instance.clone(),
            coordinator_id: self.identity.coordinator_id.clone(),
            attempt_id: self.attempt.clone(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Placement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_id: Option<usize>,
    role: String,
    worker_id: String,
    attempt_id: String,
    process_id: u32,
}
impl From<&TaskPlacement> for Placement {
    fn from(p: &TaskPlacement) -> Self {
        Self {
            task_id: p.task_id,
            role: p.role.as_str().into(),
            worker_id: p.worker_id.clone(),
            attempt_id: p.attempt_id.clone(),
            process_id: p.process_id,
        }
    }
}
impl Placement {
    fn decode(&self, staged: bool) -> Result<TaskPlacement> {
        if !(valid_id(&self.worker_id) || staged && journal::endpoint(&self.worker_id).is_ok())
            || !valid_id(&self.attempt_id)
            || self.process_id == 0
        {
            return Err(Error::validation("invalid durable placement"));
        }
        Ok(TaskPlacement {
            task_id: self.task_id,
            role: match self.role.as_str() {
                "whole" => TaskRole::Whole,
                "source" => TaskRole::Source,
                "compute" => TaskRole::Compute,
                _ => return Err(Error::validation("unknown durable task role")),
            },
            worker_id: self.worker_id.clone(),
            attempt_id: self.attempt_id.clone(),
            process_id: self.process_id,
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Restart {
    number: u16,
    phase: String,
    scheduled_at: u64,
    started_at: Option<u64>,
    ready_at: Option<u64>,
    restore_from: Option<String>,
    failure: protocol::Failure,
    previous_placements: Vec<Placement>,
}
impl From<&RestartAttempt> for Restart {
    fn from(r: &RestartAttempt) -> Self {
        Self {
            number: r.number,
            phase: r.phase.into(),
            scheduled_at: r.scheduled_at,
            started_at: r.started_at,
            ready_at: r.ready_at,
            restore_from: r.restore_from.clone(),
            failure: (&r.failure).into(),
            previous_placements: r.previous_placements.iter().map(Into::into).collect(),
        }
    }
}
impl Restart {
    pub(crate) fn decode(&self, staged: bool) -> Result<RestartAttempt> {
        Ok(RestartAttempt {
            number: self.number,
            phase: match self.phase.as_str() {
                "waiting" => "waiting",
                "restoring" => "restoring",
                "running" => "running",
                "completed" => "completed",
                "failed" => "failed",
                "cancelled" => "cancelled",
                _ => return Err(Error::validation("unknown durable restart phase")),
            },
            scheduled_at: self.scheduled_at,
            started_at: self.started_at,
            ready_at: self.ready_at,
            restore_from: self.restore_from.clone(),
            failure: self.failure.clone().into(),
            previous_placements: self
                .previous_placements
                .iter()
                .map(|p| p.decode(staged))
                .collect::<Result<_>>()?,
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Job {
    pub revision: u64,
    pub job: String,
    pub root: String,
    pub layout: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_profile: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_groups: Option<u16>,
    pub plan: lume_engine::plan_wire::Plan,
    pub config: v1::SessionConfig,
    pub state: StateConfigWire,
    pub sql: String,
    pub restore_from: Option<String>,
    pub retention: usize,
    pub created_at: u64,
    pub finished_at: Option<u64>,
    pub owner: String,
    pub phase: String,
    pub recoveries: u32,
    pub restart_attempts: u16,
    pub restart_delay_ms: u64,
    pub restarts: Vec<Restart>,
    pub intents: Vec<Intent>,
    placements: Vec<Placement>,
    pub cancelled: bool,
    pub stop: Option<v3::Snapshot>,
    pub last_point: Option<protocol::Point>,
    pub outcome: Option<std::result::Result<protocol::Output, protocol::Failure>>,
}
impl Job {
    // The plan defines the canonical Source indices and final Compute index.
    // v1/v2 never acquire new optional placement fields on rewrite.
    fn source_count(&self) -> Result<Option<usize>> {
        let plan = self.plan.clone().decode()?;
        if matches!(self.layout.as_str(), "change_stages" | "keyed_stages") {
            return Ok(Some(
                ChangeGraph::compile(&plan, ChangelogMode::Append)?
                    .ports
                    .len(),
            ));
        }
        if self.layout == "source_compute" && plan.is_streaming_relational() {
            Ok(Some(
                if plan.is_streaming_changes() {
                    ExecutionGraph::changing_inputs(&plan)?
                } else {
                    ExecutionGraph::streaming_inputs(&plan)?
                }
                .exchanges
                .len(),
            ))
        } else {
            Ok(None)
        }
    }
    fn task_count(&self) -> Result<Option<usize>> {
        if self.layout == "keyed_stages" {
            let p = u16::try_from(self.config.parallelism)
                .map_err(|_| Error::validation("keyed parallelism overflow"))?;
            if p > 32 {
                return Err(Error::validation("durable keyed parallelism exceeds32"));
            }
            let routing = KeyGroupLayout::new(
                self.key_groups
                    .ok_or_else(|| Error::validation("missing durable key groups"))?,
                p,
            )?;
            let graph = ChangeGraph::compile(&self.plan.clone().decode()?, ChangelogMode::Append)?;
            let mut count = graph.ports.len();
            for stage in ChangeStages::compile(&graph)?.stages {
                count += 1 + usize::from(
                    KeyedChangeStage::compile(&stage, routing)?
                        .layout
                        .parallelism,
                );
            }
            return Ok(Some(count));
        }
        if self.layout == "change_stages" {
            let graph = ChangeGraph::compile(&self.plan.clone().decode()?, ChangelogMode::Append)?;
            return Ok(Some(
                graph.ports.len() + ChangeStages::compile(&graph)?.stages.len(),
            ));
        }
        Ok(self.source_count()?.map(|n| n + 1))
    }
    fn journal_version(&self) -> Result<u32> {
        if self.layout == "keyed_stages" {
            if self.admission_profile != Some(32)
                || !matches!(self.plan, lume_engine::plan_wire::Plan::V9(_))
            {
                return Err(Error::validation(
                    "invalid durable keyed admission profile/plan",
                ));
            }
            self.task_count()?;
            return Ok(8);
        }
        if self.key_groups.is_some() {
            return Err(Error::validation("legacy layout cannot own key groups"));
        }
        if self.admission_profile.is_some()
            && (self.admission_profile != Some(30)
                || self.layout != "change_stages"
                || !matches!(self.plan, lume_engine::plan_wire::Plan::V9(_)))
        {
            return Err(Error::validation("invalid durable admission profile"));
        }
        if matches!(self.plan, lume_engine::plan_wire::Plan::V9(_)) {
            return match self.layout.as_str() {
                "single_task" => Ok(4),
                "change_stages" => {
                    self.task_count()?;
                    Ok(if self.admission_profile == Some(30) {
                        7
                    } else {
                        6
                    })
                }
                "source_compute" => {
                    self.source_count()?;
                    Ok(5)
                }
                _ => Err(Error::validation(
                    "Plan9 durable journal has an unknown topology",
                )),
            };
        }
        Ok(if self.source_count()?.is_some() { 3 } else { 2 })
    }
    fn validate_spec(&self) -> Result<()> {
        self.journal_version()?;
        let config = self.config()?;
        let plan = self.plan.clone().decode()?;
        if config.mode != plan.mode
            || config.memory_limit_bytes == 0
            || self.layout != "keyed_stages" && config.parallelism != 1
        {
            return Err(Error::validation("invalid durable execution specification"));
        }
        Ok(())
    }
    fn lineage(&self) -> Result<std::path::PathBuf> {
        if self.layout == "keyed_stages" {
            lume_engine::keyed_sql_commit::directory(&self.context())
        } else if self.layout == "change_stages" {
            lume_engine::change_stages_commit::directory(&self.context())
        } else if matches!(self.plan, lume_engine::plan_wire::Plan::V9(_)) {
            lume_engine::change_task_checkpoint::directory(&self.context())
        } else {
            lume_engine::genesis::directory(&self.context())
        }
    }
    fn intent_limit(&self) -> Result<usize> {
        Ok(if self.source_count()?.is_some() {
            8192
        } else {
            1024
        })
    }
    fn validate_placements(&self) -> Result<()> {
        let sources = self.source_count()?;
        for placements in std::iter::once(&self.placements)
            .chain(self.restarts.iter().map(|r| &r.previous_placements))
        {
            if placements.len() > self.task_count()?.unwrap_or(2) {
                return Err(Error::validation("durable task count exceeds its topology"));
            }
            // Reconciliation runs a sole Compute role with the whole-plan kernel
            // without reopening any Source. It is never mixed with graph tasks.
            let reconciliation = !matches!(self.layout.as_str(), "change_stages" | "keyed_stages")
                && sources.is_some()
                && self.last_point.is_some()
                && placements.len() == 1
                && placements[0].role == "compute"
                && placements[0].task_id.is_none();
            let mut ids = std::collections::BTreeSet::new();
            let mut attempts = std::collections::BTreeSet::new();
            for p in placements {
                p.decode(matches!(
                    self.layout.as_str(),
                    "change_stages" | "keyed_stages"
                ))?;
                if !attempts.insert(&p.attempt_id) {
                    return Err(Error::validation("duplicate durable task attempt"));
                }
                match sources {
                    Some(n) if !reconciliation => {
                        let id = p
                            .task_id
                            .ok_or_else(|| Error::validation("missing durable graph task ID"))?;
                        if id >= self.task_count()?.unwrap()
                            || !ids.insert(id)
                            || p.role != if id < n { "source" } else { "compute" }
                        {
                            return Err(Error::validation(
                                "durable task identity/role disagrees with topology",
                            ));
                        }
                    }
                    None if p.task_id.is_some() => {
                        return Err(Error::validation("legacy durable task has a graph ID"));
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }
    pub fn context(&self) -> ExecutionContext {
        ExecutionContext {
            job_id: self.job.clone(),
            checkpoint_root: Some(self.root.clone()),
            restore_from: self.restore_from.clone(),
            sql: self.sql.clone(),
            retention: CheckpointRetention {
                periodic: std::num::NonZeroUsize::new(self.retention).expect("validated retention"),
            },
        }
    }
    pub fn config(&self) -> Result<SessionConfig> {
        let mut c: SessionConfig = self.config.clone().into();
        c.state = self.state.decode()?;
        Ok(c)
    }
    pub fn policy(&self) -> RestartPolicy {
        RestartPolicy {
            attempts: self.restart_attempts,
            delay_ms: self.restart_delay_ms,
        }
    }
    pub fn restarts(&self) -> Result<Vec<RestartAttempt>> {
        self.restarts
            .iter()
            .map(|r| {
                r.decode(matches!(
                    self.layout.as_str(),
                    "change_stages" | "keyed_stages"
                ))
            })
            .collect()
    }
    pub fn recovered(&self) -> Result<RecoveredExecution> {
        Ok(RecoveredExecution {
            plan: self.plan.clone().decode()?,
            config: self.config()?,
            context: self.context(),
            created_at: self.created_at,
            finished_at: self.finished_at,
            outcome: self
                .outcome
                .clone()
                .map(|r| r.map(Into::into).map_err(Into::into)),
            checkpoints: self
                .last_point
                .clone()
                .map(protocol::Point::decode)
                .transpose()?
                .into_iter()
                .collect(),
            restart_policy: self.policy(),
            restarts: self.restarts()?,
            placements: self
                .placements
                .iter()
                .map(|p| {
                    p.decode(matches!(
                        self.layout.as_str(),
                        "change_stages" | "keyed_stages"
                    ))
                })
                .collect::<Result<_>>()?,
        })
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EnvelopeV1 {
    version: u32,
    sha256: String,
    job: Job,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    job: Job,
    controls: Vec<Entry>,
}
struct State {
    sql: crate::sql_wire::Registry,
    jobs: BTreeMap<String, Job>,
    controls: BTreeMap<String, Vec<Entry>>,
    control_index: BTreeMap<String, String>,
    failed: bool,
    sequence: u64,
}
impl State {
    fn validate_operation_budget(&self, job: &str, entries: &[Entry]) -> Result<()> {
        let previous = self.controls.get(job).map_or(0, Vec::len);
        if self.control_index.len() - previous + entries.len() + self.sql.entries.len() > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "operation registry capacity reached",
            ));
        }
        let sql_ids = self
            .sql
            .entries
            .iter()
            .map(|entry| entry.decode().map(|r| r.submission.id))
            .collect::<Result<std::collections::BTreeSet<_>>>()?;
        if entries.iter().any(|entry| sql_ids.contains(entry.id())) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "control identity collides with a SQL receipt",
            ));
        }
        Ok(())
    }
}
pub(crate) struct Store {
    root: PathBuf,
    _lease: File,
    _batch_lease: File,
    layout: String,
    pub(crate) admission_profile: u32,
    key_groups: Option<u16>,
    state: Mutex<State>,
    sql_transaction: Mutex<()>,
}
fn digest(job: &Job) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(job).map_err(io)?)
    ))
}
fn digest_v2(job: &Job, controls: &[Entry]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(job, controls)).map_err(io)?)
    ))
}
fn digest_v3(job: &Job, controls: &[Entry]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(3u32, job, controls)).map_err(io)?)
    ))
}
fn digest_v4(job: &Job, controls: &[Entry]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(4u32, "sql_change_task", job, controls)).map_err(io)?)
    ))
}
fn digest_v5(job: &Job, controls: &[Entry]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(5u32, "raw_sources_one_change_compute", job, controls))
                .map_err(io)?
        )
    ))
}
fn digest_v6(job: &Job, controls: &[Entry]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(6u32, "raw_sources_multiple_change_computes", job, controls))
                .map_err(io)?
        )
    ))
}
fn digest_v7(job: &Job, controls: &[Entry]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(7u32, "ticketed_change_stages", job, controls)).map_err(io)?
        )
    ))
}
fn digest_v8(job: &Job, controls: &[Entry]) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(8u32, "ticketed_keyed_stages", job, controls)).map_err(io)?
        )
    ))
}
fn validate_restore_controls(job: &Job, entries: &[Entry]) -> Result<()> {
    for entry in entries {
        let operation = entry.decode()?.operation;
        if operation.kind == OperationKind::Restore
            && (job.layout == "keyed_stages" && operation.restore_from != job.restore_from
                || entry.restore_parallelism()?.is_some_and(|p| {
                    job.layout != "keyed_stages" || usize::from(p) != job.config.parallelism
                }))
        {
            return Err(Error::validation(
                "restore control and frozen job specification differ",
            ));
        }
    }
    Ok(())
}
pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
impl Store {
    #[cfg(test)]
    pub fn open(root: &Path, layout: &str) -> Result<Self> {
        Self::open_profile(root, layout, 29)
    }
    #[cfg(test)]
    pub fn open_profile(root: &Path, layout: &str, preferred_profile: u32) -> Result<Self> {
        Self::open_spec(root, layout, preferred_profile, None)
    }
    pub fn open_spec(
        root: &Path,
        layout: &str,
        preferred_profile: u32,
        key_groups: Option<u16>,
    ) -> Result<Self> {
        if !matches!(preferred_profile, 29 | 30 | 32) {
            return Err(Error::validation("unknown preferred admission profile"));
        }
        if layout == "keyed_stages" {
            if preferred_profile != 32 {
                return Err(Error::validation("keyed store requires admission32"));
            }
            KeyGroupLayout::new(
                key_groups.ok_or_else(|| Error::validation("keyed store requires fixed groups"))?,
                1,
            )?;
        } else if key_groups.is_some() || preferred_profile == 32 {
            return Err(Error::validation("legacy store cannot own keyed admission"));
        }
        let (root, batch_lease) = journal::root_lease(root, "batch-coordinator.lock")?;
        let (root, lease) = journal::root_lease(&root, "durable-coordinator.lock")?;
        let mut jobs = BTreeMap::new();
        let mut controls = BTreeMap::new();
        let mut control_ids = std::collections::BTreeSet::new();
        let mut control_keys = std::collections::BTreeSet::new();
        for entry in fs::read_dir(&root).map_err(io)? {
            let path = entry.map_err(io)?.path();
            let meta = fs::symlink_metadata(&path).map_err(io)?;
            if meta.file_type().is_symlink() {
                return Err(Error::validation(
                    "durable job root contains a symbolic link",
                ));
            }
            if !meta.is_dir() {
                continue;
            }
            let location = path.join("durable-job.json");
            if !location.try_exists().map_err(io)? {
                continue;
            }
            let bytes = journal::read(&location, LIMIT)?;
            let version: serde_json::Value = serde_json::from_slice(&bytes).map_err(io)?;
            let (job, entries) = match version["version"].as_u64() {
                Some(1) => {
                    let envelope: EnvelopeV1 = serde_json::from_slice(&bytes).map_err(io)?;
                    if envelope.sha256 != digest(&envelope.job)? {
                        return Err(Error::validation("durable job checksum mismatch"));
                    }
                    (envelope.job, vec![])
                }
                Some(2..=8) => {
                    let envelope: Envelope = serde_json::from_slice(&bytes).map_err(io)?;
                    if envelope.sha256
                        != if envelope.version == 8 {
                            digest_v8(&envelope.job, &envelope.controls)?
                        } else if envelope.version == 7 {
                            digest_v7(&envelope.job, &envelope.controls)?
                        } else if envelope.version == 6 {
                            digest_v6(&envelope.job, &envelope.controls)?
                        } else if envelope.version == 5 {
                            digest_v5(&envelope.job, &envelope.controls)?
                        } else if envelope.version == 4 {
                            digest_v4(&envelope.job, &envelope.controls)?
                        } else if envelope.version == 3 {
                            digest_v3(&envelope.job, &envelope.controls)?
                        } else {
                            digest_v2(&envelope.job, &envelope.controls)?
                        }
                    {
                        return Err(Error::validation("durable job checksum mismatch"));
                    }
                    (envelope.job, envelope.controls)
                }
                _ => return Err(Error::validation("unknown durable job journal version")),
            };
            let expected = job.journal_version()?;
            if match expected {
                2 => !matches!(version["version"].as_u64(), Some(1 | 2)),
                3 => version["version"] != 3,
                4 => version["version"] != 4,
                5 => version["version"] != 5,
                6 => version["version"] != 6,
                7 => version["version"] != 7,
                8 => version["version"] != 8,
                _ => true,
            } {
                return Err(Error::validation(
                    "durable journal version disagrees with task topology",
                ));
            }
            job.validate_placements()?;
            validate_restore_controls(&job, &entries)?;
            for entry in &entries {
                let admission = entry.decode()?;
                if admission.operation.job_id != job.job
                    || !control_ids.insert(admission.operation.id.clone())
                {
                    return Err(Error::validation(
                        "durable control identity is foreign or duplicated",
                    ));
                }
                for key in admission.keys {
                    if !control_keys.insert((admission.scope.clone(), key.key)) {
                        return Err(Error::validation("durable control key is duplicated"));
                    }
                }
            }
            if control_ids.len() > 4096 || control_keys.len() > 8192 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "durable control registry capacity reached",
                ));
            }
            controls.insert(job.job.clone(), entries);
            if !valid_id(&job.job)
                || !valid_id(&job.owner)
                || path.file_name().and_then(|p| p.to_str()) != Some(&job.job)
                || Path::new(&job.root) != root
                || job.revision == 0
                || job.layout != layout
                || job.key_groups != key_groups
                || job.retention == 0
                || job.retention > 1000
                || job.restart_attempts > 100
                || job.restart_delay_ms > 600_000
                || job.restarts.len() > job.restart_attempts as usize
                || job.intents.len() > job.intent_limit()?
                || (job.outcome.is_some() != job.finished_at.is_some())
            {
                return Err(Error::validation(
                    "durable job identity/layout/limits are invalid",
                ));
            }
            let config = job.config()?;
            let plan: PhysicalPlan = job.plan.clone().decode()?;
            if config.mode != plan.mode
                || (layout != "keyed_stages" && config.parallelism != 1)
                || config.memory_limit_bytes == 0
            {
                return Err(Error::validation("invalid durable execution specification"));
            }
            if job.stop.as_ref().is_some_and(|s| {
                s.decode().is_err() || s.decode().is_ok_and(|s| s.kind != SnapshotKind::Stop)
            }) {
                return Err(Error::validation("invalid durable Stop command"));
            }
            for (index, restart) in job.restarts()?.iter().enumerate() {
                if restart.number as usize != index + 1 {
                    return Err(Error::validation("durable restart sequence changed"));
                }
            }
            for intent in &job.intents {
                journal::endpoint(&intent.endpoint)?;
                if !valid_id(&intent.attempt)
                    || !valid_id(&intent.identity.worker_instance)
                    || !valid_id(&intent.identity.coordinator_id)
                {
                    return Err(Error::validation("invalid durable dispatch identity"));
                }
            }
            if let Some(point) = &job.last_point {
                let point = point.clone().decode()?;
                let lineage = job.lineage()?;
                if point.id == 0
                    || !Path::new(&point.location).is_absolute()
                    || Path::new(&point.location).parent() != Some(lineage.as_path())
                {
                    return Err(Error::validation("durable decision escaped its lineage"));
                }
            }
            job.recovered()?;
            if jobs.len() >= 1024 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "durable job registry capacity reached",
                ));
            }
            jobs.insert(job.job.clone(), job);
        }
        let control_index = controls
            .iter()
            .flat_map(|(job, entries)| {
                entries
                    .iter()
                    .map(move |entry| (entry.id().to_owned(), job.clone()))
            })
            .collect();
        let mut sql = crate::sql_wire::Registry::read(&root)?;
        let profiles = jobs
            .values()
            .filter(|j| matches!(j.layout.as_str(), "change_stages" | "keyed_stages"))
            .map(|j| j.admission_profile.unwrap_or(29))
            .collect::<std::collections::BTreeSet<_>>();
        if profiles.len() > 1 {
            return Err(Error::validation(
                "mixed durable admission profiles in one root",
            ));
        }
        let registry_profile = sql
            .execution_layout
            .as_deref()
            .filter(|l| matches!(*l, "change_stages" | "keyed_stages"))
            .map(|_| sql.admission_profile.unwrap_or(29));
        if let Some(p) = registry_profile
            && profiles.iter().any(|j| *j != p)
        {
            return Err(Error::validation("SQL and job admission profiles disagree"));
        }
        let admission_profile = profiles
            .first()
            .copied()
            .or(registry_profile)
            .unwrap_or(preferred_profile);
        if matches!(admission_profile, 30 | 32) && preferred_profile != admission_profile {
            return Err(Error::unsupported(
                "this durable root requires Worker30 admission fencing",
            ));
        }

        if matches!(layout, "change_stages" | "keyed_stages") {
            if sql.execution_layout.as_deref().is_some_and(|l| l != layout)
                || sql.key_groups.is_some_and(|n| Some(n) != key_groups)
            {
                return Err(Error::validation("SQL registry layout/key groups changed"));
            }
            if sql.execution_layout.is_none()
                && (!sql.sessions.is_empty()
                    || !sql.closed_sessions.is_empty()
                    || !sql.entries.is_empty())
            {
                return Err(Error::validation(
                    "legacy SQL registry cannot be adopted as a staged registry",
                ));
            }
            sql.execution_layout = Some(layout.into());
            sql.admission_profile =
                matches!(admission_profile, 30 | 32).then_some(admission_profile);
            sql.key_groups = key_groups;
        } else if sql.execution_layout.is_some() {
            return Err(Error::validation(
                "staged SQL registry cannot be opened by another layout",
            ));
        }
        if sql.entries.len() + control_ids.len() > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "operation registry capacity reached",
            ));
        }
        if sql
            .decode()?
            .records
            .iter()
            .any(|r| control_ids.contains(&r.submission.id))
        {
            return Err(Error::validation(
                "SQL/control operation identity collision",
            ));
        }
        let store = Self {
            root,
            _lease: lease,
            _batch_lease: batch_lease,
            layout: layout.into(),
            admission_profile,
            key_groups,
            sql_transaction: Mutex::new(()),
            state: Mutex::new(State {
                sql,
                jobs,
                controls,
                control_index,
                failed: false,
                sequence: 0,
            }),
        };
        store.recover_sql_publications()?;
        Ok(store)
    }
    fn write(&self, job: &Job, controls: &[Entry], sequence: u64) -> Result<()> {
        job.validate_spec()?;
        validate_restore_controls(job, controls)?;
        job.validate_placements()?;
        let version = job.journal_version()?;
        let bytes = serde_json::to_vec(&Envelope {
            version,
            sha256: if version == 8 {
                digest_v8(job, controls)?
            } else if version == 7 {
                digest_v7(job, controls)?
            } else if version == 6 {
                digest_v6(job, controls)?
            } else if version == 5 {
                digest_v5(job, controls)?
            } else if version == 4 {
                digest_v4(job, controls)?
            } else if version == 3 {
                digest_v3(job, controls)?
            } else {
                digest_v2(job, controls)?
            },
            job: job.clone(),
            controls: controls.to_vec(),
        })
        .map_err(io)?;
        if bytes.len() as u64 > LIMIT {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "durable job journal exceeds encoding limit",
            ));
        }
        journal::replace(
            &self.root.join(&job.job),
            "durable-job.json",
            &bytes,
            sequence,
        )
    }
    pub fn get(&self, id: &str) -> Option<Job> {
        self.state.lock().unwrap().jobs.get(id).cloned()
    }
    pub fn list(&self) -> Vec<Job> {
        self.state.lock().unwrap().jobs.values().cloned().collect()
    }
    pub fn update(&self, id: &str, change: impl FnOnce(&mut Job) -> Result<()>) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(io("durable job journal is fenced after a failed write"));
        }
        let mut job =
            state.jobs.get(id).cloned().ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "execution was not durably admitted")
            })?;
        change(&mut job)?;
        job.revision = job
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::validation("job revision exhausted"))?;
        state.sequence += 1;
        if let Err(error) = self.write(
            &job,
            state.controls.get(id).map_or(&[], Vec::as_slice),
            state.sequence,
        ) {
            state.failed = true;
            return Err(error);
        }
        state.jobs.insert(id.into(), job);
        Ok(())
    }
    pub fn admit(&self, admission: Admission<'_>) -> Result<()> {
        self.admit_controlled(admission, None)
    }
    pub fn admit_controlled(
        &self,
        admission: Admission<'_>,
        control: Option<&ControlAdmission>,
    ) -> Result<()> {
        if control.is_some_and(|a| a.operation.restore_from != admission.context.restore_from) {
            return Err(Error::validation(
                "Restore operation and execution paths differ",
            ));
        }
        let job = self.initial_job(admission)?;
        let entries = control.map(Entry::from).into_iter().collect::<Vec<_>>();
        if let Some(entry) = entries.first() {
            let a = entry.decode()?;
            if a.operation.job_id != job.job || a.operation.kind != OperationKind::Restore {
                return Err(Error::validation(
                    "restored control does not own its execution",
                ));
            }
        }
        self.publish_job(job, entries)
    }
    fn publish_job(&self, job: Job, entries: Vec<Entry>) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(io("durable job journal is fenced after a failed write"));
        }
        if state.jobs.contains_key(&job.job) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "durable job identity already exists",
            ));
        }
        if state.jobs.len() >= 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "durable job registry capacity reached",
            ));
        }
        validate_controls(&state.controls, &job.job, &entries)?;
        state.validate_operation_budget(&job.job, &entries)?;
        state.sequence += 1;
        if let Err(error) = self.write(&job, &entries, state.sequence) {
            state.failed = true;
            return Err(error);
        }
        for entry in &entries {
            state
                .control_index
                .insert(entry.id().into(), job.job.clone());
        }
        state.controls.insert(job.job.clone(), entries);
        state.jobs.insert(job.job.clone(), job);
        Ok(())
    }
    fn initial_job(&self, admission: Admission<'_>) -> Result<Job> {
        let Admission {
            plan,
            config,
            context,
            created_at,
            owner,
            policy,
        } = admission;
        let (plan, config, mut context) = normalize(plan, config, context)?;
        let plan = lume_engine::checkpoint::durable_plan(&plan)?;
        if !valid_id(&context.job_id)
            || context
                .checkpoint_root
                .as_ref()
                .map(Path::new)
                .map(fs::canonicalize)
                .transpose()
                .map_err(io)?
                .as_deref()
                != Some(self.root.as_path())
        {
            return Err(Error::validation(
                "durable job requires the owned checkpoint root",
            ));
        }
        context.checkpoint_root = Some(self.root.to_string_lossy().into_owned());
        self.frozen_job(Admission {
            plan: &plan,
            config: &config,
            context: &context,
            created_at,
            owner,
            policy,
        })
    }
    fn frozen_job(&self, a: Admission<'_>) -> Result<Job> {
        let Admission {
            plan,
            config,
            context,
            created_at,
            owner,
            policy,
        } = a;
        let plan = plan.clone();
        let config = config.clone();
        let context = context.clone();
        if context.checkpoint_root.as_deref().map(Path::new) != Some(self.root.as_path())
            || !valid_id(&context.job_id)
            || !valid_id(owner)
        {
            return Err(Error::validation("invalid frozen SQL job ownership"));
        }
        let job = Job {
            revision: 1,
            job: context.job_id,
            root: context.checkpoint_root.unwrap(),
            layout: self.layout.clone(),
            admission_profile: (matches!(self.layout.as_str(), "change_stages" | "keyed_stages")
                && matches!(self.admission_profile, 30 | 32))
            .then_some(self.admission_profile),
            key_groups: self.key_groups,
            plan: (&plan).try_into()?,
            config: (&config).into(),
            state: (&config.state).into(),
            sql: context.sql,
            restore_from: context.restore_from,
            retention: context.retention.periodic.get(),
            created_at,
            finished_at: None,
            owner: owner.into(),
            phase: "admitted".into(),
            recoveries: 0,
            restart_attempts: policy.attempts,
            restart_delay_ms: policy.delay_ms,
            restarts: vec![],
            intents: vec![],
            placements: vec![],
            cancelled: false,
            stop: None,
            last_point: None,
            outcome: None,
        };
        job.validate_spec()?;
        Ok(job)
    }
    fn control_change(
        &self,
        job_id: &str,
        change: impl FnOnce(&mut Job, &mut Vec<Entry>) -> Result<bool>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(io("durable job journal is fenced after a failed write"));
        }
        let mut job = state
            .jobs
            .get(job_id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown durable control job"))?;
        let mut entries = state.controls.get(job_id).cloned().unwrap_or_default();
        if !change(&mut job, &mut entries)? {
            return Ok(());
        }
        validate_controls(&state.controls, job_id, &entries)?;
        state.validate_operation_budget(job_id, &entries)?;
        job.revision = job
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::validation("job revision exhausted"))?;
        state.sequence += 1;
        if let Err(e) = self.write(&job, &entries, state.sequence) {
            state.failed = true;
            return Err(e);
        }
        for entry in &entries {
            state.control_index.insert(entry.id().into(), job_id.into());
        }
        state.jobs.insert(job_id.into(), job);
        state.controls.insert(job_id.into(), entries);
        Ok(())
    }
    fn control_job(&self, id: &str) -> Result<String> {
        self.state
            .lock()
            .unwrap()
            .control_index
            .get(id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown durable control"))
    }
    pub fn stop_decided(&self, job_id: &str, id: u64) -> bool {
        let state = self.state.lock().unwrap();
        let Some(job) = state.jobs.get(job_id) else {
            return false;
        };
        let Some(stop) = &job.stop else {
            return false;
        };
        let entry = stop.correlation_id.as_ref().and_then(|op| {
            state
                .controls
                .get(job_id)
                .and_then(|es| es.iter().find(|e| e.id() == op))
        });
        entry.is_none_or(|e| e.baseline().is_none_or(|baseline| id > baseline))
    }
    pub fn intent(&self, id: &str, intent: &DeploymentIntent, reconcile: bool) -> Result<()> {
        self.update(id, |job| {
            if job.cancelled && !reconcile {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "durable cancellation requested",
                ));
            }
            if !job
                .intents
                .iter()
                .any(|i| i.endpoint == intent.endpoint && i.attempt == intent.attempt_id)
            {
                if job.intents.len() >= job.intent_limit()? {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "durable dispatch limit reached",
                    ));
                }
                job.intents.push(Intent {
                    endpoint: intent.endpoint.clone(),
                    identity: protocol::Identity {
                        worker_instance: intent.worker_instance.clone(),
                        coordinator_id: intent.coordinator_id.clone(),
                    },
                    attempt: intent.attempt_id.clone(),
                });
            }
            Ok(())
        })
    }
    pub fn point(&self, id: &str, point: &CheckpointInfo) -> Result<()> {
        self.update(id, |job| {
            if let Some(old) = &job.last_point {
                let old = old.clone().decode()?;
                if point.id < old.id || (point.id == old.id && point.location != old.location) {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "durable checkpoint regressed",
                    ));
                }
            }
            job.last_point = Some(point.into());
            Ok(())
        })
    }
    pub fn scheduled(&self, id: &str, restart: &RestartAttempt) -> Result<()> {
        self.update(id, |job| {
            if job.cancelled || job.stop.is_some() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "durable control suppresses automatic restart",
                ));
            }
            if job.restarts.len() >= job.restart_attempts as usize
                || restart.number as usize != job.restarts.len() + 1
            {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "durable restart budget exhausted",
                ));
            }
            if let Some(old) = job.restarts.last_mut() {
                old.phase = "failed".into();
            }
            job.restarts.push(restart.into());
            job.placements.clear();
            job.phase = "recovering".into();
            Ok(())
        })
    }
    pub fn adopt(
        &self,
        id: &str,
        owner: &str,
        location: Option<&str>,
        charge: bool,
    ) -> Result<Option<RestartAttempt>> {
        let mut restart = None;
        self.update(id, |job| {
            if charge {
                if job.restarts.len() >= job.restart_attempts as usize {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "durable restart budget exhausted after Coordinator loss",
                    ));
                }
                let previous_placements = job
                    .placements
                    .iter()
                    .map(|p| {
                        p.decode(matches!(
                            job.layout.as_str(),
                            "change_stages" | "keyed_stages"
                        ))
                    })
                    .collect::<Result<_>>()?;
                let next = RestartAttempt {
                    number: job.restarts.len() as u16 + 1,
                    phase: "restoring",
                    scheduled_at: now(),
                    started_at: Some(now()),
                    ready_at: None,
                    restore_from: location.map(str::to_owned),
                    failure: Error::new(
                        ErrorCode::Io,
                        "previous Coordinator exited before execution completed",
                    ),
                    previous_placements,
                };
                if let Some(old) = job.restarts.last_mut() {
                    old.phase = "failed".into();
                }
                job.restarts.push((&next).into());
                restart = Some(next);
            }
            job.owner = owner.into();
            job.recoveries = job
                .recoveries
                .checked_add(1)
                .ok_or_else(|| Error::validation("Coordinator recovery counter exhausted"))?;
            job.placements.clear();
            Ok(())
        })?;
        Ok(restart)
    }
    pub fn clear_placements(&self, id: &str) -> Result<()> {
        self.update(id, |job| {
            job.placements.clear();
            Ok(())
        })
    }
    pub fn cache_placement(&self, id: &str, p: &TaskPlacement) {
        if let Some(job) = self.state.lock().unwrap().jobs.get_mut(id) {
            job.placements.retain(|old| old.attempt_id != p.attempt_id);
            if job.placements.len() < job.task_count().ok().flatten().unwrap_or(2) {
                job.placements.push(p.into());
            }
        }
    }
    pub fn ready(&self, id: &str) -> Result<()> {
        self.update(id, |job| {
            job.phase = if job.cancelled {
                "cancelling"
            } else if job.stop.is_some() {
                "stopping"
            } else {
                "running"
            }
            .into();
            if let Some(last) = job.restarts.last_mut() {
                last.phase = "running".into();
                last.ready_at = Some(now());
            }
            Ok(())
        })
    }
}
fn validate_controls(
    existing: &BTreeMap<String, Vec<Entry>>,
    job: &str,
    entries: &[Entry],
) -> Result<()> {
    let mut ids = std::collections::BTreeSet::new();
    let mut keys = std::collections::BTreeSet::new();
    for entry in existing
        .iter()
        .filter(|(id, _)| id.as_str() != job)
        .flat_map(|(_, e)| e.iter())
        .chain(entries)
    {
        let a = entry.decode()?;
        if !ids.insert(a.operation.id) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "durable operation identity already exists",
            ));
        }
        for key in a.keys {
            if !keys.insert((a.scope.clone(), key.key)) {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "durable control key already exists",
                ));
            }
        }
    }
    if ids.len() > 4096 || keys.len() > 8192 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "durable control registry capacity reached",
        ));
    }
    Ok(())
}
impl ControlJournal for Store {
    fn admit(&self, a: &ControlAdmission) -> Result<()> {
        let mut entry = Entry::from(a);
        entry.decode()?;
        self.control_change(&a.operation.job_id, |job, entries| {
            if entries.iter().any(|e| e.id() == a.operation.id) {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "operation already admitted",
                ));
            }
            if a.operation.kind == OperationKind::Restore {
                return Err(Error::validation(
                    "Restore requires atomic execution admission",
                ));
            }
            if job.outcome.is_none() {
                if a.operation.kind == OperationKind::Cancel
                    && a.operation.outcome != Some(ControlOutcome::AlreadyTerminal)
                {
                    job.cancelled = true;
                    job.phase = "cancelling".into();
                }
                if a.operation.kind == OperationKind::Stop {
                    job.stop = Some(
                        (&SnapshotCommand {
                            kind: SnapshotKind::Stop,
                            correlation_id: Some(a.operation.id.clone()),
                        })
                            .into(),
                    );
                    job.phase = "stopping".into();
                }
            }
            entry.set_baseline(
                job.last_point
                    .clone()
                    .map(protocol::Point::decode)
                    .transpose()?
                    .map(|p| p.id),
            );
            entries.push(entry);
            Ok(true)
        })
    }
    fn save(&self, op: &ControlOperation) -> Result<()> {
        let job = self.control_job(&op.id)?;
        self.control_change(&job, |_, entries| {
            entries
                .iter_mut()
                .find(|e| e.id() == op.id)
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown durable operation"))?
                .save(op)
        })
    }
    fn alias(&self, id: &str, key: &ControlKey) -> Result<()> {
        let job = self.control_job(id)?;
        self.control_change(&job, |_, entries| {
            entries
                .iter_mut()
                .find(|e| e.id() == id)
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown durable operation"))?
                .alias(key)
        })
    }
    fn recover(&self) -> Result<Vec<ControlAdmission>> {
        self.state
            .lock()
            .unwrap()
            .controls
            .values()
            .flatten()
            .map(Entry::decode)
            .collect()
    }
    fn operation(&self, id: &str) -> Result<ControlOperation> {
        let state = self.state.lock().unwrap();
        let job = state
            .control_index
            .get(id)
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown durable operation"))?;
        let op = state.controls[job]
            .iter()
            .find(|e| e.id() == id)
            .unwrap()
            .decode()?
            .operation;
        if state.failed && !op.state.terminal() {
            return Err(io(
                "durable operation outcome is uncertain after a failed write",
            ));
        }
        Ok(op)
    }
    fn owns_stop_snapshot(&self, job_id: &str, operation_id: &str, id: u64) -> Result<bool> {
        let state = self.state.lock().unwrap();
        let job = state
            .jobs
            .get(job_id)
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown durable control job"))?;
        let requested =
            job.stop.as_ref().and_then(|s| s.correlation_id.as_deref()) == Some(operation_id);
        let entry = state
            .controls
            .get(job_id)
            .and_then(|entries| entries.iter().find(|e| e.id() == operation_id));
        Ok(requested && entry.is_some_and(|e| e.baseline().is_none_or(|baseline| id > baseline)))
    }
    fn checkpoint(&self, job_id: &str, id: u64) -> Result<Option<CheckpointInfo>> {
        let job = self
            .get(job_id)
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown durable control job"))?;
        let directory = job.lineage()?;
        let changes = matches!(job.plan, lume_engine::plan_wire::Plan::V9(_));
        let path = directory.join(if job.layout == "keyed_stages" {
            format!("keyed-sql-{id:020}.json")
        } else if job.layout == "change_stages" {
            format!("change-stages-{id:020}.json")
        } else if changes {
            format!("change-task-{id:020}.json")
        } else {
            format!("checkpoint-{id:020}.json")
        });
        if !path.try_exists().map_err(io)? {
            return Ok(None);
        }
        let path = path.to_string_lossy().into_owned();
        if job.layout == "keyed_stages" {
            struct ReadControl;
            impl ExecutionControl for ReadControl {
                fn cancelled(&self) -> bool {
                    false
                }
            }
            let d = lume_engine::keyed_sql_commit::read(&path, &ReadControl)?;
            if d.round.epoch != id
                || Some(d.spec.groups) != job.key_groups
                || d.spec.submission.sql != job.sql
            {
                return Err(Error::validation(
                    "historical keyed decision identity changed",
                ));
            }
            return lume_engine::keyed_sql_commit::describe(&d, Path::new(&path)).map(Some);
        }
        if job.layout == "change_stages" {
            struct ReadControl;
            impl ExecutionControl for ReadControl {
                fn cancelled(&self) -> bool {
                    false
                }
            }
            let d = lume_engine::change_stages_commit::read(&path, &ReadControl)?;
            if d.round.epoch != id {
                return Err(Error::validation(
                    "staged historical decision identity changed",
                ));
            }
            return lume_engine::change_stages_commit::describe(&d, Path::new(&path)).map(Some);
        }
        if changes {
            let snapshot = lume_engine::change_task_checkpoint::read(&path)?;
            if snapshot.id != id || snapshot.submission.is_none() {
                return Err(Error::validation(
                    "historical SQL change snapshot identity changed",
                ));
            }
            return lume_engine::change_task_checkpoint::describe(&snapshot, Path::new(&path))
                .map(Some);
        }
        let snapshot = lume_engine::checkpoint::read(&path)?;
        if snapshot.id != id {
            return Err(Error::validation("historical snapshot identity changed"));
        }
        lume_engine::checkpoint::describe(&snapshot, &path).map(Some)
    }
}
pub(crate) struct Admission<'a> {
    pub plan: &'a PhysicalPlan,
    pub config: &'a SessionConfig,
    pub context: &'a ExecutionContext,
    pub created_at: u64,
    pub owner: &'a str,
    pub policy: RestartPolicy,
}

impl Store {
    fn sql_spec_job(&self, e: &SqlExecution, owner: &str) -> Result<Job> {
        self.initial_job(Admission {
            plan: &e.plan,
            config: &e.config,
            context: &e.context,
            created_at: e.created_at,
            owner,
            policy: e.policy,
        })
    }
    fn ensure_sql_jobs(&self, entry: &crate::sql_wire::Entry) -> Result<()> {
        let record = entry.decode()?;
        for encoded in &entry.executions {
            let e = encoded.decode_for(self.layout == "keyed_stages")?;
            let expected = self.frozen_job(Admission {
                plan: &e.plan,
                config: &e.config,
                context: &e.context,
                created_at: e.created_at,
                owner: &record.origin_instance,
                policy: e.policy,
            })?;
            if let Some(actual) = self.get(&e.context.job_id) {
                // Mutable attempt/progress/history fields are owned by the job
                // journal; immutable submission identity must agree exactly.
                if actual.job != expected.job
                    || actual.root != expected.root
                    || actual.layout != expected.layout
                    || actual.admission_profile != expected.admission_profile
                    || actual.key_groups != expected.key_groups
                    || actual.sql != expected.sql
                    || actual.restore_from.is_some()
                    || actual.retention != expected.retention
                    || actual.created_at != expected.created_at
                    || actual.restart_attempts != expected.restart_attempts
                    || actual.restart_delay_ms != expected.restart_delay_ms
                    || serde_json::to_vec(&(&actual.plan, &actual.config, &actual.state))
                        .map_err(io)?
                        != serde_json::to_vec(&(&expected.plan, &expected.config, &expected.state))
                            .map_err(io)?
                {
                    return Err(Error::validation(
                        "SQL admission and durable job specification differ",
                    ));
                }
                if !entry.published
                    && (!actual.intents.is_empty()
                        || actual.outcome.is_some()
                        || actual.recoveries != 0)
                {
                    return Err(Error::validation(
                        "unpublished SQL transaction has an executed job",
                    ));
                }
            } else {
                if entry.published {
                    return Err(Error::validation(
                        "published SQL admission lost its durable job journal",
                    ));
                }
                self.publish_job(expected, vec![])?;
            }
        }
        Ok(())
    }
    fn recover_sql_publications(&self) -> Result<()> {
        let entries = self.state.lock().unwrap().sql.entries.clone();
        for entry in &entries {
            self.ensure_sql_jobs(entry)?;
        }
        if entries.iter().any(|entry| !entry.published) {
            let mut state = self.state.lock().unwrap();
            let mut next = state.sql.clone();
            for entry in &mut next.entries {
                entry.published = true;
            }
            state.sequence += 1;
            next.write(&self.root, state.sequence)?;
            state.sql = next;
        }
        Ok(())
    }
    fn sql_write(&self, state: &mut State, next: crate::sql_wire::Registry) -> Result<()> {
        if state.failed {
            return Err(io("durable SQL registry is fenced after a failed write"));
        }
        state.sequence += 1;
        if let Err(error) = next.write(&self.root, state.sequence) {
            if error.code != ErrorCode::ResourceExhausted {
                state.failed = true;
            }
            return Err(error);
        }
        state.sql = next;
        Ok(())
    }
}
impl SqlJournal for Store {
    fn create_session(
        &self,
        id: &str,
        session: &Session,
        lease: &SqlSessionLease,
    ) -> Result<Session> {
        let _transaction = self.sql_transaction.lock().unwrap();
        let encoded = crate::sql_wire::SessionWire::encode(session)?;
        let canonical = encoded.decode()?;
        let mut state = self.state.lock().unwrap();
        let mut next = state.sql.clone();
        if next.sessions.contains_key(id) || next.closed_sessions.contains_key(id) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "SQL session already admitted",
            ));
        }
        lease.validate()?;
        next.sessions.insert(id.into(), encoded);
        next.leases.insert(id.into(), lease.into());
        next.decode()?;
        self.sql_write(&mut state, next)?;
        Ok(canonical)
    }
    fn commit(&self, t: &SqlTransaction) -> Result<Session> {
        let _transaction = self.sql_transaction.lock().unwrap();
        let encoded = crate::sql_wire::SessionWire::encode(&t.session)?;
        let canonical = encoded.decode()?;
        let entry = crate::sql_wire::Entry::encode(t)?;
        entry.decode()?;
        // Validate all job specs and the aggregate registry before publishing
        // the transaction. Afterwards an I/O failure is uncertain and fenced.
        for e in &t.executions {
            self.sql_spec_job(e, &t.record.origin_instance)?;
        }
        {
            let mut state = self.state.lock().unwrap();
            let mut next = state.sql.clone();
            if !next.sessions.contains_key(&t.record.session_id) {
                return Err(Error::new(
                    ErrorCode::NotFound,
                    "unknown durable SQL session",
                ));
            }
            if state.jobs.len() + t.executions.len() > 1024
                || state.control_index.len() + next.entries.len() >= 4096
                || t.executions
                    .iter()
                    .any(|e| state.jobs.contains_key(&e.context.job_id))
                || state.control_index.contains_key(&t.record.submission.id)
            {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "SQL transaction exceeds registry capacity or reuses an identity",
                ));
            }
            t.lease.validate()?;
            let previous = next.leases[&t.record.session_id].decode()?;
            if t.lease.created_at != previous.created_at
                || t.lease.idle_timeout_ms != previous.idle_timeout_ms
                || t.lease.last_activity_at < previous.last_activity_at
            {
                return Err(Error::validation(
                    "SQL transaction changed its lease identity or moved activity backwards",
                ));
            }
            next.sessions.insert(t.record.session_id.clone(), encoded);
            next.leases
                .insert(t.record.session_id.clone(), (&t.lease).into());
            next.entries.push(entry.clone());
            next.decode()?;
            self.sql_write(&mut state, next)?;
        }
        if let Err(error) = self.ensure_sql_jobs(&entry) {
            self.state.lock().unwrap().failed = true;
            return Err(error);
        }
        let mut state = self.state.lock().unwrap();
        let mut next = state.sql.clone();
        next.entries.last_mut().unwrap().published = true;
        self.sql_write(&mut state, next)?;
        Ok(canonical)
    }
    fn close_sessions(&self, closure: &SqlSessionClosure) -> Result<()> {
        let _transaction = self.sql_transaction.lock().unwrap();
        let mut state = self.state.lock().unwrap();
        let mut next = state.sql.clone();
        for closed in &closure.close {
            closed.validate()?;
            if !next.sessions.contains_key(&closed.id) {
                return Err(Error::new(ErrorCode::Conflict, "SQL session is not active"));
            }
            if next.leases[&closed.id].decode()? != closed.lease {
                return Err(Error::validation("SQL close changed the admitted lease"));
            }
            next.sessions.remove(&closed.id);
            next.leases.remove(&closed.id);
            next.closed_sessions
                .insert(closed.id.clone(), closed.into());
        }
        for id in &closure.forget {
            if next.entries.iter().any(|e| &e.session == id) {
                return Err(Error::validation(
                    "cannot forget SQL session referenced by a receipt",
                ));
            }
            if next.closed_sessions.remove(id).is_none() {
                return Err(Error::validation("unknown SQL session tombstone"));
            }
        }
        next.decode()?;
        self.sql_write(&mut state, next)
    }
    fn recover(&self) -> Result<SqlRegistry> {
        let state = self.state.lock().unwrap();
        if state.failed {
            return Err(io("SQL registry is fenced after a failed write"));
        }
        state.sql.decode()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lume_sql::FlinkSqlFrontend;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    fn admit_keyed(store: &Store, root: &Path) {
        let sql = "CREATE TABLE a(k BIGINT,v BIGINT) WITH('connector'='datagen');CREATE TABLE b(k BIGINT,v BIGINT) WITH('connector'='datagen');WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)";
        let mut session = Session::default();
        session.config.parallelism = 5;
        session.config.memory_limit_bytes = 192 * 1024 * 1024;
        for statement in FlinkSqlFrontend.parse(sql).unwrap() {
            if let Prepared::Plan(plan) = session.prepare(statement).unwrap() {
                store
                    .admit(Admission {
                        plan: &plan,
                        config: &session.config,
                        context: &ExecutionContext {
                            job_id: "keyed".into(),
                            checkpoint_root: Some(root.to_string_lossy().into()),
                            sql: sql.into(),
                            ..Default::default()
                        },
                        created_at: 42,
                        owner: "owner",
                        policy: RestartPolicy {
                            attempts: 3,
                            delay_ms: 10,
                        },
                    })
                    .unwrap();
            }
        }
    }
    #[test]
    fn keyed_job_and_sql_versions_pin_parallelism_groups_and_complete_task_roles() {
        let root = Temp::new();
        let store = Store::open_spec(&root.0, "keyed_stages", 32, Some(8)).unwrap();
        admit_keyed(&store, &root.0);
        SqlJournal::create_session(
            &store,
            "session",
            &Session::default(),
            &SqlSessionLease::unlimited(0),
        )
        .unwrap();
        assert_eq!(store.get("keyed").unwrap().task_count().unwrap(), Some(20));
        for id in 0..20 {
            store.cache_placement(
                "keyed",
                &TaskPlacement {
                    task_id: Some(id),
                    role: if id < 2 {
                        TaskRole::Source
                    } else {
                        TaskRole::Compute
                    },
                    worker_id: "http://127.0.0.1:1000".into(),
                    attempt_id: format!("a32-attempt-{id}"),
                    process_id: 100,
                },
            );
        }
        store.ready("keyed").unwrap();
        drop(store);
        let path = root.0.join("keyed/durable-job.json");
        let original = fs::read(&path).unwrap();
        let envelope: Envelope = serde_json::from_slice(&original).unwrap();
        assert_eq!(envelope.version, 8);
        assert_eq!(envelope.job.config.parallelism, 5);
        assert_eq!(envelope.job.key_groups, Some(8));
        let registry: serde_json::Value =
            serde_json::from_slice(&fs::read(root.0.join("sql-registry.json")).unwrap()).unwrap();
        assert_eq!(registry["version"], 7);
        assert_eq!(registry["registry"]["key_groups"], 8);
        let reopened = Store::open_spec(&root.0, "keyed_stages", 32, Some(8)).unwrap();
        assert_eq!(
            reopened
                .get("keyed")
                .unwrap()
                .recovered()
                .unwrap()
                .placements
                .len(),
            20
        );
        let adopted = reopened
            .adopt("keyed", "replacement", None, true)
            .unwrap()
            .unwrap();
        assert_eq!(adopted.previous_placements.len(), 20);
        assert_eq!(reopened.get("keyed").unwrap().restarts().unwrap().len(), 1);
        drop(reopened);
        let final_envelope: Envelope = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(final_envelope.version, 8);
    }
    #[test]
    fn checksum_valid_keyed_downgrade_and_topology_mutations_are_rejected() {
        let root = Temp::new();
        let store = Store::open_spec(&root.0, "keyed_stages", 32, Some(8)).unwrap();
        admit_keyed(&store, &root.0);
        drop(store);
        let path = root.0.join("keyed/durable-job.json");
        let original = fs::read(&path).unwrap();
        for mutation in 0..4 {
            let mut e: Envelope = serde_json::from_slice(&original).unwrap();
            match mutation {
                0 => e.version = 7,
                1 => e.job.key_groups = Some(16),
                2 => e.job.config.parallelism = 9,
                _ => e.job.placements.push(Placement {
                    task_id: Some(20),
                    role: "compute".into(),
                    worker_id: "http://127.0.0.1:1000".into(),
                    attempt_id: "a32-bad".into(),
                    process_id: 100,
                }),
            }
            e.sha256 = if e.version == 7 {
                digest_v7(&e.job, &e.controls)
            } else {
                digest_v8(&e.job, &e.controls)
            }
            .unwrap();
            fs::write(&path, serde_json::to_vec(&e).unwrap()).unwrap();
            assert!(
                Store::open_spec(&root.0, "keyed_stages", 32, Some(8)).is_err(),
                "mutation {mutation}"
            );
        }
        fs::write(path, original).unwrap();
        assert!(Store::open_profile(&root.0, "change_stages", 30).is_err());
    }
    #[test]
    fn keyed_registry_alone_prevents_group_changes_and_legacy_adoption() {
        let root = Temp::new();
        let store = Store::open_spec(&root.0, "keyed_stages", 32, Some(8)).unwrap();
        SqlJournal::create_session(
            &store,
            "session",
            &Session::default(),
            &SqlSessionLease::unlimited(0),
        )
        .unwrap();
        drop(store);
        let path = root.0.join("sql-registry.json");
        let original = fs::read(&path).unwrap();
        assert!(Store::open_spec(&root.0, "keyed_stages", 32, Some(16)).is_err());
        assert!(Store::open_profile(&root.0, "change_stages", 30).is_err());
        assert_eq!(fs::read(path).unwrap(), original);
    }
    #[test]
    fn rescaled_restore_control_persists_and_rejects_a_different_job_parallelism() {
        let root = Temp::new();
        let store = Store::open_spec(&root.0, "keyed_stages", 32, Some(8)).unwrap();
        admit_keyed(&store, &root.0);
        let location = root.0.join("point.json").to_string_lossy().into_owned();
        fs::write(&location, "{}").unwrap();
        let original = store.get("keyed").unwrap();
        for (id, p) in [("restored", 5), ("wrong", 3)] {
            let mut job = original.clone();
            job.job = id.into();
            job.restore_from = Some(location.clone());
            let operation = ControlOperation {
                revision: 0,
                id: format!("operation-{id}"),
                kind: OperationKind::Restore,
                state: OperationState::Accepted,
                job_id: id.into(),
                created_at: 42,
                started_at: None,
                finished_at: None,
                snapshot_id: None,
                snapshot: None,
                attempt: None,
                restore_from: Some(location.clone()),
                outcome: None,
                job_state: None,
                error: None,
            };
            let entry = Entry::from(&ControlAdmission {
                operation,
                scope: "restore".into(),
                payload: restore_payload(&location, Some(p)),
                origin_instance: "owner".into(),
                keys: vec![],
            });
            assert_eq!(store.publish_job(job, vec![entry]).is_ok(), p == 5);
        }
        assert!(!root.0.join("wrong/durable-job.json").exists());
        drop(store);
        let store = Store::open_spec(&root.0, "keyed_stages", 32, Some(8)).unwrap();
        assert_eq!(store.get("restored").unwrap().config.parallelism, 5);
        assert!(store.get("wrong").is_none());
    }
    fn admit_staged(store: &Store, root: &Path) {
        let sql = "SELECT a.k FROM (VALUES(1)) a(k) FULL JOIN (VALUES(2)) b(k) ON a.k=b.k";
        let mut session = Session::default();
        let Prepared::Plan(plan) = session
            .prepare(FlinkSqlFrontend.parse(sql).unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        store
            .admit(Admission {
                plan: &plan,
                config: &session.config,
                context: &ExecutionContext {
                    job_id: "staged".into(),
                    checkpoint_root: Some(root.to_string_lossy().into()),
                    sql: sql.into(),
                    ..Default::default()
                },
                created_at: 42,
                owner: "owner",
                policy: RestartPolicy {
                    attempts: 1,
                    delay_ms: 10,
                },
            })
            .unwrap();
    }
    #[test]
    fn durable_root_pins_admission_profile_without_upgrading_old_job_or_sql_bytes() {
        for profile in [29, 30] {
            let root = Temp::new();
            let store = Store::open_profile(&root.0, "change_stages", profile).unwrap();
            admit_staged(&store, &root.0);
            SqlJournal::create_session(
                &store,
                "session",
                &Session::default(),
                &SqlSessionLease::unlimited(0),
            )
            .unwrap();
            drop(store);
            let path = root.0.join("staged/durable-job.json");
            let sql_path = root.0.join("sql-registry.json");
            let original = fs::read(&path).unwrap();
            let sql_original = fs::read(&sql_path).unwrap();
            let envelope: Envelope = serde_json::from_slice(&original).unwrap();
            let registry: serde_json::Value = serde_json::from_slice(&sql_original).unwrap();
            assert_eq!(envelope.version, if profile == 30 { 7 } else { 6 });
            assert_eq!(registry["version"], if profile == 30 { 6 } else { 5 });
            let store = Store::open_profile(&root.0, "change_stages", 30).unwrap();
            assert_eq!(store.admission_profile, profile);
            assert_eq!(
                store.get("staged").unwrap().admission_profile,
                (profile == 30).then_some(30)
            );
            drop(store);
            assert_eq!(fs::read(&path).unwrap(), original);
            assert_eq!(fs::read(&sql_path).unwrap(), sql_original);
            if profile == 30 {
                assert!(Store::open_profile(&root.0, "change_stages", 29).is_err());
            }
        }
    }
    #[test]
    fn checksum_valid_profile_downgrade_and_job_registry_disagreement_fail_closed() {
        let root = Temp::new();
        let store = Store::open_profile(&root.0, "change_stages", 30).unwrap();
        admit_staged(&store, &root.0);
        SqlJournal::create_session(
            &store,
            "session",
            &Session::default(),
            &SqlSessionLease::unlimited(0),
        )
        .unwrap();
        drop(store);
        let path = root.0.join("staged/durable-job.json");
        let original = fs::read(&path).unwrap();
        for keep_profile in [false, true] {
            let mut e: Envelope = serde_json::from_slice(&original).unwrap();
            e.version = 6;
            if !keep_profile {
                e.job.admission_profile = None;
            }
            e.sha256 = digest_v6(&e.job, &e.controls).unwrap();
            fs::write(&path, serde_json::to_vec(&e).unwrap()).unwrap();
            assert!(Store::open_profile(&root.0, "change_stages", 30).is_err());
        }
        fs::write(&path, &original).unwrap();
        let sql_path = root.0.join("sql-registry.json");
        let mut registry = crate::sql_wire::Registry::read(&root.0).unwrap();
        registry.admission_profile = None;
        registry.write(&root.0, 100).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&fs::read(sql_path).unwrap()).unwrap()["version"],
            5
        );
        assert!(Store::open_profile(&root.0, "change_stages", 30).is_err());
    }
    #[test]
    fn staged_journal_v6_persists_all_tasks_and_rejects_relabelled_topologies() {
        let root = Temp::new();
        let store = Store::open(&root.0, "change_stages").unwrap();
        let sql = "WITH q AS(SELECT k,SUM(v) AS n FROM (VALUES(1,10),(1,20)) a(k,v) GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN (VALUES(1),(3)) b(k) ON q.k=b.k GROUP BY COALESCE(q.k,b.k)";
        let mut session = Session::default();
        let Prepared::Plan(plan) = session
            .prepare(FlinkSqlFrontend.parse(sql).unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        store
            .admit(Admission {
                plan: &plan,
                config: &session.config,
                context: &ExecutionContext {
                    job_id: "staged".into(),
                    checkpoint_root: Some(root.0.to_string_lossy().into()),
                    sql: sql.into(),
                    ..Default::default()
                },
                created_at: 42,
                owner: "owner",
                policy: RestartPolicy {
                    attempts: 3,
                    delay_ms: 10,
                },
            })
            .unwrap();
        for id in 0..5 {
            store.cache_placement(
                "staged",
                &TaskPlacement {
                    task_id: Some(id),
                    role: if id < 2 {
                        TaskRole::Source
                    } else {
                        TaskRole::Compute
                    },
                    worker_id: format!("http://127.0.0.1:{}", 1000 + id),
                    attempt_id: format!("attempt-{id}"),
                    process_id: id as u32 + 100,
                },
            );
        }
        store.ready("staged").unwrap();
        let job = store.get("staged").unwrap();
        assert_eq!(job.task_count().unwrap(), Some(5));
        assert_eq!(job.recovered().unwrap().placements.len(), 5);
        drop(store);
        let path = root.0.join("staged/durable-job.json");
        let original = fs::read(&path).unwrap();
        let mut envelope: Envelope = serde_json::from_slice(&original).unwrap();
        assert_eq!(envelope.version, 6);
        drop(Store::open(&root.0, "change_stages").unwrap());
        for kind in 0..4 {
            let mut changed: Envelope = serde_json::from_slice(&original).unwrap();
            match kind {
                0 => {
                    changed.version = 5;
                    changed.sha256 = digest_v5(&changed.job, &changed.controls).unwrap();
                }
                1 => changed.job.placements[4].role = "source".into(),
                2 => changed.job.placements[4].task_id = Some(1),
                _ => changed.job.placements[4].task_id = None,
            }
            if kind != 0 {
                changed.sha256 = digest_v6(&changed.job, &changed.controls).unwrap();
            }
            fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
            assert!(
                Store::open(&root.0, "change_stages").is_err(),
                "mutation {kind}"
            );
        }
        fs::write(&path, original).unwrap();
        assert!(Store::open(&root.0, "source_compute").is_err());
        let store = Store::open(&root.0, "change_stages").unwrap();
        let restarted = store
            .adopt("staged", "replacement", None, true)
            .unwrap()
            .unwrap();
        assert_eq!(restarted.previous_placements.len(), 5);
        envelope.job = store.get("staged").unwrap();
        assert_eq!(
            envelope.job.restarts().unwrap()[0]
                .previous_placements
                .len(),
            5
        );
    }
    #[test]
    fn staged_sql_registry_v5_fences_legacy_even_before_job_publication() {
        let root = Temp::new();
        let store = Store::open(&root.0, "change_stages").unwrap();
        SqlJournal::create_session(
            &store,
            "session",
            &Session::default(),
            &SqlSessionLease::unlimited(0),
        )
        .unwrap();
        drop(store);
        let path = root.0.join("sql-registry.json");
        let original = fs::read(&path).unwrap();
        let mut envelope: serde_json::Value = serde_json::from_slice(&original).unwrap();
        assert_eq!(envelope["version"], 5);
        assert_eq!(envelope["registry"]["execution_layout"], "change_stages");
        assert!(Store::open(&root.0, "single_task").is_err());
        let registry: crate::sql_wire::Registry =
            serde_json::from_value(envelope["registry"].clone()).unwrap();
        envelope["version"] = 4.into();
        envelope["sha256"] = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(4u32, "sql_change_task", &registry)).unwrap())
        )
        .into();
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(Store::open(&root.0, "change_stages").is_err());
        fs::write(&path, original).unwrap();
        assert!(Store::open(&root.0, "change_stages").is_ok());
    }
    #[test]
    fn change_sql_journal_is_v4_and_rejects_checksum_valid_legacy_versions() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        let mut session = Session::default();
        let sql = "SELECT a.k,b.k FROM (VALUES(1)) a(k) FULL JOIN (VALUES(2)) b(k) ON a.k=b.k";
        let Prepared::Plan(plan) = session
            .prepare(FlinkSqlFrontend.parse(sql).unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        store
            .admit(Admission {
                plan: &plan,
                config: &session.config,
                context: &ExecutionContext {
                    job_id: "job-test".into(),
                    checkpoint_root: Some(root.0.to_string_lossy().into_owned()),
                    sql: sql.into(),
                    ..Default::default()
                },
                created_at: 42,
                owner: "owner",
                policy: RestartPolicy::default(),
            })
            .unwrap();
        drop(store);
        let location = root.0.join("job-test/durable-job.json");
        let original = fs::read(&location).unwrap();
        let mut envelope: Envelope = serde_json::from_slice(&original).unwrap();
        assert_eq!(envelope.version, 4);
        drop(Store::open(&root.0, "single_task").unwrap());
        for version in [2, 3] {
            envelope.version = version;
            envelope.sha256 = if version == 2 {
                digest_v2(&envelope.job, &envelope.controls)
            } else {
                digest_v3(&envelope.job, &envelope.controls)
            }
            .unwrap();
            fs::write(&location, serde_json::to_vec(&envelope).unwrap()).unwrap();
            assert!(
                Store::open(&root.0, "single_task")
                    .err()
                    .unwrap()
                    .message
                    .contains("version disagrees")
            );
        }
        fs::write(location, original).unwrap();
        drop(Store::open(&root.0, "single_task").unwrap());
    }
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "lume-durable-store-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn admit(store: &Store, root: &Path) {
        let mut s = Session::default();
        let Prepared::Plan(plan) = s
            .prepare(FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        store
            .admit(Admission {
                plan: &plan,
                config: &s.config,
                context: &ExecutionContext {
                    job_id: "job-test".into(),
                    checkpoint_root: Some(root.to_string_lossy().into_owned()),
                    ..Default::default()
                },
                created_at: 42,
                owner: "old-owner",
                policy: RestartPolicy {
                    attempts: 1,
                    delay_ms: 50,
                },
            })
            .unwrap();
    }
    fn control(kind: OperationKind) -> ControlAdmission {
        ControlAdmission {
            operation: ControlOperation {
                revision: 0,
                id: "operation-test".into(),
                kind,
                state: OperationState::Accepted,
                job_id: "job-test".into(),
                created_at: 42,
                started_at: None,
                finished_at: None,
                snapshot_id: None,
                snapshot: None,
                attempt: None,
                restore_from: None,
                outcome: None,
                job_state: None,
                error: None,
            },
            scope: "job:job-test".into(),
            payload: format!("{kind:?}"),
            origin_instance: "original-instance".into(),
            keys: vec![ControlKey {
                key: "original-key".into(),
                instance_id: "original-instance".into(),
            }],
        }
    }
    fn placement_facts(ps: &[TaskPlacement]) -> Vec<(Option<usize>, String, String, String, u32)> {
        ps.iter()
            .map(|p| {
                (
                    p.task_id,
                    p.role.as_str().into(),
                    p.worker_id.clone(),
                    p.attempt_id.clone(),
                    p.process_id,
                )
            })
            .collect()
    }
    fn admit_multi(store: &Store, root: &Path) {
        let mut session = Session::default();
        let Prepared::Plan(plan) = session
            .prepare(
                FlinkSqlFrontend
                    .parse("SELECT 1 AS n UNION ALL SELECT 2 AS n")
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("expected plan")
        };
        store
            .admit(Admission {
                plan: &plan,
                config: &session.config,
                context: &ExecutionContext {
                    job_id: "job-test".into(),
                    checkpoint_root: Some(root.to_string_lossy().into_owned()),
                    ..Default::default()
                },
                created_at: 42,
                owner: "old-owner",
                policy: RestartPolicy {
                    attempts: 1,
                    delay_ms: 50,
                },
            })
            .unwrap();
        for id in 0..3 {
            store.cache_placement(
                "job-test",
                &TaskPlacement {
                    task_id: Some(id),
                    role: if id < 2 {
                        TaskRole::Source
                    } else {
                        TaskRole::Compute
                    },
                    worker_id: format!("worker-{id}"),
                    attempt_id: format!("attempt-{id}"),
                    process_id: id as u32 + 1,
                },
            );
        }
        store.ready("job-test").unwrap();
    }
    #[test]
    fn v3_multi_task_journal_preserves_graph_and_restart_placements() {
        let root = Temp::new();
        let store = Store::open(&root.0, "source_compute").unwrap();
        admit_multi(&store, &root.0);
        drop(store);
        let store = Store::open(&root.0, "source_compute").unwrap();
        let old = store.get("job-test").unwrap().recovered().unwrap();
        assert_eq!(
            old.placements.iter().map(|p| p.task_id).collect::<Vec<_>>(),
            vec![Some(0), Some(1), Some(2)]
        );
        let restart = store
            .adopt("job-test", "next-owner", None, true)
            .unwrap()
            .unwrap();
        assert_eq!(
            placement_facts(&restart.previous_placements),
            placement_facts(&old.placements)
        );
        drop(store);
        let store = Store::open(&root.0, "source_compute").unwrap();
        let job = store.get("job-test").unwrap().recovered().unwrap();
        assert!(job.placements.is_empty());
        assert_eq!(
            placement_facts(&job.restarts[0].previous_placements),
            placement_facts(&old.placements)
        );
        let envelope: Envelope =
            serde_json::from_slice(&fs::read(root.0.join("job-test/durable-job.json")).unwrap())
                .unwrap();
        assert_eq!(envelope.version, 3);
    }
    #[test]
    fn multi_task_terminal_reconciliation_keeps_the_legacy_compute_placement() {
        let root = Temp::new();
        let store = Store::open(&root.0, "source_compute").unwrap();
        admit_multi(&store, &root.0);
        let location = root.0.join("job-test/checkpoint-00000000000000000001.json");
        let point: protocol::Point = serde_json::from_value(serde_json::json!({
            "id":1,"location":location.to_string_lossy(),"kind":"stop","source_offset":0,
            "source_partitions":[],"bytes":0,"metadata_bytes":0,"state_bytes":0,
            "sink_bytes":0,"created_at":42,"is_latest":true
        }))
        .unwrap();
        store.point("job-test", &point.decode().unwrap()).unwrap();
        store.clear_placements("job-test").unwrap();
        store.cache_placement(
            "job-test",
            &TaskPlacement {
                task_id: None,
                role: TaskRole::Compute,
                worker_id: "commit-worker".into(),
                attempt_id: "commit-attempt".into(),
                process_id: 42,
            },
        );
        store.ready("job-test").unwrap();
        drop(store);
        let store = Store::open(&root.0, "source_compute").unwrap();
        let job = store.get("job-test").unwrap().recovered().unwrap();
        assert_eq!(job.placements.len(), 1);
        assert_eq!(job.placements[0].task_id, None);
        assert_eq!(job.placements[0].role, TaskRole::Compute);
        assert_eq!(job.placements[0].attempt_id, "commit-attempt");
    }
    #[test]
    fn multi_task_journal_rejects_rehashed_downgrade_and_invalid_graph_facts() {
        let root = Temp::new();
        let store = Store::open(&root.0, "source_compute").unwrap();
        admit_multi(&store, &root.0);
        drop(store);
        let path = root.0.join("job-test/durable-job.json");
        let original = fs::read(&path).unwrap();
        for case in 0..7 {
            let mut envelope: Envelope = serde_json::from_slice(&original).unwrap();
            match case {
                0 => envelope.version = 2,
                1 => envelope.job.placements[0].task_id = None,
                2 => envelope.job.placements[1].task_id = Some(0),
                3 => envelope.job.placements[0].role = "compute".into(),
                4 => envelope.job.placements[0].task_id = Some(3),
                5 => envelope.job.placements[1].attempt_id = "attempt-0".into(),
                6 => envelope
                    .job
                    .placements
                    .push(envelope.job.placements[0].clone()),
                _ => unreachable!(),
            }
            envelope.sha256 = if envelope.version == 3 {
                digest_v3(&envelope.job, &envelope.controls)
            } else {
                digest_v2(&envelope.job, &envelope.controls)
            }
            .unwrap();
            fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
            assert!(
                Store::open(&root.0, "source_compute").is_err(),
                "case {case}"
            );
        }
        fs::write(&path, original).unwrap();
        assert!(Store::open(&root.0, "source_compute").is_ok());
    }
    #[test]
    fn v1_journal_migrates_without_inventing_control_history() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        admit(&store, &root.0);
        let job = store.get("job-test").unwrap();
        let bytes = serde_json::to_vec(&EnvelopeV1 {
            version: 1,
            sha256: digest(&job).unwrap(),
            job,
        })
        .unwrap();
        drop(store);
        let path = root.0.join("job-test/durable-job.json");
        fs::write(&path, bytes).unwrap();
        let store = Store::open(&root.0, "single_task").unwrap();
        assert!(ControlJournal::recover(&store).unwrap().is_empty());
        let a = control(OperationKind::Cancel);
        ControlJournal::admit(&store, &a).unwrap();
        assert!(store.get("job-test").unwrap().cancelled);
        drop(store);
        let envelope: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(envelope["version"], 2);
        let store = Store::open(&root.0, "single_task").unwrap();
        let controls = ControlJournal::recover(&store).unwrap();
        assert_eq!(controls.len(), 1);
        assert_eq!(controls[0].keys[0].instance_id, "original-instance");
    }
    #[test]
    fn failed_control_publication_keeps_intent_and_identity_atomic_and_fences_writes() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        admit(&store, &root.0);
        let path = root.0.join("job-test/durable-job.json");
        let original = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(ControlJournal::admit(&store, &control(OperationKind::Cancel)).is_err());
        assert!(!store.get("job-test").unwrap().cancelled);
        assert!(ControlJournal::recover(&store).unwrap().is_empty());
        fs::remove_dir(&path).unwrap();
        fs::write(&path, original).unwrap();
        assert!(
            ControlJournal::admit(&store, &control(OperationKind::Stop))
                .unwrap_err()
                .message
                .contains("fenced")
        );
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        assert!(!store.get("job-test").unwrap().cancelled);
        assert!(ControlJournal::recover(&store).unwrap().is_empty());
    }
    #[test]
    fn aliases_keep_their_admission_instance_and_terminal_revisions_are_immutable() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        admit(&store, &root.0);
        let mut a = control(OperationKind::Savepoint);
        ControlJournal::admit(&store, &a).unwrap();
        let alias = ControlKey {
            key: "later-alias".into(),
            instance_id: "second-instance".into(),
        };
        store.alias(&a.operation.id, &alias).unwrap();
        assert!(
            store
                .alias(
                    &a.operation.id,
                    &ControlKey {
                        instance_id: "third-instance".into(),
                        ..alias
                    }
                )
                .is_err()
        );
        a.operation.state = OperationState::RecoveryRequired;
        a.operation.revision = 1;
        a.operation.finished_at = Some(50);
        a.operation.outcome = Some(ControlOutcome::RecoveryRequired);
        a.operation.job_state = Some(JobState::Running);
        a.operation.error = Some(Error::validation("unproven association").at(Span {
            offset: 5,
            line: 2,
            column: 3,
        }));
        store.save(&a.operation).unwrap();
        store.save(&a.operation).unwrap();
        let mut invalid = a.operation.clone();
        invalid.revision += 1;
        assert!(store.save(&invalid).is_err());
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        let saved = store.operation(&a.operation.id).unwrap();
        assert_eq!(saved.revision, 1);
        assert_eq!(saved.started_at, None);
        assert_eq!(saved.error.unwrap().span.unwrap().offset, 5);
        let aliases = ControlJournal::recover(&store).unwrap().remove(0).keys;
        assert_eq!(aliases[1].instance_id, "second-instance");
    }
    #[test]
    fn restore_job_and_operation_are_published_together_and_reject_conflicting_paths() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        let mut session = Session::default();
        let Prepared::Plan(plan) = session
            .prepare(FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        let context = ExecutionContext {
            job_id: "job-test".into(),
            checkpoint_root: Some(root.0.to_string_lossy().into_owned()),
            restore_from: Some("/original/checkpoint.json".into()),
            ..Default::default()
        };
        let mut a = control(OperationKind::Restore);
        a.scope = "restore".into();
        a.payload = "/wrong/checkpoint.json".into();
        a.operation.restore_from = Some(a.payload.clone());
        let admission = || Admission {
            plan: &plan,
            config: &session.config,
            context: &context,
            created_at: 42,
            owner: "owner",
            policy: RestartPolicy::default(),
        };
        assert!(store.admit_controlled(admission(), Some(&a)).is_err());
        assert!(store.list().is_empty() && ControlJournal::recover(&store).unwrap().is_empty());
        a.payload = context.restore_from.clone().unwrap();
        a.operation.restore_from = Some(a.payload.clone());
        store.admit_controlled(admission(), Some(&a)).unwrap();
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        assert_eq!(store.list().len(), 1);
        assert_eq!(
            store.operation(&a.operation.id).unwrap().restore_from,
            context.restore_from
        );
    }
    fn sql_transaction(root: &Path) -> SqlTransaction {
        let mut session = Session::default();
        let Prepared::Plan(plan) = session
            .prepare(FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        SqlTransaction {
            record: SqlRecord {
                session_id: "session-test".into(),
                sql: "SELECT 1".into(),
                key: Some("query-key".into()),
                origin_instance: "owner".into(),
                submission: Submission {
                    id: "sql-operation".into(),
                    job_ids: vec!["sql-job".into()],
                    results: vec![],
                    error: None,
                },
            },
            session: session.clone(),
            lease: SqlSessionLease::unlimited(0),
            executions: vec![SqlExecution {
                plan,
                config: session.config,
                context: ExecutionContext {
                    job_id: "sql-job".into(),
                    checkpoint_root: Some(root.to_string_lossy().into_owned()),
                    sql: "SELECT 1".into(),
                    ..Default::default()
                },
                created_at: 42,
                policy: RestartPolicy::default(),
            }],
        }
    }
    #[test]
    fn sql_session_results_and_key_survive_reopen_without_reparsing() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        store
            .create_session(
                "session-test",
                &Session::default(),
                &SqlSessionLease::unlimited(0),
            )
            .unwrap();
        let mut t = sql_transaction(&root.0);
        for statement in FlinkSqlFrontend.parse("SET 'table.local-time-zone'='Asia/Shanghai'; CREATE TABLE input(v BIGINT, plus AS v+1) WITH ('connector'='filesystem','format'='json','path'='relative-input')").unwrap() {t.session.prepare(statement).unwrap();}
        t.record.submission.results = vec![StatementResult::Data {
            schema: vec![Field {
                name: "value".into(),
                data_type: LogicalType::Float64,
                nullable: false,
                computed: None,
            }],
            rows: vec![vec![Value::Float(f64::NAN)], vec![Value::Float(-0.0)]],
        }];
        t.record.submission.error = Some(Error::validation("late statement failed").at(Span {
            offset: 11,
            line: 2,
            column: 4,
        }));
        let canonical = SqlJournal::commit(&store, &t).unwrap();
        assert!(
            Path::new(&canonical.catalog.table("input").unwrap().options["path"]).is_absolute()
        );
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        let saved = SqlJournal::recover(&store).unwrap();
        assert_eq!(saved.sessions[0].1.config.timezone, "Asia/Shanghai");
        assert!(
            saved.sessions[0].1.catalog.table("input").unwrap().schema[1]
                .computed
                .is_some()
        );
        assert_eq!(saved.records[0].key.as_deref(), Some("query-key"));
        assert_eq!(
            saved.records[0]
                .submission
                .error
                .as_ref()
                .unwrap()
                .span
                .as_ref()
                .unwrap()
                .offset,
            11
        );
        let StatementResult::Data { rows, .. } = &saved.records[0].submission.results[0] else {
            panic!("rows")
        };
        assert!(matches!(rows[0][0],Value::Float(v) if v.is_nan()));
        assert!(matches!(rows[1][0],Value::Float(v) if v.to_bits()==(-0.0f64).to_bits()));
        assert!(SqlJournal::commit(&store, &t).is_err());
    }
    #[test]
    fn pending_sql_publication_is_completed_but_missing_published_job_fails_closed() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        store
            .create_session(
                "session-test",
                &Session::default(),
                &SqlSessionLease::unlimited(0),
            )
            .unwrap();
        let t = sql_transaction(&root.0);
        // Exact durable boundary before any per-job publication or deployment.
        let mut registry = store.state.lock().unwrap().sql.clone();
        registry
            .entries
            .push(crate::sql_wire::Entry::encode(&t).unwrap());
        registry.write(&root.0, 1000).unwrap();
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        assert_eq!(store.list().len(), 1);
        assert!(store.get("sql-job").unwrap().intents.is_empty());
        assert!(store.state.lock().unwrap().sql.entries[0].published);
        drop(store);
        fs::remove_file(root.0.join("sql-job/durable-job.json")).unwrap();
        assert!(
            matches!(Store::open(&root.0,"single_task"),Err(e) if e.message.contains("lost its durable job"))
        );
    }
    #[test]
    fn sql_frozen_sink_path_is_not_recanonicalized_after_output_directory_appears() {
        let root = Temp::new();
        fs::create_dir(root.0.join("intermediate")).unwrap();
        let store = Store::open(&root.0, "single_task").unwrap();
        store
            .create_session(
                "session-test",
                &Session::default(),
                &SqlSessionLease::unlimited(0),
            )
            .unwrap();
        let mut t = sql_transaction(&root.0);
        let path = root.0.join("intermediate/../output");
        for statement in FlinkSqlFrontend.parse(&format!("CREATE TABLE output(v INT) WITH ('connector'='filesystem','format'='json','path'='{}')",path.display())).unwrap() {t.session.prepare(statement).unwrap();}
        t.executions[0].plan.sink = t.session.catalog.table("output").cloned();
        SqlJournal::commit(&store, &t).unwrap();
        let original = serde_json::to_vec(&store.get("sql-job").unwrap().plan).unwrap();
        drop(store);
        fs::create_dir(root.0.join("output")).unwrap();
        let store = Store::open(&root.0, "single_task").unwrap();
        assert_eq!(
            original,
            serde_json::to_vec(&store.get("sql-job").unwrap().plan).unwrap()
        );
    }
    #[test]
    fn failed_sql_publication_fences_without_exposing_session_or_job_mutations() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        store
            .create_session(
                "session-test",
                &Session::default(),
                &SqlSessionLease::unlimited(0),
            )
            .unwrap();
        let path = root.0.join("sql-registry.json");
        let original = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(SqlJournal::commit(&store, &sql_transaction(&root.0)).is_err());
        assert!(store.list().is_empty());
        assert!(SqlJournal::recover(&store).is_err());
        fs::remove_dir(&path).unwrap();
        fs::write(path, original).unwrap();
        assert!(
            store
                .create_session(
                    "another-session",
                    &Session::default(),
                    &SqlSessionLease::unlimited(0)
                )
                .is_err()
        );
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        assert!(SqlJournal::recover(&store).unwrap().records.is_empty());
    }
    #[test]
    fn worker_retry_consumption_survives_reopen_and_prevents_a_second_coordinator_retry() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        admit(&store, &root.0);
        store
            .scheduled(
                "job-test",
                &RestartAttempt {
                    number: 1,
                    phase: "waiting",
                    scheduled_at: 10,
                    started_at: None,
                    ready_at: None,
                    restore_from: None,
                    failure: Error::new(ErrorCode::Io, "Worker lost"),
                    previous_placements: vec![],
                },
            )
            .unwrap();
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        let saved = store.get("job-test").unwrap();
        assert_eq!(saved.policy().attempts, 1);
        assert_eq!(saved.restarts().unwrap().len(), 1);
        assert!(
            matches!(store.adopt("job-test","new-owner",None,true),Err(e) if e.code==ErrorCode::ResourceExhausted)
        );
        assert_eq!(store.get("job-test").unwrap().owner, "old-owner");
        store.adopt("job-test", "new-owner", None, false).unwrap();
        assert_eq!(store.get("job-test").unwrap().recoveries, 1);
    }
    #[test]
    fn durable_controls_and_terminal_history_are_bound_to_the_owned_layout_and_directory() {
        let root = Temp::new();
        let store = Store::open(&root.0, "source_compute").unwrap();
        admit(&store, &root.0);
        assert!(Store::open(&root.0, "source_compute").is_err());
        store
            .update("job-test", |job| {
                job.stop = Some(
                    (&SnapshotCommand {
                        kind: SnapshotKind::Stop,
                        correlation_id: Some("operation-old".into()),
                    })
                        .into(),
                );
                job.cancelled = true;
                job.outcome = Some(Err((&Error::new(ErrorCode::Cancelled, "cancelled")).into()));
                job.finished_at = Some(77);
                Ok(())
            })
            .unwrap();
        drop(store);
        assert!(
            matches!(Store::open(&root.0,"single_task"),Err(e) if e.code==ErrorCode::Validation)
        );
        let store = Store::open(&root.0, "source_compute").unwrap();
        let job = store.get("job-test").unwrap();
        let recovered = job.recovered().unwrap();
        assert_eq!(recovered.created_at, 42);
        assert_eq!(recovered.finished_at, Some(77));
        assert!(job.cancelled && job.stop.is_some());
        assert!(recovered.outcome.unwrap().is_err());
    }
    #[test]
    fn corrupt_journal_and_failed_publication_cannot_reset_durable_controls() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        admit(&store, &root.0);
        let path = root.0.join("job-test/durable-job.json");
        let original = fs::read(&path).unwrap();
        drop(store);
        let mut envelope: serde_json::Value = serde_json::from_slice(&original).unwrap();
        envelope["job"]["restart_attempts"] = 100.into();
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(
            matches!(Store::open(&root.0,"single_task"),Err(e) if e.code==ErrorCode::Validation)
        );
        fs::write(&path, original).unwrap();
        let store = Store::open(&root.0, "single_task").unwrap();
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(
            store
                .update("job-test", |job| {
                    job.cancelled = true;
                    Ok(())
                })
                .is_err()
        );
        fs::remove_dir(&path).unwrap();
        assert!(
            store
                .update("job-test", |_| Ok(()))
                .unwrap_err()
                .message
                .contains("fenced")
        );
        assert!(!store.get("job-test").unwrap().cancelled);
    }
    #[test]
    fn closed_sql_catalogs_stay_removed_while_jobs_receipts_and_keys_survive_reopen() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        let lease = SqlSessionLease::unlimited(0);
        store
            .create_session("session-test", &Session::default(), &lease)
            .unwrap();
        let t = sql_transaction(&root.0);
        SqlJournal::commit(&store, &t).unwrap();
        let closed = ClosedSqlSession {
            id: "session-test".into(),
            lease,
            closed_at: 42,
            reason: SqlSessionCloseReason::Manual,
        };
        store
            .close_sessions(&SqlSessionClosure {
                close: vec![closed.clone()],
                forget: vec![],
            })
            .unwrap();
        assert!(
            store
                .create_session(
                    "session-test",
                    &Session::default(),
                    &SqlSessionLease::unlimited(42)
                )
                .is_err()
        );
        assert!(SqlJournal::commit(&store, &t).is_err());
        assert!(
            store
                .close_sessions(&SqlSessionClosure {
                    close: vec![],
                    forget: vec!["session-test".into()]
                })
                .is_err()
        );
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        let saved = SqlJournal::recover(&store).unwrap();
        assert!(saved.sessions.is_empty());
        assert_eq!(saved.closed_sessions, vec![closed]);
        assert_eq!(saved.records.len(), 1);
        assert_eq!(saved.records[0].key.as_deref(), Some("query-key"));
        assert_eq!(saved.records[0].submission.job_ids, vec!["sql-job"]);
        assert_eq!(store.list().len(), 1);
    }
    #[test]
    fn sql_close_and_transaction_cannot_rewrite_an_admitted_lease() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        let lease = SqlSessionLease::unlimited(0);
        store
            .create_session("session-test", &Session::default(), &lease)
            .unwrap();
        let mut t = sql_transaction(&root.0);
        t.lease.idle_timeout_ms = Some(100);
        assert!(SqlJournal::commit(&store, &t).is_err());
        let bad = ClosedSqlSession {
            id: "session-test".into(),
            lease: SqlSessionLease::unlimited(1),
            closed_at: 42,
            reason: SqlSessionCloseReason::Manual,
        };
        assert!(
            store
                .close_sessions(&SqlSessionClosure {
                    close: vec![bad],
                    forget: vec![]
                })
                .is_err()
        );
        assert_eq!(SqlJournal::recover(&store).unwrap().sessions[0].2, lease);
        assert!(store.list().is_empty());
    }
    #[test]
    fn failed_sql_close_publication_fences_and_does_not_publish_memory_or_forget_a_catalog() {
        let root = Temp::new();
        let store = Store::open(&root.0, "single_task").unwrap();
        let lease = SqlSessionLease::unlimited(0);
        store
            .create_session("session-test", &Session::default(), &lease)
            .unwrap();
        let file = root.0.join("sql-registry.json");
        let before = fs::read(&file).unwrap();
        fs::remove_file(&file).unwrap();
        fs::create_dir(&file).unwrap();
        let closed = ClosedSqlSession {
            id: "session-test".into(),
            lease,
            closed_at: 42,
            reason: SqlSessionCloseReason::Manual,
        };
        assert!(
            store
                .close_sessions(&SqlSessionClosure {
                    close: vec![closed],
                    forget: vec![]
                })
                .is_err()
        );
        assert!(SqlJournal::recover(&store).is_err());
        assert!(
            store
                .state
                .lock()
                .unwrap()
                .sql
                .sessions
                .contains_key("session-test")
        );
        fs::remove_dir(&file).unwrap();
        fs::write(&file, before).unwrap();
        drop(store);
        let store = Store::open(&root.0, "single_task").unwrap();
        assert_eq!(SqlJournal::recover(&store).unwrap().sessions.len(), 1);
    }
}
