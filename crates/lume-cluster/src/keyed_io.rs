//! Worker32 peer I/O and stable role/group writer leases.
use crate::{
    channel::{self, Binding, Pull},
    client::Http,
    keyed_control::Control,
    keyed_wire::Deployment,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    keyed_sql_checkpoint::{Decision, Role, Round},
    keyed_sql_commit,
};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
pub(crate) fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
pub(crate) fn check(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "keyed task cancelled"))
    } else {
        Ok(())
    }
}
pub(crate) fn mark(r: &Round) -> Result<InputBarrier> {
    let c = r.command()?;
    Ok(InputBarrier {
        epoch: r.epoch,
        purpose: match c.kind {
            SnapshotKind::Checkpoint => BarrierPurpose::Checkpoint,
            SnapshotKind::Savepoint => BarrierPurpose::Savepoint,
            SnapshotKind::Stop => BarrierPurpose::Stop,
            SnapshotKind::Final => return Err(error("Final is not a data Barrier")),
        },
        correlation_id: c.correlation_id,
    })
}
pub(crate) struct RunControl {
    outer: Arc<dyn ExecutionControl>,
    stopped: AtomicBool,
}
impl RunControl {
    pub fn new(outer: Arc<dyn ExecutionControl>) -> Self {
        Self {
            outer,
            stopped: AtomicBool::new(false),
        }
    }
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }
}
impl ExecutionControl for RunControl {
    fn cancelled(&self) -> bool {
        self.stopped.load(Ordering::Acquire) || self.outer.cancelled()
    }
}
#[derive(Clone)]
pub(crate) struct Peer {
    pub http: Http,
    pub d: Deployment,
    pub emit: Arc<ChangeReporter>,
    pub metrics: Arc<MetricsReporter>,
}
type ChangeReporter = dyn Fn(&Change) -> Result<()> + Send + Sync;
type MetricsReporter = dyn Fn(&Metrics) -> Result<()> + Send + Sync;
impl Peer {
    pub fn pull(
        &self,
        producer: usize,
        binding: &Binding,
        ack: u64,
        c: &dyn ExecutionControl,
    ) -> Result<Vec<u8>> {
        check(c)?;
        let p = Pull {
            binding: binding.clone(),
            ack,
            credit_bytes: channel::CAPACITY,
        };
        match self.http.bytes(self.d.url(producer, "pull")?, Some(&p)) {
            Err(e) if e.code == ErrorCode::NotFound => Ok(vec![]),
            v => v,
        }
    }
    pub fn flush(
        &self,
        producer: usize,
        binding: &Binding,
        ack: u64,
        c: &dyn ExecutionControl,
    ) -> Result<()> {
        self.pull(producer, binding, ack, c).map(|_| ())
    }
}
pub(crate) fn work(d: &Deployment) -> Result<PathBuf> {
    let id = &d.placement.participants[d.task_id].attempt_id;
    let root = Path::new(&d.directory)
        .join("keyed-worker-tasks")
        .join(role_name(&d.role()?))
        .join(id);
    fs::create_dir_all(&root).map_err(error)?;
    Ok(root)
}
fn role_name(r: &Role) -> String {
    match r {
        Role::Source { port } => format!("source-{port}"),
        Role::Stage { stage } => format!("stage-{stage}"),
        Role::Owner { stage, owner } => format!("owner-{stage}-{owner}"),
    }
}
pub(crate) fn leases(d: &Deployment, c: &dyn ExecutionControl) -> Result<Vec<File>> {
    let root = Path::new(&d.directory).join("keyed-worker-leases");
    fs::create_dir_all(&root).map_err(error)?;
    let mut names = vec![role_name(&d.role()?)];
    if let Role::Owner { stage, owner } = d.role()? {
        let range = d
            .spec
            .stage_plan(stage, d.placement.parallelism)?
            .spec()
            .layout
            .range(owner)?;
        for group in range.first..=range.last {
            names.push(format!("group-{stage}-{group}"));
        }
    }
    let mut result = vec![];
    for name in names {
        check(c)?;
        let f = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(format!("{name}.lock")))
            .map_err(error)?;
        f.try_lock().map_err(|e| {
            Error::new(
                ErrorCode::Conflict,
                format!("previous keyed writer has not retired: {e}"),
            )
        })?;
        result.push(f);
    }
    Ok(result)
}
pub(crate) fn validate(d: &Deployment, c: &dyn ExecutionControl) -> Result<Option<Decision>> {
    check(c)?;
    d.validate_shape()?;
    let root = fs::canonicalize(&d.directory).map_err(error)?;
    if root != Path::new(&d.directory) {
        return Err(error("keyed directory must be canonical"));
    }
    for p in &d.placement.participants {
        if !p.attempt_id.starts_with("a32-") || p.attempt_id.contains(['/', '\\']) {
            return Err(error("keyed tasks require admission tickets"));
        }
    }
    let saved = d
        .restore_from
        .as_deref()
        .map(|p| keyed_sql_commit::read_metadata(p, c))
        .transpose()?;
    if let Some(s) = &saved {
        s.validate_runtime_version()?;
    }
    if let Some(s) = &saved
        && (s.spec.fingerprint()? != d.spec.fingerprint()?
            || fs::canonicalize(d.restore_from.as_ref().unwrap())
                .map_err(error)?
                .parent()
                != Some(root.as_path()))
    {
        return Err(error("keyed restore changed lineage/specification"));
    }
    if let Some(point) = &saved {
        let relation = point.relation()?;
        let mut refs = vec![];
        match d.role()? {
            Role::Source { .. } => {}
            Role::Stage { stage } => refs.push(&relation.stages[stage].ledger),
            Role::Owner { stage, owner } => {
                let plan = d.spec.stage_plan(stage, d.placement.parallelism)?;
                for group in &relation.stages[stage].groups {
                    if plan.spec().layout.owner(group.key_group)? != owner {
                        continue;
                    }
                    refs.push(&group.state.ledger);
                    for op in group.state.operators.values() {
                        refs.push(match op {
                            lume_engine::change_graph::OperatorSnapshot::Join(s) => &s.state,
                            lume_engine::change_graph::OperatorSnapshot::Aggregate(s) => &s.state,
                        });
                    }
                }
            }
        }
        for s in refs {
            s.verify_file(&root, c)?;
        }
    }
    Ok(saved)
}
pub(crate) fn wait(c: &dyn ExecutionControl) -> Result<()> {
    channel::wait_delay(Duration::from_millis(5), c)
}
pub(crate) fn empty(stopped: bool) -> ExecutionResult {
    ExecutionResult {
        stopped,
        schema: vec![],
        rows: vec![],
        metrics: Metrics::default(),
        output_files: vec![],
        preview_truncated: false,
    }
}
pub(crate) fn prepare(
    d: &Deployment,
    commands: &Control,
    r: &Round,
    state: lume_engine::keyed_sql_checkpoint::State,
) -> Result<()> {
    if !d.placement.matches(r) {
        return Err(error("preparation uses another keyed placement"));
    }
    commands.prepared(r, state)
}
