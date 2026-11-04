//! Durable facts for a blocking graph. Scheduling rules live in lume-core;
//! this adapter owns checksummed, bounded, fsynced storage and writer exclusion.
use crate::{
    client::normalize,
    journal::{self, io, regular, valid_id},
    parallel_wire::Fanout,
    protocol::{self, v5, v8},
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
    pub stage: v5::Stage,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Graph {
    pub revision: u64,
    pub job: String,
    pub root: String,
    pub plan: lume_engine::plan_wire::Plan,
    pub config: v1::SessionConfig,
    pub state: StateConfigWire,
    pub sql: String,
    pub restore_from: Option<String>,
    pub retention: usize,
    pub created_at: u64,
    pub finished_at: Option<u64>,
    pub owner: String,
    pub recoveries: u32,
    pub phase: String,
    pub generation: u32,
    pub retries: u16,
    pub retry_limit: u16,
    pub producer: Option<String>,
    pub intents: Vec<Intent>,
    pub cancelled: bool,
    pub outcome: Option<std::result::Result<protocol::Output, protocol::Failure>>,
}
impl Graph {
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
        let mut config: SessionConfig = self.config.clone().into();
        config.state = self.state.decode()?;
        Ok(config)
    }
    pub fn schedule(&self) -> Result<BatchSchedule> {
        let phase = match self.phase.as_str() {
            "pending" => BatchPhase::Pending,
            "producing" => BatchPhase::Producing,
            "sealed" => BatchPhase::Sealed,
            "consuming" => BatchPhase::Consuming,
            "completed" => BatchPhase::Completed,
            "failed" => BatchPhase::Failed,
            _ => return Err(Error::validation("unknown durable batch phase")),
        };
        BatchSchedule::recover(
            &self.plan.clone().decode()?,
            phase,
            self.generation,
            self.retries,
            self.retry_limit,
        )
    }
    pub fn scheduled(&mut self, schedule: &BatchSchedule, producer: Option<&str>) {
        self.phase = format!("{:?}", schedule.phase).to_lowercase();
        self.generation = schedule.generation;
        self.retries = schedule.retries;
        self.producer = producer.map(str::to_owned);
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    graph: Graph,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EnvelopeV2 {
    version: u32,
    sha256: String,
    graph: Graph,
    hash: Option<v8::Hash>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EnvelopeV3 {
    version: u32,
    sha256: String,
    graph: Graph,
    hash: Option<v8::Hash>,
    fanout: Option<Fanout>,
}
struct State {
    fanouts: BTreeMap<String, Option<Fanout>>,
    hashes: BTreeMap<String, Option<v8::Hash>>,
    graphs: BTreeMap<String, Graph>,
    failed: bool,
    sequence: u64,
}
pub(crate) struct BatchStore {
    root: PathBuf,
    _lease: File,
    state: Mutex<State>,
}
fn digest(graph: &Graph) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(graph).map_err(io)?)
    ))
}
fn digest_v2(graph: &Graph, hash: &Option<v8::Hash>) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(graph, hash)).map_err(io)?)
    ))
}
fn digest_v3(graph: &Graph, hash: &Option<v8::Hash>, fanout: &Option<Fanout>) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(graph, hash, fanout)).map_err(io)?)
    ))
}
fn digest_v4(g: &Graph, h: &Option<v8::Hash>, f: &Option<Fanout>) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(4u32, g, h, f)).map_err(io)?)
    ))
}
fn validate_fanout(graph: &Graph, hash: &Option<v8::Hash>, fanout: &Option<Fanout>) -> Result<()> {
    if graph.config.parallelism > 1 {
        if graph.restore_from.is_none() && (fanout.is_none() || hash.is_none()) {
            return Err(Error::validation("SQL parallel batch policy is missing"));
        }
        if graph.restore_from.is_some() && (fanout.is_some() || hash.is_some()) {
            return Err(Error::validation(
                "Final replay cannot schedule partition tasks",
            ));
        }
        if fanout
            .as_ref()
            .is_some_and(|f| usize::from(f.parallelism) != graph.config.parallelism)
        {
            return Err(Error::validation(
                "SQL parallelism and admitted policy disagree",
            ));
        }
    }
    if let Some(f) = fanout {
        f.validate()?;
        if hash.as_ref().is_none_or(|h| h.partitions != f.partitions) {
            return Err(Error::validation(
                "parallel policy disagrees with hash partition count",
            ));
        }
        for run in f.runs.iter().chain(f.gather.iter()) {
            if !graph.intents.iter().any(|i| {
                i.attempt == run.attempt
                    && i.endpoint == run.endpoint
                    && i.identity.worker_instance == run.identity.worker_instance
                    && i.identity.coordinator_id == run.identity.coordinator_id
                    && matches!(&i.stage,v5::Stage::Consume{producer} if *producer==run.producer)
            }) {
                return Err(Error::validation(
                    "partition execution lacks durable deployment intent",
                ));
            }
        }
    }
    Ok(())
}
impl BatchStore {
    pub fn open(root: &Path) -> Result<Self> {
        let (root, lease) = journal::root_lease(root, "batch-coordinator.lock")?;
        let mut graphs = BTreeMap::new();
        let mut hashes = BTreeMap::new();
        let mut fanouts = BTreeMap::new();
        for entry in fs::read_dir(&root).map_err(io)? {
            let path = entry.map_err(io)?.path();
            let metadata = fs::symlink_metadata(&path).map_err(io)?;
            if metadata.file_type().is_symlink() {
                return Err(Error::validation("batch root contains a symbolic link"));
            }
            if !metadata.is_dir() {
                continue;
            }
            let location = path.join("batch-graph.json");
            if !location.try_exists().map_err(io)? {
                continue;
            }
            regular(&path, true)?;
            regular(&location, false)?;
            let bytes = journal::read(&location, LIMIT)?;
            let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(io)?;
            let (graph, hash, fanout) = match value["version"].as_u64() {
                Some(5..=11) => {
                    let rel = crate::rel_store::decode(&bytes)?;
                    if path.file_name().and_then(|n| n.to_str()) != Some(rel.job.as_str())
                        || Path::new(&rel.root) != root
                    {
                        return Err(Error::validation("relational graph root mismatch"));
                    }
                    continue;
                }
                Some(1) => {
                    let envelope: Envelope = serde_json::from_slice(&bytes).map_err(io)?;
                    if envelope.sha256 != digest(&envelope.graph)? {
                        return Err(Error::validation("batch journal checksum mismatch"));
                    }
                    (envelope.graph, None, None)
                }
                Some(2) => {
                    let envelope: EnvelopeV2 = serde_json::from_slice(&bytes).map_err(io)?;
                    if envelope.sha256 != digest_v2(&envelope.graph, &envelope.hash)? {
                        return Err(Error::validation("batch journal checksum mismatch"));
                    }
                    (envelope.graph, envelope.hash, None)
                }
                Some(4) => {
                    let e: EnvelopeV3 = serde_json::from_slice(&bytes).map_err(io)?;
                    if e.sha256 != digest_v4(&e.graph, &e.hash, &e.fanout)? {
                        return Err(Error::validation("batch journal checksum mismatch"));
                    }
                    (e.graph, e.hash, e.fanout)
                }
                Some(3) => {
                    let e: EnvelopeV3 = serde_json::from_slice(&bytes).map_err(io)?;
                    if e.sha256 != digest_v3(&e.graph, &e.hash, &e.fanout)? {
                        return Err(Error::validation("batch journal checksum mismatch"));
                    }
                    (e.graph, e.hash, e.fanout)
                }
                _ => return Err(Error::validation("unknown batch journal version")),
            };
            if let Some(hash) = &hash {
                let plan: PhysicalPlan = graph.plan.clone().decode()?;
                hash.decode(&lume_engine::shuffle::source_schema(&plan))?;
            }
            if let Some(f) = &fanout {
                f.validate()?;
                if hash.as_ref().is_none_or(|h| h.partitions != f.partitions) {
                    return Err(Error::validation(
                        "parallel task count disagrees with hash partition set",
                    ));
                }
            }
            validate_fanout(&graph, &hash, &fanout)?;
            fanouts.insert(graph.job.clone(), fanout);
            hashes.insert(graph.job.clone(), hash);
            if !valid_id(&graph.job)
                || path.file_name().and_then(|n| n.to_str()) != Some(&graph.job)
                || Path::new(&graph.root) != root
                || graph.retention == 0
                || graph.retention > 1000
                || graph.retry_limit > 100
                || graph.intents.len() > 1024
                || graph.revision == 0
                || (graph.outcome.is_some() != graph.finished_at.is_some())
            {
                return Err(Error::validation(
                    "batch journal identity or limits are invalid",
                ));
            }
            let schedule = graph.schedule()?;
            let config = graph.config()?;
            let plan: PhysicalPlan = graph.plan.clone().decode()?;
            if !valid_id(&graph.owner)
                || config.mode != plan.mode
                || (value["version"] == 4 && !(2..=32).contains(&config.parallelism))
                || (value["version"] != 4 && config.parallelism != 1)
                || config.memory_limit_bytes == 0
                || graph.producer.as_ref().is_some_and(|p| !valid_id(p))
                || (matches!(
                    schedule.phase,
                    BatchPhase::Sealed | BatchPhase::Consuming | BatchPhase::Completed
                ) && graph.producer.is_none())
            {
                return Err(Error::validation(
                    "batch journal specification or partition acceptance is invalid",
                ));
            }
            for intent in &graph.intents {
                let url = reqwest::Url::parse(&intent.endpoint).map_err(io)?;
                if !valid_id(&intent.attempt)
                    || !valid_id(&intent.identity.coordinator_id)
                    || !valid_id(&intent.identity.worker_instance)
                    || !matches!(url.scheme(), "http" | "https")
                    || url.host_str().is_none()
                    || url.path() != "/"
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || !url.username().is_empty()
                    || url.password().is_some()
                {
                    return Err(Error::validation(
                        "batch journal dispatch identity is invalid",
                    ));
                }
            }
            if graphs.len() >= 1024 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "batch journal registry capacity reached",
                ));
            }
            graphs.insert(graph.job.clone(), graph);
        }
        Ok(Self {
            root,
            _lease: lease,
            state: Mutex::new(State {
                hashes,
                fanouts,
                graphs,
                failed: false,
                sequence: 0,
            }),
        })
    }
    fn write(
        &self,
        graph: &Graph,
        hash: &Option<v8::Hash>,
        fanout: &Option<Fanout>,
        sequence: u64,
    ) -> Result<()> {
        validate_fanout(graph, hash, fanout)?;
        let directory = self.root.join(&graph.job);
        fs::create_dir_all(&directory).map_err(io)?;
        regular(&directory, true)?;
        let bytes = serde_json::to_vec(&EnvelopeV3 {
            version: if graph.config.parallelism > 1 { 4 } else { 3 },
            sha256: if graph.config.parallelism > 1 {
                digest_v4(graph, hash, fanout)?
            } else {
                digest_v3(graph, hash, fanout)?
            },
            fanout: fanout.clone(),
            hash: hash.clone(),
            graph: graph.clone(),
        })
        .map_err(io)?;
        if bytes.len() as u64 > LIMIT {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "batch journal exceeds encoding limit",
            ));
        }
        journal::replace(&directory, "batch-graph.json", &bytes, sequence)
    }
    pub fn list(&self) -> Vec<Graph> {
        self.state
            .lock()
            .unwrap()
            .graphs
            .values()
            .cloned()
            .collect()
    }
    pub fn get(&self, job: &str) -> Option<Graph> {
        self.state.lock().unwrap().graphs.get(job).cloned()
    }
    pub fn update(&self, job: &str, change: impl FnOnce(&mut Graph) -> Result<()>) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(Error::new(
                ErrorCode::Io,
                "batch journal is fenced after a failed durable write",
            ));
        }
        let mut graph = state
            .graphs
            .get(job)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "batch graph was not admitted"))?;
        change(&mut graph)?;
        validate_fanout(
            &graph,
            state.hashes.get(job).unwrap_or(&None),
            state.fanouts.get(job).unwrap_or(&None),
        )?;
        graph.revision = graph
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::validation("batch revision exhausted"))?;
        state.sequence += 1;
        if let Err(error) = self.write(
            &graph,
            state.hashes.get(job).unwrap_or(&None),
            state.fanouts.get(job).unwrap_or(&None),
            state.sequence,
        ) {
            state.failed = true;
            return Err(error);
        }
        state.graphs.insert(job.into(), graph);
        Ok(())
    }
    pub fn admit(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        created_at: u64,
        owner: &str,
        retries: u16,
    ) -> Result<()> {
        self.admit_hash(plan, config, context, created_at, (owner, retries, None))
    }
    pub fn hash(&self, job: &str) -> Option<HashPartitioning> {
        self.state
            .lock()
            .unwrap()
            .hashes
            .get(job)
            .cloned()
            .flatten()
            .map(|h| HashPartitioning {
                version: h.version,
                partitions: h.partitions,
                keys: h.keys,
            })
    }
    pub fn admit_hash(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        created_at: u64,
        policy: (&str, u16, Option<HashPartitioning>),
    ) -> Result<()> {
        self.admit_parallel(
            plan,
            config,
            context,
            created_at,
            (policy.0, policy.1, policy.2, 1),
        )
    }
    pub fn admit_parallel(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        created_at: u64,
        policy: (&str, u16, Option<HashPartitioning>, u16),
    ) -> Result<()> {
        let (owner, retries, hash, parallelism) = policy;
        let fanout = if parallelism > 1 {
            let hash = hash
                .as_ref()
                .ok_or_else(|| Error::validation("parallel batch requires hash partitions"))?;
            let f = Fanout::new(parallelism, hash.partitions);
            f.validate()?;
            Some(f)
        } else {
            None
        };
        if let Some(hash) = &hash {
            hash.validate(&lume_engine::shuffle::source_schema(plan))?;
        }
        let hash = hash.as_ref().map(Into::into);
        let (plan, config, mut context) = normalize(plan, config, context)?;
        if !valid_id(&context.job_id)
            || context
                .checkpoint_root
                .as_ref()
                .map(Path::new)
                .map(fs::canonicalize)
                .transpose()
                .map_err(io)?
                .as_deref()
                != Some(&self.root)
        {
            return Err(Error::validation(
                "batch admission must use the owned checkpoint root",
            ));
        }
        context.checkpoint_root = Some(self.root.to_string_lossy().into_owned());
        let graph = Graph {
            revision: 1,
            job: context.job_id,
            root: context.checkpoint_root.unwrap(),
            plan: (&plan).try_into()?,
            config: (&config).into(),
            state: (&config.state).into(),
            sql: context.sql,
            restore_from: context.restore_from,
            retention: context.retention.periodic.get(),
            created_at,
            finished_at: None,
            owner: owner.into(),
            recoveries: 0,
            phase: "pending".into(),
            generation: 0,
            retries: 0,
            retry_limit: retries,
            producer: None,
            intents: vec![],
            cancelled: false,
            outcome: None,
        };
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(io("batch journal is fenced after a failed durable write"));
        }
        if state.graphs.contains_key(&graph.job) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "batch job already admitted",
            ));
        }
        if state.graphs.len() >= 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "batch journal capacity reached",
            ));
        }
        state.sequence += 1;
        if let Err(error) = self.write(&graph, &hash, &fanout, state.sequence) {
            state.failed = true;
            return Err(error);
        }
        state.fanouts.insert(graph.job.clone(), fanout);
        state.hashes.insert(graph.job.clone(), hash);
        state.graphs.insert(graph.job.clone(), graph);
        Ok(())
    }
    pub fn fanout(&self, job: &str) -> Option<Fanout> {
        self.state
            .lock()
            .unwrap()
            .fanouts
            .get(job)
            .cloned()
            .flatten()
    }
    pub fn update_fanout(
        &self,
        job: &str,
        change: impl FnOnce(&mut Graph, &mut Fanout) -> Result<()>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(io("batch journal is fenced after a failed write"));
        }
        let mut graph = state
            .graphs
            .get(job)
            .cloned()
            .ok_or_else(|| Error::validation("unknown parallel graph"))?;
        let mut fanout = state
            .fanouts
            .get(job)
            .cloned()
            .flatten()
            .ok_or_else(|| Error::validation("parallel policy missing"))?;
        change(&mut graph, &mut fanout)?;
        validate_fanout(
            &graph,
            state.hashes.get(job).unwrap_or(&None),
            &Some(fanout.clone()),
        )?;
        graph.revision = graph
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::validation("batch revision exhausted"))?;
        state.sequence += 1;
        if let Err(error) = self.write(
            &graph,
            state.hashes.get(job).unwrap_or(&None),
            &Some(fanout.clone()),
            state.sequence,
        ) {
            state.failed = true;
            return Err(error);
        }
        state.graphs.insert(job.into(), graph);
        state.fanouts.insert(job.into(), Some(fanout));
        Ok(())
    }
    pub fn intent(&self, job: &str, intent: &DeploymentIntent, stage: &v5::Stage) -> Result<()> {
        self.update(job, |graph| {
            if graph.cancelled && !matches!(stage, v5::Stage::RestoreFinal) {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "durable batch cancellation requested",
                ));
            }
            if !graph
                .intents
                .iter()
                .any(|old| old.endpoint == intent.endpoint && old.attempt == intent.attempt_id)
            {
                if graph.intents.len() >= 1024 {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "batch dispatch journal capacity reached",
                    ));
                }
                graph.intents.push(Intent {
                    endpoint: intent.endpoint.clone(),
                    identity: protocol::Identity {
                        worker_instance: intent.worker_instance.clone(),
                        coordinator_id: intent.coordinator_id.clone(),
                    },
                    attempt: intent.attempt_id.clone(),
                    stage: stage.clone(),
                });
            }
            Ok(())
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use lume_sql::FlinkSqlFrontend;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "lume-batch-journal-{}-{}",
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
    fn admit(store: &BatchStore, root: &Path) {
        let mut session = Session::default();
        for statement in FlinkSqlFrontend
            .parse("SET 'execution.runtime-mode'='batch';SELECT 1")
            .unwrap()
        {
            if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
                store
                    .admit(
                        &p,
                        &session.config,
                        &ExecutionContext {
                            job_id: "job-test".into(),
                            checkpoint_root: Some(root.to_string_lossy().into_owned()),
                            ..Default::default()
                        },
                        42,
                        "owner",
                        2,
                    )
                    .unwrap();
                return;
            }
        }
        panic!("missing plan");
    }
    #[test]
    fn v1_graph_migrates_to_v3_without_changing_forward_policy() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        admit(&store, &root.0);
        let graph = store.get("job-test").unwrap();
        let path = root.0.join("job-test/batch-graph.json");
        let old = serde_json::to_vec(&Envelope {
            version: 1,
            sha256: digest(&graph).unwrap(),
            graph,
        })
        .unwrap();
        drop(store);
        fs::write(&path, old).unwrap();
        let store = BatchStore::open(&root.0).unwrap();
        assert!(store.hash("job-test").is_none());
        store.update("job-test", |_| Ok(())).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(value["version"], 3);
        assert!(value["hash"].is_null());
    }
    #[test]
    fn hash_policy_survives_reopen_and_is_part_of_the_v3_checksum() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        let mut session = Session::default();
        let mut plan = None;
        for st in FlinkSqlFrontend
            .parse("SET 'execution.runtime-mode'='batch';SELECT * FROM (VALUES (1)) AS t(k)")
            .unwrap()
        {
            if let Prepared::Plan(p) = session.prepare(st).unwrap() {
                plan = Some(p);
            }
        }
        let context = ExecutionContext {
            job_id: "hash-job".into(),
            checkpoint_root: Some(root.0.to_string_lossy().into_owned()),
            ..Default::default()
        };
        store
            .admit_hash(
                &plan.unwrap(),
                &session.config,
                &context,
                42,
                (
                    "owner",
                    2,
                    Some(HashPartitioning {
                        version: 1,
                        partitions: 4,
                        keys: vec![0],
                    }),
                ),
            )
            .unwrap();
        drop(store);
        let store = BatchStore::open(&root.0).unwrap();
        assert_eq!(store.hash("hash-job").unwrap().partitions, 4);
        store
            .update("hash-job", |g| {
                g.cancelled = true;
                Ok(())
            })
            .unwrap();
        drop(store);
        let path = root.0.join("hash-job/batch-graph.json");
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        value["hash"]["partitions"] = 3.into();
        fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(matches!(BatchStore::open(&root.0),Err(e) if e.message.contains("checksum")));
    }
    #[test]
    fn old_v2_hash_graph_migrates_without_enabling_parallel_execution() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        admit(&store, &root.0);
        let graph = store.get("job-test").unwrap();
        let hash = None;
        let old = EnvelopeV2 {
            version: 2,
            sha256: digest_v2(&graph, &hash).unwrap(),
            graph,
            hash,
        };
        drop(store);
        let path = root.0.join("job-test/batch-graph.json");
        fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
        let store = BatchStore::open(&root.0).unwrap();
        assert!(store.fanout("job-test").is_none());
        store
            .update("job-test", |g| {
                g.cancelled = true;
                Ok(())
            })
            .unwrap();
        drop(store);
        let store = BatchStore::open(&root.0).unwrap();
        assert!(store.get("job-test").unwrap().cancelled);
        assert!(store.fanout("job-test").is_none());
    }
    #[test]
    fn parallel_admission_and_accepted_partition_survive_reopen_and_reject_orphans() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        let mut session = Session::default();
        let mut plan = None;
        for st in FlinkSqlFrontend
            .parse("SET 'execution.runtime-mode'='batch';SELECT k FROM (VALUES (1)) AS t(k)")
            .unwrap()
        {
            if let Prepared::Plan(p) = session.prepare(st).unwrap() {
                plan = Some(p);
            }
        }
        let context = ExecutionContext {
            job_id: "parallel".into(),
            checkpoint_root: Some(root.0.to_string_lossy().into_owned()),
            ..Default::default()
        };
        store
            .admit_parallel(
                &plan.unwrap(),
                &session.config,
                &context,
                42,
                (
                    "owner",
                    2,
                    Some(HashPartitioning {
                        version: 1,
                        partitions: 4,
                        keys: vec![0],
                    }),
                    2,
                ),
            )
            .unwrap();
        store
            .update_fanout("parallel", |g, f| {
                let mut s = g.schedule()?;
                s.produce()?;
                s.seal()?;
                s.consume()?;
                g.scheduled(&s, Some("source"));
                f.producer = Some("source".into());
                f.mode = "complete_rows".into();
                let identity = protocol::Identity {
                    worker_instance: "worker".into(),
                    coordinator_id: "owner".into(),
                };
                g.intents.push(Intent {
                    endpoint: "http://127.0.0.1:1234".into(),
                    identity: identity.clone(),
                    attempt: "partition-0".into(),
                    stage: v5::Stage::Consume {
                        producer: "source".into(),
                    },
                });
                f.runs.push(crate::parallel_wire::Run {
                    partition: 0,
                    producer: "source".into(),
                    attempt: "partition-0".into(),
                    endpoint: "http://127.0.0.1:1234".into(),
                    identity,
                    phase: "completed".into(),
                    worker: Some("worker".into()),
                    pid: Some(123),
                    rows: 17,
                    bytes: 2048,
                    error: None,
                });
                f.accepted.insert(0, "partition-0".into());
                Ok(())
            })
            .unwrap();
        drop(store);
        let store = BatchStore::open(&root.0).unwrap();
        let f = store.fanout("parallel").unwrap();
        assert_eq!(f.parallelism, 2);
        assert_eq!(f.accepted.get(&0).unwrap(), "partition-0");
        assert_eq!(store.get("parallel").unwrap().intents.len(), 1);
        let revision = store.get("parallel").unwrap().revision;
        assert!(
            store
                .update_fanout("parallel", |_, f| {
                    f.accepted.insert(1, "orphan".into());
                    Ok(())
                })
                .is_err()
        );
        assert_eq!(store.get("parallel").unwrap().revision, revision);
        assert_eq!(store.fanout("parallel").unwrap().accepted.len(), 1);
    }
    #[test]
    fn sql_parallel_graph_v4_roundtrips_but_cannot_be_read_as_a_v3_graph() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        session.config.parallelism = 3;
        let Prepared::Plan(plan) = session
            .prepare(
                FlinkSqlFrontend
                    .parse("SELECT k FROM (VALUES (1)) AS t(k)")
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("plan")
        };
        let context = ExecutionContext {
            job_id: "sql-parallel".into(),
            checkpoint_root: Some(root.0.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let hash = automatic_batch_hash(&plan, 3).unwrap();
        store
            .admit_parallel(
                &plan,
                &session.config,
                &context,
                42,
                ("owner", 2, Some(hash), 3),
            )
            .unwrap();
        drop(store);
        let path = root.0.join("sql-parallel/batch-graph.json");
        let bytes = fs::read(&path).unwrap();
        let envelope: EnvelopeV3 = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(envelope.version, 4);
        let store = BatchStore::open(&root.0).unwrap();
        assert_eq!(
            store
                .get("sql-parallel")
                .unwrap()
                .config()
                .unwrap()
                .parallelism,
            3
        );
        assert_eq!(store.fanout("sql-parallel").unwrap().parallelism, 3);
        drop(store);
        let old = EnvelopeV3 {
            version: 3,
            sha256: digest_v3(&envelope.graph, &envelope.hash, &envelope.fanout).unwrap(),
            ..envelope
        };
        fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
        assert!(BatchStore::open(&root.0).is_err());
        fs::write(&path, bytes).unwrap();
        assert!(BatchStore::open(&root.0).is_ok());
    }
    #[test]
    fn exclusive_writer_reopen_rehydrates_spec_schedule_intent_and_cancel() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        assert!(matches!(BatchStore::open(&root.0),Err(e) if e.code==ErrorCode::Conflict));
        admit(&store, &root.0);
        store
            .intent(
                "job-test",
                &DeploymentIntent {
                    endpoint: "http://127.0.0.1:1234".into(),
                    worker_instance: "worker".into(),
                    coordinator_id: "owner".into(),
                    attempt_id: "attempt".into(),
                },
                &v5::Stage::Produce,
            )
            .unwrap();
        store
            .update("job-test", |g| {
                let mut s = g.schedule()?;
                s.produce()?;
                s.retry(false)?;
                s.produce()?;
                g.scheduled(&s, None);
                g.cancelled = true;
                Ok(())
            })
            .unwrap();
        drop(store);
        let store = BatchStore::open(&root.0).unwrap();
        let graph = store.get("job-test").unwrap();
        assert_eq!(graph.created_at, 42);
        assert_eq!(graph.revision, 3);
        assert!(graph.cancelled);
        assert_eq!(graph.intents.len(), 1);
        assert_eq!(graph.schedule().unwrap().generation, 2);
        assert_eq!(graph.schedule().unwrap().retries, 1);
        assert_eq!(graph.schedule().unwrap().retry_limit(), 2);
        assert!(
            store
                .intent(
                    "job-test",
                    &DeploymentIntent {
                        endpoint: "http://127.0.0.1:1234".into(),
                        worker_instance: "worker".into(),
                        coordinator_id: "owner".into(),
                        attempt_id: "later".into()
                    },
                    &v5::Stage::Produce
                )
                .is_err()
        );
    }
    #[test]
    fn corrupt_newest_journal_is_rejected_without_falling_back_to_temporary_files() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        admit(&store, &root.0);
        drop(store);
        let path = root.0.join("job-test/batch-graph.json");
        let original = fs::read(&path).unwrap();
        fs::write(path.with_extension("tmp"), &original).unwrap();
        let mut envelope: serde_json::Value = serde_json::from_slice(&original).unwrap();
        envelope["graph"]["retries"] = 1.into();
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(matches!(BatchStore::open(&root.0),Err(e) if e.code==ErrorCode::Validation));
        fs::write(&path, &original).unwrap();
        let store = BatchStore::open(&root.0).unwrap();
        assert_eq!(store.list().len(), 1);
    }
    #[test]
    fn failed_fsync_or_publication_fences_all_later_mutations() {
        let root = Temp::new();
        let store = BatchStore::open(&root.0).unwrap();
        admit(&store, &root.0);
        let path = root.0.join("job-test/batch-graph.json");
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(
            store
                .update("job-test", |g| {
                    g.cancelled = true;
                    Ok(())
                })
                .is_err()
        );
        fs::remove_dir(&path).unwrap();
        assert!(
            matches!(store.update("job-test",|_|Ok(())),Err(e) if e.message.contains("fenced"))
        );
        assert!(!store.get("job-test").unwrap().cancelled);
    }
}
