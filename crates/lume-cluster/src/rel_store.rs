//! Durable relational DAG facts. No scheduling or connector I/O is performed here.
use crate::{
    journal::{self, io, valid_id},
    protocol::{Failure, Identity, Output},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    checkpoint::StateConfigWire,
    plan_wire,
    rel_stage::{Action, ArtifactRef},
    wire::v1,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Mutex,
};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Run {
    pub action: Action,
    pub attempt: String,
    pub endpoint: String,
    pub identity: Identity,
    pub pid: Option<u32>,
    pub phase: String,
    pub rows: u64,
    pub bytes: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub revision: u64,
    pub job: String,
    pub root: String,
    pub plan: plan_wire::Plan,
    pub config: v1::SessionConfig,
    pub state: StateConfigWire,
    pub sql: String,
    pub restore_from: Option<String>,
    pub retention: usize,
    pub owner: String,
    pub created_at: u64,
    pub finished_at: Option<u64>,
    pub outcome: Option<std::result::Result<Output, Failure>>,
    pub recoveries: u32,
    pub retries: u16,
    pub retry_limit: u16,
    pub cancelled: bool,
    pub phase: String,
    pub generation: Option<String>,
    pub runs: Vec<Run>,
    pub accepted: BTreeMap<StageId, ArtifactRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout: Option<crate::protocol::v14::Layout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallel_distinct: Option<bool>,
}
impl Record {
    pub fn layout(&self) -> RelBatchLayout {
        match (self.layout.is_some(), self.parallel_distinct == Some(true)) {
            (false, false) => RelBatchLayout::Hash,
            (true, false) => RelBatchLayout::Broadcast,
            (false, true) => RelBatchLayout::HashDistinct,
            (true, true) => RelBatchLayout::BroadcastDistinct,
        }
    }
    pub fn plan(&self) -> Result<PhysicalPlan> {
        self.plan.clone().decode()
    }
    pub fn config(&self) -> Result<SessionConfig> {
        let mut c: SessionConfig = self.config.clone().into();
        c.state = self.state.decode()?;
        Ok(c)
    }
    pub fn context(&self) -> ExecutionContext {
        ExecutionContext {
            job_id: self.job.clone(),
            checkpoint_root: Some(self.root.clone()),
            sql: self.sql.clone(),
            restore_from: self.restore_from.clone(),
            retention: CheckpointRetention {
                periodic: std::num::NonZeroUsize::new(self.retention).expect("validated retention"),
            },
        }
    }
    fn validate(&self) -> Result<()> {
        if !valid_id(&self.job)
            || !valid_id(&self.owner)
            || self.retention == 0
            || self.retention > 1000
            || self.retry_limit > 100
            || self.retries > self.retry_limit
            || self.runs.len() > 4096
            || !Path::new(&self.root).is_absolute()
        {
            return Err(Error::validation("invalid relational job registry"));
        }
        if self.parallel_distinct.is_some_and(|enabled| !enabled) {
            return Err(Error::validation("invalid DISTINCT journal profile"));
        }
        let plan = self.plan()?;
        let c = self.config()?;
        lume_engine::rel_stage::validate_layout(&plan, &c, self.layout())?;
        let graph = RelBatchPlan::build_layout(&plan, c.parallelism, self.layout())?;
        if self.accepted.iter().any(|(id, r)| {
            id != &r.stage || !valid_id(&r.attempt) || !graph.stages.contains_key(id)
        }) {
            return Err(Error::validation("invalid accepted relational stage"));
        }
        if let Some(g) = &self.generation
            && (!valid_id(g)
                || !self
                    .runs
                    .iter()
                    .any(|r| r.attempt == *g && matches!(r.action, Action::Prepare)))
        {
            return Err(Error::validation(
                "relational generation lacks an original capture intent",
            ));
        }
        if self.accepted.contains_key(&graph.final_id) {
            return Err(Error::validation(
                "Final is a checkpoint decision, not a private artifact",
            ));
        }
        graph.dag.ready(&self.accepted.keys().copied().collect())?;
        for run in &self.runs {
            journal::endpoint(&run.endpoint)?;
            if !valid_id(&run.attempt)
                || !valid_id(&run.identity.worker_instance)
                || !valid_id(&run.identity.coordinator_id)
            {
                return Err(Error::validation("invalid relational deployment identity"));
            }
            if let Action::Execute {
                generation,
                stage,
                inputs,
            } = &run.action
                && (!valid_id(generation)
                    || inputs.iter().any(|r| !valid_id(&r.attempt))
                    || inputs.iter().map(|r| r.stage).collect::<Vec<_>>()
                        != graph.parents(*stage)?)
            {
                return Err(Error::validation("invalid relational deployment ports"));
            }
        }
        Ok(())
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    payload: String,
}
pub(crate) fn decode(bytes: &[u8]) -> Result<Record> {
    let e: Envelope = serde_json::from_slice(bytes).map_err(io)?;
    if ![5, 6, 7, 8, 9, 10, 11].contains(&e.version)
        || lume_engine::checkpoint::hash_bytes(e.payload.as_bytes()) != e.sha256
    {
        return Err(Error::validation(
            "relational graph checksum/version mismatch",
        ));
    }
    let r: Record = serde_json::from_str(&e.payload).map_err(io)?;
    r.validate()?;
    // Preserve the strict old payloads, including rejecting a new null field.
    #[derive(Deserialize)]
    struct Presence {
        #[serde(default, deserialize_with = "present")]
        layout: Option<Box<serde_json::value::RawValue>>,
        #[serde(default, deserialize_with = "present")]
        parallel_distinct: Option<Box<serde_json::value::RawValue>>,
    }
    fn present<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<Option<Box<serde_json::value::RawValue>>, D::Error> {
        Deserialize::deserialize(d).map(Some)
    }
    let presence: Presence = serde_json::from_str(&e.payload).map_err(io)?;
    if e.version < 10 && presence.parallel_distinct.is_some() {
        return Err(Error::validation(
            "legacy relational journal cannot carry DISTINCT profile",
        ));
    }
    if e.version < 7 && presence.layout.is_some() {
        return Err(Error::validation(
            "legacy relational journal cannot carry a layout override",
        ));
    }
    if e.version
        != if r.plan()?.window.is_some() {
            11
        } else if r.parallel_distinct == Some(true) {
            10
        } else if r.plan()?.contains_shared() {
            9
        } else if r.plan()?.contains_union() {
            8
        } else if r.layout.is_some() {
            7
        } else if r.config.parallelism == 1 {
            5
        } else {
            6
        }
    {
        return Err(Error::validation(
            "relational journal version does not match logical parallelism",
        ));
    }
    Ok(r)
}
struct State {
    records: BTreeMap<String, Record>,
    sequence: u64,
    failed: bool,
}
pub(crate) struct RelStore {
    root: PathBuf,
    _lease: File,
    state: Mutex<State>,
}
impl RelStore {
    pub fn open(root: &Path) -> Result<Self> {
        let (lease_dir, lease) =
            journal::root_lease(&root.join("relational-jobs"), "coordinator.lock")?;
        let root = lease_dir
            .parent()
            .ok_or_else(|| Error::validation("registry root missing"))?
            .to_owned();
        let mut records = BTreeMap::new();
        for entry in fs::read_dir(&root).map_err(io)? {
            let directory = entry.map_err(io)?.path();
            let metadata = fs::symlink_metadata(&directory).map_err(io)?;
            if metadata.file_type().is_symlink() {
                return Err(Error::validation(
                    "redirected relational registry directory",
                ));
            }
            if !metadata.is_dir() {
                continue;
            }
            let path = directory.join("batch-graph.json");
            if !path.try_exists().map_err(io)? {
                continue;
            }
            let bytes = journal::read(&path, 8 * 1024 * 1024)?;
            #[derive(Deserialize)]
            struct Header {
                version: u32,
            }
            let h: Header = serde_json::from_slice(&bytes).map_err(io)?;
            if h.version <= 4 {
                continue;
            }
            let r = decode(&bytes)?;
            if directory.file_name().and_then(|n| n.to_str()) != Some(r.job.as_str())
                || Path::new(&r.root) != root
                || records.insert(r.job.clone(), r).is_some()
            {
                return Err(Error::validation(
                    "relational registry path/identity mismatch",
                ));
            }
        }
        Ok(Self {
            root,
            _lease: lease,
            state: Mutex::new(State {
                records,
                sequence: 0,
                failed: false,
            }),
        })
    }
    fn persist(&self, r: &Record, s: &mut State) -> Result<()> {
        r.validate()?;
        let payload = serde_json::to_string(r).map_err(io)?;
        let bytes = serde_json::to_vec(&Envelope {
            version: if r.plan()?.window.is_some() {
                11
            } else if r.parallel_distinct == Some(true) {
                10
            } else if r.plan()?.contains_shared() {
                9
            } else if r.plan()?.contains_union() {
                8
            } else if r.layout.is_some() {
                7
            } else if r.config.parallelism == 1 {
                5
            } else {
                6
            },
            sha256: lume_engine::checkpoint::hash_bytes(payload.as_bytes()),
            payload,
        })
        .map_err(io)?;
        if bytes.len() > 8 * 1024 * 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "relational registry exceeds 8 MiB",
            ));
        }
        s.sequence += 1;
        if let Err(e) = journal::replace(
            &self.root.join(&r.job),
            "batch-graph.json",
            &bytes,
            s.sequence,
        ) {
            s.failed = true;
            return Err(e);
        }
        Ok(())
    }
    pub fn admit(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        created: u64,
        owner: &str,
        retries: u16,
    ) -> Result<()> {
        self.admit_layout(p, c, x, created, owner, (retries, RelBatchLayout::Hash))
    }
    pub fn admit_layout(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        created: u64,
        owner: &str,
        policy: (u16, RelBatchLayout),
    ) -> Result<()> {
        let (retries, layout) = policy;
        let (p, c, mut x) = crate::client::normalize(p, c, x)?;
        let root = fs::canonicalize(
            x.checkpoint_root
                .as_deref()
                .ok_or_else(|| Error::validation("relational admission needs durable root"))?,
        )
        .map_err(io)?;
        if root != self.root {
            return Err(Error::validation("relational admission root mismatch"));
        }
        x.checkpoint_root = Some(root.to_string_lossy().into());
        let mut s = self.state.lock().unwrap();
        if s.failed {
            return Err(Error::new(
                ErrorCode::Io,
                "relational registry writer requires restart",
            ));
        }
        if s.records.len() >= 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "relational registry capacity exhausted",
            ));
        }
        if s.records.contains_key(&x.job_id) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "relational job already admitted",
            ));
        }
        let r = Record {
            revision: 1,
            job: x.job_id,
            root: x
                .checkpoint_root
                .ok_or_else(|| Error::validation("relational admission needs durable root"))?,
            plan: plan_wire::Plan::encode(&p)?,
            config: (&c).into(),
            state: (&c.state).into(),
            sql: x.sql,
            restore_from: x.restore_from,
            retention: x.retention.periodic.get(),
            owner: owner.into(),
            created_at: created,
            finished_at: None,
            outcome: None,
            recoveries: 0,
            retries: 0,
            retry_limit: retries,
            cancelled: false,
            phase: "pending".into(),
            generation: None,
            runs: vec![],
            accepted: BTreeMap::new(),
            parallel_distinct: layout.parallel_distinct().then_some(true),
            layout: if layout.is_broadcast() {
                Some(crate::protocol::v14::Layout::Broadcast)
            } else {
                None
            },
        };
        self.persist(&r, &mut s)?;
        s.records.insert(r.job.clone(), r);
        Ok(())
    }
    pub fn get(&self, job: &str) -> Option<Record> {
        self.state.lock().unwrap().records.get(job).cloned()
    }
    pub fn list(&self) -> Vec<Record> {
        self.state
            .lock()
            .unwrap()
            .records
            .values()
            .cloned()
            .collect()
    }
    pub fn update(&self, job: &str, f: impl FnOnce(&mut Record) -> Result<()>) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if s.failed {
            return Err(Error::new(
                ErrorCode::Io,
                "relational registry writer requires restart",
            ));
        }
        let mut r = s
            .records
            .get(job)
            .cloned()
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "unknown relational job"))?;
        f(&mut r)?;
        r.revision = r
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::validation("relational revision overflow"))?;
        self.persist(&r, &mut s)?;
        s.records.insert(job.into(), r);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lume_sql::FlinkSqlFrontend;
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "lume-rel-registry-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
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
    fn plan() -> (PhysicalPlan, SessionConfig) {
        let mut s = Session::default();
        s.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(p)=s.prepare(FlinkSqlFrontend.parse("SELECT a.k,CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS d FROM (VALUES (1)) AS a(k) CROSS JOIN (VALUES (2)) AS b(k)").unwrap().remove(0)).unwrap()else{panic!("plan")};
        (p, s.config)
    }
    #[test]
    fn window_journal_v11_rejects_relabels_and_reopens_shared_distinct_policy() {
        let tmp = Temp::new();
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        session.config.parallelism = 4;
        let sql = "WITH c AS (SELECT TIMESTAMP '2025-01-01 00:00:01' AS ts), u AS (SELECT ts FROM c UNION ALL SELECT ts FROM c) SELECT DISTINCT window_start, window_end FROM TABLE(TUMBLE(TABLE u,DESCRIPTOR(ts),INTERVAL '10' SECOND))";
        let Prepared::Plan(p) = session
            .prepare(FlinkSqlFrontend.parse(sql).unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        let x = ExecutionContext {
            job_id: "windows".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        store
            .admit_layout(
                &p,
                &session.config,
                &x,
                1,
                "owner",
                (2, RelBatchLayout::BroadcastDistinct),
            )
            .unwrap();
        let path = tmp.0.join("windows/batch-graph.json");
        let mut envelope: Envelope = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(envelope.version, 11);
        let record = decode(&serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert_eq!(record.layout(), RelBatchLayout::BroadcastDistinct);
        for old in 5..=10 {
            envelope.version = old;
            assert!(decode(&serde_json::to_vec(&envelope).unwrap()).is_err());
        }
        drop(store);
        let reopened = RelStore::open(&tmp.0).unwrap();
        assert_eq!(reopened.get("windows").unwrap().plan().unwrap(), p);
    }
    #[test]
    fn distinct_journal_v10_preserves_policy_and_rejects_valid_checksum_old_relabels() {
        let tmp = Temp::new();
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        session.config.parallelism = 4;
        let Prepared::Plan(p) = session
            .prepare(
                FlinkSqlFrontend
                    .parse("SELECT DISTINCT k FROM (VALUES (1),(1),(2)) t(k)")
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("plan")
        };
        let x = ExecutionContext {
            job_id: "distinct".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        store
            .admit_layout(
                &p,
                &session.config,
                &x,
                1,
                "owner",
                (2, RelBatchLayout::BroadcastDistinct),
            )
            .unwrap();
        let mut e: Envelope =
            serde_json::from_slice(&fs::read(tmp.0.join("distinct/batch-graph.json")).unwrap())
                .unwrap();
        assert_eq!(e.version, 10);
        for version in 5..=9 {
            e.version = version;
            assert!(decode(&serde_json::to_vec(&e).unwrap()).is_err());
        }
        e.version = 10;
        assert_eq!(
            decode(&serde_json::to_vec(&e).unwrap()).unwrap().layout(),
            RelBatchLayout::BroadcastDistinct
        );
        let mut raw: serde_json::Value = serde_json::from_str(&e.payload).unwrap();
        raw["parallel_distinct"] = false.into();
        e.payload = serde_json::to_string(&raw).unwrap();
        e.sha256 = lume_engine::checkpoint::hash_bytes(e.payload.as_bytes());
        assert!(decode(&serde_json::to_vec(&e).unwrap()).is_err());
        raw["parallel_distinct"] = serde_json::Value::Null;
        e.payload = serde_json::to_string(&raw).unwrap();
        e.sha256 = lume_engine::checkpoint::hash_bytes(e.payload.as_bytes());
        e.version = 6;
        assert!(decode(&serde_json::to_vec(&e).unwrap()).is_err());
    }
    #[test]
    fn shared_journal_v9_rejects_valid_checksum_old_relabels() {
        let tmp = Temp::new();
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(p) = session
            .prepare(
                FlinkSqlFrontend
                    .parse(
                        "WITH c(n) AS (VALUES (1),(2)) SELECT n FROM c UNION ALL SELECT n FROM c",
                    )
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("plan")
        };
        let x = ExecutionContext {
            job_id: "shared".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        store.admit(&p, &session.config, &x, 1, "owner", 0).unwrap();
        let mut e: Envelope =
            serde_json::from_slice(&fs::read(tmp.0.join("shared/batch-graph.json")).unwrap())
                .unwrap();
        assert_eq!(e.version, 9);
        for version in [5, 6, 7, 8] {
            e.version = version;
            assert!(decode(&serde_json::to_vec(&e).unwrap()).is_err());
        }
        e.version = 9;
        assert!(decode(&serde_json::to_vec(&e).unwrap()).is_ok());
    }
    #[test]
    fn union_journal_v8_rejects_valid_checksum_old_version_relabels() {
        let tmp = Temp::new();
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(p) = session
            .prepare(
                FlinkSqlFrontend
                    .parse("SELECT 1 UNION ALL SELECT 2")
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("plan")
        };
        let x = ExecutionContext {
            job_id: "union".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        store.admit(&p, &session.config, &x, 1, "owner", 0).unwrap();
        let bytes = fs::read(tmp.0.join("union/batch-graph.json")).unwrap();
        let mut envelope: Envelope = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(envelope.version, 8);
        for version in [5, 6, 7] {
            envelope.version = version;
            assert!(decode(&serde_json::to_vec(&envelope).unwrap()).is_err());
        }
        envelope.version = 8;
        assert!(decode(&serde_json::to_vec(&envelope).unwrap()).is_ok());
    }
    #[test]
    fn registry_preserves_full_plan_policy_and_excludes_a_second_coordinator() {
        let tmp = Temp::new();
        let (p, c) = plan();
        let x = ExecutionContext {
            job_id: "job".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        assert!(matches!(RelStore::open(&tmp.0),Err(e)if e.code==ErrorCode::Conflict));
        store.admit(&p, &c, &x, 10, "owner-a", 2).unwrap();
        store
            .update("job", |r| {
                r.retries = 1;
                r.cancelled = true;
                Ok(())
            })
            .unwrap();
        drop(store);
        let reopened = RelStore::open(&tmp.0).unwrap();
        let r = reopened.get("job").unwrap();
        assert_eq!(r.plan().unwrap(), p);
        assert_eq!(r.retries, 1);
        assert_eq!(r.retry_limit, 2);
        assert!(r.cancelled);
        assert_eq!(r.owner, "owner-a");
        assert_eq!(r.created_at, 10);
    }
    #[test]
    fn registry_rejects_corrupt_or_future_envelopes_without_reinterpreting_them() {
        let tmp = Temp::new();
        let (p, c) = plan();
        let x = ExecutionContext {
            job_id: "job".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        store.admit(&p, &c, &x, 1, "owner", 0).unwrap();
        drop(store);
        let path = tmp.0.join("job/batch-graph.json");
        let bytes = fs::read(&path).unwrap();
        let mut envelope: Envelope = serde_json::from_slice(&bytes).unwrap();
        envelope.version = 6;
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(RelStore::open(&tmp.0).is_err());
        envelope.version = 7;
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(RelStore::open(&tmp.0).is_err());
        envelope.version = 8;
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(RelStore::open(&tmp.0).is_err());
        envelope.version = 5;
        envelope.sha256 = "00".into();
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(RelStore::open(&tmp.0).is_err());
    }
    #[test]
    fn partitioned_registry_v6_preserves_logical_parallelism_and_rejects_v5_relabel() {
        let tmp = Temp::new();
        let (p, mut c) = plan();
        c.parallelism = 4;
        let x = ExecutionContext {
            job_id: "parallel".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        store.admit(&p, &c, &x, 1, "owner", 2).unwrap();
        drop(store);
        let path = tmp.0.join("parallel/batch-graph.json");
        let bytes = fs::read(&path).unwrap();
        let mut envelope: Envelope = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(envelope.version, 6);
        let r = decode(&bytes).unwrap();
        assert_eq!(r.config().unwrap().parallelism, 4);
        envelope.version = 5;
        fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(RelStore::open(&tmp.0).is_err());
        fs::write(&path, bytes).unwrap();
        assert_eq!(
            RelStore::open(&tmp.0)
                .unwrap()
                .get("parallel")
                .unwrap()
                .config
                .parallelism,
            4
        );
    }
    #[test]
    fn broadcast_layout_is_explicit_v7_and_old_journals_reject_even_null_overrides() {
        let tmp = Temp::new();
        let (p, mut c) = plan();
        c.parallelism = 4;
        let x = ExecutionContext {
            job_id: "broadcast".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let store = RelStore::open(&tmp.0).unwrap();
        store
            .admit_layout(&p, &c, &x, 1, "owner", (2, RelBatchLayout::Broadcast))
            .unwrap();
        drop(store);
        let path = tmp.0.join("broadcast/batch-graph.json");
        let bytes = fs::read(&path).unwrap();
        let envelope: Envelope = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(envelope.version, 7);
        let reopened = RelStore::open(&tmp.0).unwrap();
        assert_eq!(
            reopened.get("broadcast").unwrap().layout(),
            RelBatchLayout::Broadcast
        );
        drop(reopened);
        for null in [false, true] {
            let payload = if null {
                envelope
                    .payload
                    .replace("\"layout\":\"broadcast\"", "\"layout\":null")
            } else {
                envelope.payload.clone()
            };
            let bad = Envelope {
                version: 6,
                sha256: lume_engine::checkpoint::hash_bytes(payload.as_bytes()),
                payload,
            };
            let error = decode(&serde_json::to_vec(&bad).unwrap()).unwrap_err();
            assert!(
                error.message.contains("legacy relational journal"),
                "{error:?}"
            );
        }
        assert_eq!(decode(&bytes).unwrap().layout(), RelBatchLayout::Broadcast);
    }
}
