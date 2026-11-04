//! SQL registry wire v2 (with strict v1 migration). Frozen statement results and execution specifications;
//! recovery never reparses or reruns the SQL text.
use crate::{
    client::{absolute, normalize},
    control_wire::Diagnostic,
    journal::{self, io, valid_id},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{checkpoint::StateConfigWire, wire::v1};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
const LIMIT: u64 = 32 * 1024 * 1024;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionWire {
    tables: Vec<v1::Table>,
    config: v1::SessionConfig,
    state: StateConfigWire,
}
impl SessionWire {
    pub fn encode(session: &Session) -> Result<Self> {
        let mut tables = vec![];
        for table in session.catalog.tables() {
            let mut table = table.clone();
            if table
                .options
                .get("connector")
                .is_some_and(|c| c == "filesystem")
                && let Some(path) = table.options.get("path")
            {
                table.options.insert("path".into(), absolute(path)?);
            }
            tables.push((&table).into());
        }
        let mut config = session.config.clone();
        config.state.local_directory = config
            .state
            .local_directory
            .as_deref()
            .map(absolute)
            .transpose()?;
        Ok(Self {
            tables,
            config: (&config).into(),
            state: (&config.state).into(),
        })
    }
    pub fn decode(&self) -> Result<Session> {
        let mut config: SessionConfig = self.config.clone().into();
        config.state = self.state.decode()?;
        if config.parallelism == 0
            || config.memory_limit_bytes == 0
            || !matches!(
                config.timezone.as_str(),
                "UTC" | "Asia/Shanghai" | "+00:00" | "+08:00"
            )
            || config.checkpoint_interval_ms == Some(0)
        {
            return Err(Error::validation(
                "invalid durable SQL session configuration",
            ));
        }
        let mut catalog = Catalog::default();
        for table in &self.tables {
            let table: Table = table.clone().into();
            validate_table(&table)?;
            catalog.create(table, false)?;
        }
        Ok(Session { catalog, config })
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum ResultWire {
    Ack(String),
    Data {
        schema: v1::Schema,
        rows: Vec<Vec<v1::Value>>,
    },
    Explain(Box<v1::PhysicalPlan>),
    ExecutionExplain(Box<crate::explain_wire::Explained>),
}
impl TryFrom<&StatementResult> for ResultWire {
    type Error = Error;
    fn try_from(r: &StatementResult) -> Result<Self> {
        Ok(match r {
            StatementResult::Acknowledged(s) => Self::Ack(s.clone()),
            StatementResult::Data { schema, rows } => Self::Data {
                schema: schema.iter().map(Into::into).collect(),
                rows: rows
                    .iter()
                    .map(|r| r.iter().map(Into::into).collect())
                    .collect(),
            },
            StatementResult::Explain(p) => Self::Explain(Box::new(p.as_ref().try_into()?)),
            StatementResult::ExecutionExplain(p) => {
                Self::ExecutionExplain(Box::new(crate::explain_wire::Explained::encode(p)?))
            }
        })
    }
}
impl ResultWire {
    fn decode(&self) -> Result<StatementResult> {
        Ok(match self {
            Self::Ack(s) => StatementResult::Acknowledged(s.clone()),
            Self::Data { schema, rows } => StatementResult::Data {
                schema: schema.iter().cloned().map(Into::into).collect(),
                rows: rows
                    .iter()
                    .map(|r| r.iter().cloned().map(Into::into).collect())
                    .collect(),
            },
            Self::Explain(p) => StatementResult::Explain(Box::new(p.as_ref().clone().into())),
            Self::ExecutionExplain(p) => StatementResult::ExecutionExplain(Box::new(p.decode()?)),
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Execution {
    plan: lume_engine::plan_wire::Plan,
    config: v1::SessionConfig,
    state: StateConfigWire,
    job: String,
    root: String,
    sql: String,
    retention: usize,
    created_at: u64,
    attempts: u16,
    delay_ms: u64,
}
impl Execution {
    fn encode(e: &SqlExecution) -> Result<Self> {
        if e.context.restore_from.is_some() {
            return Err(Error::validation(
                "SQL submission cannot admit a Restore execution",
            ));
        }
        let (plan, config, context) = normalize(&e.plan, &e.config, &e.context)?;
        let plan = lume_engine::checkpoint::durable_plan(&plan)?;
        let root =
            std::fs::canonicalize(context.checkpoint_root.as_deref().ok_or_else(|| {
                Error::validation("durable SQL execution requires checkpoint root")
            })?)
            .map_err(io)?;
        Ok(Self {
            plan: (&plan).try_into()?,
            config: (&config).into(),
            state: (&config.state).into(),
            job: context.job_id,
            root: root.to_string_lossy().into_owned(),
            sql: context.sql,
            retention: context.retention.periodic.get(),
            created_at: e.created_at,
            attempts: e.policy.attempts,
            delay_ms: e.policy.delay_ms,
        })
    }
    pub fn decode(&self) -> Result<SqlExecution> {
        self.decode_for(false)
    }
    pub fn decode_for(&self, keyed: bool) -> Result<SqlExecution> {
        let mut config: SessionConfig = self.config.clone().into();
        config.state = self.state.decode()?;
        let plan: PhysicalPlan = self.plan.clone().decode()?;
        if !valid_id(&self.job)
            || !Path::new(&self.root).is_absolute()
            || !(1..=1000).contains(&self.retention)
            || self.attempts > 100
            || self.delay_ms > 600000
            || if keyed {
                !(1..=32).contains(&config.parallelism)
            } else {
                config.parallelism != 1
            }
            || config.mode != plan.mode
            || config.memory_limit_bytes == 0
        {
            return Err(Error::validation("invalid SQL execution specification"));
        }
        Ok(SqlExecution {
            plan,
            config,
            context: ExecutionContext {
                job_id: self.job.clone(),
                checkpoint_root: Some(self.root.clone()),
                sql: self.sql.clone(),
                retention: CheckpointRetention {
                    periodic: std::num::NonZeroUsize::new(self.retention).unwrap(),
                },
                restore_from: None,
            },
            created_at: self.created_at,
            policy: RestartPolicy {
                attempts: self.attempts,
                delay_ms: self.delay_ms,
            },
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub published: bool,
    pub session: String,
    sql: String,
    key: Option<String>,
    origin: String,
    id: String,
    jobs: Vec<String>,
    results: Vec<ResultWire>,
    error: Option<Diagnostic>,
    pub executions: Vec<Execution>,
}
impl Entry {
    pub fn encode(t: &SqlTransaction) -> Result<Self> {
        let r = &t.record;
        Ok(Self {
            published: false,
            session: r.session_id.clone(),
            sql: r.sql.clone(),
            key: r.key.clone(),
            origin: r.origin_instance.clone(),
            id: r.submission.id.clone(),
            jobs: r.submission.job_ids.clone(),
            results: r
                .submission
                .results
                .iter()
                .map(TryInto::try_into)
                .collect::<Result<_>>()?,
            error: r.submission.error.as_ref().map(Into::into),
            executions: t
                .executions
                .iter()
                .map(Execution::encode)
                .collect::<Result<_>>()?,
        })
    }
    pub fn decode(&self) -> Result<SqlRecord> {
        if !valid_id(&self.session)
            || !valid_id(&self.id)
            || !valid_id(&self.origin)
            || self.key.as_ref().is_some_and(|k| {
                k.is_empty() || k.len() > 200 || !k.bytes().all(|b| (33..=126).contains(&b))
            })
        {
            return Err(Error::validation("invalid SQL admission identity"));
        }
        if self.jobs
            != self
                .executions
                .iter()
                .map(|e| e.job.clone())
                .collect::<Vec<_>>()
            || self.executions.iter().any(|e| e.sql != self.sql)
        {
            return Err(Error::validation(
                "SQL receipt and admitted executions differ",
            ));
        }
        Ok(SqlRecord {
            session_id: self.session.clone(),
            sql: self.sql.clone(),
            key: self.key.clone(),
            origin_instance: self.origin.clone(),
            submission: Submission {
                id: self.id.clone(),
                job_ids: self.jobs.clone(),
                results: self
                    .results
                    .iter()
                    .map(ResultWire::decode)
                    .collect::<Result<_>>()?,
                error: self.error.clone().map(Into::into),
            },
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LeaseWire {
    created_at: u64,
    last_activity_at: u64,
    idle_timeout_ms: Option<u64>,
}
impl From<&SqlSessionLease> for LeaseWire {
    fn from(v: &SqlSessionLease) -> Self {
        Self {
            created_at: v.created_at,
            last_activity_at: v.last_activity_at,
            idle_timeout_ms: v.idle_timeout_ms,
        }
    }
}
impl LeaseWire {
    pub fn decode(&self) -> Result<SqlSessionLease> {
        let lease = SqlSessionLease {
            created_at: self.created_at,
            last_activity_at: self.last_activity_at,
            idle_timeout_ms: self.idle_timeout_ms,
        };
        lease.validate()?;
        Ok(lease)
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CloseReason {
    Manual,
    IdleTimeout,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClosedWire {
    lease: LeaseWire,
    closed_at: u64,
    reason: CloseReason,
}
impl From<&ClosedSqlSession> for ClosedWire {
    fn from(c: &ClosedSqlSession) -> Self {
        Self {
            lease: (&c.lease).into(),
            closed_at: c.closed_at,
            reason: match c.reason {
                SqlSessionCloseReason::Manual => CloseReason::Manual,
                SqlSessionCloseReason::IdleTimeout => CloseReason::IdleTimeout,
            },
        }
    }
}
impl ClosedWire {
    fn decode(&self, id: &str) -> Result<ClosedSqlSession> {
        let c = ClosedSqlSession {
            id: id.into(),
            lease: self.lease.decode()?,
            closed_at: self.closed_at,
            reason: match self.reason {
                CloseReason::Manual => SqlSessionCloseReason::Manual,
                CloseReason::IdleTimeout => SqlSessionCloseReason::IdleTimeout,
            },
        };
        c.validate()?;
        Ok(c)
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Registry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_layout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_profile: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_groups: Option<u16>,
    pub sessions: BTreeMap<String, SessionWire>,
    pub entries: Vec<Entry>,
    pub leases: BTreeMap<String, LeaseWire>,
    pub closed_sessions: BTreeMap<String, ClosedWire>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyRegistry {
    sessions: BTreeMap<String, SessionWire>,
    entries: Vec<Entry>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    version: u32,
    sha256: String,
    registry: Box<serde_json::value::RawValue>,
}
#[derive(Serialize)]
struct Envelope {
    version: u32,
    sha256: String,
    registry: Registry,
}
fn digest<T: Serialize>(value: &T) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(value).map_err(io)?)
    ))
}
impl Registry {
    pub fn read(root: &Path) -> Result<Self> {
        let path = root.join("sql-registry.json");
        if !path.try_exists().map_err(io)? {
            return Ok(Self::default());
        }
        let envelope: Header = serde_json::from_slice(&journal::read(&path, LIMIT)?).map_err(io)?;
        let registry = match envelope.version {
            1 => {
                let legacy: LegacyRegistry =
                    serde_json::from_str(envelope.registry.get()).map_err(io)?;
                if envelope.sha256 != digest(&legacy)? {
                    return Err(Error::validation("SQL registry checksum mismatch"));
                }
                let leases = legacy
                    .sessions
                    .keys()
                    .map(|id| (id.clone(), (&SqlSessionLease::unlimited(0)).into()))
                    .collect();
                Self {
                    execution_layout: None,
                    admission_profile: None,
                    key_groups: None,
                    sessions: legacy.sessions,
                    entries: legacy.entries,
                    leases,
                    closed_sessions: BTreeMap::new(),
                }
            }
            2..=7 => {
                let registry: Self = serde_json::from_str(envelope.registry.get()).map_err(io)?;
                if envelope.sha256
                    != if envelope.version == 7 {
                        digest(&(7u32, "ticketed_keyed_sql", &registry))?
                    } else if envelope.version == 6 {
                        digest(&(6u32, "ticketed_sql_change_stages", &registry))?
                    } else if envelope.version == 5 {
                        digest(&(5u32, "sql_change_stages", &registry))?
                    } else if envelope.version == 4 {
                        digest(&(4u32, "sql_change_task", &registry))?
                    } else {
                        digest(&registry)?
                    }
                {
                    return Err(Error::validation("SQL registry checksum mismatch"));
                }
                registry
            }
            _ => return Err(Error::validation("unknown SQL registry version")),
        };
        if if envelope.version == 7 {
            registry.execution_layout.as_deref() != Some("keyed_stages")
                || registry.admission_profile != Some(32)
                || registry.key_groups.is_none()
        } else {
            (envelope.version >= 5)
                != (registry.execution_layout.as_deref() == Some("change_stages"))
                || (envelope.version == 6) != (registry.admission_profile == Some(30))
                || envelope.version < 6 && registry.admission_profile.is_some()
                || registry.key_groups.is_some()
        } {
            return Err(Error::validation(
                "SQL registry version/layout/admission mismatch",
            ));
        }
        if envelope.version < 3 && registry.has_execution_explanation() {
            return Err(Error::validation(
                "execution explanation requires SQL registry v3",
            ));
        }
        if envelope.version < 4 && registry.has_change_execution() {
            return Err(Error::validation(
                "Plan9 executions require SQL registry v4",
            ));
        }
        registry.decode()?;
        Ok(registry)
    }
    fn has_execution_explanation(&self) -> bool {
        self.entries.iter().any(|e| {
            e.results
                .iter()
                .any(|r| matches!(r, ResultWire::ExecutionExplain(_)))
        })
    }
    fn has_change_execution(&self) -> bool {
        self.entries.iter().any(|e| {
            e.executions
                .iter()
                .any(|x| matches!(x.plan, lume_engine::plan_wire::Plan::V9(_)))
        })
    }
    pub fn write(&self, root: &Path, sequence: u64) -> Result<()> {
        let bytes = serde_json::to_vec(&Envelope {
            version: if self.execution_layout.as_deref() == Some("keyed_stages") {
                7
            } else if self.admission_profile == Some(30) {
                6
            } else if self.execution_layout.is_some() {
                5
            } else if self.has_change_execution() {
                4
            } else if self.has_execution_explanation() {
                3
            } else {
                2
            },
            sha256: if self.execution_layout.as_deref() == Some("keyed_stages") {
                digest(&(7u32, "ticketed_keyed_sql", self))?
            } else if self.admission_profile == Some(30) {
                digest(&(6u32, "ticketed_sql_change_stages", self))?
            } else if self.execution_layout.is_some() {
                digest(&(5u32, "sql_change_stages", self))?
            } else if self.has_change_execution() {
                digest(&(4u32, "sql_change_task", self))?
            } else {
                digest(self)?
            },
            registry: self.clone(),
        })
        .map_err(io)?;
        if bytes.len() as u64 > LIMIT {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "SQL registry exceeds encoding limit",
            ));
        }
        journal::replace(root, "sql-registry.json", &bytes, sequence)
    }
    pub fn decode(&self) -> Result<SqlRegistry> {
        let keyed = self.execution_layout.as_deref() == Some("keyed_stages");
        if keyed {
            if self.admission_profile != Some(32) {
                return Err(Error::validation("invalid keyed SQL admission profile"));
            }
            KeyGroupLayout::new(
                self.key_groups
                    .ok_or_else(|| Error::validation("missing SQL key groups"))?,
                1,
            )?;
        } else if self.key_groups.is_some()
            || self.admission_profile.is_some()
                && (self.admission_profile != Some(30)
                    || self.execution_layout.as_deref() != Some("change_stages"))
        {
            return Err(Error::validation("invalid SQL admission profile"));
        }
        if self
            .execution_layout
            .as_deref()
            .is_some_and(|l| !matches!(l, "change_stages" | "keyed_stages"))
        {
            return Err(Error::validation("unknown SQL registry layout"));
        }
        if self.sessions.len() > 512
            || self.closed_sessions.len() > 4096
            || self.entries.len() > 4096
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "SQL registry capacity reached",
            ));
        }
        if self.sessions.keys().ne(self.leases.keys()) {
            return Err(Error::validation(
                "SQL session leases do not match active catalogs",
            ));
        }
        let mut records = vec![];
        let mut ids = BTreeSet::new();
        let mut keys = BTreeSet::new();
        let mut jobs = BTreeSet::new();
        let mut sessions = vec![];
        let mut closed_sessions = vec![];
        for (id, session) in &self.sessions {
            if !valid_id(id) || self.closed_sessions.contains_key(id) {
                return Err(Error::validation(
                    "invalid or duplicate SQL session identity",
                ));
            }
            sessions.push((id.clone(), session.decode()?, self.leases[id].decode()?));
        }
        for (id, closed) in &self.closed_sessions {
            if !valid_id(id) {
                return Err(Error::validation("invalid closed SQL session identity"));
            }
            closed_sessions.push(closed.decode(id)?);
        }
        for entry in &self.entries {
            let record = entry.decode()?;
            if !(self.sessions.contains_key(&record.session_id)
                || self.closed_sessions.contains_key(&record.session_id))
                || !ids.insert(record.submission.id.clone())
                || record
                    .key
                    .as_ref()
                    .is_some_and(|key| !keys.insert((record.session_id.clone(), key.clone())))
            {
                return Err(Error::validation("duplicate or foreign SQL receipt/key"));
            }
            for execution in &entry.executions {
                let execution = if keyed {
                    execution.decode_for(true)?
                } else {
                    execution.decode()?
                };
                if keyed {
                    KeyGroupLayout::new(
                        self.key_groups.unwrap(),
                        execution.config.parallelism as u16,
                    )?;
                }
                if self.execution_layout.is_some() && !execution.plan.is_streaming_changes() {
                    return Err(Error::validation(
                        "staged SQL registry contains a non-changing execution",
                    ));
                }
                if !jobs.insert(execution.context.job_id) {
                    return Err(Error::validation("duplicate SQL job identity"));
                }
            }
            records.push(record);
        }
        Ok(SqlRegistry {
            sessions,
            closed_sessions,
            records,
        })
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    #[test]
    fn plan9_sql_transaction_requires_v4_even_before_job_publication() {
        let tmp = Temp::new();
        let mut session = Session::default();
        let sql = "SELECT a.k,b.k FROM (VALUES(1)) a(k) FULL JOIN (VALUES(2)) b(k) ON a.k=b.k";
        let Prepared::Plan(plan) = session
            .prepare(lume_sql::FlinkSqlFrontend.parse(sql).unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        let mut registry = Registry::default();
        registry
            .sessions
            .insert("session".into(), SessionWire::encode(&session).unwrap());
        registry
            .leases
            .insert("session".into(), (&SqlSessionLease::unlimited(0)).into());
        registry.entries.push(Entry {
            published: false,
            session: "session".into(),
            sql: sql.into(),
            key: Some("retry-key".into()),
            origin: "owner".into(),
            id: "operation".into(),
            jobs: vec!["job".into()],
            results: vec![],
            error: None,
            executions: vec![
                Execution::encode(&SqlExecution {
                    plan,
                    config: session.config,
                    context: ExecutionContext {
                        job_id: "job".into(),
                        checkpoint_root: Some(tmp.0.to_string_lossy().into_owned()),
                        sql: sql.into(),
                        ..Default::default()
                    },
                    created_at: 42,
                    policy: RestartPolicy::default(),
                })
                .unwrap(),
            ],
        });
        registry.write(&tmp.0, 1).unwrap();
        let location = tmp.0.join("sql-registry.json");
        let original = std::fs::read(&location).unwrap();
        let mut envelope: serde_json::Value = serde_json::from_slice(&original).unwrap();
        assert_eq!(envelope["version"], 4);
        assert!(!Registry::read(&tmp.0).unwrap().entries[0].published);
        for version in [2, 3] {
            envelope["version"] = version.into();
            envelope["sha256"] = digest(&registry).unwrap().into();
            std::fs::write(&location, serde_json::to_vec(&envelope).unwrap()).unwrap();
            let error = Registry::read(&tmp.0).err().unwrap();
            assert!(
                error.message.contains("require SQL registry v4"),
                "{version}: {error:?}"
            );
        }
        std::fs::write(location, original).unwrap();
        assert_eq!(Registry::read(&tmp.0).unwrap().entries.len(), 1);
    }
    struct Temp(std::path::PathBuf);
    impl Temp {
        fn new() -> Self {
            static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "lume-session-wire-{}-{}",
                std::process::id(),
                N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn v3_freezes_explanation_receipts_and_rejects_checksum_valid_v2_relabels() {
        let tmp = Temp::new();
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let statement = lume_sql::FlinkSqlFrontend
            .parse("SELECT 1 AS n")
            .unwrap()
            .remove(0);
        let Prepared::Plan(plan) = session.prepare(statement).unwrap() else {
            panic!("plan")
        };
        let explanation = ExplainedPlan {
            execution: ExecutionExplanation::single(&plan, &session.config, "single_task"),
            plan,
        };
        let mut registry = Registry::default();
        registry
            .sessions
            .insert("session".into(), SessionWire::encode(&session).unwrap());
        registry
            .leases
            .insert("session".into(), (&SqlSessionLease::unlimited(0)).into());
        registry.entries.push(Entry {
            published: true,
            session: "session".into(),
            sql: "EXPLAIN SELECT 1".into(),
            key: Some("original-key".into()),
            origin: "origin".into(),
            id: "operation".into(),
            jobs: vec![],
            results: vec![
                ResultWire::try_from(&StatementResult::ExecutionExplain(Box::new(explanation)))
                    .unwrap(),
            ],
            error: None,
            executions: vec![],
        });
        registry.write(&tmp.0, 1).unwrap();
        let bytes = std::fs::read(tmp.0.join("sql-registry.json")).unwrap();
        let mut header: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(header["version"], 3);
        let loaded = Registry::read(&tmp.0).unwrap().decode().unwrap();
        assert!(matches!(
            loaded.records[0].submission.results[0],
            StatementResult::ExecutionExplain(_)
        ));
        header["version"] = 2.into();
        std::fs::write(
            tmp.0.join("sql-registry.json"),
            serde_json::to_vec(&header).unwrap(),
        )
        .unwrap();
        assert!(
            Registry::read(&tmp.0)
                .err()
                .unwrap()
                .message
                .contains("requires SQL registry v3")
        );
    }
    #[test]
    fn v1_migrates_without_an_invented_expiry_and_v2_rejects_relabels_or_inconsistent_lifetimes() {
        let tmp = Temp::new();
        let mut sessions = BTreeMap::new();
        sessions.insert(
            "legacy-session".into(),
            SessionWire::encode(&Session::default()).unwrap(),
        );
        let legacy = LegacyRegistry {
            sessions,
            entries: vec![],
        };
        let bytes = serde_json::to_vec(
            &serde_json::json!({"version":1,"sha256":digest(&legacy).unwrap(),"registry":legacy}),
        )
        .unwrap();
        std::fs::write(tmp.0.join("sql-registry.json"), bytes).unwrap();
        let mut loaded = Registry::read(&tmp.0).unwrap();
        assert_eq!(
            loaded.decode().unwrap().sessions[0].2,
            SqlSessionLease::unlimited(0)
        );
        loaded.write(&tmp.0, 1).unwrap();
        let bytes = std::fs::read(tmp.0.join("sql-registry.json")).unwrap();
        let mut header: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        header["version"] = 1.into();
        std::fs::write(
            tmp.0.join("sql-registry.json"),
            serde_json::to_vec(&header).unwrap(),
        )
        .unwrap();
        assert!(Registry::read(&tmp.0).is_err());
        loaded.leases.get_mut("legacy-session").unwrap().created_at = 1;
        loaded.write(&tmp.0, 2).unwrap();
        assert!(Registry::read(&tmp.0).is_err());
        loaded.leases.get_mut("legacy-session").unwrap().created_at = 0;
        loaded
            .leases
            .get_mut("legacy-session")
            .unwrap()
            .idle_timeout_ms = Some(0);
        loaded.write(&tmp.0, 3).unwrap();
        assert!(Registry::read(&tmp.0).is_err());
        loaded
            .leases
            .get_mut("legacy-session")
            .unwrap()
            .idle_timeout_ms = None;
        let c = ClosedSqlSession {
            id: "legacy-session".into(),
            lease: SqlSessionLease::unlimited(0),
            closed_at: 42,
            reason: SqlSessionCloseReason::Manual,
        };
        loaded.closed_sessions.insert(c.id.clone(), (&c).into());
        loaded.write(&tmp.0, 4).unwrap();
        assert!(Registry::read(&tmp.0).is_err());
    }
}
