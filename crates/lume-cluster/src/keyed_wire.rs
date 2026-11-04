//! Native Worker32 topology. Raw21, host28, Owner31 and global SQL1 are
//! independent format domains; only this deployment enables their composition.
use crate::{
    channel::{Binding, RESERVATION},
    protocol,
};
use lume_application::*;
use lume_core::*;
use lume_engine::keyed_sql_checkpoint::{Decision, Prepared, Role, Round, Spec, TaskParticipant};
use serde::{Deserialize, Serialize};
pub const VERSION: u32 = 32;
fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    pub coordinator_id: String,
    pub parallelism: u16,
    pub participants: Vec<TaskParticipant>,
}
impl Placement {
    pub fn initial(&self, spec: &Spec) -> Result<Round> {
        let r = Round::new(
            1,
            &SnapshotCommand {
                kind: SnapshotKind::Checkpoint,
                correlation_id: None,
            },
            self.coordinator_id.clone(),
            self.parallelism,
            self.participants.clone(),
        );
        r.fingerprint(spec)?;
        Ok(r)
    }
    pub fn matches(&self, r: &Round) -> bool {
        r.coordinator_id == self.coordinator_id
            && r.parallelism == self.parallelism
            && r.participants == self.participants
    }
    pub fn task(&self, spec: &Spec, role: Role) -> Result<usize> {
        spec.roles(self.parallelism)?
            .iter()
            .position(|r| *r == role)
            .ok_or_else(|| error("missing keyed task role"))
    }
    pub fn binding(&self, spec: &Spec, producer: usize, consumer: usize) -> Result<Binding> {
        self.initial(spec)?;
        let p = self
            .participants
            .get(producer)
            .ok_or_else(|| error("unknown keyed producer"))?;
        let c = self
            .participants
            .get(consumer)
            .ok_or_else(|| error("unknown keyed consumer"))?;
        Ok(Binding {
            job_id: spec.job_id.clone(),
            edge_id: format!("keyed-{producer}-{consumer}"),
            coordinator_id: self.coordinator_id.clone(),
            producer_instance: p.worker_instance.clone(),
            producer_attempt: p.attempt_id.clone(),
            consumer_instance: c.worker_instance.clone(),
            consumer_attempt: c.attempt_id.clone(),
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_protocol: Option<u32>,
    pub spec: Spec,
    pub placement: Placement,
    pub task_id: usize,
    pub endpoints: Vec<String>,
    pub directory: String,
    pub restore_from: Option<String>,
}
impl Deployment {
    pub fn source_protocol(spec: &Spec) -> Result<Option<u32>> {
        Ok(spec
            .has_kafka()?
            .then_some(crate::multi_wire::PARTITIONED_RAW_VERSION))
    }
    pub fn raw_protocol(&self) -> u32 {
        self.source_protocol.unwrap_or(21)
    }
    pub fn role(&self) -> Result<Role> {
        self.spec
            .roles(self.placement.parallelism)?
            .get(self.task_id)
            .cloned()
            .ok_or_else(|| error("unknown keyed task"))
    }
    pub fn id(&self, role: Role) -> Result<usize> {
        self.placement.task(&self.spec, role)
    }
    pub fn binding(&self, producer: usize, consumer: usize) -> Result<Binding> {
        self.placement.binding(&self.spec, producer, consumer)
    }
    pub fn stage_input(&self, stage: usize, port: usize) -> Result<(usize, Binding)> {
        let layout = ChangeStages::compile(&self.spec.graph()?)?;
        let input = layout
            .stages
            .get(stage)
            .and_then(|s| s.inputs.get(port))
            .ok_or_else(|| error("unknown keyed stage port"))?;
        let producer = self.id(match input {
            ChangeStageInput::Source(port) => Role::Source { port: *port },
            ChangeStageInput::Stage(stage) => Role::Stage { stage: *stage },
        })?;
        Ok((
            producer,
            self.binding(producer, self.id(Role::Stage { stage })?)?,
        ))
    }
    pub fn output(&self) -> Result<Option<(usize, Binding)>> {
        let graph = self.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let origin = match self.role()? {
            Role::Source { port } => Some(ChangeStageInput::Source(port)),
            Role::Stage { stage } => Some(ChangeStageInput::Stage(stage)),
            Role::Owner { stage, .. } => {
                let id = self.id(Role::Stage { stage })?;
                return Ok(Some((id, self.binding(self.task_id, id)?)));
            }
        };
        for stage in &layout.stages {
            if stage.inputs.iter().any(|p| Some(p) == origin.as_ref()) {
                let id = self.id(Role::Stage { stage: stage.id })?;
                return Ok(Some((id, self.binding(self.task_id, id)?)));
            }
        }
        Ok(None)
    }
    pub fn io_reservation(&self) -> Result<u64> {
        let count = match self.role()? {
            Role::Source { .. } => 1,
            Role::Owner { .. } => 2,
            Role::Stage { stage } => {
                let g = self.spec.graph()?;
                let s = ChangeStages::compile(&g)?.stages[stage].clone();
                s.inputs.len()
                    + 2 * usize::from(
                        self.spec
                            .stage_plan(stage, self.placement.parallelism)?
                            .spec()
                            .layout
                            .parallelism,
                    )
                    + usize::from(self.output()?.is_some())
            }
        };
        let connector = if let Role::Source { port } = self.role()? {
            if matches!(&self.spec.graph()?.ports[port].source,SourcePlan::Table(t) if t.options.get("connector").is_some_and(|s|s=="kafka"))
            {
                // lib queue/fetch/JSON scratch plus the simultaneously live
                // row representation and Arrow batch, beyond the reader budget.
                self.budget()? as u64 + 8 * 1024 * 1024
            } else {
                0
            }
        } else {
            0
        };
        Ok(count as u64 * RESERVATION + connector)
    }
    pub fn budget(&self) -> Result<usize> {
        let cfg = self.spec.config()?;
        let g = self.spec.graph()?;
        let stages = ChangeStages::compile(&g)?.stages.len();
        Ok(match self.role()? {
            Role::Source { .. } => cfg.memory_limit_bytes / g.ports.len() / 16,
            Role::Stage { .. } => cfg.memory_limit_bytes / stages / 2,
            Role::Owner { stage, owner } => self
                .spec
                .stage_plan(stage, self.placement.parallelism)?
                .owner_memory_budget(owner)?,
        })
    }
    pub fn validate_shape(&self) -> Result<()> {
        if self.version != VERSION {
            return Err(error("keyed deployment requires Worker32"));
        }
        self.placement.initial(&self.spec)?;
        self.role()?;
        if !std::path::Path::new(&self.directory).is_absolute() {
            return Err(error("keyed directory must be absolute"));
        }
        if self.source_protocol != Self::source_protocol(&self.spec)? {
            return Err(error(
                "keyed source protocol differs from its frozen Source topology",
            ));
        }

        if self.endpoints.len() != self.placement.participants.len() {
            return Err(error("keyed endpoint vector mismatch"));
        }
        for e in &self.endpoints {
            let u = reqwest::Url::parse(e).map_err(error)?;
            if !matches!(u.scheme(), "http" | "https")
                || u.path() != "/"
                || u.query().is_some()
                || u.fragment().is_some()
                || !u.username().is_empty()
                || u.password().is_some()
            {
                return Err(error("keyed endpoint must be HTTP(S) origin"));
            }
        }
        if self.budget()? < 65536 {
            return Err(error("keyed task budget below 64 KiB"));
        }
        Ok(())
    }
    pub fn url(&self, task: usize, action: &str) -> Result<String> {
        let e = self
            .endpoints
            .get(task)
            .ok_or_else(|| error("unknown keyed endpoint"))?;
        let p = self
            .placement
            .participants
            .get(task)
            .ok_or_else(|| error("unknown keyed peer"))?;
        Ok(format!(
            "{}/rpc/v32/tasks/{}/{action}",
            e.trim_end_matches('/'),
            p.attempt_id
        ))
    }
    pub fn saved_stage(
        &self,
        saved: Option<&Decision>,
        stage: usize,
    ) -> Result<Option<lume_engine::keyed_cut::KeyedStageSnapshot>> {
        saved
            .map(|d| d.relation().map(|s| s.stages[stage].clone()))
            .transpose()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub version: u32,
    pub validating: bool,
    pub ready: bool,
    pub ended: bool,
    pub prepared: Option<Prepared>,
    pub channels: Vec<crate::channel::ChannelStats>,
    pub report: protocol::Receipt,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoundRequest {
    pub identity: protocol::Identity,
    pub round: Round,
}
pub fn capabilities() -> serde_json::Value {
    serde_json::json!({"version":32,"keyed_sql_tasks":true,"admission_version":32,"raw_data_protocol":21,"raw_data_protocols":[21,33],"kafka_partition_cuts":2,"host_data_protocol":28,"owner_data_protocol":31,"snapshot_profile":"sql_keyed_change_stages","snapshot_version":1,"snapshot_versions":[1,2],"plan_wire_versions":[9]})
}
#[cfg(test)]
mod tests {
    use super::*;
    use lume_engine::{change_task_checkpoint::Submission, plan_wire};
    use lume_sql::FlinkSqlFrontend;
    fn deployment(kafka: bool) -> Deployment {
        let mut session = Session::default();
        session.config.parallelism = 3;
        session.config.memory_limit_bytes = 192 * 1024 * 1024;
        let connector = if kafka {
            "'connector'='kafka','topic'='events','properties.bootstrap.servers'='127.0.0.1:1','scan.startup.mode'='earliest-offset','format'='json'"
        } else {
            "'connector'='datagen'"
        };
        let sql = format!(
            "CREATE TABLE a(k BIGINT,v BIGINT) WITH({connector});CREATE TABLE b(k BIGINT,v BIGINT) WITH({connector});WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)"
        );
        let mut plan = None;
        for statement in FlinkSqlFrontend.parse(&sql).unwrap() {
            if let lume_application::Prepared::Plan(p) = session.prepare(statement).unwrap() {
                plan = Some(p);
            }
        }
        let spec = Spec::new(
            "job".into(),
            Submission {
                plan: plan_wire::Plan::encode(&plan.unwrap()).unwrap(),
                sql,
            },
            &session.config,
            8,
            "/planning/output".into(),
        )
        .unwrap();
        let participants = spec
            .roles(3)
            .unwrap()
            .iter()
            .enumerate()
            .map(|(task_id, _)| TaskParticipant {
                task_id,
                worker_instance: "worker".into(),
                attempt_id: format!("a32-{task_id}"),
            })
            .collect::<Vec<_>>();
        Deployment {
            version: 32,
            source_protocol: Deployment::source_protocol(&spec).unwrap(),
            spec,
            task_id: 0,
            endpoints: vec!["http://127.0.0.1:1000".into(); participants.len()],
            placement: Placement {
                coordinator_id: "coordinator".into(),
                parallelism: 3,
                participants,
            },
            directory: "/planning".into(),
            restore_from: None,
        }
    }
    #[test]
    fn raw33_is_canonical_for_kafka_and_legacy_deployment_bytes_omit_the_extension() {
        let file = deployment(false);
        file.validate_shape().unwrap();
        let encoded = serde_json::to_value(&file).unwrap();
        assert!(encoded.get("source_protocol").is_none());
        let mut kafka = deployment(true);
        kafka.validate_shape().unwrap();
        assert_eq!(kafka.source_protocol, Some(33));
        assert_eq!(
            kafka.io_reservation().unwrap() - file.io_reservation().unwrap(),
            kafka.budget().unwrap() as u64 + 8 * 1024 * 1024
        );
        kafka.source_protocol = None;
        assert!(kafka.validate_shape().is_err());
        kafka.source_protocol = Some(21);
        assert!(kafka.validate_shape().is_err());
        let mut file = file;
        file.source_protocol = Some(33);
        assert!(file.validate_shape().is_err());
    }
}
