//! Control journal v1 DTOs; independent of HTTP and checkpoint wire formats.
use crate::{
    journal::valid_id,
    protocol::{Attempt, Failure, Point},
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Diagnostic {
    failure: Failure,
    span: Option<Position>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    offset: usize,
    line: usize,
    column: usize,
}
impl From<&Error> for Diagnostic {
    fn from(e: &Error) -> Self {
        Self {
            failure: e.into(),
            span: e.span.as_ref().map(|p| Position {
                offset: p.offset,
                line: p.line,
                column: p.column,
            }),
        }
    }
}
impl From<Diagnostic> for Error {
    fn from(e: Diagnostic) -> Self {
        let mut error: Error = e.failure.into();
        error.span = e.span.map(|p| Span {
            offset: p.offset,
            line: p.line,
            column: p.column,
        });
        error
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operation {
    revision: u64,
    id: String,
    kind: String,
    state: String,
    job_id: String,
    created_at: u64,
    started_at: Option<u64>,
    finished_at: Option<u64>,
    snapshot_id: Option<u64>,
    snapshot: Option<Point>,
    attempt: Option<Attempt>,
    restore_from: Option<String>,
    outcome: Option<String>,
    job_state: Option<String>,
    error: Option<Diagnostic>,
}
impl From<&ControlOperation> for Operation {
    fn from(op: &ControlOperation) -> Self {
        Self {
            revision: op.revision,
            id: op.id.clone(),
            kind: format!("{:?}", op.kind),
            state: format!("{:?}", op.state),
            job_id: op.job_id.clone(),
            created_at: op.created_at,
            started_at: op.started_at,
            finished_at: op.finished_at,
            snapshot_id: op.snapshot_id,
            snapshot: op.snapshot.as_ref().map(Into::into),
            attempt: op.attempt.as_ref().map(Into::into),
            restore_from: op.restore_from.clone(),
            outcome: op.outcome.map(|o| format!("{o:?}")),
            job_state: op.job_state.map(|s| format!("{s:?}")),
            error: op.error.as_ref().map(Into::into),
        }
    }
}
fn bad() -> Error {
    Error::validation("invalid durable control record")
}
impl Operation {
    pub fn decode(&self) -> Result<ControlOperation> {
        let kind = match self.kind.as_str() {
            "Cancel" => OperationKind::Cancel,
            "Checkpoint" => OperationKind::Checkpoint,
            "Savepoint" => OperationKind::Savepoint,
            "Stop" => OperationKind::Stop,
            "Restore" => OperationKind::Restore,
            _ => return Err(bad()),
        };
        let state = match self.state.as_str() {
            "Accepted" => OperationState::Accepted,
            "Running" => OperationState::Running,
            "Succeeded" => OperationState::Succeeded,
            "Failed" => OperationState::Failed,
            "Cancelled" => OperationState::Cancelled,
            "Superseded" => OperationState::Superseded,
            "RecoveryRequired" => OperationState::RecoveryRequired,
            _ => return Err(bad()),
        };
        let outcome = self
            .outcome
            .as_deref()
            .map(|s| {
                Ok(match s {
                    "SnapshotCreated" => ControlOutcome::SnapshotCreated,
                    "Stopped" => ControlOutcome::Stopped,
                    "Cancelled" => ControlOutcome::Cancelled,
                    "AlreadyTerminal" => ControlOutcome::AlreadyTerminal,
                    "Restored" => ControlOutcome::Restored,
                    "Superseded" => ControlOutcome::Superseded,
                    "Failed" => ControlOutcome::Failed,
                    "RecoveryRequired" => ControlOutcome::RecoveryRequired,
                    _ => return Err(bad()),
                })
            })
            .transpose()?;
        let job_state = self
            .job_state
            .as_deref()
            .map(|s| {
                Ok(match s {
                    "Created" => JobState::Created,
                    "Deploying" => JobState::Deploying,
                    "Running" => JobState::Running,
                    "Recovering" => JobState::Recovering,
                    "Cancelling" => JobState::Cancelling,
                    "Cancelled" => JobState::Cancelled,
                    "Stopped" => JobState::Stopped,
                    "Succeeded" => JobState::Succeeded,
                    "Failed" => JobState::Failed,
                    _ => return Err(bad()),
                })
            })
            .transpose()?;
        let op = ControlOperation {
            revision: self.revision,
            id: self.id.clone(),
            kind,
            state,
            job_id: self.job_id.clone(),
            created_at: self.created_at,
            started_at: self.started_at,
            finished_at: self.finished_at,
            snapshot_id: self.snapshot_id,
            snapshot: self.snapshot.clone().map(Point::decode).transpose()?,
            attempt: self.attempt.clone().map(Attempt::decode).transpose()?,
            restore_from: self.restore_from.clone(),
            outcome,
            job_state,
            error: self.error.clone().map(Into::into),
        };
        if !valid_id(&op.id)
            || !valid_id(&op.job_id)
            || state.terminal() != op.finished_at.is_some()
            || state.terminal() != op.outcome.is_some()
            || state.terminal() != op.job_state.is_some()
            || (kind == OperationKind::Restore) != op.restore_from.is_some()
            || op
                .snapshot
                .as_ref()
                .is_some_and(|p| Some(p.id) != op.snapshot_id)
            || op
                .attempt
                .as_ref()
                .is_some_and(|a| Some(a.id) != op.snapshot_id)
        {
            return Err(bad());
        }
        Ok(op)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Key {
    key: String,
    instance_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    admitted_after: Option<u64>,
    operation: Operation,
    scope: String,
    payload: String,
    origin_instance: String,
    keys: Vec<Key>,
}
impl From<&ControlAdmission> for Entry {
    fn from(a: &ControlAdmission) -> Self {
        Self {
            admitted_after: None,
            operation: (&a.operation).into(),
            scope: a.scope.clone(),
            payload: a.payload.clone(),
            origin_instance: a.origin_instance.clone(),
            keys: a
                .keys
                .iter()
                .map(|k| Key {
                    key: k.key.clone(),
                    instance_id: k.instance_id.clone(),
                })
                .collect(),
        }
    }
}
impl Entry {
    pub fn baseline(&self) -> Option<u64> {
        self.admitted_after
    }
    pub fn set_baseline(&mut self, id: Option<u64>) {
        self.admitted_after = id;
    }
    pub fn id(&self) -> &str {
        &self.operation.id
    }
    pub fn restore_parallelism(&self) -> Result<Option<u16>> {
        let op = self.operation.decode()?;
        if op.kind != OperationKind::Restore {
            return Ok(None);
        }
        restore_payload_parallelism(op.restore_from.as_deref().ok_or_else(bad)?, &self.payload)
    }
    pub fn decode(&self) -> Result<ControlAdmission> {
        let operation = self.operation.decode()?;
        let expected_scope = if operation.kind == OperationKind::Restore {
            "restore".into()
        } else {
            format!("job:{}", operation.job_id)
        };
        let expected_payload = if operation.kind == OperationKind::Restore {
            restore_payload(
                operation.restore_from.as_deref().unwrap(),
                self.restore_parallelism()?,
            )
        } else {
            format!("{:?}", operation.kind)
        };
        if self.scope != expected_scope
            || self.payload != expected_payload
            || !valid_id(&self.origin_instance)
            || self.keys.iter().any(|k| {
                k.key.is_empty()
                    || k.key.len() > 200
                    || !k.key.bytes().all(|b| (33..=126).contains(&b))
                    || !valid_id(&k.instance_id)
            })
        {
            return Err(bad());
        }
        let mut seen = std::collections::BTreeSet::new();
        if self.keys.iter().any(|k| !seen.insert(&k.key)) {
            return Err(bad());
        }
        Ok(ControlAdmission {
            operation,
            scope: self.scope.clone(),
            payload: self.payload.clone(),
            origin_instance: self.origin_instance.clone(),
            keys: self
                .keys
                .iter()
                .map(|k| ControlKey {
                    key: k.key.clone(),
                    instance_id: k.instance_id.clone(),
                })
                .collect(),
        })
    }
    pub fn save(&mut self, op: &ControlOperation) -> Result<bool> {
        let previous = self.operation.decode()?;
        let next = Operation::from(op);
        next.decode()?;
        let same = serde_json::to_vec(&self.operation).ok() == serde_json::to_vec(&next).ok();
        if same {
            return Ok(false);
        }
        if previous.state.terminal()
            || op.revision <= previous.revision
            || op.id != previous.id
            || op.job_id != previous.job_id
            || op.kind != previous.kind
            || op.created_at != previous.created_at
            || op.restore_from != previous.restore_from
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "durable control revision or immutable identity changed",
            ));
        }
        self.operation = next;
        Ok(true)
    }
    pub fn alias(&mut self, key: &ControlKey) -> Result<bool> {
        if let Some(previous) = self.keys.iter().find(|k| k.key == key.key) {
            if previous.instance_id != key.instance_id {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "control key admission instance changed",
                ));
            }
            return Ok(false);
        }
        self.keys.push(Key {
            key: key.key.clone(),
            instance_id: key.instance_id.clone(),
        });
        self.decode()?;
        Ok(true)
    }
}
