use crate::{Error, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationKind {
    Sql,
    Cancel,
    Checkpoint,
    Savepoint,
    Stop,
    Restore,
}
impl OperationKind {
    pub fn snapshot(self) -> bool {
        matches!(self, Self::Checkpoint | Self::Savepoint | Self::Stop)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationState {
    Accepted,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Superseded,
    RecoveryRequired,
}
impl OperationState {
    pub fn terminal(self) -> bool {
        !matches!(self, Self::Accepted | Self::Running)
    }
    pub fn transition(self, next: Self) -> Result<Self> {
        let allowed = match self {
            Self::Accepted => matches!(
                next,
                Self::Running
                    | Self::Succeeded
                    | Self::Failed
                    | Self::Cancelled
                    | Self::Superseded
                    | Self::RecoveryRequired
            ),
            Self::Running => next.terminal(),
            _ => false,
        };
        if allowed {
            Ok(next)
        } else {
            Err(Error::validation(format!(
                "invalid operation transition {self:?} -> {next:?}"
            )))
        }
    }
}
