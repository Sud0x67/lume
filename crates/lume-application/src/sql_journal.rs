//! Durable workbench port; no network, filesystem or serialization types.
use crate::*;
use lume_core::*;
#[derive(Clone)]
pub struct SqlRecord {
    pub session_id: String,
    pub sql: String,
    pub key: Option<String>,
    pub origin_instance: String,
    pub submission: Submission,
}
#[derive(Clone)]
pub struct SqlExecution {
    pub plan: PhysicalPlan,
    pub config: SessionConfig,
    pub context: ExecutionContext,
    pub created_at: u64,
    pub policy: RestartPolicy,
}
pub struct SqlTransaction {
    pub record: SqlRecord,
    pub session: Session,
    pub lease: SqlSessionLease,
    pub executions: Vec<SqlExecution>,
}
#[derive(Default)]
pub struct SqlRegistry {
    pub sessions: Vec<(String, Session, SqlSessionLease)>,
    pub closed_sessions: Vec<ClosedSqlSession>,
    pub records: Vec<SqlRecord>,
}
pub struct SqlSessionClosure {
    pub close: Vec<ClosedSqlSession>,
    /// Only unreferenced tombstones may be forgotten. Receipt identities live on.
    pub forget: Vec<String>,
}
#[derive(Clone)]
pub struct SqlSessionView {
    pub id: String,
    pub lease: SqlSessionLease,
    pub closed: Option<ClosedSqlSession>,
    pub session: Option<Session>,
}
pub trait SqlJournal: Send + Sync {
    /// Return the canonical session after durably publishing it.
    fn create_session(
        &self,
        id: &str,
        session: &Session,
        lease: &SqlSessionLease,
    ) -> Result<Session>;
    /// Publish the complete script result and session, and admit every frozen
    /// execution before returning. No execution may run before this succeeds.
    fn commit(&self, transaction: &SqlTransaction) -> Result<Session>;
    /// Atomically remove catalogs and publish closure facts before memory changes.
    fn close_sessions(&self, closure: &SqlSessionClosure) -> Result<()>;
    fn recover(&self) -> Result<SqlRegistry>;
}
