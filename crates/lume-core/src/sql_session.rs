//! SQL session lifetime is independent of admitted job and receipt lifetimes.
use crate::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlSessionLease {
    pub created_at: u64,
    pub last_activity_at: u64,
    pub idle_timeout_ms: Option<u64>,
}
impl SqlSessionLease {
    pub fn unlimited(now: u64) -> Self {
        Self {
            created_at: now,
            last_activity_at: now,
            idle_timeout_ms: None,
        }
    }
    pub fn validate(&self) -> Result<()> {
        if self.created_at > self.last_activity_at || self.idle_timeout_ms == Some(0) {
            return Err(Error::validation("invalid SQL session lease"));
        }
        Ok(())
    }
    pub fn expires_at(&self) -> Option<u64> {
        self.idle_timeout_ms
            .map(|ms| self.last_activity_at.saturating_add(ms))
    }
    pub fn expired(&self, now: u64) -> bool {
        self.expires_at().is_some_and(|deadline| now >= deadline)
    }
    pub fn touch(&mut self, now: u64) {
        self.last_activity_at = self.last_activity_at.max(now);
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlSessionCloseReason {
    Manual,
    IdleTimeout,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedSqlSession {
    pub id: String,
    pub lease: SqlSessionLease,
    pub closed_at: u64,
    pub reason: SqlSessionCloseReason,
}
impl ClosedSqlSession {
    pub fn validate(&self) -> Result<()> {
        self.lease.validate()?;
        if self.id.is_empty()
            || self.closed_at < self.lease.last_activity_at
            || self.reason == SqlSessionCloseReason::IdleTimeout
                && !self.lease.expired(self.closed_at)
        {
            return Err(Error::validation("invalid closed SQL session"));
        }
        Ok(())
    }
}
