//! Bounded capabilities, not task slots. Dropping a ticket permanently invalidates
//! its canonical attempt ID; reissuing a request can only mint a different ID.
use crate::{
    admission_wire::{self as wire, Prepare},
    protocol::{Identity, LEASE_MS},
};
use lume_core::*;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::Mutex,
    time::{Duration, Instant},
};
struct Entry {
    request: Prepare,
    hash: [u8; 32],
    deployment: Option<[u8; 32]>,
    renewed: Instant,
}

struct State {
    sequence: u64,
    tickets: BTreeMap<String, Entry>,
    requests: BTreeMap<(String, String), String>,
}
pub(crate) struct Ledger {
    state: Mutex<State>,
}
fn conflict(message: &str) -> Error {
    Error::new(ErrorCode::Conflict, message)
}
fn valid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 200
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}
impl Ledger {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                sequence: 0,
                tickets: BTreeMap::new(),
                requests: BTreeMap::new(),
            }),
        }
    }
    pub fn prepare(&self, r: Prepare) -> Result<wire::Ticket> {
        if !matches!(r.version, 30 | 32)
            || !valid(&r.identity.worker_instance)
            || !valid(&r.identity.coordinator_id)
            || !valid(&r.request_id)
            || !valid(&r.job_id)
            || r.task_id >= 4096
            || r.spec_sha256.len() != 64
            || !r
                .spec_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::validation("invalid admission30 request identity"));
        }
        let hash: [u8; 32] =
            Sha256::digest(serde_json::to_vec(&r).map_err(|e| Error::validation(e.to_string()))?)
                .into();
        let mut s = self.state.lock().unwrap();
        let key = (r.identity.coordinator_id.clone(), r.request_id.clone());
        if let Some(id) = s.requests.get(&key) {
            let e = &s.tickets[id];
            if e.hash != hash || e.renewed.elapsed() >= Duration::from_millis(LEASE_MS) {
                return Err(conflict("admission request changed or expired"));
            }
            return Ok(wire::Ticket {
                version: r.version,
                attempt_id: id.clone(),
            });
        }
        if s.tickets.len() >= wire::CAPACITY {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "Worker admission ticket capacity exhausted",
            ));
        }
        s.sequence = s
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::validation("admission sequence exhausted"))?;
        let id = format!(
            "a{}-{:x}",
            r.version,
            Sha256::digest(
                serde_json::to_vec(&(
                    r.version,
                    "worker_admission",
                    &r.identity.worker_instance,
                    s.sequence
                ))
                .map_err(|e| Error::validation(e.to_string()))?
            )
        );
        let version = r.version;
        s.requests.insert(key, id.clone());
        s.tickets.insert(
            id.clone(),
            Entry {
                request: r,
                hash,
                deployment: None,
                renewed: Instant::now(),
            },
        );
        Ok(wire::Ticket {
            version,
            attempt_id: id,
        })
    }
    /// The final identity check and insertion into the real task table share this
    /// lock with retirement. Validation is performed later by the reserved task.
    pub fn admit<T>(
        &self,
        d: &crate::stage_wire::Deployment,
        hash: [u8; 32],
        admit: impl FnOnce(bool) -> Result<T>,
    ) -> Result<T> {
        let p = d
            .placement
            .participants
            .get(d.task_id)
            .ok_or_else(|| Error::validation("unknown admission task"))?;
        let expected = Prepare {
            version: 30,
            identity: Identity {
                worker_instance: p.worker_instance.clone(),
                coordinator_id: d.placement.coordinator_id.clone(),
            },
            request_id: String::new(),
            job_id: d.spec.job_id.clone(),
            task_id: d.task_id,
            spec_sha256: d.spec.fingerprint()?,
        };
        self.admit_request(&p.attempt_id, &expected, hash, admit)
    }
    pub fn admit_keyed<T>(
        &self,
        d: &crate::keyed_wire::Deployment,
        hash: [u8; 32],
        admit: impl FnOnce(bool) -> Result<T>,
    ) -> Result<T> {
        let p = d
            .placement
            .participants
            .get(d.task_id)
            .ok_or_else(|| Error::validation("unknown keyed admission task"))?;
        let expected = Prepare {
            version: 32,
            identity: Identity {
                worker_instance: p.worker_instance.clone(),
                coordinator_id: d.placement.coordinator_id.clone(),
            },
            request_id: String::new(),
            job_id: d.spec.job_id.clone(),
            task_id: d.task_id,
            spec_sha256: d.spec.fingerprint()?,
        };
        self.admit_request(&p.attempt_id, &expected, hash, admit)
    }
    fn admit_request<T>(
        &self,
        attempt: &str,
        expected: &Prepare,
        hash: [u8; 32],
        admit: impl FnOnce(bool) -> Result<T>,
    ) -> Result<T> {
        let mut s = self.state.lock().unwrap();
        let e = s
            .tickets
            .get_mut(attempt)
            .ok_or_else(|| conflict("admission ticket is absent or retired"))?;
        if e.renewed.elapsed() >= Duration::from_millis(LEASE_MS) {
            return Err(conflict("admission ticket expired"));
        }
        if e.request.version != expected.version
            || e.request.identity.worker_instance != expected.identity.worker_instance
            || e.request.identity.coordinator_id != expected.identity.coordinator_id
            || e.request.task_id != expected.task_id
            || e.request.job_id != expected.job_id
            || e.request.spec_sha256 != expected.spec_sha256
        {
            return Err(Error::validation(
                "admission ticket does not bind this task/specification",
            ));
        }
        if e.deployment.is_some_and(|old| old != hash) {
            return Err(Error::validation("admission ticket deployment changed"));
        }
        let result = admit(e.deployment.is_some())?;
        e.deployment = Some(hash);
        e.renewed = Instant::now();
        Ok(result)
    }
    pub fn live(&self, id: &str, identity: &Identity) -> Result<()> {
        let s = self.state.lock().unwrap();
        let e = s
            .tickets
            .get(id)
            .ok_or_else(|| conflict("admission ticket is absent or retired"))?;
        if e.renewed.elapsed() >= Duration::from_millis(LEASE_MS) {
            return Err(conflict("admission ticket expired"));
        }
        if e.request.identity.worker_instance != identity.worker_instance
            || e.request.identity.coordinator_id != identity.coordinator_id
        {
            return Err(conflict("admission ticket belongs to another owner"));
        }
        Ok(())
    }
    pub fn retire(&self, id: &str, identity: &Identity) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if let Some(e) = s.tickets.get(id)
            && (e.request.identity.worker_instance != identity.worker_instance
                || e.request.identity.coordinator_id != identity.coordinator_id)
        {
            return Err(conflict("admission ticket belongs to another owner"));
        }
        Self::remove(&mut s, id);
        Ok(())
    }
    pub fn renew(&self, ids: &[String], identity: &Identity) -> Result<Vec<String>> {
        let mut s = self.state.lock().unwrap();
        if ids.iter().filter_map(|id| s.tickets.get(id)).any(|e| {
            e.request.identity.worker_instance != identity.worker_instance
                || e.request.identity.coordinator_id != identity.coordinator_id
        }) {
            return Err(conflict("admission heartbeat belongs to another owner"));
        }
        let mut renewed = Vec::new();
        for id in ids {
            if let Some(e) = s.tickets.get_mut(id)
                && e.renewed.elapsed() < Duration::from_millis(LEASE_MS)
            {
                e.renewed = Instant::now();
                renewed.push(id.clone());
            }
        }
        Ok(renewed)
    }
    pub fn reap(&self) -> Vec<(String, Identity)> {
        let mut s = self.state.lock().unwrap();
        let expired = s
            .tickets
            .iter()
            .filter(|(_, e)| e.renewed.elapsed() >= Duration::from_millis(LEASE_MS))
            .map(|(id, e)| (id.clone(), e.request.identity.clone()))
            .collect::<Vec<_>>();
        for (id, _) in &expired {
            Self::remove(&mut s, id);
        }
        expired
    }
    fn remove(s: &mut State, id: &str) {
        if let Some(e) = s.tickets.remove(id) {
            s.requests
                .remove(&(e.request.identity.coordinator_id, e.request.request_id));
        }
    }
    pub fn count(&self) -> usize {
        self.state.lock().unwrap().tickets.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stage_wire::{Deployment, Placement};
    use lume_application::{Prepared, Session, SqlFrontend};
    use lume_engine::{
        change_stages_checkpoint::Spec, change_task_checkpoint::Submission, plan_wire,
    };
    use lume_sql::FlinkSqlFrontend;

    fn request() -> Prepare {
        Prepare {
            version: 30,
            identity: Identity {
                worker_instance: "worker".into(),
                coordinator_id: "owner".into(),
            },
            request_id: "request".into(),
            job_id: "job".into(),
            task_id: 0,
            spec_sha256: "0".repeat(64),
        }
    }
    #[test]
    fn version32_tickets_bind_version_and_retirement_before_execution() {
        let ledger = Ledger::new();
        let mut r = request();
        r.version = 32;
        let ticket = ledger.prepare(r.clone()).unwrap();
        assert!(ticket.attempt_id.starts_with("a32-"));
        assert_eq!(ticket.version, 32);
        let mut old = r.clone();
        old.version = 30;
        let called = std::cell::Cell::new(false);
        assert!(
            ledger
                .admit_request(&ticket.attempt_id, &old, [0; 32], |_| {
                    called.set(true);
                    Ok(())
                })
                .is_err()
        );
        assert!(!called.get());
        ledger
            .admit_request(&ticket.attempt_id, &r, [1; 32], |duplicate| {
                assert!(!duplicate);
                Ok(())
            })
            .unwrap();
        ledger.retire(&ticket.attempt_id, &r.identity).unwrap();
        assert!(
            ledger
                .admit_request(&ticket.attempt_id, &r, [1; 32], |_| {
                    called.set(true);
                    Ok(())
                })
                .is_err()
        );
        assert!(!called.get());
        assert_ne!(ledger.prepare(r).unwrap().attempt_id, ticket.attempt_id);
    }
    fn deployment(ledger: &Ledger) -> (Deployment, Prepare) {
        let sql = "SELECT a.k FROM (VALUES(1)) a(k) FULL JOIN (VALUES(2)) b(k) ON a.k=b.k";
        let mut session = Session::default();
        let Prepared::Plan(plan) = session
            .prepare(FlinkSqlFrontend.parse(sql).unwrap().remove(0))
            .unwrap()
        else {
            panic!("plan")
        };
        let spec = Spec::new(
            "job".into(),
            Submission {
                plan: plan_wire::Plan::encode(&plan).unwrap(),
                sql: sql.into(),
            },
            &session.config,
            "/tmp/admission-test".into(),
        )
        .unwrap();
        let mut r = request();
        r.spec_sha256 = spec.fingerprint().unwrap();
        let ticket = ledger.prepare(r.clone()).unwrap();
        let count = spec.graph().unwrap().ports.len()
            + ChangeStages::compile(&spec.graph().unwrap())
                .unwrap()
                .stages
                .len();
        (
            Deployment {
                version: 29,
                spec,
                placement: Placement {
                    coordinator_id: r.identity.coordinator_id.clone(),
                    participants: (0..count)
                        .map(|id| lume_engine::change_stages_checkpoint::Participant {
                            task_id: id,
                            worker_instance: "worker".into(),
                            attempt_id: if id == 0 {
                                ticket.attempt_id.clone()
                            } else {
                                format!("other-{id}")
                            },
                        })
                        .collect(),
                },
                task_id: 0,
                endpoints: vec!["http://127.0.0.1:1".into(); count],
                directory: "/tmp/admission-test".into(),
                restore_from: None,
            },
            r,
        )
    }
    #[test]
    fn revoked_attempt_cannot_admit_delayed_deployment_even_after_request_is_reissued() {
        let ledger = Ledger::new();
        let (d, r) = deployment(&ledger);
        let old = &d.placement.participants[0].attempt_id;
        assert_eq!(ledger.prepare(r.clone()).unwrap().attempt_id, *old);
        ledger.retire(old, &r.identity).unwrap();
        let replacement = ledger.prepare(r.clone()).unwrap();
        assert_ne!(replacement.attempt_id, *old);
        assert!(
            ledger
                .admit(&d, [1; 32], |_| -> Result<()> {
                    panic!("retired deployment ran")
                })
                .is_err()
        );
        ledger.retire(old, &r.identity).unwrap();
        ledger.live(&replacement.attempt_id, &r.identity).unwrap();
    }
    #[test]
    fn retries_bind_the_entire_deployment_and_failed_reservation_can_retry() {
        let ledger = Ledger::new();
        let (mut d, r) = deployment(&ledger);
        assert!(
            ledger
                .admit(&d, [1; 32], |previous| -> Result<()> {
                    assert!(!previous);
                    Err(Error::new(ErrorCode::ResourceExhausted, "slot busy"))
                })
                .is_err()
        );
        ledger
            .admit(&d, [1; 32], |previous| {
                assert!(!previous);
                Ok(())
            })
            .unwrap();
        ledger
            .admit(&d, [1; 32], |previous| {
                assert!(previous);
                Ok(())
            })
            .unwrap();
        assert!(
            ledger
                .admit(&d, [2; 32], |_| -> Result<()> {
                    panic!("mutated deployment admitted")
                })
                .is_err()
        );
        d.spec.job_id = "other-job".into();
        assert!(
            ledger
                .admit(&d, [1; 32], |_| -> Result<()> {
                    panic!("foreign job admitted")
                })
                .is_err()
        );
        let mut changed = r;
        changed.task_id = 1;
        assert!(ledger.prepare(changed).is_err());
    }
    #[test]
    fn foreign_retire_and_mixed_owner_heartbeat_do_not_change_valid_tickets() {
        let ledger = Ledger::new();
        let r = request();
        let ticket = ledger.prepare(r.clone()).unwrap();
        let mut other = r.clone();
        other.identity.coordinator_id = "other".into();
        let foreign = ledger.prepare(other.clone()).unwrap();
        assert!(ledger.retire(&ticket.attempt_id, &other.identity).is_err());
        let before = ledger.state.lock().unwrap().tickets[&ticket.attempt_id].renewed;
        assert!(
            ledger
                .renew(
                    &[ticket.attempt_id.clone(), foreign.attempt_id],
                    &r.identity
                )
                .is_err()
        );
        assert_eq!(
            ledger.state.lock().unwrap().tickets[&ticket.attempt_id].renewed,
            before
        );
        ledger.live(&ticket.attempt_id, &r.identity).unwrap();
    }
    #[test]
    fn lease_expiry_cannot_be_resurrected_and_reaping_releases_capacity() {
        let ledger = Ledger::new();
        let r = request();
        let ticket = ledger.prepare(r.clone()).unwrap();
        ledger
            .state
            .lock()
            .unwrap()
            .tickets
            .get_mut(&ticket.attempt_id)
            .unwrap()
            .renewed = Instant::now() - Duration::from_millis(LEASE_MS + 1);
        assert!(
            ledger
                .renew(std::slice::from_ref(&ticket.attempt_id), &r.identity)
                .unwrap()
                .is_empty()
        );
        assert!(ledger.live(&ticket.attempt_id, &r.identity).is_err());
        assert!(ledger.prepare(r.clone()).is_err());
        assert_eq!(ledger.reap().len(), 1);
        assert_ne!(ledger.prepare(r).unwrap().attempt_id, ticket.attempt_id);
        for id in 1..wire::CAPACITY {
            let mut r = request();
            r.request_id = format!("request-{id}");
            ledger.prepare(r).unwrap();
        }
        let mut extra = request();
        extra.request_id = "over-quota".into();
        assert_eq!(
            ledger.prepare(extra.clone()).unwrap_err().code,
            ErrorCode::ResourceExhausted
        );
        let id = ledger
            .state
            .lock()
            .unwrap()
            .tickets
            .keys()
            .next()
            .unwrap()
            .clone();
        ledger.retire(&id, &request().identity).unwrap();
        ledger.prepare(extra).unwrap();
        assert_eq!(ledger.count(), wire::CAPACITY);
    }
    #[test]
    fn retirement_waits_for_actual_task_insertion_then_fences_all_retries() {
        let ledger = std::sync::Arc::new(Ledger::new());
        let (d, r) = deployment(&ledger);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (retired_tx, retired_rx) = std::sync::mpsc::channel();
        let admitting = ledger.clone();
        let deployed = d.clone();
        let thread = std::thread::spawn(move || {
            admitting.admit(&deployed, [1; 32], |_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let retiring = ledger.clone();
        let id = d.placement.participants[0].attempt_id.clone();
        let retire = std::thread::spawn(move || {
            retiring.retire(&id, &r.identity).unwrap();
            retired_tx.send(()).unwrap();
        });
        assert!(retired_rx.recv_timeout(Duration::from_millis(30)).is_err());
        release_tx.send(()).unwrap();
        thread.join().unwrap().unwrap();
        retired_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        retire.join().unwrap();
        assert!(
            ledger
                .admit(&d, [1; 32], |_| -> Result<()> {
                    panic!("late task inserted")
                })
                .is_err()
        );
    }
}
