//! Shared Worker32 control, retained preparations and actual channel ownership.
use crate::{
    change_channel::ChangeChannel,
    channel::{Channel, ChannelStats, Pull},
    hash_channel::HashChannel,
    keyed_wire::Deployment,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    keyed_sql_checkpoint::{Decision, Prepared, Round, State},
    keyed_sql_commit::CommittedRound,
};
use std::sync::{Arc, Condvar, Mutex};
#[derive(Clone)]
pub(crate) enum OutputChannel {
    Raw(Arc<Channel>),
    Changes(Arc<ChangeChannel>),
    Hash(Arc<HashChannel>),
}
impl OutputChannel {
    pub fn stats(&self) -> ChannelStats {
        match self {
            Self::Raw(c) => c.stats(),
            Self::Changes(c) => c.stats(),
            Self::Hash(c) => c.stats(),
        }
    }
    fn binding(&self) -> &crate::channel::Binding {
        match self {
            Self::Raw(c) => c.binding(),
            Self::Changes(c) => c.binding(),
            Self::Hash(c) => c.binding(),
        }
    }
    fn pull(&self, p: &Pull) -> Result<Option<Arc<Vec<u8>>>> {
        match self {
            Self::Raw(c) => c.pull(p),
            Self::Changes(c) => c.pull(p),
            Self::Hash(c) => c.pull(p),
        }
    }
    pub fn abort(&self, e: Error) {
        match self {
            Self::Raw(c) => c.abort(e),
            Self::Changes(c) => c.abort(e),
            Self::Hash(c) => c.abort(e),
        }
    }
}
#[derive(Clone)]
pub(crate) struct View {
    pub initialized: bool,
    pub ready: bool,
    pub ended: bool,
    pub prepared: Option<Prepared>,
}
struct ControlState {
    view: View,
    floor: u64,
    initial: Option<Round>,
    initial_sha: String,
    restoring: bool,
    pending: Option<Round>,
    queued: Option<Round>,
    released: Option<CommittedRound>,
}
pub(crate) struct Control {
    pub deployment: Deployment,
    state: Mutex<ControlState>,
    changed: Condvar,
    channels: Mutex<Vec<OutputChannel>>,
}
fn error(s: &str) -> Error {
    Error::validation(s)
}
impl Control {
    pub fn deferred(deployment: Deployment) -> Self {
        Self {
            deployment,
            state: Mutex::new(ControlState {
                view: View {
                    initialized: false,
                    ready: false,
                    ended: false,
                    prepared: None,
                },
                floor: 0,
                initial: None,
                initial_sha: String::new(),
                restoring: false,
                pending: None,
                queued: None,
                released: None,
            }),
            changed: Condvar::new(),
            channels: Mutex::new(vec![]),
        }
    }
    pub fn initialize(&self, saved: Option<&Decision>) -> Result<()> {
        let initial = saved.map_or_else(
            || self.deployment.placement.initial(&self.deployment.spec),
            |d| Ok(d.round.clone()),
        )?;
        let initial_sha = initial.fingerprint(&self.deployment.spec)?;
        let mut s = self.state.lock().unwrap();
        if s.view.initialized {
            return Err(error("keyed control already initialized"));
        }
        s.floor = initial.epoch;
        s.initial = Some(initial);
        s.initial_sha = initial_sha;
        s.restoring = saved.is_some();
        s.view.initialized = true;
        self.changed.notify_all();
        Ok(())
    }
    pub fn view(&self) -> View {
        self.state.lock().unwrap().view.clone()
    }
    pub fn floor(&self) -> u64 {
        self.state.lock().unwrap().floor
    }
    pub fn initial(&self) -> Round {
        self.state.lock().unwrap().initial.as_ref().unwrap().clone()
    }
    pub fn register(&self, channels: Vec<OutputChannel>) -> Result<()> {
        let mut old = self.channels.lock().unwrap();
        if !old.is_empty() {
            return Err(error("keyed channels already installed"));
        }
        *old = channels;
        Ok(())
    }
    pub fn stats(&self) -> Vec<ChannelStats> {
        self.channels
            .lock()
            .unwrap()
            .iter()
            .map(OutputChannel::stats)
            .collect()
    }
    pub fn abort(&self, e: Error) {
        let channels = self.channels.lock().unwrap().clone();
        for c in channels {
            c.abort(e.clone());
        }
        self.changed.notify_all();
    }
    pub fn pull(&self, p: &Pull) -> Result<Option<Arc<Vec<u8>>>> {
        let channels = self.channels.lock().unwrap();
        let ch = channels
            .iter()
            .find(|c| c.binding() == &p.binding)
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "keyed output channel not installed"))?
            .clone();
        drop(channels);
        ch.pull(p)
    }
    pub fn round(&self) -> Option<Round> {
        self.state.lock().unwrap().pending.clone()
    }
    pub fn request(&self, r: Round) -> Result<()> {
        if !self.deployment.placement.matches(&r) {
            return Err(error("keyed round belongs to another placement"));
        }
        let hash = r.fingerprint(&self.deployment.spec)?;
        let mut s = self.state.lock().unwrap();
        if !s.view.initialized {
            return Err(error("keyed task not initialized"));
        }
        if s.pending.iter().chain(s.queued.iter()).any(|old| {
            old.fingerprint(&self.deployment.spec)
                .is_ok_and(|h| h == hash)
        }) {
            return Ok(());
        }
        if r.kind == "final" && !s.view.ended {
            return Err(error("keyed Final precedes local EOF"));
        }
        if let Some(old) = &s.pending {
            if old.epoch.checked_add(1) != Some(r.epoch) || s.queued.is_some() {
                return Err(error("overlapping keyed rounds"));
            }
            s.queued = Some(r);
        } else if s.floor.checked_add(1) == Some(r.epoch) {
            s.pending = Some(r);
        } else {
            return Err(error("stale/skipped keyed round"));
        }
        self.changed.notify_all();
        Ok(())
    }
    pub fn prepared(&self, r: &Round, state: State) -> Result<()> {
        let p = Prepared {
            round_sha256: r.fingerprint(&self.deployment.spec)?,
            participant: self.deployment.placement.participants[self.deployment.task_id].clone(),
            state,
        };
        if p.state.role() != self.deployment.role()? {
            return Err(error("wrong keyed preparation role"));
        }
        if serde_json::to_vec(&p)
            .map_err(|e| error(&e.to_string()))?
            .len()
            > crate::protocol::QUEUE_BYTES
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "keyed preparation exceeds reporting budget",
            ));
        }
        let mut s = self.state.lock().unwrap();
        s.view.prepared = Some(p);
        self.changed.notify_all();
        Ok(())
    }
    pub fn ready(&self) {
        self.state.lock().unwrap().view.ready = true;
        self.changed.notify_all();
    }
    pub fn ended(&self) {
        self.state.lock().unwrap().view.ended = true;
        self.changed.notify_all();
    }
    pub fn release(&self, token: CommittedRound, decision: &Decision) -> Result<()> {
        decision.validate_runtime_version()?;
        let mut s = self.state.lock().unwrap();
        if !s.view.ready {
            return Err(error("keyed release precedes readiness"));
        }
        if let Some(old) = &s.released
            && old.epoch() == token.epoch()
            && old.round_sha256() == token.round_sha256()
        {
            return Ok(());
        }
        let initial = token.epoch() == s.initial.as_ref().unwrap().epoch
            && token.round_sha256() == s.initial_sha;
        let pending = s.pending.iter().chain(s.queued.iter()).any(|r| {
            r.epoch == token.epoch()
                && r.fingerprint(&self.deployment.spec)
                    .is_ok_and(|h| h == token.round_sha256())
        });
        if decision.spec.fingerprint()? != self.deployment.spec.fingerprint()?
            || decision.round.fingerprint(&decision.spec)? != token.round_sha256()
        {
            return Err(error("foreign keyed release decision"));
        }
        if !(initial && s.restoring) {
            let own = s
                .view
                .prepared
                .as_ref()
                .ok_or_else(|| error("keyed release has no local preparation"))?;
            let accepted = decision
                .prepared
                .get(self.deployment.task_id)
                .ok_or_else(|| error("keyed release lost this participant"))?;
            if serde_json::to_vec(own).map_err(|e| error(&e.to_string()))?
                != serde_json::to_vec(accepted).map_err(|e| error(&e.to_string()))?
            {
                return Err(error("keyed release differs from local preparation"));
            }
        }
        if !initial && !pending {
            return Err(error("keyed release does not match held round"));
        }
        if let Some(old) = &s.released
            && (old.epoch() > token.epoch()
                || old.epoch() == token.epoch() && old.round_sha256() != token.round_sha256())
        {
            return Err(error("conflicting keyed release"));
        }
        s.released = Some(token);
        self.changed.notify_all();
        Ok(())
    }
    pub fn wait(&self, r: &Round, c: &dyn ExecutionControl) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        let sha = r.fingerprint(&self.deployment.spec)?;
        loop {
            if c.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "keyed task cancelled while awaiting release",
                ));
            }
            if s.released
                .as_ref()
                .is_some_and(|t| t.epoch() == r.epoch && t.round_sha256() == sha)
            {
                return Ok(());
            }
            s = self
                .changed
                .wait_timeout(s, std::time::Duration::from_millis(20))
                .unwrap()
                .0;
        }
    }
    pub fn complete(&self, r: &Round) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if s.pending.as_ref().is_none_or(|p| {
            p.epoch != r.epoch
                || p.fingerprint(&self.deployment.spec).ok()
                    != r.fingerprint(&self.deployment.spec).ok()
        }) {
            return Err(error("keyed round completion mismatch"));
        }
        s.floor = r.epoch;
        s.pending = s.queued.take();
        s.view.prepared = None;
        Ok(())
    }
}
