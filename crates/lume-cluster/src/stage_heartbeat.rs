//! Independent bounded lease renewal. Registration can grow while Worker-issued
//! tickets are allocated; no heartbeat acknowledges data, reports or a decision.
use crate::stage_wire::Heartbeat;
use lume_core::*;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
pub(crate) struct Heartbeats {
    stop: Arc<AtomicBool>,
    targets: Arc<Mutex<Vec<(String, u32, Heartbeat)>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Heartbeats {
    pub fn empty() -> Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = stop.clone();
        let targets = Arc::new(Mutex::new(Vec::<(String, u32, Heartbeat)>::new()));
        let observed = targets.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let thread=std::thread::Builder::new().name("lume-stage-leases".into()).spawn(move||{
   let setup=(||{let rt=tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e|Error::new(ErrorCode::Io,e.to_string()))?;let client=reqwest::Client::builder().timeout(Duration::from_secs(1)).build().map_err(|e|Error::new(ErrorCode::Io,e.to_string()))?;Ok::<_,Error>((rt,client))})();
   let(rt,client)=match setup{Ok(v)=>{let _=tx.send(Ok(()));v},Err(e)=>{let _=tx.send(Err(e));return;}};
   rt.block_on(async move{let mut interval=tokio::time::interval(Duration::from_millis(400));let mut running=std::collections::BTreeSet::new();let mut tasks=tokio::task::JoinSet::new();loop{tokio::select!{
    _=interval.tick()=>{if shutdown.load(Ordering::Acquire){break;}let workers=observed.lock().unwrap().clone();for(id,(url,profile,body))in workers.into_iter().enumerate(){if running.insert(id){let client=client.clone();tasks.spawn(async move{let _=client.post(format!("{url}/rpc/v{profile}/heartbeat")).json(&body).send().await;id});}}},
    joined=tasks.join_next(),if !tasks.is_empty()=>{if let Some(Ok(id))=joined{running.remove(&id);}},
   }}tasks.abort_all();while tasks.join_next().await.is_some(){}});
  }).map_err(|e|Error::new(ErrorCode::Io,e.to_string()))?;
        rx.recv()
            .map_err(|e| Error::new(ErrorCode::Io, e.to_string()))??;
        Ok(Self {
            stop,
            targets,
            thread: Some(thread),
        })
    }
    pub fn add(&self, url: &str, profile: u32, identity: &crate::protocol::Identity, id: &str) {
        let mut targets = self.targets.lock().unwrap();
        if let Some((_, _, body)) = targets.iter_mut().find(|(u, p, b)| {
            u == url
                && *p == profile
                && b.identity.coordinator_id == identity.coordinator_id
                && b.identity.worker_instance == identity.worker_instance
                && b.attempts.len() < 256
        }) {
            if !body.attempts.iter().any(|a| a == id) {
                body.attempts.push(id.into());
            }
        } else {
            targets.push((
                url.into(),
                profile,
                Heartbeat {
                    identity: identity.clone(),
                    attempts: vec![id.into()],
                },
            ));
        }
    }
}
impl Drop for Heartbeats {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}
