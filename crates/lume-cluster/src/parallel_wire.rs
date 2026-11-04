//! Versioned partition execution facts; all I/O lives in the enclosing Store.
use crate::{
    journal::valid_id,
    protocol::{Failure, Identity},
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Run {
    pub partition: u16,
    pub producer: String,
    pub attempt: String,
    pub endpoint: String,
    pub identity: Identity,
    pub phase: String,
    pub worker: Option<String>,
    pub pid: Option<u32>,
    pub rows: u64,
    pub bytes: u64,
    pub error: Option<Failure>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fanout {
    pub version: u32,
    pub parallelism: u16,
    pub partitions: u16,
    pub producer: Option<String>,
    pub mode: String,
    pub runs: Vec<Run>,
    pub accepted: BTreeMap<u16, String>,
    pub gather: Option<Run>,
}
impl Fanout {
    pub fn new(parallelism: u16, partitions: u16) -> Self {
        Self {
            version: 1,
            parallelism,
            partitions,
            producer: None,
            mode: String::new(),
            runs: vec![],
            accepted: BTreeMap::new(),
            gather: None,
        }
    }
    pub fn validate(&self) -> Result<()> {
        if self.version != 1
            || !(2..=32).contains(&self.parallelism)
            || !(2..=32).contains(&self.partitions)
            || self.runs.len() > 1024
            || self.accepted.len() > usize::from(self.partitions)
            || self.producer.as_ref().is_some_and(|p| !valid_id(p))
            || !matches!(self.mode.as_str(), "" | "complete_rows" | "filtered_input")
        {
            return Err(Error::validation("invalid parallel batch registry"));
        }
        let mut ids = std::collections::BTreeSet::new();
        if self.runs.iter().any(|r| r.partition >= self.partitions)
            || self
                .gather
                .as_ref()
                .is_some_and(|r| r.partition != self.partitions)
        {
            return Err(Error::validation("partition execution role mismatch"));
        }
        for run in self.runs.iter().chain(self.gather.iter()) {
            if !valid_id(&run.attempt)
                || !valid_id(&run.producer)
                || !valid_id(&run.identity.coordinator_id)
                || !valid_id(&run.identity.worker_instance)
                || !ids.insert(&run.attempt)
                || run.partition > self.partitions
                || !matches!(
                    run.phase.as_str(),
                    "deploying" | "running" | "completed" | "failed" | "not_admitted"
                )
            {
                return Err(Error::validation(
                    "invalid partition execution identity or phase",
                ));
            }
        }
        for (partition, attempt) in &self.accepted {
            if *partition >= self.partitions
                || !self.runs.iter().any(|r| {
                    r.partition == *partition
                        && r.attempt == *attempt
                        && Some(&r.producer) == self.producer.as_ref()
                        && r.phase == "completed"
                })
            {
                return Err(Error::validation(
                    "accepted partition lacks matching completed execution",
                ));
            }
        }
        Ok(())
    }
    pub fn view(&self, graph: BatchDag) -> BatchFanoutView {
        BatchFanoutView {
            graph,
            parallelism: self.parallelism,
            partitions: self.partitions,
            mode: self.mode.clone(),
            tasks: (0..self.partitions)
                .map(|index| {
                    let r = self
                        .accepted
                        .get(&index)
                        .and_then(|a| self.runs.iter().find(|r| &r.attempt == a))
                        .or_else(|| {
                            self.runs.iter().rev().find(|r| {
                                r.partition == index && Some(&r.producer) == self.producer.as_ref()
                            })
                        });
                    PartitionTaskView {
                        partition: index,
                        phase: r.map_or("pending", |r| r.phase.as_str()).into(),
                        attempt: r.map(|r| r.attempt.clone()),
                        worker_id: r.and_then(|r| r.worker.clone()),
                        process_id: r.and_then(|r| r.pid),
                        input_rows: r.map_or(0, |r| r.rows),
                        bytes: r.map_or(0, |r| r.bytes),
                        error: r.and_then(|r| r.error.clone().map(Into::into)),
                    }
                })
                .collect(),
        }
    }
}
