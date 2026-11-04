//! Final multi-source cuts. A derived join row offset is distinct from each
//! connector's consumed position; no composite cut is encoded as a v1 Source.
use crate::source::SourceState;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafCut {
    pub path: String,
    pub state: SourceState,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelCut {
    pub version: u32,
    pub rows: u64,
    pub input_rows: u64,
    pub inputs: Vec<LeafCut>,
}
impl RelCut {
    pub fn validate(&self, input: &RelInput) -> Result<()> {
        input.validate()?;
        fn leaves<'a>(
            node: &'a RelInput,
            path: &str,
            out: &mut Vec<(String, &'a SourcePlan)>,
            seen: &mut BTreeSet<u32>,
        ) {
            match &node.kind {
                RelInputKind::Shared { binding, input } => {
                    if seen.insert(*binding) {
                        leaves(input, &format!("root/shared/{binding}"), out, seen);
                    }
                }
                RelInputKind::Kernel { plan, .. } => match &plan.source {
                    SourcePlan::Relational(child) => {
                        leaves(child, &format!("{path}/input"), out, seen)
                    }
                    source => out.push((format!("{path}/source"), source)),
                },
                RelInputKind::UnionAll { left, right } => {
                    leaves(left, &format!("{path}/union/left"), out, seen);
                    leaves(right, &format!("{path}/union/right"), out, seen);
                }
                RelInputKind::Join { left, right, .. } => {
                    leaves(left, &format!("{path}/left"), out, seen);
                    leaves(right, &format!("{path}/right"), out, seen);
                }
            }
        }
        let mut expected = vec![];
        leaves(input, "root", &mut expected, &mut BTreeSet::new());
        if self.version
            != if input.contains_shared() {
                3
            } else if input.contains_union() {
                2
            } else {
                1
            }
            || expected.len() != self.inputs.len()
        {
            return Err(Error::validation("relational cut leaf topology mismatch"));
        }
        let mut consumed = 0u64;
        for ((path, source), cut) in expected.iter().zip(&self.inputs) {
            let state = &cut.state;
            if path != &cut.path {
                return Err(Error::validation("relational cut leaf identity mismatch"));
            }
            consumed = consumed
                .checked_add(state.offset)
                .ok_or_else(|| Error::validation("relational cut row count overflow"))?;
            let connector = match source {
                SourcePlan::Singleton if state.offset <= 1 => None,
                SourcePlan::Values { rows, .. } if state.offset <= rows.len() as u64 => None,
                SourcePlan::Table(t) => t.options.get("connector").map(String::as_str),
                _ => return Err(Error::validation("invalid relational leaf Source position")),
            };
            if connector != Some("filesystem") && !state.files.is_empty()
                || (connector == Some("kafka")) != state.kafka.is_some()
            {
                return Err(Error::validation("relational cut connector state mismatch"));
            }
            let mut files = BTreeSet::new();
            for file in &state.files {
                if !std::path::Path::new(&file.path).is_absolute()
                    || file.sha256.len() != 64
                    || !file.sha256.bytes().all(|b| b.is_ascii_hexdigit())
                    || !files.insert(&file.path)
                {
                    return Err(Error::validation("invalid relational cut file identity"));
                }
            }
            if let Some(k) = &state.kafka {
                let mut partitions = BTreeSet::new();
                if k.cluster_id.is_empty()
                    || k.topic.is_empty()
                    || k.partitions.iter().any(|p| {
                        p.partition < 0
                            || p.next_offset < 0
                            || !partitions.insert(p.partition)
                            || p.stop_offset.is_none_or(|stop| stop < p.next_offset)
                    })
                {
                    return Err(Error::validation("invalid relational Kafka cut"));
                }
            }
        }
        if consumed != self.input_rows {
            return Err(Error::validation("relational cut input row count mismatch"));
        }
        Ok(())
    }
}
