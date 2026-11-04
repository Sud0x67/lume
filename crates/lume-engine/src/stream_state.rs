//! Independently versioned, nonterminal cuts for colocated streaming inputs.
use crate::source::SourceState;
use lume_application::{KafkaBound, KafkaSourceOptions};
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamLeafCut {
    pub path: String,
    pub state: SourceState,
    pub delivered: u64,
    pub max_event: Option<i64>,
    pub watermark: Option<i64>,
    pub ended: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamCut {
    pub version: u32,
    pub rows: u64,
    pub input_rows: u64,
    pub cursor: usize,
    pub inputs: Vec<StreamLeafCut>,
}
pub fn sources(input: &RelInput) -> Result<Vec<(String, &SourcePlan)>> {
    Ok(input
        .stream_leaves()?
        .into_iter()
        .map(|leaf| (leaf.path, &leaf.kernel.source))
        .collect())
}
impl StreamCut {
    pub fn validate_global_watermark(&self, watermark: Option<i64>) -> Result<()> {
        if let Some(global) = watermark {
            let active = self.inputs.iter().filter(|c| !c.ended).collect::<Vec<_>>();
            let ceiling = if active.is_empty() {
                self.inputs.iter().filter_map(|c| c.watermark).max()
            } else if active.iter().any(|c| c.watermark.is_none()) {
                None
            } else {
                active.iter().filter_map(|c| c.watermark).min()
            };
            if ceiling.is_none_or(|ceiling| global > ceiling) {
                return Err(Error::validation("window watermark exceeds its Source cut"));
            }
        }
        Ok(())
    }
    pub fn validate(&self, input: &RelInput) -> Result<()> {
        self.validate_sources(&sources(input)?)
    }
    pub fn validate_sources(&self, expected: &[(String, &SourcePlan)]) -> Result<()> {
        if self.version != 1 || self.inputs.len() != expected.len() || self.cursor >= expected.len()
        {
            return Err(Error::validation(
                "streaming cut topology or cursor mismatch",
            ));
        }
        let mut rows = 0u64;
        let mut input_rows = 0u64;
        for ((path, source), cut) in expected.iter().zip(&self.inputs) {
            if path != &cut.path || cut.delivered > cut.state.offset {
                return Err(Error::validation(
                    "streaming leaf identity or delivered position mismatch",
                ));
            }
            rows = rows
                .checked_add(cut.delivered)
                .ok_or_else(|| Error::validation("streaming row count overflow"))?;
            input_rows = input_rows
                .checked_add(cut.state.offset)
                .ok_or_else(|| Error::validation("streaming input row count overflow"))?;
            let table = if let SourcePlan::Table(t) = source {
                Some(t)
            } else {
                None
            };
            let connector = table.and_then(|t| t.options.get("connector").map(String::as_str));
            if (connector == Some("kafka")) != cut.state.kafka.is_some()
                || connector != Some("filesystem") && !cut.state.files.is_empty()
            {
                return Err(Error::validation("streaming cut connector mismatch"));
            }
            match source {
                SourcePlan::Singleton
                    if cut.state.offset > 1 || cut.ended && cut.state.offset != 1 =>
                {
                    return Err(Error::validation("invalid Singleton streaming cut"));
                }
                SourcePlan::Values { rows, .. }
                    if cut.state.offset > rows.len() as u64
                        || cut.ended && cut.state.offset != rows.len() as u64 =>
                {
                    return Err(Error::validation("invalid VALUES streaming cut"));
                }
                _ => {}
            }
            if let Some(t) = table {
                if let Some(total) = t.options.get("number-of-rows") {
                    let n: u64 = total
                        .parse()
                        .map_err(|_| Error::validation("invalid datagen bound"))?;
                    if cut.state.offset > n || cut.ended && cut.state.offset != n {
                        return Err(Error::validation("invalid datagen streaming cut"));
                    }
                }
                if t.options.get("connector").is_some_and(|c| c == "datagen")
                    && !t.options.contains_key("number-of-rows")
                    && cut.ended
                {
                    return Err(Error::validation("unbounded datagen cannot end"));
                }
                if let Some(w) = &t.watermark {
                    if cut.watermark.is_some_and(|v| {
                        cut.max_event
                            .is_none_or(|max| v > max.saturating_sub(w.delay_ms))
                    }) {
                        return Err(Error::validation(
                            "streaming watermark exceeds observed event time",
                        ));
                    }
                } else if cut.watermark.is_some() || cut.max_event.is_some() {
                    return Err(Error::validation("streaming cut has no time attribute"));
                }
            } else if cut.watermark.is_some() || cut.max_event.is_some() {
                return Err(Error::validation("literal input cannot carry event time"));
            }
            let mut files = BTreeSet::new();
            for f in &cut.state.files {
                if !std::path::Path::new(&f.path).is_absolute()
                    || f.sha256.len() != 64
                    || !f.sha256.bytes().all(|b| b.is_ascii_hexdigit())
                    || !files.insert(&f.path)
                {
                    return Err(Error::validation("invalid streaming file identity"));
                }
            }
            if let Some(k) = &cut.state.kafka {
                let options = KafkaSourceOptions::parse(table.unwrap())?;
                let bounded = !matches!(options.bound, KafkaBound::Unbounded);
                if k.topic != options.topic
                    || k.partitions.is_empty()
                    || !k
                        .partitions
                        .windows(2)
                        .all(|p| p[0].partition < p[1].partition)
                    || k.partitions
                        .iter()
                        .any(|p| p.stop_offset.is_some() != bounded)
                    || matches!(&options.bound,KafkaBound::Specific(stops) if stops.len()!=k.partitions.len() || k.partitions.iter().any(|p|stops.get(&p.partition).copied()!=p.stop_offset))
                {
                    return Err(Error::validation(
                        "Kafka cut topic, partition set or bound differs from its Source",
                    ));
                }
                let mut partitions = BTreeSet::new();
                if k.cluster_id.is_empty()
                    || k.topic.is_empty()
                    || k.partitions.iter().any(|p| {
                        p.partition < 0
                            || p.next_offset < 0
                            || !partitions.insert(p.partition)
                            || p.stop_offset.is_some_and(|s| s < p.next_offset)
                            || cut.ended && p.stop_offset != Some(p.next_offset)
                    })
                {
                    return Err(Error::validation("invalid streaming Kafka position"));
                }
                if cut.ended && k.partitions.is_empty() {
                    return Err(Error::validation("ended Kafka cut has no fixed partitions"));
                }
            }
        }
        if rows != self.rows || input_rows != self.input_rows {
            return Err(Error::validation("streaming cut totals differ from leaves"));
        }
        Ok(())
    }
}
/// Source row counts and partition positions are different coordinates. Kafka
/// control/aborted records can advance positions without delivering SQL rows.
pub fn validate_source_progress(
    source: &SourcePlan,
    before: &SourceState,
    after: &SourceState,
) -> Result<()> {
    if after.offset < before.offset
        || serde_json::to_vec(&before.files).map_err(|e| Error::validation(e.to_string()))?
            != serde_json::to_vec(&after.files).map_err(|e| Error::validation(e.to_string()))?
    {
        return Err(Error::validation("Source row history or selection changed"));
    }
    match (&before.kafka, &after.kafka) {
        (Some(a), Some(b)) if a.cluster_id == b.cluster_id && a.topic == b.topic => {
            let SourcePlan::Table(table) = source else {
                return Err(Error::validation("Kafka history has no table"));
            };
            let options = KafkaSourceOptions::parse(table)?;
            if !matches!(options.bound, KafkaBound::Unbounded)
                && a.partitions.len() != b.partitions.len()
            {
                return Err(Error::validation(
                    "bounded Kafka partition selection changed",
                ));
            }
            for p in &a.partitions {
                let q = b
                    .partitions
                    .iter()
                    .find(|q| q.partition == p.partition)
                    .ok_or_else(|| Error::validation("Kafka Source lost a partition"))?;
                if q.next_offset < p.next_offset
                    || q.stop_offset != p.stop_offset
                    || p.max_event
                        .is_some_and(|t| q.max_event.is_none_or(|u| u < t))
                {
                    return Err(Error::validation(
                        "Kafka partition history regressed or changed bounds",
                    ));
                }
            }
        }
        (None, None) => {}
        _ => return Err(Error::validation("Source Kafka identity changed")),
    }
    Ok(())
}
