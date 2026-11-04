//! Kafka SQL configuration contract, independent of any Kafka client library.
use crate::duration_ms;
use lume_core::*;
use std::collections::BTreeMap;

const SHARED: &[&str] = &[
    "connector",
    "topic",
    "format",
    "properties.bootstrap.servers",
];
const SOURCE: &[&str] = &[
    "properties.group.id",
    "properties.auto.offset.reset",
    "properties.isolation.level",
    "scan.startup.mode",
    "scan.startup.specific-offsets",
    "scan.bounded.mode",
    "scan.bounded.specific-offsets",
    "scan.topic-partition-discovery.interval",
];
const SINK: &[&str] = &[
    "sink.delivery-guarantee",
    "sink.transactional-id-prefix",
    "lume.kafka.commit-marker-topic",
];
fn check_known_options(table: &Table) -> Result<()> {
    for key in table.options.keys() {
        if !SHARED.contains(&key.as_str())
            && !SOURCE.contains(&key.as_str())
            && !SINK.contains(&key.as_str())
        {
            return Err(Error::unsupported(format!(
                "Kafka option '{key}' is not implemented"
            )));
        }
    }
    Ok(())
}
fn required(table: &Table, key: &str) -> Result<String> {
    table
        .options
        .get(key)
        .filter(|value| !value.trim().is_empty())
        .cloned()
        .ok_or_else(|| Error::validation(format!("Kafka requires {key}")))
}
pub fn validate_kafka_table(table: &Table) -> Result<()> {
    // A table can be read or written. A group ID becomes mandatory only when
    // compiling a source using group offsets, not when declaring a sink table.
    let mut source = table.clone();
    source
        .options
        .entry("properties.group.id".into())
        .or_insert_with(|| "ddl-validation-only".into());
    KafkaSourceOptions::parse(&source)?;
    KafkaSinkOptions::parse(table)?;
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KafkaDelivery {
    AtLeastOnce,
    ExactlyOnce,
}
#[derive(Clone, Debug)]
pub struct KafkaSinkOptions {
    pub brokers: String,
    pub topic: String,
    pub delivery: KafkaDelivery,
    pub transactional_prefix: Option<String>,
    pub marker_topic: Option<String>,
}
impl KafkaSinkOptions {
    pub fn parse(table: &Table) -> Result<Self> {
        check_known_options(table)?;
        let topic = required(table, "topic")?;
        if topic.contains(';') || table.options.get("format").map(String::as_str) != Some("json") {
            return Err(Error::unsupported(
                "Kafka sink requires one topic and JSON format",
            ));
        }
        let delivery = match table
            .options
            .get("sink.delivery-guarantee")
            .map(String::as_str)
            .unwrap_or("at-least-once")
        {
            "at-least-once" => KafkaDelivery::AtLeastOnce,
            "exactly-once" => KafkaDelivery::ExactlyOnce,
            mode => {
                return Err(Error::unsupported(format!(
                    "Kafka sink delivery mode '{mode}' is not implemented"
                )));
            }
        };
        let (transactional_prefix, marker_topic) = if delivery == KafkaDelivery::ExactlyOnce {
            let prefix = required(table, "sink.transactional-id-prefix")?;
            let marker = required(table, "lume.kafka.commit-marker-topic")?;
            if marker == topic || marker.contains(';') || prefix.len() > 128 {
                return Err(Error::validation(
                    "Kafka marker topic must differ from output; transactional prefix must be at most 128 bytes",
                ));
            }
            (Some(prefix), Some(marker))
        } else {
            if table.options.contains_key("sink.transactional-id-prefix")
                || table.options.contains_key("lume.kafka.commit-marker-topic")
            {
                return Err(Error::validation(
                    "Kafka transaction properties require exactly-once delivery",
                ));
            }
            (None, None)
        };
        Ok(Self {
            brokers: required(table, "properties.bootstrap.servers")?,
            topic,
            delivery,
            transactional_prefix,
            marker_topic,
        })
    }
}

#[derive(Clone, Debug)]
pub enum KafkaStart {
    Earliest,
    Latest,
    Group,
    Specific(BTreeMap<i32, i64>),
}
#[derive(Clone, Debug)]
pub enum KafkaBound {
    Unbounded,
    Latest,
    Specific(BTreeMap<i32, i64>),
}
#[derive(Clone, Debug)]
pub struct KafkaSourceOptions {
    pub brokers: String,
    pub topic: String,
    pub group: Option<String>,
    pub start: KafkaStart,
    pub bound: KafkaBound,
    pub reset: String,
    pub isolation: String,
    pub discovery_ms: u64,
}
impl KafkaSourceOptions {
    pub fn parse(table: &Table) -> Result<Self> {
        let options = &table.options;
        check_known_options(table)?;
        let required = |key: &str| {
            options
                .get(key)
                .filter(|s| !s.trim().is_empty())
                .cloned()
                .ok_or_else(|| Error::validation(format!("Kafka requires {key}")))
        };
        let topic = required("topic")?;
        if topic.contains(';') {
            return Err(Error::unsupported(
                "multi-topic Kafka sources are not implemented",
            ));
        }
        if options.get("format").map(String::as_str) != Some("json") {
            return Err(Error::unsupported(
                "Kafka currently requires append JSON format",
            ));
        }
        let start = match options
            .get("scan.startup.mode")
            .map(String::as_str)
            .unwrap_or("group-offsets")
        {
            "earliest-offset" => KafkaStart::Earliest,
            "latest-offset" => KafkaStart::Latest,
            "group-offsets" => KafkaStart::Group,
            "specific-offsets" => {
                KafkaStart::Specific(offsets(&required("scan.startup.specific-offsets")?)?)
            }
            mode => {
                return Err(Error::unsupported(format!(
                    "Kafka startup mode '{mode}' is not implemented"
                )));
            }
        };
        let bound = match options
            .get("scan.bounded.mode")
            .map(String::as_str)
            .unwrap_or("unbounded")
        {
            "unbounded" => KafkaBound::Unbounded,
            "latest-offset" => KafkaBound::Latest,
            "specific-offsets" => {
                KafkaBound::Specific(offsets(&required("scan.bounded.specific-offsets")?)?)
            }
            mode => {
                return Err(Error::unsupported(format!(
                    "Kafka bounded mode '{mode}' is not implemented"
                )));
            }
        };
        for (key, active) in [
            (
                "scan.startup.specific-offsets",
                matches!(start, KafkaStart::Specific(_)),
            ),
            (
                "scan.bounded.specific-offsets",
                matches!(bound, KafkaBound::Specific(_)),
            ),
        ] {
            if options.contains_key(key) && !active {
                return Err(Error::validation(format!(
                    "{key} requires specific-offsets mode"
                )));
            }
        }
        let group = options.get("properties.group.id").cloned();
        if group.as_ref().is_some_and(|s| s.is_empty())
            || matches!(start, KafkaStart::Group) && group.is_none()
        {
            return Err(Error::validation(
                "Kafka group-offsets requires properties.group.id",
            ));
        }
        let reset = options
            .get("properties.auto.offset.reset")
            .cloned()
            .unwrap_or_else(|| "none".into());
        if !matches!(reset.as_str(), "earliest" | "latest" | "none") {
            return Err(Error::validation(
                "Kafka auto.offset.reset must be earliest, latest or none",
            ));
        }
        let isolation = options
            .get("properties.isolation.level")
            .cloned()
            .unwrap_or_else(|| "read_uncommitted".into());
        if !matches!(isolation.as_str(), "read_committed" | "read_uncommitted") {
            return Err(Error::validation(
                "Kafka isolation.level must be read_committed or read_uncommitted",
            ));
        }
        let discovery_ms = match options
            .get("scan.topic-partition-discovery.interval")
            .map(String::as_str)
        {
            None => 300_000,
            Some("0" | "0 ms" | "0 s") => 0,
            Some(value) => duration_ms(value)? as u64,
        };
        Ok(Self {
            brokers: required("properties.bootstrap.servers")?,
            topic,
            group,
            start,
            bound,
            reset,
            isolation,
            discovery_ms,
        })
    }
}

fn offsets(value: &str) -> Result<BTreeMap<i32, i64>> {
    let mut result = BTreeMap::new();
    for entry in value.split(';') {
        let mut parts = entry.split(',');
        let partition = parts
            .next()
            .and_then(|s| s.trim().strip_prefix("partition:"))
            .and_then(|s| s.trim().parse::<i32>().ok())
            .filter(|p| *p >= 0);
        let offset = parts
            .next()
            .and_then(|s| s.trim().strip_prefix("offset:"))
            .and_then(|s| s.trim().parse::<i64>().ok())
            .filter(|o| *o >= 0);
        let (Some(partition), Some(offset)) = (partition, offset) else {
            return Err(Error::validation(
                "Kafka specific offsets must be partition:0,offset:42;partition:1,offset:300",
            ));
        };
        if parts.next().is_some() || result.insert(partition, offset).is_some() {
            return Err(Error::validation(
                "duplicate partition or invalid Kafka specific offsets",
            ));
        }
    }
    Ok(result)
}
