//! Kafka polling adapter. Only delivered offsets belong to an engine snapshot.
use crate::{
    columnar::to_batch,
    input::{BATCH_SIZE, InputPoll, json_row},
};
use lume_application::{KafkaBound, KafkaSourceOptions, KafkaStart};
use lume_core::*;
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

const IO_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionState {
    pub partition: i32,
    pub next_offset: i64,
    pub stop_offset: Option<i64>,
    pub max_event: Option<i64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaState {
    pub cluster_id: String,
    pub topic: String,
    pub partitions: Vec<PartitionState>,
}

pub struct KafkaInput {
    computed: Option<crate::computed::Projection>,
    physical_schema: Schema,
    budget: usize,
    consumer: BaseConsumer,
    options: KafkaSourceOptions,
    schema: Schema,
    time_index: Option<usize>,
    state: KafkaState,
    last_discovery: Instant,
}
fn kafka_error(error: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, format!("Kafka: {error}"))
}
fn pause_partition(consumer: &BaseConsumer, topic: &str, partition: i32) -> Result<()> {
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, partition);
    consumer.pause(&list).map_err(kafka_error)
}
impl KafkaInput {
    pub fn open(table: &Table, saved: Option<&KafkaState>, budget: usize) -> Result<Self> {
        let options = KafkaSourceOptions::parse(table)?;
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &options.brokers)
            .set(
                "group.id",
                options
                    .group
                    .as_deref()
                    .unwrap_or("lume-explicit-assignment"),
            )
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("isolation.level", &options.isolation)
            .set("enable.partition.eof", "true")
            .set("allow.auto.create.topics", "false")
            .set("queued.max.messages.kbytes", "2048")
            .set("fetch.max.bytes", "1048576")
            .set("fetch.message.max.bytes", "1048576")
            .create()
            .map_err(kafka_error)?;
        let partitions = Self::partitions(&consumer, &options.topic)?;
        let cluster_id = consumer
            .client()
            .fetch_cluster_id(IO_TIMEOUT)
            .ok_or_else(|| kafka_error("broker did not return a cluster ID"))?;
        let computed = table
            .schema
            .iter()
            .any(|f| f.computed.is_some())
            .then(|| crate::computed::Projection::new(&table.schema, budget))
            .transpose()?;
        let mut input = Self {
            physical_schema: computed
                .as_ref()
                .map_or_else(|| table.schema.clone(), |p| p.physical_schema()),
            budget,
            consumer,
            schema: computed
                .as_ref()
                .map_or_else(|| table.schema.clone(), |p| p.schema().clone()),
            time_index: table
                .watermark
                .as_ref()
                .map(|w| {
                    table
                        .schema
                        .iter()
                        .position(|f| f.name.eq_ignore_ascii_case(&w.column))
                        .ok_or_else(|| {
                            Error::validation("Kafka watermark column is absent from source schema")
                        })
                })
                .transpose()?,
            state: KafkaState {
                cluster_id,
                topic: options.topic.clone(),
                partitions: vec![],
            },
            computed,
            options,
            last_discovery: Instant::now(),
        };
        if let Some(saved) = saved {
            if saved.cluster_id != input.state.cluster_id
                || saved.topic != input.options.topic
                || saved.partitions.is_empty()
            {
                return Err(Error::validation(
                    "Kafka snapshot cluster, topic or partition set mismatch",
                ));
            }
            let mut seen = BTreeSet::new();
            let bounded = !matches!(input.options.bound, KafkaBound::Unbounded);
            for p in &saved.partitions {
                if !seen.insert(p.partition)
                    || !partitions.contains(&p.partition)
                    || p.next_offset < 0
                    || p.stop_offset.is_some() != bounded
                    || p.stop_offset.is_some_and(|end| end < p.next_offset)
                {
                    return Err(Error::validation(
                        "invalid Kafka snapshot partition boundary",
                    ));
                }
                let (low, high) = input
                    .consumer
                    .fetch_watermarks(&input.options.topic, p.partition, IO_TIMEOUT)
                    .map_err(kafka_error)?;
                if p.next_offset < low || p.next_offset > high {
                    return Err(Error::validation(format!(
                        "Kafka offset no longer available for partition {}: next={}, retained=[{low},{high}]",
                        p.partition, p.next_offset
                    )));
                }
            }
            input.state = saved.clone();
        } else {
            input.add_partitions(&partitions, true)?;
        }
        input.assign()?;
        Ok(input)
    }
    fn partitions(consumer: &BaseConsumer, topic: &str) -> Result<Vec<i32>> {
        let metadata = consumer
            .fetch_metadata(Some(topic), IO_TIMEOUT)
            .map_err(kafka_error)?;
        let topic = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .ok_or_else(|| kafka_error("topic not found"))?;
        if topic.error().is_some() || topic.partitions().is_empty() {
            return Err(kafka_error("topic is unavailable or has no partitions"));
        }
        let mut partitions = topic
            .partitions()
            .iter()
            .map(|p| p.id())
            .collect::<Vec<_>>();
        partitions.sort_unstable();
        Ok(partitions)
    }
    fn add_partitions(&mut self, partitions: &[i32], initial: bool) -> Result<()> {
        let mut committed = BTreeMap::new();
        if initial && matches!(self.options.start, KafkaStart::Group) {
            let mut list = TopicPartitionList::new();
            for p in partitions {
                list.add_partition(&self.options.topic, *p);
            }
            for p in self
                .consumer
                .committed_offsets(list, IO_TIMEOUT)
                .map_err(kafka_error)?
                .elements()
            {
                if let Offset::Offset(offset) = p.offset() {
                    committed.insert(p.partition(), offset);
                }
            }
        }
        if initial {
            for offsets in [
                match &self.options.start {
                    KafkaStart::Specific(map) => Some(map),
                    _ => None,
                },
                match &self.options.bound {
                    KafkaBound::Specific(map) => Some(map),
                    _ => None,
                },
            ]
            .into_iter()
            .flatten()
            {
                if offsets.keys().copied().collect::<Vec<_>>() != partitions {
                    return Err(Error::unsupported(
                        "specific offsets currently require exactly one boundary for every topic partition",
                    ));
                }
            }
        }
        for partition in partitions {
            if self
                .state
                .partitions
                .iter()
                .any(|p| p.partition == *partition)
            {
                continue;
            }
            let (low, high) = self
                .consumer
                .fetch_watermarks(&self.options.topic, *partition, IO_TIMEOUT)
                .map_err(kafka_error)?;
            let next_offset = if !initial {
                low
            } else {
                match &self.options.start {
                    KafkaStart::Earliest => low,
                    KafkaStart::Latest => high,
                    KafkaStart::Specific(map) => map[partition],
                    KafkaStart::Group => match committed.get(partition) {
                        Some(offset) if *offset >= low && *offset <= high => *offset,
                        _ => match self.options.reset.as_str() {
                            "earliest" => low,
                            "latest" => high,
                            _ => {
                                return Err(Error::validation(format!(
                                    "no retained group offset for Kafka partition {partition}; configure startup mode or auto.offset.reset"
                                )));
                            }
                        },
                    },
                }
            };
            let stop_offset = match &self.options.bound {
                KafkaBound::Unbounded => None,
                KafkaBound::Latest => Some(high),
                KafkaBound::Specific(map) => Some(map[partition]),
            };
            if next_offset < low
                || next_offset > high
                || stop_offset.is_some_and(|end| end < next_offset)
            {
                return Err(Error::validation(format!(
                    "invalid Kafka partition {partition} range: next={next_offset}, stop={stop_offset:?}, retained=[{low},{high}]"
                )));
            }
            self.state.partitions.push(PartitionState {
                partition: *partition,
                next_offset,
                stop_offset,
                max_event: None,
            });
        }
        self.state.partitions.sort_by_key(|p| p.partition);
        Ok(())
    }
    fn assign(&self) -> Result<()> {
        let mut list = TopicPartitionList::new();
        for p in &self.state.partitions {
            if p.stop_offset != Some(p.next_offset) {
                list.add_partition_offset(
                    &self.options.topic,
                    p.partition,
                    Offset::Offset(p.next_offset),
                )
                .map_err(kafka_error)?;
            }
        }
        self.consumer.assign(&list).map_err(kafka_error)
    }
    pub fn snapshot(&self) -> KafkaState {
        self.state.clone()
    }
    pub fn watermark(&self, delay: i64) -> Option<i64> {
        let active = self
            .state
            .partitions
            .iter()
            .filter(|p| p.stop_offset != Some(p.next_offset));
        let mut minimum = None;
        for p in active {
            let time = p.max_event?;
            minimum = Some(minimum.map_or(time, |previous: i64| previous.min(time)));
        }
        minimum.map(|time| time.saturating_sub(delay))
    }
    pub fn poll(&mut self) -> Result<InputPoll> {
        if self
            .state
            .partitions
            .iter()
            .all(|p| p.stop_offset == Some(p.next_offset))
        {
            return Ok(InputPoll::End);
        }
        if matches!(self.options.bound, KafkaBound::Unbounded)
            && self.options.discovery_ms > 0
            && self.last_discovery.elapsed() >= Duration::from_millis(self.options.discovery_ms)
        {
            let partitions = Self::partitions(&self.consumer, &self.options.topic)?;
            if self
                .state
                .partitions
                .iter()
                .any(|p| !partitions.contains(&p.partition))
            {
                return Err(Error::validation(
                    "Kafka source lost a previously assigned partition",
                ));
            }
            let before = self.state.partitions.len();
            self.add_partitions(&partitions, false)?;
            if self.state.partitions.len() != before {
                self.assign()?;
            }
            self.last_discovery = Instant::now();
        }
        let mut rows = vec![];
        let mut projected_bytes = 0usize;
        let until = Instant::now() + Duration::from_millis(100);
        while rows.len() < BATCH_SIZE && Instant::now() < until {
            let timeout = if rows.is_empty() {
                until.saturating_duration_since(Instant::now())
            } else {
                Duration::ZERO
            };
            match self.consumer.poll(timeout) {
                None => break,
                Some(Err(KafkaError::PartitionEOF(partition))) => {
                    // EOF may advance over aborted transactions and control records.
                    let positions = self.consumer.position().map_err(kafka_error)?;
                    if let Some(position) = positions.find_partition(&self.options.topic, partition)
                        && let Offset::Offset(next) = position.offset()
                        && let Some(p) = self
                            .state
                            .partitions
                            .iter_mut()
                            .find(|p| p.partition == partition)
                    {
                        p.next_offset = p
                            .next_offset
                            .max(p.stop_offset.map_or(next, |end| next.min(end)));
                        if p.stop_offset == Some(p.next_offset) {
                            pause_partition(&self.consumer, &self.options.topic, partition)?;
                        }
                    }
                }
                Some(Err(error)) => return Err(kafka_error(error)),
                Some(Ok(message)) => {
                    let p = self
                        .state
                        .partitions
                        .iter_mut()
                        .find(|p| p.partition == message.partition())
                        .ok_or_else(|| {
                            Error::validation("Kafka delivered an unassigned partition")
                        })?;
                    if message.offset() < p.next_offset {
                        continue;
                    }
                    if p.stop_offset.is_some_and(|end| message.offset() >= end) {
                        p.next_offset = p.stop_offset.unwrap();
                        pause_partition(&self.consumer, &self.options.topic, p.partition)?;
                        continue;
                    }
                    let payload = message.payload().ok_or_else(|| {
                        Error::unsupported("Kafka tombstones require an explicit changelog format")
                    })?;
                    if payload.len() > 1024 * 1024 {
                        return Err(Error::new(
                            ErrorCode::ResourceExhausted,
                            "Kafka JSON record exceeds 1 MiB input limit",
                        ));
                    }
                    let physical = json_row(payload, &self.physical_schema)?;
                    let row = if let Some(projection) = &self.computed {
                        projection.row(physical)?
                    } else {
                        physical
                    };
                    if self.computed.is_some() {
                        projected_bytes =
                            projected_bytes.saturating_add(crate::computed::row_bytes(&row));
                        if projected_bytes > self.budget {
                            return Err(Error::new(
                                ErrorCode::ResourceExhausted,
                                "computed Kafka rows exceed Source budget",
                            ));
                        }
                    }
                    if let Some(index) = self.time_index
                        && let Value::Timestamp(time) = &row[index]
                    {
                        p.max_event =
                            Some(p.max_event.map_or(*time, |previous| previous.max(*time)));
                    }
                    p.next_offset = message
                        .offset()
                        .checked_add(1)
                        .ok_or_else(|| Error::validation("Kafka offset overflow"))?;
                    if p.stop_offset == Some(p.next_offset) {
                        pause_partition(&self.consumer, &self.options.topic, p.partition)?;
                    }
                    rows.push(row);
                }
            }
        }
        if rows.is_empty() {
            Ok(InputPoll::Idle)
        } else {
            let batch = to_batch(&self.schema, &rows)?;
            if self.computed.is_some() && batch.get_array_memory_size() > self.budget {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "computed Kafka batch exceeds Source budget",
                ));
            }
            Ok(InputPoll::Batch(batch))
        }
    }
}
