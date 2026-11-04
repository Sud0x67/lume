//! Recoverable Kafka publication: a durable local journal plus a transactional
//! commit marker. A new producer fences old attempts before testing visibility.
use crate::{
    columnar::{arrow_error, batch_rows},
    scalar::{decimal_text, timestamp_text},
    storage,
};
use arrow::record_batch::RecordBatch;
use lume_application::{KafkaDelivery, KafkaSinkOptions};
use lume_core::*;
use rdkafka::{
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, ResourceSpecifier},
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode},
    producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext},
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const RECORD_LIMIT: usize = 1024 * 1024;
const JOURNAL_LIMIT: u64 = 256 * 1024 * 1024;
fn kafka_error(error: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, format!("Kafka sink: {error}"))
}

#[derive(Default)]
struct DeliveryCheck(Mutex<Option<String>>);
impl ClientContext for DeliveryCheck {}
impl ProducerContext for DeliveryCheck {
    type DeliveryOpaque = ();
    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        if let Err((error, _)) = result {
            *self.0.lock().unwrap() = Some(error.to_string());
        }
    }
}
type CheckedProducer = BaseProducer<DeliveryCheck>;
fn producer(brokers: &str, transaction_id: Option<&str>) -> Result<CheckedProducer> {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", brokers)
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "10000")
        .set("queue.buffering.max.kbytes", "2048");
    if let Some(id) = transaction_id {
        config
            .set("transactional.id", id)
            .set("transaction.timeout.ms", "60000");
    }
    config
        .create_with_context(DeliveryCheck::default())
        .map_err(kafka_error)
}
fn flush(producer: &CheckedProducer) -> Result<()> {
    producer.flush(IO_TIMEOUT).map_err(kafka_error)?;
    if let Some(error) = producer.context().0.lock().unwrap().as_ref() {
        return Err(kafka_error(error));
    }
    Ok(())
}
fn send(
    producer: &CheckedProducer,
    topic: &str,
    partition: i32,
    key: Option<&str>,
    payload: &str,
) -> Result<()> {
    let deadline = Instant::now() + IO_TIMEOUT;
    loop {
        let mut record = BaseRecord::<str, str>::to(topic)
            .partition(partition)
            .payload(payload);
        record.key = key;
        match producer.send(record) {
            Ok(()) => {
                producer.poll(Duration::ZERO);
                return Ok(());
            }
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _))
                if Instant::now() < deadline =>
            {
                producer.poll(Duration::from_millis(10));
            }
            Err((error, _)) => return Err(kafka_error(error)),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    version: u32,
    id: String,
    brokers: String,
    topic: String,
    marker_topic: String,
    transactional_id: String,
    cluster_id: String,
    partitions: Vec<i32>,
}
fn metadata(producer: &CheckedProducer, topic: &str) -> Result<(String, Vec<i32>)> {
    let metadata = producer
        .client()
        .fetch_metadata(Some(topic), IO_TIMEOUT)
        .map_err(kafka_error)?;
    let topic = metadata
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .ok_or_else(|| kafka_error("topic not found"))?;
    if topic.error().is_some() || topic.partitions().is_empty() {
        return Err(kafka_error("topic is unavailable"));
    }
    let mut partitions = topic
        .partitions()
        .iter()
        .map(|p| p.id())
        .collect::<Vec<_>>();
    partitions.sort_unstable();
    let cluster = producer
        .client()
        .fetch_cluster_id(IO_TIMEOUT)
        .ok_or_else(|| kafka_error("broker has no cluster ID"))?;
    Ok((cluster, partitions))
}
fn check_topics(brokers: &str, output: &str, marker: Option<&str>) -> Result<()> {
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .map_err(kafka_error)?;
    let mut resources = vec![ResourceSpecifier::Topic(output)];
    if let Some(marker) = marker {
        resources.push(ResourceSpecifier::Topic(marker));
    }
    let configs = futures_executor::block_on(admin.describe_configs(
        &resources,
        &AdminOptions::new().request_timeout(Some(IO_TIMEOUT)),
    ))
    .map_err(kafka_error)?;
    for (resource, result) in resources.iter().zip(configs) {
        let config = result.map_err(kafka_error)?;
        let cleanup = config
            .get("cleanup.policy")
            .and_then(|entry| entry.value.as_deref())
            .ok_or_else(|| kafka_error("cannot verify topic cleanup.policy"))?;
        let expected = if *resource == ResourceSpecifier::Topic(output) {
            "delete"
        } else {
            "compact"
        };
        if cleanup != expected {
            return Err(Error::validation(format!(
                "Kafka {:?} requires cleanup.policy={expected}, got {cleanup}",
                resource
            )));
        }
    }
    Ok(())
}
impl Identity {
    fn digest(&self) -> Result<String> {
        Ok(storage::hash_bytes(
            &serde_json::to_vec(self).map_err(arrow_error)?,
        ))
    }
    fn genesis_key(&self) -> String {
        format!("lume-genesis/{}", self.id)
    }
    fn epoch_key(&self, epoch: u64) -> String {
        format!("lume-epoch/{}/{epoch}", self.id)
    }
    fn check(&self, producer: &CheckedProducer) -> Result<()> {
        if self.version != 1 || self.partitions.is_empty() {
            return Err(Error::validation("invalid Kafka sink identity"));
        }
        let (cluster, partitions) = metadata(producer, &self.topic)?;
        if cluster != self.cluster_id || self.partitions.iter().any(|p| !partitions.contains(p)) {
            return Err(Error::validation(
                "Kafka output cluster or partition identity changed",
            ));
        }
        let (cluster, partitions) = metadata(producer, &self.marker_topic)?;
        if cluster != self.cluster_id || partitions != [0] {
            return Err(Error::validation(
                "Kafka marker topic must remain in the same cluster with one partition",
            ));
        }
        check_topics(&self.brokers, &self.topic, Some(&self.marker_topic))
    }
    fn initialize(options: &KafkaSinkOptions, directory: &Path) -> Result<(Self, CheckedProducer)> {
        let path = directory.join("kafka-sink-identity.json");
        let prefix = options.transactional_prefix.as_ref().unwrap();
        let marker = options.marker_topic.as_ref().unwrap();
        let identity = if path.exists() {
            let identity: Self = serde_json::from_slice(&fs::read(&path).map_err(arrow_error)?)
                .map_err(arrow_error)?;
            if identity.brokers != options.brokers
                || identity.topic != options.topic
                || identity.marker_topic != *marker
                || identity.transactional_id != format!("{prefix}-{}", identity.id)
            {
                return Err(Error::validation(
                    "Kafka sink configuration differs from lineage identity",
                ));
            }
            identity
        } else {
            let mut random = [0_u8; 16];
            getrandom::fill(&mut random).map_err(kafka_error)?;
            let id = random
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let probe = producer(&options.brokers, None)?;
            let (cluster_id, partitions) = metadata(&probe, &options.topic)?;
            let identity = Self {
                version: 1,
                transactional_id: format!("{prefix}-{id}"),
                id,
                brokers: options.brokers.clone(),
                topic: options.topic.clone(),
                marker_topic: marker.clone(),
                cluster_id,
                partitions,
            };
            identity.check(&probe)?;
            storage::atomic_publish(&path, &serde_json::to_vec(&identity).map_err(arrow_error)?)?;
            identity
        };
        let producer = producer(&identity.brokers, Some(&identity.transactional_id))?;
        identity.check(&producer)?;
        producer
            .init_transactions(IO_TIMEOUT)
            .map_err(kafka_error)?;
        let (genesis, _) = scan_markers(&identity, None)?;
        let digest = identity.digest()?;
        let ready = directory.join("kafka-sink-ready");
        match genesis {
            Some(value) if value == digest => {}
            Some(_) => return Err(Error::validation("Kafka marker lineage genesis changed")),
            None if ready.exists()
                || fs::read_dir(directory).map_err(arrow_error)?.any(|entry| {
                    entry.is_ok_and(|entry| {
                        entry
                            .file_name()
                            .to_string_lossy()
                            .starts_with("checkpoint-")
                    })
                }) =>
            {
                return Err(Error::validation(
                    "Kafka marker lineage genesis is missing; refusing to replay",
                ));
            }
            None => {
                producer.begin_transaction().map_err(kafka_error)?;
                send(
                    &producer,
                    &identity.marker_topic,
                    0,
                    Some(&identity.genesis_key()),
                    &digest,
                )?;
                flush(&producer)?;
                producer
                    .commit_transaction(IO_TIMEOUT)
                    .map_err(kafka_error)?;
            }
        }
        if !ready.exists() {
            storage::atomic_publish(&ready, digest.as_bytes())?;
        }
        Ok((identity, producer))
    }
}

/// Prove absence only after consuming the fixed marker log boundary. An EOF
/// below that boundary (e.g. another open transaction) is not proof of absence.
fn scan_markers(
    identity: &Identity,
    epoch: Option<u64>,
) -> Result<(Option<String>, Option<String>)> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &identity.brokers)
        .set("group.id", "lume-marker-reader")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true")
        .set("auto.offset.reset", "error")
        .set("allow.auto.create.topics", "false")
        .set("queued.max.messages.kbytes", "1024")
        .create()
        .map_err(kafka_error)?;
    let (low, high) = consumer
        .fetch_watermarks(&identity.marker_topic, 0, IO_TIMEOUT)
        .map_err(kafka_error)?;
    let mut list = TopicPartitionList::new();
    list.add_partition_offset(&identity.marker_topic, 0, Offset::Offset(low))
        .map_err(kafka_error)?;
    consumer.assign(&list).map_err(kafka_error)?;
    let (mut next, mut count, mut bytes) = (low, 0_u64, 0_usize);
    let (mut genesis, mut decision) = (None, None);
    let genesis_key = identity.genesis_key();
    let epoch_key = epoch.map(|epoch| identity.epoch_key(epoch));
    let deadline = Instant::now() + IO_TIMEOUT;
    while next < high {
        if Instant::now() >= deadline {
            return Err(kafka_error(
                "timed out proving marker log boundary; decision remains unresolved",
            ));
        }
        match consumer.poll(Duration::from_millis(50)) {
            None => {}
            Some(Err(KafkaError::PartitionEOF(_))) => {
                let positions = consumer.position().map_err(kafka_error)?;
                if let Some(position) = positions.find_partition(&identity.marker_topic, 0)
                    && let Offset::Offset(offset) = position.offset()
                {
                    next = next.max(offset);
                }
            }
            Some(Err(error)) => return Err(kafka_error(error)),
            Some(Ok(message)) => {
                if message.offset() >= high {
                    next = high;
                    continue;
                }
                next = message.offset() + 1;
                count += 1;
                bytes += message.payload_len() + message.key_len();
                if count > 1_000_000 || bytes > 64 * 1024 * 1024 {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "Kafka marker scan exceeds local budget",
                    ));
                }
                let key = message.key().unwrap_or_default();
                if key == genesis_key.as_bytes()
                    || epoch_key
                        .as_ref()
                        .is_some_and(|expected| key == expected.as_bytes())
                {
                    let value = message
                        .payload()
                        .map(|payload| std::str::from_utf8(payload).map(str::to_owned))
                        .transpose()
                        .map_err(kafka_error)?;
                    if key == genesis_key.as_bytes() {
                        genesis = value;
                    } else {
                        decision = value;
                    }
                }
            }
        }
    }
    Ok((genesis, decision))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedKafka {
    pub identity: Identity,
    pub epoch: u64,
    pub journal: String,
    pub sha256: String,
    pub bytes: u64,
    pub records: u64,
}
impl PreparedKafka {
    fn marker(&self) -> String {
        storage::hash_bytes(
            format!(
                "v1:{}:{}:{}:{}",
                self.identity.id, self.epoch, self.sha256, self.records
            )
            .as_bytes(),
        )
    }
    pub fn commit(&self, ready: impl FnMut() -> Result<()>) -> Result<()> {
        let producer = producer(
            &self.identity.brokers,
            Some(&self.identity.transactional_id),
        )?;
        self.identity.check(&producer)?;
        // Fencing resolves an old in-flight transaction before marker absence
        // can authorize replay of the durable journal.
        producer
            .init_transactions(IO_TIMEOUT)
            .map_err(kafka_error)?;
        let (genesis, decision) = scan_markers(&self.identity, Some(self.epoch))?;
        if genesis.as_deref() != Some(&self.identity.digest()?) {
            return Err(Error::validation(
                "Kafka marker lineage genesis is missing or changed",
            ));
        }
        let marker = self.marker();
        if let Some(decision) = decision {
            if decision != marker {
                return Err(Error::validation(
                    "Kafka epoch marker disagrees with durable journal",
                ));
            }
            return Ok(());
        }
        self.publish(&producer, ready)
    }
    fn publish(
        &self,
        producer: &CheckedProducer,
        mut ready: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        if self.bytes > JOURNAL_LIMIT
            || fs::metadata(&self.journal).map_err(arrow_error)?.len() != self.bytes
            || storage::hash_file(Path::new(&self.journal))? != self.sha256
        {
            return Err(Error::validation(
                "Kafka prepared journal checksum or size mismatch",
            ));
        }
        producer.begin_transaction().map_err(kafka_error)?;
        let mut reader = BufReader::new(File::open(&self.journal).map_err(arrow_error)?);
        let mut count = 0;
        loop {
            let mut line = String::new();
            let read = reader
                .by_ref()
                .take(RECORD_LIMIT as u64 + 1)
                .read_line(&mut line)
                .map_err(arrow_error)?;
            if read == 0 {
                break;
            }
            if read > RECORD_LIMIT || !line.ends_with('\n') {
                return Err(Error::validation("invalid Kafka journal record length"));
            }
            let partition =
                self.identity.partitions[count as usize % self.identity.partitions.len()];
            send(
                producer,
                &self.identity.topic,
                partition,
                None,
                line.trim_end_matches('\n'),
            )?;
            count += 1;
        }
        if count != self.records {
            return Err(Error::validation("Kafka journal record count mismatch"));
        }
        send(
            producer,
            &self.identity.marker_topic,
            0,
            Some(&self.identity.epoch_key(self.epoch)),
            &self.marker(),
        )?;
        flush(producer)?;
        ready()?;
        producer.commit_transaction(IO_TIMEOUT).map_err(kafka_error)
    }
}

pub struct KafkaSink {
    options: KafkaSinkOptions,
    identity: Option<Identity>,
    producer: Option<CheckedProducer>,
    partitions: Vec<i32>,
    directory: Option<PathBuf>,
    pending: Option<PathBuf>,
    writer: Option<BufWriter<File>>,
    records: u64,
    bytes: u64,
    last_epoch: u64,
}
impl KafkaSink {
    pub fn open(table: &Table, directory: Option<&Path>) -> Result<Self> {
        let options = KafkaSinkOptions::parse(table)?;
        let mut sink = Self {
            options,
            identity: None,
            producer: None,
            partitions: vec![],
            directory: None,
            pending: None,
            writer: None,
            records: 0,
            bytes: 0,
            last_epoch: 0,
        };
        if sink.options.delivery == KafkaDelivery::ExactlyOnce {
            let directory = directory.ok_or_else(|| {
                Error::validation("exactly-once Kafka output requires durable checkpoint storage")
            })?;
            let directory = fs::canonicalize(directory).map_err(arrow_error)?;
            let (identity, producer) = Identity::initialize(&sink.options, &directory)?;
            sink.directory = Some(directory);
            sink.identity = Some(identity);
            sink.producer = Some(producer);
            sink.begin_epoch()?;
        } else {
            let producer = producer(&sink.options.brokers, None)?;
            sink.partitions = metadata(&producer, &sink.options.topic)?.1;
            check_topics(&sink.options.brokers, &sink.options.topic, None)?;
            sink.producer = Some(producer);
        }
        Ok(sink)
    }
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.identity.is_some() && self.writer.is_none() {
            return Err(Error::new(ErrorCode::Internal, "Kafka epoch is not open"));
        }
        for row in batch_rows(batch)? {
            let payload = encode_row(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str()),
                &row,
            )?;
            if payload.len() >= RECORD_LIMIT {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "Kafka output JSON record exceeds 1 MiB",
                ));
            }
            if let Some(writer) = &mut self.writer {
                self.bytes += payload.len() as u64 + 1;
                if self.bytes > JOURNAL_LIMIT {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "Kafka epoch journal exceeds 256 MiB; shorten checkpoint interval",
                    ));
                }
                writer.write_all(payload.as_bytes()).map_err(arrow_error)?;
                writer.write_all(b"\n").map_err(arrow_error)?;
            } else if let Some(producer) = &self.producer {
                let partition = self.partitions[self.records as usize % self.partitions.len()];
                send(producer, &self.options.topic, partition, None, &payload)?;
            }
            self.records += 1;
        }
        Ok(())
    }
    pub fn prepare(&mut self, epoch: u64) -> Result<Option<PreparedKafka>> {
        if let Some(mut writer) = self.writer.take() {
            if self.records == 0 {
                drop(writer);
                self.remove_pending();
                return Ok(None);
            }
            writer.flush().map_err(arrow_error)?;
            writer.get_ref().sync_all().map_err(arrow_error)?;
            drop(writer);
            let pending = self.pending.as_ref().unwrap();
            let sha256 = storage::hash_file(pending)?;
            let journal = self
                .directory
                .as_ref()
                .unwrap()
                .join(format!("kafka-journal-{epoch:020}-{sha256}.jsonl"));
            if let Err(error) = fs::hard_link(pending, &journal)
                && (error.kind() != std::io::ErrorKind::AlreadyExists
                    || storage::hash_file(&journal)? != sha256)
            {
                return Err(arrow_error(error));
            }
            File::open(self.directory.as_ref().unwrap())
                .and_then(|file| file.sync_all())
                .map_err(arrow_error)?;
            let prepared = PreparedKafka {
                identity: self.identity.as_ref().unwrap().clone(),
                epoch,
                journal: journal.to_string_lossy().into_owned(),
                sha256,
                bytes: self.bytes,
                records: self.records,
            };
            self.remove_pending();
            Ok(Some(prepared))
        } else {
            if self.identity.is_some() {
                return Err(Error::new(
                    ErrorCode::Internal,
                    "Kafka epoch was already prepared",
                ));
            }
            if let Some(producer) = &self.producer {
                flush(producer)?;
            }
            Ok(None)
        }
    }
    fn remove_pending(&mut self) {
        if let Some(path) = self.pending.take() {
            let _ = fs::remove_file(path);
        }
    }
    pub fn begin_epoch(&mut self) -> Result<()> {
        if let Some(directory) = &self.directory {
            if self.writer.is_some() {
                return Err(Error::new(ErrorCode::Internal, "Kafka epoch already open"));
            }
            let path = directory.join(format!(
                ".kafka-pending-{}-{}",
                std::process::id(),
                storage::now()
            ));
            self.writer = Some(BufWriter::new(
                File::options()
                    .create_new(true)
                    .write(true)
                    .open(&path)
                    .map_err(arrow_error)?,
            ));
            self.pending = Some(path);
            self.records = 0;
            self.bytes = 0;
        }
        Ok(())
    }
    pub fn commit_live(
        &mut self,
        prepared: &PreparedKafka,
        ready: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        if self.identity.as_ref() != Some(&prepared.identity) || prepared.epoch <= self.last_epoch {
            return Err(Error::new(
                ErrorCode::Internal,
                "Kafka live epoch identity or order mismatch",
            ));
        }
        prepared.publish(self.producer.as_ref().unwrap(), ready)?;
        self.last_epoch = prepared.epoch;
        Ok(())
    }
}
impl Drop for KafkaSink {
    fn drop(&mut self) {
        self.writer.take();
        if let Some(pending) = self.pending.take() {
            let _ = fs::remove_file(pending);
        }
    }
}

fn encode_row<'a>(names: impl Iterator<Item = &'a str>, row: &[Value]) -> Result<String> {
    let object = names
        .zip(row)
        .map(|(name, value)| {
            let value = match value {
                Value::Null => serde_json::Value::Null,
                Value::Boolean(value) => (*value).into(),
                Value::Int(value) => (*value).into(),
                Value::Float(value) => serde_json::Number::from_f64(*value)
                    .map(serde_json::Value::Number)
                    .ok_or_else(|| Error::validation("non-finite Kafka JSON number"))?,
                Value::Decimal(value, scale) => serde_json::Value::Number(
                    decimal_text(*value, *scale).parse().map_err(arrow_error)?,
                ),
                Value::String(value) => value.clone().into(),
                Value::Timestamp(value) => timestamp_text(*value).into(),
            };
            Ok((name.to_owned(), value))
        })
        .collect::<Result<serde_json::Map<_, _>>>()?;
    serde_json::to_string(&object).map_err(arrow_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn kafka_json_preserves_numeric_types_and_decimal_precision() {
        let json = encode_row(
            ["id", "amount", "text"].into_iter(),
            &[
                Value::Int(i64::MAX),
                Value::Decimal(12345678901234567890123456789012345678, 8),
                Value::String("a\n\"b".into()),
            ],
        )
        .unwrap();
        let decoded: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded["id"].as_i64(), Some(i64::MAX));
        assert_eq!(
            decoded["amount"].as_number().unwrap().to_string(),
            "123456789012345678901234567890.12345678"
        );
        assert_eq!(decoded["text"], "a\n\"b");
        assert!(encode_row(["n"].into_iter(), &[Value::Float(f64::NAN)]).is_err());
    }
}
