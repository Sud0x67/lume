//! Immutable v2 hash partition sets, using the frozen bounded frame codec.
//! The current consumer reads the complete set; partition-parallel computation
//! and multi-input coordination are separate scheduling work.
use crate::{
    columnar::{arrow_error, value_at},
    shuffle,
    shuffle_io::{FilePart, Reader, Writer, check},
    source::{InputPoll, SourceState},
    storage,
    task_input::TaskInput,
    wire::v1,
};
use arrow::{array::UInt32Array, compute::take_record_batch};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Routing {
    pub version: u32,
    pub partitions: u16,
    pub keys: Vec<usize>,
}
impl From<&HashPartitioning> for Routing {
    fn from(p: &HashPartitioning) -> Self {
        Self {
            version: p.version,
            partitions: p.partitions,
            keys: p.keys.clone(),
        }
    }
}
impl From<Routing> for HashPartitioning {
    fn from(p: Routing) -> Self {
        Self {
            version: p.version,
            partitions: p.partitions,
            keys: p.keys,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionSet {
    pub version: u32,
    pub job: String,
    pub producer: String,
    pub fingerprint: String,
    pub schema: v1::Schema,
    pub routing: Routing,
    files: Vec<FilePart>,
    pub source: SourceState,
    pub boundary_sha256: String,
}
pub fn manifest(root: &Path, producer: &str) -> PathBuf {
    root.join(format!("set-{producer}.json"))
}
fn base_config(config: &SessionConfig) -> Result<SessionConfig> {
    if config.memory_limit_bytes < 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "partitioned shuffle requires at least 1 MiB task budget",
        ));
    }
    let mut config = config.clone();
    config.memory_limit_bytes /= 3;
    Ok(config)
}
pub(crate) fn fingerprint(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    routing: &HashPartitioning,
) -> Result<String> {
    Ok(storage::hash_bytes(
        &serde_json::to_vec(&(shuffle::fingerprint(plan, config)?, Routing::from(routing)))
            .map_err(arrow_error)?,
    ))
}
impl PartitionSet {
    pub fn member_rows(&self, partition: u16) -> Option<u64> {
        self.files.get(usize::from(partition)).map(|p| p.rows)
    }
    pub fn rows(&self) -> u64 {
        self.files.iter().map(|p| p.rows).sum()
    }
    pub fn bytes(&self) -> u64 {
        self.files.iter().map(|p| p.bytes).sum()
    }
    pub fn progress(&self, phase: &str) -> HashShuffleProgress {
        HashShuffleProgress {
            phase: phase.into(),
            routing: self.routing.clone().into(),
            partitions: self
                .files
                .iter()
                .enumerate()
                .map(|(i, p)| PartitionProgress {
                    partition: i as u16,
                    rows: p.rows,
                    bytes: p.bytes,
                    frames: p.frames,
                })
                .collect(),
        }
    }
}
pub fn inspect(
    root: &Path,
    job: &str,
    producer: &str,
    plan: &PhysicalPlan,
    config: &SessionConfig,
    routing: &HashPartitioning,
) -> Result<PartitionSet> {
    if !shuffle::safe_id(producer) || !shuffle::safe_id(job) {
        return Err(Error::validation("invalid partition set identity"));
    }
    routing.validate(&shuffle::source_schema(plan))?;
    let set: PartitionSet = shuffle::read(&manifest(root, producer))?;
    if set
        .files
        .iter()
        .try_fold(0u64, |n, p| n.checked_add(p.rows))
        .is_none()
        || set
            .files
            .iter()
            .try_fold(0u64, |n, p| n.checked_add(p.bytes))
            .is_none()
    {
        return Err(Error::validation("partition set count overflow"));
    }
    let schema: Schema = set.schema.iter().cloned().map(Into::into).collect();
    if set.version != 2
        || set.job != job
        || set.producer != producer
        || set.fingerprint != fingerprint(plan, config, routing)?
        || set.routing != Routing::from(routing)
        || set.files.len() != usize::from(routing.partitions)
        || schema != shuffle::source_schema(plan)
        || set.rows() != set.source.offset
        || set.boundary_sha256 != storage::hash_file(&root.join("input.json"))?
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "partition set identity/schema/routing/boundary mismatch",
        ));
    }
    for (index, part) in set.files.iter().enumerate() {
        if part.file != format!("data-{producer}-p{index}.lshuf")
            || part.bytes < 8
            || part.frames > part.bytes / 44
        {
            return Err(Error::validation(
                "partition member identity or bounds mismatch",
            ));
        }
    }
    Ok(set)
}
pub fn validate_files(
    root: &Path,
    job: &str,
    producer: &str,
    plan: &PhysicalPlan,
    config: &SessionConfig,
    routing: &HashPartitioning,
    control: &dyn ExecutionControl,
) -> Result<PartitionSet> {
    let set = inspect(root, job, producer, plan, config, routing)?;
    for part in &set.files {
        Reader::open(root, part.clone(), shuffle::source_schema(plan), control)?;
    }
    Ok(set)
}
pub fn produce(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    root: &Path,
    identity: (&str, &str),
    routing: &HashPartitioning,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
) -> Result<ExecutionResult> {
    let (job, producer) = identity;
    let schema = shuffle::source_schema(plan);
    routing.validate(&schema)?;
    let base = base_config(config)?;
    // Reuse the established Source boundary protocol. A bounded second pass
    // partitions the sealed input; no extra Source scan or input reselection.
    let mut result = shuffle::produce(plan, &base, root, job, producer, control, observer)?;
    let original = shuffle::inspect(root, job, producer, plan, &base)?;
    let mut input = shuffle::ShuffleInput::open(root, job, producer, plan, &base, control)?;
    let mut writers = (0..routing.partitions)
        .map(|i| Writer::create(root, &format!("{producer}-p{i}"), 4096))
        .collect::<Result<Vec<_>>>()?;
    loop {
        check(control)?;
        let batch = match input.poll()? {
            InputPoll::End => break,
            InputPoll::Batch(batch) => batch,
            InputPoll::Idle => continue,
        };
        if batch.get_array_memory_size() > config.memory_limit_bytes / 3 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "partition routing input exceeds reserved workspace",
            ));
        }
        let mut indices = vec![Vec::new(); usize::from(routing.partitions)];
        for row in 0..batch.num_rows() {
            check(control)?;
            let keys = routing
                .keys
                .iter()
                .map(|index| value_at(batch.column(*index).as_ref(), row))
                .collect::<Result<Vec<_>>>()?;
            indices[routing.partition(&keys)?].push(row as u32);
        }
        for (index, rows) in indices.into_iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            check(control)?;
            let subset =
                take_record_batch(&batch, &UInt32Array::from(rows)).map_err(arrow_error)?;
            writers[index].append(&subset, control)?;
        }
        observer.hash_shuffle_progress(&HashShuffleProgress {
            phase: "partitioning".into(),
            routing: routing.clone(),
            partitions: writers
                .iter()
                .enumerate()
                .map(|(i, w)| PartitionProgress {
                    partition: i as u16,
                    rows: w.rows,
                    bytes: w.bytes,
                    frames: w.frames,
                })
                .collect(),
        });
    }
    let files = writers
        .into_iter()
        .map(Writer::seal)
        .collect::<Result<Vec<_>>>()?;
    let set = PartitionSet {
        version: 2,
        job: job.into(),
        producer: producer.into(),
        fingerprint: fingerprint(plan, config, routing)?,
        schema: schema.iter().map(Into::into).collect(),
        routing: routing.into(),
        files,
        source: original.source,
        boundary_sha256: original.boundary_sha256,
    };
    if set.rows() != set.source.offset {
        return Err(Error::validation("partition set lost Source rows"));
    }
    check(control)?;
    let location = manifest(root, producer);
    shuffle::publish(&location, &set)?;
    observer.hash_shuffle_progress(&set.progress("sealed"));
    observer.shuffle_progress(&ShuffleProgress {
        phase: "sealed".into(),
        rows: set.rows(),
        frames: set.files.iter().map(|p| p.frames).sum(),
        bytes: set.bytes(),
    });
    result.output_files = vec![location.to_string_lossy().into_owned()];
    Ok(result)
}
pub struct PartitionSetInput {
    root: PathBuf,
    set: PartitionSet,
    schema: Schema,
    index: usize,
    reader: Option<Reader>,
    control: Arc<dyn ExecutionControl>,
}
pub(crate) struct MemberInput(PartitionSetInput);
impl MemberInput {
    pub fn open(
        root: &Path,
        identity: (&str, &str),
        plan: &PhysicalPlan,
        config: &SessionConfig,
        routing: &HashPartitioning,
        index: usize,
        control: Arc<dyn ExecutionControl>,
    ) -> Result<Self> {
        let mut input = PartitionSetInput::open(root, identity, plan, config, routing, control)?;
        let member = input
            .set
            .files
            .get(index)
            .cloned()
            .ok_or_else(|| Error::validation("partition index outside set"))?;
        input.set.files = vec![member];
        Ok(Self(input))
    }
}
impl TaskInput for MemberInput {
    fn poll(&mut self) -> Result<InputPoll> {
        self.0.poll()
    }
    fn snapshot(&self) -> Result<SourceState> {
        Err(Error::unsupported(
            "individual partitions do not represent a recoverable Source cut",
        ))
    }
    fn is_partitioned(&self) -> bool {
        false
    }
    fn partition_watermark(&self, _: i64) -> Option<i64> {
        None
    }
    fn delay(&self, _: usize) -> Duration {
        Duration::ZERO
    }
}
impl PartitionSetInput {
    pub fn open(
        root: &Path,
        identity: (&str, &str),
        plan: &PhysicalPlan,
        config: &SessionConfig,
        routing: &HashPartitioning,
        control: Arc<dyn ExecutionControl>,
    ) -> Result<Self> {
        let set = inspect(root, identity.0, identity.1, plan, config, routing)?;
        Ok(Self {
            root: root.to_owned(),
            set,
            schema: shuffle::source_schema(plan),
            index: 0,
            reader: None,
            control,
        })
    }
}
impl TaskInput for PartitionSetInput {
    fn poll(&mut self) -> Result<InputPoll> {
        loop {
            check(self.control.as_ref())?;
            if self.index == self.set.files.len() {
                return Ok(InputPoll::End);
            }
            if self.reader.is_none() {
                self.reader = Some(Reader::open(
                    &self.root,
                    self.set.files[self.index].clone(),
                    self.schema.clone(),
                    self.control.as_ref(),
                )?);
            }
            if let Some(batch) = self.reader.as_mut().unwrap().next()? {
                return Ok(InputPoll::Batch(batch));
            }
            self.reader = None;
            self.index += 1;
        }
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(self.set.source.clone())
    }
    fn is_partitioned(&self) -> bool {
        false
    }
    fn partition_watermark(&self, _: i64) -> Option<i64> {
        None
    }
    fn delay(&self, _: usize) -> Duration {
        Duration::ZERO
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lume_sql::FlinkSqlFrontend;
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Control(AtomicBool);
    impl ExecutionControl for Control {
        fn cancelled(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "lume-hash-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn plan(sql: &str) -> (PhysicalPlan, SessionConfig) {
        let mut s = Session::default();
        s.config.mode = ExecutionMode::Batch;
        s.config.memory_limit_bytes = 4 * 1024 * 1024;
        for st in FlinkSqlFrontend.parse(sql).unwrap() {
            if let Prepared::Plan(p) = s.prepare(st).unwrap() {
                return (p, s.config);
            }
        }
        panic!("plan")
    }
    #[test]
    fn partition_members_preserve_duplicates_null_unicode_and_decimal_routing() {
        let root = Temp::new();
        let (p, c) = plan(
            "SELECT * FROM (VALUES (1,0.10,'用户🦀'),(1,0.10,'用户🦀'),(2,0.20,'é'),(CAST(NULL AS INT),0.30,'x'),(1,0.10,'other')) AS t(k,d,pad)",
        );
        let routing = HashPartitioning {
            partitions: 7,
            keys: vec![0, 1],
            version: 1,
        };
        let control = Arc::new(Control(AtomicBool::new(false)));
        produce(
            &p,
            &c,
            &root.0,
            ("job", "source"),
            &routing,
            control.as_ref(),
            &mut NoopObserver,
        )
        .unwrap();
        let set =
            validate_files(&root.0, "job", "source", &p, &c, &routing, control.as_ref()).unwrap();
        assert_eq!(set.rows(), 5);
        assert_eq!(set.files.len(), 7);
        assert!(set.files.iter().any(|part| part.rows == 0));
        let mut count = 0;
        let mut actual_rows = vec![];
        for (index, part) in set.files.iter().enumerate() {
            let mut reader = Reader::open(
                &root.0,
                part.clone(),
                shuffle::source_schema(&p),
                control.as_ref(),
            )
            .unwrap();
            while let Some(batch) = reader.next().unwrap() {
                for row in 0..batch.num_rows() {
                    let values = routing
                        .keys
                        .iter()
                        .map(|k| value_at(batch.column(*k).as_ref(), row).unwrap())
                        .collect::<Vec<_>>();
                    let row = batch
                        .columns()
                        .iter()
                        .map(|column| value_at(column.as_ref(), row).unwrap().key())
                        .collect::<Vec<_>>();
                    actual_rows.push(row);
                    assert_eq!(routing.partition(&values).unwrap(), index);
                    count += 1;
                }
            }
        }
        assert_eq!(count, 5);
        let mut expected = vec![
            vec![
                Value::Int(1),
                Value::Decimal(10, 2),
                Value::String("用户🦀".into()),
            ],
            vec![
                Value::Int(1),
                Value::Decimal(10, 2),
                Value::String("用户🦀".into()),
            ],
            vec![
                Value::Int(2),
                Value::Decimal(20, 2),
                Value::String("é".into()),
            ],
            vec![
                Value::Null,
                Value::Decimal(30, 2),
                Value::String("x".into()),
            ],
            vec![
                Value::Int(1),
                Value::Decimal(10, 2),
                Value::String("other".into()),
            ],
        ]
        .into_iter()
        .map(|r| r.iter().map(Value::key).collect::<Vec<_>>())
        .collect::<Vec<_>>();
        actual_rows.sort();
        expected.sort();
        assert_eq!(actual_rows, expected);
        let mut input =
            PartitionSetInput::open(&root.0, ("job", "source"), &p, &c, &routing, control).unwrap();
        let mut rows = 0;
        while let InputPoll::Batch(batch) = input.poll().unwrap() {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 5);
        assert_eq!(input.snapshot().unwrap().offset, 5);
    }
    #[test]
    fn recomputation_reuses_fixed_input_and_member_corruption_or_routing_change_rejects() {
        let root = Temp::new();
        let inputs = root.0.join("input");
        std::fs::create_dir(&inputs).unwrap();
        std::fs::write(inputs.join("a.json"), "{\"v\":1}\n{\"v\":2}\n").unwrap();
        let work = root.0.join("shuffle");
        let (p, c) = plan(&format!(
            "CREATE TABLE t(v BIGINT) WITH ('connector'='filesystem','format'='json','path'='{}'); SELECT * FROM t",
            inputs.display()
        ));
        let routing = HashPartitioning {
            partitions: 4,
            keys: vec![0],
            version: 1,
        };
        let control = Control(AtomicBool::new(false));
        produce(
            &p,
            &c,
            &work,
            ("job", "a1"),
            &routing,
            &control,
            &mut NoopObserver,
        )
        .unwrap();
        std::fs::write(inputs.join("later.json"), "{\"v\":999}\n").unwrap();
        produce(
            &p,
            &c,
            &work,
            ("job", "a2"),
            &routing,
            &control,
            &mut NoopObserver,
        )
        .unwrap();
        let set = inspect(&work, "job", "a2", &p, &c, &routing).unwrap();
        assert_eq!(set.rows(), 2);
        let mut changed = routing.clone();
        changed.partitions = 3;
        assert!(inspect(&work, "job", "a2", &p, &c, &changed).is_err());
        std::fs::remove_file(work.join(&set.files[0].file)).unwrap();
        assert!(validate_files(&work, "job", "a2", &p, &c, &routing, &control).is_err());
    }
    #[test]
    fn cancellation_during_fanout_never_seals_a_partial_set_and_cleanup_removes_owned_files() {
        struct Stop(Arc<Control>);
        impl ExecutionObserver for Stop {
            fn changes(&mut self, _: &[Change]) {}
            fn metrics(&mut self, _: &Metrics) {}
            fn hash_shuffle_progress(&mut self, _: &HashShuffleProgress) {
                self.0.0.store(true, Ordering::Release);
            }
        }
        let root = Temp::new();
        let (p, c) = plan(
            "CREATE TABLE t(v BIGINT) WITH ('connector'='datagen','number-of-rows'='2048','rows-per-second'='1000000');SELECT * FROM t",
        );
        let routing = HashPartitioning {
            partitions: 4,
            keys: vec![0],
            version: 1,
        };
        let control = Arc::new(Control(AtomicBool::new(false)));
        assert!(
            matches!(produce(&p,&c,&root.0,("job","a"),&routing,control.as_ref(),&mut Stop(control.clone())),Err(e) if e.code==ErrorCode::Cancelled)
        );
        assert!(!manifest(&root.0, "a").exists());
        shuffle::cleanup(&root.0).unwrap();
        assert_eq!(std::fs::read_dir(&root.0).unwrap().count(), 0);
    }
}
