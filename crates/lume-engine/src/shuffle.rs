//! One immutable blocking partition. Metadata and initial Source boundaries are
//! published before they become inputs; partial files are never reader inputs.
use crate::{
    columnar::arrow_error,
    shuffle_io::{FilePart, Reader, Writer},
    source::{Input, InputPoll, SourceState},
    storage,
    task_input::TaskInput,
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
const METADATA_LIMIT: u64 = 2 * 1024 * 1024;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Boundary {
    version: u32,
    job: String,
    fingerprint: String,
    source: SourceState,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Partition {
    pub version: u32,
    pub job: String,
    pub producer: String,
    pub fingerprint: String,
    pub schema: v1::Schema,
    pub file: String,
    pub bytes: u64,
    pub sha256: String,
    pub rows: u64,
    pub frames: u64,
    pub source: SourceState,
    pub boundary_sha256: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    payload: String,
}
fn check(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "batch stage cancelled"))
    } else {
        Ok(())
    }
}
pub fn source_schema(plan: &PhysicalPlan) -> Schema {
    plan.source.schema()
}
pub fn fingerprint(plan: &PhysicalPlan, config: &SessionConfig) -> Result<String> {
    Ok(storage::hash_bytes(
        &serde_json::to_vec(&(
            crate::plan_wire::Plan::encode(plan)?,
            v1::SessionConfig::from(config),
        ))
        .map_err(arrow_error)?,
    ))
}
pub(crate) fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = fs::metadata(path).map_err(arrow_error)?.len();
    if bytes > METADATA_LIMIT {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "shuffle metadata exceeds 2 MiB",
        ));
    }
    let envelope: Envelope =
        serde_json::from_slice(&fs::read(path).map_err(arrow_error)?).map_err(arrow_error)?;
    if envelope.version != 1 || storage::hash_bytes(envelope.payload.as_bytes()) != envelope.sha256
    {
        return Err(Error::validation(
            "shuffle metadata checksum/version mismatch",
        ));
    }
    serde_json::from_str(&envelope.payload).map_err(arrow_error)
}
pub(crate) fn publish(path: &Path, value: &impl Serialize) -> Result<()> {
    let payload = serde_json::to_string(value).map_err(arrow_error)?;
    let bytes = serde_json::to_vec(&Envelope {
        version: 1,
        sha256: storage::hash_bytes(payload.as_bytes()),
        payload,
    })
    .map_err(arrow_error)?;
    if bytes.len() as u64 > METADATA_LIMIT {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "shuffle metadata exceeds 2 MiB",
        ));
    }
    storage::atomic_publish(path, &bytes)
}
pub fn manifest(root: &Path, producer: &str) -> PathBuf {
    root.join(format!("sealed-{producer}.json"))
}
pub(crate) fn safe_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}
pub fn produce(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    root: &Path,
    job: &str,
    producer: &str,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
) -> Result<ExecutionResult> {
    if plan.mode != ExecutionMode::Batch
        || plan.boundedness != Boundedness::Bounded
        || !safe_id(job)
        || !safe_id(producer)
    {
        return Err(Error::validation(
            "shuffle producer requires a bounded batch and valid identities",
        ));
    }
    fs::create_dir_all(root).map_err(arrow_error)?;
    let fingerprint = fingerprint(plan, config)?;
    let initial = root.join("input.json");
    let mut input = if initial.exists() {
        let saved: Boundary = read(&initial)?;
        if saved.version != 1 || saved.job != job || saved.fingerprint != fingerprint {
            return Err(Error::new(
                ErrorCode::Conflict,
                "shuffle input identity changed",
            ));
        }
        Input::restore_with_budget(&plan.source, &saved.source, config.memory_limit_bytes)?
    } else {
        let input = Input::open_with_budget(&plan.source, config.memory_limit_bytes)?;
        check(control)?;
        publish(
            &initial,
            &Boundary {
                version: 1,
                job: job.into(),
                fingerprint: fingerprint.clone(),
                source: input.snapshot(),
            },
        )?;
        input
    };
    let boundary_sha256 = storage::hash_file(&initial)?;
    let mut writer = Writer::create(root, producer, 65536)?;
    let mut progress = ShuffleProgress {
        phase: "materializing".into(),
        bytes: 8,
        ..Default::default()
    };
    let mut metrics = Metrics::default();
    loop {
        check(control)?;
        let polled = input.poll()?;
        match polled {
            InputPoll::End => break,
            InputPoll::Idle => std::thread::sleep(Duration::from_millis(5)),
            InputPoll::Batch(batch) => {
                if batch.get_array_memory_size() > config.memory_limit_bytes {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "shuffle Source batch exceeds task budget",
                    ));
                }
                let count = batch.num_rows();
                writer.append(&batch, control)?;
                progress.frames = writer.frames;
                progress.bytes = writer.bytes;
                progress.rows += count as u64;
                metrics.input_rows = progress.rows;
                metrics.batches += 1;
                observer.metrics(&metrics);
                observer.shuffle_progress(&progress);
                let until = std::time::Instant::now() + input.delay(count);
                while std::time::Instant::now() < until {
                    check(control)?;
                    std::thread::sleep(
                        until
                            .saturating_duration_since(std::time::Instant::now())
                            .min(Duration::from_millis(20)),
                    );
                }
            }
        }
    }
    check(control)?;
    for original in &input.snapshot().files {
        check(control)?;
        if fs::metadata(&original.path).map_err(arrow_error)?.len() != original.size
            || storage::hash_file(Path::new(&original.path))? != original.sha256
        {
            return Err(Error::validation(
                "Source changed during shuffle materialization",
            ));
        }
    }
    let file = writer.seal()?;
    let partition = Partition {
        version: 1,
        job: job.into(),
        producer: producer.into(),
        fingerprint,
        schema: source_schema(plan).iter().map(v1::Field::from).collect(),
        file: file.file,
        bytes: progress.bytes,
        sha256: file.sha256,
        rows: progress.rows,
        frames: progress.frames,
        source: input.snapshot(),
        boundary_sha256,
    };
    if partition.rows != partition.source.offset {
        return Err(Error::validation("shuffle Source row boundary mismatch"));
    }
    let sealed = manifest(root, producer);
    check(control)?;
    publish(&sealed, &partition)?;
    progress.phase = "sealed".into();
    observer.shuffle_progress(&progress);
    Ok(ExecutionResult {
        stopped: false,
        schema: vec![],
        rows: vec![],
        metrics,
        output_files: vec![sealed.to_string_lossy().into_owned()],
        preview_truncated: false,
    })
}
pub fn inspect(
    root: &Path,
    job: &str,
    producer: &str,
    plan: &PhysicalPlan,
    config: &SessionConfig,
) -> Result<Partition> {
    if !safe_id(producer) {
        return Err(Error::validation("invalid shuffle producer identity"));
    }
    let p: Partition = read(&manifest(root, producer))?;
    let schema: Schema = p.schema.clone().into_iter().map(Into::into).collect();
    if p.version != 1
        || p.job != job
        || p.producer != producer
        || p.file != format!("data-{producer}.lshuf")
        || p.fingerprint != fingerprint(plan, config)?
        || schema != source_schema(plan)
        || p.rows != p.source.offset
        || p.bytes < 8
        || p.boundary_sha256 != storage::hash_file(&root.join("input.json"))?
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "sealed shuffle identity/schema/boundary mismatch",
        ));
    }
    Ok(p)
}
pub struct ShuffleInput {
    reader: Reader,
    partition: Partition,
}
impl ShuffleInput {
    pub fn open(
        root: &Path,
        job: &str,
        producer: &str,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        let p = inspect(root, job, producer, plan, config)?;
        let reader = Reader::open(
            root,
            FilePart {
                file: p.file.clone(),
                bytes: p.bytes,
                sha256: p.sha256.clone(),
                rows: p.rows,
                frames: p.frames,
            },
            source_schema(plan),
            control,
        )?;
        Ok(Self {
            reader,
            partition: p,
        })
    }
}
impl TaskInput for ShuffleInput {
    fn poll(&mut self) -> Result<InputPoll> {
        Ok(self.reader.next()?.map_or(InputPoll::End, InputPoll::Batch))
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(self.partition.source.clone())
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
/// Only after the caller has retired both stages and holds the lineage lock.
pub fn cleanup(root: &Path) -> Result<()> {
    if !root.exists() {
        return Ok(());
    }
    if fs::symlink_metadata(root)
        .map_err(arrow_error)?
        .file_type()
        .is_symlink()
    {
        return Err(Error::validation("refuse redirected shuffle root"));
    }
    for entry in fs::read_dir(root).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let owned = name == "input.json"
            || name.starts_with("sealed-") && name.ends_with(".json")
            || name.starts_with("set-") && name.ends_with(".json")
            || name.starts_with("data-") && name.ends_with(".lshuf")
            || name.starts_with(".data-") && name.ends_with(".pending");
        if owned && entry.file_type().map_err(arrow_error)?.is_file() {
            fs::remove_file(entry.path()).map_err(arrow_error)?;
        }
    }
    Ok(())
}
