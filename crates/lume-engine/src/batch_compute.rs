//! Materialized partition computation. Intermediate outputs have no external
//! Sink or checkpoint; only the final kernel publishes the original job result.
pub use crate::materialize::{BatchOutput, Kernel, MaterializedExecution};
use crate::{
    aggregate::estimate_row,
    columnar::{arrow_error, batch_rows, to_batch},
    partitioned_shuffle::{self, MemberInput},
    shuffle,
    shuffle_io::{FilePart, Reader, Writer, check},
    source::{InputPoll, SourceState},
    task_input::TaskInput,
    wire::v1,
};
use arrow::record_batch::RecordBatch;
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardRef {
    pub partition: u16,
    pub attempt: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub version: u32,
    pub job: String,
    pub producer: String,
    pub partition: u16,
    pub attempt: String,
    pub fingerprint: String,
    pub mode: String,
    pub schema: v1::Schema,
    pub input_rows: u64,
    pub source_rows: u64,
    pub worker_pid: u32,
    file: FilePart,
}
impl Artifact {
    pub fn rows(&self) -> u64 {
        self.file.rows
    }
    pub fn bytes(&self) -> u64 {
        self.file.bytes
    }
}
pub fn directory(root: &Path, attempt: &str) -> PathBuf {
    root.join("shards").join(attempt)
}
pub fn manifest(root: &Path, attempt: &str) -> PathBuf {
    directory(root, attempt).join("result.json")
}
struct BufferedOutput<'a> {
    writer: Writer,
    schema: Schema,
    rows: Vec<Vec<Value>>,
    bytes: usize,
    budget: usize,
    control: &'a dyn ExecutionControl,
}
impl BufferedOutput<'_> {
    fn flush(&mut self) -> Result<()> {
        check(self.control)?;
        if !self.rows.is_empty() {
            self.writer
                .append(&to_batch(&self.schema, &self.rows)?, self.control)?;
            self.rows.clear();
            self.bytes = 0;
        }
        Ok(())
    }
}
impl BatchOutput for BufferedOutput<'_> {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        for row in batch_rows(batch)? {
            check(self.control)?;
            let size = estimate_row(&row);
            if size > self.budget {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "intermediate row exceeds output workspace",
                ));
            }
            if self.bytes + size > self.budget || self.rows.len() >= 1024 {
                self.flush()?;
            }
            self.bytes += size;
            self.rows.push(row);
        }
        Ok(())
    }
}
pub fn compute(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    spec: (&str, u16, &HashPartitioning, &str),
    control: Arc<dyn ExecutionControl>,
    observer: &mut dyn ExecutionObserver,
    kernel: &dyn Kernel,
) -> Result<ExecutionResult> {
    let (producer, partition, hash, attempt) = spec;
    let root = Path::new(
        context
            .checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::validation("partition computation needs durable root"))?,
    )
    .join(&context.job_id)
    .join("shuffle");
    let split = PartitionComputePlan::build(plan, hash)?;
    let set = partitioned_shuffle::inspect(&root, &context.job_id, producer, plan, config, hash)?;
    if !shuffle::safe_id(attempt) {
        return Err(Error::validation("invalid partition attempt"));
    }
    let work = directory(&root, attempt);
    std::fs::create_dir_all(&work).map_err(arrow_error)?;
    let lease = std::fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(work.join("attempt.lock"))
        .map_err(arrow_error)?;
    lease.try_lock().map_err(arrow_error)?;
    check(control.as_ref())?;
    let mut isolated = config.clone();
    isolated.checkpoint_interval_ms = None;
    if isolated.state.local_directory.is_none() {
        isolated.state.local_directory = Some(work.join("state").to_string_lossy().into_owned());
    }
    let input = MemberInput::open(
        &root,
        (&context.job_id, producer),
        plan,
        config,
        hash,
        usize::from(partition),
        control.clone(),
    )?;
    let mut output = BufferedOutput {
        writer: Writer::create(&work, "result", 65536)?,
        schema: split.local.output_schema.clone(),
        rows: vec![],
        bytes: 0,
        budget: (config.memory_limit_bytes / 8).min(128 * 1024),
        control: control.as_ref(),
    };
    let mut result = kernel.run(
        &split.local,
        &isolated,
        &ExecutionContext {
            job_id: context.job_id.clone(),
            sql: context.sql.clone(),
            ..Default::default()
        },
        control.as_ref(),
        observer,
        MaterializedExecution {
            input: Box::new(input),
            output: Some(&mut output),
            checkpoint_plan: None,
        },
    )?;
    output.flush()?;
    let file = output.writer.seal()?;
    check(control.as_ref())?;
    let artifact = Artifact {
        version: 1,
        job: context.job_id.clone(),
        producer: producer.into(),
        partition,
        attempt: attempt.into(),
        fingerprint: partitioned_shuffle::fingerprint(plan, config, hash)?,
        mode: split.mode.as_str().into(),
        schema: split.local.output_schema.iter().map(Into::into).collect(),
        input_rows: result.metrics.input_rows,
        source_rows: set.source.offset,
        worker_pid: std::process::id(),
        file,
    };
    let location = manifest(&root, attempt);
    shuffle::publish(&location, &artifact)?;
    check(control.as_ref())?;
    result.rows.clear();
    result.schema.clear();
    result.output_files = vec![location.to_string_lossy().into_owned()];
    result.preview_truncated = false;
    Ok(result)
}
pub fn inspect(
    root: &Path,
    context: &ExecutionContext,
    plan: &PhysicalPlan,
    config: &SessionConfig,
    hash: &HashPartitioning,
    reference: (&str, &ShardRef),
    control: &dyn ExecutionControl,
) -> Result<Artifact> {
    let (producer, reference) = reference;
    if !shuffle::safe_id(&reference.attempt) || reference.partition >= hash.partitions {
        return Err(Error::validation("invalid partition result identity"));
    }
    let artifact: Artifact = shuffle::read(&manifest(root, &reference.attempt))?;
    let set = partitioned_shuffle::inspect(root, &context.job_id, producer, plan, config, hash)?;
    let split = PartitionComputePlan::build(plan, hash)?;
    let schema: Schema = artifact.schema.iter().cloned().map(Into::into).collect();
    if Some(artifact.input_rows) != set.member_rows(reference.partition)
        || artifact.source_rows != set.source.offset
        || artifact.version != 1
        || artifact.job != context.job_id
        || artifact.producer != producer
        || artifact.partition != reference.partition
        || artifact.attempt != reference.attempt
        || artifact.fingerprint != partitioned_shuffle::fingerprint(plan, config, hash)?
        || artifact.mode != split.mode.as_str()
        || schema != split.local.output_schema
        || artifact.file.file != "data-result.lshuf"
    {
        return Err(Error::validation("partition result specification mismatch"));
    }
    Reader::open(
        &directory(root, &reference.attempt),
        artifact.file.clone(),
        schema,
        control,
    )?;
    Ok(artifact)
}
struct ResultInput {
    root: PathBuf,
    artifacts: Vec<Artifact>,
    schema: Schema,
    source: SourceState,
    index: usize,
    reader: Option<Reader>,
    control: Arc<dyn ExecutionControl>,
}
impl TaskInput for ResultInput {
    fn original_input_rows(&self) -> Option<u64> {
        Some(self.source.offset)
    }
    fn poll(&mut self) -> Result<InputPoll> {
        loop {
            check(self.control.as_ref())?;
            if self.index == self.artifacts.len() {
                return Ok(InputPoll::End);
            }
            let artifact = &self.artifacts[self.index];
            if self.reader.is_none() {
                self.reader = Some(Reader::open(
                    &directory(&self.root, &artifact.attempt),
                    artifact.file.clone(),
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
        Ok(self.source.clone())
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
pub fn finalize(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    spec: (&str, &HashPartitioning, &[ShardRef]),
    control: Arc<dyn ExecutionControl>,
    observer: &mut dyn ExecutionObserver,
    kernel: &dyn Kernel,
) -> Result<ExecutionResult> {
    let (producer, hash, references) = spec;
    let root = Path::new(
        context
            .checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::validation("finalization needs durable root"))?,
    )
    .join(&context.job_id)
    .join("shuffle");
    if references.len() != usize::from(hash.partitions)
        || references
            .iter()
            .enumerate()
            .any(|(i, r)| usize::from(r.partition) != i)
    {
        return Err(Error::validation(
            "finalization needs exactly one accepted result per partition",
        ));
    }
    let set = partitioned_shuffle::inspect(&root, &context.job_id, producer, plan, config, hash)?;
    let split = PartitionComputePlan::build(plan, hash)?;
    let artifacts = references
        .iter()
        .map(|r| {
            inspect(
                &root,
                context,
                plan,
                config,
                hash,
                (producer, r),
                control.as_ref(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    if artifacts.iter().any(|a| a.source_rows != set.source.offset)
        || artifacts
            .iter()
            .try_fold(0u64, |n, a| n.checked_add(a.input_rows))
            != Some(set.source.offset)
    {
        return Err(Error::validation(
            "partition result input counts do not cover Source",
        ));
    }
    let input = ResultInput {
        root,
        artifacts,
        schema: split.local.output_schema.clone(),
        source: set.source,
        index: 0,
        reader: None,
        control: control.clone(),
    };
    kernel.run(
        &split.final_plan,
        config,
        context,
        control.as_ref(),
        observer,
        MaterializedExecution {
            input: Box::new(input),
            output: None,
            checkpoint_plan: Some(plan),
        },
    )
}

/// Called only after remote retirement, while the caller owns the job writer
/// lock. Acquire every private writer before deleting any artifact directory.
pub fn cleanup(root: &Path) -> Result<()> {
    let root = root.join("shards");
    if !root.try_exists().map_err(arrow_error)? {
        return Ok(());
    }
    fn no_links(path: &Path) -> Result<()> {
        let metadata = std::fs::symlink_metadata(path).map_err(arrow_error)?;
        if metadata.file_type().is_symlink() {
            return Err(Error::validation("redirected intermediate artifact"));
        }
        if metadata.is_dir() {
            for entry in std::fs::read_dir(path).map_err(arrow_error)? {
                no_links(&entry.map_err(arrow_error)?.path())?;
            }
        }
        Ok(())
    }
    no_links(&root)?;
    let mut leases = vec![];
    for entry in std::fs::read_dir(&root).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        if !entry.file_type().map_err(arrow_error)?.is_dir()
            || !entry.file_name().to_str().is_some_and(shuffle::safe_id)
        {
            return Err(Error::validation("unowned intermediate artifact"));
        }
        let lease = std::fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(entry.path().join("attempt.lock"))
            .map_err(arrow_error)?;
        lease.try_lock().map_err(arrow_error)?;
        leases.push(lease);
    }
    std::fs::remove_dir_all(root).map_err(arrow_error)
}
