use crate::{
    columnar::*,
    scalar::{cast, eval},
};
use arrow::{csv::ReaderBuilder, record_batch::RecordBatch};
use lume_core::*;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileIdentity {
    pub path: String,
    pub size: u64,
    pub sha256: String,
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceState {
    pub offset: u64,
    pub files: Vec<FileIdentity>,
    pub kafka: Option<crate::kafka::KafkaState>,
}
use crate::input::json_row;
pub use crate::input::{BATCH_SIZE, InputPoll};
pub use crate::storage::local_path;
#[derive(Clone, Debug)]
struct FileSplit {
    path: PathBuf,
    size: u64,
    modified: Option<std::time::SystemTime>,
}
fn file_splits(path: &Path, format: &str) -> Result<VecDeque<FileSplit>> {
    let mut files = vec![];
    fn walk(path: &Path, format: &str, out: &mut Vec<PathBuf>) -> Result<()> {
        if path.is_file() {
            out.push(path.to_owned());
            return Ok(());
        }
        for e in fs::read_dir(path).map_err(arrow_error)? {
            let e = e.map_err(arrow_error)?;
            let p = e.path();
            if e.file_name().to_string_lossy().starts_with('.')
                || e.file_name().to_string_lossy().starts_with('_')
            {
                continue;
            }
            if p.is_dir() {
                walk(&p, format, out)?;
            } else if p
                .extension()
                .is_some_and(|ext| ext == format || format == "json" && ext == "jsonl")
            {
                out.push(p);
            }
        }
        Ok(())
    }
    walk(path, format, &mut files)?;
    files.sort();
    files
        .into_iter()
        .map(|path| {
            let m = path.metadata().map_err(arrow_error)?;
            Ok(FileSplit {
                path,
                size: m.len(),
                modified: m.modified().ok(),
            })
        })
        .collect()
}
enum Current {
    Arrow(
        Box<dyn Iterator<Item = std::result::Result<RecordBatch, arrow::error::ArrowError>> + Send>,
    ),
    Json(BufReader<File>),
}
pub struct Input {
    computed: Option<crate::computed::Projection>,
    plan: SourcePlan,
    schema: Schema,
    files: VecDeque<FileSplit>,
    current: Option<Current>,
    offset: u64,
    total: Option<u64>,
    format: String,
    done: bool,
    manifest: Vec<FileIdentity>,
    pending_batch: Option<RecordBatch>,
    kafka: Option<crate::kafka::KafkaInput>,
}
impl Input {
    pub fn open(plan: &SourcePlan) -> Result<Self> {
        Self::open_with_budget(plan, 64 * 1024 * 1024)
    }
    pub fn open_with_budget(plan: &SourcePlan, budget: usize) -> Result<Self> {
        Self::initialize(plan, None, None, budget)
    }
    fn initialize(
        plan: &SourcePlan,
        frozen: Option<&[FileIdentity]>,
        kafka: Option<&crate::kafka::KafkaState>,
        budget: usize,
    ) -> Result<Self> {
        let mut input = Self {
            computed: None,
            plan: plan.clone(),
            schema: vec![],
            files: VecDeque::new(),
            current: None,
            offset: 0,
            total: None,
            format: String::new(),
            done: false,
            manifest: vec![],
            pending_batch: None,
            kafka: None,
        };
        match plan {
            SourcePlan::Table(table) => {
                input.schema = table.schema.clone();
                if table.schema.iter().any(|f| f.computed.is_some())
                    && !table.options.get("connector").is_some_and(|c| c == "kafka")
                {
                    let projection = crate::computed::Projection::new(&table.schema, budget)?;
                    input.schema = projection.physical_schema();
                    input.computed = Some(projection);
                }
                match table.options.get("connector").map(String::as_str) {
                    Some("filesystem") => {
                        if table.options.contains_key("source.monitor-interval") {
                            return Err(Error::unsupported(
                                "continuous file discovery is not implemented yet",
                            ));
                        }
                        input.format = table.options.get("format").cloned().unwrap_or_default();
                        input.files =
                            if let Some(files) = frozen {
                                files
                                    .iter()
                                    .map(|identity| {
                                        let path = PathBuf::from(&identity.path);
                                        let metadata = path.metadata().map_err(arrow_error)?;
                                        if metadata.len() != identity.size
                                            || crate::storage::hash_file(&path)? != identity.sha256
                                        {
                                            return Err(Error::validation(format!(
                                                "source snapshot content changed: {}",
                                                path.display()
                                            )));
                                        }
                                        Ok(FileSplit {
                                            path,
                                            size: metadata.len(),
                                            modified: metadata.modified().ok(),
                                        })
                                    })
                                    .collect::<Result<_>>()?
                            } else {
                                file_splits(
                                    &local_path(table.options.get("path").ok_or_else(|| {
                                        Error::validation("missing source path")
                                    })?)?,
                                    &input.format,
                                )?
                            };
                    }
                    Some("datagen") => {
                        input.total = table
                            .options
                            .get("number-of-rows")
                            .map(|s| {
                                s.parse::<u64>()
                                    .map_err(|_| Error::validation("invalid number-of-rows"))
                            })
                            .transpose()?;
                    }
                    Some("kafka") => {
                        input.kafka = Some(crate::kafka::KafkaInput::open(table, kafka, budget)?);
                    }
                    _ => {
                        return Err(Error::validation(
                            "table connector cannot be used as a source",
                        ));
                    }
                }
            }
            SourcePlan::Values { schema, rows } => {
                input.schema = schema.clone();
                input.total = Some(rows.len() as u64);
            }
            SourcePlan::Singleton => input.total = Some(1),
            SourcePlan::Relational(_) => {
                return Err(Error::unsupported(
                    "relational inputs require a multi-input runtime",
                ));
            }
        }
        input.manifest = if let Some(files) = frozen {
            files.to_vec()
        } else {
            input
                .files
                .iter()
                .map(|split| {
                    Ok(FileIdentity {
                        path: fs::canonicalize(&split.path)
                            .map_err(arrow_error)?
                            .to_string_lossy()
                            .into_owned(),
                        size: split.size,
                        sha256: crate::storage::hash_file(&split.path)?,
                    })
                })
                .collect::<Result<_>>()?
        };
        Ok(input)
    }
    pub fn snapshot(&self) -> SourceState {
        SourceState {
            offset: self.offset,
            files: self.manifest.clone(),
            kafka: self.kafka.as_ref().map(crate::kafka::KafkaInput::snapshot),
        }
    }
    pub fn restore(plan: &SourcePlan, state: &SourceState) -> Result<Self> {
        Self::restore_with_budget(plan, state, 64 * 1024 * 1024)
    }
    pub fn restore_with_budget(
        plan: &SourcePlan,
        state: &SourceState,
        budget: usize,
    ) -> Result<Self> {
        let is_kafka = matches!(plan, SourcePlan::Table(t) if t.options.get("connector").is_some_and(|c| c == "kafka"));
        if is_kafka != state.kafka.is_some() || is_kafka && !state.files.is_empty() {
            return Err(Error::validation(
                "checkpoint source kind does not match plan",
            ));
        }
        let mut input = Self::initialize(plan, Some(&state.files), state.kafka.as_ref(), budget)?;
        if input.total.is_some_and(|n| state.offset > n) {
            return Err(Error::validation(
                "checkpoint source offset exceeds input boundary",
            ));
        }
        let is_file = matches!(plan,SourcePlan::Table(t)if t.options.get("connector").is_some_and(|s|s=="filesystem"));
        if is_file {
            let mut remaining = state.offset;
            while remaining > 0 {
                let batch = input
                    .next_batch()?
                    .ok_or_else(|| Error::validation("checkpoint offset exceeds file input"))?;
                if batch.num_rows() as u64 > remaining {
                    input.pending_batch = Some(
                        batch.slice(remaining as usize, batch.num_rows() - remaining as usize),
                    );
                    remaining = 0;
                } else {
                    remaining -= batch.num_rows() as u64;
                }
            }
            input.offset = state.offset;
        } else {
            if !state.files.is_empty() {
                return Err(Error::validation("non-file source contains file splits"));
            }
            input.offset = state.offset;
            if matches!(plan, SourcePlan::Singleton) {
                input.done = state.offset >= 1;
            }
        }
        Ok(input)
    }
    pub fn poll(&mut self) -> Result<InputPoll> {
        if let Some(kafka) = &mut self.kafka {
            let result = kafka.poll()?;
            if let InputPoll::Batch(batch) = &result {
                self.offset = self
                    .offset
                    .checked_add(batch.num_rows() as u64)
                    .ok_or_else(|| Error::validation("source row count overflow"))?;
            }
            return Ok(result);
        }
        Ok(match self.next_batch()? {
            Some(batch) => InputPoll::Batch(if let Some(projection) = &self.computed {
                projection.batch(batch)?
            } else {
                batch
            }),
            None => InputPoll::End,
        })
    }
    pub fn is_partitioned(&self) -> bool {
        self.kafka.is_some()
    }
    pub fn partition_watermark(&self, delay: i64) -> Option<i64> {
        self.kafka.as_ref().and_then(|kafka| kafka.watermark(delay))
    }
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(batch) = self.pending_batch.take() {
            self.offset += batch.num_rows() as u64;
            return Ok(Some(batch));
        }
        if self.done {
            return Ok(None);
        }
        match &self.plan {
            SourcePlan::Values { rows, .. } => {
                if self.offset >= rows.len() as u64 {
                    self.done = true;
                    return Ok(None);
                }
                let end = (self.offset as usize + BATCH_SIZE).min(rows.len());
                let rows = rows[self.offset as usize..end]
                    .iter()
                    .map(|r| r.iter().map(|e| eval(e, &[])).collect::<Result<Vec<_>>>())
                    .collect::<Result<Vec<_>>>()?;
                self.offset = end as u64;
                return Ok(Some(to_batch(&self.schema, &rows)?));
            }
            SourcePlan::Singleton => {
                self.done = true;
                self.offset = 1;
                return Ok(Some(to_batch(&vec![], &[vec![]])?));
            }
            SourcePlan::Table(table)
                if table
                    .options
                    .get("connector")
                    .is_some_and(|s| s == "datagen") =>
            {
                if self.total.is_some_and(|n| self.offset >= n) {
                    self.done = true;
                    return Ok(None);
                }
                let rate = table
                    .options
                    .get("rows-per-second")
                    .map(|s| {
                        s.parse::<u64>()
                            .map_err(|_| Error::validation("invalid rows-per-second"))
                    })
                    .transpose()?
                    .unwrap_or(10_000);
                if rate == 0 {
                    return Err(Error::validation("rows-per-second must be positive"));
                }
                if self.offset == u64::MAX {
                    return Err(Error::validation("source offset overflow"));
                }
                let count = (self.total.unwrap_or(u64::MAX).saturating_sub(self.offset))
                    .min(BATCH_SIZE as u64)
                    .min(rate.div_ceil(10))
                    .max(1) as usize;
                let rows = (self.offset..self.offset + count as u64)
                    .map(|n| {
                        self.schema
                            .iter()
                            .map(|f| {
                                let start = table
                                    .options
                                    .get(&format!("fields.{}.start", f.name))
                                    .and_then(|v| v.parse::<i64>().ok())
                                    .unwrap_or(1);
                                let end = table
                                    .options
                                    .get(&format!("fields.{}.end", f.name))
                                    .and_then(|v| v.parse::<i64>().ok())
                                    .unwrap_or(i64::MAX);
                                if end < start {
                                    return Err(Error::validation("datagen end is below start"));
                                }
                                let value = start as i128
                                    + (n as i128) % ((end as i128) - (start as i128) + 1);
                                let v = match &f.data_type {
                                    LogicalType::Boolean => Value::Boolean(n % 2 == 0),
                                    LogicalType::Utf8 => Value::String(format!("{}-{n}", f.name)),
                                    LogicalType::Timestamp { .. } => Value::Timestamp(
                                        i64::try_from(n)
                                            .ok()
                                            .and_then(|n| n.checked_mul(1000))
                                            .and_then(|n| n.checked_add(1_735_689_600_000))
                                            .ok_or_else(|| {
                                                Error::validation("generated timestamp overflow")
                                            })?,
                                    ),
                                    _ => Value::Int(value as i64),
                                };
                                cast(v, &f.data_type)
                            })
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.offset += count as u64;
                return Ok(Some(to_batch(&self.schema, &rows)?));
            }
            _ => {}
        }
        loop {
            if let Some(current) = &mut self.current {
                let batch = match current {
                    Current::Arrow(reader) => reader.next().transpose().map_err(arrow_error)?,
                    Current::Json(reader) => {
                        let mut rows = vec![];
                        let mut line = String::new();
                        while rows.len() < BATCH_SIZE {
                            line.clear();
                            let n = reader.read_line(&mut line).map_err(arrow_error)?;
                            if n == 0 {
                                break;
                            }
                            if line.trim().is_empty() {
                                continue;
                            }
                            rows.push(json_row(line.as_bytes(), &self.schema)?);
                        }
                        if rows.is_empty() {
                            None
                        } else {
                            Some(to_batch(&self.schema, &rows)?)
                        }
                    }
                };
                if let Some(batch) = batch {
                    let mut rows = vec![];
                    for i in 0..batch.num_rows() {
                        let mut row = vec![];
                        for field in &self.schema {
                            let index =
                                batch.schema().index_of(&field.name).map_err(arrow_error)?;
                            row.push(cast(
                                value_at(batch.column(index).as_ref(), i)?,
                                &field.data_type,
                            )?);
                        }
                        rows.push(row);
                    }
                    self.offset += batch.num_rows() as u64;
                    return Ok(Some(to_batch(&self.schema, &rows)?));
                }
                self.current = None;
            }
            let Some(split) = self.files.pop_front() else {
                self.done = true;
                return Ok(None);
            };
            let metadata = split.path.metadata().map_err(arrow_error)?;
            if metadata.len() != split.size || metadata.modified().ok() != split.modified {
                return Err(Error::validation(format!(
                    "source file changed after snapshot: {}",
                    split.path.display()
                )));
            }
            let file = File::open(&split.path).map_err(arrow_error)?;
            self.current = Some(match self.format.as_str() {
                "parquet" => Current::Arrow(Box::new(
                    ParquetRecordBatchReaderBuilder::try_new(file)
                        .map_err(arrow_error)?
                        .with_batch_size(BATCH_SIZE)
                        .build()
                        .map_err(arrow_error)?,
                )),
                "csv" => {
                    let table = if let SourcePlan::Table(t) = &self.plan {
                        t
                    } else {
                        unreachable!()
                    };
                    let delimiter = table
                        .options
                        .get("csv.field-delimiter")
                        .map(String::as_bytes)
                        .map_or(Ok(b','), |s| {
                            if s.len() == 1 {
                                Ok(s[0])
                            } else {
                                Err(Error::validation("CSV delimiter must be one byte"))
                            }
                        })?;
                    let header = table
                        .options
                        .get("csv.ignore-first-line")
                        .is_some_and(|s| s == "true");
                    Current::Arrow(Box::new(
                        ReaderBuilder::new(arrow_schema(&self.schema))
                            .with_batch_size(BATCH_SIZE)
                            .with_header(header)
                            .with_delimiter(delimiter)
                            .build(file)
                            .map_err(arrow_error)?,
                    ))
                }
                "json" => Current::Json(BufReader::new(file)),
                _ => return Err(Error::unsupported("unknown input format")),
            });
        }
    }
    pub fn delay(&self, rows: usize) -> std::time::Duration {
        if let SourcePlan::Table(t) = &self.plan
            && t.options.get("connector").is_some_and(|s| s == "datagen")
        {
            let rate = t
                .options
                .get("rows-per-second")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(10_000)
                .max(1);
            return std::time::Duration::from_secs_f64(rows as f64 / rate as f64);
        }
        std::time::Duration::ZERO
    }
}
