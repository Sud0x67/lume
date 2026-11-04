use crate::{columnar::*, scalar::format_value, storage::local_path};
use arrow::record_batch::RecordBatch;
use lume_core::*;
use parquet::arrow::ArrowWriter;
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

pub enum Sink {
    File(Option<FileSink>),
    Kafka(Box<crate::kafka_sink::KafkaSink>),
}
impl Sink {
    pub fn open(table: &Table, directory: Option<&std::path::Path>) -> Result<Option<Self>> {
        Ok(match table.options.get("connector").map(String::as_str) {
            Some("filesystem") => Some(Self::File(Some(FileSink::open_owned(table, directory)?))),
            Some("kafka") => Some(Self::Kafka(Box::new(crate::kafka_sink::KafkaSink::open(
                table, directory,
            )?))),
            _ => None,
        })
    }
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match self {
            Self::File(file) => file
                .as_mut()
                .ok_or_else(|| Error::new(ErrorCode::Internal, "file epoch is not open"))?
                .write(batch),
            Self::Kafka(kafka) => kafka.write(batch),
        }
    }
    pub fn prepare(&mut self, epoch: u64) -> Result<Option<PreparedSink>> {
        match self {
            Self::File(file) => match file.take() {
                Some(file) if !file.is_empty() => Ok(Some(PreparedSink::File(file.prepare()?))),
                Some(_) => Ok(None),
                None => Err(Error::new(
                    ErrorCode::Internal,
                    "file epoch already prepared",
                )),
            },
            Self::Kafka(kafka) => Ok(kafka.prepare(epoch)?.map(PreparedSink::Kafka)),
        }
    }
    pub fn commit_direct(self) -> Result<Option<String>> {
        match self {
            Self::File(file) => file
                .ok_or_else(|| Error::new(ErrorCode::Internal, "file sink already prepared"))?
                .commit()
                .map(Some),
            Self::Kafka(mut kafka) => {
                kafka.prepare(0)?;
                Ok(None)
            }
        }
    }
    pub fn begin_epoch(
        &mut self,
        table: &Table,
        directory: Option<&std::path::Path>,
    ) -> Result<()> {
        match self {
            Self::File(file) => {
                *file = Some(FileSink::open_owned(table, directory)?);
                Ok(())
            }
            Self::Kafka(kafka) => kafka.begin_epoch(),
        }
    }
    pub fn commit_prepared(
        &mut self,
        prepared: &PreparedSink,
        ready: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        match (self, prepared) {
            (Self::File(_), PreparedSink::File(file)) => {
                file.commit()?;
                Ok(())
            }
            (Self::Kafka(kafka), PreparedSink::Kafka(prepared)) => {
                kafka.commit_live(prepared, ready)
            }
            _ => Err(Error::new(
                ErrorCode::Internal,
                "prepared sink kind mismatch",
            )),
        }
    }
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(
    tag = "kind",
    content = "handle",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum PreparedSink {
    File(PreparedFile),
    Kafka(crate::kafka_sink::PreparedKafka),
}
impl PreparedSink {
    pub fn recovery_bytes(&self) -> Result<u64> {
        match self {
            Self::File(file) => fs::metadata(&file.pending)
                .or_else(|_| fs::metadata(&file.published))
                .map(|metadata| metadata.len())
                .map_err(arrow_error),
            Self::Kafka(kafka) => Ok(kafka.bytes),
        }
    }
    pub fn published_file(&self) -> Option<&str> {
        match self {
            Self::File(file) => Some(&file.published),
            Self::Kafka(_) => None,
        }
    }
    pub fn commit(&self) -> Result<Option<String>> {
        self.commit_observed(|| Ok(()))
    }
    pub fn commit_observed(&self, ready: impl FnMut() -> Result<()>) -> Result<Option<String>> {
        match self {
            Self::File(file) => file.commit().map(Some),
            Self::Kafka(kafka) => {
                kafka.commit(ready)?;
                Ok(None)
            }
        }
    }
}

enum Writer {
    Parquet(Box<ArrowWriter<File>>),
    Json(BufWriter<File>),
    Csv(BufWriter<File>),
}
pub struct FileSink {
    writer: Option<Writer>,
    pending: PathBuf,
    published: PathBuf,
    committed: bool,
    rows_written: usize,
}
impl FileSink {
    pub fn open(table: &Table) -> Result<Self> {
        Self::open_owned(table, None)
    }
    pub(crate) fn open_owned(table: &Table, directory: Option<&std::path::Path>) -> Result<Self> {
        let root = local_path(
            table
                .options
                .get("path")
                .ok_or_else(|| Error::validation("missing sink path"))?,
        )?;
        fs::create_dir_all(&root).map_err(arrow_error)?;
        let root = fs::canonicalize(root).map_err(arrow_error)?;
        let staging = directory
            .map(|d| crate::file_staging::open(d, &root))
            .transpose()?
            .unwrap_or_else(|| root.clone());
        let format = table
            .options
            .get("format")
            .ok_or_else(|| Error::validation("missing sink format"))?;
        let id = format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(arrow_error)?
                .as_nanos()
        );
        let pending = staging.join(format!(".pending-{id}"));
        let published = root.join(format!("part-{id}.{format}"));
        let file = File::options()
            .write(true)
            .create_new(true)
            .open(&pending)
            .map_err(arrow_error)?;
        let writer = match format.as_str() {
            "parquet" => Writer::Parquet(Box::new(
                ArrowWriter::try_new(file, arrow_schema(&table.schema), None)
                    .map_err(arrow_error)?,
            )),
            "json" => Writer::Json(BufWriter::new(file)),
            "csv" => Writer::Csv(BufWriter::new(file)),
            _ => return Err(Error::unsupported("unsupported sink format")),
        };
        Ok(Self {
            writer: Some(writer),
            pending,
            published,
            committed: false,
            rows_written: 0,
        })
    }
    /// Native typed changelog records use the same staged file publication.
    pub(crate) fn write_json_record(&mut self, record: &impl serde::Serialize) -> Result<()> {
        let Some(Writer::Json(writer)) = self.writer.as_mut() else {
            return Err(Error::validation(
                "typed changelog requires a JSON file writer",
            ));
        };
        serde_json::to_writer(&mut *writer, record).map_err(arrow_error)?;
        writer.write_all(b"\n").map_err(arrow_error)?;
        self.rows_written = self
            .rows_written
            .checked_add(1)
            .ok_or_else(|| Error::validation("changelog record count overflow"))?;
        Ok(())
    }
    pub fn is_empty(&self) -> bool {
        self.rows_written == 0
    }
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match self
            .writer
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::Internal, "sink already closed"))?
        {
            Writer::Parquet(w) => w.write(batch).map_err(arrow_error)?,
            Writer::Json(w) => {
                for row in batch_rows(batch)? {
                    let obj = batch
                        .schema()
                        .fields()
                        .iter()
                        .zip(&row)
                        .map(|(f, v)| (f.name().clone(), json_value(v)))
                        .collect::<serde_json::Map<_, _>>();
                    serde_json::to_writer(&mut *w, &obj).map_err(arrow_error)?;
                    w.write_all(b"\n").map_err(arrow_error)?;
                }
            }
            Writer::Csv(w) => {
                for row in batch_rows(batch)? {
                    let line = row
                        .iter()
                        .map(|v| {
                            if v.is_null() {
                                return String::new();
                            }
                            let v = format_value(v);
                            if v.contains([',', '"', '\n', '\r']) {
                                format!("\"{}\"", v.replace('"', "\"\""))
                            } else {
                                v
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    w.write_all(line.as_bytes()).map_err(arrow_error)?;
                    w.write_all(b"\n").map_err(arrow_error)?;
                }
            }
        }
        self.rows_written += batch.num_rows();
        Ok(())
    }
    pub fn commit(mut self) -> Result<String> {
        match self
            .writer
            .take()
            .ok_or_else(|| Error::new(ErrorCode::Internal, "sink already closed"))?
        {
            Writer::Parquet(w) => {
                w.close().map_err(arrow_error)?;
            }
            Writer::Json(mut w) | Writer::Csv(mut w) => {
                w.flush().map_err(arrow_error)?;
                w.get_ref().sync_all().map_err(arrow_error)?;
            }
        }
        File::open(&self.pending)
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
        fs::rename(&self.pending, &self.published).map_err(arrow_error)?;
        if let Some(parent) = self.published.parent() {
            File::open(parent)
                .and_then(|f| f.sync_all())
                .map_err(arrow_error)?;
        }
        if let Some(parent) = self.pending.parent() {
            File::open(parent)
                .and_then(|f| f.sync_all())
                .map_err(arrow_error)?;
        }
        self.committed = true;
        Ok(self.published.to_string_lossy().into_owned())
    }
}
impl Drop for FileSink {
    fn drop(&mut self) {
        if !self.committed {
            self.writer.take();
            let _ = fs::remove_file(&self.pending);
        }
    }
}
pub fn json_value(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Boolean(v) => (*v).into(),
        Value::Int(v) => v.to_string().into(),
        Value::Float(v) => serde_json::Number::from_f64(*v)
            .map_or_else(|| v.to_string().into(), serde_json::Value::Number),
        Value::Decimal(..) | Value::Timestamp(_) | Value::String(_) => format_value(value).into(),
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedFile {
    pub pending: String,
    pub published: String,
    pub sha256: String,
}
impl PreparedFile {
    pub fn commit(&self) -> Result<String> {
        let published = PathBuf::from(&self.published);
        let pending = PathBuf::from(&self.pending);
        if published.exists() {
            if crate::storage::hash_file(&published)? != self.sha256 {
                return Err(Error::validation("published sink file checksum mismatch"));
            }
            // A previous publisher may have died immediately after link. The
            // output directory must be durable before its staging alias is removed.
            File::open(published.parent().unwrap())
                .and_then(|f| f.sync_all())
                .map_err(arrow_error)?;
            remove_committed_pending(&pending)?;
            return Ok(self.published.clone());
        }
        if crate::storage::hash_file(&pending)? != self.sha256 {
            return Err(Error::validation("prepared sink file checksum mismatch"));
        }
        // Link is an atomic no-overwrite publication on the supported local filesystem.
        match fs::hard_link(&pending, &published) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if crate::storage::hash_file(&published)? != self.sha256 {
                    return Err(Error::validation("sink publication conflict"));
                }
            }
            Err(e) => return Err(arrow_error(e)),
        }
        File::open(published.parent().unwrap())
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
        remove_committed_pending(&pending)?;
        Ok(self.published.clone())
    }
    pub fn abort(&self) {
        let _ = fs::remove_file(&self.pending);
    }
}
impl FileSink {
    pub fn prepare(mut self) -> Result<PreparedFile> {
        match self
            .writer
            .take()
            .ok_or_else(|| Error::new(ErrorCode::Internal, "sink already closed"))?
        {
            Writer::Parquet(w) => {
                w.close().map_err(arrow_error)?;
            }
            Writer::Json(mut w) | Writer::Csv(mut w) => {
                w.flush().map_err(arrow_error)?;
                w.get_ref().sync_all().map_err(arrow_error)?;
            }
        }
        File::open(&self.pending)
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
        // The decided handle must name a durable directory entry, not only
        // durable file contents. Staging and output may use different parents.
        File::open(self.pending.parent().unwrap())
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
        let pending = fs::canonicalize(&self.pending).map_err(arrow_error)?;
        let published = fs::canonicalize(self.published.parent().unwrap())
            .map_err(arrow_error)?
            .join(self.published.file_name().unwrap());
        let prepared = PreparedFile {
            pending: pending.to_string_lossy().into_owned(),
            published: published.to_string_lossy().into_owned(),
            sha256: crate::storage::hash_file(&pending)?,
        };
        self.committed = true;
        Ok(prepared)
    }
}

fn remove_committed_pending(pending: &std::path::Path) -> Result<()> {
    if fs::remove_file(pending).is_ok() {
        File::open(pending.parent().unwrap())
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
    }
    Ok(())
}
