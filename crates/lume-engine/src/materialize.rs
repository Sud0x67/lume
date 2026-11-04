//! Fallible batch ports and bounded private row materialization.
use crate::{
    aggregate::estimate_row,
    columnar::{arrow_error, batch_rows, to_batch},
    shuffle_io::{FilePart, Reader, Writer, check},
    task_input::TaskInput,
};
use arrow::record_batch::RecordBatch;
use lume_application::*;
use lume_core::*;
use std::path::{Path, PathBuf};
pub trait Kernel: Send + Sync {
    fn restore(
        &self,
        _: &PhysicalPlan,
        _: &SessionConfig,
        _: &ExecutionContext,
        _: &dyn ExecutionControl,
        _: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        Err(Error::unsupported(
            "this query kernel cannot reconcile a terminal decision",
        ))
    }
    fn run<'a>(
        &self,
        plan: &'a PhysicalPlan,
        config: &'a SessionConfig,
        context: &ExecutionContext,
        control: &'a dyn ExecutionControl,
        observer: &'a mut dyn ExecutionObserver,
        execution: MaterializedExecution<'a>,
    ) -> Result<ExecutionResult>;
}
pub trait BatchOutput: Send {
    fn write(&mut self, batch: &RecordBatch) -> Result<()>;
}
pub struct MaterializedExecution<'a> {
    pub input: Box<dyn TaskInput>,
    pub output: Option<&'a mut dyn BatchOutput>,
    pub checkpoint_plan: Option<&'a PhysicalPlan>,
}

#[derive(Clone, Debug)]
pub(crate) struct Table {
    pub root: PathBuf,
    pub schema: Schema,
    pub file: FilePart,
}
impl Table {
    pub fn reader(&self, control: &dyn ExecutionControl) -> Result<Reader> {
        Reader::open(&self.root, self.file.clone(), self.schema.clone(), control)
    }
}
pub(crate) struct TableWriter<'a> {
    root: PathBuf,
    schema: Schema,
    writer: Writer,
    rows: Vec<Vec<Value>>,
    bytes: usize,
    budget: usize,
    control: &'a dyn ExecutionControl,
}
impl<'a> TableWriter<'a> {
    pub fn new(
        root: &Path,
        name: &str,
        schema: Schema,
        budget: usize,
        control: &'a dyn ExecutionControl,
    ) -> Result<Self> {
        std::fs::create_dir_all(root).map_err(arrow_error)?;
        Ok(Self {
            root: root.into(),
            schema,
            writer: Writer::create(root, name, 4096)?,
            rows: vec![],
            bytes: 0,
            budget: budget.min(128 * 1024),
            control,
        })
    }
    pub fn row(&mut self, row: Vec<Value>) -> Result<()> {
        check(self.control)?;
        let bytes = estimate_row(&row);
        if row.len() != self.schema.len() {
            return Err(Error::validation("materialized row width mismatch"));
        }
        if bytes > 128 * 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "materialized row exceeds workspace",
            ));
        }
        if bytes > self.budget {
            self.flush()?;
            self.writer
                .append(&to_batch(&self.schema, &[row])?, self.control)?;
            return Ok(());
        }
        if self.bytes + bytes > self.budget || self.rows.len() >= 1024 {
            self.flush()?;
        }
        self.bytes += bytes;
        self.rows.push(row);
        Ok(())
    }
    pub fn flush(&mut self) -> Result<()> {
        check(self.control)?;
        if !self.rows.is_empty() {
            self.writer
                .append(&to_batch(&self.schema, &self.rows)?, self.control)?;
            self.rows.clear();
            self.bytes = 0;
        }
        Ok(())
    }
    pub fn finish(mut self) -> Result<Table> {
        self.flush()?;
        let file = self.writer.seal()?;
        Ok(Table {
            root: self.root,
            schema: self.schema,
            file,
        })
    }
}
impl BatchOutput for TableWriter<'_> {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        for row in batch_rows(batch)? {
            self.row(row)?;
        }
        Ok(())
    }
}
pub(crate) struct Rows {
    reader: Reader,
    rows: std::vec::IntoIter<Vec<Value>>,
    index: u64,
}
impl Rows {
    pub fn new(table: &Table, control: &dyn ExecutionControl) -> Result<Self> {
        Ok(Self {
            reader: table.reader(control)?,
            rows: vec![].into_iter(),
            index: 0,
        })
    }
    pub fn next(&mut self) -> Result<Option<(u64, Vec<Value>)>> {
        loop {
            if let Some(row) = self.rows.next() {
                let index = self.index;
                self.index += 1;
                return Ok(Some((index, row)));
            }
            let Some(batch) = self.reader.next()? else {
                return Ok(None);
            };
            self.rows = batch_rows(&batch)?.into_iter();
        }
    }
}
