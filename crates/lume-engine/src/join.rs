//! Bounded hash and block-loop joins over immutable private tables. Oversized
//! builds use stable disk partitions; skew partitions use a bounded loop rather
//! than allocating an unbounded hash table. Only the caller publishes results.
use crate::{
    aggregate::estimate_row,
    columnar::arrow_error,
    materialize::{Rows, Table, TableWriter},
    scalar::eval,
    shuffle_io::check,
};
use lume_application::*;
use lume_core::*;
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
type Build = HashMap<String, Vec<(u64, Vec<Value>)>>;
fn key(row: &[Value], indices: &[usize]) -> Option<String> {
    let mut key = String::new();
    for index in indices {
        let value = &row[*index];
        if value.is_null() {
            return None;
        }
        let part = value.key();
        key.push_str(&format!("{}:{part};", part.len()));
    }
    Some(key)
}
fn combined(left: &[Value], right: &[Value]) -> Vec<Value> {
    left.iter().chain(right).cloned().collect()
}
fn matching(condition: Option<&Expr>, row: &[Value]) -> Result<bool> {
    condition.map_or(Ok(true), |e| Ok(eval(e, row)? == Value::Boolean(true)))
}
struct Bitmap {
    file: File,
    rows: u64,
}
impl Bitmap {
    fn new(root: &Path, name: &str, rows: u64) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(root.join(format!("matched-{name}.bits")))
            .map_err(arrow_error)?;
        file.set_len(
            rows.checked_add(7).ok_or_else(|| {
                Error::new(ErrorCode::ResourceExhausted, "matched row index overflow")
            })? / 8,
        )
        .map_err(arrow_error)?;
        Ok(Self { file, rows })
    }
    fn byte(&mut self, index: u64) -> Result<u8> {
        if index >= self.rows {
            return Err(Error::validation("matched row index is out of range"));
        }
        self.file
            .seek(SeekFrom::Start(index / 8))
            .map_err(arrow_error)?;
        let mut byte = [0];
        self.file.read_exact(&mut byte).map_err(arrow_error)?;
        Ok(byte[0])
    }
    fn set(&mut self, index: u64) -> Result<()> {
        let byte = self.byte(index)?;
        let next = byte | (1 << (index % 8));
        if next != byte {
            self.file
                .seek(SeekFrom::Start(index / 8))
                .map_err(arrow_error)?;
            self.file.write_all(&[next]).map_err(arrow_error)?;
        }
        Ok(())
    }
    fn get(&mut self, index: u64) -> Result<bool> {
        Ok(self.byte(index)? & (1 << (index % 8)) != 0)
    }
}
struct Run<'a> {
    kind: JoinKind,
    condition: Option<&'a Expr>,
    control: &'a dyn ExecutionControl,
    observer: &'a mut dyn ExecutionObserver,
    progress: JoinProgress,
    workspace: &'a Path,
    budget: usize,
    output: TableWriter<'a>,
}
impl Run<'_> {
    fn report(&mut self) {
        self.observer.join_progress(&self.progress);
    }
    fn emit(&mut self, row: Vec<Value>) -> Result<()> {
        self.output.row(row)?;
        self.progress.output_rows = self.progress.output_rows.checked_add(1).ok_or_else(|| {
            Error::new(
                ErrorCode::ResourceExhausted,
                "join output row count overflow",
            )
        })?;
        if self.progress.output_rows.is_multiple_of(1024) {
            self.report();
        }
        Ok(())
    }
    fn build(&mut self, right: &Table, indices: &[usize]) -> Result<Option<Build>> {
        let mut rows = Rows::new(right, self.control)?;
        let mut build: Build = HashMap::new();
        let mut bytes = 0usize;
        while let Some((index, row)) = rows.next()? {
            check(self.control)?;
            let Some(key) = key(&row, indices) else {
                continue;
            };
            let size = estimate_row(&row)
                .saturating_add(key.len())
                .saturating_add(128);
            if bytes.saturating_add(size) > self.budget / 2 {
                return Ok(None);
            }
            bytes += size;
            self.progress.peak_build_bytes = self.progress.peak_build_bytes.max(bytes);
            build.entry(key).or_default().push((index, row));
        }
        Ok(Some(build))
    }
    fn hash(
        &mut self,
        left: &Table,
        right: &Table,
        indices: &[usize],
        build: Build,
        name: &str,
    ) -> Result<()> {
        let mut bitmap = if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
            Some(Bitmap::new(self.workspace, name, right.file.rows)?)
        } else {
            None
        };
        let mut rows = Rows::new(left, self.control)?;
        while let Some((_, left_row)) = rows.next()? {
            check(self.control)?;
            let mut matched = false;
            if let Some(matches) = key(&left_row, indices).and_then(|key| build.get(&key)) {
                for (index, right_row) in matches {
                    check(self.control)?;
                    let row = combined(&left_row, right_row);
                    if matching(self.condition, &row)? {
                        matched = true;
                        if let Some(bitmap) = &mut bitmap {
                            bitmap.set(*index)?;
                        }
                        self.emit(row)?;
                    }
                }
            }
            if !matched && matches!(self.kind, JoinKind::Left | JoinKind::Full) {
                self.emit(combined(&left_row, &vec![Value::Null; right.schema.len()]))?;
            }
        }
        drop(build);
        self.unmatched(right, left.schema.len(), bitmap)
    }
    fn unmatched(
        &mut self,
        right: &Table,
        left_width: usize,
        bitmap: Option<Bitmap>,
    ) -> Result<()> {
        if let Some(mut bitmap) = bitmap {
            let mut rows = Rows::new(right, self.control)?;
            while let Some((index, row)) = rows.next()? {
                check(self.control)?;
                if !bitmap.get(index)? {
                    self.emit(combined(&vec![Value::Null; left_width], &row))?;
                }
            }
        }
        Ok(())
    }
    fn nested(&mut self, left: &Table, right: &Table, name: &str) -> Result<()> {
        let mut bitmap = if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
            Some(Bitmap::new(self.workspace, name, right.file.rows)?)
        } else {
            None
        };
        let mut left_rows = Rows::new(left, self.control)?;
        let mut pending = None;
        let mut done = false;
        while !done {
            check(self.control)?;
            let mut block = vec![];
            let mut bytes = 0;
            loop {
                let next = if let Some(row) = pending.take() {
                    Some(row)
                } else {
                    left_rows.next()?.map(|(_, row)| row)
                };
                let Some(row) = next else {
                    done = true;
                    break;
                };
                let size = estimate_row(&row);
                if !block.is_empty() && bytes + size > self.budget / 4 {
                    pending = Some(row);
                    break;
                }
                bytes += size;
                block.push(row);
            }
            if block.is_empty() {
                break;
            }
            let mut matched = vec![false; block.len()];
            let mut right_rows = Rows::new(right, self.control)?;
            while let Some((index, right_row)) = right_rows.next()? {
                check(self.control)?;
                for (i, left_row) in block.iter().enumerate() {
                    check(self.control)?;
                    let row = combined(left_row, &right_row);
                    if matching(self.condition, &row)? {
                        matched[i] = true;
                        if let Some(bitmap) = &mut bitmap {
                            bitmap.set(index)?;
                        }
                        self.emit(row)?;
                    }
                }
            }
            if matches!(self.kind, JoinKind::Left | JoinKind::Full) {
                for (row, matched) in block.into_iter().zip(matched) {
                    if !matched {
                        self.emit(combined(&row, &vec![Value::Null; right.schema.len()]))?;
                    }
                }
            }
        }
        self.unmatched(right, left.schema.len(), bitmap)
    }
    fn partitions(&mut self, table: &Table, keys: &[usize], name: &str) -> Result<Vec<Table>> {
        let count = 32;
        let hash = HashPartitioning {
            version: 1,
            partitions: count,
            keys: (0..keys.len()).collect(),
        };
        let mut writers = (0..count)
            .map(|p| {
                TableWriter::new(
                    self.workspace,
                    &format!("{name}-{p}"),
                    table.schema.clone(),
                    4096,
                    self.control,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let mut rows = Rows::new(table, self.control)?;
        while let Some((_, row)) = rows.next()? {
            check(self.control)?;
            let values = keys.iter().map(|i| row[*i].clone()).collect::<Vec<_>>();
            writers[hash.partition(&values)?].row(row)?;
        }
        writers.into_iter().map(TableWriter::finish).collect()
    }
}
pub(crate) fn execute(
    inputs: (&Table, &Table),
    spec: (JoinKind, Option<&Expr>, &Schema),
    root: &Path,
    name: &str,
    budget: usize,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
) -> Result<Table> {
    let (left, right) = inputs;
    if budget < 2 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "JOIN requires at least 2 MiB task budget",
        ));
    }
    let (kind, condition, schema) = spec;
    let keys = join_equi_keys(condition, &left.schema, &right.schema);
    let lkeys = keys.iter().map(|(l, _)| *l).collect::<Vec<_>>();
    let rkeys = keys.iter().map(|(_, r)| *r).collect::<Vec<_>>();
    let mut run = Run {
        kind,
        condition,
        control,
        observer,
        progress: JoinProgress {
            path: name.into(),
            kind: format!("{kind:?}").to_lowercase(),
            phase: "building".into(),
            left_rows: left.file.rows,
            right_rows: right.file.rows,
            ..Default::default()
        },
        workspace: root,
        budget,
        output: TableWriter::new(
            root,
            &format!("{name}-result"),
            schema.clone(),
            64 * 1024,
            control,
        )?,
    };
    if !keys.is_empty() {
        if let Some(build) = run.build(right, &rkeys)? {
            run.progress.algorithm = "hash".into();
            run.progress.phase = "probing".into();
            run.report();
            run.hash(left, right, &lkeys, build, name)?;
        } else {
            run.progress.algorithm = "partitioned_hash".into();
            run.progress.phase = "partitioning".into();
            run.progress.partitions = 32;
            run.report();
            let lefts = run.partitions(left, &lkeys, &format!("{name}-left"))?;
            let rights = run.partitions(right, &rkeys, &format!("{name}-right"))?;
            run.progress.spill_bytes = lefts.iter().chain(&rights).map(|t| t.file.bytes).sum();
            run.progress.phase = "probing".into();
            run.report();
            for (index, (left, right)) in lefts.iter().zip(&rights).enumerate() {
                check(control)?;
                let sub = format!("{name}-p{index}");
                if let Some(build) = run.build(right, &rkeys)? {
                    run.hash(left, right, &lkeys, build, &sub)?;
                } else {
                    run.progress.algorithm = "partitioned_hash_with_skew_loop".into();
                    run.report();
                    run.nested(left, right, &sub)?;
                }
                std::fs::remove_file(left.root.join(&left.file.file)).map_err(arrow_error)?;
                std::fs::remove_file(right.root.join(&right.file.file)).map_err(arrow_error)?;
            }
        }
    } else {
        run.progress.algorithm = "block_nested_loop".into();
        run.progress.phase = "probing".into();
        run.report();
        run.nested(left, right, name)?;
    }
    run.progress.phase = "completed".into();
    run.report();
    run.output.finish()
}
