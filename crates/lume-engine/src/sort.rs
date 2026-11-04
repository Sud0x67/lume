//! Budgeted sorted runs and four-way merge. Files are disposable working data,
//! never a checkpoint or a committed batch Shuffle partition.
use crate::{
    columnar::arrow_error,
    scalar::{cast, eval},
};
use lume_application::{ExecutionControl, SortProgress};
use lume_core::*;
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

const MAGIC: &[u8; 8] = b"LUMESRT1";
const FAN_IN: usize = 4;
const LEVELS: usize = 64;
fn cancelled(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "external sort cancelled"))
    } else {
        Ok(())
    }
}
fn invalid(message: &str) -> Error {
    Error::validation(format!("invalid sort run: {message}"))
}
fn row_bytes(values: &[Value]) -> usize {
    24 + values
        .iter()
        .map(|v| {
            2 * std::mem::size_of::<Value>()
                + if let Value::String(s) = v {
                    s.capacity()
                } else {
                    0
                }
        })
        .sum::<usize>()
}
pub(crate) fn compare_keys(a: &[Value], b: &[Value], order: &[OrderExpr]) -> Ordering {
    for ((a, b), o) in a.iter().zip(b).zip(order) {
        let nulls_first = o.nulls_first.unwrap_or(o.ascending);
        let cmp = match (a.is_null(), b.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            _ => {
                let cmp = a.sql_cmp(b).expect("bound sort keys have comparable types");
                if o.ascending { cmp } else { cmp.reverse() }
            }
        };
        if !cmp.is_eq() {
            return cmp;
        }
    }
    Ordering::Equal
}
struct Entry {
    ordinal: u64,
    keys: Vec<Value>,
    row: Vec<Value>,
}
impl Entry {
    fn bytes(&self) -> usize {
        128 + row_bytes(&self.keys) + row_bytes(&self.row)
    }
}
struct Run {
    path: PathBuf,
    rows: u64,
    bytes: u64,
    level: usize,
}
struct Reader {
    key_types: Vec<LogicalType>,
    row_types: Vec<LogicalType>,
    file: BufReader<File>,
    left: u64,
    limit: usize,
    entry_limit: usize,
}
impl Reader {
    fn open(
        run: &Run,
        limit: usize,
        entry_limit: usize,
        key_types: &[LogicalType],
        row_types: &[LogicalType],
    ) -> Result<Self> {
        let file = File::open(&run.path).map_err(arrow_error)?;
        if file.metadata().map_err(arrow_error)?.len() != run.bytes {
            return Err(invalid("size mismatch"));
        }
        let mut file = BufReader::with_capacity(4096, file);
        let mut header = [0; 16];
        file.read_exact(&mut header).map_err(arrow_error)?;
        if &header[..8] != MAGIC || u64::from_le_bytes(header[8..].try_into().unwrap()) != run.rows
        {
            return Err(invalid("header mismatch"));
        }
        Ok(Self {
            key_types: key_types.to_vec(),
            row_types: row_types.to_vec(),
            file,
            left: run.rows,
            limit,
            entry_limit,
        })
    }
    fn next(&mut self) -> Result<Option<Entry>> {
        if self.left == 0 {
            let mut extra = [0];
            if self.file.read(&mut extra).map_err(arrow_error)? != 0 {
                return Err(invalid("trailing bytes"));
            }
            return Ok(None);
        }
        let mut length = [0; 4];
        self.file.read_exact(&mut length).map_err(arrow_error)?;
        let length = u32::from_le_bytes(length) as usize;
        if length > self.limit {
            return Err(invalid("frame exceeds budget"));
        }
        let mut bytes = vec![0; length];
        self.file.read_exact(&mut bytes).map_err(arrow_error)?;
        let mut expected = [0; 32];
        self.file.read_exact(&mut expected).map_err(arrow_error)?;
        if Sha256::digest(&bytes).as_slice() != expected {
            return Err(invalid("frame checksum mismatch"));
        }
        let mut cursor = Cursor {
            bytes: &bytes,
            used: 0,
            remaining: self.entry_limit,
        };
        let ordinal = u64::from_le_bytes(cursor.take(8)?.try_into().unwrap());
        let keys = cursor.values()?;
        let row = cursor.values()?;
        if cursor.used != bytes.len() {
            return Err(invalid("record trailing bytes"));
        }
        let entry = Entry { ordinal, keys, row };
        for (values, types) in [
            (&entry.keys, &self.key_types),
            (&entry.row, &self.row_types),
        ] {
            if values.len() != types.len()
                || values.iter().zip(types).any(|(v, t)| !matches_type(v, t))
            {
                return Err(invalid("record schema mismatch"));
            }
        }
        if entry.bytes() > self.entry_limit {
            return Err(invalid("decoded row exceeds budget"));
        }
        self.left -= 1;
        Ok(Some(entry))
    }
}
fn matches_type(value: &Value, ty: &LogicalType) -> bool {
    matches!(
        (value, ty),
        (Value::Null, _)
            | (Value::Boolean(_), LogicalType::Boolean)
            | (Value::Int(_), LogicalType::Int32 | LogicalType::Int64)
            | (Value::Float(_), LogicalType::Float64)
            | (Value::String(_), LogicalType::Utf8)
            | (Value::Timestamp(_), LogicalType::Timestamp { .. })
    ) || matches!((value,ty),(Value::Decimal(_,s),LogicalType::Decimal{scale,..}) if s==scale)
}
struct Cursor<'a> {
    bytes: &'a [u8],
    used: usize,
    remaining: usize,
}
impl Cursor<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8]> {
        let end = self
            .used
            .checked_add(n)
            .ok_or_else(|| invalid("length overflow"))?;
        let bytes = self
            .bytes
            .get(self.used..end)
            .ok_or_else(|| invalid("truncated value"))?;
        self.used = end;
        Ok(bytes)
    }
    fn values(&mut self) -> Result<Vec<Value>> {
        let count = u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize;
        let cost = count
            .checked_mul(std::mem::size_of::<Value>())
            .ok_or_else(|| invalid("count overflow"))?;
        if cost > self.remaining {
            return Err(invalid("value count exceeds budget"));
        }
        self.remaining -= cost;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            let value = match self.take(1)?[0] {
                0 => Value::Null,
                1 => match self.take(1)?[0] {
                    0 => Value::Boolean(false),
                    1 => Value::Boolean(true),
                    _ => return Err(invalid("boolean")),
                },
                2 => Value::Int(i64::from_le_bytes(self.take(8)?.try_into().unwrap())),
                3 => Value::Float(f64::from_bits(u64::from_le_bytes(
                    self.take(8)?.try_into().unwrap(),
                ))),
                4 => {
                    let value = i128::from_le_bytes(self.take(16)?.try_into().unwrap());
                    let scale = self.take(1)?[0] as i8;
                    if !(0..=38).contains(&scale) {
                        return Err(invalid("decimal scale"));
                    }
                    Value::Decimal(value, scale)
                }
                5 => {
                    let n = u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize;
                    if n > self.remaining {
                        return Err(invalid("string exceeds budget"));
                    }
                    self.remaining -= n;
                    Value::String(
                        std::str::from_utf8(self.take(n)?)
                            .map_err(|_| invalid("UTF-8"))?
                            .to_owned(),
                    )
                }
                6 => Value::Timestamp(i64::from_le_bytes(self.take(8)?.try_into().unwrap())),
                _ => return Err(invalid("value tag")),
            };
            values.push(value);
        }
        Ok(values)
    }
}
fn encode(entry: &Entry) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(entry.bytes());
    bytes.extend(entry.ordinal.to_le_bytes());
    for values in [&entry.keys, &entry.row] {
        bytes.extend(
            u32::try_from(values.len())
                .map_err(|_| invalid("too many columns"))?
                .to_le_bytes(),
        );
        for value in values {
            match value {
                Value::Null => bytes.push(0),
                Value::Boolean(v) => bytes.extend([1, u8::from(*v)]),
                Value::Int(v) => {
                    bytes.push(2);
                    bytes.extend(v.to_le_bytes());
                }
                Value::Float(v) => {
                    bytes.push(3);
                    bytes.extend(v.to_bits().to_le_bytes());
                }
                Value::Decimal(v, s) => {
                    bytes.push(4);
                    bytes.extend(v.to_le_bytes());
                    bytes.push(*s as u8);
                }
                Value::String(v) => {
                    bytes.push(5);
                    bytes.extend(
                        u32::try_from(v.len())
                            .map_err(|_| invalid("string length"))?
                            .to_le_bytes(),
                    );
                    bytes.extend(v.as_bytes());
                }
                Value::Timestamp(v) => {
                    bytes.push(6);
                    bytes.extend(v.to_le_bytes());
                }
            }
        }
    }
    Ok(bytes)
}
struct Writer {
    file: BufWriter<File>,
    rows: u64,
    bytes: u64,
    expected: u64,
    limit: usize,
}
impl Writer {
    fn open(path: &Path, expected: u64, limit: usize) -> Result<Self> {
        let mut file = BufWriter::with_capacity(
            4096,
            File::options()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(arrow_error)?,
        );
        file.write_all(MAGIC).map_err(arrow_error)?;
        file.write_all(&expected.to_le_bytes())
            .map_err(arrow_error)?;
        Ok(Self {
            file,
            rows: 0,
            bytes: 16,
            expected,
            limit,
        })
    }
    fn write(&mut self, entry: &Entry) -> Result<()> {
        let bytes = encode(entry)?;
        if bytes.len() > self.limit {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "sort row encoding exceeds frame budget",
            ));
        }
        self.file
            .write_all(&(bytes.len() as u32).to_le_bytes())
            .map_err(arrow_error)?;
        self.file.write_all(&bytes).map_err(arrow_error)?;
        self.file
            .write_all(&Sha256::digest(&bytes))
            .map_err(arrow_error)?;
        self.rows += 1;
        self.bytes += bytes.len() as u64 + 36;
        Ok(())
    }
    fn finish(mut self) -> Result<u64> {
        if self.rows != self.expected {
            return Err(invalid("writer row count"));
        }
        self.file.flush().map_err(arrow_error)?;
        Ok(self.bytes)
    }
}
pub struct ExternalSort {
    deduplicate: bool,
    key_types: Vec<LogicalType>,
    row_types: Vec<LogicalType>,
    order: Vec<OrderExpr>,
    root: PathBuf,
    directory: Option<PathBuf>,
    sequence: u64,
    buffer: Vec<Entry>,
    buffer_bytes: usize,
    entry_limit: usize,
    frame_limit: usize,
    runs: Vec<Run>,
    pub progress: SortProgress,
}
impl ExternalSort {
    pub fn new(
        order: Vec<OrderExpr>,
        schema: &Schema,
        memory: usize,
        root: PathBuf,
    ) -> Result<Self> {
        let key_types = order
            .iter()
            .map(|o| lume_application::infer(&o.expr, schema))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            deduplicate: false,
            key_types,
            row_types: schema.iter().map(|f| f.data_type.clone()).collect(),
            order,
            root,
            directory: None,
            sequence: 0,
            buffer: vec![],
            buffer_bytes: 0,
            entry_limit: (memory / 32).min(1024 * 1024),
            frame_limit: (memory / 16).min(2 * 1024 * 1024),
            runs: vec![],
            progress: SortProgress {
                phase: "collecting".into(),
                buffer_budget_bytes: (memory / 4) as u64,
                ..Default::default()
            },
        })
    }
    /// Requested ordering comes first; remaining output columns break ties so
    /// complete equal rows are adjacent even across run and output boundaries.
    pub fn new_distinct(
        mut order: Vec<OrderExpr>,
        schema: &Schema,
        memory: usize,
        root: PathBuf,
    ) -> Result<Self> {
        for column in 0..schema.len() {
            if !order.iter().any(|o| o.expr == Expr::InputRef(column)) {
                order.push(OrderExpr {
                    expr: Expr::InputRef(column),
                    ascending: true,
                    nulls_first: Some(true),
                });
            }
        }
        let mut sort = Self::new(order, schema, memory, root)?;
        sort.deduplicate = true;
        Ok(sort)
    }
    fn compare(&self, a: &Entry, b: &Entry) -> Ordering {
        compare_keys(&a.keys, &b.keys, &self.order).then_with(|| a.ordinal.cmp(&b.ordinal))
    }
    pub fn push(&mut self, row: Vec<Value>, control: &dyn ExecutionControl) -> Result<()> {
        cancelled(control)?;
        let keys = self
            .order
            .iter()
            .zip(&self.key_types)
            .map(|(o, t)| cast(eval(&o.expr, &row)?, t))
            .collect::<Result<Vec<_>>>()?;
        let entry = Entry {
            ordinal: self.progress.input_rows,
            keys,
            row,
        };
        let bytes = entry.bytes();
        if bytes > self.entry_limit {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "sort row and keys exceed per-record memory budget",
            ));
        }
        if self.buffer_bytes + bytes > self.progress.buffer_budget_bytes as usize {
            self.spill(control)?;
        }
        self.progress.input_rows = self
            .progress
            .input_rows
            .checked_add(1)
            .ok_or_else(|| invalid("ordinal overflow"))?;
        self.buffer_bytes += bytes;
        self.progress.peak_buffer_bytes = self
            .progress
            .peak_buffer_bytes
            .max(self.buffer_bytes as u64);
        self.buffer.push(entry);
        Ok(())
    }
    fn path(&mut self) -> Result<PathBuf> {
        if self.directory.is_none() {
            fs::create_dir_all(&self.root).map_err(arrow_error)?;
            let mut nonce = [0; 16];
            getrandom::fill(&mut nonce).map_err(arrow_error)?;
            let id = nonce.iter().map(|b| format!("{b:02x}")).collect::<String>();
            let path = self.root.join(format!("attempt-{id}"));
            fs::create_dir(&path).map_err(arrow_error)?;
            self.directory = Some(path);
        }
        self.sequence += 1;
        Ok(self
            .directory
            .as_ref()
            .unwrap()
            .join(format!("run-{:020}.lsort", self.sequence)))
    }
    fn spill(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        cancelled(control)?;
        let order = &self.order;
        self.buffer.sort_unstable_by(|a, b| {
            compare_keys(&a.keys, &b.keys, order).then_with(|| a.ordinal.cmp(&b.ordinal))
        });
        let path = self.path()?;
        let mut writer = Writer::open(&path, self.buffer.len() as u64, self.frame_limit)?;
        for entry in &self.buffer {
            cancelled(control)?;
            writer.write(entry)?;
        }
        let bytes = writer.finish()?;
        let rows = self.buffer.len() as u64;
        self.buffer.clear();
        self.buffer_bytes = 0;
        self.progress.spill_runs += 1;
        self.progress.spill_bytes += bytes;
        self.progress.active_spill_bytes += bytes;
        self.runs.push(Run {
            path,
            rows,
            bytes,
            level: 0,
        });
        for level in 0..LEVELS {
            let count = self.runs.iter().filter(|r| r.level == level).count();
            if count < FAN_IN {
                break;
            }
            let mut selected = vec![];
            let mut rest = vec![];
            for run in self.runs.drain(..) {
                if run.level == level && selected.len() < FAN_IN {
                    selected.push(run);
                } else {
                    rest.push(run);
                }
            }
            self.runs = rest;
            let run = self.merge(selected, level + 1, control)?;
            self.runs.push(run);
        }
        if self.runs.len() > FAN_IN * LEVELS {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "sort run metadata budget exhausted",
            ));
        }
        Ok(())
    }
    fn merge(
        &mut self,
        runs: Vec<Run>,
        level: usize,
        control: &dyn ExecutionControl,
    ) -> Result<Run> {
        self.progress.phase = "merging".into();
        let rows = runs.iter().map(|r| r.rows).sum();
        let path = self.path()?;
        let mut writer = Writer::open(&path, rows, self.frame_limit)?;
        let mut readers = runs
            .iter()
            .map(|r| {
                Reader::open(
                    r,
                    self.frame_limit,
                    self.entry_limit,
                    &self.key_types,
                    &self.row_types,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let mut heads = readers
            .iter_mut()
            .map(Reader::next)
            .collect::<Result<Vec<_>>>()?;
        while let Some(index) = self.minimum(&heads) {
            cancelled(control)?;
            writer.write(heads[index].as_ref().unwrap())?;
            heads[index] = readers[index].next()?;
        }
        let bytes = writer.finish()?;
        drop(readers);
        for run in runs {
            fs::remove_file(run.path).map_err(arrow_error)?;
            self.progress.active_spill_bytes -= run.bytes;
        }
        self.progress.spill_runs += 1;
        self.progress.spill_bytes += bytes;
        self.progress.active_spill_bytes += bytes;
        self.progress.merge_passes += 1;
        self.progress.phase = "collecting".into();
        Ok(Run {
            path,
            rows,
            bytes,
            level,
        })
    }
    fn minimum(&self, heads: &[Option<Entry>]) -> Option<usize> {
        heads
            .iter()
            .enumerate()
            .filter_map(|(i, e)| e.as_ref().map(|e| (i, e)))
            .min_by(|(_, a), (_, b)| self.compare(a, b))
            .map(|(i, _)| i)
    }
    pub fn finish(
        &mut self,
        control: &dyn ExecutionControl,
        limit: Option<usize>,
        mut emit: impl FnMut(Vec<Vec<Value>>) -> Result<()>,
    ) -> Result<()> {
        cancelled(control)?;
        self.progress.phase = "merging".into();
        // One bounded previous row, not a set proportional to cardinality.
        let mut previous: Option<Vec<Value>> = None;
        if self.runs.is_empty() {
            let order = &self.order;
            self.buffer.sort_unstable_by(|a, b| {
                compare_keys(&a.keys, &b.keys, order).then_with(|| a.ordinal.cmp(&b.ordinal))
            });
            let mut rows = vec![];
            let mut bytes = 0;
            for entry in self.buffer.drain(..) {
                cancelled(control)?;
                if limit.is_some_and(|n| self.progress.output_rows >= n as u64) {
                    break;
                }
                if self.deduplicate {
                    if previous.as_ref().is_some_and(|p| equal_rows(p, &entry.row)) {
                        continue;
                    }
                    previous = Some(entry.row.clone());
                }
                bytes += row_bytes(&entry.row);
                rows.push(entry.row);
                self.progress.output_rows += 1;
                if rows.len() >= 256 || bytes >= self.frame_limit {
                    emit(std::mem::take(&mut rows))?;
                    bytes = 0;
                }
            }
            if !rows.is_empty() {
                emit(rows)?;
            }
            self.buffer.clear();
            self.buffer_bytes = 0;
        } else {
            self.spill(control)?;
            while self.runs.len() > FAN_IN {
                let take = self.runs.len().min(FAN_IN);
                let runs = self.runs.drain(..take).collect();
                let merged = self.merge(runs, LEVELS, control)?;
                self.runs.push(merged);
            }
            let mut readers = self
                .runs
                .iter()
                .map(|r| {
                    Reader::open(
                        r,
                        self.frame_limit,
                        self.entry_limit,
                        &self.key_types,
                        &self.row_types,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            let mut heads = readers
                .iter_mut()
                .map(Reader::next)
                .collect::<Result<Vec<_>>>()?;
            let mut rows = vec![];
            let mut bytes = 0;
            while let Some(index) = self.minimum(&heads) {
                cancelled(control)?;
                if limit.is_some_and(|limit| self.progress.output_rows >= limit as u64) {
                    break;
                }
                let entry = heads[index].take().unwrap();
                heads[index] = readers[index].next()?;
                if self.deduplicate {
                    if previous.as_ref().is_some_and(|p| equal_rows(p, &entry.row)) {
                        continue;
                    }
                    previous = Some(entry.row.clone());
                }
                bytes += row_bytes(&entry.row);
                rows.push(entry.row);
                self.progress.output_rows += 1;
                if rows.len() >= 256 || bytes >= self.frame_limit {
                    emit(std::mem::take(&mut rows))?;
                    bytes = 0;
                }
            }
            if !rows.is_empty() {
                emit(rows)?;
            }
            drop(readers);
            for run in self.runs.drain(..) {
                fs::remove_file(run.path).map_err(arrow_error)?;
            }
            self.progress.active_spill_bytes = 0;
        }
        self.progress.phase = "completed".into();
        Ok(())
    }
}
fn equal_rows(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| a.is_null() && b.is_null() || a.sql_cmp(b).is_some_and(Ordering::is_eq))
}
impl Drop for ExternalSort {
    fn drop(&mut self) {
        if let Some(directory) = &self.directory {
            let _ = fs::remove_dir_all(directory);
        }
    }
}
/// The caller holds the lineage writer lock. Only disposable default-root runs
/// with exact engine-owned names are eligible; custom/shared roots are excluded.
pub fn clear_orphans(root: &Path) -> lume_application::CheckpointCleanup {
    let mut report = lume_application::CheckpointCleanup::default();
    let result = (|| -> Result<()> {
        let metadata = match fs::symlink_metadata(root) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(arrow_error(e)),
        };
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(invalid("redirected working-sort root"));
        }
        for directory in fs::read_dir(root).map_err(arrow_error)? {
            let directory = directory.map_err(arrow_error)?;
            let name = directory.file_name();
            let name = name.to_string_lossy();
            let owned = name
                .strip_prefix("attempt-")
                .is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()));
            if !owned || !directory.file_type().map_err(arrow_error)?.is_dir() {
                continue;
            }
            let mut paths = vec![];
            let mut foreign = false;
            for file in fs::read_dir(directory.path()).map_err(arrow_error)? {
                let file = file.map_err(arrow_error)?;
                let name = file.file_name();
                let name = name.to_string_lossy();
                let valid = name
                    .strip_prefix("run-")
                    .and_then(|n| n.strip_suffix(".lsort"))
                    .is_some_and(|n| n.len() == 20 && n.bytes().all(|b| b.is_ascii_digit()));
                if !valid || !file.file_type().map_err(arrow_error)?.is_file() {
                    foreign = true;
                    break;
                }
                paths.push(file.path());
                if paths.len() > FAN_IN * LEVELS + 1 {
                    foreign = true;
                    break;
                }
            }
            if foreign {
                continue;
            }
            for path in paths {
                let bytes = fs::metadata(&path).map_err(arrow_error)?.len();
                fs::remove_file(path).map_err(arrow_error)?;
                report.unlinked_bytes += bytes;
                report.unlinked_files += 1;
            }
            fs::remove_dir(directory.path()).map_err(arrow_error)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        report.error = Some(error);
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    struct Control(AtomicBool);
    impl ExecutionControl for Control {
        fn cancelled(&self) -> bool {
            self.0.load(AtomicOrdering::Relaxed)
        }
    }
    fn root() -> PathBuf {
        let mut id = [0; 8];
        getrandom::fill(&mut id).unwrap();
        std::env::temp_dir().join(format!("lume-sort-test-{:x}", u64::from_le_bytes(id)))
    }
    fn schema() -> Schema {
        vec![
            Field {
                name: "k".into(),
                data_type: LogicalType::Int64,
                nullable: true,
                computed: None,
            },
            Field {
                name: "v".into(),
                data_type: LogicalType::Utf8,
                nullable: true,
                computed: None,
            },
        ]
    }
    fn sorter(root: PathBuf) -> ExternalSort {
        ExternalSort::new(
            vec![OrderExpr {
                expr: Expr::InputRef(0),
                ascending: true,
                nulls_first: None,
            }],
            &schema(),
            1024 * 1024,
            root,
        )
        .unwrap()
    }
    #[test]
    fn distinct_combines_requested_order_with_all_columns_across_runs_and_limits() {
        let control = Control(AtomicBool::new(false));
        let expected = (0..32)
            .rev()
            .flat_map(|k| {
                (0..5).map(move |v| vec![Value::Int(k), Value::String(format!("value-{v}"))])
            })
            .chain((0..2).map(|v| vec![Value::Null, Value::String(format!("value-{v}"))]))
            .collect::<Vec<_>>();
        for memory in [64 * 1024, 8 * 1024 * 1024] {
            for limit in [None, Some(0), Some(7), Some(162)] {
                let root = root();
                let mut sort = ExternalSort::new_distinct(
                    vec![OrderExpr {
                        expr: Expr::InputRef(0),
                        ascending: false,
                        nulls_first: Some(false),
                    }],
                    &schema(),
                    memory,
                    root.clone(),
                )
                .unwrap();
                for _ in 0..20 {
                    for row in expected.iter().rev() {
                        sort.push(row.clone(), &control).unwrap();
                    }
                }
                let mut rows = vec![];
                sort.finish(&control, limit, |batch| {
                    rows.extend(batch);
                    Ok(())
                })
                .unwrap();
                assert_eq!(rows, expected[..limit.unwrap_or(expected.len())]);
                assert_eq!(sort.progress.input_rows, expected.len() as u64 * 20);
                assert_eq!(sort.progress.output_rows, rows.len() as u64);
                assert!(sort.progress.peak_buffer_bytes <= sort.progress.buffer_budget_bytes);
                assert_eq!(sort.progress.active_spill_bytes, 0);
                if memory == 64 * 1024 {
                    assert!(sort.progress.spill_runs > 4);
                } else {
                    assert_eq!(sort.progress.spill_runs, 0);
                }
                drop(sort);
                if root.exists() {
                    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
                    fs::remove_dir_all(root).unwrap();
                }
            }
        }
    }
    #[test]
    fn distinct_reads_and_validates_duplicate_records_instead_of_skipping_corrupt_runs() {
        let root = root();
        let control = Control(AtomicBool::new(false));
        let mut sort =
            ExternalSort::new_distinct(vec![], &schema(), 64 * 1024, root.clone()).unwrap();
        for _ in 0..1000 {
            sort.push(vec![Value::Null, Value::String("流🦀".into())], &control)
                .unwrap();
        }
        sort.spill(&control).unwrap();
        let path = sort.runs.last().unwrap().path.clone();
        let mut bytes = fs::read(&path).unwrap();
        let end = bytes.len() - 1;
        bytes[end] ^= 1;
        fs::write(path, bytes).unwrap();
        assert!(sort.finish(&control, None, |_| Ok(())).is_err());
        drop(sort);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn many_runs_merge_stably_with_nulls_and_bounded_metadata_and_buffers() {
        let root = root();
        let c = Control(AtomicBool::new(false));
        let mut sort = sorter(root.clone());
        let mut expected = vec![];
        for i in 0..25000 {
            let key = if i % 97 == 0 {
                Value::Null
            } else {
                Value::Int((i * 7919 % 103) as i64)
            };
            let row = vec![key, Value::String(format!("{i}:{}", "流".repeat(100)))];
            sort.push(row.clone(), &c).unwrap();
            expected.push(row);
            assert!(sort.runs.len() <= FAN_IN * LEVELS);
        }
        expected.sort_by(|a, b| compare_keys(&a[..1], &b[..1], &sort.order));
        let mut actual = vec![];
        sort.finish(&c, None, |rows| {
            actual.extend(rows);
            Ok(())
        })
        .unwrap();
        assert_eq!(actual, expected);
        assert!(sort.progress.merge_passes > 2);
        assert!(sort.progress.spill_bytes > 1024 * 1024);
        assert!(sort.progress.peak_buffer_bytes <= sort.progress.buffer_budget_bytes);
        assert_eq!(sort.progress.active_spill_bytes, 0);
        drop(sort);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir(root).unwrap();
    }
    #[test]
    fn limit_cancellation_and_single_row_budget_are_enforced() {
        let root = root();
        let c = Control(AtomicBool::new(false));
        let mut sort = sorter(root.clone());
        for i in (0..8000).rev() {
            sort.push(vec![Value::Int(i), Value::String("x".repeat(128))], &c)
                .unwrap();
        }
        let mut actual = vec![];
        sort.finish(&c, Some(7), |r| {
            actual.extend(r);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            actual.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
            (0..7).map(Value::Int).collect::<Vec<_>>()
        );
        drop(sort);
        let mut sort = sorter(root.clone());
        assert_eq!(
            sort.push(vec![Value::Int(1), Value::String("x".repeat(65536))], &c)
                .unwrap_err()
                .code,
            ErrorCode::ResourceExhausted
        );
        c.0.store(true, AtomicOrdering::Relaxed);
        assert_eq!(
            sort.push(vec![Value::Int(1), Value::Null], &c)
                .unwrap_err()
                .code,
            ErrorCode::Cancelled
        );
        drop(sort);
        let _ = fs::remove_dir(root);
    }
    #[test]
    fn corrupt_runs_counts_frames_and_types_fail_before_publish() {
        let c = Control(AtomicBool::new(false));
        for corruption in 0..4 {
            let root = root();
            let mut sort = sorter(root.clone());
            for i in 0..600 {
                sort.push(vec![Value::Int(i), Value::String("x".repeat(1024))], &c)
                    .unwrap();
            }
            sort.spill(&c).unwrap();
            let run = &sort.runs[0];
            let mut bytes = fs::read(&run.path).unwrap();
            match corruption {
                0 => bytes[20] ^= 1,
                1 => bytes[16..20].copy_from_slice(&u32::MAX.to_le_bytes()),
                2 => {
                    bytes[8..16].copy_from_slice(&0u64.to_le_bytes());
                }
                3 => {
                    let len = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize;
                    bytes[28..32].copy_from_slice(&u32::MAX.to_le_bytes());
                    let hash = Sha256::digest(&bytes[20..20 + len]);
                    bytes[20 + len..52 + len].copy_from_slice(&hash);
                }
                _ => unreachable!(),
            }
            fs::write(&run.path, bytes).unwrap();
            let mut emitted = 0;
            assert!(
                sort.finish(&c, None, |r| {
                    emitted += r.len();
                    Ok(())
                })
                .is_err()
            );
            assert_eq!(emitted, 0);
            drop(sort);
            fs::remove_dir(root).unwrap();
        }
    }
    #[test]
    fn codec_preserves_decimal_float_bits_unicode_and_timestamp_and_rejects_wrong_schema() {
        let root = root();
        fs::create_dir(&root).unwrap();
        let path = root.join("run");
        let row = vec![
            Value::Decimal(99999999999999999999999999999999999999, 2),
            Value::Float(f64::from_bits(0x7ff8000000000001)),
            Value::String("\0流🦀".into()),
            Value::Timestamp(-999),
        ];
        let entry = Entry {
            ordinal: 12,
            keys: vec![Value::Int(3)],
            row,
        };
        let mut w = Writer::open(&path, 1, 65536).unwrap();
        w.write(&entry).unwrap();
        let bytes = w.finish().unwrap();
        let run = Run {
            path,
            rows: 1,
            bytes,
            level: 0,
        };
        let types = vec![
            LogicalType::Decimal {
                precision: 38,
                scale: 2,
            },
            LogicalType::Float64,
            LogicalType::Utf8,
            LogicalType::Timestamp {
                precision: 3,
                local_timezone: false,
            },
        ];
        let mut r = Reader::open(&run, 65536, 65536, &[LogicalType::Int64], &types).unwrap();
        let decoded = r.next().unwrap().unwrap();
        assert_eq!(decoded.ordinal, 12);
        assert_eq!(decoded.row[0], entry.row[0]);
        assert!(matches!(decoded.row[1],Value::Float(f) if f.to_bits()==0x7ff8000000000001));
        assert_eq!(decoded.row[2..], entry.row[2..]);
        assert!(r.next().unwrap().is_none());
        let mut r = Reader::open(&run, 65536, 65536, &[LogicalType::Utf8], &types).unwrap();
        assert!(r.next().is_err());
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn merge_cancellation_and_run_creation_io_error_leave_no_owned_files() {
        use std::sync::atomic::AtomicUsize;
        struct Countdown(AtomicUsize);
        impl ExecutionControl for Countdown {
            fn cancelled(&self) -> bool {
                self.0.fetch_sub(1, AtomicOrdering::Relaxed) == 0
            }
        }
        let root = root();
        let c = Control(AtomicBool::new(false));
        let mut sort = sorter(root.clone());
        for i in 0..8000 {
            sort.push(
                vec![Value::Int(8000 - i), Value::String("x".repeat(128))],
                &c,
            )
            .unwrap();
        }
        sort.spill(&c).unwrap();
        let mut emitted = 0;
        let result = sort.finish(&Countdown(AtomicUsize::new(100)), None, |r| {
            emitted += r.len();
            Ok(())
        });
        assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(emitted, 0);
        drop(sort);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir(&root).unwrap();
        fs::write(&root, "not a directory").unwrap();
        let mut sort = sorter(root.clone());
        let error = (0..8000)
            .find_map(|i| {
                sort.push(vec![Value::Int(i), Value::String("x".repeat(128))], &c)
                    .err()
            })
            .unwrap();
        assert_eq!(error.code, ErrorCode::Io);
        drop(sort);
        assert!(root.is_file());
        fs::remove_file(root).unwrap();
    }
}
