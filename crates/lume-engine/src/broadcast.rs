//! Broadcast probes own disjoint left rows. RIGHT/FULL matches are reduced by
//! right-row identity before a single unmatched-right emission pass.
use crate::{
    columnar::arrow_error,
    join,
    materialize::{Rows, Table, TableWriter},
    shuffle_io::check,
    storage,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Matches {
    file: String,
    pub bytes: u64,
    sha256: String,
    pub rows: u64,
}
fn bitmap_bytes(rows: u64) -> Result<u64> {
    rows.checked_add(7)
        .map(|n| n / 8)
        .ok_or_else(|| Error::validation("broadcast right-row bitmap overflow"))
}
pub(crate) fn inspect(root: &Path, m: &Matches, control: &dyn ExecutionControl) -> Result<()> {
    check(control)?;
    if m.file != "right-matched.bits" || m.bytes != bitmap_bytes(m.rows)? {
        return Err(Error::validation(
            "invalid broadcast match identity/coverage",
        ));
    }
    let path = root.join(&m.file);
    let meta = fs::symlink_metadata(&path).map_err(arrow_error)?;
    if !meta.is_file() || meta.len() != m.bytes || storage::hash_file(&path)? != m.sha256 {
        return Err(Error::new(
            ErrorCode::Io,
            "broadcast match bitmap checksum/type mismatch",
        ));
    }
    Ok(())
}
struct Bitmap {
    file: File,
    rows: u64,
    path: PathBuf,
}
impl Bitmap {
    fn new(root: &Path, name: &str, rows: u64) -> Result<Self> {
        let path = root.join(name);
        let file = File::options()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(arrow_error)?;
        file.set_len(bitmap_bytes(rows)?).map_err(arrow_error)?;
        Ok(Self { file, rows, path })
    }
    fn byte(&mut self, index: u64) -> Result<u8> {
        if index >= self.rows {
            return Err(Error::validation(
                "broadcast right-row identity out of range",
            ));
        }
        self.file
            .seek(SeekFrom::Start(index / 8))
            .map_err(arrow_error)?;
        let mut byte = [0];
        self.file.read_exact(&mut byte).map_err(arrow_error)?;
        Ok(byte[0])
    }
    fn set(&mut self, index: u64) -> Result<()> {
        let old = self.byte(index)?;
        let next = old | (1 << (index % 8));
        if old != next {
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
    fn seal(self) -> Result<Matches> {
        self.file.sync_all().map_err(arrow_error)?;
        Ok(Matches {
            file: "right-matched.bits".into(),
            bytes: bitmap_bytes(self.rows)?,
            sha256: storage::hash_file(&self.path)?,
            rows: self.rows,
        })
    }
}
pub(crate) fn tag(
    input: &Table,
    root: &Path,
    schema: Schema,
    control: &dyn ExecutionControl,
) -> Result<Table> {
    if input.file.rows > i64::MAX as u64 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "broadcast right-row identities exceed BIGINT",
        ));
    }
    let mut output = TableWriter::new(root, "tagged", schema, 64 * 1024, control)?;
    let mut rows = Rows::new(input, control)?;
    while let Some((index, mut row)) = rows.next()? {
        row.push(Value::Int(index as i64));
        output.row(row)?;
    }
    output.finish()
}
struct ProbeObserver<'a> {
    inner: &'a mut dyn ExecutionObserver,
    kind: JoinKind,
}
impl ExecutionObserver for ProbeObserver<'_> {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn join_progress(&mut self, p: &JoinProgress) {
        let mut p = p.clone();
        p.kind = format!("{:?}", self.kind).to_uppercase();
        self.inner.join_progress(&p);
    }
}
pub(crate) fn probe(
    inputs: (&Table, &Table),
    spec: (JoinKind, Option<&Expr>, &Schema),
    root: &Path,
    name: &str,
    budget: usize,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
) -> Result<(Table, Option<Matches>)> {
    let (left, right) = inputs;
    let (kind, condition, schema) = spec;
    let local_kind = match kind {
        JoinKind::Right => JoinKind::Inner,
        JoinKind::Full => JoinKind::Left,
        k => k,
    };
    let mut extended = schema.clone();
    let mut identity = right
        .schema
        .last()
        .cloned()
        .ok_or_else(|| Error::validation("broadcast right identity missing"))?;
    identity.nullable = matches!(local_kind, JoinKind::Left);
    extended.push(identity);
    let scratch = root.join("probe-work");
    fs::create_dir(&scratch).map_err(arrow_error)?;
    let joined = join::execute(
        (left, right),
        (local_kind, condition, &extended),
        &scratch,
        name,
        budget,
        control,
        &mut ProbeObserver {
            inner: observer,
            kind,
        },
    )?;
    let mut bitmap = if matches!(kind, JoinKind::Right | JoinKind::Full) {
        Some(Bitmap::new(root, "right-matched.bits", right.file.rows)?)
    } else {
        None
    };
    let mut output = TableWriter::new(root, "probe", schema.clone(), 64 * 1024, control)?;
    let mut rows = Rows::new(&joined, control)?;
    while let Some((_, mut row)) = rows.next()? {
        match row.pop() {
            Some(Value::Int(id)) if id >= 0 && (id as u64) < right.file.rows => {
                if let Some(b) = &mut bitmap {
                    b.set(id as u64)?;
                }
            }
            Some(Value::Null) if matches!(local_kind, JoinKind::Left) => {}
            _ => return Err(Error::validation("broadcast probe lost right-row identity")),
        }
        output.row(row)?;
    }
    let output = output.finish()?;
    let matches = bitmap.map(Bitmap::seal).transpose()?;
    fs::remove_dir_all(scratch).map_err(arrow_error)?;
    Ok((output, matches))
}
pub(crate) fn resolve(
    shards: &[Table],
    right: &Table,
    matches: &[(PathBuf, Matches)],
    spec: (JoinKind, usize, Schema),
    root: &Path,
    control: &dyn ExecutionControl,
) -> Result<Table> {
    let (kind, left_width, schema) = spec;
    let mut output = TableWriter::new(root, "resolved", schema, 64 * 1024, control)?;
    for table in shards {
        let mut rows = Rows::new(table, control)?;
        while let Some((_, row)) = rows.next()? {
            output.row(row)?;
        }
    }
    if matches!(kind, JoinKind::Right | JoinKind::Full) {
        if matches.len() != shards.len() || matches.iter().any(|(_, m)| m.rows != right.file.rows) {
            return Err(Error::validation("broadcast match coverage is incomplete"));
        }
        let mut readers = matches
            .iter()
            .map(|(root, m)| File::open(root.join(&m.file)).map_err(arrow_error))
            .collect::<Result<Vec<_>>>()?;
        let mut union = Bitmap::new(root, "union-matched.bits", right.file.rows)?;
        let mut remaining = bitmap_bytes(right.file.rows)?;
        let mut combined = vec![0u8; 64 * 1024];
        let mut member = vec![0u8; 64 * 1024];
        while remaining > 0 {
            check(control)?;
            let n = remaining.min(combined.len() as u64) as usize;
            combined[..n].fill(0);
            for reader in &mut readers {
                reader.read_exact(&mut member[..n]).map_err(arrow_error)?;
                for (a, b) in combined[..n].iter_mut().zip(&member[..n]) {
                    *a |= *b;
                }
            }
            union.file.write_all(&combined[..n]).map_err(arrow_error)?;
            remaining -= n as u64;
        }
        let mut rows = Rows::new(right, control)?;
        while let Some((index, mut row)) = rows.next()? {
            if row.pop() != Some(Value::Int(index as i64)) {
                return Err(Error::validation(
                    "broadcast right-row identity is not ordinal",
                ));
            }
            if !union.get(index)? {
                let mut unmatched = vec![Value::Null; left_width];
                unmatched.extend(row);
                output.row(unmatched)?;
            }
        }
        let path = union.path.clone();
        drop(union);
        fs::remove_file(path).map_err(arrow_error)?;
    }
    output.finish()
}
