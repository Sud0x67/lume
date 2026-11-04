//! Root-only staged RowOp log. Publication is owned by the global decision.
use crate::{
    change_graph::ChangeFlow,
    change_record::ChangeRecord,
    change_task_checkpoint::LogFile,
    columnar::arrow_error,
    file_staging::Owner,
    sink::{FileSink, PreparedFile},
    state_row::validate_arrow_row,
    storage,
};
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub prepared: Option<PreparedFile>,
    pub files: Vec<LogFile>,
    pub flow: ChangeFlow,
}
/// Writes one output epoch without publishing it. A participant cannot commit
/// this writer; only a successfully persisted global decision may do that.
pub struct StageOutput {
    sink: FileSink,
    schema: Schema,
    files: Vec<LogFile>,
    flow: ChangeFlow,
    failed: bool,
}
impl StageOutput {
    pub fn open(
        directory: &Path,
        root: &str,
        schema: Schema,
        previous: Option<&Output>,
    ) -> Result<Self> {
        if previous.is_some_and(|p| {
            p.prepared
                .as_ref()
                .is_some_and(|f| !Path::new(&f.published).is_file())
        }) {
            return Err(Error::validation(
                "previous global output must be reconciled before opening a new epoch",
            ));
        }
        let table = Table {
            name: "staged_change_log".into(),
            schema: schema.clone(),
            options: BTreeMap::from([
                ("connector".into(), "filesystem".into()),
                ("path".into(), root.into()),
                ("format".into(), "json".into()),
            ]),
            watermark: None,
            primary_key: vec![],
        };
        Ok(Self {
            sink: FileSink::open_owned(&table, Some(directory))?,
            schema,
            files: previous.map_or_else(Vec::new, |p| p.files.clone()),
            flow: previous.map_or_else(ChangeFlow::default, |p| p.flow.clone()),
            failed: false,
        })
    }
    pub fn write(&mut self, change: &Change) -> Result<()> {
        if self.failed {
            return Err(Error::validation("staged output writer has failed"));
        }
        validate_arrow_row(&change.row, &self.schema)?;
        // Compute the next hash before modifying the writer. Any write failure
        // retires the task; this unprepared file is never a global decision.
        let mut flow = self.flow.clone();
        flow.observe(change)?;
        if let Err(e) = self
            .sink
            .write_json_record(&ChangeRecord::from_change(change))
        {
            self.failed = true;
            return Err(e);
        }
        self.flow = flow;
        Ok(())
    }
    pub fn prepare(self, epoch: u64) -> Result<Output> {
        if self.failed {
            return Err(Error::validation("cannot prepare failed staged output"));
        }
        if epoch == 0 || self.files.last().is_some_and(|f| f.epoch >= epoch) {
            return Err(Error::validation("output epoch does not advance"));
        }
        let prepared = if self.sink.is_empty() {
            None
        } else {
            Some(self.sink.prepare()?)
        };
        let mut files = self.files;
        if let Some(p) = &prepared {
            files.push(LogFile {
                epoch,
                path: p.published.clone(),
                sha256: p.sha256.clone(),
            });
        }
        Ok(Output {
            prepared,
            files,
            flow: self.flow,
        })
    }
}
impl Output {
    pub(crate) fn validate(
        &self,
        directory: &Path,
        root: &str,
        epoch: u64,
        schema: &Schema,
        budget: usize,
    ) -> Result<()> {
        let root_path = fs::canonicalize(root).map_err(|e| {
            let error = arrow_error(e);
            Error::new(
                error.code,
                format!("global output root {root}: {}", error.message),
            )
        })?;
        if root_path != Path::new(root) {
            return Err(Error::validation("global output root was redirected"));
        }
        let owner = Owner::load(directory)
            .map_err(|error| {
                Error::new(
                    error.code,
                    format!("global output staging owner: {}", error.message),
                )
            })?
            .ok_or_else(|| Error::validation("global output has no staging owner"))?;
        owner.existing_stage().map_err(|error| {
            Error::new(
                error.code,
                format!("global output staging directory: {}", error.message),
            )
        })?;
        if owner.stage().parent() != Some(root_path.as_path()) {
            return Err(Error::validation(
                "global output staging belongs to another root",
            ));
        }
        if let Some(p) = &self.prepared {
            if Path::new(&p.pending).parent() != Some(owner.stage().as_path())
                || Path::new(&p.published).parent() != Some(root_path.as_path())
                || self.files.last().is_none_or(|f| {
                    f.epoch != epoch || f.path != p.published || f.sha256 != p.sha256
                })
            {
                return Err(Error::validation(
                    "global prepared output does not match its root/epoch",
                ));
            }
        } else if self.files.last().is_some_and(|f| f.epoch == epoch) {
            return Err(Error::validation(
                "global output epoch lacks its prepared handle",
            ));
        }
        let mut seen = BTreeSet::new();
        let mut previous = 0;
        let mut flow = ChangeFlow::default();
        for f in &self.files {
            if f.epoch <= previous
                || f.epoch > epoch
                || !seen.insert(&f.path)
                || Path::new(&f.path).parent() != Some(root_path.as_path())
            {
                return Err(Error::validation("invalid global output history"));
            }
            previous = f.epoch;
            let path = if Path::new(&f.path).try_exists().map_err(arrow_error)? {
                PathBuf::from(&f.path)
            } else {
                PathBuf::from(
                    &self
                        .prepared
                        .as_ref()
                        .filter(|p| p.published == f.path)
                        .ok_or_else(|| Error::validation("global output file is missing"))?
                        .pending,
                )
            };
            let canonical = fs::canonicalize(&path).map_err(|e| {
                let error = arrow_error(e);
                Error::new(
                    error.code,
                    format!("global output file {}: {}", path.display(), error.message),
                )
            })?;
            if canonical != path
                || storage::hash_file(&path).map_err(|e| {
                    let error = arrow_error(e);
                    Error::new(
                        error.code,
                        format!("global output hash {}: {}", path.display(), error.message),
                    )
                })? != f.sha256
            {
                return Err(Error::validation(
                    "global output file path/checksum mismatch",
                ));
            }
            let mut reader = BufReader::new(File::open(path).map_err(arrow_error)?);
            loop {
                let mut line = vec![];
                (&mut reader)
                    .take(budget as u64 + 1)
                    .read_until(b'\n', &mut line)
                    .map_err(arrow_error)?;
                if line.is_empty() {
                    break;
                }
                if line.len() > budget {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "global output record exceeds audit budget",
                    ));
                }
                if line.last() != Some(&b'\n') {
                    return Err(Error::validation("incomplete global output record"));
                }
                let record: ChangeRecord = serde_json::from_slice(&line).map_err(arrow_error)?;
                let change = record.decode()?;
                validate_arrow_row(&change.row, schema)?;
                flow.observe(&change)?;
            }
        }
        if flow != self.flow {
            return Err(Error::validation(
                "global output log differs from root wire history",
            ));
        }
        Ok(())
    }
    pub(crate) fn commit(&self) -> Result<()> {
        if let Some(p) = &self.prepared {
            p.commit()?;
        }
        Ok(())
    }
}
