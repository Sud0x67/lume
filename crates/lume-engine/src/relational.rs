//! Local bounded relational materialization. All connector boundaries are fixed
//! before evaluating any input; private kernels cannot emit user changes or
//! publish an external Sink. The outer kernel alone owns the final decision.
use crate::{
    columnar::{arrow_error, batch_rows},
    join,
    materialize::{BatchOutput, Kernel, MaterializedExecution, Table, TableWriter},
    relational_state::{LeafCut, RelCut},
    shuffle_io::{Reader, check},
    source::{Input, InputPoll, SourceState},
    storage::hash_file,
    task_input::TaskInput,
};
use arrow::record_batch::RecordBatch;
use lume_application::*;
use lume_core::*;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Workspace {
    path: PathBuf,
    _lease: File,
}
impl Workspace {
    fn new(parent: Option<&Path>) -> Result<Self> {
        let root = parent
            .map(|p| p.join("working-relations"))
            .unwrap_or_else(|| std::env::temp_dir().join("lume-working-relations"));
        fs::create_dir_all(&root).map_err(arrow_error)?;
        if fs::symlink_metadata(&root)
            .map_err(arrow_error)?
            .file_type()
            .is_symlink()
        {
            return Err(Error::validation("redirected working-relations root"));
        }
        let path = root.join(format!(
            "rel-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).map_err(arrow_error)?;
        let lease = File::options()
            .create_new(true)
            .read(true)
            .write(true)
            .open(path.join("active.lock"))
            .map_err(arrow_error)?;
        lease.try_lock().map_err(arrow_error)?;
        Ok(Self {
            path,
            _lease: lease,
        })
    }
}
impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}
/// Called only while holding the lineage writer lock. A live workspace lease,
/// a redirected directory, or a foreign entry prevents reclamation.
pub(crate) fn clear_orphans(root: &Path) -> CheckpointCleanup {
    fn inventory(path: &Path, files: &mut Vec<(PathBuf, u64)>) -> Result<bool> {
        fn digits(s: &str) -> bool {
            !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
        }
        fn attempt(s: &str) -> bool {
            s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())
        }
        fn task(s: &str) -> bool {
            let Some(s) = s
                .strip_prefix("kernel-")
                .or_else(|| s.strip_prefix("join-"))
            else {
                return false;
            };
            let mut parts = s.split('-');
            parts.next().is_some_and(digits)
                && parts.all(|p| {
                    digits(p)
                        || matches!(p, "left" | "right" | "result")
                        || p.strip_prefix('p').is_some_and(digits)
                })
        }
        for entry in fs::read_dir(path).map_err(arrow_error)? {
            let entry = entry.map_err(arrow_error)?;
            let kind = entry.file_type().map_err(arrow_error)?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if kind.is_dir() {
                if name != "working-sort"
                    && !name.strip_prefix("state-kernel-").is_some_and(digits)
                    && !name.strip_prefix("attempt-").is_some_and(attempt)
                {
                    return Ok(false);
                }
                if !inventory(&entry.path(), files)? {
                    return Ok(false);
                }
            } else if kind.is_file() {
                let owned = name == "active.lock"
                    || name
                        .strip_prefix("data-")
                        .and_then(|s| s.strip_suffix(".lshuf"))
                        .is_some_and(task)
                    || name
                        .strip_prefix(".data-")
                        .and_then(|s| s.strip_suffix(".pending"))
                        .is_some_and(task)
                    || name
                        .strip_prefix("matched-")
                        .and_then(|s| s.strip_suffix(".bits"))
                        .is_some_and(task)
                    || name
                        .strip_prefix("attempt-")
                        .and_then(|s| s.strip_suffix(".redb"))
                        .is_some_and(attempt)
                    || name
                        .strip_prefix("run-")
                        .and_then(|s| s.strip_suffix(".lsort"))
                        .is_some_and(|s| s.len() == 20 && digits(s));
                if !owned {
                    return Ok(false);
                }
                files.push((entry.path(), entry.metadata().map_err(arrow_error)?.len()));
            } else {
                return Ok(false);
            }
        }
        Ok(true)
    }
    let mut report = CheckpointCleanup::default();
    let result = (|| -> Result<()> {
        let metadata = match fs::symlink_metadata(root) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(arrow_error(e)),
        };
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(Error::validation("redirected working-relations root"));
        }
        for entry in fs::read_dir(root).map_err(arrow_error)? {
            let entry = entry.map_err(arrow_error)?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let Some(id) = name.strip_prefix("rel-") else {
                continue;
            };
            if id.split('-').count() != 3
                || !id
                    .split('-')
                    .all(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
                || !entry.file_type().map_err(arrow_error)?.is_dir()
            {
                continue;
            }
            let lock = entry.path().join("active.lock");
            let Ok(meta) = fs::symlink_metadata(&lock) else {
                continue;
            };
            if !meta.is_file() || meta.file_type().is_symlink() {
                continue;
            }
            let lease = File::options()
                .read(true)
                .write(true)
                .open(&lock)
                .map_err(arrow_error)?;
            if lease.try_lock().is_err() {
                continue;
            }
            let mut files = vec![];
            if !inventory(&entry.path(), &mut files)? {
                continue;
            }
            fs::remove_dir_all(entry.path()).map_err(arrow_error)?;
            report.unlinked_files += files.len() as u64;
            report.unlinked_bytes += files.iter().map(|(_, bytes)| bytes).sum::<u64>();
        }
        Ok(())
    })();
    if let Err(error) = result {
        report.error = Some(error);
    }
    report
}
struct Tracked {
    input: Input,
    state: Arc<Mutex<SourceState>>,
}
impl TaskInput for Tracked {
    fn poll(&mut self) -> Result<InputPoll> {
        let result = self.input.poll();
        *self.state.lock().unwrap() = self.input.snapshot();
        result
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(self.input.snapshot())
    }
    fn is_partitioned(&self) -> bool {
        self.input.is_partitioned()
    }
    fn partition_watermark(&self, delay: i64) -> Option<i64> {
        self.input.partition_watermark(delay)
    }
    fn delay(&self, rows: usize) -> Duration {
        self.input.delay(rows)
    }
}
enum Prepared<'a> {
    Shared {
        binding: u32,
        input: Box<Prepared<'a>>,
    },
    Reuse(u32),
    Flat {
        plan: &'a PhysicalPlan,
        columns: &'a [usize],
        input: Box<Input>,
        schema: Schema,
    },
    Kernel {
        plan: &'a PhysicalPlan,
        columns: &'a [usize],
        input: Box<Prepared<'a>>,
        schema: Schema,
    },
    UnionAll {
        left: Box<Prepared<'a>>,
        right: Box<Prepared<'a>>,
        schema: Schema,
    },
    Join {
        left: Box<Prepared<'a>>,
        right: Box<Prepared<'a>>,
        kind: JoinKind,
        condition: Option<&'a Expr>,
        schema: Schema,
    },
}
struct Builder<'a> {
    root: &'a Path,
    config: &'a SessionConfig,
    context: &'a ExecutionContext,
    control: &'a dyn ExecutionControl,
    observer: &'a mut dyn ExecutionObserver,
    kernel: &'a dyn Kernel,
    sequence: u64,
    cuts: Vec<(String, Arc<Mutex<SourceState>>)>,
    flat_paths: Vec<String>,
    shared_seen: std::collections::BTreeSet<u32>,
    shared_tables: std::collections::BTreeMap<u32, Table>,
}
impl<'a> Builder<'a> {
    fn prepare<'b>(&mut self, input: &'b RelInput, path: &str) -> Result<Prepared<'b>> {
        check(self.control)?;
        match &input.kind {
            RelInputKind::Shared { binding, input } => {
                if self.shared_seen.insert(*binding) {
                    Ok(Prepared::Shared {
                        binding: *binding,
                        input: Box::new(self.prepare(input, &format!("root/shared/{binding}"))?),
                    })
                } else {
                    Ok(Prepared::Reuse(*binding))
                }
            }
            RelInputKind::Kernel {
                plan,
                qualifier: _,
                columns,
            } => {
                if let SourcePlan::Relational(child) = &plan.source {
                    Ok(Prepared::Kernel {
                        plan,
                        columns,
                        input: Box::new(self.prepare(child, &format!("{path}/input"))?),
                        schema: input.schema.clone(),
                    })
                } else {
                    // Capture all boundaries before a kernel reads records. A
                    // later restore validates the frozen file list/content and
                    // Kafka bounds, instead of selecting inputs a second time.
                    let source =
                        Input::open_with_budget(&plan.source, self.config.memory_limit_bytes / 3)?;
                    let initial = source.snapshot();
                    drop(source);
                    let source = Input::restore_with_budget(
                        &plan.source,
                        &initial,
                        self.config.memory_limit_bytes / 3,
                    )?;
                    self.flat_paths.push(format!("{path}/source"));
                    Ok(Prepared::Flat {
                        plan,
                        columns,
                        input: Box::new(source),
                        schema: input.schema.clone(),
                    })
                }
            }
            RelInputKind::UnionAll { left, right } => Ok(Prepared::UnionAll {
                left: Box::new(self.prepare(left, &format!("{path}/union/left"))?),
                right: Box::new(self.prepare(right, &format!("{path}/union/right"))?),
                schema: input.schema.clone(),
            }),
            RelInputKind::Join {
                left,
                right,
                kind,
                condition,
            } => Ok(Prepared::Join {
                left: Box::new(self.prepare(left, &format!("{path}/left"))?),
                right: Box::new(self.prepare(right, &format!("{path}/right"))?),
                kind: *kind,
                condition: condition.as_ref(),
                schema: input.schema.clone(),
            }),
        }
    }
    fn name(&mut self, prefix: &str) -> String {
        let id = self.sequence;
        self.sequence += 1;
        format!("{prefix}-{id}")
    }
    fn evaluate(&mut self, prepared: Prepared<'_>) -> Result<Table> {
        check(self.control)?;
        match prepared {
            Prepared::Shared { binding, input } => {
                let table = self.evaluate(*input)?;
                self.shared_tables.insert(binding, table.clone());
                Ok(table)
            }
            Prepared::Reuse(binding) => self
                .shared_tables
                .get(&binding)
                .cloned()
                .ok_or_else(|| Error::validation("shared result is unavailable")),
            Prepared::Flat {
                plan,
                columns,
                input,
                schema,
            } => {
                let state = Arc::new(Mutex::new(input.snapshot()));
                let path = self.flat_paths.remove(0);
                self.cuts.push((path, state.clone()));
                let table = self.kernel(
                    plan,
                    columns,
                    Box::new(Tracked {
                        input: *input,
                        state: state.clone(),
                    }),
                    schema,
                )?;
                // No private result can reach the root Sink until frozen file
                // inputs still match their initial manifest after consumption.
                for file in &state.lock().unwrap().files {
                    check(self.control)?;
                    let path = Path::new(&file.path);
                    if path.metadata().map_err(arrow_error)?.len() != file.size
                        || hash_file(path)? != file.sha256
                    {
                        return Err(Error::validation(
                            "relational Source file changed during execution",
                        ));
                    }
                }
                Ok(table)
            }
            Prepared::Kernel {
                plan,
                columns,
                input,
                schema,
            } => {
                let table = self.evaluate(*input)?;
                let rows = table.file.rows;
                let reader = table.reader(self.control)?;
                self.kernel(
                    plan,
                    columns,
                    Box::new(RelInputReader {
                        reader,
                        rows,
                        cut: None,
                        _work: None,
                    }),
                    schema,
                )
            }
            Prepared::UnionAll {
                left,
                right,
                schema,
            } => {
                let left = self.evaluate(*left)?;
                let right = self.evaluate(*right)?;
                let name = self.name("kernel");
                let mut writer =
                    TableWriter::new(self.root, &name, schema, 64 * 1024, self.control)?;
                for table in [&left, &right] {
                    let mut rows = crate::materialize::Rows::new(table, self.control)?;
                    while let Some((_, row)) = rows.next()? {
                        writer.row(row)?;
                    }
                }
                writer.finish()
            }
            Prepared::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => {
                let left = self.evaluate(*left)?;
                let right = self.evaluate(*right)?;
                let name = self.name("join");
                join::execute(
                    (&left, &right),
                    (kind, condition, &schema),
                    self.root,
                    &name,
                    self.config.memory_limit_bytes,
                    self.control,
                    self.observer,
                )
            }
        }
    }
    fn kernel(
        &mut self,
        plan: &PhysicalPlan,
        columns: &[usize],
        input: Box<dyn TaskInput>,
        schema: Schema,
    ) -> Result<Table> {
        let name = self.name("kernel");
        let mut writer = TableWriter::new(self.root, &name, schema, 64 * 1024, self.control)?;
        let mut projection = ProjectOutput {
            writer: &mut writer,
            columns,
        };
        let mut config = self.config.clone();
        config.checkpoint_interval_ms = None;
        if config.state.local_directory.is_none() {
            config.state.local_directory = Some(
                self.root
                    .join(format!("state-{name}"))
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        self.kernel.run(
            plan,
            &config,
            &ExecutionContext {
                job_id: self.context.job_id.clone(),
                sql: self.context.sql.clone(),
                ..Default::default()
            },
            self.control,
            &mut NoopObserver,
            MaterializedExecution {
                input,
                output: Some(&mut projection),
                checkpoint_plan: None,
            },
        )?;
        writer.finish()
    }
}
struct ProjectOutput<'a, 'b> {
    writer: &'a mut TableWriter<'b>,
    columns: &'a [usize],
}
impl BatchOutput for ProjectOutput<'_, '_> {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        for row in batch_rows(batch)? {
            self.writer
                .row(self.columns.iter().map(|i| row[*i].clone()).collect())?;
        }
        Ok(())
    }
}
pub(crate) struct RelInputReader {
    reader: Reader,
    rows: u64,
    cut: Option<RelCut>,
    _work: Option<Workspace>,
}
impl TaskInput for RelInputReader {
    fn original_input_rows(&self) -> Option<u64> {
        self.cut.as_ref().map(|c| c.input_rows)
    }
    fn relational_cut(&self) -> Option<RelCut> {
        self.cut.clone()
    }
    fn poll(&mut self) -> Result<InputPoll> {
        Ok(self.reader.next()?.map_or(InputPoll::End, InputPoll::Batch))
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(SourceState {
            offset: self.rows,
            files: vec![],
            kafka: None,
        })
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
pub(crate) fn open(
    input: &RelInput,
    config: &SessionConfig,
    context: &ExecutionContext,
    parent: Option<&Path>,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
    kernel: &dyn Kernel,
) -> Result<RelInputReader> {
    input.validate()?;
    if config.memory_limit_bytes < 2 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "relational execution requires at least 2 MiB",
        ));
    }
    let work = Workspace::new(parent)?;
    let mut builder = Builder {
        root: &work.path,
        config,
        context,
        control,
        observer,
        kernel,
        sequence: 0,
        cuts: vec![],
        flat_paths: vec![],
        shared_seen: Default::default(),
        shared_tables: Default::default(),
    };
    let prepared = builder.prepare(input, "root")?;
    let table = builder.evaluate(prepared)?;
    let inputs = builder
        .cuts
        .into_iter()
        .map(|(path, state)| LeafCut {
            path,
            state: state.lock().unwrap().clone(),
        })
        .collect::<Vec<_>>();
    let input_rows = inputs
        .iter()
        .try_fold(0u64, |rows, cut| rows.checked_add(cut.state.offset))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ResourceExhausted,
                "relational input count overflow",
            )
        })?;
    let rows = table.file.rows;
    let reader = table.reader(control)?;
    Ok(RelInputReader {
        reader,
        rows,
        cut: Some(RelCut {
            version: if input.contains_shared() {
                3
            } else if input.contains_union() {
                2
            } else {
                1
            },
            rows,
            input_rows,
            inputs,
        }),
        _work: Some(work),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn orphan_collection_skips_live_and_redirected_workspaces() {
        let parent = std::env::temp_dir().join(format!(
            "lume-rel-gc-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&parent).unwrap();
        let work = Workspace::new(Some(&parent)).unwrap();
        let root = parent.join("working-relations");
        let orphan = root.join("rel-123-456-789");
        fs::create_dir(&orphan).unwrap();
        File::create(orphan.join("active.lock")).unwrap();
        fs::write(orphan.join("data-kernel-0.lshuf"), b"unreferenced").unwrap();
        let report = clear_orphans(&root);
        assert!(report.error.is_none());
        assert_eq!(report.unlinked_files, 2);
        assert!(!orphan.exists());
        assert!(work.path.exists());
        #[cfg(unix)]
        {
            let redirected = root.join("rel-123-456-790");
            fs::create_dir(&redirected).unwrap();
            File::create(redirected.join("active.lock")).unwrap();
            let foreign = parent.join("foreign");
            fs::write(&foreign, b"keep").unwrap();
            std::os::unix::fs::symlink(&foreign, redirected.join("data-kernel-0.lshuf")).unwrap();
            let report = clear_orphans(&root);
            assert!(report.error.is_none());
            assert!(redirected.exists());
            assert_eq!(fs::read(foreign).unwrap(), b"keep");
        }
        drop(work);
        fs::remove_dir_all(parent).unwrap();
    }
}
