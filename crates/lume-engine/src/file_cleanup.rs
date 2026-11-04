//! Reference-safe startup collection, after acquiring the lineage writer lease.
use crate::{
    checkpoint::{self, Lineage},
    columnar::arrow_error,
    file_staging::Owner,
    retention,
    sink::PreparedSink,
    storage,
};
use lume_application::CheckpointCleanup;
use lume_core::*;
use std::{collections::BTreeSet, ffi::OsString, fs, path::Path};

fn protect(stage: &Path, location: &str, refs: &mut BTreeSet<OsString>) -> Result<()> {
    retention::protect(stage, location, refs)?;
    // Sources may have been opened through a symlink to a staging file.
    match fs::canonicalize(location) {
        Ok(path) => retention::protect(stage, &path.to_string_lossy(), refs),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(arrow_error(e)),
    }
}
impl Lineage {
    /// Extra paths are the initialized input's current frozen file set. This
    /// method must run before opening this attempt's first file Sink epoch.
    pub fn clear_orphan_file_sink(&self, extra: &[String]) -> CheckpointCleanup {
        let mut report = CheckpointCleanup::default();
        let result = (|| -> Result<()> {
            let _guard = self.maintenance.lock().map_err(|_| {
                Error::new(ErrorCode::Internal, "checkpoint maintenance lock poisoned")
            })?;
            let Some(owner) = Owner::load(&self.directory)? else {
                return Ok(());
            };
            let Some(stage) = owner.existing_stage()? else {
                return Ok(());
            };
            // Validate all managed history before any unlink. A corrupt manifest
            // must not silently turn a decided file into an orphan.
            let snapshots = retention::snapshots(&self.directory)?;
            let canonical = fs::canonicalize(&self.directory).map_err(arrow_error)?;
            crate::maintenance_log::intents(&canonical)?;
            let mut refs = BTreeSet::new();
            let mut published_parents = BTreeSet::new();
            for location in extra {
                protect(&stage, location, &mut refs)?;
            }
            for (path, _, _) in snapshots {
                let snapshot = checkpoint::read(&path.to_string_lossy())?;
                for (_, state) in snapshot.source_states() {
                    for f in &state.files {
                        protect(&stage, &f.path, &mut refs)?;
                    }
                }
                for f in &snapshot.state.output_files {
                    protect(&stage, f, &mut refs)?;
                }
                if let Some(PreparedSink::File(prepared)) = &snapshot.prepared_sink {
                    // A pending alias may reappear after a machine failure. It is
                    // redundant only when the exact decided output is durable.
                    let pending = Path::new(&prepared.pending);
                    if pending.parent() == Some(stage.as_path())
                        && pending.try_exists().map_err(arrow_error)?
                    {
                        let published = Path::new(&prepared.published);
                        match fs::symlink_metadata(published) {
                            Ok(meta)
                                if meta.is_file()
                                    && storage::hash_file(published)? == prepared.sha256 =>
                            {
                                published_parents.insert(published.parent().unwrap().to_owned());
                            }
                            Ok(_) => {
                                return Err(Error::validation(
                                    "file Sink cleanup found a changed decided output",
                                ));
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                                protect(&stage, &prepared.pending, &mut refs)?;
                            }
                            Err(e) => return Err(arrow_error(e)),
                        }
                    } else {
                        protect(&stage, &prepared.pending, &mut refs)?;
                    }
                    protect(&stage, &prepared.published, &mut refs)?;
                }
            }
            let mut candidates = vec![];
            for entry in fs::read_dir(&stage).map_err(arrow_error)? {
                let entry = entry.map_err(arrow_error)?;
                if entry.file_type().map_err(arrow_error)?.is_file()
                    && entry
                        .file_name()
                        .to_str()
                        .is_some_and(crate::file_staging::pending_name)
                    && !refs.contains(&entry.file_name())
                {
                    candidates.push(entry.path());
                }
            }
            // Persist absent decisions before removing their unreferenced data.
            retention::sync(&self.directory)?;
            // Also persist decided output links before deleting redundant aliases.
            for parent in published_parents {
                retention::sync(&parent)?;
            }
            for path in candidates {
                let meta = fs::symlink_metadata(&path).map_err(arrow_error)?;
                if !meta.is_file() {
                    return Err(Error::validation(
                        "file Sink cleanup refuses a non-regular candidate",
                    ));
                }
                fs::remove_file(&path).map_err(arrow_error)?;
                report.unlinked_files += 1;
                report.unlinked_bytes = report.unlinked_bytes.saturating_add(meta.len());
            }
            retention::sync(&stage)
        })();
        if let Err(error) = result {
            report.error = Some(error);
        }
        report
    }
}
