//! Online disk state and portable streaming snapshots. Working redb files are
//! disposable; recovery always imports a committed immutable state snapshot.
use crate::{columnar::arrow_error, storage};
use lume_application::*;
use lume_core::*;
use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    ops::Bound,
    path::{Path, PathBuf},
};

const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("lume_state_v1");
pub struct DiskState {
    database: Option<Database>,
    transaction: Option<WriteTransaction>,
    path: PathBuf,
    cache_bytes: usize,
    entry_limit: usize,
    entries: u64,
    logical_bytes: u64,
}
impl DiskState {
    pub fn open(config: &SessionConfig, working_root: Option<&Path>) -> Result<Self> {
        if config.state.cache_bytes < 65536
            || config.state.cache_bytes > config.memory_limit_bytes / 2
        {
            return Err(Error::validation(
                "disk state cache must be at least 64 KiB and fit within half the task budget",
            ));
        }
        let directory = config
            .state
            .local_directory
            .as_ref()
            .map(|path| storage::local_path(path))
            .transpose()?
            .or_else(|| working_root.map(|root| root.join("working-state")))
            .unwrap_or_else(|| std::env::temp_dir().join("lume-working-state"));
        fs::create_dir_all(&directory).map_err(arrow_error)?;
        let mut id = [0_u8; 16];
        getrandom::fill(&mut id).map_err(arrow_error)?;
        let id = id
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let path = directory.join(format!("attempt-{id}.redb"));
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(arrow_error)?;
        let database = Database::builder()
            .set_cache_size(config.state.cache_bytes)
            .create_file(file)
            .map_err(arrow_error)?;
        let mut transaction = database.begin_write().map_err(arrow_error)?;
        transaction
            .set_durability(Durability::None)
            .map_err(arrow_error)?;
        {
            transaction.open_table(TABLE).map_err(arrow_error)?;
        }
        transaction.commit().map_err(arrow_error)?;
        Ok(Self {
            database: Some(database),
            transaction: None,
            path,
            cache_bytes: config.state.cache_bytes,
            entry_limit: (config.memory_limit_bytes / 8).min(1024 * 1024),
            entries: 0,
            logical_bytes: 0,
        })
    }
    fn write(&mut self) -> Result<&WriteTransaction> {
        if self.transaction.is_none() {
            let mut transaction = self
                .database
                .as_ref()
                .unwrap()
                .begin_write()
                .map_err(arrow_error)?;
            transaction
                .set_durability(Durability::None)
                .map_err(arrow_error)?;
            self.transaction = Some(transaction);
        }
        Ok(self.transaction.as_ref().unwrap())
    }
}
fn page(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    prefix: &[u8],
    after: Option<&[u8]>,
    max_entries: usize,
    max_bytes: usize,
) -> Result<StatePage> {
    if max_entries == 0 || max_bytes == 0 {
        return Err(Error::validation("state page needs a positive budget"));
    }
    let lower = after.map_or(Bound::Included(prefix), Bound::Excluded);
    let mut result = StatePage::default();
    let mut bytes = 0;
    for entry in table
        .range::<&[u8]>((lower, Bound::Unbounded))
        .map_err(arrow_error)?
    {
        let (key, value) = entry.map_err(arrow_error)?;
        if !key.value().starts_with(prefix) {
            break;
        }
        let size = key.value().len() + value.value().len();
        if result.entries.len() >= max_entries || bytes + size > max_bytes {
            if result.entries.is_empty() {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "state entry exceeds page budget",
                ));
            }
            result.continuation = result.entries.last().map(|entry| entry.key.clone());
            break;
        }
        bytes += size;
        result.entries.push(StateEntry {
            key: key.value().to_vec(),
            value: value.value().to_vec(),
        });
    }
    Ok(result)
}
impl KeyValueState for DiskState {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let table = self.write()?.open_table(TABLE).map_err(arrow_error)?;
        let value = table
            .get(key)
            .map_err(arrow_error)?
            .map(|value| value.value().to_vec());
        Ok(value)
    }
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if key.len() + value.len() > self.entry_limit {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "disk state entry exceeds per-entry memory budget",
            ));
        }
        let old = {
            let mut table = self.write()?.open_table(TABLE).map_err(arrow_error)?;
            let old = table
                .get(key)
                .map_err(arrow_error)?
                .map(|value| value.value().len() + key.len());
            table.insert(key, value).map_err(arrow_error)?;
            old
        };
        self.entries += u64::from(old.is_none());
        self.logical_bytes =
            self.logical_bytes - old.unwrap_or(0) as u64 + (key.len() + value.len()) as u64;
        Ok(())
    }
    fn remove(&mut self, key: &[u8]) -> Result<()> {
        let old = self
            .write()?
            .open_table(TABLE)
            .map_err(arrow_error)?
            .remove(key)
            .map_err(arrow_error)?
            .map(|value| value.value().len() + key.len());
        if let Some(old) = old {
            self.entries -= 1;
            self.logical_bytes -= old as u64;
        }
        Ok(())
    }
    fn scan(
        &mut self,
        prefix: &[u8],
        after: Option<&[u8]>,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<StatePage> {
        if let Some(transaction) = &self.transaction {
            let table = transaction.open_table(TABLE).map_err(arrow_error)?;
            page(&table, prefix, after, max_entries, max_bytes)
        } else {
            let transaction = self
                .database
                .as_ref()
                .unwrap()
                .begin_read()
                .map_err(arrow_error)?;
            let table = transaction.open_table(TABLE).map_err(arrow_error)?;
            page(&table, prefix, after, max_entries, max_bytes)
        }
    }
    fn finish_batch(&mut self) -> Result<()> {
        if let Some(transaction) = self.transaction.take() {
            transaction.commit().map_err(arrow_error)?;
        }
        Ok(())
    }
    fn stats(&self) -> Result<StateStats> {
        Ok(StateStats {
            entries: self.entries,
            logical_bytes: self.logical_bytes,
            disk_bytes: self.path.metadata().map_err(arrow_error)?.len(),
            cache_bytes: self.cache_bytes,
        })
    }
}
impl Drop for DiskState {
    fn drop(&mut self) {
        self.transaction.take();
        self.database.take();
        let _ = fs::remove_file(&self.path);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateSnapshot {
    pub version: u32,
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub entries: u64,
    pub logical_bytes: u64,
}
impl StateSnapshot {
    /// Check one immutable artifact inside its lineage without importing any
    /// other participant's state. Hashing observes task cancellation.
    pub fn verify_file(&self, directory: &Path, control: &dyn ExecutionControl) -> Result<()> {
        check_cancel(control)?;
        let root = fs::canonicalize(directory).map_err(arrow_error)?;
        let path = fs::canonicalize(&self.path).map_err(arrow_error)?;
        if self.version != 1
            || path != Path::new(&self.path)
            || !path.starts_with(root)
            || fs::metadata(&path).map_err(arrow_error)?.len() != self.bytes
            || hash_file(&path, control)? != self.sha256
        {
            return Err(Error::validation(
                "immutable state version, path, size or checksum mismatch",
            ));
        }
        Ok(())
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryWire {
    key: Vec<u8>,
    value: Vec<u8>,
}
fn check_cancel(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        return Err(Error::new(ErrorCode::Cancelled, "state transfer cancelled"));
    }
    Ok(())
}
fn hash_file(path: &Path, control: &dyn ExecutionControl) -> Result<String> {
    let mut file = File::open(path).map_err(arrow_error)?;
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 65536];
    loop {
        check_cancel(control)?;
        let n = file.read(&mut buffer).map_err(arrow_error)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

pub fn export(
    state: &mut dyn KeyValueState,
    directory: &Path,
    id: u64,
    page_bytes: usize,
    control: &dyn ExecutionControl,
) -> Result<StateSnapshot> {
    check_cancel(control)?;
    state.finish_batch()?;
    let pending = directory.join(format!(
        ".state-{id:020}-{}-{}.pending",
        std::process::id(),
        storage::now()
    ));
    let result = (|| {
        let mut writer = BufWriter::new(
            File::options()
                .create_new(true)
                .write(true)
                .open(&pending)
                .map_err(arrow_error)?,
        );
        let mut after = None;
        let mut entries = 0;
        let mut logical_bytes = 0;
        loop {
            check_cancel(control)?;
            let page = state.scan(&[], after.as_deref(), 256, page_bytes)?;
            for entry in page.entries {
                logical_bytes += (entry.key.len() + entry.value.len()) as u64;
                serde_json::to_writer(
                    &mut writer,
                    &EntryWire {
                        key: entry.key,
                        value: entry.value,
                    },
                )
                .map_err(arrow_error)?;
                writer.write_all(b"\n").map_err(arrow_error)?;
                entries += 1;
            }
            after = page.continuation;
            if after.is_none() {
                break;
            }
        }
        writer.flush().map_err(arrow_error)?;
        writer.get_ref().sync_all().map_err(arrow_error)?;
        drop(writer);
        let sha256 = hash_file(&pending, control)?;
        let path = directory.join(format!("state-{id:020}-{sha256}.jsonl"));
        if let Err(error) = fs::hard_link(&pending, &path)
            && (error.kind() != std::io::ErrorKind::AlreadyExists
                || storage::hash_file(&path)? != sha256)
        {
            return Err(arrow_error(error));
        }
        File::open(directory)
            .and_then(|file| file.sync_all())
            .map_err(arrow_error)?;
        Ok(StateSnapshot {
            version: 1,
            path: fs::canonicalize(&path)
                .map_err(arrow_error)?
                .to_string_lossy()
                .into_owned(),
            sha256,
            bytes: path.metadata().map_err(arrow_error)?.len(),
            entries,
            logical_bytes,
        })
    })();
    let _ = fs::remove_file(pending);
    result
}
pub fn import(
    state: &mut dyn KeyValueState,
    snapshot: &StateSnapshot,
    entry_limit: usize,
    control: &dyn ExecutionControl,
) -> Result<()> {
    check_cancel(control)?;
    if snapshot.version != 1
        || Path::new(&snapshot.path)
            .metadata()
            .map_err(arrow_error)?
            .len()
            != snapshot.bytes
        || hash_file(Path::new(&snapshot.path), control)? != snapshot.sha256
    {
        return Err(Error::validation(
            "disk state snapshot version, size or checksum mismatch",
        ));
    }
    let mut reader = BufReader::new(File::open(&snapshot.path).map_err(arrow_error)?);
    let mut previous = None;
    let mut entries = 0;
    let mut logical_bytes = 0;
    loop {
        check_cancel(control)?;
        let mut line = Vec::new();
        let n = reader
            .by_ref()
            .take(entry_limit as u64 * 5 + 1024)
            .read_until(b'\n', &mut line)
            .map_err(arrow_error)?;
        if n == 0 {
            break;
        }
        if line.last() != Some(&b'\n') {
            return Err(Error::validation(
                "oversized or incomplete disk state record",
            ));
        }
        let entry: EntryWire = serde_json::from_slice(&line).map_err(arrow_error)?;
        if entry.key.len() + entry.value.len() > entry_limit
            || previous
                .as_ref()
                .is_some_and(|previous: &Vec<u8>| previous >= &entry.key)
        {
            return Err(Error::validation(
                "invalid disk state entry size or ordering",
            ));
        }
        logical_bytes += (entry.key.len() + entry.value.len()) as u64;
        state.put(&entry.key, &entry.value)?;
        previous = Some(entry.key);
        entries += 1;
        if entries % 256 == 0 {
            state.finish_batch()?;
        }
    }
    state.finish_batch()?;
    if entries != snapshot.entries || logical_bytes != snapshot.logical_bytes {
        return Err(Error::validation("disk state snapshot count mismatch"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Control(bool);
    impl ExecutionControl for Control {
        fn cancelled(&self) -> bool {
            self.0
        }
    }
    fn config() -> SessionConfig {
        SessionConfig {
            memory_limit_bytes: 4 * 1024 * 1024,
            state: StateConfig {
                backend: StateBackend::Disk,
                ..StateConfig::default()
            },
            ..SessionConfig::default()
        }
    }
    #[test]
    fn state_port_reads_own_writes_and_pages_across_deleted_keys() {
        let mut state = DiskState::open(&config(), None).unwrap();
        for n in 0..1000 {
            state.put(format!("a{n:04}").as_bytes(), b"value").unwrap();
        }
        state.put(b"outside", b"kept").unwrap();
        assert_eq!(state.get(b"a0007").unwrap(), Some(b"value".to_vec()));
        state.finish_batch().unwrap();
        let mut after = None;
        let mut seen = vec![];
        loop {
            let page = state.scan(b"a", after.as_deref(), 13, 100).unwrap();
            for entry in page.entries {
                seen.push(String::from_utf8(entry.key.clone()).unwrap());
                state.remove(&entry.key).unwrap();
            }
            state.finish_batch().unwrap();
            after = page.continuation;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(
            seen,
            (0..1000).map(|n| format!("a{n:04}")).collect::<Vec<_>>()
        );
        assert_eq!(state.stats().unwrap().entries, 1);
        assert_eq!(state.get(b"outside").unwrap(), Some(b"kept".to_vec()));
    }
    #[test]
    fn portable_snapshot_is_fixed_before_later_working_mutations() {
        let mut state = DiskState::open(&config(), None).unwrap();
        state.put(b"key", b"before").unwrap();
        let path = state.path.with_extension("snapshots");
        fs::create_dir_all(&path).unwrap();
        let snapshot = export(&mut state, &path, 1, 1024, &Control(false)).unwrap();
        state.put(b"key", b"after").unwrap();
        state.put(b"new", b"uncheckpointed").unwrap();
        state.finish_batch().unwrap();
        let mut restored = DiskState::open(&config(), None).unwrap();
        import(&mut restored, &snapshot, 1024, &Control(false)).unwrap();
        assert_eq!(restored.get(b"key").unwrap(), Some(b"before".to_vec()));
        assert_eq!(restored.get(b"new").unwrap(), None);
        assert_eq!(restored.stats().unwrap().logical_bytes, 9);
        fs::write(&snapshot.path, b"corrupt").unwrap();
        let mut rejected = DiskState::open(&config(), None).unwrap();
        assert!(import(&mut rejected, &snapshot, 1024, &Control(false)).is_err());
        assert_eq!(rejected.stats().unwrap().entries, 0);
        fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn state_entry_budget_rejects_oversized_values_before_mutation() {
        let mut invalid = config();
        invalid.state.cache_bytes = invalid.memory_limit_bytes;
        assert!(DiskState::open(&invalid, None).is_err());
        let mut state = DiskState::open(&config(), None).unwrap();
        state.put(b"key", b"value").unwrap();
        assert_eq!(
            state.put(b"large", &vec![0; 1024 * 1024]).unwrap_err().code,
            ErrorCode::ResourceExhausted
        );
        assert_eq!(state.stats().unwrap().entries, 1);
        assert_eq!(state.get(b"large").unwrap(), None);
        assert!(state.scan(b"key", None, 1, 2).is_err());
    }
    #[test]
    fn cancelled_state_export_publishes_no_recovery_file() {
        let mut state = DiskState::open(&config(), None).unwrap();
        state.put(b"key", b"value").unwrap();
        let path = state.path.with_extension("cancelled-snapshot");
        fs::create_dir_all(&path).unwrap();
        assert_eq!(
            export(&mut state, &path, 1, 1024, &Control(true))
                .unwrap_err()
                .code,
            ErrorCode::Cancelled
        );
        assert_eq!(fs::read_dir(&path).unwrap().count(), 0);
        assert_eq!(state.get(b"key").unwrap(), Some(b"value".to_vec()));
        fs::remove_dir_all(path).unwrap();
    }
}
