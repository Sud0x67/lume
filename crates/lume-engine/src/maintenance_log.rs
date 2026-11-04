//! Strict immutable maintenance facts and recovery-namespace ownership.
use crate::{columnar::arrow_error, storage};
use lume_application::SavepointDisposal;
use lume_core::*;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{fs, path::Path};
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Candidate {
    pub name: String,
    pub sha256: String,
    pub bytes: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Intent {
    pub key: String,
    pub directory: String,
    pub target: String,
    pub checkpoint_id: u64,
    pub manifest_sha256: String,
    pub manifest_bytes: u64,
    pub kind: String,
    pub candidates: Vec<Candidate>,
    pub protected: Vec<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Receipt {
    pub intent_sha256: String,
    pub key: String,
    pub location: String,
    pub checkpoint_id: u64,
    pub completed_at: u64,
    pub reclaimed_files: u64,
    pub reclaimed_bytes: u64,
    pub retained_files: Vec<String>,
}
impl From<Receipt> for SavepointDisposal {
    fn from(r: Receipt) -> Self {
        Self {
            key: r.key,
            location: r.location,
            checkpoint_id: r.checkpoint_id,
            completed_at: r.completed_at,
            reclaimed_files: r.reclaimed_files,
            reclaimed_bytes: r.reclaimed_bytes,
            retained_files: r.retained_files,
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    payload: String,
}
pub(crate) fn hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(crate) fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > 200 || !key.bytes().all(|b| (33..=126).contains(&b)) {
        Err(Error::validation(
            "disposal key must contain 1..200 printable ASCII bytes",
        ))
    } else {
        Ok(())
    }
}
pub(crate) fn recovery_file(name: &str) -> bool {
    ["state-", "kafka-journal-"].iter().any(|prefix| {
        let Some(body) = name
            .strip_prefix(prefix)
            .and_then(|n| n.strip_suffix(".jsonl"))
        else {
            return false;
        };
        let Some((id, hash)) = body.split_once('-') else {
            return false;
        };
        id.len() == 20 && id.bytes().all(|b| b.is_ascii_digit()) && hex(hash)
    })
}
pub(crate) fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let meta = fs::symlink_metadata(path).map_err(arrow_error)?;
    if !meta.is_file() || meta.len() > 2 * 1024 * 1024 {
        return Err(Error::validation("invalid checkpoint maintenance log file"));
    }
    let e: Envelope =
        serde_json::from_slice(&fs::read(path).map_err(arrow_error)?).map_err(arrow_error)?;
    if e.version != 1 || storage::hash_bytes(e.payload.as_bytes()) != e.sha256 {
        return Err(Error::validation(
            "checkpoint maintenance log version or checksum mismatch",
        ));
    }
    serde_json::from_str(&e.payload).map_err(arrow_error)
}
pub(crate) fn write<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let payload = serde_json::to_string(value).map_err(arrow_error)?;
    let bytes = serde_json::to_vec(&Envelope {
        version: 1,
        sha256: storage::hash_bytes(payload.as_bytes()),
        payload,
    })
    .map_err(arrow_error)?;
    if bytes.len() > 2 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "checkpoint maintenance log exceeds limit",
        ));
    }
    storage::atomic_publish(path, &bytes)
}
pub(crate) fn digest<T: Serialize>(v: &T) -> Result<String> {
    Ok(storage::hash_bytes(
        &serde_json::to_vec(v).map_err(arrow_error)?,
    ))
}
impl Intent {
    pub fn validate(&self, directory: &Path, hash: &str) -> Result<()> {
        validate_key(&self.key)?;
        if !hex(hash)
            || storage::hash_bytes(self.key.as_bytes()) != hash
            || self.directory != directory.to_string_lossy()
            || self.target != format!("checkpoint-{:020}.json", self.checkpoint_id)
            || !hex(&self.manifest_sha256)
            || self.manifest_bytes == 0
            || !matches!(self.kind.as_str(), "savepoint" | "stop")
            || self.candidates.len() > 2
            || self.protected.len() > 4096
        {
            return Err(Error::validation("invalid savepoint disposal intent"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for c in &self.candidates {
            if !recovery_file(&c.name)
                || !hex(&c.sha256)
                || !c.name.ends_with(&format!("-{}.jsonl", c.sha256))
                || !seen.insert(&c.name)
            {
                return Err(Error::validation(
                    "invalid savepoint disposal recovery file",
                ));
            }
        }
        if self
            .protected
            .iter()
            .any(|n| Path::new(n).file_name().and_then(|n| n.to_str()) != Some(n.as_str()))
        {
            return Err(Error::validation("invalid protected maintenance path"));
        }
        Ok(())
    }
}
pub(crate) fn intents(directory: &Path) -> Result<Vec<(String, Intent)>> {
    let mut all = vec![];
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(hash) = name
            .strip_prefix("savepoint-disposal-")
            .and_then(|n| n.strip_suffix(".intent.json"))
        {
            let intent: Intent = read(&entry.path())?;
            intent.validate(directory, hash)?;
            all.push((hash.to_owned(), intent));
            if all.len() > 4096 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "checkpoint disposal journal exceeds capacity",
                ));
            }
        }
    }
    Ok(all)
}

/// Only this key's storage::atomic_publish scratch names, under the lineage
/// lease. Unknown names, links and any Source/output references are preserved.
pub(crate) fn clear_pending(
    directory: &Path,
    hash: &str,
    protected: &std::collections::BTreeSet<std::ffi::OsString>,
) -> Result<()> {
    if !hex(hash) {
        return Err(Error::validation("invalid maintenance pending owner"));
    }
    let prefixes = [
        format!(".savepoint-disposal-{hash}.intent.json.pending-"),
        format!(".savepoint-disposal-{hash}.complete.json.pending-"),
    ];
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name();
        let Some(text) = name.to_str() else { continue };
        let owned = prefixes
            .iter()
            .filter_map(|p| text.strip_prefix(p))
            .any(|s| {
                s.split_once('-').is_some_and(|(pid, at)| {
                    !pid.is_empty()
                        && !at.is_empty()
                        && pid.bytes().all(|b| b.is_ascii_digit())
                        && at.bytes().all(|b| b.is_ascii_digit())
                })
            });
        if owned && !protected.contains(&name) && entry.file_type().map_err(arrow_error)?.is_file()
        {
            fs::remove_file(entry.path()).map_err(arrow_error)?;
        }
    }
    fs::File::open(directory)
        .and_then(|f| f.sync_all())
        .map_err(arrow_error)
}
