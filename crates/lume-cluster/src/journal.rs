//! File primitives shared by durable adapters; no lifecycle/scheduling rules.
use lume_core::*;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};
pub(crate) fn io(error: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, error.to_string())
}
pub(crate) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}
pub(crate) fn regular(path: &Path, directory: bool) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(io)?;
    if metadata.file_type().is_symlink()
        || (directory && !metadata.is_dir())
        || (!directory && !metadata.is_file())
    {
        return Err(Error::validation(
            "journal requires regular files and directories",
        ));
    }
    Ok(())
}
pub(crate) fn root_lease(root: &Path, name: &str) -> Result<(PathBuf, File)> {
    fs::create_dir_all(root).map_err(io)?;
    let root = fs::canonicalize(root).map_err(io)?;
    let path = root.join(name);
    if path.exists() {
        regular(&path, false)?;
    }
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
        .map_err(io)?;
    file.try_lock().map_err(|e| {
        Error::new(
            ErrorCode::Conflict,
            format!("Coordinator already owns {}: {e}", root.display()),
        )
    })?;
    Ok((root, file))
}
pub(crate) fn read(path: &Path, limit: u64) -> Result<Vec<u8>> {
    regular(path, false)?;
    let mut bytes = vec![];
    File::open(path)
        .map_err(io)?
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(io)?;
    if bytes.len() as u64 > limit {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "journal exceeds decode limit",
        ));
    }
    Ok(bytes)
}
pub(crate) fn replace(directory: &Path, name: &str, bytes: &[u8], sequence: u64) -> Result<()> {
    fs::create_dir_all(directory).map_err(io)?;
    regular(directory, true)?;
    let temporary = directory.join(format!(".{name}-{}-{sequence}.tmp", std::process::id()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)
            .map_err(io)?;
        file.write_all(bytes).map_err(io)?;
        file.sync_all().map_err(io)?;
        fs::rename(&temporary, directory.join(name)).map_err(io)?;
        File::open(directory)
            .and_then(|d| d.sync_all())
            .map_err(io)?;
        File::open(
            directory
                .parent()
                .ok_or_else(|| Error::validation("journal directory has no parent"))?,
        )
        .and_then(|d| d.sync_all())
        .map_err(io)
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}
pub(crate) fn endpoint(url: &str) -> Result<()> {
    let url = reqwest::Url::parse(url).map_err(io)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(Error::validation(
            "journal endpoint must be an HTTP(S) origin",
        ));
    }
    Ok(())
}
