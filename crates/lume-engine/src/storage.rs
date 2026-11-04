//! Shared local persistence primitives; independent of checkpoint coordination.
use crate::columnar::arrow_error;
use lume_core::*;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub fn hash_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub fn hash_file(path: &Path) -> Result<String> {
    let mut file = File::open(path).map_err(arrow_error)?;
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 65536];
    loop {
        let n = file.read(&mut buffer).map_err(arrow_error)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
pub fn atomic_publish(path: &Path, bytes: &[u8]) -> Result<()> {
    let name = path
        .file_name()
        .ok_or_else(|| Error::validation("missing file name"))?
        .to_string_lossy();
    let pending = path.with_file_name(format!(".{name}.pending-{}-{}", std::process::id(), now()));
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .open(&pending)
        .map_err(arrow_error)?;
    let result = (|| {
        file.write_all(bytes).map_err(arrow_error)?;
        file.sync_all().map_err(arrow_error)?;
        fs::hard_link(&pending, path).map_err(arrow_error)?;
        File::open(path.parent().unwrap())
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
        Ok(())
    })();
    let _ = fs::remove_file(&pending);
    result
}

pub fn local_path(uri: &str) -> Result<PathBuf> {
    if let Some(v) = uri.strip_prefix("file://") {
        if !v.starts_with('/') {
            return Err(Error::validation("file URI must have absolute path"));
        }
        return Ok(PathBuf::from(v));
    }
    if uri.contains("://") {
        return Err(Error::unsupported("only local file paths are available"));
    }
    Ok(PathBuf::from(uri))
}
