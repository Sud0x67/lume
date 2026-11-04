//! Durable provenance for a recoverable file Sink's private staging directory.
//! The caller owns the lineage writer lease. Shared output roots are not swept.
use crate::{columnar::arrow_error, maintenance_log};
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
};

const OWNER: &str = "file-sink-staging.json";
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Owner {
    lineage: String,
    root: String,
    id: String,
}
impl Owner {
    pub fn load(directory: &Path) -> Result<Option<Self>> {
        let directory = fs::canonicalize(directory).map_err(arrow_error)?;
        let path = directory.join(OWNER);
        if !path.try_exists().map_err(arrow_error)? {
            return Ok(None);
        }
        let owner: Self = maintenance_log::read(&path)?;
        if owner.lineage != directory.to_string_lossy()
            || !Path::new(&owner.root).is_absolute()
            || owner.id.len() != 32
            || !owner
                .id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::validation("invalid file Sink staging ownership"));
        }
        Ok(Some(owner))
    }
    pub fn stage(&self) -> PathBuf {
        Path::new(&self.root).join(format!(".lume-staging-{}", self.id))
    }
    pub fn validate_root(&self) -> Result<()> {
        let path = Path::new(&self.root);
        if !fs::symlink_metadata(path).map_err(arrow_error)?.is_dir()
            || fs::canonicalize(path).map_err(arrow_error)? != path
        {
            return Err(Error::validation("file Sink staging root was redirected"));
        }
        Ok(())
    }
    pub fn existing_stage(&self) -> Result<Option<PathBuf>> {
        self.validate_root()?;
        let stage = self.stage();
        match fs::symlink_metadata(&stage) {
            Ok(meta)
                if meta.is_dir() && fs::canonicalize(&stage).map_err(arrow_error)? == stage =>
            {
                Ok(Some(stage))
            }
            Ok(_) => Err(Error::validation(
                "file Sink staging directory was redirected",
            )),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(arrow_error(e)),
        }
    }
}
pub(crate) fn open(directory: &Path, root: &Path) -> Result<PathBuf> {
    let directory = fs::canonicalize(directory).map_err(arrow_error)?;
    let root = fs::canonicalize(root).map_err(arrow_error)?;
    let owner = match Owner::load(&directory)? {
        Some(owner) => {
            if Path::new(&owner.root) != root {
                return Err(Error::validation(
                    "file Sink staging belongs to another output root",
                ));
            }
            owner
        }
        None => {
            let mut id = [0u8; 16];
            getrandom::fill(&mut id).map_err(arrow_error)?;
            let owner = Owner {
                lineage: directory.to_string_lossy().into_owned(),
                root: root.to_string_lossy().into_owned(),
                id: format!("{:032x}", u128::from_le_bytes(id)),
            };
            maintenance_log::write(&directory.join(OWNER), &owner)?;
            owner
        }
    };
    // Also finish an ownership publication interrupted after link but before sync.
    fs::File::open(&directory)
        .and_then(|f| f.sync_all())
        .map_err(arrow_error)?;
    if owner.existing_stage()?.is_none() {
        fs::create_dir(owner.stage()).map_err(arrow_error)?;
        fs::File::open(&root)
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
    }
    Ok(owner.stage())
}
pub(crate) fn pending_name(name: &str) -> bool {
    let Some((pid, time)) = name
        .strip_prefix(".pending-")
        .and_then(|s| s.split_once('-'))
    else {
        return false;
    };
    pid.parse::<u32>()
        .is_ok_and(|n| n > 0 && n.to_string() == pid)
        && time
            .parse::<u128>()
            .is_ok_and(|n| n > 0 && n.to_string() == time)
}
