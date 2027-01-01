//! Authored materials used by both the source drain and the daemon replay.
use serde_json::json;
use std::path::{Path, PathBuf};
pub(super) const HOST: &str = "golden-host";

pub(super) fn cases_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../sinex-sources/tests/sources/golden")
}

pub(super) fn manifest_of(dir: &Path) -> sinex_model::Manifest {
    match std::fs::read(dir.join("manifest.json")) {
        Ok(raw) => serde_json::from_slice(&raw).expect("manifest.json is JSON"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            sinex_model::Manifest::from_json(json!({ "path": "input" }))
        }
        Err(error) => panic!("{}: {error}", dir.display()),
    }
}

pub(super) fn entries(root: &Path) -> std::io::Result<Vec<std::fs::DirEntry>> {
    let entries = std::fs::read_dir(root)?.collect::<std::io::Result<Vec<_>>>()?;
    if entries.is_empty() {
        return Err(std::io::Error::other(format!(
            "no golden cases in {}",
            root.display()
        )));
    }
    Ok(entries)
}
