//! Only the incoming tree shares frame bytes through the producer group.
//! Other roots keep the temporary-file defaults, including private uploads.
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::Path;

pub(super) fn prepare_directory(root: &Path, leaf: &Path) -> Result<Option<u32>, super::Error> {
    let (mut at, group) = match std::fs::metadata(root) {
        Ok(meta) if meta.mode() & 0o2020 == 0o2020 => {
            return Err(super::Error::Permissions(
                "producer access requires a store root without group write access".into(),
            ));
        }
        // A daemon-owned store keeps its segments private. Its read-only
        // incoming parent names the group that owns the writable frame tree.
        Ok(meta) if meta.is_dir() && meta.mode() & 0o7777 == 0o2750 => {
            let path = root.join("incoming");
            let incoming = std::fs::symlink_metadata(&path).map_err(super::Error::Storage)?;
            if !incoming.is_dir() || incoming.mode() & 0o7777 != 0o2750 {
                return Err(super::Error::Permissions(
                    "producer incoming directory requires configured group mode 2750".into(),
                ));
            }
            (path, incoming.gid())
        }
        Ok(_) => {
            std::fs::create_dir_all(leaf).map_err(super::Error::Storage)?;
            return Ok(None);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(leaf).map_err(super::Error::Storage)?;
            return Ok(None);
        }
        Err(e) => return Err(super::Error::Storage(e)),
    };
    for component in leaf
        .strip_prefix(&at)
        .map_err(|e| {
            super::Error::Invalid(format!(
                "producer frame directory leaves the store root: {e}"
            ))
        })?
        .components()
    {
        if !matches!(component, std::path::Component::Normal(_)) {
            return Err("producer frame directory leaves the store root".into());
        }
        at.push(component);
        let created = match std::fs::DirBuilder::new().mode(0o2770).create(&at) {
            Ok(()) => true,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
            Err(e) => return Err(super::Error::Storage(e)),
        };
        let meta = std::fs::symlink_metadata(&at).map_err(super::Error::Storage)?;
        if !meta.is_dir() || meta.gid() != group {
            return Err(super::Error::Permissions(
                "producer frame directory does not belong to the producer group".into(),
            ));
        }
        if created {
            // Override a restrictive caller umask only for this newly created
            // managed directory. Never adopt or chmod an existing private tree.
            std::fs::File::open(&at)
                .and_then(|dir| dir.set_permissions(std::fs::Permissions::from_mode(0o2770)))
                .map_err(super::Error::Storage)?;
        } else if meta.mode() & 0o7777 != 0o2770 {
            return Err(super::Error::Permissions(
                "producer frame directory requires configured group mode 2770".into(),
            ));
        }
    }
    Ok(Some(group))
}

pub(super) fn share_completed_file(
    file: &std::fs::File,
    group: Option<u32>,
) -> Result<(), super::Error> {
    if let Some(group) = group {
        if file.metadata().map_err(super::Error::Storage)?.gid() != group {
            return Err(super::Error::Permissions(
                "producer frame file does not belong to the producer group".into(),
            ));
        }
        // The receiver reads a verified copy and unlinks roles through the
        // shared directory. It does not need to write the sender's inode.
        file.set_permissions(std::fs::Permissions::from_mode(0o640))
            .map_err(super::Error::Storage)?;
    }
    Ok(())
}

pub(super) fn check_existing_file(path: &Path, group: Option<u32>) -> Result<(), super::Error> {
    if let Some(group) = group {
        match std::fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() && meta.gid() == group && meta.mode() & 0o7777 == 0o640 => {}
            Ok(_) => {
                return Err(super::Error::Permissions(
                    "existing producer frame file requires configured group mode 0640".into(),
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(super::Error::Storage(e)),
        }
    }
    Ok(())
}
