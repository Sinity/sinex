use super::*;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

const BODY: &[u8] = b"protected synthetic producer bytes";

fn blob() -> String {
    format!("blake3:{}", blake3::hash(BODY).to_hex())
}

fn write_all_frames(root: &Path, producer: &str) {
    write(root, producer, "frame", &blob(), BODY.len() as u64, BODY).unwrap();
}

fn file(root: &Path, producer: &str) -> std::path::PathBuf {
    directory(root, producer, "frame").join(&blob()[7..])
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().mode() & 0o7777
}

fn producer_store() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    let incoming = root.path().join("incoming");
    let parents = incoming.join("producers");
    std::fs::create_dir_all(&parents).unwrap();
    for (path, mode) in [
        (root.path(), 0o2750),
        (&incoming, 0o2750),
        (&parents, 0o2770),
    ] {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }
    root
}

#[devkit::test]
fn configured_group_files_are_readable_without_writable_sender_inodes() {
    let root = producer_store();
    write_all_frames(root.path(), "node");
    let path = file(root.path(), "node");
    assert_eq!(mode(&path), 0o640);
    assert_eq!(
        std::fs::metadata(path).unwrap().gid(),
        std::fs::metadata(root.path().join("incoming"))
            .unwrap()
            .gid()
    );
    assert_eq!(mode(&directory(root.path(), "node", "frame")), 0o2770);
}

#[devkit::test]
fn private_roots_keep_private_files_and_existing_directories_are_not_adopted() {
    let root = tempfile::tempdir().unwrap();
    write_all_frames(root.path(), "node");
    assert_eq!(mode(&file(root.path(), "node")), 0o600);
    let upload = format!("blake3:{}", blake3::hash(b"upload").to_hex());
    let (descriptor, bytes) = super::encoding(root.path(), b"upload");
    assert!(receive(root.path(), "remote", "frame", &descriptor, 0, &bytes).unwrap());
    assert_eq!(
        mode(&directory(root.path(), "remote", "frame").join(&upload[7..])),
        0o600
    );
    let shared = producer_store();
    let private = shared.path().join("incoming");
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(matches!(
        write(
            shared.path(),
            "node",
            "frame",
            &blob(),
            BODY.len() as u64,
            BODY
        ),
        Err(Error::Permissions(_))
    ));
    assert_eq!(mode(&private), 0o700);
}

#[devkit::test]
fn existing_private_frame_files_are_refused_without_changing_their_bytes_or_modes() {
    let root = producer_store();
    write_all_frames(root.path(), "node");
    let path = file(root.path(), "node");
    let original = std::fs::read(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        write(
            root.path(),
            "node",
            "frame",
            &blob(),
            BODY.len() as u64,
            BODY
        ),
        Err(Error::Permissions(_))
    ));
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(mode(&path), 0o600);
}

#[devkit::test]
fn a_group_writable_store_root_cannot_publish_frames() {
    let root = producer_store();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o2770)).unwrap();
    assert!(matches!(
        write(
            root.path(),
            "node",
            "frame",
            &blob(),
            BODY.len() as u64,
            BODY
        ),
        Err(Error::Permissions(_))
    ));
    assert!(!directory(root.path(), "node", "frame").exists());
}
