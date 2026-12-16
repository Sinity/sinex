use super::*;
use std::io::Read;
use std::os::unix::fs::symlink;

#[devkit::test]
fn opened_input_survives_a_rename_and_a_new_open_refuses_the_link() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let inner = root.join("inner");
    std::fs::create_dir(&inner).unwrap();
    let path = inner.join("data");
    std::fs::write(&path, b"selected").unwrap();
    let access = InputAccess::within(vec![root.clone()]);
    let mut selected = access.open(&path).unwrap();
    std::fs::rename(&inner, root.join("original")).unwrap();
    symlink(root.join("original"), &inner).unwrap();
    let mut bytes = Vec::new();
    selected.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"selected");
    assert!(access.open(&path).is_err());
    assert!(access.metadata(&path).is_err());
    assert_eq!(
        InputAccess::Local
            .open(&path)
            .unwrap()
            .metadata()
            .unwrap()
            .len(),
        8
    );
}

#[devkit::test]
fn a_file_root_does_not_authorize_its_siblings() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    let file = root.join("first");
    let second = root.join("second");
    std::fs::write(&file, b"a").unwrap();
    std::fs::write(&second, b"b").unwrap();
    let access = InputAccess::within(vec![file.clone()]);
    assert!(access.open(&file).is_ok());
    assert!(access.open(&second).is_err());
    assert!(InputAccess::within(vec![]).open(&file).is_err());
    assert!(
        InputAccess::within(vec![root.clone()])
            .open(&root.join("../other"))
            .is_err()
    );
}
