use super::*;

#[devkit::test]
fn a_copy_is_verified_by_its_bytes() {
    let dir = std::env::temp_dir().join(format!("sinex-verified-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let p = dir.join("a");
    std::fs::write(&p, b"abc").unwrap();
    let name = format!("blake3:{}", blake3::hash(b"abc").to_hex());
    assert!(verified(&p, 3, &name));
    assert!(!verified(&p, 4, &name));
    std::fs::write(&p, b"abd").unwrap();
    assert!(!verified(&p, 3, &name));
    assert!(!verified(&dir.join("missing"), 3, &name));
    std::fs::remove_dir_all(&dir).unwrap();
}
