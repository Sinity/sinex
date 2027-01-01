use super::*;

#[devkit::test]
fn the_plan_reads_only_the_archive_files() {
    let dir = tempfile::tempdir().unwrap();
    for name in [
        "comments.jsonl",
        "submissions.jsonl",
        "README.md",
        "GDPR-DELTA.md",
    ] {
        std::fs::write(dir.path().join(name), "").unwrap();
    }
    let plan = FORMAT
        .plan(dir.path(), &sinex_source_core::binding::Settings::default())
        .unwrap();
    assert_eq!(plan.len(), 2);
}
