//! Startup refusals that a supervisor must not retry exit with their own
//! status, which the NixOS module lists in `RestartPreventExitStatus`.
use sqlx::Connection;
use std::process::Command;

#[devkit::test]
async fn an_older_schema_exits_78() {
    let db = devkit::pg::test_database().expect("run through `xtask test`");
    let url = db.url(None);
    let mut conn = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(
        "UPDATE sinex_schema.applied SET version = version - 1
         WHERE version = (SELECT max(version) FROM sinex_schema.applied)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .args(["admin", "schema", "--database", &url])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(78), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("sinexd admin upgrade"),
        "{output:?}"
    );
}

#[devkit::test]
async fn a_segment_this_database_cannot_claim_exits_65_and_keeps_its_bytes() {
    let db = devkit::pg::test_database().expect("run through `xtask test`");
    let url = db.url(None);
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let segment = store.join("segments/current.hb");
    std::fs::create_dir_all(segment.parent().unwrap()).unwrap();
    std::fs::write(&segment, b"bytes written for another database").unwrap();
    let history = dir.path().join("zsh_history");
    std::fs::write(&history, ": 1700000000:0;true\n").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .args([
            "admin",
            "stage",
            "--deadline",
            "none",
            "--host",
            "test-host",
        ])
        .arg(&history)
        .args(["--database", &url, "--store"])
        .arg(&store)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(65), "{output:?}");
    assert_eq!(
        std::fs::read(&segment).unwrap(),
        b"bytes written for another database"
    );
}
