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
    let dir = crate::support::scenario_dir();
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

/// `sinexd run` against `store`, waiting for it to exit on its own.
fn run_daemon(url: &str, store: &std::path::Path) -> std::process::Output {
    let nats = devkit::nats::test_nats().expect("run through `xtask test`");
    let dir = crate::support::scenario_dir();
    let tokens = dir.path().join("tokens");
    std::fs::create_dir(&tokens).unwrap();
    Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .args(["run", "--database", url, "--store"])
        .arg(store)
        .args(["--confirmed-mib", "8"])
        .args(["--nats", nats.url(), "--subject-root", nats.prefix()])
        .args(["--host", "test-host", "--tokens"])
        .arg(&tokens)
        .arg("--socket")
        .arg(dir.path().join("api.sock"))
        .output()
        .unwrap()
}

#[devkit::test]
async fn the_daemon_exits_78_on_an_older_schema() {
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
    let dir = crate::support::scenario_dir();
    let output = run_daemon(&url, &dir.path().join("store"));
    assert_eq!(output.status.code(), Some(78), "{output:?}");
}

#[devkit::test]
async fn the_daemon_exits_65_on_a_segment_its_database_cannot_claim() {
    let db = devkit::pg::test_database().expect("run through `xtask test`");
    let url = db.url(None);
    let dir = crate::support::scenario_dir();
    let store = dir.path().join("store");
    let segment = store.join("segments/current.hb");
    std::fs::create_dir_all(segment.parent().unwrap()).unwrap();
    std::fs::write(&segment, b"bytes written for another database").unwrap();
    let output = run_daemon(&url, &store);
    assert_eq!(output.status.code(), Some(65), "{output:?}");
    assert_eq!(
        std::fs::read(&segment).unwrap(),
        b"bytes written for another database"
    );
}
