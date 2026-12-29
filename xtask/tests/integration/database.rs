use devkit::pg::{ClusterOptions, Server};
use std::process::Command;

#[test]
fn readiness_survives_an_unbuildable_schema_tool() {
    // The socket below it must fit the 107 bytes of a Unix socket path,
    // which a job's scratch directory can exceed.
    let dir = tempfile::tempdir_in("/dev/shm").unwrap();
    let root = dir.path();
    let server = Server::start(&ClusterOptions::default()).unwrap();
    std::fs::create_dir(root.join("devkit")).unwrap();
    std::os::unix::fs::symlink(server.socket(), root.join("devkit/pg")).unwrap();
    std::fs::write(root.join("Cargo.toml"), "invalid manifest").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(["db", "ready"])
        .env("XDG_RUNTIME_DIR", root)
        .current_dir(root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
