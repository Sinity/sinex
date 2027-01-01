use serde_json::{Value, json};

#[devkit::test]
fn status_reports_capture_backlog_when_the_daemon_is_unreachable() {
    let root = std::env::temp_dir().join(format!("capture-health-{}", std::process::id()));
    let state = root.join("sinex-session");
    std::fs::create_dir_all(state.join("positions")).unwrap();
    std::fs::write(root.join("token"), b"synthetic-token").unwrap();
    let report = json!({"observed_at":"2026-01-01T00:00:00Z", "spools":[{"binding":"synthetic", "unpublished":{"bytes":42,"frames":2}}]});
    std::fs::write(
        state.join("health.json"),
        serde_json::to_vec(&report).unwrap(),
    )
    .unwrap();
    let missing_socket = format!("unix:{}", root.join("missing.sock").display());
    for bare in [false, true] {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_sinexctl"));
        command
            .arg("--endpoint")
            .arg(&missing_socket)
            .arg("--token-file")
            .arg(root.join("token"))
            .arg("--json")
            .env("XDG_STATE_HOME", &root)
            .env_remove("SINEX_CAPTURE_STATE");
        if !bare {
            command.arg("status").arg("--capture-state").arg(&state);
        }
        let output = command.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(6),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let status: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(status["local_capture"], report);
        assert!(status["daemon"]["unavailable"].is_string());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[devkit::test]
fn status_errors_keep_the_local_capture_report() {
    use std::io::{BufRead, Read, Write};
    let root = std::env::temp_dir().join(format!("capture-refusal-{}", std::process::id()));
    let state = root.join("state");
    std::fs::create_dir_all(state.join("positions")).unwrap();
    std::fs::write(root.join("token"), b"synthetic-token").unwrap();
    let report = json!({"observed_at":"2026-01-01T00:00:00Z", "spools":[{"binding":"synthetic", "unpublished":{"bytes":42,"frames":2}}]});
    std::fs::write(
        state.join("health.json"),
        serde_json::to_vec(&report).unwrap(),
    )
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = std::io::BufReader::new(stream);
        let mut length = 0;
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        reader.read_exact(&mut vec![0; length]).unwrap();
        let reply = serde_json::to_vec(&command_surface::Answer::<Value>::error(
            command_surface::Failure::new(
                command_surface::FailureKind::NotRunning,
                "synthetic database stall",
            )
            .with_code("database_unavailable"),
        ))
        .unwrap();
        let stream = reader.get_mut();
        write!(stream, "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", reply.len()).unwrap();
        stream.write_all(&reply).unwrap();
        stream.flush().unwrap();
    });
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sinexctl"))
        .arg("--endpoint")
        .arg(endpoint)
        .arg("--token-file")
        .arg(root.join("token"))
        .arg("--json")
        .arg("status")
        .arg("--capture-state")
        .arg(&state)
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(6),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["local_capture"], report);
    assert_eq!(status["daemon"]["unavailable"], "synthetic database stall");
    assert_eq!(status["daemon"]["error"]["kind"], "not_running");
    server.join().unwrap();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sinexctl"))
        .arg("--json")
        .arg("status")
        .arg("--offline")
        .arg("--database")
        .arg("not-a-database-url")
        .arg("--capture-state")
        .arg(&state)
        .output()
        .unwrap();
    // A database URL that is not one is a value to fix: exit 2, kind bad_value.
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["local_capture"], report);
    assert!(status["daemon"]["unavailable"].is_string());
    assert_eq!(status["daemon"]["error"]["kind"], "bad_value", "{status}");
    std::fs::remove_dir_all(root).unwrap();
}

#[devkit::test]
fn status_uses_the_module_capture_state_path() {
    let dir = std::env::temp_dir().join(format!("capture-configured-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let state = dir.join("configured-state");
    std::fs::create_dir(&state).unwrap();
    let report = json!({"spools":[],"observed_at":"2026-01-01T00:00:00Z"});
    std::fs::write(
        state.join("health.json"),
        serde_json::to_vec(&report).unwrap(),
    )
    .unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sinexctl"))
        .args([
            "--json",
            "status",
            "--offline",
            "--database",
            "not-a-database-url",
        ])
        .env("SINEX_CAPTURE_STATE", &state)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["local_capture"], report);
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
fn missing_non_utf8_state_path_is_unavailable() {
    use std::os::unix::ffi::OsStringExt;
    let root = std::env::temp_dir().join(format!("capture-non-utf8-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let state = root.join(std::ffi::OsString::from_vec(b"state-\xff".to_vec()));
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sinexctl"))
        .args([
            "--json",
            "status",
            "--offline",
            "--database",
            "not-a-database-url",
        ])
        .env("SINEX_CAPTURE_STATE", &state)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(status["local_capture"]["unavailable"].is_string());
    assert_eq!(
        status["local_capture"]["report"],
        state.join("health.json").to_string_lossy().as_ref()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[devkit::test]
fn status_attaches_the_capture_report_to_the_typed_status() {
    status_request_and_report(&[], json!({}));
}

#[devkit::test]
fn a_brief_status_is_asked_for_and_carries_the_capture_report() {
    status_request_and_report(&["--brief"], json!({"brief": true}));
}

fn status_request_and_report(flags: &[&str], arguments: Value) {
    use std::io::Write;
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let report = json!({"observed_at":"2026-01-01T00:00:00Z", "spools":[]});
    std::fs::write(
        state.join("health.json"),
        serde_json::to_vec(&report).unwrap(),
    )
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let request = super::query_views::request(&mut stream);
        let body = json!({"outcome":"ok", "value":{"verdict":{"state":"healthy"}, "commit_seq":7},
            "notes":[sinex_protocol::DATA_NOTICE]})
        .to_string();
        write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        request
    });
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sinexctl"))
        .args(["--endpoint", &endpoint, "--token-file", "/dev/null"])
        .arg("--json")
        .arg("status")
        .args(flags)
        .arg("--capture-state")
        .arg(&state)
        .output()
        .unwrap();
    let (path, request) = server.join().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(path, "/v1/status");
    assert_eq!(request["operation"], "status");
    assert_eq!(request["arguments"], arguments);
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        status,
        json!({"verdict":{"state":"healthy"}, "commit_seq":7, "local_capture":report})
    );
}

#[devkit::test]
fn text_status_reports_held_bytes_and_streams_that_never_started() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path();
    let report = json!({
        "observed_at":"2026-01-01T00:00:00Z",
        "spools":[{"binding":"synthetic","error":"declaration refused","unpublished":{"bytes":42,"frames":0}}],
        "unable_to_run":[{"spool":"fixture/journal","reason":"journalctl unavailable"}]
    });
    std::fs::write(
        state.join("health.json"),
        serde_json::to_vec(&report).unwrap(),
    )
    .unwrap();
    std::fs::write(state.join("token"), b"synthetic-token").unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sinexctl"))
        .arg("--endpoint")
        .arg(format!("unix:{}", state.join("missing.sock").display()))
        .arg("--token-file")
        .arg(state.join("token"))
        .args(["status", "--capture-state"])
        .arg(state)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(6));
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains(
            "local capture at 2026-01-01T00:00:00Z: 42 bytes and 0 frames not yet published"
        ),
        "{text}"
    );
    assert!(text.contains("synthetic: declaration refused"), "{text}");
    assert!(
        text.contains("fixture/journal: unable to run: journalctl unavailable"),
        "{text}"
    );
}
