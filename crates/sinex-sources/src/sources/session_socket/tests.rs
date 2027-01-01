use super::*;
use serde_json::json;
use sinex_source_core::Reader;
use sinex_source_core::test_support::NOW;
use std::io::{Read, Write};

fn rec(line: &str) -> live_stream::Captured {
    live_stream::Captured {
        received: Timestamp::from_unix_ns(1).unwrap(),
        bytes: line.as_bytes().to_vec(),
    }
}

fn parse(line: &str) -> Result<Produced, RecordError> {
    SessionSocketParser
        .parse(&rec(line), &sinex_source_core::RecordContext::none())
        .map(|mut v| v.remove(0))
}

#[devkit::test]
fn neovim_and_kitty_lines_become_typed_events() {
    let Produced::Editor(e) = parse(r#"{"source":"neovim","event":"BufWritePost","path":"/a.rs","filetype":"rust","pid":42,"buf":3}"#).unwrap() else { panic!() };
    assert_eq!(
        (e.event.as_str(), e.path.as_deref(), e.pid),
        ("BufWritePost", Some("/a.rs"), Some(42))
    );
    assert_eq!(e.extra["buf"], 3);
    let Produced::Terminal(t) = parse(
        r#"{"source":"kitty","event":"cmd_end","window_id":7,"cmdline":"ls","exit_status":0}"#,
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(
        (t.window_id, t.exit_status, t.cmdline.as_deref()),
        (Some(7), Some(0), Some("ls"))
    );
}

#[devkit::test]
fn kitty_command_output_and_scrollback_are_read_as_plain_text() {
    let Produced::Terminal(t) = parse(
        r#"{"source":"kitty","event":"cmd_end","window_id":7,"cmdline":"ls","exit_status":0,"output":"\u001b[32ma\u001b[m b\r\n"}"#,
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(t.output.as_deref(), Some("a b\n"));
    let Produced::Scrollback(c) = parse(
        r#"{"source":"kitty","event":"scrollback","window_id":7,"kitty_pid":9,"host":"box","title":"zsh","cwd":"/h","lines":40,"from_line":38,"text":"\u001b[1mx\u001b[m  \r\ny\r\n"}"#,
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(
        (c.window_id, c.kitty_pid, c.host.as_deref(), c.lines),
        (7, Some(9), Some("box"), 40)
    );
    assert!(c.continues);
    assert_eq!((c.new_lines, c.text.as_str()), (2, "x\ny"));
    let Produced::Scrollback(first) = parse(
        r#"{"source":"kitty","event":"scrollback","window_id":7,"lines":1,"from_line":0,"text":"z"}"#,
    )
    .unwrap() else {
        panic!()
    };
    assert!(!first.continues);
    assert!(parse(r#"{"source":"kitty","event":"scrollback","lines":1,"from_line":0}"#).is_err());
    assert!(
        parse(r#"{"source":"kitty","event":"scrollback","window_id":7,"from_line":0}"#).is_err()
    );
}

#[devkit::test]
fn shell_integration_lines_become_reported_commands() {
    let started =
        serde_json::to_value(Timestamp::from_unix_ns(1_700_000_000_123_456_789).unwrap()).unwrap();
    let line = json!({
        "source": "shell", "event": "command",
        "execution": "01900000-0000-7000-8000-000000000001", "shell": "zsh", "host": "box",
        "command": "  echo 'a  b'  ", "cwd": "/work", "started_at": started,
        "duration_ns": 2_000_000, "exit_code": -9, "session": "4242", "atuin_id": "row-1",
        "git_identity": {"common_dir": "/work/.git", "root_commits": ["abc"], "head": "def", "branch": "main"},
        "terminal": "kitty"
    });
    let Produced::Command(c) = parse(&line.to_string()).unwrap() else {
        panic!()
    };
    assert_eq!(c.execution, "01900000-0000-7000-8000-000000000001");
    // The command line is kept byte for byte, outer spaces included.
    assert_eq!(c.command, "  echo 'a  b'  ");
    assert_eq!(c.started_at.unix_ns(), 1_700_000_000_123_456_789);
    assert_eq!((c.duration_ns, c.exit_code), (Some(2_000_000), Some(-9)));
    assert_eq!(c.atuin_id.as_deref(), Some("row-1"));
    assert_eq!(c.git_identity.unwrap().root_commits, ["abc"]);
    assert_eq!(c.extra["terminal"], "kitty");
    // A line without its token or start is a record failure, never a guess.
    for missing in ["execution", "started_at", "host", "command"] {
        let mut partial = line.clone();
        partial.as_object_mut().unwrap().remove(missing);
        let error = parse(&partial.to_string()).unwrap_err().to_string();
        assert!(error.contains(missing), "{missing}: {error}");
    }
}

#[devkit::test]
fn a_shell_report_written_by_the_integration_reads_back_as_itself() {
    let report = ShellReport {
        execution: "01900000-0000-7000-8000-000000000002".into(),
        shell: "bash".into(),
        host: "box".into(),
        command: "printf '%s\\n' \"a  b\"".into(),
        cwd: None,
        started_at: Timestamp::from_unix_ns(1_700_000_000_000_000_001).unwrap(),
        duration_ns: None,
        exit_code: Some(1),
        session: Some("77".into()),
        atuin_id: Some("row-1".into()),
        atuin_session: Some("atuin-session".into()),
        terminal_identity: Some(TerminalIdentity {
            host: "box".into(),
            adapter: "kitty".into(),
            boot_id: Some("boot".into()),
            process_id: 12,
            window_id: "7".into(),
            parent_process_id: None,
        }),
        origin: Some("automation".into()),
        git_identity: None,
    };
    let Produced::Command(c) = parse(&shell_line(&report).to_string()).unwrap() else {
        panic!()
    };
    assert_eq!(c.extra["execution_origin"], "automation");
    assert_eq!(c.atuin_id, report.atuin_id);
    assert_eq!(c.extra["atuin_session"], "atuin-session");
    assert_eq!(
        c.extra["terminal_identity"],
        json!({"host":"box", "adapter":"kitty", "boot_id":"boot",
               "process_id":12, "window_id":"7", "parent_process_id":null})
    );
    assert_eq!(
        (
            c.execution,
            c.shell,
            c.host,
            c.command,
            c.started_at,
            c.exit_code,
            c.session
        ),
        (
            report.execution.clone(),
            report.shell.clone(),
            report.host.clone(),
            report.command.clone(),
            report.started_at,
            report.exit_code,
            report.session.clone()
        )
    );
    let line = shell_line(&ShellReport {
        atuin_id: None,
        terminal_identity: None,
        ..report
    });
    assert!(line.as_object().unwrap().contains_key("terminal_identity"));
    assert!(line["terminal_identity"].is_null());
    assert!(line.get("atuin_session").is_none());
}

#[devkit::test]
fn scoped_execution_capture_ignores_the_general_socket_and_pending_directory() {
    let dir = crate::test_sockets::socket_dir();
    let legacy = dir.path().join("general.sock");
    let context = sinex_source_core::discovery::DiscoveryContext {
        runtime_dir: Some(dir.path().to_owned()),
        environment: std::collections::BTreeMap::from([
            ("SINEX_EXECUTION_CAPTURE".into(), "1".into()),
            ("SINEX_SESSION_SOCKET".into(), legacy.display().to_string()),
        ]),
        ..Default::default()
    };
    queue_report(
        &legacy.with_extension("pending"),
        &json!({"source":"neovim", "event":"private-old"}),
    )
    .unwrap();
    let (format, binding) = crate::live::binding(
        FORMAT.name,
        &dir.path().join("spool"),
        "fixture",
        Value::Null,
    )
    .unwrap();
    let source = crate::sources::source_for(&binding).unwrap();
    assert_eq!(
        source.publication_kinds(&context),
        &["terminal.reported", "command.reported", "capture.gap"]
    );
    assert_eq!(
        source.publication_kinds(&Default::default()),
        SPEC.event_types
    );
    let socket = default_path(&context).unwrap();
    assert_eq!(socket, dir.path().join("sinex/executions.sock"));
    queue_report(
        &pending_path(&context).unwrap(),
        &json!({"source":"shell", "event":"command"}),
    )
    .unwrap();
    assert_eq!(
        (format.capture.unwrap())(
            &binding,
            &context,
            &sinex_source_core::capture::CaptureStop::new(NOW, Some(Duration::ZERO)),
        )
        .unwrap(),
        1
    );
    assert_eq!(
        std::fs::read_dir(legacy.with_extension("pending"))
            .unwrap()
            .count(),
        1
    );
}

#[devkit::test]
fn unknown_producers_fail_by_name() {
    assert!(
        parse(r#"{"source":"emacs","event":"x"}"#)
            .unwrap_err()
            .to_string()
            .contains("emacs")
    );
    assert!(parse(r#"{"event":"x"}"#).is_err());
}

fn start_capture() -> (
    PathBuf,
    PathBuf,
    std::sync::mpsc::Sender<()>,
    std::thread::JoinHandle<std::io::Result<u64>>,
) {
    let (socket, spool, stop, handle, _) = start_capture_with_writer();
    (socket, spool, stop, handle)
}

#[allow(clippy::type_complexity)]
fn start_capture_with_writer() -> (
    PathBuf,
    PathBuf,
    std::sync::mpsc::Sender<()>,
    std::thread::JoinHandle<std::io::Result<u64>>,
    Arc<Mutex<SpoolWriter>>,
) {
    let dir = crate::test_sockets::socket_dir().keep();
    let socket = dir.join("s.sock");
    let spool = dir.join("spool");
    let listener = UnixListener::bind(&socket).unwrap();
    let writer = Arc::new(Mutex::new(
        SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap(),
    ));
    let (stop, stopped) = std::sync::mpsc::channel();
    let shared = writer.clone();
    let capture_pending = socket.with_extension("pending");
    let handle = std::thread::spawn(move || {
        capture_connections(listener, writer, &capture_pending, || {
            stopped.try_recv().is_ok()
        })
    });
    (socket, spool, stop, handle, shared)
}

/// A burst of reports is synced as one group, not one sync per line, and
/// every line is in the spool when capture stops.
#[devkit::test]
fn a_burst_of_lines_is_synced_once() {
    let (socket, spool, stop, handle, writer) = start_capture_with_writer();
    let mut client = UnixStream::connect(&socket).unwrap();
    let burst: String = (0..200)
        .map(|n| format!("{{\"source\":\"kitty\",\"event\":\"focus\",\"n\":{n}}}\n"))
        .collect();
    client.write_all(burst.as_bytes()).unwrap();
    drop(client);
    stop.send(()).unwrap();
    assert_eq!(handle.join().unwrap().unwrap(), 200);
    let syncs = writer.lock().unwrap().syncs();
    assert!(
        (1..=2).contains(&syncs),
        "200 lines cost {syncs} syncs; one group (plus at most one timer tick) is expected"
    );
    let material = STREAM
        .open(spool, "h".into())
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(material.records.len(), 200);
    std::fs::remove_dir_all(socket.parent().unwrap()).unwrap();
}

#[devkit::test]
fn the_socket_skips_empty_lines_and_keeps_each_report_with_its_terminator() {
    let (socket, spool, stop, handle) = start_capture();
    let mut client = UnixStream::connect(&socket).unwrap();
    let first = b"{\"source\":\"kitty\",\"event\":\"focus\"}\n";
    let second = b"{\"source\":\"neovim\",\"event\":\"BufEnter\"}\n";
    for line in [b"\n".as_slice(), first, b"\n", second, b"\n"] {
        client.write_all(line).unwrap();
    }
    drop(client);
    stop.send(()).unwrap();
    assert_eq!(handle.join().unwrap().unwrap(), 2);
    let material = STREAM
        .open(spool, "h".into())
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(
        crate::test_support::body(&material),
        [first.as_slice(), second.as_slice()].concat()
    );
    assert_eq!(material.records.len(), 2);
    std::fs::remove_dir_all(socket.parent().unwrap()).unwrap();
}

#[devkit::test]
fn shutdown_drains_sent_records_and_a_partial_line_with_idle_clients_open() {
    let (socket, spool, stop, handle) = start_capture();
    let _idle = UnixStream::connect(&socket).unwrap();
    let mut client = UnixStream::connect(&socket).unwrap();
    client
        .write_all(b"first\nsecond\nlast without newline")
        .unwrap();
    stop.send(()).unwrap();
    assert_eq!(handle.join().unwrap().unwrap(), 3);
    let material = STREAM
        .open(spool, "h".into())
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    let lines: Vec<Vec<u8>> = material
        .records
        .iter()
        .map(|(start, end)| crate::test_support::body(&material)[*start..*end].to_vec())
        .collect();
    assert_eq!(
        lines,
        [
            b"first\n".to_vec(),
            b"second\n".to_vec(),
            b"last without newline".to_vec()
        ]
    );
    // Both clients remain open until after capture has finished.
    drop(client);
    std::fs::remove_dir_all(socket.parent().unwrap()).unwrap();
}

#[devkit::test]
fn reader_panics_are_errors() {
    let handler =
        std::thread::spawn(|| -> std::io::Result<u64> { panic!("synthetic reader failure") });
    assert!(
        join_connection(handler)
            .unwrap_err()
            .to_string()
            .contains("panicked")
    );
}

#[devkit::test]
fn spool_errors_are_returned_after_readers_finish() {
    let dir = crate::test_sockets::socket_dir().keep();
    let listener = UnixListener::bind(dir.join("s.sock")).unwrap();
    let writer = Arc::new(Mutex::new(
        SpoolWriter::open(NOW, dir.join("spool"), Rotation::default()).unwrap(),
    ));
    let poison = writer.clone();
    assert!(
        std::thread::spawn(move || {
            let _lock = poison.lock().unwrap();
            panic!("synthetic poisoned spool");
        })
        .join()
        .is_err()
    );
    let mut client = UnixStream::connect(dir.join("s.sock")).unwrap();
    client.write_all(b"record\n").unwrap();
    drop(client);
    let error = capture_connections(listener, writer, &dir.join("s.pending"), || true).unwrap_err();
    assert!(error.to_string().contains("spool lock poisoned"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
fn read_shutdown_preserves_queued_bytes_and_refuses_future_writes() {
    let (mut reader, mut client) = UnixStream::pair().unwrap();
    client.write_all(b"first\npartial").unwrap();
    reader.shutdown(Shutdown::Read).unwrap();
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"first\npartial");
    assert!(client.write(b"future").is_err());
}

#[devkit::test]
fn continuously_writing_peer_cannot_extend_shutdown() {
    let (socket, spool, stop, handle) = start_capture();
    let mut client = UnixStream::connect(&socket).unwrap();
    let (writing, started) = std::sync::mpsc::channel();
    let producer = std::thread::spawn(move || {
        let mut sent = 0;
        let mut writing = Some(writing);
        loop {
            match client.write(&[b'x'; 64]) {
                Ok(0) => break,
                Ok(n) => {
                    sent += n;
                    if let Some(writing) = writing.take() {
                        writing.send(()).unwrap();
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
                    break;
                }
            }
        }
        sent
    });
    started.recv().unwrap();
    stop.send(()).unwrap();
    assert_eq!(handle.join().unwrap().unwrap(), 1);
    let sent = producer.join().unwrap();
    let material = STREAM
        .open(spool, "h".into())
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    let captured: usize = material
        .records
        .iter()
        .map(|(start, end)| {
            let bytes = &crate::test_support::body(&material)[*start..*end];
            assert!(bytes.iter().all(|b| *b == b'x'));
            bytes.len()
        })
        .sum();
    assert_eq!(captured, sent);
    std::fs::remove_dir_all(socket.parent().unwrap()).unwrap();
}

#[devkit::test]
fn public_capture_removes_its_socket_on_stop_and_setup_error() {
    let dir = crate::test_sockets::socket_dir().keep();
    let socket = dir.join("s.sock");
    assert_eq!(
        capture(NOW, &socket, &dir.join("spool"), Some(Duration::ZERO)).unwrap(),
        0
    );
    assert!(!socket.exists());
    let invalid_spool = dir.join("file");
    std::fs::write(&invalid_spool, b"not a directory").unwrap();
    assert!(capture(NOW, &socket, &invalid_spool, Some(Duration::ZERO)).is_err());
    assert!(!socket.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
fn stop_is_checked_between_accept_batches_with_more_clients_pending() {
    let dir = crate::test_sockets::socket_dir().keep();
    let socket = dir.join("s.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let writer = Arc::new(Mutex::new(
        SpoolWriter::open(NOW, dir.join("spool"), Rotation::default()).unwrap(),
    ));
    // More arrivals than one batch, without a timing race: all have queued
    // input before capture starts, and stop is already requested.
    let clients: Vec<_> = (0..=ACCEPT_BATCH)
        .map(|_| {
            let mut client = UnixStream::connect(&socket).unwrap();
            client.write_all(b"accepted record\n").unwrap();
            client
        })
        .collect();
    assert_eq!(
        capture_connections(listener, writer, &socket.with_extension("pending"), || true).unwrap(),
        ACCEPT_BATCH as u64
    );
    let material = STREAM
        .open(dir.join("spool"), "h".into())
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(material.records.len(), ACCEPT_BATCH);
    drop(clients);
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
fn capture_keeps_repository_and_terminal_identity_beside_each_recorded_cwd() {
    for event in ["cmd_start", "scrollback"] {
        let line = serde_json::json!({"source":"kitty","event":event,"cwd":"/captured/worktree",
            "window_id":7,"lines":1,"from_line":0,"text":"example",
            "git_identity":{"common_dir":"/captured/repo/.git","root_commits":["root"],"head":"sha","branch":"branch"},
            "terminal_identity":{"host":"box","adapter":"kitty","process_id":9,"window_id":"7","parent_process_id":8}});
        let parsed = parse(&line.to_string()).unwrap();
        let extra = match &parsed {
            Produced::Terminal(event) => &event.extra,
            Produced::Scrollback(event) => &event.extra,
            _ => panic!("terminal source"),
        };
        assert_eq!(extra["git_identity"]["common_dir"], "/captured/repo/.git");
        assert_eq!(extra["terminal_identity"]["window_id"], "7");
    }
}

/// The same fixture Polylogue's repository lookup and session hook assert:
/// a repository whose history merges two unrelated roots. Both products read
/// it through common's `git-identity`, so both record the sorted pair.
#[test]
fn git_identity_roots_equal_across_products() {
    use std::process::Command;
    let dir = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .arg("-C")
            .arg(dir.path())
            .args(["-c", "user.name=t", "-c", "user.email=t@example.invalid"])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["commit", "-q", "--allow-empty", "-m", "first"]);
    let first = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "-q", "--orphan", "other"]);
    git(&["commit", "-q", "--allow-empty", "-m", "second"]);
    let second = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "-q", "main"]);
    git(&[
        "merge",
        "-q",
        "--allow-unrelated-histories",
        "--no-edit",
        "other",
    ]);
    let mut both = vec![first, second];
    both.sort();
    let identity = git_identity(dir.path(), Duration::from_secs(20), None).expect("a repository");
    assert_eq!(identity.root_commits, both);
    assert_eq!(identity.branch.as_deref(), Some("main"));
}

/// A repository's known roots are kept between reported commands, so an
/// unchanged HEAD answers from them instead of walking the whole history.
#[devkit::test]
fn repeated_reports_reuse_the_known_roots() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    let roots = dir.path().join("session.git-roots");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@example.invalid")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@example.invalid")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["commit", "-q", "--allow-empty", "-m", "a"]);
    let root = git(&["rev-parse", "HEAD"]);
    let first = git_identity(&repo, Duration::from_secs(20), Some(&roots)).unwrap();
    assert_eq!(first.root_commits, std::slice::from_ref(&root));
    let saved: Vec<_> = std::fs::read_dir(&roots).unwrap().collect();
    assert_eq!(saved.len(), 1);
    let path = saved[0].as_ref().unwrap().path();
    let mut known: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(known["head"], root.as_str());
    // A planted root proves the second report answered from the cache.
    known["root_commits"] = json!(["0000000000000000000000000000000000000000"]);
    std::fs::write(&path, serde_json::to_vec(&known).unwrap()).unwrap();
    let second = git_identity(&repo, Duration::from_secs(20), Some(&roots)).unwrap();
    assert_eq!(
        second.root_commits,
        ["0000000000000000000000000000000000000000"]
    );
    // A new commit extends the known set instead of discarding it.
    git(&["commit", "-q", "--allow-empty", "-m", "b"]);
    let third = git_identity(&repo, Duration::from_secs(20), Some(&roots)).unwrap();
    assert_eq!(
        third.root_commits,
        ["0000000000000000000000000000000000000000"]
    );
    assert_eq!(
        third.head.as_deref(),
        Some(git(&["rev-parse", "HEAD"]).as_str())
    );
}

#[devkit::test]
fn session_state_keeps_pending_reports_when_runtime_directory_is_lost() {
    let dir = crate::test_sockets::socket_dir();
    let runtime = dir.path().join("runtime");
    let state = dir.path().join("state");
    let mut context = DiscoveryContext {
        runtime_dir: Some(runtime.clone()),
        environment: std::collections::BTreeMap::from([(
            "SINEX_CAPTURE_STATE".into(),
            state.display().to_string(),
        )]),
        ..Default::default()
    };
    let pending = pending_path(&context).unwrap();
    assert_eq!(pending, state.join("session.pending"));
    let socket = default_path(&context).unwrap();
    let line = json!({"source":"asciinema", "event":"recording_gap", "session":"test", "reason":"interrupted"});
    std::fs::create_dir_all(&runtime).unwrap();
    queue_report(&pending, &line).unwrap();
    std::fs::remove_dir_all(&runtime).unwrap();
    queue_report(&socket.with_extension("pending"), &line).unwrap();
    let stop = sinex_source_core::capture::CaptureStop::new(NOW, Some(Duration::ZERO));
    let (format, binding) = crate::live::binding(
        FORMAT.name,
        &dir.path().join("spool"),
        "fixture",
        Value::Null,
    )
    .unwrap();
    assert_eq!(
        (format.capture.unwrap())(&binding, &context, &stop).unwrap(),
        2
    );
    assert_eq!(
        (format.capture.unwrap())(&binding, &context, &stop).unwrap(),
        0
    );
    context
        .environment
        .insert("SINEX_EXECUTION_CAPTURE".into(), "1".into());
    assert_eq!(
        pending_path(&context).unwrap(),
        state.join("executions.pending")
    );
    context.environment.insert(
        "SINEX_EXECUTION_SOCKET".into(),
        "/custom/private.sock".into(),
    );
    assert_eq!(
        pending_path(&context).unwrap(),
        PathBuf::from("/custom/private.pending")
    );
}

#[devkit::test]
fn command_reported_while_listener_down_arrives_after_start() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("session.sock");
    let spool = dir.path().join("spool");
    let line = json!({"source":"shell", "event":"command", "execution":"command-1",
        "shell":"bash", "host":"fixture", "command":"echo recorded", "started_at":"2026-01-01T00:00:00Z"});
    queue_report(&socket.with_extension("pending"), &line).unwrap();
    assert_eq!(
        capture(NOW, &socket, &spool, Some(Duration::ZERO)).unwrap(),
        1
    );
    let material = STREAM
        .open(spool.clone(), "fixture".into())
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(material.records.len(), 1);
    let (start, end) = material.records[0];
    let record = live_stream::Captured {
        received: Timestamp::now(),
        bytes: crate::test_support::body(&material)[start..end].to_vec(),
    };
    let events = SessionSocketParser
        .parse(&record, &sinex_source_core::RecordContext::none())
        .unwrap();
    let Produced::Command(report) = &events[0] else {
        panic!("reported command")
    };
    assert_eq!(report.command, "echo recorded");
    assert_eq!(report.execution, "command-1");
    assert_eq!(
        capture(NOW, &socket, &spool, Some(Duration::ZERO)).unwrap(),
        0
    );
}

#[devkit::test]
fn queue_keeps_a_complete_large_output_report() {
    let dir = tempfile::tempdir().unwrap();
    let pending = dir.path().join("session.pending");
    let line = json!({
        "source":"kitty", "event":"cmd_end",
        "execution":"01900000-0000-7000-8000-000000000001",
        "output_coverage":"partial","output":"x".repeat(8 << 20)
    });
    queue_output(&pending, &line).unwrap();
    let spool = dir.path().join("spool");
    let writer = Arc::new(Mutex::new(
        SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap(),
    ));
    assert_eq!(drain_reports(&pending, &writer).unwrap(), 1);
    let material = STREAM
        .open(spool, "fixture".into())
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(material.records.len(), 1);
    let (start, end) = material.records[0];
    let record = live_stream::Captured {
        received: Timestamp::now(),
        bytes: crate::test_support::body(&material)[start..end].to_vec(),
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&record.bytes).unwrap(),
        line
    );
    assert_eq!(drain_reports(&pending, &writer).unwrap(), 0);
}

/// Rows kitty's history dropped before the integration read them are a gap
/// in that window's text, ending at the capture that reports them.
#[devkit::test]
fn scrollback_rows_lost_before_a_read_are_a_gap() {
    let line = r#"{"source":"kitty","event":"scrollback","window_id":7,"kitty_pid":9,"host":"box","lines":11,"from_line":0,"text":"row 19\r\n","rows_lost":15}"#;
    let out = SessionSocketParser
        .parse(&rec(line), &sinex_source_core::RecordContext::none())
        .unwrap();
    let [Produced::Gap(gap), Produced::Scrollback(captured)] = out.as_slice() else {
        panic!("{out:?}")
    };
    assert_eq!(gap.stream, "kitty-scrollback:box:9:7");
    assert_eq!(gap.reason, "overflow");
    assert_eq!((gap.start, gap.end), (None, Some(captured.captured_at)));
    assert_eq!(captured.extra["rows_lost"], 15);
    assert_eq!(captured.text, "row 19");
    // A capture that lost nothing has no gap.
    let whole = line.replace(r#","rows_lost":15"#, "");
    let out = SessionSocketParser
        .parse(&rec(&whole), &sinex_source_core::RecordContext::none())
        .unwrap();
    assert!(
        matches!(out.as_slice(), [Produced::Scrollback(_)]),
        "{out:?}"
    );
    let invalid = line.replace("15", "\"many\"");
    assert!(
        SessionSocketParser
            .parse(&rec(&invalid), &sinex_source_core::RecordContext::none())
            .is_err()
    );
}

#[devkit::test]
fn missing_recorder_exit_is_a_gap_in_one_recording() {
    let Produced::Gap(gap) = parse(r#"{"source":"asciinema","event":"recording_gap","session":"cast-a","reason":"stream interrupted"}"#).unwrap() else {
        panic!("a stopped recorder did not observe the shell exiting")
    };
    assert_eq!(gap.stream, "terminal.asciinema:cast-a");
    assert_eq!(gap.reason, "stream interrupted");
    assert_eq!((gap.start, gap.end, gap.sequence), (None, None, None));
    assert!(parse(r#"{"source":"asciinema","event":"recording_gap","reason":"lost"}"#).is_err());
}
