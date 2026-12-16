use super::*;
use std::os::unix::fs::PermissionsExt;

#[test]
fn records_private_output_with_shell_identity_and_nonzero_exit() {
    let tmp = tempfile::tempdir().unwrap();
    let recorder = tmp.path().join("recorder");
    let shell = tmp.path().join("test shell's path");
    fs::write(
        &recorder,
        r#"#!/bin/sh
set -eu
test "$1 $2 $3 $4 $5 $6" = "record --quiet --return --output-format asciicast-v3 --command"
grep -qx 'capture_input = false' "$ASCIINEMA_CONFIG_HOME/config.toml"
grep -qx 'capture_env = ""' "$ASCIINEMA_CONFIG_HOME/config.toml"
status=0
/bin/sh -c "$7" || status=$?
printf '{"version":3}\n[0.001, "x", "%s"]\n' "$status" > "$8"
exit "$status"
"#,
    )
    .unwrap();
    fs::write(
        &shell,
        r#"#!/bin/sh
set -eu
test "$1 $2" = "--login -i"
test "$SINEX_TERMINAL_SESSION" = sample
exit 19
"#,
    )
    .unwrap();
    for file in [&recorder, &shell] {
        fs::set_permissions(file, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let args = Record {
        recorder,
        root: tmp.path().join("casts"),
        shell,
        login: true,
        daemon_readable: false,
    };
    let directory = args.root.join("sample");
    let _owner = args.prepare(&directory).unwrap();
    let status = args.record(&directory, "sample").unwrap();
    assert_eq!(status.code(), Some(19));
    assert_eq!(
        fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(final_exit(&directory.join("session.cast")).unwrap(), 19);
    assert!(directory.join("started").exists());
}

#[test]
fn incomplete_exit_and_embedded_output_are_not_completion() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.cast");
    for suffix in [
        "[1, \"x\", \"0\"",
        "[1, \"o\", \"0\"]\n",
        "[1, \"x\", \"0\"]\n[2, \"o\", \"truncated",
    ] {
        fs::write(&path, format!("{}\n{suffix}", "a".repeat(4096))).unwrap();
        assert!(final_exit(&path).is_err());
    }
}

#[test]
fn a_complete_exit_does_not_need_a_delimiter() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.cast");
    for end in ["", "\n", "\r\n"] {
        fs::write(
            &path,
            format!("{{}}\n[1,{}\"x\",\"7\"]{end}", " ".repeat(9000)),
        )
        .unwrap();
        assert_eq!(final_exit(&path).unwrap(), 7);
    }
}

#[test]
fn verified_shell_exit_survives_recorder_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.cast");
    fs::write(&path, "[1, \"x\", \"19\"]\n").unwrap();
    assert_eq!(
        outcome(ExitStatus::from_raw(1 << 8), &path, true),
        (19, Some("recorder_status_mismatch"))
    );
}

#[test]
fn restart_only_reports_abandoned_sessions_and_retries_failed_delivery() {
    let tmp = tempfile::tempdir().unwrap();
    let args = Record {
        root: tmp.path().join("casts"),
        shell: PathBuf::new(),
        recorder: PathBuf::new(),
        login: false,
        daemon_readable: false,
    };
    let pending = tmp.path().join("session.pending");
    for reason in [None, Some("recorder_status_mismatch")] {
        let session = uuid::Uuid::now_v7();
        let report = RecordingReport {
            pending: &pending,
            session,
        };
        let marker = pending.join(format!(".{session}.recording"));
        let queue_file = pending.join(format!("{session}.json"));
        let directory = args.root.join(session.to_string());
        let owner = args.prepare(&directory).unwrap();
        report.stage("recording_interrupted").unwrap();
        let path = directory.join("session.cast");
        fs::write(&path, "unfinished").unwrap();
        recover(&args.root, &pending).unwrap();
        assert!(marker.exists());
        assert!(!queue_file.exists());
        // Block the final rename after replacing the default interruption report.
        fs::create_dir(&queue_file).unwrap();
        if reason.is_some() {
            assert!(finish(&report, reason).is_err());
        }
        drop(owner);
        assert!(recover(&args.root, &pending).is_err());
        assert!(marker.exists());
        fs::remove_dir(&queue_file).unwrap();
        let staged = fs::read(&marker).unwrap();
        recover(&args.root, &pending).unwrap();
        assert!(!marker.exists());
        assert_eq!(fs::read_to_string(&path).unwrap(), "unfinished");
        assert_eq!(fs::read(&queue_file).unwrap(), staged);
        let line: serde_json::Value = serde_json::from_slice(&staged).unwrap();
        assert_eq!(
            line,
            serde_json::json!({
                "source": "asciinema", "event": "recording_gap",
                "session": session, "reason": reason.unwrap_or("recording_interrupted")
            })
        );
        // A consumer can drain immediately after rename, before another restart.
        fs::remove_file(&queue_file).unwrap();
        recover(&args.root, &pending).unwrap();
        assert_eq!(fs::read_dir(&pending).unwrap().count(), 0);
    }
}

#[test]
fn completed_cast_never_publishes_its_provisional_gap() {
    let tmp = tempfile::tempdir().unwrap();
    let pending = tmp.path().join("session.pending");
    let report = RecordingReport {
        pending: &pending,
        session: uuid::Uuid::now_v7(),
    };
    report.stage("recording_interrupted").unwrap();
    finish(&report, None).unwrap();
    recover(tmp.path(), &pending).unwrap();
    assert_eq!(fs::read_dir(&pending).unwrap().count(), 0);
}

#[test]
fn unavailable_queue_can_accept_an_observed_failure_when_it_returns() {
    let tmp = tempfile::tempdir().unwrap();
    let pending = tmp.path().join("session.pending");
    fs::write(&pending, "").unwrap();
    let report = RecordingReport {
        pending: &pending,
        session: uuid::Uuid::now_v7(),
    };
    assert!(report.stage("recording_interrupted").is_err());
    fs::remove_file(&pending).unwrap();
    finish(&report, Some("missing_exit_record")).unwrap();
    let bytes = fs::read(pending.join(format!("{}.json", report.session))).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["reason"],
        "missing_exit_record"
    );
}
