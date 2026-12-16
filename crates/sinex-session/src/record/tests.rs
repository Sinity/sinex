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
    };
    let directory = args.root.join("sample");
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
