use super::*;
use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
use sinex_source_core::Reader;
use sinex_source_core::{DrainInput, Limits, Source};

fn rec(line: &str, ns: i128) -> Map<String, Value> {
    serde_json::from_slice(&live_stream::frame(
        Timestamp::from_unix_ns(ns).unwrap(),
        line.as_bytes(),
    ))
    .unwrap()
}

fn parse_all(lines: &[&str]) -> Vec<Desktop> {
    let mut carry = Carry::default();
    let mut out = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let (events, next) = HyprlandParser
            .parse(
                &rec(line, 1_000_000_000 + i as i128),
                &carry,
                &sinex_source_core::RecordContext::none(),
            )
            .unwrap();
        out.extend(events);
        carry = next;
    }
    out
}

fn at(ns: i128) -> Timestamp {
    Timestamp::from_unix_ns(ns).unwrap()
}

#[devkit::test]
fn focus_halves_merge_and_keep_the_first_halfs_time() {
    let out = parse_all(&["activewindow>>kitty,~/src", "activewindowv2>>55aa"]);
    assert_eq!(
        out,
        vec![Desktop::Focused(WindowFocused {
            scope: None,
            host: None,
            received_at: at(1_000_000_000),
            window: Some("55aa".into()),
            class: Some("kitty".into()),
            title: Some("~/src".into()),
        })]
    );
}

#[devkit::test]
fn a_lone_first_half_is_kept_when_something_else_arrives() {
    let out = parse_all(&["activewindow>>kitty,t", "closewindow>>55aa"]);
    assert_eq!(out.len(), 2);
    assert!(
        matches!(&out[0], Desktop::Focused(f) if f.window.is_none() && f.class.as_deref() == Some("kitty"))
    );
    assert!(matches!(&out[1], Desktop::Closed(c) if c.window == "55aa"));
}

#[devkit::test]
fn duplicate_forms_are_read_once() {
    let out = parse_all(&[
        "windowtitle>>55aa",
        "windowtitlev2>>55aa,a, b",
        "workspace>>2",
        "workspacev2>>2,2",
        "focusedmon>>DP-3,2",
        "focusedmonv2>>DP-3,2",
        "movewindow>>55aa,3",
        "movewindowv2>>55aa,3,3",
    ]);
    assert_eq!(out.len(), 4);
    assert!(matches!(&out[0], Desktop::TitleChanged(t) if t.title == "a, b"));
    assert!(
        matches!(&out[1], Desktop::Workspace(w) if w.workspace_id == Some(2) && w.workspace_name.as_deref() == Some("2"))
    );
    assert!(
        matches!(&out[2], Desktop::Monitor(m) if m.monitor == "DP-3" && m.workspace_name == "2")
    );
    assert!(matches!(&out[3], Desktop::Moved(m) if m.workspace_id == Some(3)));
}

#[devkit::test]
fn openwindow_title_may_contain_commas() {
    let out = parse_all(&["openwindow>>55aa,1,firefox,a, b, c"]);
    assert!(matches!(&out[0], Desktop::Opened(o)
        if o.window == "55aa" && o.workspace_name == "1" && o.class == "firefox" && o.title == "a, b, c"));
}

#[devkit::test]
fn unknown_and_malformed_lines_are_kept_whole() {
    let out = parse_all(&["screencastv2>>1,monitor,DP-3", "garbage"]);
    assert!(
        matches!(&out[0], Desktop::Other(o) if o.name == "screencastv2" && o.data == "1,monitor,DP-3")
    );
    assert!(matches!(&out[1], Desktop::Other(o) if o.name.is_empty() && o.data == "garbage"));
}

#[devkit::test]
fn named_workspaces_do_not_fail() {
    // The old reader required workspace ids to be integers and refused
    // named ones; workspacev2 carries both, so a name never fails.
    let out = parse_all(&["workspacev2>>-98,special:scratch"]);
    assert!(matches!(&out[0], Desktop::Workspace(w) if w.workspace_id == Some(-98)));
}

#[devkit::test]
fn spooled_capture_drains_to_typed_events() {
    let spool = std::env::temp_dir().join(format!("sinex-hypr-{}", uuid::Uuid::now_v7()));
    let mut w = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    live_stream::capture_lines(
        &b"activewindow>>kitty,t\nactivewindowv2>>55aa\nwindowtitle>>55aa\nwindowtitlev2>>55aa,x\n"
            [..],
        &mut w,
        Duration::ZERO,
    )
    .unwrap();
    let acquired = driver(spool, "h".into()).poll(&Value::Null).unwrap();
    let m = acquired.material.unwrap();
    let chunks = DeclaredSource {
        spec: SPEC,
        parser: HyprlandParser,
    }
    .drain(DrainInput {
        source: SPEC.name,
        class: SPEC.class,
        material: MaterialId::new(),
        bytes: crate::test_support::body(&m).into(),
        records: &m.records,
        carry: Value::Null,
        reading_order: &|a| ReadingOrder(a as i64),
        limits: Limits::default(),
        manifest: &m.manifest,
    })
    .unwrap();
    let mut types: Vec<String> = Vec::new();
    for outcome in chunks.iter().flat_map(|c| &c.outcomes) {
        match outcome {
            RecordOutcome::Events { events, .. } => {
                types.extend(events.iter().map(|e| e.event_type.clone()))
            }
            RecordOutcome::Failure { reason, .. } => panic!("{reason}"),
        }
    }
    assert_eq!(types, vec!["window.focused", "window.title_changed"]);
    // Four records read, two events: every record accounted for.
    assert_eq!(chunks.iter().map(|c| c.outcomes.len()).sum::<usize>(), 4);
}

fn titles(out: &[Desktop]) -> Vec<(&str, &str)> {
    out.iter()
        .filter_map(|event| match event {
            Desktop::TitleChanged(changed) => {
                Some((changed.window.as_str(), changed.title.as_str()))
            }
            _ => None,
        })
        .collect()
}

#[devkit::test]
fn spinner_frames_of_one_title_make_one_event() {
    let frames = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
    let mut lines = vec!["openwindow>>55aa,1,kitty,zsh".to_owned()];
    lines.extend(
        frames
            .iter()
            .map(|frame| format!("windowtitlev2>>55aa,{frame} cargo build")),
    );
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    assert_eq!(titles(&parse_all(&lines)), vec![("55aa", "⠋ cargo build")]);
}

#[devkit::test]
fn a_new_text_behind_the_spinner_is_a_change() {
    let out = parse_all(&[
        "windowtitlev2>>55aa,✳ Write the report",
        "windowtitlev2>>55aa,✶ Write the report",
        "windowtitlev2>>55aa,· Write the report",
        "windowtitlev2>>55aa,* Write the report",
        "windowtitlev2>>55aa,Write the report",
        "windowtitlev2>>55aa,✻ Read the logs",
        "windowtitlev2>>77bb,◐ Write the report",
        "windowtitlev2>>77bb,◓ Write the report",
    ]);
    assert_eq!(
        titles(&out),
        vec![
            ("55aa", "✳ Write the report"),
            ("55aa", "✻ Read the logs"),
            ("77bb", "◐ Write the report"),
        ]
    );
}

#[devkit::test]
fn an_unsaved_mark_and_a_reopened_window_are_changes() {
    let out = parse_all(&[
        "windowtitlev2>>55aa,draft.md",
        "windowtitlev2>>55aa,*draft.md",
        "closewindow>>55aa",
        "openwindow>>55aa,1,kitty,⠋ cargo build",
        "windowtitlev2>>55aa,⠙ cargo build",
        "closewindow>>55aa",
        "windowtitlev2>>55aa,⠹ cargo build",
    ]);
    assert_eq!(
        titles(&out),
        vec![
            ("55aa", "draft.md"),
            ("55aa", "*draft.md"),
            ("55aa", "⠹ cargo build"),
        ]
    );
}

fn open_descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// One service-lifetime stop across reconnects: each finished connection
/// gives back its descriptors and its stop registration.
#[devkit::test]
fn a_finished_connection_leaves_no_socket_registered_with_stop() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("socket2");
    let spool = dir.path().join("spool");
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let stop = sinex_source_core::capture::CaptureStop::new(None);
    let before = open_descriptors();
    for round in 0..8 {
        let server = std::thread::scope(|scope| {
            let serve = scope.spawn(|| {
                let (mut connection, _) = listener.accept().unwrap();
                connection
                    .write_all(format!("workspace>>{round}\n").as_bytes())
                    .unwrap();
            });
            let lines = capture(&socket, &spool, &stop).unwrap();
            serve.join().unwrap();
            lines
        });
        assert_eq!(server, 1);
        assert_eq!(stop.woken_readers(), 0, "after connection {round}");
        assert_eq!(open_descriptors(), before, "after connection {round}");
    }
}

/// Stop wakes a capture blocked reading a silent socket, and the attempt
/// returns the lines it had.
#[devkit::test]
fn stop_wakes_a_capture_blocked_on_a_silent_socket() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("socket2");
    let spool = dir.path().join("spool");
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let stop = sinex_source_core::capture::CaptureStop::new(None);
    std::thread::scope(|scope| {
        let attempt = scope.spawn(|| capture(&socket, &spool, &stop));
        let (mut connection, _) = listener.accept().unwrap();
        connection.write_all(b"activewindow>>kitty,one\n").unwrap();
        // The connection stays open and silent: only stop can end the read.
        while stop.woken_readers() == 0 {
            std::thread::yield_now();
        }
        stop.stop();
        assert_eq!(attempt.join().unwrap().unwrap(), 1);
        drop(connection);
    });
    assert_eq!(stop.woken_readers(), 0);
}
