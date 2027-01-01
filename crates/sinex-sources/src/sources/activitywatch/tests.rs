use super::*;
use serde_json::json;
use sinex_source_core::drivers::sqlite_rows::RowState;

fn row(
    id: i64,
    bucket: &str,
    kind: &str,
    start_s: i64,
    end_s: i64,
    data: Value,
) -> Map<String, Value> {
    json!({
        "rowid": id, "bucket": bucket, "bucket_type": kind,
        "starttime": start_s * 1_000_000_000, "endtime": end_s * 1_000_000_000,
        "data": data.to_string(),
    })
    .as_object()
    .unwrap()
    .clone()
}

fn win(id: i64, start: i64, end: i64, app: &str, title: &str) -> Map<String, Value> {
    row(
        id,
        "aw-watcher-window_h",
        "currentwindow",
        start,
        end,
        json!({"app": app, "title": title}),
    )
}

fn parse(row: &Map<String, Value>, generation: &str) -> Activity {
    let manifest = sinex_model::Manifest::from_json(json!({"database_generation": generation}));
    let context = sinex_source_core::RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let (mut readings, _) = ActivityWatchParser.parse(row, &NoCarry, &context).unwrap();
    assert_eq!(readings.len(), 1);
    readings.remove(0)
}

#[devkit::test]
fn spinner_glyphs_are_stripped_only_from_the_declared_apps() {
    assert_eq!(corrected_title("kitty", "⠋ claude"), "claude");
    assert_eq!(corrected_title("Kitty", "✳ claude"), "claude");
    assert_eq!(corrected_title("kitty", "⠋claude"), "⠋claude");
    assert_eq!(corrected_title("firefox", "⠋ claude"), "⠋ claude");
    assert_eq!(corrected_title("kitty", "plain"), "plain");
}

#[devkit::test]
fn corrected_window_readings_keep_their_native_rows() {
    let first = win(1, 0, 2, "kitty", "⠋ claude");
    let second = win(2, 2, 4, "kitty", "⠙ claude");
    let heartbeat = win(2, 2, 9, "kitty", "⠹ claude");
    let windows: Vec<_> = [&first, &second, &heartbeat, &second]
        .into_iter()
        .zip(["first", "first", "first", "other"])
        .map(|(row, generation)| match parse(row, generation) {
            Activity::Window(window) => window,
            _ => panic!("window row"),
        })
        .collect();
    assert_eq!(
        windows
            .iter()
            .map(|row| (row.row, row.started_at.unix_ns(), row.ended_at.unix_ns()))
            .collect::<Vec<_>>(),
        [
            (1, 0, 2_000_000_000),
            (2, 2_000_000_000, 4_000_000_000),
            (2, 2_000_000_000, 9_000_000_000),
            (2, 2_000_000_000, 4_000_000_000),
        ],
    );
    assert!(
        windows
            .iter()
            .all(|row| row.title.as_deref() == Some("claude"))
    );
    use sinex_model::EventPayload;
    let keys: Vec<_> = windows
        .iter()
        .map(|window| {
            window
                .evaluate(Class::Guarded)
                .unwrap()
                .equivalence_key
                .unwrap()
        })
        .collect();
    assert_ne!(keys[0], keys[1]);
    assert_eq!(keys[1], keys[2]);
    assert_ne!(keys[1], keys[3]);
}

#[devkit::test]
fn presence_tabs_and_unknown_watchers_are_kept() {
    let out = [
        row(
            7,
            "aw-watcher-afk_h",
            "afkstatus",
            0,
            60,
            json!({"status": "not-afk"}),
        ),
        row(
            8,
            "aw-watcher-web-chrome_desktop",
            "web.tab.current",
            0,
            5,
            json!({"url": "https://a", "title": "A", "incognito": false, "tabCount": 3}),
        ),
        row(
            9,
            "aw-stopwatch",
            "general.stopwatch",
            0,
            1,
            json!({"label": "x"}),
        ),
    ]
    .map(|row| parse(&row, "synthetic"));
    assert!(
        matches!(&out[0], Activity::Presence(p) if p.status.as_deref() == Some("not-afk") && p.row == 7)
    );
    assert!(matches!(&out[1], Activity::Tab(t) if t.browser == "chrome" && t.tab_count == Some(3)));
    assert!(matches!(&out[2], Activity::Other(o) if o.data["label"] == "x"));
}

#[devkit::test]
fn rfc3339_times_from_the_python_server_are_read() {
    let mut r = win(1, 0, 1, "a", "b");
    r.insert("starttime".into(), json!("2026-01-01T00:00:00Z"));
    r.insert("endtime".into(), json!("2026-01-01T00:00:05.5Z"));
    let out = parse(&r, "synthetic");
    assert!(
        matches!(&out, Activity::Window(w) if w.ended_at.unix_ns() - w.started_at.unix_ns() == 5_500_000_000)
    );
}

#[devkit::test]
fn the_driver_reads_the_join_and_sees_heartbeat_growth() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sqlite.db");
    let c = rusqlite::Connection::open(&path).unwrap();
    let now = sinex_model::Timestamp::now().unix_ns() as i64;
    c.execute_batch(&format!(
        "CREATE TABLE buckets (id INTEGER PRIMARY KEY, name TEXT, type TEXT, client TEXT, hostname TEXT, created TEXT, data TEXT);
         CREATE TABLE events (id INTEGER PRIMARY KEY, bucketrow INTEGER, starttime INTEGER, endtime INTEGER, data TEXT);
         INSERT INTO buckets VALUES (1, 'aw-watcher-window_h', 'currentwindow', 'c', 'h', 'x', '{{}}');
         INSERT INTO events VALUES (1, 1, {now}, {now}, '{{\"app\":\"kitty\",\"title\":\"⠋ a\"}}');"
    ))
    .unwrap();
    let d = TABLE.at(path.clone(), "h".into());
    let mut state = RowState::default();
    let first = d
        .poll(sinex_model::Timestamp::now, &Value::Null, &mut state)
        .unwrap();
    let m = first.material.as_ref().unwrap();
    let read_row = |material: &sinex_source_core::drivers::NewMaterial| -> Map<String, Value> {
        use std::os::unix::fs::FileExt;
        let Some(sinex_source_core::drivers::StoredBytes::FramedFile(file)) = &material.stored
        else {
            panic!("SQLite rows use staged bytes")
        };
        let (start, end) = material.records[0];
        let mut bytes = vec![0; end - start];
        file.read_exact_at(&mut bytes, start as u64).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    };
    let cursor = (m.cursor_at)(m.records.last().unwrap().1).unwrap();
    let r = read_row(m);
    assert_eq!(r["bucket"], json!("aw-watcher-window_h"));
    c.execute_batch(&format!(
        "UPDATE events SET endtime = {} WHERE id = 1",
        now + 5_000_000_000
    ))
    .unwrap();
    let next = d
        .poll(sinex_model::Timestamp::now, &cursor, &mut state)
        .unwrap();
    let grown = next.material.unwrap();
    assert_ne!(grown.id, m.id, "the completed snapshot was confirmed");
    assert_eq!(grown.records.len(), 1, "the grown row is read again");
    let grown_row = read_row(&grown);
    assert_eq!(grown_row["bucket"], r["bucket"]);
    assert_eq!(grown_row["_rowid"], r["_rowid"]);
    assert_eq!(grown_row["endtime"], json!(now + 5_000_000_000));
}

#[devkit::test]
fn a_missing_watcher_field_is_unknown_and_an_empty_one_is_kept() {
    let manifest = sinex_model::Manifest::from_json(json!({"database_generation": "g"}));
    let context = sinex_source_core::RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let no_app = row(
        1,
        "aw-watcher-window_h",
        "currentwindow",
        1,
        2,
        json!({"title": "t"}),
    );
    assert!(
        ActivityWatchParser
            .parse(&no_app, &NoCarry, &context)
            .is_err()
    );
    match parse(
        &row(
            2,
            "aw-watcher-window_h",
            "currentwindow",
            1,
            2,
            json!({"app": "editor"}),
        ),
        "g",
    ) {
        Activity::Window(window) => assert_eq!(window.title, None),
        other => panic!("{other:?}"),
    }
    match parse(
        &row(3, "aw-watcher-afk_h", "afkstatus", 1, 2, json!({})),
        "g",
    ) {
        Activity::Presence(span) => assert_eq!(span.status, None),
        other => panic!("{other:?}"),
    }
    match parse(&win(4, 1, 2, "editor", ""), "g") {
        Activity::Window(window) => assert_eq!(window.title.as_deref(), Some("")),
        other => panic!("{other:?}"),
    }
}
