use super::*;
use serde_json::json;
use sinex_source_core::drivers::live_stream::{HEADER_LEN, Rotation, SpoolWriter};

fn snapshot(positions: &Path, bindings: &[(Binding, Counter)]) -> Result<(), String> {
    write(sinex_model::Timestamp::now, positions, read(bindings))
}

fn initialize_binding(positions: &Path, binding: &Binding) -> Result<Counter, String> {
    let format = sources::format_of_source(&binding.source, &binding.parser).unwrap();
    let reader = format.reader.unwrap()(sinex_model::Timestamp::now, binding)?.into_polled()?;
    initialize(positions, binding, reader.spool().unwrap())
}

#[devkit::test]
fn counters_follow_capture_and_acknowledgments_without_reading_the_spool() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let positions = dir.path().join("positions");
    let (_, binding) = super::super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    std::fs::create_dir_all(&spool).unwrap();
    let counter = initialize_binding(&positions, &binding).unwrap();

    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    writer
        .append(sinex_model::Timestamp::now(), b"workspacev2>>1,a\n")
        .unwrap();
    let first_bytes = std::fs::metadata(spool.join("000000000000.stream"))
        .unwrap()
        .len();
    writer
        .append(sinex_model::Timestamp::now(), b"workspacev2>>2,b\n")
        .unwrap();
    writer.sync().unwrap();
    let total_bytes = std::fs::metadata(spool.join("000000000000.stream"))
        .unwrap()
        .len();
    // The durable cursor and backlog count physical bytes, including framing.
    let record_size = (HEADER_LEN + b"workspacev2>>2,b\n".len()) as u64;
    assert_eq!(first_bytes, record_size);
    assert_eq!(total_bytes, 2 * record_size);
    let cursor = json!({"segment":0,"inner":{"offset":first_bytes}});
    counter.lock().unwrap().acknowledged(&cursor);
    let mut reopened = Spool::Lines.backlog(&spool, &cursor).unwrap();
    assert_eq!(reopened.bytes, counter.lock().unwrap().bytes);
    // A restart can repeat the last acknowledgment. Its bytes were already
    // subtracted when opening the spool, before another record arrived.
    reopened.acknowledged(&cursor);
    assert_eq!(reopened.bytes, record_size);
    reopened.captured_line(0, record_size);
    reopened.acknowledged(&json!({"segment":0,"inner":{"offset":total_bytes}}));
    assert_eq!(reopened.bytes, record_size);
    // Health reads only counters, even if the spool cannot be opened.
    std::fs::rename(&spool, dir.path().join("moved-spool")).unwrap();
    snapshot(&positions, &[(binding, counter)]).unwrap();
    let report: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("health.json")).unwrap()).unwrap();
    assert_eq!(
        report["spools"][0]["unpublished"],
        json!({"bytes":total_bytes-first_bytes,"frames":0})
    );
    assert!(report["observed_at"].is_string());
}

#[devkit::test]
fn media_counters_include_empty_files_and_sidecars_and_exclude_acknowledged_segments() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let (_, binding) =
        super::super::binding("media", &spool, "synthetic", json!({"kind":"screen"})).unwrap();
    let counter = initialize_binding(&dir.path().join("positions"), &binding).unwrap();
    for bytes in [b"".as_slice(), b"synthetic image"] {
        let recording = sinex_source_core::drivers::media::Recording::begin(&spool).unwrap();
        std::fs::write(recording.partial("png"), bytes).unwrap();
        recording.publish("png", json!({})).unwrap();
    }
    let pairs = sinex_source_core::drivers::media::complete(&spool).unwrap();
    let cursor = json!({"last":pairs[0].0});
    let mut counter = counter.lock().unwrap();
    let side = |i: usize| {
        std::fs::metadata(spool.join(format!("{}.json", pairs[i].0)))
            .unwrap()
            .len()
    };
    assert_eq!(counter.bytes, side(0) + side(1) + 15);
    counter.acknowledged(&cursor);
    assert_eq!(counter.bytes, side(1) + 15);
}

#[devkit::test]
fn startup_counts_existing_bytes_without_opening_the_spool_and_rejects_corrupt_positions() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let positions = dir.path().join("positions");
    let (_, binding) = super::super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    std::fs::create_dir(&spool).unwrap();
    let segment = spool.join("000000000000.ndjson");
    let bytes = 8 * 1024 * 1024 * 1024;
    std::fs::File::create(&segment)
        .unwrap()
        .set_len(bytes)
        .unwrap();
    std::fs::set_permissions(&segment, std::fs::Permissions::from_mode(0o000)).unwrap();
    let counter = initialize_binding(&positions, &binding).unwrap();
    assert_eq!(counter.lock().unwrap().bytes, bytes);
    Position::default().save(&positions, &binding.name).unwrap();
    let file = std::fs::read_dir(&positions)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::write(file, b"not JSON").unwrap();
    assert!(
        initialize_binding(&positions, &binding)
            .err()
            .unwrap()
            .contains("state file")
    );
}

#[devkit::test]
fn a_binding_named_health_cannot_overwrite_the_report() {
    let dir = tempfile::tempdir().unwrap();
    let positions = dir.path().join("positions");
    Position::default().save(&positions, "health").unwrap();
    snapshot(&positions, &[]).unwrap();
    assert!(
        Position::load(&positions, "health")
            .unwrap()
            .cursor
            .is_null()
    );
    assert!(dir.path().join("health.json").exists());
}

#[devkit::test]
fn startup_counts_an_unacknowledged_batch_once_and_then_counts_new_capture() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let positions = dir.path().join("positions");
    std::fs::create_dir(&spool).unwrap();
    std::fs::write(spool.join("000000000000.ndjson"), b"one\ntwo\npartial").unwrap();
    let (_, binding) = super::super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let before = json!({"segment":0,"inner":{"offset":4}});
    let after = json!({"segment":0,"inner":{"offset":8}});
    Position {
        cursor: before,
        carry: Value::Null,
        capture_failures: Vec::new(),
    }
    .save(&positions, &binding.name)
    .unwrap();
    let path = std::fs::read_dir(&positions)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path()
        .with_extension("unacknowledged.json");
    let bytes = serde_json::to_vec(&json!({"frames":[],"position":{"cursor":after,"carry":null,"capture_failures":[]},"sources":[],"mismatch":null,"skip_position":null,"records":0})).unwrap();
    hashed_blobs::Preparation::new(&positions)
        .unwrap()
        .plain_into_checked(
            std::fs::OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(path)
                .unwrap(),
            bytes.as_slice(),
            3,
            || Ok::<_, hashed_blobs::Error>(()),
        )
        .unwrap();
    let counter = initialize_binding(&positions, &binding).unwrap();
    let mut counter = counter.lock().unwrap();
    assert_eq!(counter.bytes, 11);
    counter.acknowledged(&after);
    assert_eq!(counter.bytes, 7);
    counter.captured_line(1, 10);
    let next = json!({"segment":1,"inner":{"offset":10}});
    counter.acknowledged(&next);
    assert_eq!(counter.bytes, 0);
}

#[devkit::test]
fn non_utf8_spool_name_keeps_health_reporting() {
    use std::os::unix::ffi::OsStringExt;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir
        .path()
        .join(std::ffi::OsString::from_vec(b"spool-\xff".to_vec()));
    let positions = dir.path().join("positions");
    std::fs::create_dir(&spool).unwrap();
    let (_, binding) = super::super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let counter = initialize_binding(&positions, &binding).unwrap();
    snapshot(&positions, &[(binding, counter)]).unwrap();
    let report: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("health.json")).unwrap()).unwrap();
    assert_eq!(
        report["spools"][0]["spool"],
        spool.to_string_lossy().as_ref()
    );
}

#[devkit::test]
fn binding_errors_are_reported_with_the_reason_and_capture_failure_count() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let positions = dir.path().join("positions");
    let (_, binding) = super::super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    Position {
        capture_failures: vec![sinex_source_core::drivers::producer::CaptureFailure {
            reason: "three identical byte refusals".into(),
            ranges: vec![],
        }],
        ..Position::default()
    }
    .save(&positions, &binding.name)
    .unwrap();
    let counter = initialize_binding(&positions, &binding).unwrap();
    counter.lock().unwrap().error = Some("large-frame bytes are not a frame".into());
    snapshot(&positions, &[(binding, counter)]).unwrap();
    let report: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("health.json")).unwrap()).unwrap();
    assert_eq!(
        report["spools"][0]["state"],
        "error: large-frame bytes are not a frame"
    );
    assert_eq!(report["spools"][0]["capture_failures"], 1);
    assert_eq!(
        report["spools"][0]["last_capture_failure"],
        "three identical byte refusals"
    );
}

/// A stream that cannot run is in the report whether or not it has a
/// capture: listed by spool with its reason and since when, and a planned
/// binding's state says so until its capture delivers a record.
#[devkit::test]
fn streams_that_cannot_run_are_reported_with_their_reason() {
    use sinex_source_core::drivers::live_stream;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("hyprland");
    let unplanned = dir.path().join("screen");
    std::fs::create_dir(&spool).unwrap();
    let positions = dir.path().join("positions");
    let (_, binding) = super::super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let counter = initialize_binding(&positions, &binding).unwrap();
    let since = sinex_model::Timestamp::from_unix_secs(1_800_000_000).unwrap();
    live_stream::mark_unable(
        &spool,
        since,
        live_stream::Outage::Disconnected,
        "no Hyprland instance answers",
    )
    .unwrap();
    live_stream::mark_unable(
        &unplanned,
        since,
        live_stream::Outage::CaptureFailed,
        "capture requires wayland, grim",
    )
    .unwrap();
    let report = || -> Value {
        snapshot(&positions, &[(binding.clone(), counter.clone())]).unwrap();
        serde_json::from_slice(&std::fs::read(dir.path().join("health.json")).unwrap()).unwrap()
    };
    let first = report();
    assert_eq!(
        first["spools"][0]["state"],
        "unable to run: no Hyprland instance answers"
    );
    assert_eq!(
        first["unable_to_run"],
        json!([
            {"spool": spool.to_string_lossy(), "since": "2027-01-15T08:00:00Z",
             "reason": "no Hyprland instance answers"},
            {"spool": unplanned.to_string_lossy(), "since": "2027-01-15T08:00:00Z",
             "reason": "capture requires wayland, grim"},
        ])
    );
    // The stream delivers a line: it runs.
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    writer
        .append(sinex_model::Timestamp::now(), b"workspacev2>>1,a\n")
        .unwrap();
    let second = report();
    assert_eq!(second["spools"][0]["state"], "capturing");
    assert_eq!(second["unable_to_run"].as_array().unwrap().len(), 1);
}
