use super::*;
use serde_json::json;
use sinex_source_core::drivers::{media, producer::Position};

fn media_binding(spool: &Path) -> Binding {
    Binding::of(
        &crate::sources::media_capture::SPEC,
        spool,
        Settings::new("synthetic-host"),
    )
}

#[devkit::test]
fn latched_media_seals_its_original_generation_while_new_capture_continues() {
    let spool = tempfile::tempdir().unwrap();
    let recording = media::Recording::begin(spool.path()).unwrap();
    let original = recording.partial("wav");
    std::fs::write(&original, b"original captured audio generation").unwrap();
    let binding = media_binding(spool.path());
    let (_watcher, receive, latched) = latch_media(std::slice::from_ref(&binding)).unwrap();
    let id = &latched[spool.path()][0];
    assert_eq!(id, "m00000000000000000001");
    assert_eq!(media::active(spool.path()).unwrap().as_ref(), Some(id));
    assert!(media::complete(spool.path()).unwrap().is_empty());

    // Rename between observing no ready pair and checking the partial.
    let metadata = json!({"started_ns":"1798546512000000000",
                          "ended_ns":"1798546513000000000","kind":"audio"});
    let audio = recording.publish("wav", metadata.clone()).unwrap();
    assert!(!original.exists());
    let next = media::Recording::begin(spool.path()).unwrap();
    std::fs::write(next.partial("wav"), b"new live capture").unwrap();
    wait_media(&latched, &receive, &AtomicBool::new(false)).unwrap();
    assert!(next.partial("wav").exists());
    next.publish("wav", metadata.clone()).unwrap();

    let captured = capture(None, &[binding], &AtomicBool::new(false)).unwrap();
    let restored = captured.directory.path().join("spool/0");
    assert_eq!(
        std::fs::read(restored.join(audio.file_name().unwrap())).unwrap(),
        b"original captured audio generation"
    );
    let sidecar: serde_json::Value =
        serde_json::from_slice(&std::fs::read(restored.join(format!("{id}.json"))).unwrap())
            .unwrap();
    assert_eq!(&sidecar["media_segment"], id.as_str());
    assert_eq!(sidecar["started_ns"], metadata["started_ns"]);
    let resumed = media::Recording::begin(&restored).unwrap();
    assert!(
        resumed
            .partial("wav")
            .ends_with("m00000000000000000003.wav.partial")
    );
}

#[devkit::test]
fn failed_or_cancelled_latched_media_remains_unavailable() {
    let spool = tempfile::tempdir().unwrap();
    let recording = media::Recording::begin(spool.path()).unwrap();
    let original = recording.partial("wav");
    std::fs::write(&original, b"unsealed capture").unwrap();
    let (_watcher, receive, latched) = latch_media(&[media_binding(spool.path())]).unwrap();
    assert!(
        wait_media(&latched, &receive, &AtomicBool::new(true))
            .unwrap_err()
            .contains("cancelled")
    );
    // The writer died without removing its partial. A stray file is not
    // evidence of an active recorder, nor can a later recording cover it.
    drop(recording);
    assert!(
        wait_media(&latched, &receive, &AtomicBool::new(false))
            .unwrap_err()
            .contains("abandoned")
    );
    assert_eq!(std::fs::read(original).unwrap(), b"unsealed capture");
}

#[devkit::test]
fn a_restarted_recorder_sets_aside_interrupted_bytes_and_backup_keeps_them() {
    let root = tempfile::tempdir().unwrap();
    let spool = root.path();
    let lost = media::Recording::begin(spool).unwrap();
    let wav = lost.partial("wav");
    let ogg = lost.partial("ogg");
    let side = spool.join("m00000000000000000001.json");
    std::fs::write(&wav, b"original audio").unwrap();
    std::fs::write(&ogg, b"partial encoding").unwrap();
    std::fs::write(&side, br#"{"kind":"audio"}"#).unwrap();
    drop(lost);
    let next = media::Recording::begin(spool).unwrap();
    assert!(!wav.exists() && !ogg.exists());
    assert!(media::complete(spool).unwrap().is_empty());
    std::fs::write(next.partial("wav"), b"complete audio").unwrap();
    next.publish("wav", json!({"kind":"audio"})).unwrap();
    live_stream::mark_stopped(spool, sinex_model::Timestamp::now()).unwrap();
    let mark = std::fs::read(spool.join(live_stream::UNABLE_FILE)).unwrap();
    let copy = capture(None, &[media_binding(spool)], &AtomicBool::new(false)).unwrap();
    for dir in [spool.to_owned(), copy.directory.path().join("spool/0")] {
        assert_eq!(
            std::fs::read(dir.join(live_stream::UNABLE_FILE)).unwrap(),
            mark
        );
        let pairs = media::complete(&dir).unwrap();
        assert_eq!(pairs.len(), 1);
        assert_eq!(std::fs::read(&pairs[0].1).unwrap(), b"complete audio");
        let saved = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap())
            .find(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(media::ABANDONED)
            })
            .unwrap()
            .path();
        let bytes = |path: &Path| std::fs::read(saved.join(path.file_name().unwrap())).unwrap();
        assert_eq!(bytes(&wav), b"original audio");
        assert_eq!(bytes(&ogg), b"partial encoding");
        assert_eq!(bytes(&side), br#"{"kind":"audio"}"#);
    }
}

#[devkit::test]
fn backup_copy_restores_position_carry_and_original_spool_bytes() {
    let root = tempfile::tempdir().unwrap();
    let positions = root.path().join("positions");
    let spool = root.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    std::fs::write(spool.join("resume-cursor"), b"original-journal-cursor").unwrap();
    std::fs::write(
        spool.join("000000000000.ndjson"),
        b"original complete record\n",
    )
    .unwrap();
    let binding = Binding::of(
        &crate::sources::journald::SPEC,
        &spool,
        Settings::new("synthetic-host"),
    );
    let original = Position {
        cursor: json!({"segment":0,"inner":{"offset":0}}),
        carry: json!({"unfinished":"parser state"}),
        capture_failures: Vec::new(),
    };
    original.save(&positions, &binding.name).unwrap();
    let captured = capture(
        Some(&positions),
        std::slice::from_ref(&binding),
        &AtomicBool::new(false),
    )
    .unwrap();
    Position {
        cursor: json!({"segment":9}),
        ..Position::default()
    }
    .save(&positions, &binding.name)
    .unwrap();
    std::fs::remove_file(spool.join("000000000000.ndjson")).unwrap();
    let restored =
        Position::load(&captured.directory.path().join("positions"), &binding.name).unwrap();
    assert_eq!(restored.cursor, original.cursor);
    assert_eq!(restored.carry, original.carry);
    assert_eq!(
        std::fs::read(captured.directory.path().join("spool/0/resume-cursor")).unwrap(),
        b"original-journal-cursor"
    );
    assert_eq!(
        std::fs::read(
            captured
                .directory
                .path()
                .join("spool/0/000000000000.ndjson")
        )
        .unwrap(),
        b"original complete record\n"
    );
}

#[devkit::test]
fn backup_keeps_closed_torn_bytes_and_the_complete_prefix_of_an_open_stream() {
    use sinex_source_core::drivers::live_stream::{SpoolWriter, segment_records};
    use std::io::Write;
    let spool = tempfile::tempdir().unwrap();
    let at = sinex_model::Timestamp::from_unix_secs(123).unwrap();
    let mut expected = Vec::new();
    for i in 0..2 {
        let mut writer = SpoolWriter::open_unwatched(spool.path(), Default::default()).unwrap();
        writer.append(at, b"record\n").unwrap();
        writer.sync().unwrap();
        let path = spool.path().join(format!("{i:012}.stream"));
        let mut complete = std::fs::read(&path).unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"pending")
            .unwrap();
        if i == 0 {
            complete.extend_from_slice(b"pending");
        }
        expected.push(complete);
    }
    let binding = Binding::of(
        &crate::sources::hyprland::SPEC,
        spool.path(),
        Settings::new("synthetic-host"),
    );
    let cut = capture(None, &[binding], &AtomicBool::new(false)).unwrap();
    let restored = cut.directory.path().join("spool/0");
    for (i, bytes) in (0u64..).zip(expected) {
        assert_eq!(
            std::fs::read(restored.join(format!("{i:012}.stream"))).unwrap(),
            bytes
        );
        let mut records = segment_records(&restored, i).unwrap();
        let first = records.next().unwrap().unwrap();
        assert_eq!(first.received, at);
        assert_eq!(first.bytes, b"record\n");
        assert!(records.next().is_none());
    }
}

#[devkit::test]
fn watch_cut_precedes_later_renewal_and_rejects_replacement() {
    let spool = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let path = spool.path().join(live_stream::UNABLE_FILE);
    std::fs::write(&path, b"before").unwrap();
    let original = pin_watch(spool.path(), copy.path()).unwrap();
    std::fs::write(&path, b"after!").unwrap();
    check_watch(spool.path(), original.as_ref()).unwrap();
    assert_eq!(
        std::fs::read(copy.path().join(live_stream::UNABLE_FILE)).unwrap(),
        b"before"
    );
    std::fs::remove_file(&path).unwrap();
    assert!(check_watch(spool.path(), original.as_ref()).is_err());
    std::fs::write(&path, b"replacement").unwrap();
    assert!(check_watch(spool.path(), original.as_ref()).is_err());
    assert!(check_watch(spool.path(), None).is_err());
}

#[devkit::test]
fn backup_requires_every_segment_from_the_saved_position() {
    let spool = tempfile::tempdir().unwrap();
    let positions = tempfile::tempdir().unwrap();
    let binding = Binding::of(
        &crate::sources::hyprland::SPEC,
        spool.path(),
        Settings::new("synthetic-host"),
    );
    for i in [0, 2, 3] {
        std::fs::write(spool.path().join(format!("{i:012}.ndjson")), b"record\n").unwrap();
    }
    let cut = || {
        capture(
            Some(positions.path()),
            std::slice::from_ref(&binding),
            &AtomicBool::new(false),
        )
    };
    assert!(cut().is_err());
    // A held failure before the committed cursor need not be contiguous.
    Position {
        cursor: json!({"segment":2,"inner":null}),
        ..Position::default()
    }
    .save(positions.path(), &binding.name)
    .unwrap();
    let backup = cut().unwrap();
    for i in [0, 2, 3] {
        assert!(
            backup
                .directory
                .path()
                .join(format!("spool/0/{i:012}.ndjson"))
                .exists()
        );
    }
    std::fs::remove_file(spool.path().join("000000000002.ndjson")).unwrap();
    assert!(cut().is_err());
}
