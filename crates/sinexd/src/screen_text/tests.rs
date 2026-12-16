use super::*;
use sinex_model::event_types::session::MediaSegment;
fn segment(text: Option<&str>) -> MediaSegment {
    MediaSegment {
        kind: "screen".into(),
        started_at: sinex_model::Timestamp::from_unix_secs(0).unwrap(),
        ended_at: sinex_model::Timestamp::from_unix_secs(0).unwrap(),
        mime: "image/png".into(),
        bytes: 7,
        target: None,
        width: None,
        height: None,
        accessibility_text: text.map(str::to_owned),
    }
}
#[devkit::test]
fn accessibility_text_wins_without_reading_bytes_or_starting_ocr() {
    for text in ["Recorded widget text", ""] {
        let (method, actual) =
            text_for(&segment(Some(text)), None, || panic!("OCR must not run")).unwrap();
        assert_eq!(method, "accessibility");
        assert_eq!(actual, text);
    }
}
#[devkit::test]
fn absent_accessibility_uses_local_ocr_and_preserves_an_unavailable_engine() {
    assert_eq!(
        text_for(&segment(None), Some("local/v1"), || Ok("OCR words".into())).unwrap(),
        ("local/v1".into(), "OCR words".into())
    );
    assert!(
        text_for(&segment(None), None, || panic!("no engine"))
            .unwrap_err()
            .to_string()
            .contains("no local OCR")
    );
}
#[devkit::test]
fn accessible_text_is_derived_from_the_guarded_frame_without_material_read() {
    let frame = Event::build(
        &segment(Some("widget text")),
        "synthetic.screen",
        Origin::Record {
            location: sinex_model::RecordLocation {
                material: sinex_model::MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Guarded,
    )
    .unwrap();
    let producer = ScreenText {
        engine: None,
        languages: "eng".into(),
        stop: Default::default(),
    };
    assert_eq!(producer.reads_for(&frame), Reads::Nothing);
    let output = producer
        .derive(
            Input {
                event: &frame,
                bytes: None,
            },
            &Env::at(
                frame.ts_orig.at.unwrap(),
                sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                    .expect("fixture day setting"),
            ),
        )
        .unwrap();
    assert_eq!(
        output[0].origin,
        Origin::Derived {
            parents: vec![frame.id]
        }
    );
    assert_eq!(output[0].class, Class::Guarded);
    assert_eq!(output[0].payload["text"], "widget text");
    assert_eq!(output[0].payload["engine"], "accessibility");
}

/// A reader that never finishes, writing its PID first so the test can see
/// that the whole group was reaped.
fn stalled(pid_file: &std::path::Path) -> Vec<String> {
    vec![
        "sh".into(),
        "-c".into(),
        format!("echo $$ > {}; sleep 600 & wait", pid_file.display()),
    ]
}

fn gone(pid_file: &std::path::Path) -> bool {
    let pid = std::fs::read_to_string(pid_file).unwrap();
    !std::path::Path::new(&format!("/proc/{}", pid.trim())).exists()
}

#[devkit::test]
fn a_stalled_reader_is_stopped_and_reaped_at_its_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    let command = stalled(&pid_file);
    let command: Vec<&str> = command.iter().map(String::as_str).collect();
    let error = read_within(
        b"still",
        &command,
        Duration::from_millis(500),
        &AtomicBool::new(false),
    )
    .unwrap_err();
    assert!(error.to_string().contains("did not finish"), "{error}");
    assert!(gone(&pid_file));
}

#[devkit::test]
fn shutdown_stops_a_waiting_reader() {
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("pid");
    let command = stalled(&pid_file);
    let stop = Arc::new(AtomicBool::new(false));
    let setter = stop.clone();
    let started = pid_file.clone();
    let signal = std::thread::spawn(move || {
        while !started.exists() {
            std::thread::sleep(Duration::from_millis(10));
        }
        setter.store(true, Ordering::Relaxed);
    });
    let command: Vec<&str> = command.iter().map(String::as_str).collect();
    let error = read_within(b"still", &command, Duration::from_secs(3600), &stop).unwrap_err();
    signal.join().unwrap();
    assert!(error.to_string().contains("shutdown"), "{error}");
    assert!(gone(&pid_file));
}

#[devkit::test]
fn a_finished_reader_returns_its_text_file() {
    let command = [
        "sh",
        "-c",
        "printf ' words \\n' > \"$1.txt\"",
        "reader",
        "{output}",
    ];
    assert_eq!(
        read_within(
            b"still",
            &command,
            Duration::from_secs(60),
            &AtomicBool::new(false)
        )
        .unwrap(),
        "words"
    );
}

#[devkit::test]
fn a_covered_segment_never_starts_the_engine_and_an_uncovered_one_fails_retryably() {
    let stop = AtomicBool::new(false);
    // Known empty accessibility text is a reading; OCR must not run.
    let (method, text) = text_for(&segment(Some("")), Some("tesseract 5"), || {
        panic!("OCR must not run for covered text")
    })
    .unwrap();
    assert_eq!((method.as_str(), text.as_str()), ("accessibility", ""));
    // The uncovered segment goes through the bounded reader and fails as an
    // input error, not as empty text.
    let failed = text_for(&segment(None), Some("tesseract 5"), || {
        read_within(
            b"still",
            &["sh", "-c", "exit 3"],
            Duration::from_secs(60),
            &stop,
        )
    })
    .unwrap_err();
    assert!(failed.to_string().contains("exited"), "{failed}");
}

#[devkit::test]
fn configured_languages_change_the_reader_version() {
    let version = |languages: &str| {
        ScreenText {
            engine: Some("tesseract 5".into()),
            languages: languages.into(),
            stop: Default::default(),
        }
        .version()
    };
    assert_ne!(version("eng"), version("eng+pol"));
}
