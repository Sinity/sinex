use super::*;
use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
use sinex_source_core::Reader;
use sinex_source_core::test_support::NOW;
use sinex_source_core::{DrainInput, Limits, Source};

#[devkit::test]
fn a_stored_segment_drains_to_one_event_from_its_manifest() {
    let dir = std::env::temp_dir().join(format!("sinex-mc-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let recording = Recording::begin(&dir).unwrap();
    std::fs::write(recording.partial("jpg"), b"\xff\xd8jpeg").unwrap();
    recording.publish(
        "jpg",
        json!({"kind": "screen", "started_ns": "1000000000", "ended_ns": "1000000000", "mime": "image/jpeg",
                "target": "DP-3", "width": 3840, "height": 2160}),
    )
    .unwrap();
    let m = driver(dir.clone(), "h".into(), "screen")
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    let chunks = DeclaredSource {
        spec: SPEC,
        parser: Stateless(MediaParser),
    }
    .drain(DrainInput {
        source: SPEC.name,
        class: SPEC.class,
        material: MaterialId::new(),
        bytes: m.bytes.as_slice().into(),
        records: &m.records,
        carry: Value::Null,
        reading_order: &|a| ReadingOrder(a as i64),
        limits: Limits::default(),
        manifest: &m.manifest,
    })
    .unwrap();
    let events: Vec<_> = chunks
        .iter()
        .flat_map(|c| &c.outcomes)
        .flat_map(|o| match o {
            RecordOutcome::Events { events, .. } => events.clone(),
            RecordOutcome::Failure { reason, .. } => panic!("{reason}"),
        })
        .collect();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_type, "media.segment");
    assert_eq!(events[0].payload["width"], 3840);
    assert_eq!(events[0].payload["bytes"], 6);
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
fn capture_intervals_must_be_positive_whole_seconds() {
    let spool = std::env::temp_dir();
    let plan = |options: Value| {
        let mut settings = sinex_source_core::Settings::new("h");
        settings.options = options;
        FORMAT.plan(&spool, &settings)
    };
    assert!(plan(json!({"kind": "screen", "every": 30})).is_ok());
    assert!(plan(json!({"kind": "audio"})).is_ok());
    assert!(plan(json!({"kind": "audio", "segment": "120"})).is_ok());
    for options in [
        json!({"kind": "screen", "every": 0}),
        json!({"kind": "screen", "every": "0"}),
        json!({"kind": "screen", "every": "often"}),
        json!({"kind": "audio", "segment": 0}),
        json!({"kind": "audio", "segment": -5}),
    ] {
        assert!(plan(options.clone()).is_err(), "{options}");
    }
}

/// Every segment in the spool, oldest first, read through the media driver
/// and parser: the event type, the payload and the stored bytes of each.
fn read_spool(spool: &std::path::Path) -> Vec<(String, Value, Vec<u8>)> {
    let mut reader = driver(spool.to_owned(), "h".into(), "screen");
    let mut cursor = Value::Null;
    let mut out = Vec::new();
    while let Some(m) = reader.poll(NOW, &cursor).unwrap().material {
        let chunks = DeclaredSource {
            spec: SPEC,
            parser: Stateless(MediaParser),
        }
        .drain(DrainInput {
            source: SPEC.name,
            class: SPEC.class,
            material: m.id,
            bytes: m.bytes.as_slice().into(),
            records: &m.records,
            carry: Value::Null,
            reading_order: &|a| ReadingOrder(a as i64),
            limits: Limits::default(),
            manifest: &m.manifest,
        })
        .unwrap();
        for outcome in chunks.iter().flat_map(|c| &c.outcomes) {
            match outcome {
                RecordOutcome::Events { events, .. } => out.extend(
                    events
                        .iter()
                        .map(|e| (e.event_type.clone(), e.payload.clone(), m.bytes.clone())),
                ),
                RecordOutcome::Failure { reason, .. } => panic!("{reason}"),
            }
        }
        cursor = (m.cursor_at)(m.bytes.len()).unwrap();
    }
    out
}

/// One output's still fails while another's succeeds: the failure is a gap
/// for that output holding the program's exit status and error text, the
/// other still is kept, and the failed output's next still is kept too.
#[devkit::test]
fn a_failed_still_is_a_gap_for_its_output_and_the_next_still_is_kept() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let refusing = dir.path().join("refuse-left");
    std::fs::write(&refusing, b"").unwrap();
    // Stands in for the screenshot program: `-o OUTPUT ... FILE`.
    let still = dir.path().join("still");
    std::fs::write(
        &still,
        format!(
            "#!/bin/sh\noutput=$2\nfor last; do :; done\nif [ \"$output\" = left ] && [ -e '{}' ]; then\n  echo 'compositor refused the output' >&2\n  exit 3\nfi\nprintf 'still of %s' \"$output\" > \"$last\"\n",
            refusing.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&still, std::fs::Permissions::from_mode(0o755)).unwrap();
    let stop = sinex_source_core::capture::CaptureStop::new(NOW, None);
    let outputs = |_: &sinex_source_core::capture::CaptureStop| {
        vec![
            ("left".to_owned(), 800, 600),
            ("right".to_owned(), 800, 600),
        ]
    };
    let programs = ScreenPrograms {
        still: still.as_os_str(),
        outputs: &outputs,
    };
    let published = |kind: &str, target: &str| {
        media::complete(&spool)
            .unwrap_or_default()
            .iter()
            .filter(|(stem, _)| {
                let sidecar: Value = serde_json::from_slice(
                    &std::fs::read(spool.join(format!("{stem}.json"))).unwrap(),
                )
                .unwrap();
                sidecar["kind"] == kind && sidecar["target"] == target
            })
            .count()
    };
    std::thread::scope(|scope| {
        let capture =
            scope.spawn(|| capture_screen(&spool, Duration::from_millis(20), &stop, &programs));
        // The first cycle: a gap for the left output, a still of the right.
        while published("gap", "left") == 0 || published("screen", "right") == 0 {
            std::thread::yield_now();
        }
        assert_eq!(published("screen", "left"), 0, "no still was completed");
        // The output recovers: its next still is taken.
        std::fs::remove_file(&refusing).unwrap();
        while published("screen", "left") == 0 {
            std::thread::yield_now();
        }
        stop.stop();
        capture.join().unwrap().unwrap();
    });
    let read = read_spool(&spool);
    let gaps: Vec<_> = read
        .iter()
        .filter(|(kind, _, _)| kind == "capture.gap")
        .collect();
    assert!(!gaps.is_empty());
    for (_, gap, stored) in &gaps {
        assert_eq!(gap["stream"], "session.media:screen:left");
        assert_eq!(gap["reason"], "capture_failed");
        assert!(gap["start"].is_string() && gap["start"] == gap["end"]);
        let failure: Value = serde_json::from_slice(stored).unwrap();
        assert_eq!(failure["exit_status"], 3);
        assert_eq!(failure["stderr"], "compositor refused the output\n");
    }
    let stills = |target: &str| -> Vec<&Vec<u8>> {
        read.iter()
            .filter(|(kind, payload, _)| kind == "media.segment" && payload["target"] == target)
            .map(|(_, _, stored)| stored)
            .collect()
    };
    assert!(
        stills("right").len() >= gaps.len(),
        "the other output kept going"
    );
    assert!(
        stills("right")
            .iter()
            .all(|still| *still == b"still of right")
    );
    assert!(
        !stills("left").is_empty(),
        "the recovered output is captured again"
    );
    assert!(
        stills("left")
            .iter()
            .all(|still| *still == b"still of left")
    );
    // No leftovers of the failed attempts stay in the spool.
    let leftovers: Vec<_> = std::fs::read_dir(&spool)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".partial"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

/// Nothing was taken between two runs of capture: one gap names that time,
/// and the stills of the second run do not erase it.
#[devkit::test]
fn the_time_between_two_captures_is_a_gap() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let outputs = |_: &sinex_source_core::capture::CaptureStop| Vec::new();
    let programs = ScreenPrograms {
        still: "false".as_ref(),
        outputs: &outputs,
    };
    let run = || {
        let stop = sinex_source_core::capture::CaptureStop::new(NOW, None);
        stop.stop();
        capture_screen(&spool, Duration::from_millis(20), &stop, &programs).unwrap();
        stop.stopped_at().unwrap()
    };
    let stopped = run();
    assert_eq!(read_spool(&spool), []);
    let restarted = Timestamp::now();
    run();
    let read = read_spool(&spool);
    assert_eq!(read.len(), 1);
    let (kind, gap, _) = &read[0];
    assert_eq!(kind, "capture.gap");
    assert_eq!(gap["stream"], "session.media:screen:all");
    assert_eq!(gap["reason"], "not_running");
    let at = |field: &str| serde_json::from_value::<Timestamp>(gap[field].clone()).unwrap();
    assert!(stopped <= at("start") && at("start") <= restarted);
    assert!(restarted <= at("end"));
}
