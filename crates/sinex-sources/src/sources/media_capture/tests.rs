use super::*;
use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
use sinex_source_core::Reader;
use sinex_source_core::{DrainInput, Limits, Source};

#[devkit::test]
fn a_stored_segment_drains_to_one_event_from_its_manifest() {
    let dir = std::env::temp_dir().join(format!("sinex-mc-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let partial = dir.join("x.partial");
    std::fs::write(&partial, b"\xff\xd8jpeg").unwrap();
    media::publish_segment(
        &dir,
        &partial,
        "00000000001000000000-00000000001000000000.screen-DP-3",
        "jpg",
        &json!({"kind": "screen", "started_ns": "1000000000", "ended_ns": "1000000000", "mime": "image/jpeg",
                "target": "DP-3", "width": 3840, "height": 2160}),
    )
    .unwrap();
    let m = driver(dir.clone(), "h".into(), "screen")
        .poll(&Value::Null)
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
    let _ = std::fs::remove_dir_all(dir);
}

#[devkit::test]
fn capture_intervals_must_be_positive_whole_seconds() {
    let spool = std::env::temp_dir();
    let plan = |options: Value| {
        let mut settings = sinex_source_core::Settings::new("h");
        settings.options = options;
        (FORMAT.plan.unwrap())(&spool, &settings)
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
