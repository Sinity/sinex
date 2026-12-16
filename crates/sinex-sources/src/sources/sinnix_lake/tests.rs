use super::lanes::LakeEvent;
use super::*;
use serde_json::json;

fn envelope_line(lane: &str, seq: i64, payload: Value) -> Map<String, Value> {
    json!({"schema": "sinnix-capture-v1", "schema_version": 1, "lane": lane,
        "ts": 1_760_000_000.25, "host": "synthetic-host", "seq": seq,
        "payload": payload, "raw_ref": null})
    .as_object()
    .unwrap()
    .clone()
}

fn text_copy() -> Value {
    json!({"category":"text","mime":"text/plain","text":"synthetic","size":9,
           "source_window":{"class":"synthetic-app","title":"synthetic"}})
}

fn parse(source: &str, record: &Map<String, Value>) -> Result<Vec<LakeEvent>, RecordError> {
    let parser = EnvelopeParser {
        lake_source: lake_source(source).unwrap(),
        material_only: false,
    };
    parser
        .parse(
            record,
            &sequence::Carry::default(),
            &sinex_source_core::RecordContext::none(),
        )
        .map(|(events, _)| events)
}

fn one(source: &str, lane: &str, payload: Value) -> LakeEvent {
    let mut events = parse(source, &envelope_line(lane, 1, payload)).unwrap();
    assert_eq!(events.len(), 1, "{lane}: {events:?}");
    events.remove(0)
}

fn envelope_time() -> Timestamp {
    Timestamp::from_unix_ns(1_760_000_000_250_000_000).unwrap()
}

#[devkit::test]
fn stream_owned_lanes_keep_the_observed_record_for_derivations() {
    for (source, lanes) in [
        ("desktop.clipboard", vec!["clipboard", "primary"]),
        ("desktop.notifications", vec!["notifications"]),
        ("desktop.media", vec!["mpris"]),
        ("desktop.a11y", vec!["a11y"]),
        ("desktop.idle-inhibitor", vec!["idle-inhibitors"]),
        ("media.screen", vec!["screen-frames"]),
        (
            "media.audio",
            vec!["audio-devices", "audio-topology", "audio-index"],
        ),
        ("network.netflow", vec!["netflow"]),
    ] {
        for lane in lanes {
            let payload = json!({"kind":"provider-kind", "value":[1,null,"original"]});
            let mut record = envelope_line(lane, u32::MAX as i64 + 1, payload.clone());
            record.insert("raw_ref".into(), json!("capture.bin"));
            let events = parse(source, &record).unwrap();
            let [LakeEvent::Observation(observed)] = events.as_slice() else {
                panic!("{source}/{lane} did not keep its observation")
            };
            assert_eq!(observed.payload, payload);
            assert_eq!(observed.seq, u32::MAX as u64 + 1);
            assert_eq!(observed.host, "synthetic-host");
            assert_eq!(observed.lane, lane);
            assert_eq!(observed.raw_ref.as_deref(), Some("capture.bin"));
            assert_eq!(observed.observed_at, envelope_time());
            assert_eq!(
                lake_source(source).unwrap().spec.event_types,
                &["lake.observed", "capture.gap"]
            );
        }
    }
}

#[devkit::test]
fn historical_clipboard_keeps_observations_with_binary_text() {
    for lane in ["clipboard", "primary"] {
        let mut payload = text_copy();
        payload["text"] = json!("first\0second");
        let record = envelope_line(lane, 1, payload.clone());
        let events = parse("desktop.clipboard", &record).unwrap();
        let [LakeEvent::Observation(observed)] = events.as_slice() else {
            panic!("missing clipboard observation");
        };
        payload.as_object_mut().unwrap().remove("text");
        assert_eq!(observed.payload, payload);
        assert_eq!(record["payload"]["text"].as_str(), Some("first\0second"));
    }
}

#[devkit::test]
fn browsing_lanes_become_links_and_reading_changes() {
    let LakeEvent::Link(link) = one(
        "browser.navigation",
        "browser-nav-edges",
        json!({"source_url":"https://example.test/a","source_title":"A",
               "target_url":"https://example.test/b","anchor_text":"B","trigger":"click",
               "ts":1_760_000_002.0}),
    ) else {
        panic!("not a link")
    };
    assert_eq!(link.to_url.as_deref(), Some("https://example.test/b"));
    assert_eq!(
        link.followed_at,
        Timestamp::from_unix_secs(1_760_000_002).unwrap()
    );
    let LakeEvent::Reading(item) = one(
        "reading.stack",
        "reading-stack",
        json!({"event":"push","url":"https://example.test/b","title":"B","note":null,
               "pushed_at":1_760_000_003.0}),
    ) else {
        panic!("not a reading change")
    };
    assert_eq!(item.action, "push");
}

#[devkit::test]
fn chromium_api_visits_preserve_the_reported_ids_and_transition() {
    let payload = json!({
        "capture_id": "fixture-visit",
        "source": "chrome.history.getVisits",
        "profile": "fixture-profile-installation",
        "url": "https://example.test/",
        "visit": {"id": "17", "visitId": "41", "referringVisitId": "39",
                  "visitTime": 1_760_000_000_250.0, "transition": "link", "isLocal": true}
    });
    let LakeEvent::Observation(visit) = one(
        "browser.chromium-history-api",
        "chromium-history-api",
        payload.clone(),
    ) else {
        panic!("expected browser API observation")
    };
    assert_eq!(visit.payload, payload);
    assert_eq!(visit.observed_at, envelope_time());
    assert_eq!(visit.lane, "chromium-history-api");
}

#[devkit::test]
fn a_device_sample_is_one_event_per_device() {
    let batteries = parse(
        "machine.peripheral",
        &envelope_line(
            "bt-battery",
            1,
            json!([{"device_address":"00:00","device_alias":"a","percentage":50,"source":"bluez"},
                   {"device_address":"00:01","device_alias":"b","percentage":75.5}]),
        ),
    )
    .unwrap();
    assert_eq!(batteries.len(), 2);
    let LakeEvent::Battery(second) = &batteries[1] else {
        panic!("not a battery")
    };
    assert_eq!(second.percent, Some(75.5));
    assert_eq!(second.reported_by, "bluez");
    assert!(
        parse(
            "machine.peripheral",
            &envelope_line("bt-battery", 2, json!([]))
        )
        .unwrap()
        .is_empty(),
        "an empty sample has no device to report"
    );
    let LakeEvent::Battery(keyboard) = one(
        "machine.peripheral",
        "logitech",
        json!({"devices":[{"name":"Keyboard","unit_id":"1","battery_percent":100,
                           "battery_mv":4200,"battery_status":"FULL"}]}),
    ) else {
        panic!("not a battery")
    };
    assert_eq!(keyboard.reported_by, "solaar");
    assert_eq!(keyboard.millivolts, Some(4200));
    assert!(matches!(
        one(
            "machine.peripheral",
            "bt-audio",
            json!([{"device_address":"00:00","device_alias":"s","uuid":"u","state":"active",
                    "codec":255,"volume":42}]),
        ),
        LakeEvent::BluetoothAudio(_)
    ));
    let LakeEvent::Display(display) = one(
        "desktop.display",
        "monitor",
        json!({"brightness":50,"contrast":null,"power_sl":4,"input_sl":16}),
    ) else {
        panic!("not a display sample")
    };
    assert_eq!(display.power_mode, Some(4));
    assert_eq!(display.contrast, None);
}

#[devkit::test]
fn an_air_sample_is_keyed_by_the_sensor_clock_under_either_lane_name() {
    for lane in ["awair", "environment"] {
        let LakeEvent::Air(air) = one(
            "environment.awair",
            lane,
            json!({"timestamp":"2025-10-09T08:53:20.5Z","score":90,"temp":21.5,"humid":40.0,
                   "co2":600,"voc":250,"pm25":1,"dew_point":7.5}),
        ) else {
            panic!("not an air sample")
        };
        assert_eq!(
            air.sampled_at,
            Timestamp::from_unix_ns(1_760_000_000_500_000_000).unwrap()
        );
        assert_eq!(air.co2_ppm, Some(600.0));
        assert_eq!(air.extra["dew_point"], json!(7.5));
    }
}

#[devkit::test]
fn unbound_lanes_and_bad_envelopes_fail() {
    assert!(parse("desktop.clipboard", &envelope_line("mpris", 1, text_copy())).is_err());
    let mut bad = envelope_line("clipboard", 1, text_copy());
    bad.insert("schema".into(), json!("other"));
    assert!(parse("desktop.clipboard", &bad).is_err());
    let mut bad = envelope_line("clipboard", 1, text_copy());
    bad.remove("seq");
    assert!(parse("desktop.clipboard", &bad).is_err());
    let wrong_type = envelope_line("clipboard", 1, json!({"text": 4}));
    assert!(matches!(
        parse("desktop.clipboard", &wrong_type).unwrap()[0],
        LakeEvent::Observation(_)
    ));
}

#[devkit::test]
fn every_lane_maps_to_its_sources_declared_event_types() {
    use sinex_model::Payloads;
    let samples = [
        ("desktop.clipboard", "clipboard", text_copy()),
        ("desktop.media", "mpris", json!({"player":"p"})),
        ("desktop.display", "monitor", json!({})),
        ("network.netflow", "netflow", json!({})),
        ("environment.awair", "environment", json!({})),
    ];
    for (source, lane, payload) in samples {
        let spec = &lake_source(source).unwrap().spec;
        for event in parse(source, &envelope_line(lane, 1, payload)).unwrap() {
            let built = event
                .build(
                    source,
                    sinex_model::Origin::Record {
                        location: sinex_model::RecordLocation {
                            material: sinex_model::MaterialId::new(),
                            record_offset: 0,
                        },
                        output_index: 0,
                    },
                    sinex_model::ReadingOrder(0),
                    [0; 32],
                    Class::Open,
                )
                .unwrap();
            assert!(
                spec.event_types.contains(&built.event_type.as_str()),
                "{source} emits {} it does not declare",
                built.event_type
            );
        }
    }
}

#[devkit::test]
fn day_files_skip_index_and_sidecars() {
    let root = std::env::temp_dir().join(format!("sinex-lake-{}", uuid::Uuid::now_v7()));
    let dir = root.join("activity/desktop/notification");
    std::fs::create_dir_all(&dir).unwrap();
    for f in [
        "notifications-20261001.jsonl",
        "notifications-index.jsonl",
        "notifications-20261001.jsonl.hw",
        "notifications.seq",
    ] {
        std::fs::write(dir.join(f), b"").unwrap();
    }
    let files = day_files(
        &root,
        "synthetic-host",
        lake_source("desktop.notifications").unwrap(),
        &InputAccess::Local,
    )
    .unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].ends_with("notifications-20261001.jsonl"));
    std::fs::remove_dir_all(&root).unwrap();
}

#[devkit::test]
fn no_host_coupling_in_lake_machine_lanes() {
    let root = tempfile::tempdir().unwrap();
    for host in ["synthetic-host", "other-host"] {
        let dir = root.path().join("device").join(host).join("netflow");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("netflow-20261001.jsonl"), b"").unwrap();
    }
    let files = day_files(
        root.path(),
        "synthetic-host",
        lake_source("network.netflow").unwrap(),
        &InputAccess::within(vec![root.path().to_owned()]),
    )
    .unwrap();
    assert_eq!(
        files,
        [root
            .path()
            .join("device/synthetic-host/netflow/netflow-20261001.jsonl")]
    );
}

#[devkit::test]
fn source_names_and_parsers_are_unique() {
    let mut names: Vec<_> = LAKE_SOURCES.iter().map(|l| l.spec.name).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), LAKE_SOURCES.len());
    assert!(
        LAKE_SOURCES
            .iter()
            .all(|l| l.spec.parser.ends_with(l.spec.name))
    );
}

#[devkit::test]
fn malformed_envelope_coordinates_and_out_of_range_times_fail() {
    let source = "desktop.clipboard";
    let valid = envelope_line("clipboard", 1, text_copy());
    for (field, value) in [
        ("host", json!(null)),
        ("host", json!("")),
        ("seq", json!(-1)),
        ("seq", json!("1")),
        ("raw_ref", json!({})),
        ("ts", json!(1e300)),
        ("ts", json!(-1e300)),
    ] {
        let mut record = valid.clone();
        record.insert(field.into(), value);
        assert!(parse(source, &record).is_err(), "{field}: {record:?}");
    }
}

#[devkit::test]
fn an_unreadable_lane_directory_is_not_an_empty_lake() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("activity/desktop");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("clipboard"), "not a directory").unwrap();
    let error =
        (FORMAT.plan.unwrap())(dir.path(), &sinex_source_core::binding::Settings::default())
            .unwrap_err();
    assert!(error.contains("clipboard"), "{error}");
}

#[devkit::test]
fn a_missing_lake_root_is_not_an_empty_lake() {
    let directory = tempfile::tempdir().unwrap();
    assert!(
        (FORMAT.plan.unwrap())(
            &directory.path().join("missing"),
            &sinex_source_core::binding::Settings::default()
        )
        .is_err()
    );
    assert!(
        (FORMAT.plan.unwrap())(
            directory.path(),
            &sinex_source_core::binding::Settings::default()
        )
        .unwrap()
        .is_empty()
    );
}

#[devkit::test]
fn no_host_coupling_in_any_lake_lane_directory() {
    for lake in LAKE_SOURCES {
        for dir in lake.dirs {
            assert!(!dir.starts_with('/'), "{dir}");
            if let Some(machine) = dir.strip_prefix("device/") {
                assert!(
                    machine.starts_with("{host}/"),
                    "{dir} names a machine instead of the binding's host"
                );
            }
        }
    }
}

#[devkit::test]
fn material_only_bindings_keep_bytes_and_real_gaps() {
    use sinex_model::{Batch, RecordOutcome, RunId};
    use sinex_source_core::discovery::{DiscoveryContext, SourceConfig};
    use sinex_source_core::{MaterialSink, Settings};
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Sink(std::sync::Mutex<BTreeMap<String, Vec<u8>>>);
    impl MaterialSink for Sink {
        fn put_file(&self, path: &Path) -> Result<String, String> {
            self.put(&std::fs::read(path).map_err(|error| error.to_string())?)
        }
        fn put(&self, bytes: &[u8]) -> Result<String, String> {
            let hash = format!("blake3:{}", blake3::hash(bytes).to_hex());
            self.0.lock().unwrap().insert(hash.clone(), bytes.to_vec());
            Ok(hash)
        }
    }

    let root = tempfile::tempdir().unwrap();
    let mut originals = BTreeMap::new();
    for (name, lane) in [
        ("network.netflow", "netflow"),
        ("desktop.clipboard", "clipboard"),
    ] {
        let source = lake_source(name).unwrap();
        let dir = root
            .path()
            .join(source.dirs[0].replace("{host}", "synthetic-host"));
        std::fs::create_dir_all(&dir).unwrap();
        let mut bytes = Vec::new();
        for seq in [1, 2, 5, 8, 9, 11] {
            let mut record = envelope_line(lane, seq, json!({"original": seq}));
            if seq == 8 {
                record.remove("host");
            }
            serde_json::to_writer(&mut bytes, &record).unwrap();
            bytes.push(b'\n');
        }
        std::fs::write(dir.join(format!("{lane}-20261001.jsonl")), &bytes).unwrap();
        originals.insert(name, bytes);
    }

    // Discovery must apply the setting only to its selected source, including
    // when one input format plans several sources from the same root.
    for selected in originals.keys() {
        let context = DiscoveryContext {
            host: "synthetic-host".into(),
            inputs: BTreeMap::from([("sinnix-lake".into(), vec![root.path().to_owned()])]),
            sources: BTreeMap::from([(
                (*selected).into(),
                SourceConfig {
                    options: if *selected == "desktop.clipboard" {
                        json!({"material_only": true, "selection": "primary"})
                    } else {
                        json!({"material_only": true})
                    },
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        let inputs = crate::discovery::discover_format(&FORMAT, &context);
        let bindings: Vec<_> = inputs
            .into_iter()
            .flat_map(|input| input.bindings)
            .collect();
        assert_eq!(bindings.len(), 2);
        for binding in bindings {
            // The same saved binding settings must drive a later replay.
            let binding: binding::Binding =
                serde_json::from_value(serde_json::to_value(binding).unwrap()).unwrap();
            let source = (FORMAT.source)(&binding).unwrap();
            let mut reader = (FORMAT.reader.unwrap())(&binding)
                .unwrap()
                .into_polled()
                .unwrap();
            let acquired = reader.poll(&Value::Null).unwrap();
            let sink = Sink::default();
            let batches = sinex_source_core::drivers::batches(
                source.as_ref(),
                &binding.name,
                RunId::new(),
                acquired,
                Value::Null,
                &sink,
                sinex_source_core::Limits {
                    max_events: 1,
                    max_bytes: usize::MAX,
                },
            )
            .unwrap();
            let original = &originals[binding.source.as_str()];
            let hash = format!("blake3:{}", blake3::hash(original).to_hex());
            assert_eq!(sink.0.lock().unwrap().get(&hash), Some(original));
            assert!(
                batches
                    .iter()
                    .flat_map(Batch::stored_bytes)
                    .any(|blob| blob == hash)
            );
            let events: Vec<_> = batches.iter().flat_map(Batch::events).collect();
            let ordinary = events
                .iter()
                .filter(|event| event.event_type == "lake.observed")
                .count();
            assert_eq!(ordinary, if binding.source == *selected { 0 } else { 5 });
            let gaps: Vec<_> = events
                .iter()
                .filter(|event| event.event_type == "capture.gap")
                .map(|event| event.payload["sequence"].clone())
                .collect();
            assert_eq!(
                gaps,
                [
                    json!({"first_missing": 3, "last_missing": 4}),
                    json!({"first_missing": 10, "last_missing": 10}),
                ],
                "material-only records count for continuity; a failed envelope makes its interval unknown"
            );
            assert_eq!(
                batches
                    .iter()
                    .flat_map(|batch| &batch.records)
                    .filter(|record| matches!(record, RecordOutcome::Failure { .. }))
                    .count(),
                1
            );
        }
    }

    // The command-line form uses the existing declared boolean conversion.
    for option in [json!(false), json!("false"), json!(true), json!("true")] {
        let settings = Settings {
            options: json!({"material_only": option}),
            ..Settings::new("synthetic-host")
        };
        let bindings = (FORMAT.plan.unwrap())(root.path(), &settings).unwrap();
        assert!(
            bindings
                .iter()
                .all(|binding| (FORMAT.source)(binding).is_ok())
        );
    }
}

#[devkit::test]
fn invalid_lake_options_fail_planning_and_source_construction() {
    let root = tempfile::tempdir().unwrap();
    for options in [
        json!({"material_only": "sometimes"}),
        json!({"material_only": 1}),
        json!({"material_only": null}),
        json!([]),
        json!(true),
    ] {
        let settings = binding::Settings {
            options: options.clone(),
            ..binding::Settings::new("synthetic-host")
        };
        assert!(
            (FORMAT.plan.unwrap())(root.path(), &settings).is_err(),
            "{options}"
        );
        for source in ["network.netflow", "desktop.clipboard"] {
            let binding = binding::Binding::of(
                &lake_source(source).unwrap().spec,
                &root.path().join("capture-20261001.jsonl"),
                settings.clone(),
            );
            assert!((FORMAT.source)(&binding).is_err(), "{source}: {options}");
        }
    }
}

/// A 64 by 64 RGBA image sent as the `image-data` hint.
fn pixels() -> Vec<u8> {
    (0..64 * 64 * 4).map(|i| (i % 251) as u8).collect()
}

/// A notification's raw image stays in the stored record; the reading holds
/// its description and no pixel values, and what would be indexed as text
/// holds the notification's words and none of the pixels.
#[devkit::test]
fn a_notification_image_is_described_and_its_pixels_stay_in_the_record() {
    use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
    let line = serde_json::to_vec(&envelope_line(
        "notifications",
        1,
        json!({"app_name": "synthetic-app", "summary": "Backup finished", "body": "all files copied",
            "hints": {"urgency": 1, "image-data": [64, 64, 256, true, 8, 4, pixels()]}}),
    ))
    .unwrap();
    let source = lake_source("desktop.notifications").unwrap();
    let read = |bytes: &[u8]| {
        let chunks = sinex_source_core::drain(
            &EnvelopeParser {
                lake_source: source,
                material_only: false,
            },
            sinex_source_core::DrainInput {
                manifest: sinex_source_core::RecordContext::none().manifest,
                source: source.spec.name,
                class: Class::Open,
                material: MaterialId(uuid::Uuid::nil()),
                bytes: bytes.into(),
                records: &[(0, bytes.len())],
                carry: Value::Null,
                reading_order: &|offset| ReadingOrder(offset as i64),
                limits: sinex_source_core::Limits::default(),
            },
        )
        .unwrap();
        let RecordOutcome::Events { location, events } = &chunks[0].outcomes[0] else {
            panic!("{:?}", chunks[0].outcomes)
        };
        (location.unwrap(), events[0].clone())
    };
    let (location, event) = read(&line);
    assert_eq!(
        event.payload["payload"]["hints"],
        json!({"urgency": 1, "image-data": {"width": 64, "height": 64, "rowstride": 256,
            "has_alpha": true, "bits_per_sample": 8, "channels": 4, "pixel_bytes": 16384}})
    );
    assert!(
        serde_json::to_vec(&event.payload).unwrap().len() < 1024,
        "the reading holds no pixel array"
    );
    // The pixels read back from the record the reading cites.
    assert_eq!(location.record_offset, 0);
    let stored: Value = serde_json::from_slice(&line[location.record_offset as usize..]).unwrap();
    let stored: Vec<u8> = stored["payload"]["hints"]["image-data"][6]
        .as_array()
        .unwrap()
        .iter()
        .map(|byte| byte.as_u64().unwrap() as u8)
        .collect();
    assert_eq!(stored, pixels());
    // Text indexing takes a payload's strings: the summary's words, no pixels.
    let text = sinex_model::search_text::text(&event.payload, &[]);
    assert_eq!(
        text,
        "2025 10 09t08 53 20.25z notifications synthetic host synthetic app backup finished all files copied"
    );
    // Reading the stored bytes again gives the same identity and reading.
    let (again_at, again) = read(&line);
    assert_eq!(again_at, location);
    assert_eq!(again.equivalence_key, event.equivalence_key);
    assert_eq!(again.record_hash, event.record_hash);
    assert_eq!(again.payload, event.payload);
}

/// The same visit seen through the browser's history API and in its
/// database is two readings of two sources. The API reading holds what the
/// API gave (a transition label); the stored duration and the transition's
/// qualifier bits belong to the database row alone.
#[devkit::test]
fn an_api_visit_and_its_database_row_keep_separate_provenance() {
    use crate::sources::chromium;
    use sinex_model::EventPayload;
    use sinex_model::event_types::browser::BrowserVisit;
    let api_payload = json!({
        "installation": "synthetic-installation",
        "url": "https://example.org/page",
        "visit": {"id": "7", "visitId": "42", "referringVisitId": "41",
                  "visitTime": 1_760_000_000_250.0, "transition": "link", "isLocal": true}
    });
    let LakeEvent::Observation(api) = one(
        "browser.chromium-history-api",
        "chromium-history-api",
        api_payload.clone(),
    ) else {
        panic!("expected browser API observation")
    };
    let api_source = &lake_source("browser.chromium-history-api").unwrap().spec;
    assert_ne!(api_source.name, chromium::VISITS.name);
    assert!(!api_source.event_types.contains(&BrowserVisit::EVENT_TYPE));
    assert!(!chromium::VISITS.event_types.contains(&"lake.observed"));
    // The API reading is the API's record, unchanged: a label, no duration.
    assert_eq!(api.payload, api_payload);
    assert_eq!(api.payload["visit"]["transition"], "link");
    let api_text = api.payload.to_string();
    assert!(!api_text.contains("duration"), "{api_text}");

    // The database row of the same visit: link (0) with the chain-start and
    // chain-end qualifiers, and a duration written when the page closed.
    let manifest = sinex_model::Manifest::from_json(json!({
        "path": "browser/Default/History", "database_generation": "fixture-host:1:2"}));
    let row = json!({"_rowid": 42, "id": 42, "url": 7, "visit_time": 13_404_473_600_250_000_i64,
        "from_visit": 41, "transition": 805_306_368, "segment_id": 0,
        "visit_duration": 4_000_000, "opener_visit": 0,
        "_url": "https://example.org/page", "_title": "Page"});
    let database = sinex_source_core::StatelessParser::parse(
        &chromium::VisitParser,
        row.as_object().unwrap(),
        &sinex_source_core::RecordContext {
            location: None,
            manifest: &manifest,
            member: None,
        },
    )
    .unwrap()
    .remove(0);
    assert_eq!(database.visit_id, 42);
    assert_eq!(database.transition, 805_306_368);
    assert_eq!(database.duration_us, Some(4_000_000));
}
