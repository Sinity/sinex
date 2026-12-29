use super::*;
use crate::Timestamp;
use crate::kinds::KeyRule;
use crate::{RecordState, ReplaceRule, TimeQuality};
use serde_json::{Map, json};

fn atuin(deleted: bool) -> CommandExecuted {
    CommandExecuted {
        native_id: "01h".into(),
        command: "ls".into(),
        cwd: "/".into(),
        session: "s".into(),
        hostname: "h".into(),
        started_at: Timestamp::from_unix_secs(1_700_000_000).unwrap(),
        duration_ns: None,
        exit_code: Some(-9),
        deleted_at: deleted.then(|| Timestamp::from_unix_secs(1_700_000_100).unwrap()),
        author: None,
        intent: None,
        shell: None,
        extra: Map::new(),
    }
}

#[devkit::test]
fn derive_declares_identity_and_time() {
    assert_eq!(CommandExecuted::EVENT_TYPE, "command.executed");
    assert_eq!(
        CommandExecuted::declaration().key_rule.as_ref().unwrap(),
        &KeyRule::Fields {
            fields: ["native_id"].map(String::from).to_vec()
        }
    );
    assert_eq!(CommandExecuted::REPLACE, ReplaceRule::ReplaceWhenNewer);
    assert_eq!(
        CommandImported::declaration().key_rule.as_ref().unwrap(),
        &KeyRule::WhenPresent {
            field: "started_at".into(),
            fields: ["hostname", "started_at", "command", "n"]
                .map(String::from)
                .to_vec(),
        }
    );
    assert_eq!(
        machine::FileChanged::declaration()
            .key_rule
            .as_ref()
            .unwrap(),
        &KeyRule::Location
    );
    assert_eq!(CommandImported::REPLACE, ReplaceRule::SuppressRepeat);
    let a = atuin(false);
    assert_eq!(
        a.evaluate(crate::Class::Open)
            .unwrap()
            .ts_orig
            .accuracy
            .quality,
        TimeQuality::Intrinsic
    );
    assert_eq!(
        a.evaluate(crate::Class::Open).unwrap().ts_orig.at,
        Some(a.started_at)
    );
    assert_eq!(
        a.evaluate(crate::Class::Open).unwrap().record_state,
        RecordState::Present
    );
    assert_eq!(
        atuin(true)
            .evaluate(crate::Class::Open)
            .unwrap()
            .record_state,
        RecordState::Removed
    );
}

#[devkit::test]
fn json_schema_requires_declared_fields() {
    let schema = CommandImported::payload_schema();
    let required = schema["required"].as_array().unwrap();
    assert!(required.iter().any(|f| f == "command"));
    assert!(!required.iter().any(|f| f == "started_at"));
}

#[devkit::test]
fn json_payloads_build_through_the_rust_type() {
    let kind = find("command.executed").unwrap();
    let origin = || crate::Origin::Record {
        location: crate::RecordLocation {
            material: crate::MaterialId::new(),
            record_offset: 0,
        },
        output_index: 0,
    };
    let payload = serde_json::to_value(atuin(true)).unwrap();
    let event = (kind.build)(
        &payload,
        "producer:p",
        origin(),
        crate::ReadingOrder(1),
        [0; 32],
        crate::Class::Open,
    )
    .unwrap();
    assert_eq!(event.event_type, "command.executed");
    assert_eq!(event.record_state, RecordState::Removed);
    assert!(event.equivalence_key.is_some());
    let bad = serde_json::json!({"command": "ls"});
    assert!(matches!(
        (kind.build)(
            &bad,
            "producer:p",
            origin(),
            crate::ReadingOrder(1),
            [0; 32],
            crate::Class::Open
        ),
        Err(crate::BuildError::Payload(ref name, _)) if name == "command.executed"
    ));
    assert!(find("no.such.type").is_none());
}

#[devkit::test]
fn catalog_lists_each_type_once() {
    let mut names: Vec<_> = ALL.iter().map(|k| k.event_type).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), ALL.len());
}

#[devkit::test]
fn decoder_errors_name_fields_without_echoing_payload_values() {
    let kind = find("command.executed").unwrap();
    let check = |payload: Value| {
        (kind.build)(
            &payload,
            "test",
            crate::Origin::Record {
                location: crate::RecordLocation {
                    material: crate::MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            crate::ReadingOrder(0),
            [0; 32],
            crate::Class::Open,
        )
        .unwrap_err()
        .to_string()
    };
    let mut value = serde_json::to_value(atuin(false)).unwrap();
    value["exit_code"] = serde_json::json!("synthetic-private-value");
    let error = check(value);
    assert!(error.contains("decode at /exit_code"));
    assert!(!error.contains("synthetic-private-value"));
    let mut missing = serde_json::to_value(atuin(false)).unwrap();
    missing.as_object_mut().unwrap().remove("hostname");
    assert!(check(missing).contains("required at /hostname"));
}

#[devkit::test]
fn search_policy_indexes_only_declared_text() {
    use crate::kinds::{Search, SearchFields};
    let indexed: std::collections::BTreeSet<_> = ALL
        .iter()
        .filter(|kind| kind.search_fields.is_some())
        .map(|kind| kind.event_type)
        .collect();
    assert_eq!(
        indexed,
        [
            "accessibility.text",
            "chat.message",
            "command.executed",
            "command.fused",
            "command.imported",
            "command.reported",
            "conversation.message",
            "document.text",
            "journal.entry",
            "mail.fused",
            "mail.message",
            "note.document",
            "ocr.text",
            "screen.text",
            "terminal.screen",
        ]
        .into()
    );
    assert_eq!(
        find("terminal.screen").unwrap().search_fields,
        Some(SearchFields {
            mode: Search::Words,
            fields: &["text"],
        })
    );
    assert_eq!(
        find("journal.entry").unwrap().search_fields,
        Some(SearchFields {
            mode: Search::Words,
            fields: &["message", "unit", "user_unit"],
        })
    );
}

#[devkit::test]
fn only_kinds_introduced_after_versioning_can_start_at_one() {
    for kind in ALL {
        let declaration = (kind.declaration)();
        // Earlier kinds reserve version one for unversioned readings.
        // These first shipped with explicit schema, key and time rules.
        let name = declaration.kind.name.as_str();
        if matches!(
            name,
            "bus.bootstrap"
                | "bus.message"
                | "notification.reply"
                | "terminal.screen"
                | "service.accessed"
                | "account.device"
        ) {
            assert_eq!(declaration.kind.version, 1, "{name}");
            assert!(declaration.payload_schema.is_some(), "{name}");
            assert!(declaration.key_rule.is_some(), "{name}");
            assert!(declaration.time_rule.is_some(), "{name}");
        } else {
            assert!(declaration.kind.version >= 2, "{name}");
        }
    }
}

#[devkit::test]
fn access_log_kinds_use_record_location_and_only_service_access_has_a_time() {
    use crate::kinds::TimeRule;

    for (name, time) in [
        (
            "service.accessed",
            TimeRule::FirstPresent {
                fields: vec!["at".into()],
                quality: TimeQuality::Intrinsic,
            },
        ),
        ("account.device", TimeRule::Unknown),
    ] {
        let kind = find(name).unwrap();
        let declaration = (kind.declaration)();
        assert_eq!(declaration.kind.name, name);
        assert_eq!(declaration.key_rule, Some(KeyRule::Location), "{name}");
        assert_eq!(
            declaration.replace_rule,
            Some(ReplaceRule::SuppressRepeat),
            "{name}"
        );
        assert_eq!(declaration.time_rule, Some(time), "{name}");
    }
}

#[devkit::test]
fn payload_normalization_needs_no_record_identity_or_reading_order() {
    let expected = serde_json::to_value(atuin(false)).unwrap();
    let kind = find(CommandExecuted::EVENT_TYPE).unwrap();
    assert_eq!((kind.normalize)(&expected).unwrap(), expected);
    let mut invalid = expected;
    invalid.as_object_mut().unwrap().remove("command");
    assert!((kind.normalize)(&invalid).is_err());
}

#[devkit::test]
fn nul_in_payload_string_is_a_record_failure() {
    for (extra, pointer) in [
        (
            serde_json::json!({"nested": ["private\0value"]}),
            "/extra/nested/0",
        ),
        (
            serde_json::json!({"a/b~c": "private\0value"}),
            "/extra/a~1b~0c",
        ),
        (
            serde_json::json!({"field\0name": null}),
            "/extra/field\0name",
        ),
    ] {
        let mut payload = atuin(false);
        payload.extra = extra.as_object().unwrap().clone();
        for origin in [
            crate::Origin::Record {
                location: crate::RecordLocation {
                    material: crate::MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            crate::Origin::Derived {
                parents: vec![crate::EventId::new()],
            },
        ] {
            let error = crate::Event::build(
                &payload,
                "synthetic",
                origin,
                crate::ReadingOrder(0),
                [0; 32],
                crate::Class::Open,
            )
            .unwrap_err();
            assert_eq!(
                error,
                crate::BuildError::UnstorableCharacter {
                    pointer: pointer.into()
                }
            );
            let reason = error.to_string();
            assert!(reason.starts_with("unstorable_character:"));
            assert!(!reason.contains("private"));
            assert!(!reason.contains('\0'));
        }
    }
    let mut payload = atuin(false);
    payload.command = r"literal \u0000 spelling".into();
    let event = crate::Event::build(
        &payload,
        "synthetic",
        crate::Origin::Derived {
            parents: vec![crate::EventId::new()],
        },
        crate::ReadingOrder(0),
        [0; 32],
        crate::Class::Open,
    )
    .unwrap();
    assert_eq!(event.payload["command"], payload.command);
}

#[test]
fn interval_time_keeps_inherited_quality_and_unknown_legacy_support() {
    use crate::{EventId, TsOrig};
    let parent = EventId::new();
    let at = Timestamp::from_unix_secs(1_700_000_000).unwrap();
    let mut interval = StateInterval {
        interval_id: "desktop.focus:synthetic".into(),
        state_kind: "desktop.focus".into(),
        subject_id: None,
        label: None,
        started_at: at,
        ended_at: None,
        fenced_at: None,
        started_at_evidence: Some(IntervalTimeEvidence {
            parent,
            boundary: IntervalTimeBoundary::Transition,
            quality: TimeQuality::Captured,
        }),
        ended_at_evidence: None,
        start_event_type: "window.focused".into(),
        end_event_type: None,
        attributes: Default::default(),
    };
    for quality in [
        TimeQuality::Captured,
        TimeQuality::Intrinsic,
        TimeQuality::FileMtime,
        TimeQuality::Operator,
        TimeQuality::Unknown,
    ] {
        interval.started_at_evidence.as_mut().unwrap().quality = quality;
        let expected = if quality == TimeQuality::Unknown {
            TsOrig::unknown()
        } else {
            TsOrig::known(at, quality)
        };
        assert_eq!(
            interval.evaluate(crate::Class::Open).unwrap().ts_orig,
            expected
        );
    }
    let mut legacy = serde_json::to_value(&interval).unwrap();
    legacy
        .as_object_mut()
        .unwrap()
        .remove("started_at_evidence");
    legacy.as_object_mut().unwrap().remove("ended_at_evidence");
    let decoded: StateInterval = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(decoded.started_at, at);
    assert_eq!(decoded.started_at_evidence, None);
    assert_eq!(decoded.ended_at_evidence, None);
    assert_eq!(
        StateInterval::declaration()
            .evaluate(&legacy, crate::Class::Open)
            .unwrap()
            .ts_orig,
        TsOrig::unknown()
    );
}

/// Keys of literal payloads of the kinds whose identity depends on what a
/// record holds, one case per branch of their key rules. The expected keys
/// are independent records: computed once and written here, so a change to
/// a rule or to its evaluation that moves any stored identity fails.
#[devkit::test]
fn conditional_identities_keep_their_keys() {
    let at = "2026-10-27T14:00:00+02:00";
    let cases: &[(&str, Value, Option<&str>)] = &[
        (
            "state.interval",
            json!({"interval_id":"i1","state_kind":"power","started_at":at,"start_event_type":"boot"}),
            Some("1412b6e7c7404edf5b71e59751d14322e6faa827b1dff194007cde4128ffe7ae"),
        ),
        (
            "key.pressed",
            json!({"session":"s","logged_at":at,"key":"KEY_A","n":0}),
            Some("9d810d3580bde0b87bf1db264051c45de4f5fe9f18c819d3c35d00e48350f6f2"),
        ),
        (
            "key.pressed",
            json!({"session":"s","logged_at":at,"kernel_at":at,"key":"KEY_A","value":1,"n":2}),
            Some("c4b2988d45f6770cc1aede3b3a72c60c64c58495f664132def3c549953f98e95"),
        ),
        (
            "key.released",
            json!({"session":"s","logged_at":at,"key":"KEY_A","n":0}),
            Some("6f4194dd0a77c3d05fa2768945b36a50cb2a3461beeecdf9f585feb013372bfe"),
        ),
        (
            "mail.message",
            json!({"account":"a@example.org","message_id":"<m1@example.org>","native_id":"17","from":[],"to":[],"cc":[],"bcc":[],"references":[],"labels":[],"html_only":false,"attachments":[],"size":0}),
            Some("4b728042e432f776b777d813e1f551de00e4d99500c41dbf7f976f43abac01c4"),
        ),
        (
            "mail.message",
            json!({"account":"a@example.org","message_id":"<m1@example.org>","native_id":" ","from":[],"to":[],"cc":[],"bcc":[],"references":[],"labels":[],"html_only":false,"attachments":[],"size":0}),
            Some("0a5a362169a7f9fb315958d641b54c50109bf69ce3c60f70c78b77b6757aac14"),
        ),
        (
            "mail.message",
            json!({"account":" ","message_id":"<m1@example.org>","native_id":"17","from":[],"to":[],"cc":[],"bcc":[],"references":[],"labels":[],"html_only":false,"attachments":[],"size":0}),
            Some("12b3b47735663c281af53d97b5c456fa7c89569e31310ee064a477da6ff22a74"),
        ),
        (
            "mail.message",
            json!({"message_id":"<m1@example.org>","from":[],"to":[],"cc":[],"bcc":[],"references":[],"labels":[],"html_only":false,"attachments":[],"size":0}),
            Some("37922b44e0c7de0b0ee64b0428b17fac2dcc0f14df6c93df89bd45da8aa2e767"),
        ),
        (
            "mail.message",
            json!({"native_id":"17","message_id":" ","from":[],"to":[],"cc":[],"bcc":[],"references":[],"labels":[],"html_only":false,"attachments":[],"size":0}),
            Some("bc9d03c25eae10ea06a0b852c01346299a9ce7a6915aa9e4426f91529926018c"),
        ),
        (
            "mail.message",
            json!({"from":[],"to":[],"cc":[],"bcc":[],"references":[],"labels":[],"html_only":false,"attachments":[],"size":0}),
            None,
        ),
        (
            "device_traffic.sampled",
            json!({"period":"current","mac":"m","ip":"10.0.0.2","sampled_at":at,"host":"r","seq":0}),
            None,
        ),
        (
            "device_traffic.sampled",
            json!({"period":"2026-10","mac":"m","ip":"10.0.0.2","family":4,"proto":"tcp","port":443,"layer7":"tls","sampled_at":at,"host":"r","seq":0}),
            Some("4bfc495199c7839e7d0cb60289408ceb3ee702c735dabe128c17cc36f9fcce0a"),
        ),
        (
            "note.document",
            json!({"vault":"v","host":"h","vault_path":"/v","path":"n.md","size":0,"note_id":"n1"}),
            Some("fb6ac38164e46c599cd3580f99f03cf4703b85a66b908b85993a950478a2c59b"),
        ),
        (
            "note.document",
            json!({"vault":"v","host":"h","vault_path":"/v","path":"n.md","size":0,"note_id":" "}),
            Some("60fb85d80f6cabbbb815374399b29057f06e394880d11cebb7f8daf86781b68f"),
        ),
        (
            "note.document",
            json!({"vault":"v","host":"h","vault_path":"/v","native_vault_path_bytes":"L3Y=","path":"n.md","native_path_bytes":"bi5tZA==","size":0}),
            Some("5d3fb04ce5c74da022a60dc0038bb17808572c8ac9c7355a64e2e3660d9da1df"),
        ),
        (
            "note.document",
            json!({"vault":"v","host":"h","vault_path":"","path":"n.md","size":0,"note_id":"n1"}),
            None,
        ),
        (
            "note.document",
            json!({"vault":"v","path":"n.md","size":0,"note_id":"n1"}),
            None,
        ),
        (
            "command.imported",
            json!({"command":"ls","hostname":"h","started_at":at,"paths":[],"n":1}),
            Some("3b78f8fcc99a5e3e0478a51a545a57fd0dc9bcdb4037cf586ecc54461159a560"),
        ),
        (
            "command.imported",
            json!({"command":"ls","hostname":"h","n":1}),
            None,
        ),
        (
            "work.act",
            json!({"act":"a1","session":"s","label_source":{"event":"019a26cd-e800-7000-8000-000000000001","record":"r","event_type":"t","source":"s"},"at":at,"evidence":{"event":"019a26cd-e800-7000-8000-000000000001","record":"r","event_type":"t","source":"s"},"agency":"operator","action":"edit"}),
            Some("a1b80c5e4b86f87e3b73826b32d046decd6bdb523f30e21b49aaaf603b7e0ef5"),
        ),
        (
            "conversation.message",
            json!({"service":"sms","thread":"x|y","participants":[],"sender":"x","sent_at":at,"media":[],"reactions":[],"message_id":"m1"}),
            Some("0facaebac6a244a3485bb9d4470da8f0c79699d4a2d6fdb1b05e72c898ec937f"),
        ),
        (
            "conversation.message",
            json!({"service":"sms","thread":"x|y","participants":[],"sender":"x","sent_at":at,"media":[],"reactions":[],"message_id":" "}),
            Some("b49d174f92fc93a1780593dccded895004c25baf9ba6bd4c137c9ec85056cd06"),
        ),
        (
            "conversation.message",
            json!({"service":"sms","thread":"x|y","participants":[],"sender":"x","sent_at":at,"media":[],"reactions":[]}),
            Some("b49d174f92fc93a1780593dccded895004c25baf9ba6bd4c137c9ec85056cd06"),
        ),
    ];
    for (kind, payload, expected) in cases {
        let origin = if matches!(*kind, "state.interval" | "work.act") {
            crate::Origin::Derived {
                parents: vec![crate::EventId::new()],
            }
        } else {
            crate::Origin::Record {
                location: crate::RecordLocation {
                    material: crate::MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            }
        };
        let event = (find(kind).unwrap().build)(
            payload,
            "fixture",
            origin,
            crate::ReadingOrder(1),
            [0; 32],
            crate::Class::Open,
        )
        .unwrap_or_else(|error| panic!("{kind} {payload}: {error}"));
        assert_eq!(
            event.equivalence_key.as_ref().map(|key| key.0.as_str()),
            *expected,
            "{kind} {payload}"
        );
    }
}

/// A kind owning stored bytes unconditionally, the `owns` shape without
/// `when` that no bundled kind uses.
#[derive(
    Clone,
    Debug,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
    crate::EventPayload,
)]
#[event(type = "test.owned_bytes", key = location, replace = repeat, owns(field = content, size = size))]
struct OwnedBytes {
    content: String,
    size: u64,
}

/// An event's time, quality, record state and owned blobs as one line:
/// `<UTC time or none> <quality> <state>[ owns <blob> <size>]...`.
fn facts(event: &crate::Event) -> String {
    use crate::DbCheck;
    let time = event.ts_orig.at.map_or("none".into(), |at| {
        serde_json::to_value(at)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    });
    let mut line = format!(
        "{time} {} {}",
        event.ts_orig.accuracy.quality.as_db(),
        event.record_state.as_db()
    );
    for blob in &event.owned_blobs {
        line.push_str(&format!(" owns {} {}", blob.blob, blob.size));
    }
    line
}

/// Event time, record state, owned blobs and class of literal payloads, one
/// case per branch of every time, removal and ownership rule in use and of
/// every hand-written kind. The expected values are written from the inputs,
/// so a change to a rule or to its evaluation that moves a stored fact fails.
#[devkit::test]
fn bundled_kinds_keep_their_time_state_and_owned_blobs() {
    use crate::Class::{Guarded, Open, Sealed};
    let at = "2026-10-27T14:00:00+02:00";
    let later = "2026-10-27T15:30:00Z";
    let kernel = "2026-10-27T13:59:58.123456+00:00";
    let cited = json!({"event":"019a26cd-e800-7000-8000-000000000001","record":"r",
        "event_type":"t","source":"s"});
    let with = |base: &Value, extra: Value| {
        let mut payload = base.clone();
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        payload
    };
    let gap = json!({"account":"a","requested_history_id":"1","status":404,"reason":"gone",
        "observed_at":at});
    let executed = json!({"native_id":"1","command":"ls","cwd":"/","session":"s","hostname":"h",
        "started_at":at});
    let router = json!({"message":"m","sampled_at":at,"host":"r","seq":0});
    let lease = json!({"mac":"m","ip":"10.0.0.2","sampled_at":at,"host":"r","seq":0});
    let traffic = json!({"period":"current","mac":"m","ip":"10.0.0.2","sampled_at":at,"host":"r",
        "seq":0});
    let key = json!({"session":"s","logged_at":at,"key":"KEY_A","n":0});
    let interval = json!({"interval_id":"i1","state_kind":"power","started_at":at,
        "start_event_type":"boot"});
    let evidence = |quality: &str| {
        json!({"started_at_evidence":{"parent":"019a26cd-e800-7000-8000-000000000002",
            "boundary":"transition","quality":quality}})
    };
    let act = json!({"act":"a1","session":"s","label_source":cited,"at":at,"evidence":cited,
        "agency":"operator","action":"edit"});
    let imported = json!({"command":"ls","hostname":"h","n":0});
    let mail = json!({"account":"a@example.org","native_id":"17","from":[],"to":[],"cc":[],
        "bcc":[],"references":[],"labels":[],"html_only":false,"attachments":[],"size":0});
    let note = json!({"vault":"v","host":"h","vault_path":"/v","path":"n.md","size":0});
    let message = json!({"service":"sms","thread":"x|y","participants":[],"sender":"x",
        "sent_at":at,"media":[],"reactions":[]});
    let bookmark = json!({"service":"raindrop","native_id":"1","url":"https://example.org/",
        "tags":[]});
    let copy = json!({"scan":"m1","part_index":0,"item_key":"k","item":"i","scanned_at":at,
        "host":"h","root":"/r","path":"/r/a.jpg","content":"blake3:ab","size":12,"sha256":"s",
        "md5":"m","media_type":"image/jpeg","stored":true,"move_candidates":[]});
    let noon = "2026-10-27T12:00:00Z";
    let cases = [
        // No time rule.
        ("mail.history_gap", gap, Open, "none unknown present"),
        // One required time field; removed when a field is present.
        (
            "command.executed",
            executed.clone(),
            Guarded,
            &format!("{noon} intrinsic present"),
        ),
        (
            "command.executed",
            with(&executed, json!({"deleted_at":later})),
            Open,
            &format!("{noon} intrinsic removed"),
        ),
        // One optional time field.
        (
            "call.logged",
            json!({"account_key":"k1","at":later}),
            Open,
            "2026-10-27T15:30:00Z intrinsic present",
        ),
        (
            "call.logged",
            json!({"account_key":"k2"}),
            Open,
            "none unknown present",
        ),
        (
            "router_log.line",
            router.clone(),
            Open,
            "none unknown present",
        ),
        (
            "router_log.line",
            with(&router, json!({"logged_at":later})),
            Open,
            "2026-10-27T15:30:00Z intrinsic present",
        ),
        (
            "dhcp_lease.sampled",
            lease,
            Open,
            &format!("{noon} captured present"),
        ),
        // Hand-written router kind.
        (
            "device_traffic.sampled",
            traffic,
            Open,
            &format!("{noon} captured present"),
        ),
        // Hand-written input kinds: the kernel's time, else the logger's.
        (
            "key.pressed",
            key.clone(),
            Guarded,
            &format!("{noon} captured present"),
        ),
        (
            "key.pressed",
            with(&key, json!({"kernel_at":kernel,"value":1})),
            Guarded,
            "2026-10-27T13:59:58.123456Z captured present",
        ),
        (
            "key.released",
            key.clone(),
            Guarded,
            &format!("{noon} captured present"),
        ),
        (
            "key.released",
            with(&key, json!({"kernel_at":kernel,"value":0})),
            Guarded,
            "2026-10-27T13:59:58.123456Z captured present",
        ),
        // Hand-written derived kind: the start boundary's inherited quality.
        (
            "state.interval",
            interval.clone(),
            Open,
            "none unknown present",
        ),
        (
            "state.interval",
            with(&interval, evidence("captured")),
            Open,
            &format!("{noon} captured present"),
        ),
        (
            "state.interval",
            with(&interval, evidence("operator")),
            Open,
            &format!("{noon} operator present"),
        ),
        (
            "state.interval",
            with(&interval, evidence("unknown")),
            Open,
            "none unknown present",
        ),
        // Hand-written work kind: only an instantaneous, open time counts.
        ("work.act", act.clone(), Open, "none unknown present"),
        (
            "work.act",
            with(
                &act,
                json!({"at_evidence":{"quality":"intrinsic","precision":"instant"}}),
            ),
            Open,
            &format!("{noon} intrinsic present"),
        ),
        (
            "work.act",
            with(
                &act,
                json!({"at_evidence":{"quality":"captured","precision":"instant","until":null}}),
            ),
            Open,
            &format!("{noon} captured present"),
        ),
        (
            "work.act",
            with(
                &act,
                json!({"at_evidence":{"quality":"intrinsic","precision":"minute"}}),
            ),
            Open,
            "none unknown present",
        ),
        (
            "work.act",
            with(&act, json!({"at_evidence":{"quality":"intrinsic"}})),
            Open,
            "none unknown present",
        ),
        (
            "work.act",
            with(
                &act,
                json!({"at_evidence":{"quality":"intrinsic","precision":"instant","until":later}}),
            ),
            Open,
            "none unknown present",
        ),
        (
            "work.act",
            with(
                &act,
                json!({"at_evidence":{"quality":"unknown","precision":"instant"}}),
            ),
            Open,
            "none unknown present",
        ),
        // Hand-written shell, mail and note kinds.
        (
            "command.imported",
            with(&imported, json!({"started_at":at})),
            Open,
            &format!("{noon} intrinsic present"),
        ),
        ("command.imported", imported, Open, "none unknown present"),
        (
            "mail.message",
            with(&mail, json!({"date":later})),
            Open,
            "2026-10-27T15:30:00Z intrinsic present",
        ),
        ("mail.message", mail, Open, "none unknown present"),
        (
            "note.document",
            with(&note, json!({"modified_at":at})),
            Open,
            &format!("{noon} file_mtime present"),
        ),
        (
            "note.document",
            with(&note, json!({"modified_at":at,"removed_at":later})),
            Open,
            &format!("{noon} file_mtime removed"),
        ),
        (
            "note.document",
            with(&note, json!({"removed_at":later})),
            Open,
            "none unknown removed",
        ),
        // Removed when a boolean marker is true.
        (
            "conversation.message",
            message.clone(),
            Open,
            &format!("{noon} intrinsic present"),
        ),
        (
            "conversation.message",
            with(&message, json!({"unsent":false})),
            Open,
            &format!("{noon} intrinsic present"),
        ),
        (
            "conversation.message",
            with(&message, json!({"unsent":true})),
            Open,
            &format!("{noon} intrinsic removed"),
        ),
        (
            "bookmark.saved",
            with(&bookmark, json!({"trashed":true})),
            Open,
            "none unknown removed",
        ),
        (
            "bookmark.saved",
            with(
                &bookmark,
                json!({"created_at":later,"trashed":true,"trashed_at":later}),
            ),
            Open,
            "2026-10-27T15:30:00Z intrinsic removed",
        ),
        // Owned bytes only when stored; removed when vanished.
        (
            "library.copy",
            copy.clone(),
            Open,
            &format!("{noon} intrinsic present owns blake3:ab 12"),
        ),
        (
            "library.copy",
            with(&copy, json!({"stored":false})),
            Open,
            &format!("{noon} intrinsic present"),
        ),
        (
            "library.copy",
            with(&copy, json!({"vanished_at":later})),
            Open,
            &format!("{noon} intrinsic removed owns blake3:ab 12"),
        ),
    ];
    let origin = || crate::Origin::Record {
        location: crate::RecordLocation {
            material: crate::MaterialId::new(),
            record_offset: 0,
        },
        output_index: 0,
    };
    for (kind, payload, class, expected) in cases {
        let event = (find(kind).unwrap().build)(
            &payload,
            "fixture",
            origin(),
            crate::ReadingOrder(1),
            [0; 32],
            class,
        )
        .unwrap_or_else(|error| panic!("{kind} {payload}: {error}"));
        assert_eq!(facts(&event), expected, "{kind} {payload}");
        assert_eq!(event.class, class, "{kind} {payload}");
    }
    let owned = crate::Event::build(
        &OwnedBytes {
            content: "blake3:cd".into(),
            size: 7,
        },
        "fixture",
        origin(),
        crate::ReadingOrder(1),
        [0; 32],
        Sealed,
    )
    .unwrap();
    assert_eq!(facts(&owned), "none unknown present owns blake3:cd 7");
    assert_eq!(owned.class, Sealed);
}

#[devkit::test]
fn recall_classes_cover_bundled_kinds_and_match_activity_roles() {
    use RecallClass::{Act, Ambient, Incident, Measure, Presentation, State};
    for (name, expected) in [
        ("command.executed", Act),
        ("git.commit", Act),
        ("git.ref_updated", Act),
        ("browser.visit", Act),
        ("chat.message", Act),
        ("mail.message", Act),
        ("notification.shown", Act),
        ("clipboard.copied", Act),
        ("operator.mark", Act),
        ("window.focused", State),
        ("presence.span", State),
        ("window.span", State),
        ("shell.session", State),
        ("work.episode", State),
        ("capture.gap", Incident),
        ("process.killed", Incident),
        ("journal.entry", Ambient),
        ("screen.text", Ambient),
        ("media.segment", Ambient),
        ("key.pressed", Ambient),
        ("health.figure", Measure),
        ("metric.figure", Measure),
        ("rhythm.deviation", Measure),
        ("context.pack", Presentation),
        ("recipe.answer", Presentation),
        ("query.saved", Presentation),
        ("signal.delivery", Presentation),
    ] {
        assert_eq!(
            find(name)
                .unwrap_or_else(|| panic!("missing {name}"))
                .recall_class,
            expected,
            "{name}"
        );
    }
    for kind in ALL {
        for rule in kind.incidents {
            let schema = (kind.json_schema)();
            assert!(
                schema["properties"].get(rule.field).is_some(),
                "{}.{}",
                kind.event_type,
                rule.field
            );
            assert!(!rule.values.is_empty());
        }
    }
}

#[devkit::test]
fn both_key_kinds_identify_a_record_and_take_the_kernel_time_first() {
    use crate::kinds::TimeRule;
    use crate::{Class, EventPayload};

    fn check<P: EventPayload>(name: &str, fields: &[&str]) {
        let declaration = P::declaration();
        assert_eq!(declaration.kind.name, name);
        assert_eq!(declaration.kind.version, 2);
        assert_eq!(
            declaration.key_rule,
            Some(KeyRule::Fields {
                fields: ["session", "logged_at", "kernel_at", "key", "value", "n"]
                    .map(String::from)
                    .to_vec(),
            })
        );
        assert_eq!(declaration.replace_rule, Some(ReplaceRule::SuppressRepeat));
        assert_eq!(
            declaration.time_rule,
            Some(TimeRule::FirstPresent {
                fields: ["kernel_at", "logged_at"].map(String::from).to_vec(),
                quality: TimeQuality::Captured,
            })
        );
        let hints: Vec<(&str, Class)> = P::FIELD_HINTS.to_vec();
        let guarded: Vec<(&str, Class)> = fields
            .iter()
            .map(|field| (*field, Class::Guarded))
            .collect();
        assert_eq!(hints, guarded, "{name}");
    }
    check::<input::KeyPressed>(
        "key.pressed",
        &[
            "/session",
            "/logged_at",
            "/kernel_at",
            "/key",
            "/code",
            "/value",
            "/changed",
            "/clipboard",
            "/window",
            "/n",
            "/extra",
        ],
    );
    check::<input::KeyReleased>(
        "key.released",
        &[
            "/session",
            "/logged_at",
            "/kernel_at",
            "/key",
            "/code",
            "/value",
            "/changed",
            "/n",
            "/extra",
        ],
    );
}
