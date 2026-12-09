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
        CommandExecuted::key_rule(),
        &KeyRule::Fields {
            fields: ["native_id"].map(String::from).to_vec()
        }
    );
    assert_eq!(CommandExecuted::REPLACE, ReplaceRule::ReplaceWhenNewer);
    assert_eq!(
        CommandImported::key_rule(),
        &KeyRule::WhenPresent {
            field: "started_at".into(),
            fields: ["hostname", "started_at", "command", "n"]
                .map(String::from)
                .to_vec(),
        }
    );
    assert_eq!(machine::FileChanged::key_rule(), &KeyRule::Location);
    assert_eq!(CommandImported::REPLACE, ReplaceRule::SuppressRepeat);
    let a = atuin(false);
    assert_eq!(a.ts_orig().quality, TimeQuality::Intrinsic);
    assert_eq!(a.ts_orig().at, Some(a.started_at));
    assert_eq!(a.record_state(), RecordState::Present);
    assert_eq!(atuin(true).record_state(), RecordState::Removed);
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
        ]
        .into()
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
fn current_declarations_reserve_version_one_for_historical_readings() {
    for kind in ALL {
        let declaration = (kind.declaration)();
        assert!(declaration.kind.version >= 2, "{}", declaration.kind.name);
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
fn interval_time_and_its_declaration_keep_inherited_quality_and_unknown_legacy_support() {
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
    let declaration = StateInterval::declaration();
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
        assert_eq!(interval.ts_orig(), expected);
        assert_eq!(
            declaration
                .evaluate(
                    &serde_json::to_value(&interval).unwrap(),
                    crate::Class::Open
                )
                .unwrap()
                .ts_orig,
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
    assert_eq!(decoded.ts_orig(), TsOrig::unknown());
    assert_eq!(
        declaration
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
            Some("76a3e328a5f348c29dc1b2b902a74b58b06b9f83cbc1150a1fe05dd2bd730a85"),
        ),
        (
            "conversation.message",
            json!({"service":"sms","thread":"x|y","participants":[],"sender":"x","sent_at":at,"media":[],"reactions":[]}),
            Some("76a3e328a5f348c29dc1b2b902a74b58b06b9f83cbc1150a1fe05dd2bd730a85"),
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
