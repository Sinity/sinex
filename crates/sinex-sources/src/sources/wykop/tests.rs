use super::*;
use serde_json::json;

fn one(v: Value) -> WykopEvent {
    WykopParser
        .parse(
            v.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap()
        .remove(0)
}

#[devkit::test]
fn entries_are_warsaw_time_not_utc() {
    let WykopEvent::Post(p) = one(json!({"kind": "entry", "entry_id": 76315507,
        "entry_created_at": "2024-05-18 06:53:25", "entry_content": "x #tag",
        "entry_tags": ["tag"], "votes_score": 0, "page": 1, "platform": "wykop"}))
    else {
        panic!()
    };
    // 06:53:25 CEST is 04:53:25 UTC.
    assert_eq!(p.created_at, fields::rfc3339("2024-05-18T04:53:25Z").ok());
    assert_eq!(p.native_id, "76315507");
    assert_eq!(p.tags, vec!["tag"]);
    assert!(!p.extra.contains_key("page"));
}

#[devkit::test]
fn activity_feed_repeats_own_posts_and_adds_down_votes_and_favourites() {
    let rows = WykopParser
        .parse(
            json!({"kind": "action", "resource": "entry", "id": 5, "slug": "s",
                "created_at": "2025-10-31 16:50:54", "content": "#a", "tags": ["a"],
                "username": "export-owner", "author": {"username": "export-owner"}, "voted": 0, "favourite": false,
                "votes": {"up": 2, "down": 0}})
            .as_object()
            .unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let [WykopEvent::Post(p)] = rows.as_slice() else {
        panic!("{rows:?}")
    };
    assert_eq!(
        (p.kind.as_str(), p.native_id.as_str(), p.score),
        ("entry", "5", Some(2))
    );
    assert_eq!(p.url.as_deref(), Some("https://wykop.pl/wpis/5/s"));
    let rows = WykopParser
        .parse(
            json!({"kind": "action", "resource": "link", "id": 7,
                "username": "export-owner", "author": {"username": "other-account"}, "voted": -1, "favourite": true})
            .as_object()
            .unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let [WykopEvent::Vote(v), WykopEvent::Saved(s)] = rows.as_slice() else {
        panic!("{rows:?}")
    };
    assert_eq!(v.direction, "down");
    assert_eq!(v.target_author.as_deref(), Some("other-account"));
    assert_eq!(s.native_id, "link:7");
    // An item the operator only commented on yields nothing here.
    let rows = WykopParser
        .parse(
            json!({"kind": "action", "resource": "entry", "id": 9,
                "username": "export-owner", "author": {"username": "other-account"}, "voted": 0, "favourite": false})
            .as_object()
            .unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert!(rows.is_empty());
}

#[devkit::test]
fn activity_feed_resolves_each_records_export_subject() {
    use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
    use sinex_source_core::{DrainInput, Limits};

    let binding = crate::sources::binding_for_parser("wykop", "synthetic-host").unwrap();
    let source = crate::sources::source_for(&binding).unwrap();
    let rows = [
        json!({"kind":"action", "id":1, "resource":"entry",
            "username":"first-account", "author":{"username":"first-account"}}),
        json!({"kind":"action", "id":2, "resource":"entry",
            "username":"second-account", "author":{"username":"first-account"}}),
        json!({"kind":"action", "id":3, "resource":"entry",
            "author":{"username":"first-account"}, "voted":1, "favourite":true}),
        json!({"kind":"action", "id":4, "resource":"entry",
            "username":"second-account", "author":{"username":"second-account"}}),
        json!({"kind":"action", "id":5, "resource":"entry",
            "username":"First-account", "author":{"username":"first-account"}}),
    ];
    let bytes = rows
        .iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    let (records, _) = source.spec().framer.frame(bytes.as_bytes());
    let material = MaterialId::new();
    let chunks = source
        .drain(DrainInput {
            source: source.spec().name,
            class: source.spec().class,
            material,
            bytes: bytes.as_bytes().into(),
            records: &records,
            carry: Value::Null,
            reading_order: &|offset| ReadingOrder(offset as i64),
            limits: Limits::default(),
            manifest: sinex_source_core::RecordContext::none().manifest,
        })
        .unwrap();
    let outcomes: Vec<_> = chunks.iter().flat_map(|chunk| &chunk.outcomes).collect();
    assert_eq!(outcomes.len(), rows.len());
    let mut posts = Vec::new();
    let mut failures = Vec::new();
    for outcome in outcomes {
        match outcome {
            RecordOutcome::Events { events, .. } => {
                for event in events {
                    assert_eq!(event.event_type, "post.published");
                    posts.push(event.payload["native_id"].as_str().unwrap());
                }
            }
            RecordOutcome::Failure { location, reason } => {
                failures.push((location.material, location.record_offset, reason.as_str()));
            }
        }
    }
    assert_eq!(posts, vec!["1", "4"]);
    assert_eq!(
        failures,
        vec![(
            material,
            records[2].0 as u64,
            "action username must be nonempty text"
        )]
    );
}

#[devkit::test]
fn activity_feed_requires_nonempty_text_export_subject() {
    for subject in [
        None,
        Some(json!(null)),
        Some(json!("")),
        Some(json!(" \t\n")),
        Some(json!(false)),
        Some(json!(42)),
        Some(json!([])),
        Some(json!({})),
    ] {
        let mut row = json!({"kind":"action", "id":1, "resource":"entry",
            "author":{"username":"export-owner"}, "voted":1, "favourite":true});
        if let Some(subject) = subject {
            row["username"] = subject;
        }
        let error = WykopParser
            .parse(
                row.as_object().unwrap(),
                &sinex_source_core::RecordContext::none(),
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "action username must be nonempty text");
    }
}

#[devkit::test]
fn notifications_and_blacklists() {
    let n = one(
        json!({"kind": "notification_group_item", "id": "6Rj", "type":
        "new_entry_with_observed_tag", "created_at": "2025-12-19 13:51:54", "read": 0,
        "entry": {"id": 8, "slug": "x"}, "tag": {"name": "gielda"},
        "user": {"username": "u"}}),
    );
    let WykopEvent::Notification(n) = n else {
        panic!()
    };
    assert_eq!(n.target.as_deref(), Some("entry:8"));
    assert_eq!(n.channel.as_deref(), Some("gielda"));
    assert_eq!(n.read, Some(false));
    let s = one(
        json!({"kind": "setting_item", "endpoint": "settings/blacklists/users",
        "username": "blocked-account", "created_at": "1970-01-01 01:33:42"}),
    );
    let WykopEvent::Setting(s) = s else { panic!() };
    assert_eq!(
        (s.setting.as_str(), s.value.as_str()),
        ("blacklist/users", "blocked-account")
    );
}

#[devkit::test]
fn votes_have_no_time_of_their_own() {
    let WykopEvent::Vote(v) = one(json!({"kind": "link_zakopane", "link_id": 7,
        "link_created_at": "2024-01-08 17:14:47", "link_title": "t"}))
    else {
        panic!()
    };
    assert_eq!(v.direction, "down");
    assert_eq!(v.cast_at, None);
    assert_eq!(
        v.target_created_at,
        fields::rfc3339("2024-01-08T16:14:47Z").ok(),
        "CET in winter"
    );
    assert!(
        WykopParser
            .parse(
                json!({"kind": "nope"}).as_object().unwrap(),
                &sinex_source_core::RecordContext::none()
            )
            .is_err()
    );
}

#[devkit::test]
fn invalid_timestamp_is_a_record_error() {
    let row = json!({"kind": "entry", "entry_id": 1, "entry_created_at": "not-a-time",
        "entry_author": "test-user", "entry_content": "x", "entry_tags": [], "votes_score": 0});
    let error = WykopParser
        .parse(
            row.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap_err();
    assert!(error.to_string().contains("invalid time"));
}

#[devkit::test]
fn a_time_in_the_repeated_hour_stays_unknown_and_keeps_its_text() {
    // 02:30 happened twice on 2030-10-27 in Warsaw.
    let WykopEvent::Post(p) = one(json!({"kind": "entry", "entry_id": 1,
        "entry_created_at": "2030-10-27 02:30:00", "entry_content": "x",
        "entry_tags": [], "votes_score": 0, "page": 1, "platform": "wykop"}))
    else {
        panic!()
    };
    assert_eq!(p.created_at, None);
    assert_eq!(
        p.extra.get("entry_created_at_local"),
        Some(&json!("2030-10-27 02:30:00"))
    );
}
