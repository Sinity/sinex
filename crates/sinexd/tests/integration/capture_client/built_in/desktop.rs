//! Offline desktop cases use ordinary wire messages produced independently
//! by zbus. The actual source frames them before the desktop reader runs.
use serde_json::{Value, json};
use sinex_derivations::{Env, Input, PerEvent, bus::DesktopBus};
use sinex_model::{MaterialId, ReadingOrder, RecordOutcome, Timestamp};
use sinex_source_core::{DrainInput, Limits, RecordContext, drivers::pcapng};
use sinex_sources::sources::{binding_for_parser, bus::SPEC, source_for};
use std::collections::HashMap;
use zbus::{Message, zvariant::OwnedValue};

const NOTIFICATIONS: &str = "org.freedesktop.Notifications";
const PATH: &str = "/org/freedesktop/Notifications";
const BASE: u64 = 1_700_000_000;

fn readings(packets: &[(u64, Message)]) -> Vec<Value> {
    let binding = binding_for_parser(SPEC.parser, "fixture").unwrap();
    let source = source_for(&binding).unwrap();
    let mut bytes = pcapng::section(r#"{"capture_uuid":"fixture"}"#).unwrap();
    bytes.extend(pcapng::interface(pcapng::LINKTYPE_DBUS, "").unwrap());
    for (index, (seconds, message)) in packets.iter().enumerate() {
        bytes.extend(
            pcapng::packet(
                0,
                (BASE + seconds) * 1_000_000_000,
                index as u64 + 1,
                message.data().bytes(),
                r#"{"monotonic_ns":33,"received_fds":0}"#,
            )
            .unwrap(),
        );
    }
    let (records, consumed) = source.spec().framer.frame(&bytes);
    assert_eq!(consumed, bytes.len());
    let material = MaterialId::new();
    let chunks = source
        .drain(DrainInput {
            source: SPEC.name,
            class: SPEC.class,
            material,
            bytes: bytes.as_slice().into(),
            records: &records,
            carry: Value::Null,
            reading_order: &|offset| ReadingOrder(offset as i64),
            limits: Limits::default(),
            manifest: RecordContext::none().manifest,
        })
        .unwrap();
    let env = Env::at(
        Timestamp::from_unix_secs(0).unwrap(),
        sinex_model::time_settings::TimeSettings::new("UTC", 0, 0).unwrap(),
    );
    let mut results = Vec::new();
    for outcome in chunks.into_iter().flat_map(|chunk| chunk.outcomes) {
        let RecordOutcome::Events { events, .. } = outcome else {
            panic!("bus parser refused a fixture")
        };
        for parent in events {
            let message = parent
                .payload_as::<sinex_model::event_types::bus::BusMessage>()
                .unwrap();
            let index = results.len();
            assert_eq!(message.packet.material, material);
            assert_eq!(
                message.packet.slice(&bytes).unwrap(),
                packets[index].1.data().bytes()
            );
            let derived = DesktopBus.derive(
                Input {
                    event: &parent,
                    bytes: Some(&bytes),
                },
                &env,
            );
            results.push(match derived {
                Ok(events) => json!({"events":events.into_iter().map(|event| {
                    assert!(event.equivalence_key.is_some());
                    assert_eq!(event.payload["bus_message"], format!("fixture:{}", index + 1));
                    json!({"type":event.event_type,"ts":event.ts_orig.at,"time":format!("{:?}",event.ts_orig.accuracy.quality),"state":format!("{:?}",event.record_state),"payload":event.payload})
                }).collect::<Vec<_>>() }),
                Err(error) => json!({"failure":error.to_string()}),
            });
        }
    }
    assert_eq!(results.len(), packets.len());
    results
}

fn notify(
    app: &str,
    replaces: u32,
    summary: &str,
    body: &str,
    actions: Vec<&str>,
    timeout: i32,
) -> Message {
    Message::method_call(PATH, "Notify")
        .unwrap()
        .sender(":1.9")
        .unwrap()
        .interface(NOTIFICATIONS)
        .unwrap()
        .build(&(
            app,
            replaces,
            "",
            summary,
            body,
            actions,
            HashMap::from([("urgency", OwnedValue::from(1u8))]),
            timeout,
        ))
        .unwrap()
}

#[devkit::test]
fn replacement_action_and_close_keep_their_own_times_and_contents() {
    let packets = [
        (
            0,
            notify("chat", 0, "Alice", "hi", vec!["default", "Open"], -1),
        ),
        (
            1,
            notify("chat", 12, "Alice", "hi again", vec!["default", "Open"], -1),
        ),
        (
            2,
            Message::signal(PATH, NOTIFICATIONS, "ActionInvoked")
                .unwrap()
                .sender(":1.8")
                .unwrap()
                .build(&(12u32, "default"))
                .unwrap(),
        ),
        (
            3,
            Message::signal(PATH, NOTIFICATIONS, "NotificationClosed")
                .unwrap()
                .sender(":1.8")
                .unwrap()
                .build(&(12u32, 2u32))
                .unwrap(),
        ),
    ];
    let expected: Vec<Value> =
        serde_json::from_str(include_str!("desktop/replace-close-action.json")).unwrap();
    assert_eq!(readings(&packets), expected);
}

#[devkit::test]
fn same_app_and_summary_stay_distinct() {
    let packets = [
        (0, notify("mail", 0, "New mail", "from a", vec![], 5000)),
        (60, notify("mail", 0, "New mail", "from b", vec![], 5000)),
    ];
    let expected: Vec<Value> = serde_json::from_str(include_str!(
        "desktop/same-app-and-summary-stay-distinct.json"
    ))
    .unwrap();
    assert_eq!(readings(&packets), expected);
}

#[devkit::test]
fn unrelated_members_and_malformed_notify_remain_distinguishable() {
    let call = |member| {
        Message::method_call(PATH, member)
            .unwrap()
            .interface(NOTIFICATIONS)
            .unwrap()
            .sender(":1.9")
            .unwrap()
    };
    let packets = [
        (0, call("GetCapabilities").build(&()).unwrap()),
        (1, call("Notify").build(&("x", 0u32, "")).unwrap()),
    ];
    assert_eq!(
        readings(&packets),
        [
            json!({"events":[]}),
            json!({"failure":"Notify with 3 arguments, expected 8"})
        ]
    );
}

#[devkit::test]
fn ownership_changes_attribute_only_player_property_updates() {
    use zbus::zvariant::Value as Variant;
    let change = Message::signal(
        "/org/freedesktop/DBus",
        "org.freedesktop.DBus",
        "NameOwnerChanged",
    )
    .unwrap()
    .sender("org.freedesktop.DBus")
    .unwrap()
    .build(&("org.mpris.MediaPlayer2.mpv", "", ":1.9"))
    .unwrap();
    let properties = |interface: &str, key: &str, value: Variant<'_>| {
        Message::signal(
            "/org/mpris/MediaPlayer2",
            "org.freedesktop.DBus.Properties",
            "PropertiesChanged",
        )
        .unwrap()
        .sender(":1.9")
        .unwrap()
        .build(&(
            interface,
            HashMap::from([(key, value)]),
            Vec::<String>::new(),
        ))
        .unwrap()
    };
    let packets = [
        (0, change),
        (
            1,
            properties(
                "org.mpris.MediaPlayer2.Player",
                "Metadata",
                Variant::from(HashMap::from([(
                    "xesam:url",
                    Variant::from("file:///x.mkv"),
                )])),
            ),
        ),
        (
            2,
            properties("org.mpris.MediaPlayer2", "Fullscreen", Variant::from(true)),
        ),
    ];
    let result = readings(&packets);
    assert_eq!(result[0], json!({"events":[]}));
    assert_eq!(result[1]["events"][0]["type"], "player.changed");
    assert_eq!(
        result[1]["events"][0]["payload"]["player"],
        "org.mpris.MediaPlayer2.mpv"
    );
    assert_eq!(result[1]["events"][0]["payload"]["url"], "file:///x.mkv");
    assert_eq!(result[2], json!({"events":[]}));
}
