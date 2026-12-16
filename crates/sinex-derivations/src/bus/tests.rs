use super::*;
use sinex_model::bus::Header;
use sinex_model::event_types::bus::{Call, PacketRef};
use sinex_model::{Class, MaterialId, Origin, ReadingOrder, RecordLocation, Timestamp};

fn message_with(kind: u8, interface: &str, member: &str, signature: &str) -> BusMessage {
    BusMessage {
        capture_uuid: "00000000-0000-4000-8000-000000000001".into(),
        sequence: 41,
        received_at: Timestamp::from_unix_secs(1).unwrap(),
        monotonic_ns: 100,
        packet: PacketRef {
            material: MaterialId::new(),
            offset: 0,
            length: 0,
        },
        received_fds: 0,
        header: Some(Header {
            message_type: kind,
            endianness: 'l',
            protocol_version: 1,
            flags: 0,
            serial: 17,
            reply_serial: (kind == 2 || kind == 3).then_some(9),
            sender: Some(":1.9".into()),
            destination: None,
            path: Some(
                if interface == PROPERTIES {
                    PLAYER_PATH
                } else {
                    "/org/freedesktop/Notifications"
                }
                .into(),
            ),
            interface: Some(interface.into()),
            member: Some(member.into()),
            signature: Some(signature.into()),
            error_name: None,
            unix_fds: 0,
        }),
        decode_error: None,
        sender_names: vec![],
        destination_names: vec![],
        call: None,
        attribution: None,
    }
}

fn captured(message: &BusMessage) -> Event {
    Event::build(
        message,
        "machine.dbus",
        Origin::Record {
            location: RecordLocation {
                material: message.packet.material,
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Guarded,
    )
    .unwrap()
}

fn apply(message: &BusMessage, args: Value) -> Vec<Event> {
    let parent = captured(message);
    match select(message, false) {
        Some(reading) => read(&parent, message, reading, args.as_array().unwrap().clone()).unwrap(),
        None => vec![],
    }
}

#[devkit::test]
fn notify_keeps_each_call_and_describes_pixels_without_copying_them() {
    let mut message = message_with(1, NOTIFICATIONS, "Notify", "susssasa{sv}i");
    let mut previous = None;
    for product in ["sinex", "polylogue"] {
        let args = json!(["mail",7,"","New mail","Example",["default","Open"],{
            "urgency":1, "image-data":[1,1,4,true,8,4,[1,2,3,4]], "icon_data":"other",
            format!("x-{product}-delivery"): "delivery-1"
        },-1]);
        let event = apply(&message, args).remove(0);
        let shown = event.payload_as::<NotificationShown>().unwrap();
        assert_eq!(shown.received_at, message.received_at);
        assert_eq!(shown.notification_id, None);
        assert_eq!(shown.replaces_id, Some(7));
        assert_eq!(shown.actions, ["default", "Open"]);
        assert_eq!(shown.expire_timeout_ms, -1);
        assert_eq!(shown.hints["urgency"], 1);
        assert_eq!(shown.hints["icon_data"], "other");
        assert_eq!(
            shown.hints["image-data"],
            json!({"width":1,"height":1,"rowstride":4,"has_alpha":true,"bits_per_sample":8,"channels":4,"pixel_bytes":4})
        );
        assert_eq!(
            shown.extra["signal_origin"],
            json!({"product":product,"delivery":"delivery-1"})
        );
        assert_ne!(event.equivalence_key, previous);
        previous = event.equivalence_key;
        message.sequence += 1;
    }
}

fn reply(request: BusMessage, signature: &str) -> BusMessage {
    let mut reply = message_with(2, "", "", signature);
    reply.sequence = request.sequence + 1;
    reply.call = Some(Call {
        sequence: request.sequence,
        received_at: request.received_at,
        packet: request.packet,
        header: request.header.unwrap(),
        requested_name: None,
        destination_owner: None,
    });
    reply.attribution = Some(Attribution::Matched);
    reply
}

#[devkit::test]
fn only_correlated_notification_replies_assign_an_id() {
    let mut response = reply(
        message_with(1, NOTIFICATIONS, "Notify", "susssasa{sv}i"),
        "u",
    );
    let result = apply(&response, json!([57]))
        .remove(0)
        .payload_as::<NotificationReply>()
        .unwrap();
    assert_eq!(result.notification_id, Some(57));
    assert_eq!(result.call_sequence, 41);
    for attribution in [
        Attribution::Ambiguous,
        Attribution::Conflict,
        Attribution::Unresolved,
    ] {
        response.attribution = Some(attribution);
        assert!(apply(&response, json!([57])).is_empty());
    }
    response.attribution = Some(Attribution::BrokerError);
    let header = response.header.as_mut().unwrap();
    header.message_type = 3;
    header.error_name = Some("org.example.Failed".into());
    header.signature = Some("s".into());
    let error = apply(&response, json!(["error"]))
        .remove(0)
        .payload_as::<NotificationReply>()
        .unwrap();
    assert_eq!(error.notification_id, None);
    assert_eq!(error.error_name.as_deref(), Some("org.example.Failed"));
    response.call = None;
    assert!(apply(&response, json!([])).is_empty());
}

#[devkit::test]
fn only_player_properties_are_attributed_to_the_observed_owner() {
    let mut message = message_with(4, PROPERTIES, "PropertiesChanged", "sa{sv}as");
    let args =
        json!([PLAYER, {"PlaybackStatus":"Playing","Metadata":{"xesam:url":"file:///example"}},[]]);
    assert_eq!(apply(&message, args.clone())[0].payload["player"], ":1.9");
    message.sender_names = vec![
        "org.example.Other".into(),
        "org.mpris.MediaPlayer2.example".into(),
    ];
    let player = apply(&message, args)
        .remove(0)
        .payload_as::<PlayerChanged>()
        .unwrap();
    assert_eq!(player.player, "org.mpris.MediaPlayer2.example");
    assert_eq!(player.status.as_deref(), Some("Playing"));
    assert_eq!(player.url.as_deref(), Some("file:///example"));
    assert!(!player.snapshot);
    message
        .sender_names
        .push("org.mpris.MediaPlayer2.second".into());
    assert_eq!(
        apply(&message, json!([PLAYER, {}, []]))[0].payload["player"],
        ":1.9"
    );
    assert!(
        apply(
            &message,
            json!(["org.mpris.MediaPlayer2", {"Fullscreen":true}, []])
        )
        .is_empty()
    );
}

#[devkit::test]
fn bootstrap_reads_only_successful_player_get_all_replies() {
    let mut call = message_with(1, PROPERTIES, "GetAll", "s");
    // Inventory addresses the resolved unique owner to avoid replacement races.
    call.header.as_mut().unwrap().destination = Some(":1.9".into());
    let mut response = reply(call, "a{sv}");
    response.sender_names = vec!["org.mpris.MediaPlayer2.example".into()];
    assert_eq!(select(&response, true), None);
    response.call.as_mut().unwrap().requested_name = Some(PLAYER.into());
    assert_eq!(select(&response, false), None);
    let parent = crate::fusion::tests::captured(
        &BusBootstrap {
            native_id: response.native_id(),
            received_at: response.received_at,
            reply: response.clone(),
        },
        "machine.dbus",
        Class::Guarded,
    );
    assert_eq!(DesktopBus.reads_for(&parent), Reads::Material);
    let args = vec![
        json!({"Position":12,"Metadata":{"xesam:title":"Song","xesam:artist":["A"],"mpris:length":200000000}}),
    ];
    let player = read(&parent, &response, select(&response, true).unwrap(), args)
        .unwrap()
        .remove(0)
        .payload_as::<PlayerChanged>()
        .unwrap();
    assert!(player.snapshot);
    assert_eq!(player.player, "org.mpris.MediaPlayer2.example");
    assert_eq!(player.title.as_deref(), Some("Song"));
    assert_eq!(player.artists, ["A"]);
    assert_eq!(player.length_us, Some(200000000));
    assert_eq!(player.position_us, Some(12));
    response.header.as_mut().unwrap().message_type = 3;
    assert_eq!(select(&response, true), None);
}

#[devkit::test]
fn unrelated_packets_do_not_read_material_or_create_events() {
    let mut message = message_with(1, NOTIFICATIONS, "GetCapabilities", "");
    assert_eq!(DesktopBus.reads_for(&captured(&message)), Reads::Nothing);
    message = message_with(4, NOTIFICATIONS, "ActionInvoked", "us");
    let action = apply(&message, json!([12, "default"]))
        .remove(0)
        .payload_as::<NotificationAction>()
        .unwrap();
    assert_eq!(action.notification_id, 12);
    assert_eq!(action.action, "default");
    message.decode_error = Some("truncated".into());
    assert_eq!(DesktopBus.reads_for(&captured(&message)), Reads::Nothing);
}

// A little-endian signal with two unsigned body arguments.
fn closed_packet() -> Vec<u8> {
    let mut packet = vec![b'l', 4, 0, 1, 8, 0, 0, 0, 17, 0, 0, 0, 0, 0, 0, 0];
    for (code, ty, value) in [
        (1, b'o', "/org/freedesktop/Notifications"),
        (2, b's', "org.freedesktop.Notifications"),
        (3, b's', "NotificationClosed"),
        (7, b's', ":1.9"),
        (8, b'g', "uu"),
    ] {
        packet.resize(packet.len().next_multiple_of(8), 0);
        packet.extend([code, 1, ty, 0]);
        if ty == b'g' {
            packet.push(value.len() as u8);
        } else {
            packet.extend((value.len() as u32).to_le_bytes());
        }
        packet.extend(value.as_bytes());
        packet.push(0);
    }
    let fields = (packet.len() - 16) as u32;
    packet[12..16].copy_from_slice(&fields.to_le_bytes());
    packet.resize(packet.len().next_multiple_of(8), 0);
    packet.extend([12, 0, 0, 0, 2, 0, 0, 0]);
    packet
}

#[devkit::test]
fn closes_read_the_cited_packet_and_repeated_ids_remain_distinct() {
    let packet = closed_packet();
    let mut message = message_with(4, NOTIFICATIONS, "NotificationClosed", "uu");
    message.packet.offset = 5;
    message.packet.length = packet.len() as u64;
    let material = [b"other".as_slice(), &packet, b"tail"].concat();
    let env = Env::at(
        message.received_at,
        sinex_model::time_settings::TimeSettings::new("UTC", 0, 0).unwrap(),
    );
    let derive = |event: &Event, bytes: &[u8]| {
        DesktopBus.derive(
            Input {
                event,
                bytes: Some(bytes),
            },
            &env,
        )
    };
    let first = captured(&message);
    assert_eq!(DesktopBus.reads_for(&first), Reads::Material);
    assert!(derive(&first, &packet).is_err());
    let close = derive(&first, &material).unwrap().remove(0);
    assert_eq!(close.class, Class::Guarded);
    assert_eq!(
        close.origin,
        Origin::Derived {
            parents: vec![first.id]
        }
    );
    assert_eq!(close.ts_orig.at, Some(message.received_at));
    assert_eq!(close.payload["notification_id"], 12);
    assert_eq!(close.payload["reason"], "dismissed");
    message.sequence += 1;
    let second = derive(&captured(&message), &material).unwrap().remove(0);
    assert_ne!(close.equivalence_key, second.equivalence_key);
}
