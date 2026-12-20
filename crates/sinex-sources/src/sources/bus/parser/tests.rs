use super::*;
use sinex_model::{MaterialId, RecordLocation};

const SERVICE: &str = "org.example.Service";
const OTHER: &str = "org.example.Other";

/// Synthetic wire packets. The same serial is deliberately used by different callers.
fn wire(kind: u8, from: &str, to: &str, member: &str, args: &[&str]) -> Vec<u8> {
    fn string(bytes: &mut Vec<u8>, value: &str) {
        bytes.resize(bytes.len().next_multiple_of(4), 0);
        bytes.extend((value.len() as u32).to_le_bytes());
        bytes.extend(value.as_bytes());
        bytes.push(0);
    }

    let mut fields = vec![];
    let mut field = |tag, ty, value: &str| {
        fields.resize(fields.len().next_multiple_of(8), 0);
        fields.extend([tag, 1, ty, 0]);
        string(&mut fields, value);
    };
    field(7, b's', from);
    if !to.is_empty() {
        field(6, b's', to);
    }
    if matches!(kind, 1 | 4) {
        field(1, b'o', "/org/freedesktop/DBus");
        field(
            2,
            b's',
            if from == BROKER || to == BROKER {
                BROKER
            } else {
                SERVICE
            },
        );
        field(3, b's', member);
    }
    if kind == 3 {
        field(4, b's', "org.example.Error");
    }
    if matches!(kind, 2 | 3) {
        fields.resize(fields.len().next_multiple_of(8), 0);
        fields.extend([5, 1, b'u', 0, 7, 0, 0, 0]);
    }
    let mut body = vec![];
    if !args.is_empty() {
        fields.resize(fields.len().next_multiple_of(8), 0);
        fields.extend([8, 1, b'g', 0, args.len() as u8]);
        for arg in args {
            fields.push(b's');
            string(&mut body, arg);
        }
        fields.push(0);
    }
    let mut bytes = vec![b'l', kind, 0, 1];
    bytes.extend((body.len() as u32).to_le_bytes());
    bytes.extend(7u32.to_le_bytes());
    bytes.extend((fields.len() as u32).to_le_bytes());
    bytes.extend(fields);
    bytes.resize(bytes.len().next_multiple_of(8), 0);
    bytes.extend(body);
    bytes
}

fn read(state: &mut Carry, block: &[u8]) -> Option<BusEvent> {
    let mut context = RecordContext::none();
    context.location = Some(RecordLocation {
        material: MaterialId::new(),
        record_offset: 13,
    });
    let (events, next) = BusParser.parse(&block, state, &context).unwrap();
    *state = next;
    assert!(events.len() <= 1);
    events.into_iter().next()
}

fn section(state: &mut Carry, id: &str) {
    let metadata = serde_json::json!({"capture_uuid":id, "bootstrap":":1.99"});
    assert!(read(state, &pcapng::section(&metadata.to_string()).unwrap()).is_none());
    assert!(
        read(
            state,
            &pcapng::interface(pcapng::LINKTYPE_DBUS, "").unwrap()
        )
        .is_none()
    );
}

fn packet(state: &mut Carry, data: &[u8]) -> Option<BusEvent> {
    let n = state.last_sequence.unwrap_or(0) + 1;
    // Clock steps backward even as the capture sequence advances.
    let block = pcapng::packet(
        0,
        (100 - n) * 100_000_000_000,
        n,
        data,
        r#"{"monotonic_ns":3,"received_fds":0}"#,
    )
    .unwrap();
    let event = read(state, &block);
    if let Some(BusEvent::Message(message)) = &event {
        let material = [&[0; 13][..], &block].concat();
        assert_eq!(message.packet.slice(&material), Some(data));
    }
    event
}

fn observed(state: &mut Carry, data: &[u8]) -> BusMessage {
    let Some(BusEvent::Message(message)) = packet(state, data) else {
        panic!("missing message")
    };
    message
}

fn change(state: &mut Carry, name: &str, previous: &str, owner: &str) {
    observed(
        state,
        &wire(4, BROKER, "", "NameOwnerChanged", &[name, previous, owner]),
    );
}

#[devkit::test]
fn owner_at_call_survives_rotation_and_later_replacement() {
    let mut state = Carry::default();
    section(&mut state, "first");
    assert!(
        packet(
            &mut state,
            &wire(1, ":1.99", BROKER, "GetNameOwner", &[SERVICE])
        )
        .is_none()
    );
    let Some(BusEvent::Bootstrap(result)) =
        packet(&mut state, &wire(2, BROKER, ":1.99", "", &[":1.2"]))
    else {
        panic!("missing bootstrap result");
    };
    assert_eq!(result.reply.call.unwrap().sequence, 1);
    change(&mut state, OTHER, "", ":1.2");
    let call = observed(
        &mut state,
        &wire(1, ":1.1", SERVICE, "Read", &["private body"]),
    );
    assert_eq!(call.destination_names, [OTHER, SERVICE]);
    let saved = serde_json::to_string(&state).unwrap();
    assert!(!saved.contains("private body"));
    assert_eq!(state.encoded_bytes().unwrap(), saved.len());
    state = serde_json::from_str(&saved).unwrap();
    section(&mut state, "first");
    change(&mut state, SERVICE, ":1.2", ":1.3");
    let reply = observed(&mut state, &wire(2, ":1.2", ":1.1", "", &[]));
    assert_eq!(reply.attribution, Some(Attribution::Matched));
    assert_eq!(reply.sender_names, [OTHER]);
    let reference = reply.call.unwrap();
    assert_eq!(reference.packet, call.packet);
    assert_eq!(reference.received_at, call.received_at);
    assert_ne!(reference.packet.material, reply.packet.material);
    assert_eq!(state.outstanding(), 0);
}

#[devkit::test]
fn reuse_disconnect_no_reply_and_reconnect_never_guess_a_call() {
    let mut state = Carry::default();
    section(&mut state, "first");
    let mut call = wire(1, ":1.1", ":1.2", "Read", &[]);
    call[2] = 1;
    observed(&mut state, &call);
    assert_eq!(state.outstanding(), 0);
    call[2] = 0;
    observed(&mut state, &call);
    observed(&mut state, &call);
    observed(&mut state, &wire(1, ":1.4", ":1.2", "Read", &[]));
    assert_eq!(state.outstanding(), 3);
    let reply = observed(&mut state, &wire(2, ":1.2", ":1.1", "", &[]));
    assert_eq!(reply.attribution, Some(Attribution::Ambiguous));
    assert!(reply.call.is_none());
    change(&mut state, ":1.1", ":1.1", "");
    assert_eq!(state.outstanding(), 1);
    let denied = observed(&mut state, &wire(3, BROKER, ":1.4", "", &[]));
    assert_eq!(denied.attribution, Some(Attribution::BrokerError));
    observed(&mut state, &call);
    let wrong = observed(&mut state, &wire(2, ":1.3", ":1.1", "", &[]));
    assert_eq!(wrong.attribution, Some(Attribution::Conflict));
    observed(&mut state, &call);
    section(&mut state, "second");
    let reply = observed(&mut state, &wire(2, ":1.2", ":1.1", "", &[]));
    assert_eq!(reply.sequence, 1);
    assert_eq!(reply.attribution, Some(Attribution::Unresolved));
    assert!(reply.call.is_none());
}

#[devkit::test]
fn malformed_packets_keep_their_location_and_error() {
    let mut state = Carry::default();
    section(&mut state, "first");
    let bad = observed(&mut state, b"bad");
    assert_eq!(bad.decode_error.as_deref(), Some("invalid_endianness"));
    assert!(bad.header.is_none());
    let mut bytes = wire(1, ":1.4", SERVICE, "Read", &["value"]);
    bytes.pop();
    let bad = observed(&mut state, &bytes);
    assert!(bad.decode_error.is_some());
    assert_eq!(bad.header.unwrap().member.as_deref(), Some("Read"));
}

#[devkit::test]
fn offline_replay_keeps_packet_coordinates_and_counted_loss() {
    use sinex_model::{Class, ReadingOrder, RecordOutcome};
    use sinex_source_core::{DrainInput, Limits, drain};
    let data = wire(1, ":1.3", ":1.2", "Read", &[]);
    let meta = r#"{"monotonic_ns":33,"received_fds":0}"#;
    let bytes = [
        pcapng::section(r#"{"capture_uuid":"sample"}"#).unwrap(),
        pcapng::interface(pcapng::LINKTYPE_DBUS, "").unwrap(),
        pcapng::packet(0, 500, 1, &data, meta).unwrap(),
        pcapng::statistics(0, 501, r#"{"gap":{"stream":"machine.dbus","reason":"overflow","start":null,"end":null,"sequence":{"first_missing":2,"last_missing":3}}}"#).unwrap(),
        pcapng::packet(0, 502, 4, &wire(2, ":1.2", ":1.3", "", &[]), meta).unwrap()
    ].concat();
    let (records, consumed) = pcapng::frame(&bytes);
    assert_eq!(consumed, bytes.len());
    let material = MaterialId::new();
    let replay = |records: &[(usize, usize)], carry| {
        let output = drain(
            &BusParser,
            DrainInput {
                manifest: RecordContext::none().manifest,
                source: "machine.dbus",
                class: Class::Guarded,
                material,
                bytes: bytes.as_slice().into(),
                records,
                carry,
                reading_order: &|start| ReadingOrder(start as i64),
                limits: Limits::default(),
            },
        )
        .unwrap();
        let events = output
            .iter()
            .flat_map(|batch| &batch.outcomes)
            .flat_map(|outcome| match outcome {
                RecordOutcome::Events { events, .. } => events.iter().map(|e| e.payload.clone()),
                RecordOutcome::Failure { reason, .. } => panic!("{reason}"),
            })
            .collect::<Vec<_>>();
        (events, output.last().unwrap().carry.clone())
    };
    let (all, _) = replay(&records, Value::Null);
    let (mut split, carry) = replay(&records[..3], Value::Null);
    split.extend(replay(&records[3..], carry).0);
    assert_eq!(split, all);
    assert_eq!(all.len(), 3);
    assert_eq!(all[1]["sequence"]["last_missing"], 3);
    let reply: BusMessage = serde_json::from_value(all[2].clone()).unwrap();
    assert_eq!(reply.attribution, Some(Attribution::Matched));
    let call = reply.call.unwrap();
    assert_eq!(call.packet.material, material);
    assert_eq!(call.packet.slice(&bytes), Some(data.as_slice()));
}
