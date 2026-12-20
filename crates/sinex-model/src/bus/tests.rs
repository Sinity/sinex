use super::*;
use serde_json::json;

// The reply serial and UNIX_FDS variants each occupy exactly eight bytes.
// The final field is the body signature; its trailing pad is outside the
// fields array and inside the packet.
fn reply(signature: &str, body: &[u8], big: bool) -> Vec<u8> {
    let word = |n: u32| {
        if big {
            n.to_be_bytes()
        } else {
            n.to_le_bytes()
        }
    };
    let mut packet = vec![if big { b'B' } else { b'l' }, 2, 0, 1];
    packet.extend(word(body.len() as u32));
    packet.extend(word(0x1234));
    packet.extend(word(22 + signature.len() as u32));
    packet.extend([5, 1, b'u', 0]);
    packet.extend(word(42));
    packet.extend([9, 1, b'u', 0]);
    packet.extend(word(1));
    packet.extend([8, 1, b'g', 0, signature.len() as u8]);
    packet.extend(signature.as_bytes());
    packet.push(0);
    packet.resize(packet.len().next_multiple_of(8), 0);
    packet.extend(body);
    packet
}

#[devkit::test]
fn both_byte_orders_keep_typed_headers_and_descriptor_indexes() {
    for big in [false, true] {
        let value = if big {
            27u32.to_be_bytes()
        } else {
            27u32.to_le_bytes()
        };
        let packet = reply("uh", &[value, [0; 4]].concat(), big);
        let message = decode(&packet).unwrap();
        assert_eq!(message.header, decode_header(&packet).unwrap());
        assert_eq!(message.header.serial, 0x1234);
        assert_eq!(message.header.reply_serial, Some(42));
        assert_eq!(message.header.unix_fds, 1);
        assert_eq!(message.header.endianness, if big { 'B' } else { 'l' });
        assert_eq!(message.args.unwrap(), [json!(27), json!(0)]);
    }
}

#[devkit::test]
fn dictionary_variants_and_structs_align_from_the_packet_start() {
    let body = [
        19, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, b'x', 0, 2, b'a', b'y', 0, 0, 0, 3, 0, 0, 0, 0, 128,
        255, 0, 0, 0, 0, 0, 255, 255, 255, 255, 1, 0, 0, 0,
    ];
    let packet = reply("a{sv}(ib)", &body, false);
    let message = decode(&packet).unwrap();
    assert_eq!(
        message.args.unwrap(),
        [json!({"x":[0,128,255]}), json!([-1, true])]
    );
    for end in 0..packet.len() {
        assert!(
            decode(&packet[..end])
                .and_then(|message| message.args)
                .is_err()
        );
    }
    // A short array may not borrow the adjacent bytes to finish its value.
    let mut short = body;
    short[0] -= 1;
    assert!(
        decode(&reply("a{sv}(ib)", &short, false))
            .unwrap()
            .args
            .is_err()
    );
}

#[devkit::test]
fn malformed_bodies_leave_header_evidence_without_successful_arguments() {
    for (signature, body, kind) in [
        ("h", [1, 0, 0, 0], "invalid_fd_index"),
        ("b", [2, 0, 0, 0], "invalid_boolean"),
        ("a()", [0; 4], "invalid_signature"),
        ("a{vs}", [0; 4], "invalid_signature"),
        ("a{sv}", [255; 4], "truncated"),
        ("", [0; 4], "invalid_length"),
    ] {
        let message = decode(&reply(signature, &body, false)).unwrap();
        assert_eq!(message.header.reply_serial, Some(42));
        assert_eq!(message.args.unwrap_err().kind(), kind);
    }
}

#[devkit::test]
fn rejects_invalid_header_variants_and_duplicate_fields() {
    let mut bytes = reply("", &[], false);
    bytes[18] = b'i';
    assert_eq!(decode_header(&bytes), Err(HEADER));
    bytes[18] = b'u';
    bytes[24] = 5;
    assert_eq!(decode_header(&bytes), Err(HEADER));
    bytes[24] = 127;
    assert_eq!(decode(&bytes).unwrap().args.unwrap(), Vec::<Value>::new());
}

#[devkit::test]
fn selection_still_checks_the_shapes_and_values_of_discarded_arrays() {
    let skip = |_: &Header| false;
    let packet = reply("ay", &[1, 0, 0, 0, 255], false);
    assert!(
        decode_selected(&packet, skip)
            .unwrap()
            .args
            .unwrap()
            .is_empty()
    );
    assert_eq!(decode(&packet).unwrap().args.unwrap(), [json!([255])]);
    for (sig, data) in [
        ("au", &[1, 0, 0, 0, 1][..]),
        ("ab", &[4, 0, 0, 0, 2, 0, 0, 0][..]),
    ] {
        assert!(
            decode_selected(&reply(sig, data, false), skip)
                .unwrap()
                .args
                .is_err()
        );
    }
}
