use super::*;

// Independent wire example. The timestamp is two words, high first; the
// packet id is a single little-endian integer. The packet has one pad byte.
const HEADER: &[u8] = &[
    10, 13, 13, 10, 32, 0, 0, 0, 77, 60, 43, 26, 1, 0, 0, 0, 255, 255, 255, 255, 255, 255, 255,
    255, 0, 0, 0, 0, 32, 0, 0, 0,
];
const DEVICE: &[u8] = &[
    1, 0, 0, 0, 32, 0, 0, 0, 231, 0, 0, 0, 0, 0, 0, 0, 9, 0, 1, 0, 9, 0, 0, 0, 0, 0, 0, 0, 32, 0,
    0, 0,
];
const MESSAGE: &[u8] = &[
    6, 0, 0, 0, 52, 0, 0, 0, 0, 0, 0, 0, 4, 3, 2, 1, 8, 7, 6, 5, 3, 0, 0, 0, 3, 0, 0, 0, 42, 127,
    255, 0, 5, 0, 8, 0, 8, 7, 6, 5, 4, 3, 2, 1, 0, 0, 0, 0, 52, 0, 0, 0,
];
const TIME: u64 = 0x0102030405060708;

#[devkit::test]
fn standard_section_and_packet_wire_layout() {
    assert_eq!(section("").unwrap(), HEADER);
    assert_eq!(interface(LINKTYPE_DBUS, "").unwrap(), DEVICE);
    assert_eq!(packet(0, TIME, TIME, &[42, 127, 255], "").unwrap(), MESSAGE);
    let bytes = [HEADER, DEVICE, MESSAGE].concat();
    assert_eq!(frame(&bytes), (vec![(0, 32), (32, 64), (64, 116)], 116));
    assert_eq!(
        decode(&bytes, true).unwrap(),
        Some((
            Block::Section {
                metadata: String::new()
            },
            32
        ))
    );
    assert_eq!(
        decode(&bytes[32..], true).unwrap(),
        Some((
            Block::Interface {
                link_type: 231,
                metadata: String::new()
            },
            32
        ))
    );
    assert_eq!(
        decode(&bytes[64..], true).unwrap(),
        Some((
            Block::Packet {
                interface: 0,
                timestamp_ns: TIME,
                packet_id: TIME,
                data: &[42, 127, 255],
                metadata: String::new()
            },
            52
        ))
    );
}

#[devkit::test]
fn incomplete_tails_wait_only_while_active() {
    for block in [
        HEADER,
        DEVICE,
        MESSAGE,
        &statistics(1, TIME, "closed").unwrap(),
    ] {
        for n in 1..block.len() {
            let partial = &block[..n];
            assert_eq!(decode(partial, false).unwrap(), None);
            assert!(decode(partial, true).is_err());
            let bytes = [HEADER, partial].concat();
            assert_eq!(frame_active(&bytes), (vec![(0, 32)], 32));
            assert_eq!(
                frame(&bytes),
                (vec![(0, 32), (32, bytes.len())], bytes.len())
            );
        }
    }
}

#[devkit::test]
fn metadata_crosses_comment_boundaries_without_splitting_characters() {
    for metadata in [
        "a".repeat(65_535),
        "🌀".repeat(65_536),
        "sinex.cont:0:E:literal".to_owned(),
    ] {
        let bytes = statistics(3, TIME, &metadata).unwrap();
        assert_eq!(
            decode(&bytes, true).unwrap(),
            Some((
                Block::Statistics {
                    interface: 3,
                    timestamp_ns: TIME,
                    metadata: metadata.clone(),
                },
                bytes.len()
            ))
        );
        let bytes = packet(2, TIME, u64::MAX, b"data", &metadata).unwrap();
        assert_eq!(
            decode(&bytes, true).unwrap(),
            Some((
                Block::Packet {
                    interface: 2,
                    timestamp_ns: TIME,
                    packet_id: u64::MAX,
                    data: b"data",
                    metadata,
                },
                bytes.len()
            ))
        );
    }
}

#[devkit::test]
fn lost_reordered_or_unfinished_comments_are_failures() {
    let original = section(&"x".repeat(70_000)).unwrap();
    let index = original
        .windows(b"sinex.cont:1:E:".len())
        .position(|window| window == b"sinex.cont:1:E:")
        .unwrap()
        + CONTINUATION.len();
    for (at, change) in [(index, b'0'), (index, b'2'), (index + 2, b'+')] {
        let mut corrupted = original.clone();
        corrupted[at] = change;
        assert!(decode(&corrupted, true).is_err());
    }
}

#[devkit::test]
fn malformed_headers_and_options_never_become_empty_capture() {
    for (record, at, value) in [
        (HEADER, 8, 0),
        (DEVICE, 12, 20),
        (DEVICE, 20, 6),
        (MESSAGE, 0, 42),
        (MESSAGE, 4, 0),
        (MESSAGE, 4, 51),
        (MESSAGE, 4, 24),
        (MESSAGE, 20, 2),
        (MESSAGE, 24, 2),
        (MESSAGE, 32, 0xffff_0005),
        (MESSAGE, 32, 0x0008_0001),
        (MESSAGE, 48, 48),
    ] {
        let mut bytes = record.to_vec();
        bytes[at..at + 4].copy_from_slice(&u32::to_le_bytes(value));
        assert!(decode(&bytes, false).is_err());
        assert_eq!(frame(&bytes), (vec![(0, bytes.len())], bytes.len()));
    }
    let mut bytes = MESSAGE.to_vec();
    bytes[20..28].fill(255);
    assert!(decode(&bytes, true).is_err());
}

#[devkit::test]
fn pcapng_segment_round_trips_through_a_standard_reader() {
    use crate::drivers::{live_stream::Rotation, segments::SegmentWriter};
    use pcap_file::DataLink;
    use pcap_file::pcapng::blocks::{
        enhanced_packet::EnhancedPacketOption, interface_description::InterfaceDescriptionOption,
        section_header::SectionHeaderOption,
    };
    use pcap_file::pcapng::{Block as ReadBlock, PcapNgReader};

    // A D-Bus method return carrying one byte. The three packet padding
    // bytes must not become part of the D-Bus message.
    let reply = [
        b'l', 2, 0, 1, 1, 0, 0, 0, 2, 0, 0, 0, 15, 0, 0, 0, 5, 1, b'u', 0, 1, 0, 0, 0, 8, 1, b'g',
        0, 1, b'y', 0, 0, 42,
    ];
    let dir = tempfile::tempdir().unwrap();
    let mut header = section("synthetic capture").unwrap();
    header.extend(interface(LINKTYPE_DBUS, "synthetic bus").unwrap());
    let rotation = Rotation {
        max_bytes: 1,
        ..Rotation::default()
    };
    let mut writer = SegmentWriter::open(dir.path(), rotation, header, false).unwrap();
    let sequences = [0x1122_3344_5566_7788_u64, 0x1122_3344_5566_7789];
    for (index, sequence) in sequences.into_iter().enumerate() {
        let block = packet(0, TIME + index as u64, sequence, &reply, "received").unwrap();
        writer.append(sequence, &block).unwrap();
    }
    writer.close().unwrap();

    // Each rotated segment must stand alone, including its time resolution.
    for (index, sequence) in sequences.into_iter().enumerate() {
        let file = std::fs::File::open(dir.path().join(format!("{index:012}.pcapng"))).unwrap();
        let mut reader = PcapNgReader::new(file).unwrap();
        assert!(
            reader
                .section()
                .options
                .contains(&SectionHeaderOption::Comment("synthetic capture".into()))
        );
        let ReadBlock::InterfaceDescription(device) = reader.next_block().unwrap().unwrap() else {
            panic!("expected an interface description");
        };
        assert_eq!(device.linktype, DataLink::DBUS);
        assert_eq!(device.snaplen, 0);
        assert!(
            device
                .options
                .contains(&InterfaceDescriptionOption::IfTsResol(9))
        );
        assert!(
            device
                .options
                .contains(&InterfaceDescriptionOption::Comment("synthetic bus".into()))
        );
        let ReadBlock::EnhancedPacket(frame) = reader.next_block().unwrap().unwrap() else {
            panic!("expected an enhanced packet");
        };
        assert_eq!(frame.interface_id, 0);
        assert_eq!(frame.timestamp.as_nanos(), u128::from(TIME) + index as u128);
        assert_eq!(frame.original_len as usize, reply.len());
        assert_eq!(frame.data.as_ref(), reply);
        assert!(
            frame
                .options
                .contains(&EnhancedPacketOption::Comment("received".into()))
        );
        // pcap-file 2 exposes epb_packetid as an unrecognized option.
        assert!(frame.options.iter().any(|option| matches!(option,
            EnhancedPacketOption::Unknown(raw) if raw.code == 5 && raw.value.as_ref() == sequence.to_le_bytes()
        )));
        assert!(reader.next_block().is_none());
    }
}
