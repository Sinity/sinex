use super::*;
use pcapng::Block;
use sinex_source_core::drivers::live_stream::{Outage, mark_unable};

fn received(sequence: u64, data: &[u8]) -> Received {
    Received {
        sequence,
        at: Timestamp::from_unix_ns(i128::from(sequence) * 10).unwrap(),
        options: Packet {
            monotonic_ns: sequence,
            received_fds: 0,
        },
        data: data.to_vec(),
        queued: Instant::now(),
    }
}

fn blocks(bytes: &[u8]) -> Vec<Block<'_>> {
    pcapng::frame(bytes)
        .0
        .into_iter()
        .map(|(start, end)| pcapng::decode(&bytes[start..end], true).unwrap().unwrap().0)
        .collect()
}

fn stats(block: &Block<'_>) -> serde_json::Value {
    let Block::Statistics { metadata, .. } = block else {
        panic!("expected statistics")
    };
    serde_json::from_str(metadata).unwrap()
}

#[devkit::test]
fn overflow_is_ordered_and_counted_even_when_stop_is_next() {
    let dir = tempfile::tempdir().unwrap();
    let mut header = pcapng::section("{}").unwrap();
    header.extend(pcapng::interface(pcapng::LINKTYPE_DBUS, "{}").unwrap());
    let writer = SegmentWriter::open(dir.path(), Rotation::default(), header, false).unwrap();
    let shared = Shared::default();
    // Hold the consumer off until the queue is saturated. The first record
    // exceeds the byte budget, but fits by itself.
    {
        let mut queue = shared.queue.lock().unwrap();
        queue.push(received(1, b"oversized"), 3, 4);
        queue.push(received(2, b"a"), 3, 4);
        queue.push(received(3, b"b"), 3, 4);
        queue.stopped = true;
    }
    assert_eq!(
        shared.drain(sinex_model::Timestamp::now, writer).unwrap(),
        1
    );
    let bytes = std::fs::read(dir.path().join("000000000000.pcapng")).unwrap();
    let records = blocks(&bytes);
    assert_eq!(records.len(), 5);
    let Block::Packet {
        packet_id, data, ..
    } = &records[2]
    else {
        panic!()
    };
    assert_eq!(*packet_id, 1);
    assert_eq!(*data, b"oversized");
    let loss: Statistics = serde_json::from_value(stats(&records[3])).unwrap();
    assert_eq!(
        loss.gap.unwrap(),
        Gap {
            stream: "machine.dbus".into(),
            start: Some(Timestamp::from_unix_ns(20).unwrap()),
            end: Some(Timestamp::from_unix_ns(30).unwrap()),
            reason: "overflow".into(),
            sequence: Some(SequenceGap {
                first_missing: 2,
                last_missing: 3
            }),
        }
    );
    let end = stats(&records[4]);
    assert_eq!(end["overflow"], 2);
    assert_eq!(end["peak_bytes"], 9);
    assert_eq!(end["peak_packets"], 1);
    assert_eq!(end["synced_sequence"], 1);
    assert!(dir.path().join("000000000000.closed").exists());
}

#[devkit::test]
fn distinct_losses_stay_on_either_side_of_an_accepted_packet() {
    let mut queue = Queue::default();
    queue.push(received(1, b"a"), 1, 10);
    queue.push(received(2, b"b"), 1, 10);
    assert!(matches!(queue.pop(), Some(Item::Message(_))));
    queue.push(received(3, b"c"), 1, 10);
    queue.push(received(4, b"d"), 1, 10);
    assert!(
        matches!(queue.pop(), Some(Item::Loss { sequence, .. }) if sequence.first_missing == 2 && sequence.last_missing == 2)
    );
    assert!(matches!(queue.pop(), Some(Item::Message(packet)) if packet.sequence == 3));
    assert!(
        matches!(queue.pop(), Some(Item::Loss { sequence, .. }) if sequence.first_missing == 4 && sequence.last_missing == 4)
    );
    assert_eq!(queue.bytes, 0);
}

#[devkit::test]
fn reconnect_persists_a_single_disconnected_gap_before_new_packets() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    let at = Timestamp::from_unix_secs(100).unwrap();
    mark_unable(spool, at, Outage::Disconnected, "offline").unwrap();
    let mut writer = Writer::open(
        sinex_model::Timestamp::now,
        spool,
        "synthetic",
        ":1.7",
        false,
    )
    .unwrap();
    writer.push(vec![0, 1, 255], 2).unwrap();
    assert_eq!(writer.close().unwrap(), 1);
    let bytes = std::fs::read(spool.join("000000000000.pcapng")).unwrap();
    let records = blocks(&bytes);
    let Block::Section { metadata } = &records[0] else {
        panic!()
    };
    let first: Section = serde_json::from_str(metadata).unwrap();
    assert_eq!(first.bootstrap.as_deref(), Some(":1.7"));
    let statistics: Statistics = serde_json::from_value(stats(&records[2])).unwrap();
    let gap = statistics.gap.unwrap();
    assert_eq!(gap.reason, "disconnected");
    assert_eq!(gap.start, Some(at));
    assert!(gap.end.is_some());
    assert_eq!(gap.sequence, None);
    let Block::Packet { data, metadata, .. } = &records[3] else {
        panic!()
    };
    assert_eq!(*data, [0, 1, 255]);
    let packet: Packet = serde_json::from_str(metadata).unwrap();
    assert_eq!(packet.received_fds, 2);
    let writer = Writer::open(
        sinex_model::Timestamp::now,
        spool,
        "synthetic",
        ":1.8",
        false,
    )
    .unwrap();
    assert_eq!(writer.close().unwrap(), 0);
    let bytes = std::fs::read(spool.join("000000000001.pcapng")).unwrap();
    let records = blocks(&bytes);
    assert_eq!(records.len(), 4);
    let Block::Section { metadata } = &records[0] else {
        panic!()
    };
    let second: Section = serde_json::from_str(metadata).unwrap();
    assert_ne!(first.capture_uuid, second.capture_uuid);
    // The outage was written once; what is left is the time between the writers.
    let statistics: Statistics = serde_json::from_value(stats(&records[2])).unwrap();
    let between = statistics.gap.unwrap();
    assert_eq!(between.reason, "not_running");
    assert!(between.start >= gap.end && between.start <= between.end);
    let statistics: Statistics = serde_json::from_value(stats(&records[3])).unwrap();
    assert_eq!(statistics.gap, None);
}

#[devkit::test]
fn sync_is_due_both_when_idle_and_when_packets_are_waiting() {
    let shared = Shared::default();
    assert!(matches!(shared.next(Instant::now()), Work::Sync));
    shared.queue.lock().unwrap().push(received(1, b"a"), 1, 10);
    assert!(matches!(shared.next(Instant::now()), Work::Sync));
    assert!(matches!(
        shared.queue.lock().unwrap().pop(),
        Some(Item::Message(_))
    ));
}
