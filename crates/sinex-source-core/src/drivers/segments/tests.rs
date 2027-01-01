use super::*;
use crate::drivers::NewMaterial;
use crate::test_support::NOW;
use std::time::Duration;

fn header(capture: &str) -> Vec<u8> {
    let mut bytes = pcapng::section(&json!({"capture_uuid":capture}).to_string()).unwrap();
    bytes.extend(pcapng::interface(pcapng::LINKTYPE_DBUS, "{}").unwrap());
    bytes
}

fn reader(path: &Path) -> Segments {
    Segments::new(
        path.to_owned(),
        InputRef {
            host: "test".into(),
            kind: "socket".into(),
            locator: "synthetic".into(),
        },
    )
}

fn body(material: &NewMaterial) -> Vec<u8> {
    let mut bytes = Vec::new();
    material
        .record_bytes()
        .reader(0, material.records.last().unwrap().1)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

fn admitted(material: &NewMaterial) -> Value {
    (material.cursor_at)(material.records.last().unwrap().1).unwrap()
}

#[devkit::test]
fn closing_a_binary_stream_releases_a_short_pending_tail() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut writer = SegmentWriter::open(root, Rotation::default(), header("a"), false).unwrap();
    let mut reader = reader(root);
    let at = Instant::now();
    let packet = |i| pcapng::packet(0, i, i, &[42; 200], "{}").unwrap();
    writer.append(1, &packet(1)).unwrap();
    writer.sync().unwrap();
    let first = reader
        .poll_live(NOW, &Value::Null, at)
        .unwrap()
        .continue_value()
        .unwrap();
    let cursor = admitted(first.material.as_ref().unwrap());
    writer.append(2, &packet(2)).unwrap();
    writer.sync().unwrap();
    assert!(reader.poll_live(NOW, &cursor, at).unwrap().is_break());
    writer.close().unwrap();
    let last = reader
        .poll_live(NOW, &cursor, at)
        .unwrap()
        .continue_value()
        .unwrap();
    assert_eq!(body(last.material.as_ref().unwrap()), packet(2));
}

#[devkit::test]
fn rotation_preserves_capture_and_acknowledgment_releases_only_unpinned_predecessors() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rotation = Rotation {
        max_bytes: 1,
        max_age: Duration::from_secs(3600),
    };
    let mut writer = SegmentWriter::open(root, rotation, header("a"), false).unwrap();
    let a = pcapng::packet(0, 1, 1, &[42; 200], "{}").unwrap();
    let b = pcapng::packet(0, 2, 2, &[24; 200], "{}").unwrap();
    writer.append(1, &a).unwrap();
    assert_eq!(writer.synced_sequence(), None);
    writer.append(2, &b).unwrap();
    assert_eq!(writer.synced_sequence(), Some(1));
    writer.sync().unwrap();
    assert_eq!(writer.synced_sequence(), Some(2));
    writer.close().unwrap();
    assert_eq!(segments(root).unwrap(), [0, 1]);
    assert!(root.join(marker(1)).exists());
    let mut reader = reader(root);
    let first = reader.poll(NOW, &Value::Null).unwrap().material.unwrap();
    assert!(reader.has_more());
    assert_eq!(body(&first), [header("a"), a].concat());
    let cursor = admitted(&first);
    assert_eq!(reader.committed(&cursor).unwrap(), 0);
    let second = reader.poll(NOW, &cursor).unwrap().material.unwrap();
    assert_eq!(second.previous_part, Some(first.id));
    assert_eq!(second.part_index, 1);
    assert_eq!(body(&second), [header("a"), b].concat());
    let cursor = admitted(&second);
    let held = root.join(name(0));
    assert_eq!(
        reader
            .release_spool(&cursor, &[held.as_os_str()].into())
            .unwrap(),
        0
    );
    assert!(held.exists());
    assert!(root.join(marker(0)).exists());
    assert_eq!(reader.committed(&cursor).unwrap(), 1);
    assert!(!root.join(marker(0)).exists());
    assert_eq!(segments(root).unwrap(), [1]);
}

#[devkit::test]
fn a_missing_rotation_cannot_be_acknowledged_and_deleted_when_it_returns() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rotation = Rotation {
        max_bytes: 1,
        max_age: Duration::from_secs(3600),
    };
    let mut writer = SegmentWriter::open(root, rotation, header("a"), false).unwrap();
    for i in 1..=3 {
        writer
            .append(i, &pcapng::packet(0, i, i, b"packet", "{}").unwrap())
            .unwrap();
    }
    writer.close().unwrap();
    let hidden = root.join("held");
    std::fs::rename(root.join(name(1)), &hidden).unwrap();
    let first = reader(root)
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    let cursor = admitted(&first);
    assert_eq!(cursor["segment"], 0);
    assert!(matches!(
        reader(root).poll(NOW, &cursor),
        Err(DriverError::Read(message)) if message.contains("segment 1 is missing")
    ));

    let mut staged = reader(root);
    staged
        .stage_from(InputAccess::within(vec![root.to_owned()]))
        .unwrap();
    let subset = staged.poll(NOW, &cursor).unwrap().material.unwrap();
    let end = admitted(&subset);
    assert_eq!(end["segment"], 2);
    assert_eq!(staged.committed(&end).unwrap(), 0);

    let bytes = std::fs::read(&hidden).unwrap();
    std::fs::rename(&hidden, root.join(name(1))).unwrap();
    let mut resumed = reader(root);
    assert_eq!(resumed.committed(&cursor).unwrap(), 0);
    assert_eq!(segments(root).unwrap(), [0, 1, 2]);
    let second = resumed.poll(NOW, &cursor).unwrap().material.unwrap();
    assert_eq!(body(&second), bytes);
    let cursor = admitted(&second);
    assert_eq!(cursor["segment"], 1);
    assert_eq!(resumed.committed(&cursor).unwrap(), 1);
    assert_eq!(segments(root).unwrap(), [1, 2]);
    let third = resumed.poll(NOW, &cursor).unwrap().material.unwrap();
    let cursor = admitted(&third);
    assert_eq!(cursor["segment"], 2);
    assert_eq!(resumed.committed(&cursor).unwrap(), 1);
    assert_eq!(segments(root).unwrap(), [2]);
}

/// A producer has already committed the previous segment and removed it.
/// A saved cursor must still link the next segment of that same capture.
#[devkit::test]
fn deployed_state_samples_continue_a_binary_capture() {
    let dir = tempfile::tempdir().unwrap();
    let cursor = json!({
        "segment": 4, "capture_uuid": "a", "part_index": 8, "through": 112,
        "material": "018f0000-0000-7000-8000-000000000001",
        "inner": {"offset": 112, "size": 112, "mtime_ns": 10, "ctime_ns": 11,
            "inode": 23, "looked_ns": 30, "window": "prefix",
            "material": "018f0000-0000-7000-8000-000000000001", "part_index": 0, "through": 112}
    });
    let bytes = [
        header("a"),
        pcapng::packet(0, 3, 5, b"example", "{}").unwrap(),
    ]
    .concat();
    std::fs::write(dir.path().join("000000000005.pcapng"), &bytes).unwrap();
    let material = reader(dir.path())
        .poll(NOW, &cursor)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(material.part_index, 9);
    assert_eq!(json!(material.previous_part), cursor["material"]);
    assert_eq!(material.manifest.previous_through, Some(112));
    assert_eq!(body(&material), bytes);
    assert!(
        reader(dir.path())
            .poll(NOW, &admitted(&material))
            .unwrap()
            .material
            .is_none()
    );
}

/// A backup restores a segment's bytes in a new file.
#[devkit::test]
fn a_restored_segment_is_read_on_from_the_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (spool, restored) = (dir.path().join("spool"), dir.path().join("restored"));
    std::fs::create_dir(&spool).unwrap();
    std::fs::create_dir(&restored).unwrap();
    let mut writer = SegmentWriter::open(&spool, Rotation::default(), header("a"), false).unwrap();
    let packet = |n: u8| pcapng::packet(0, n.into(), n.into(), &[n; 20], "{}").unwrap();
    writer.append(1, &packet(1)).unwrap();
    writer.sync().unwrap();
    let first = reader(&spool)
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    writer.append(2, &packet(2)).unwrap();
    writer.sync().unwrap();
    std::fs::copy(spool.join(name(0)), restored.join(name(0))).unwrap();
    let next = reader(&restored).poll(NOW, &admitted(&first)).unwrap();
    let next = next.material.unwrap();
    assert_eq!(body(&next), packet(2));
    assert_eq!(next.previous_part, Some(first.id));
}

#[devkit::test]
fn active_tail_waits_and_interruption_preserves_every_byte_before_reconnect() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut writer = SegmentWriter::open(root, Rotation::default(), header("a"), false).unwrap();
    let packet = pcapng::packet(0, 1, 1, b"payload", "{}").unwrap();
    writer.append(1, &packet).unwrap();
    let tail = &packet[..11];
    writer.file.write_all(tail).unwrap();
    let mut reader = reader(root);
    let first = reader.poll(NOW, &Value::Null).unwrap().material.unwrap();
    assert_eq!(body(&first), [header("a"), packet.clone()].concat());
    let cursor = admitted(&first);
    assert!(reader.poll(NOW, &cursor).unwrap().material.is_none());
    assert_eq!(
        spool_health::Spool::Pcapng
            .backlog(root, &cursor)
            .unwrap()
            .bytes,
        tail.len() as u64
    );
    drop(writer);
    let next = SegmentWriter::open(root, Rotation::default(), header("b"), false).unwrap();
    let partial = reader.poll(NOW, &cursor).unwrap().material.unwrap();
    assert_eq!(body(&partial), tail);
    assert!(pcapng::decode(&body(&partial), true).is_err());
    assert_eq!(partial.previous_part, Some(first.id));
    let restarted = reader
        .poll(NOW, &admitted(&partial))
        .unwrap()
        .material
        .unwrap();
    assert_eq!(restarted.previous_part, None);
    assert_eq!(restarted.part_index, 0);
    assert_eq!(restarted.manifest.detail("section")["capture_uuid"], "b");
    next.close().unwrap();
}

#[devkit::test]
fn partial_acknowledgment_resumes_at_exact_range_before_later_appends() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut writer = SegmentWriter::open(root, Rotation::default(), header("a"), false).unwrap();
    let packet = pcapng::packet(0, 1, 1, b"payload", "{}").unwrap();
    writer.append(1, &packet).unwrap();
    let first = reader(root)
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    let cursor = (first.cursor_at)(header("a").len()).unwrap();
    let resumed = reader(root).poll(NOW, &cursor).unwrap().material.unwrap();
    assert_eq!(resumed.previous_part, Some(first.id));
    assert_eq!(
        resumed.manifest.previous_through,
        Some(header("a").len() as u64)
    );
    assert_eq!(resumed.manifest.file_offset, Some(header("a").len() as u64));
    assert_eq!(body(&resumed), packet);
    let second = pcapng::packet(0, 2, 2, b"more", "{}").unwrap();
    writer.append(2, &second).unwrap();
    writer.close().unwrap();
    let newest = reader(root)
        .poll(NOW, &admitted(&resumed))
        .unwrap()
        .material
        .unwrap();
    assert_eq!(body(&newest), second);
    assert_eq!(newest.part_index, 2);
}

#[devkit::test]
fn recovery_clears_the_outage_only_after_its_statistics_record() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut writer = SegmentWriter::open(root, Rotation::default(), header("a"), false).unwrap();
    let at = Timestamp::now();
    live_stream::mark_unable(root, at, live_stream::Outage::Disconnected, "offline").unwrap();
    assert!(
        writer
            .resume_gap(NOW, at, |_| Err(io::Error::other("encode")), "stream")
            .is_err()
    );
    assert!(live_stream::stored_unable(root).unwrap().is_some());
    writer
        .resume_gap(
            NOW,
            at,
            |gap| {
                assert_eq!(gap.reason, "disconnected");
                assert_eq!(gap.start, Some(at));
                pcapng::statistics(0, 1, &json!({"gap":gap}).to_string()).map_err(io::Error::other)
            },
            "stream",
        )
        .unwrap();
    // The stream runs again. What stays in the spool is the running capture's
    // own mark, which would date a kill from here.
    assert!(live_stream::unable().iter().all(|(spool, _)| spool != root));
    let running = live_stream::stored_unable(root).unwrap().unwrap();
    assert_eq!(running.outage, live_stream::Outage::Interrupted);
    assert_eq!(running.since, at);
    let material = reader(root)
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    let (start, end) = *material.records.last().unwrap();
    assert!(matches!(
        pcapng::decode(&body(&material)[start..end], true).unwrap(),
        Some((pcapng::Block::Statistics { .. }, _))
    ));
    writer.close().unwrap();
    let ended = live_stream::stored_unable(root).unwrap().unwrap();
    assert_eq!(ended.outage, live_stream::Outage::NotRunning);
}

#[devkit::test]
fn spool_ownership_and_creation_modes_are_explicit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("spool");
    for (daemon, directory, file) in [(true, 0o2750, 0o640), (false, 0o700, 0o600)] {
        let path = root.join(directory.to_string());
        let writer = SegmentWriter::open(&path, Rotation::default(), header("a"), daemon).unwrap();
        assert!(SegmentWriter::open(&path, Rotation::default(), header("b"), daemon).is_err());
        assert_eq!(
            path.metadata().unwrap().permissions().mode() & 0o7777,
            directory
        );
        assert_eq!(
            path.join(name(0)).metadata().unwrap().permissions().mode() & 0o7777,
            file
        );
        writer.close().unwrap();
    }
    let alias = dir.path().join("alias");
    std::os::unix::fs::symlink(root, &alias).unwrap();
    assert!(SegmentWriter::open(alias, Rotation::default(), header("a"), true).is_err());
}

#[devkit::test]
fn staged_pcapng_checks_each_read_and_never_owns_the_spool() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let spool = root.join("spool");
    std::fs::create_dir(&spool).unwrap();
    let outside = root.join("other");
    std::fs::write(&outside, header("outside")).unwrap();
    std::os::unix::fs::symlink(&outside, spool.join(name(0))).unwrap();
    std::fs::write(spool.join(name(1)), header("b")).unwrap();
    let mut staged = reader(&spool);
    let grant = InputAccess::within(vec![spool.clone()]);
    staged.stage_from(grant.clone()).unwrap();
    let unavailable = staged.poll(NOW, &Value::Null).unwrap();
    assert!(unavailable.observation.unavailable.is_some());
    assert!(unavailable.material.is_none());
    assert_eq!(unavailable.cursor_without_material, Value::Null);
    std::fs::remove_file(spool.join(name(0))).unwrap();
    std::fs::write(spool.join(name(0)), header("a")).unwrap();
    let first = staged.poll(NOW, &Value::Null).unwrap().material.unwrap();
    std::os::unix::fs::symlink(&outside, spool.join(marker(1))).unwrap();
    assert!(staged.poll(NOW, &admitted(&first)).is_err());
    std::fs::remove_file(spool.join(marker(1))).unwrap();
    let second = staged
        .poll(NOW, &admitted(&first))
        .unwrap()
        .material
        .unwrap();
    let cursor = admitted(&second);
    assert_eq!(staged.committed(&cursor).unwrap(), 0);
    staged.stage_from(InputAccess::Local).unwrap();
    assert_eq!(staged.committed(&cursor).unwrap(), 0);
    assert_eq!(segments(&spool).unwrap(), [0, 1]);
    staged.stage_from(InputAccess::within(Vec::new())).unwrap();
    assert!(staged.poll(NOW, &cursor).is_err());
}
