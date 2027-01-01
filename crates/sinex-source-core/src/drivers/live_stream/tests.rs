use super::*;
use crate::RecordShape;
use crate::test_support::NOW;

fn wrapped_record(received: Timestamp, line: &[u8]) -> Vec<u8> {
    let line = std::str::from_utf8(line).unwrap();
    let mut bytes =
        serde_json::to_vec(&json!({"line": line, "received_ns": received.unix_ns().to_string()}))
            .unwrap();
    bytes.push(b'\n');
    bytes
}

fn dir() -> PathBuf {
    std::env::temp_dir().join(format!("sinex-live-{}", uuid::Uuid::now_v7()))
}

fn stream(spool: &Path) -> LiveStream {
    LiveStream::new(
        spool.to_owned(),
        InputRef {
            kind: "socket".into(),
            locator: "test".into(),
            host: "h".into(),
        },
    )
}

fn lines_of(a: &Acquired) -> Vec<String> {
    let m = a.material.as_ref().unwrap();
    m.records
        .iter()
        .map(|(s, e)| {
            let bytes = &crate::test_support::body(m)[*s..*e];
            if m.manifest.details.contains_key("received_ns") {
                String::from_utf8(bytes.to_vec()).unwrap()
            } else {
                String::from_utf8(Captured::decode(bytes).unwrap().bytes).unwrap()
            }
        })
        .collect()
}

fn end_cursor(a: &Acquired) -> Value {
    let m = a.material.as_ref().unwrap();
    (m.cursor_at)(crate::test_support::body(m).len()).unwrap()
}

#[devkit::test]
fn live_turns_bound_the_small_tail_without_delaying_a_drain() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
    let mut live = stream(dir.path());
    let start = Instant::now();
    let mut cursor = Value::Null;
    let mut records = Vec::new();
    let mut offers = Vec::new();
    // Two minutes at ten lines per second. Advance only the polling clock.
    for tick in 0..1200 {
        let line = format!("workspacev2>>{tick},synthetic\n");
        writer.append(Timestamp::now(), line.as_bytes()).unwrap();
        if tick % 10 == 9 {
            writer.sync().unwrap();
        }
        let now = start + Duration::from_millis(tick * 100);
        match live.poll_live(NOW, &cursor, now).unwrap() {
            ControlFlow::Continue(part) => {
                offers.push(tick);
                records.extend(lines_of(&part));
                cursor = end_cursor(&part);
            }
            ControlFlow::Break(until) => {
                assert!(until > now);
                assert_eq!(until, start + Duration::from_secs((tick / 40 + 1) * 4));
            }
        }
    }
    assert_eq!(offers, (0..1200).step_by(40).collect::<Vec<_>>());
    assert_eq!(writer.syncs(), 120);
    let tail = live.poll(NOW, &cursor).unwrap();
    assert_eq!(lines_of(&tail).len(), 39);
    records.extend(lines_of(&tail));
    assert_eq!(
        records,
        (0..1200)
            .map(|i| format!("workspacev2>>{i},synthetic\n"))
            .collect::<Vec<_>>()
    );
    assert!(
        live.poll(NOW, &end_cursor(&tail))
            .unwrap()
            .material
            .is_none()
    );
}

#[devkit::test]
fn quiet_streams_and_large_or_restarted_tails_are_offered_immediately() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
    let mut live = stream(dir.path());
    let now = Instant::now();
    let mut cursor = Value::Null;
    for (delay, line) in [(0, "first"), (30, "after quiet"), (31, "more")] {
        writer.append(Timestamp::now(), line.as_bytes()).unwrap();
        writer.sync().unwrap();
        let at = now + Duration::from_secs(delay);
        if delay == 31 {
            assert!(live.poll_live(NOW, &cursor, at).unwrap().is_break());
            live = stream(dir.path());
        }
        let part = live
            .poll_live(NOW, &cursor, at)
            .unwrap()
            .continue_value()
            .unwrap();
        assert_eq!(lines_of(&part), [line]);
        cursor = end_cursor(&part);
    }
    let large = "x".repeat(256 * 1024);
    writer.append(Timestamp::now(), large.as_bytes()).unwrap();
    let part = live
        .poll_live(NOW, &cursor, now + Duration::from_secs(32))
        .unwrap()
        .continue_value()
        .unwrap();
    assert_eq!(lines_of(&part), [large]);
}

#[devkit::test]
fn captured_lines_are_acquired_once_in_order() {
    let spool = dir();
    let stop = crate::capture::CaptureStop::new(|| Timestamp::from_unix_ns(123).unwrap(), None);
    let mut writer = SpoolWriter::open(stop.clock(), &spool, Rotation::default()).unwrap();
    let n = capture_lines(&b"a>>1\nb>>2\nc>>3"[..], &mut writer, Duration::ZERO).unwrap();
    assert_eq!(n, 3);
    let mut live = stream(&spool);
    stop.stop();
    assert_eq!(stop.stopped_at(), Some(stop.now()));
    let looked = || Timestamp::from_unix_ns(456).unwrap();
    let first = live.poll(looked, &Value::Null).unwrap();
    assert_eq!(first.observation.observed_at, Some(looked()));
    assert_eq!(
        first
            .material
            .as_ref()
            .unwrap()
            .manifest
            .detail("received_ns"),
        &json!([123, 123, 123])
    );
    assert_eq!(lines_of(&first), vec!["a>>1\n", "b>>2\n", "c>>3"]);
    let cursor = end_cursor(&first);
    let again = live.poll(looked, &cursor).unwrap();
    assert!(again.material.is_none());
}

#[devkit::test]
fn staged_spools_use_current_grants_and_leave_segments_intact() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let spool = root.join("staged");
    std::fs::create_dir(&spool).unwrap();
    let first = segment_path(&spool, 0);
    let outside = root.join("outside");
    std::fs::write(&outside, wrapped_record(Timestamp::now(), b"outside")).unwrap();
    std::os::unix::fs::symlink(&outside, &first).unwrap();
    std::fs::write(
        segment_path(&spool, 1),
        wrapped_record(Timestamp::now(), b"second"),
    )
    .unwrap();

    let mut reader = stream(&spool);
    reader
        .stage_from(InputAccess::within(vec![spool.clone()]))
        .unwrap();
    let unavailable = reader.poll(NOW, &Value::Null).unwrap();
    assert!(unavailable.material.is_none());
    assert!(unavailable.observation.unavailable.is_some());
    assert_eq!(unavailable.cursor_without_material, Value::Null);

    std::fs::remove_file(&first).unwrap();
    std::fs::write(&first, wrapped_record(Timestamp::now(), b"first")).unwrap();
    let acquired = reader.poll(NOW, &Value::Null).unwrap();
    assert_eq!(lines_of(&acquired), vec!["first"]);
    let next = reader.poll(NOW, &end_cursor(&acquired)).unwrap();
    assert_eq!(lines_of(&next), vec!["second"]);
    let cursor = end_cursor(&next);
    assert_eq!(reader.committed(&cursor).unwrap(), 0);
    assert_eq!(segments(&spool).unwrap(), vec![0, 1]);

    reader.stage_from(InputAccess::within(vec![])).unwrap();
    assert!(reader.poll(NOW, &cursor).is_err());
}

#[devkit::test]
fn parts_continue_across_segments() {
    let spool = dir();
    let rotation = Rotation {
        max_bytes: 1,
        max_age: Duration::from_secs(3600),
    };
    let mut writer = SpoolWriter::open(NOW, &spool, rotation).unwrap();
    writer.append(Timestamp::now(), b"one").unwrap();
    writer.sync().unwrap();
    let mut live = stream(&spool);
    let first = live.poll(NOW, &Value::Null).unwrap();
    let m1 = first.material.as_ref().unwrap();
    assert_eq!((m1.part_index, m1.previous_part), (0, None));
    let cursor = end_cursor(&first);

    writer.append(Timestamp::now(), b"two").unwrap(); // rotates first
    writer.append(Timestamp::now(), b"three").unwrap();
    writer.sync().unwrap();
    assert_eq!(segments(&spool).unwrap().len(), 3);

    let second = live.poll(NOW, &cursor).unwrap();
    assert_eq!(lines_of(&second), vec!["two"]);
    let m2 = second.material.as_ref().unwrap();
    assert_eq!(m2.part_index, 1);
    assert_eq!(m2.previous_part, Some(m1.id));
    let cursor = end_cursor(&second);

    let third = live.poll(NOW, &cursor).unwrap();
    assert_eq!(lines_of(&third), vec!["three"]);
    let m3 = third.material.as_ref().unwrap();
    assert_eq!((m3.part_index, m3.previous_part), (2, Some(m2.id)));
    let cursor = end_cursor(&third);
    assert!(live.poll(NOW, &cursor).unwrap().material.is_none());

    assert_eq!(live.committed(&cursor).unwrap(), 2);
    assert_eq!(segments(&spool).unwrap(), vec![2]);
}

#[devkit::test]
fn bytes_that_are_not_utf8_survive() {
    let old = Captured::decode(br#"{"received_ns":"88","line_hex":"ff61"}"#).unwrap();
    assert_eq!(old.bytes, vec![0xff, b'a']);
    let spool = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open(NOW, spool.path(), Default::default()).unwrap();
    writer.append(old.received, &old.bytes).unwrap();
    writer.sync().unwrap();
    let captured = segment_records(spool.path(), 0)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(captured.received, old.received);
    assert_eq!(captured.bytes, old.bytes);
}

#[devkit::test]
fn a_restarted_capture_starts_a_new_segment() {
    let spool = dir();
    let mut w = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    w.append(Timestamp::now(), b"x").unwrap();
    drop(w);
    // A partial line left by a crash stays where it is.
    let mut f = OpenOptions::new()
        .append(true)
        .open(segment_path(&spool, 0).with_extension("stream"))
        .unwrap();
    f.write_all(b"{\"partial").unwrap();
    let w = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    assert_eq!(w.segment(), 1);
}

#[devkit::test]
fn empty_spool_is_unchanged_not_an_error() {
    let spool = dir();
    std::fs::create_dir_all(&spool).unwrap();
    let mut live = stream(&spool);
    let a = live.poll(NOW, &Value::Null).unwrap();
    assert!(a.material.is_none());
    assert!(a.observation.unavailable.is_none() && !a.observation.changed);
    // Nor is a spool capture has not created yet.
    let missing = stream(&dir()).poll(NOW, &Value::Null).unwrap();
    assert!(missing.material.is_none() && missing.observation.unavailable.is_none());
}

#[devkit::test]
fn first_capture_after_an_empty_segment_poll_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
    let mut live = stream(dir.path());
    let first = live.poll(NOW, &Value::Null).unwrap();
    assert!(first.material.is_none());
    let saved: Value =
        serde_json::from_slice(&serde_json::to_vec(&first.cursor_without_material).unwrap())
            .unwrap();
    assert!(live.poll(NOW, &saved).unwrap().material.is_none());
    writer
        .append(Timestamp::now(), b"first synthetic line")
        .unwrap();
    writer.sync().unwrap();
    let next = live.poll(NOW, &saved).unwrap();
    assert_eq!(lines_of(&next), ["first synthetic line"]);
    assert!(
        live.poll(NOW, &end_cursor(&next))
            .unwrap()
            .material
            .is_none()
    );
}

#[devkit::test]
fn closed_segments_continue_but_active_or_partial_eof_waits() {
    let spool = dir();
    let mut capture = SpoolWriter::open(
        NOW,
        &spool,
        Rotation {
            max_bytes: 1,
            max_age: Duration::from_secs(3600),
        },
    )
    .unwrap();
    for line in [b"first".as_slice(), b"second", b"third"] {
        capture.append(Timestamp::now(), line).unwrap();
    }
    capture.sync().unwrap();
    let mut live = stream(&spool);
    let mut cursor = Value::Null;
    for (index, wanted) in ["first", "second", "third"].into_iter().enumerate() {
        let acquired = live.poll(NOW, &cursor).unwrap();
        assert_eq!(lines_of(&acquired), [wanted]);
        assert_eq!(live.has_more(), index < 2);
        cursor = end_cursor(&acquired);
    }
    let empty = live.poll(NOW, &cursor).unwrap();
    assert!(empty.material.is_none());
    assert!(!live.has_more());
    let mut tail = OpenOptions::new()
        .append(true)
        .open(segment_path(&spool, capture.segment()).with_extension("stream"))
        .unwrap();
    tail.write_all(b"{\"partial").unwrap();
    let partial = live.poll(NOW, &empty.cursor_without_material).unwrap();
    assert!(partial.material.is_none());
    assert!(!live.has_more());
    drop(capture);
    let mut later = SpoolWriter::open(NOW, &spool, Default::default()).unwrap();
    later.append(Timestamp::now(), b"fourth").unwrap();
    later.sync().unwrap();
    let closed = live.poll(NOW, &partial.cursor_without_material).unwrap();
    let material = closed.material.as_ref().unwrap();
    assert_eq!(crate::test_support::body(material), b"{\"partial");
    assert!(matches!(
        &drained(material)[..],
        [sinex_model::RecordOutcome::Failure { .. }]
    ));
    assert_eq!(
        lines_of(&live.poll(NOW, &end_cursor(&closed)).unwrap()),
        ["fourth"]
    );
}

/// Reads captured lines only; a gap record reaching it is a failure.
struct LinesOnly;

impl crate::StatelessParser for LinesOnly {
    type Record<'a> = Captured;
    type Payload = Gap;

    fn parse(
        &self,
        _record: &Captured,
        _: &crate::RecordContext<'_>,
    ) -> Result<Vec<Gap>, crate::RecordError> {
        Ok(vec![])
    }
}

fn drained(material: &crate::drivers::NewMaterial) -> Vec<sinex_model::RecordOutcome> {
    let output = crate::drain::drain(
        &crate::Stateless(LinesOnly),
        crate::DrainInput {
            source: "example.stream",
            class: sinex_model::Class::Guarded,
            material: material.id,
            bytes: crate::drain::RecordBytes::Slice(crate::test_support::body(material)),
            records: &material.records,
            carry: Value::Null,
            reading_order: &*material.reading_order,
            limits: crate::Limits::default(),
            manifest: &material.manifest,
        },
    )
    .unwrap();
    output.into_iter().flat_map(|o| o.outcomes).collect()
}

/// A mark left by an earlier capture process survives the restart: the next
/// line appended is preceded by a gap from the first mark to when capture
/// began, and the drain
/// reads that record as the source's `capture.gap` before the parser sees
/// any record.
#[devkit::test]
fn an_outage_is_a_gap_of_the_spool_source_across_a_restart() {
    let spool = dir();
    let since = Timestamp::from_unix_secs(100).unwrap();
    mark_unable(&spool, since, Outage::Disconnected, "no socket").unwrap();
    mark_unable(
        &spool,
        Timestamp::from_unix_secs(150).unwrap(),
        Outage::CaptureFailed,
        "refused",
    )
    .unwrap();
    // A new process: only the file in the spool remembers the mark.
    unable_streams().lock().unwrap().remove(&spool);
    let mut writer = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    assert_eq!(unable()[0].1.since, since);
    let received_at = Timestamp::from_unix_secs(200).unwrap();
    writer.append(received_at, b"one").unwrap();
    writer.append(received_at, b"two").unwrap();
    writer.sync().unwrap();
    assert!(unable().iter().all(|(path, _)| path != &spool));
    assert!(!spool.join(UNABLE_FILE).exists());

    let mut reader = stream(&spool);
    let acquired = reader.poll(NOW, &Value::Null).unwrap();
    let next = reader.poll(NOW, &end_cursor(&acquired)).unwrap();
    assert_eq!(lines_of(&next), ["one", "two"]);
    let mut outcomes = drained(acquired.material.as_ref().unwrap());
    outcomes.extend(drained(next.material.as_ref().unwrap()));
    assert_eq!(outcomes.len(), 3);
    let sinex_model::RecordOutcome::Events { events, .. } = &outcomes[0] else {
        panic!("{:?}", outcomes[0]);
    };
    let gap = events[0].payload_as::<Gap>().unwrap();
    assert_eq!(gap.stream, "example.stream");
    assert_eq!(gap.start, Some(since));
    // The gap ends when this capture began, not at its first line.
    assert!(gap.end.unwrap() >= since && gap.end.unwrap() <= Timestamp::now());
    // The first outage names the gap; the latest detail is for health.
    assert_eq!(gap.reason, "disconnected");
    for outcome in &outcomes[1..] {
        assert!(
            matches!(outcome, sinex_model::RecordOutcome::Events { events, .. } if events.is_empty()),
            "{outcome:?}"
        );
    }
}

/// A captured line whose text looks like a gap record stays a line.
#[devkit::test]
fn a_line_quoting_a_gap_record_is_not_a_gap() {
    let raw = wrapped_record(
        Timestamp::from_unix_secs(1).unwrap(),
        br#"{"gap":{"start":null,"end":null,"reason":"x"}}"#,
    );
    assert!(spooled_gap(&raw, "example.stream").is_none());
}

/// A mark cut short by a crash is no mark: the spool still opens, and a
/// stream no longer captured loses its mark on disk as well.
#[devkit::test]
fn an_unreadable_mark_is_absent_and_clearing_removes_it_from_disk() {
    let spool = dir();
    std::fs::create_dir_all(&spool).unwrap();
    std::fs::write(spool.join(UNABLE_FILE), b"").unwrap();
    let mut writer = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    writer
        .append(Timestamp::from_unix_secs(1).unwrap(), b"one")
        .unwrap();
    writer.sync().unwrap();
    let acquired = stream(&spool).poll(NOW, &Value::Null).unwrap();
    assert_eq!(lines_of(&acquired), ["one"]);

    let other = dir();
    mark_unable(
        &other,
        Timestamp::from_unix_secs(5).unwrap(),
        Outage::CaptureFailed,
        "x",
    )
    .unwrap();
    unable_streams().lock().unwrap().remove(&other);
    assert_eq!(
        clear_unable(&other).unwrap().map(|unable| unable.since),
        Some(Timestamp::from_unix_secs(5).unwrap())
    );
    assert!(!other.join(UNABLE_FILE).exists());
}

/// Every gap the spool holds, as start, end and reason, in order.
fn spooled_gaps(spool: &Path) -> Vec<(Timestamp, Timestamp, String)> {
    let mut gaps = Vec::new();
    for index in segments(spool).unwrap() {
        let path = segment_path(spool, index);
        if !path.exists() {
            continue;
        }
        let bytes = std::fs::read(path).unwrap();
        for line in bytes.split(|b| *b == b'\n') {
            if let Some(gap) = spooled_gap(line, "example.stream") {
                let gap = gap.unwrap();
                gaps.push((gap.start.unwrap(), gap.end.unwrap(), gap.reason));
            }
        }
    }
    gaps
}

/// A process that ends takes its memory of marks with it.
fn new_process(spool: &Path) {
    unable_streams().lock().unwrap().remove(spool);
}

#[devkit::test]
fn a_stop_is_a_gap_as_soon_as_capture_watches_again() {
    let spool = dir();
    let mut writer = SpoolWriter::open_unwatched(NOW, &spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    assert_eq!(
        spooled_gaps(&spool),
        [],
        "nothing is known before a first start"
    );
    let stopped = Timestamp::now();
    drop(writer);
    mark_stopped(&spool, stopped).unwrap();
    new_process(&spool);

    let mut writer = SpoolWriter::open_unwatched(NOW, &spool, Rotation::default()).unwrap();
    writer.append(Timestamp::now(), b"not proof").unwrap();
    assert_eq!(spooled_gaps(&spool), [], "a line alone does not prove it");
    let before = Timestamp::now();
    writer.watching().unwrap();
    let after = Timestamp::now();
    let gaps = spooled_gaps(&spool);
    assert_eq!(gaps.len(), 1);
    let (start, end, reason) = &gaps[0];
    assert_eq!((*start, reason.as_str()), (stopped, "not_running"));
    assert!(before <= *end && *end <= after);
    writer.watching().unwrap();
    assert_eq!(spooled_gaps(&spool).len(), 1, "closed once");
}

/// Two names for the same locked spool give the writers independent health
/// entries, as two processes would have. Only the durable mark is shared.
#[devkit::test]
fn an_outage_closed_by_another_writer_is_never_reopened() {
    for catches_up in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let spool = root.path().join("spool");
        let other = root.path().join("other");
        let since = Timestamp::from_unix_secs(10).unwrap();
        mark_unable(&spool, since, Outage::Disconnected, "offline").unwrap();
        std::os::unix::fs::symlink(&spool, &other).unwrap();
        if catches_up {
            let mut writer = SpoolWriter::open(NOW, &other, Rotation::default()).unwrap();
            writer.append(Timestamp::now(), b"first").unwrap();
            writer.sync().unwrap();
        } else {
            let mut writer = SpoolWriter::open_unwatched(NOW, &other, Rotation::default()).unwrap();
            writer.watching().unwrap();
        }
        let stopped = stored_unable(&spool).unwrap();
        if catches_up {
            assert_eq!(stopped, None);
            let mut writer = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
            writer.append(Timestamp::now(), b"second").unwrap();
            writer.sync().unwrap();
        } else {
            let mut writer = SpoolWriter::open_unwatched(NOW, &spool, Rotation::default()).unwrap();
            writer.watching().unwrap();
        }
        let gaps = spooled_gaps(&spool);
        assert_eq!((gaps[0].0, gaps[0].2.as_str()), (since, "disconnected"));
        if let Some(stopped) = stopped {
            assert_eq!(gaps.len(), 2);
            assert_eq!(
                (gaps[1].0, gaps[1].2.as_str()),
                (stopped.since, "not_running")
            );
        } else {
            assert_eq!(gaps.len(), 1);
        }
        assert!(unable().iter().all(|(path, _)| path != &spool));
    }
}

/// A killed process leaves the mark as its capture last renewed it.
#[devkit::test]
fn a_kill_is_a_gap_from_the_last_time_the_mark_was_renewed() {
    let spool = dir();
    let mut writer = SpoolWriter::open_unwatched(NOW, &spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let mut running = stored_unable(&spool).unwrap().unwrap();
    drop(writer);
    let renewed = Timestamp::from_unix_secs(4_000_000_000).unwrap();
    running.since = renewed;
    std::fs::write(spool.join(UNABLE_FILE), mark_bytes(&running)).unwrap();
    // A stop before the new capture watched says nothing about the kill.
    mark_stopped(&spool, Timestamp::now()).unwrap();
    new_process(&spool);
    // Neither does a failed start in between, which rewrites the mark.
    mark_unable(&spool, Timestamp::now(), Outage::CaptureFailed, "refused").unwrap();
    new_process(&spool);
    let mut writer = SpoolWriter::open_unwatched(NOW, &spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let gaps = spooled_gaps(&spool);
    assert_eq!(gaps.len(), 1);
    assert_eq!((gaps[0].0, gaps[0].2.as_str()), (renewed, "interrupted"));
}

/// A backup keeps the bytes of a spool and not its files' times or inodes.
#[devkit::test]
fn a_restored_mark_still_says_when_capture_last_watched() {
    let (spool, restored) = (dir(), dir());
    std::fs::create_dir_all(&spool).unwrap();
    std::fs::create_dir_all(&restored).unwrap();
    let began = Timestamp::now();
    let watch = Watch::renewed_every(NOW, Duration::from_millis(2), &spool, began).unwrap();
    while stored_unable(&spool).unwrap().unwrap().since == began {
        std::thread::yield_now();
    }
    std::fs::copy(spool.join(UNABLE_FILE), restored.join(UNABLE_FILE)).unwrap();
    drop(watch);
    let ended = Timestamp::now();
    File::options()
        .write(true)
        .open(restored.join(UNABLE_FILE))
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(4_000_000_000))
        .unwrap();
    let mark = stored_unable(&restored).unwrap().unwrap();
    assert_eq!(mark.outage, Outage::Interrupted);
    assert!(began < mark.since && mark.since <= ended);
}

/// A spool holding `lines` in its first segment.
fn spool_of(lines: &[&str]) -> PathBuf {
    let spool = dir();
    std::fs::create_dir_all(&spool).unwrap();
    add(&spool, lines);
    spool
}

fn add(spool: &Path, lines: &[&str]) {
    let mut segment = OpenOptions::new()
        .create(true)
        .append(true)
        .open(segment_path(spool, 0))
        .unwrap();
    for line in lines {
        segment
            .write_all(&wrapped_record(
                Timestamp::from_unix_secs(1).unwrap(),
                line.as_bytes(),
            ))
            .unwrap();
    }
}

/// The gap that the material of one look records for the file before it.
fn left(acquired: &Acquired) -> Option<Gap> {
    let material = acquired.material.as_ref().unwrap();
    super::super::append_file::left_gap(&material.manifest, "example.stream")
        .map(|gap| gap.unwrap().1)
}

/// A backup restores a segment's bytes in a new file, which may have grown
/// since the last look and may grow before the next. These lines have no key,
/// so reading one again would store it twice.
#[devkit::test]
fn a_restored_spool_is_read_on_from_the_cursor_without_a_gap() {
    for (in_backup, after_restore) in [
        (&[][..], &[][..]),
        (&["pending"][..], &[][..]),
        (&[][..], &["grown"][..]),
        (&["pending"][..], &["grown"][..]),
    ] {
        let spool = spool_of(&["read before"]);
        let first = stream(&spool).poll(NOW, &Value::Null).unwrap();
        add(&spool, in_backup);
        let restored = dir();
        std::fs::create_dir_all(&restored).unwrap();
        std::fs::copy(segment_path(&spool, 0), segment_path(&restored, 0)).unwrap();
        add(&restored, after_restore);

        let mut live = stream(&restored);
        let next = live.poll(NOW, &end_cursor(&first)).unwrap();
        let unread = [in_backup, after_restore].concat();
        let cursor = if unread.is_empty() {
            assert!(next.material.is_none());
            next.cursor_without_material.clone()
        } else {
            assert_eq!(lines_of(&next), unread);
            assert_eq!(left(&next), None);
            assert_eq!(
                next.material.as_ref().unwrap().previous_part,
                Some(first.material.as_ref().unwrap().id)
            );
            end_cursor(&next)
        };
        add(&restored, &["later"]);
        let later = live.poll(NOW, &cursor).unwrap();
        assert_eq!(lines_of(&later), ["later"]);
        assert_eq!(left(&later), None);
    }
}

/// Hashing a whole segment at every look would cost more the longer it grows.
/// Changed bytes before the cursor show which look reads them.
#[devkit::test]
fn a_grown_segment_is_checked_from_its_start_only_by_a_new_reader() {
    let spool = spool_of(&["first"]);
    let mut live = stream(&spool);
    let first = live.poll(NOW, &Value::Null).unwrap();
    let segment = File::options()
        .write(true)
        .open(segment_path(&spool, 0))
        .unwrap();
    segment.write_all_at(b" ", 0).unwrap();
    let mut cursor = end_cursor(&first);
    for line in ["second", "third"] {
        add(&spool, &[line]);
        let next = live.poll(NOW, &cursor).unwrap();
        assert_eq!(lines_of(&next), [line]);
        cursor = end_cursor(&next);
    }
    segment.write_all_at(b"{", 0).unwrap();
    add(&spool, &["fourth"]);
    let next = stream(&spool).poll(NOW, &cursor).unwrap();
    assert_eq!(lines_of(&next), ["fourth"], "the original bytes match");

    segment.write_all_at(b" ", 0).unwrap();
    let again = stream(&spool).poll(NOW, &cursor).unwrap();
    let material = again.material.as_ref().unwrap();
    assert_eq!(material.records.len(), 4, "other bytes are read again");
}

/// A failed admission polls again from the cursor before it.
#[devkit::test]
fn a_look_from_an_earlier_cursor_reads_the_same_lines_again() {
    let spool = spool_of(&["first"]);
    let mut live = stream(&spool);
    let cursor = end_cursor(&live.poll(NOW, &Value::Null).unwrap());
    add(&spool, &["second"]);
    for _ in 0..2 {
        let next = live.poll(NOW, &cursor).unwrap();
        assert_eq!(lines_of(&next), ["second"]);
        assert_eq!(left(&next), None);
    }
}

/// A new file that does not hold the bytes read before may lack records that
/// were never read.
#[devkit::test]
fn a_spool_segment_with_other_or_fewer_bytes_leaves_a_gap() {
    for lines in [&["first", "other", "third"][..], &["first"][..]] {
        let first = stream(&spool_of(&["first", "second"]))
            .poll(NOW, &Value::Null)
            .unwrap();
        let next = stream(&spool_of(lines))
            .poll(NOW, &end_cursor(&first))
            .unwrap();
        assert_eq!(lines_of(&next), lines);
        let gap = left(&next).unwrap();
        assert_eq!(gap.start, first.observation.observed_at);
        assert_eq!(gap.end, next.observation.observed_at);
        assert_eq!(gap.reason, "replaced");
    }
}

/// Capture had stopped or died long before the backup was made.
#[devkit::test]
fn a_mark_older_than_the_backup_starts_the_gap_at_its_own_time() {
    for outage in [Outage::NotRunning, Outage::Interrupted] {
        let (spool, restored) = (dir(), dir());
        let since = Timestamp::from_unix_secs(1_000_000_000).unwrap();
        store_unable(
            &spool,
            &Unable {
                since,
                outage,
                reason: "synthetic".into(),
            },
        )
        .unwrap();
        std::fs::create_dir_all(&restored).unwrap();
        std::fs::copy(spool.join(UNABLE_FILE), restored.join(UNABLE_FILE)).unwrap();
        let before = Timestamp::now();
        let mut writer = SpoolWriter::open_unwatched(NOW, &restored, Rotation::default()).unwrap();
        writer.watching().unwrap();
        let gaps = spooled_gaps(&restored);
        assert_eq!(gaps.len(), 1);
        assert_eq!((gaps[0].0, gaps[0].2.as_str()), (since, outage.as_str()));
        assert!(before <= gaps[0].1);
    }
}

/// The end of a capture is known first and its cause just after.
#[devkit::test]
fn a_known_cause_replaces_the_bare_end_of_capture() {
    let spool = dir();
    let mut writer = SpoolWriter::open_unwatched(NOW, &spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let before = Timestamp::now();
    drop(writer);
    let ended = Timestamp::now();
    mark_unable(&spool, Timestamp::now(), Outage::Disconnected, "closed").unwrap();
    mark_stopped(&spool, Timestamp::now()).unwrap();
    let mut writer = SpoolWriter::open_unwatched(NOW, &spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let gaps = spooled_gaps(&spool);
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].2, "disconnected");
    assert!(before <= gaps[0].0 && gaps[0].0 <= ended);
}

#[devkit::test]
fn sync_does_not_wait_for_another_record() {
    use std::os::unix::net::UnixStream;
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
    let (mut send, receive) = UnixStream::pair().unwrap();
    receive
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    send.write_all(b"quiet\npartial").unwrap();
    let count = capture_records(
        std::io::BufReader::new(receive),
        &mut writer,
        Duration::from_millis(10),
        |input, line| Ok(input.read_until(b'\n', line)? > 0),
        |last| {
            if last == b"quiet\n" {
                send.write_all(b" rest\n")?;
                send.shutdown(std::net::Shutdown::Write)?;
            } else {
                assert_eq!(last, b"partial rest\n");
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!((count, writer.syncs()), (2, 2));
}

#[devkit::test]
fn sync_failure_ends_an_idle_capture_without_consuming_the_next_record() {
    use std::io::Read;
    use std::os::unix::net::UnixStream;
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
    let (mut send, mut receive) = UnixStream::pair().unwrap();
    receive
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    send.write_all(b"first\n").unwrap();
    let error = capture_records(
        std::io::BufReader::new(&receive),
        &mut writer,
        Duration::from_millis(10),
        |input, line| Ok(input.read_until(b'\n', line)? > 0),
        |last| {
            assert_eq!(last, b"first\n");
            send.write_all(b"second\n")?;
            Err(std::io::Error::other("cannot save cursor"))
        },
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "cannot save cursor");
    let mut remaining = [0; 7];
    receive.read_exact(&mut remaining).unwrap();
    assert_eq!(&remaining, b"second\n");
}

#[devkit::test]
fn rotation_prefix_includes_intervening_gaps_but_never_skips_a_missing_segment() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    let mut writer = SpoolWriter::open(NOW, spool, Default::default()).unwrap();
    writer.append(Timestamp::now(), b"first").unwrap();
    writer.sync().unwrap();
    let mut live = stream(spool);
    let cursor = end_cursor(&live.poll(NOW, &Value::Null).unwrap());
    drop(writer);
    // Model a first walk seeing the last rotation, not the intervening gap.
    let gap = segment_path(spool, 1);
    std::fs::write(&gap, wrapped_record(Timestamp::now(), b"middle")).unwrap();
    let mut next = SpoolWriter::open(NOW, spool, Default::default()).unwrap();
    next.append(Timestamp::now(), b"last").unwrap();
    next.sync().unwrap();
    let last = next.segment();
    drop(next);
    let _later = SpoolWriter::open(NOW, spool, Default::default()).unwrap();
    assert_eq!(
        list_through(spool, &InputAccess::Local, last)
            .unwrap()
            .into_keys()
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
    std::fs::remove_file(&gap).unwrap();
    assert!(live.poll(NOW, &cursor).is_err());
    let first = live.poll(NOW, &Value::Null).unwrap();
    assert_eq!(lines_of(&first), ["first"]);
    assert!(live.poll(NOW, &end_cursor(&first)).is_err());
    assert_eq!(live.committed(&cursor).unwrap(), 0);
    std::fs::write(&gap, wrapped_record(Timestamp::now(), b"middle")).unwrap();
    assert_eq!(lines_of(&live.poll(NOW, &cursor).unwrap()), ["middle"]);
}

#[devkit::test]
fn wrapped_cursor_crosses_a_torn_suffix_into_native_capture() {
    let spool = spool_of(&["read", "unread"]);
    let mut reader = stream(&spool);
    let first = reader.poll(NOW, &Value::Null).unwrap();
    let material = first.material.as_ref().unwrap();
    let saved = (material.cursor_at)(material.records[0].1).unwrap();
    let path = segment_path(&spool, 0);
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{\"line\":")
        .unwrap();
    let mut writer = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    let native = br#"{"gap":{"reason":"data"}}"#;
    writer
        .append(Timestamp::from_unix_secs(3).unwrap(), native)
        .unwrap();
    writer.sync().unwrap();
    let mut reader = stream(&spool);
    let old = reader.poll(NOW, &saved).unwrap();
    let old_material = old.material.as_ref().unwrap();
    let outcomes = drained(old_material);
    assert_eq!(outcomes.len(), 2);
    assert!(matches!(
        outcomes[0],
        sinex_model::RecordOutcome::Events { .. }
    ));
    let sinex_model::RecordOutcome::Failure { location, .. } = &outcomes[1] else {
        panic!("no failure")
    };
    assert_eq!(location.material, old_material.id);
    assert_eq!(
        &crate::test_support::body(old_material)[location.record_offset as usize..],
        b"{\"line\":"
    );
    let end = end_cursor(&old);
    assert_eq!(
        end["inner"]["offset"],
        std::fs::metadata(&path).unwrap().len()
    );
    assert_eq!(reader.committed(&end).unwrap(), 0);
    let next = reader.poll(NOW, &end).unwrap();
    let part = next.material.as_ref().unwrap();
    assert_eq!(part.previous_part, Some(old_material.id));
    assert_eq!(crate::test_support::body(part), native);
    assert_eq!(part.manifest.detail("received_ns")[0], 3_000_000_000_i64);
    assert!(
        matches!(&drained(part)[..], [sinex_model::RecordOutcome::Events { events, .. }] if events.is_empty())
    );
    assert_eq!(reader.committed(&end_cursor(&next)).unwrap(), 1);
    assert!(!path.exists());
}

#[devkit::test]
fn unavailable_local_segment_holds_the_cursor_and_source() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    let mut writer = SpoolWriter::open(
        NOW,
        spool,
        Rotation {
            max_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap();
    for line in [b"first".as_slice(), b"second", b"third"] {
        writer.append(Timestamp::now(), line).unwrap();
    }
    writer.sync().unwrap();
    let mut live = stream(spool);
    let first = end_cursor(&live.poll(NOW, &Value::Null).unwrap());
    let path = spool.join("000000000001.stream");
    let held = spool.join("holding");
    std::fs::rename(&path, &held).unwrap();
    std::os::unix::fs::symlink("missing", &path).unwrap();
    let unavailable = live.poll(NOW, &first).unwrap();
    assert!(unavailable.observation.unavailable.is_some());
    assert_eq!(unavailable.cursor_without_material, first);
    assert_eq!(live.committed(&first).unwrap(), 0);
    assert!(held.exists());
    std::fs::rename(&held, &path).unwrap();
    let second = live.poll(NOW, &first).unwrap();
    assert_eq!(lines_of(&second), ["second"]);
    let third = live.poll(NOW, &end_cursor(&second)).unwrap();
    assert_eq!(lines_of(&third), ["third"]);
    assert_eq!(live.committed(&end_cursor(&third)).unwrap(), 2);
    assert!(!path.exists());
}

#[devkit::test]
fn frame_bytes_are_distinct_from_citable_source_bytes_and_restart_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("000000000000.stream");
    let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
    let first = b"a\0\xff\n";
    let second = b"next\n";
    for (ns, line) in [(25_i64, first.as_slice()), (-6, second.as_slice())] {
        writer
            .append(Timestamp::from_unix_ns(ns as i128).unwrap(), line)
            .unwrap();
    }
    writer.sync().unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let mut expected = Vec::new();
    for (ns, line) in [(25_i64, first.as_slice()), (-6, second.as_slice())] {
        let mut signed = (line.len() as u64).to_le_bytes().to_vec();
        signed.extend_from_slice(&ns.to_le_bytes());
        expected.extend_from_slice(&signed);
        signed.extend_from_slice(line);
        expected.extend_from_slice(blake3::hash(&signed).as_bytes());
        expected.extend_from_slice(&(!(line.len() as u64)).to_le_bytes());
        expected.extend_from_slice(line);
    }
    assert_eq!(bytes, expected);
    let look = stream(dir.path()).poll(NOW, &Value::Null).unwrap();
    let material = look.material.as_ref().unwrap();
    assert_eq!(crate::test_support::body(material), b"a\0\xff\nnext\n");
    assert_eq!(material.manifest.detail("received_ns"), &json!([25, -6]));
    let saved = (material.cursor_at)(first.len()).unwrap();
    assert_eq!(saved["inner"]["through"], first.len());
    assert_eq!(saved["inner"]["offset"], first.len() + 56);
    let next = stream(dir.path()).poll(NOW, &saved).unwrap();
    assert_eq!(lines_of(&next), ["next\n"]);
    assert_eq!(end_cursor(&next)["inner"]["offset"], bytes.len());
    assert_eq!(backup_prefix(&path).unwrap(), bytes.len() as u64);
}

#[devkit::test]
fn every_native_tear_keeps_exactly_the_committed_prefix_and_failed_bytes() {
    // Construct the wire image independently of the writer and framer.
    let payload = b"data\0\xff\n";
    let mut signed = (payload.len() as u64).to_le_bytes().to_vec();
    signed.extend_from_slice(&25_i64.to_le_bytes());
    signed.extend_from_slice(payload);
    let frame = [
        &signed[..16],
        blake3::hash(&signed).as_bytes(),
        &(!(payload.len() as u64)).to_le_bytes(),
        payload,
    ]
    .concat();
    for cut in 0..=frame.len() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000000000000.stream");
        let bytes = [frame.as_slice(), &frame[..cut]].concat();
        std::fs::write(&path, &bytes).unwrap();
        let committed = if cut == frame.len() {
            bytes.len()
        } else {
            frame.len()
        };
        assert_eq!(backup_prefix(&path).unwrap(), committed as u64, "cut {cut}");
        let open = stream(dir.path()).poll(NOW, &Value::Null).unwrap();
        let cursor = end_cursor(&open);
        assert_eq!(cursor["inner"]["offset"], committed, "cut {cut}");
        assert_eq!(
            crate::test_support::body(open.material.as_ref().unwrap()),
            payload.repeat(committed / frame.len())
        );
        // Rotation closes the prefix without repairing or padding it.
        std::fs::write(segment_path(dir.path(), 1), b"").unwrap();
        let closed = stream(dir.path()).poll(NOW, &cursor).unwrap();
        if committed == bytes.len() {
            assert!(closed.material.is_none());
            continue;
        }
        let material = closed.material.as_ref().unwrap();
        assert_eq!(crate::test_support::body(material), &frame[..cut]);
        assert_eq!(material.manifest.detail("received_ns"), &json!([null]));
        assert!(matches!(
            drained(material).as_slice(),
            [sinex_model::RecordOutcome::Failure { .. }]
        ));
        let done = end_cursor(&closed);
        assert_eq!(done["inner"]["offset"], bytes.len());
        assert!(
            stream(dir.path())
                .poll(NOW, &done)
                .unwrap()
                .material
                .is_none()
        );
    }
}

#[devkit::test]
fn a_damaged_length_cannot_promote_an_embedded_spool_to_capture() {
    let frame = |bytes: &[u8]| {
        [
            records::header(Timestamp::now(), bytes).unwrap().as_slice(),
            bytes,
        ]
        .concat()
    };
    let first = frame(b"nested one");
    let payload = [first.as_slice(), &frame(b"nested two")].concat();
    for length in [0, first.len() as u64] {
        let mut bytes = frame(&payload);
        // Both wrong offsets point at the beginning of a fully valid suffix.
        bytes[..8].copy_from_slice(&length.to_le_bytes());
        assert_eq!(
            records::closed_frames(&bytes),
            (vec![(0, bytes.len())], bytes.len())
        );
        assert_eq!(material_bytes(&bytes[..]).unwrap(), bytes);
    }
}

#[devkit::test]
fn closed_damage_resumes_only_at_a_verified_suffix() {
    for (changed, tear_last) in [
        (0, false),
        (8, false),
        (16, false),
        (48, false),
        (56, false),
        (56, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000000000000.stream");
        let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
        let mut boundary = 0;
        for line in [b"first".as_slice(), b"broken", b"untrusted"] {
            writer.append(Timestamp::now(), line).unwrap();
            if boundary == 0 {
                boundary = path.metadata().unwrap().len() as usize;
            }
        }
        writer.sync().unwrap();
        drop(writer);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[boundary + changed] ^= 0x80;
        if tear_last {
            bytes.truncate(bytes.len() - 1);
        }
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(
            backup_prefix(&path).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        assert_eq!(segment_records(dir.path(), 0).unwrap().count(), 1);
        let open = stream(dir.path()).poll(NOW, &Value::Null).unwrap();
        assert_eq!(lines_of(&open), ["first"]);
        let cursor = end_cursor(&open);
        assert!(
            stream(dir.path())
                .poll(NOW, &cursor)
                .unwrap()
                .material
                .is_none()
        );
        let _drain = close_for_drain(dir.path()).unwrap();
        let stop = if matches!(changed, 0 | 48) || tear_last {
            bytes.len()
        } else {
            boundary + 56 + b"broken".len()
        };
        let closed = stream(dir.path()).poll(NOW, &cursor).unwrap();
        let material = closed.material.as_ref().unwrap();
        assert_eq!(crate::test_support::body(material), &bytes[boundary..stop]);
        assert!(matches!(
            drained(material).as_slice(),
            [sinex_model::RecordOutcome::Failure { .. }]
        ));
        let expected = [b"first".as_slice(), &bytes[boundary..stop]].concat();
        assert_eq!(material_bytes(&bytes[..stop]).unwrap(), expected);
        let all = stream(dir.path()).poll(NOW, &Value::Null).unwrap();
        assert_eq!(
            crate::test_support::body(all.material.as_ref().unwrap()),
            expected
        );
        assert_eq!(end_cursor(&all)["inner"]["offset"], stop);
        let resume = end_cursor(&closed);
        assert_eq!(resume["inner"]["offset"], stop);
        let next = stream(dir.path()).poll(NOW, &resume).unwrap();
        if stop == bytes.len() {
            assert!(next.material.is_none());
        } else {
            assert_eq!(lines_of(&next), ["untrusted"]);
            assert_eq!(material_bytes(&bytes[stop..]).unwrap(), b"untrusted");
            assert_eq!(end_cursor(&next)["inner"]["offset"], bytes.len());
            assert!(
                stream(dir.path())
                    .poll(NOW, &end_cursor(&next))
                    .unwrap()
                    .material
                    .is_none()
            );
        }
    }
}

#[devkit::test]
fn a_short_spool_skips_only_the_original_inode_even_before_rotation() {
    for replaced in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000000000000.stream");
        let mut writer = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
        writer.append(Timestamp::now(), b"admitted").unwrap();
        let boundary = path.metadata().unwrap().len();
        writer.append(Timestamp::now(), b"lost tail").unwrap();
        let saved = end_cursor(&stream(dir.path()).poll(NOW, &Value::Null).unwrap());
        drop(writer);
        if replaced {
            std::fs::rename(&path, dir.path().join("original")).unwrap();
            let mut other = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
            other.append(Timestamp::now(), b"restored").unwrap();
            other.sync().unwrap();
        } else {
            File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(boundary)
                .unwrap();
        }
        let before = stream(dir.path()).poll(NOW, &saved).unwrap();
        if replaced {
            assert_eq!(lines_of(&before), ["restored"]);
        } else {
            assert!(before.material.is_none());
            assert_eq!(before.cursor_without_material, saved);
        }
        let mut next = SpoolWriter::open(NOW, dir.path(), Rotation::default()).unwrap();
        next.append(Timestamp::now(), b"next").unwrap();
        next.sync().unwrap();
        let acquired = stream(dir.path()).poll(NOW, &saved).unwrap();
        if replaced {
            assert_eq!(lines_of(&acquired), ["restored"]);
            assert_eq!(left(&acquired).unwrap().reason, "replaced");
        } else {
            assert_eq!(lines_of(&acquired), ["next"]);
            assert_eq!(left(&acquired), None);
        }
    }
}

#[devkit::test]
fn capture_and_drain_exclude_each_other_without_closing_a_live_segment() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    let open = || SpoolWriter::open(NOW, spool, Rotation::default());
    let busy = || {
        assert!(matches!(open(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock));
        assert_eq!(
            close_for_drain(spool).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    };
    let mut writer = open().unwrap();
    writer.append(Timestamp::now(), b"first").unwrap();
    busy();
    assert_eq!(segments(spool).unwrap(), [0]);
    writer.append(Timestamp::now(), b"second").unwrap();
    writer.sync().unwrap();
    drop(writer);

    let drain = close_for_drain(spool).unwrap();
    let mut reader = stream(spool);
    let read = reader.poll(NOW, &Value::Null).unwrap();
    assert_eq!(lines_of(&read), ["first", "second"]);
    let cursor = reader
        .poll(NOW, &end_cursor(&read))
        .unwrap()
        .cursor_without_material;
    reader.committed(&cursor).unwrap();
    busy();
    verify_drained(spool, &cursor).unwrap();
    drop(drain);
    assert_eq!(open().unwrap().segment(), 2);
}

#[devkit::test]
fn a_repeated_drain_seals_once_and_resumes_native_writes() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    let drain = close_for_drain(spool).unwrap();
    verify_drained(spool, &Value::Null).unwrap();
    drop(drain);
    assert!(segments(spool).unwrap().is_empty());
    let mut writer = SpoolWriter::open(
        NOW,
        spool,
        Rotation {
            max_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap();
    for line in [b"one".as_slice(), b"two"] {
        writer.append(Timestamp::now(), line).unwrap();
    }
    writer.sync().unwrap();
    drop(writer);
    drop(close_for_drain(spool).unwrap());
    let drain = close_for_drain(spool).unwrap();
    assert_eq!(segments(spool).unwrap(), [0, 1, 2]);
    assert!(verify_drained(spool, &Value::Null).is_err());
    let mut reader = stream(spool);
    let mut cursor = Value::Null;
    for line in ["one", "two"] {
        let read = reader.poll(NOW, &cursor).unwrap();
        assert_eq!(lines_of(&read), [line]);
        cursor = end_cursor(&read);
        reader.committed(&cursor).unwrap();
        assert!(verify_drained(spool, &cursor).is_err());
    }
    let empty = reader.poll(NOW, &cursor).unwrap();
    assert!(empty.material.is_none());
    cursor = empty.cursor_without_material;
    assert_eq!(cursor["segment"], 2);
    assert!(verify_drained(spool, &cursor).is_err());
    reader.committed(&cursor).unwrap();
    verify_drained(spool, &cursor).unwrap();
    for field in ["through", "size", "part_index"] {
        let mut malformed = cursor.clone();
        malformed["inner"][field] = json!(1);
        assert!(verify_drained(spool, &malformed).is_err());
    }
    let mut broken = cursor.clone();
    broken["last_material"] = Value::Null;
    assert!(verify_drained(spool, &broken).is_err());
    verify_drained(spool, &cursor).unwrap();
    drop(drain);
    assert_eq!(segments(spool).unwrap(), [2]);
    assert!(stream_path(spool, 2).is_file());
    let mut writer = SpoolWriter::open(NOW, spool, Rotation::default()).unwrap();
    assert_eq!(writer.segment(), 3);
    writer.append(Timestamp::now(), b"new").unwrap();
    writer.sync().unwrap();
    assert_eq!(
        lines_of(&stream(spool).poll(NOW, &cursor).unwrap()),
        ["new"]
    );
}
