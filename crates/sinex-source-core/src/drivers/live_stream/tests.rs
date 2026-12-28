use super::*;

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
            let record: Map<String, Value> =
                serde_json::from_slice(&crate::test_support::body(m)[*s..*e]).unwrap();
            String::from_utf8(received(&record).unwrap().1).unwrap()
        })
        .collect()
}

fn end_cursor(a: &Acquired) -> Value {
    let m = a.material.as_ref().unwrap();
    (m.cursor_at)(crate::test_support::body(m).len()).unwrap()
}

#[devkit::test]
fn captured_lines_are_acquired_once_in_order() {
    let spool = dir();
    let mut writer = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    let n = capture_lines(&b"a>>1\nb>>2\nc>>3"[..], &mut writer, Duration::ZERO).unwrap();
    assert_eq!(n, 3);
    let mut live = stream(&spool);
    let first = live.poll(&Value::Null).unwrap();
    assert_eq!(lines_of(&first), vec!["a>>1", "b>>2", "c>>3"]);
    let cursor = end_cursor(&first);
    let again = live.poll(&cursor).unwrap();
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
    std::fs::write(&outside, frame(Timestamp::now(), b"outside")).unwrap();
    std::os::unix::fs::symlink(&outside, &first).unwrap();
    std::fs::write(segment_path(&spool, 1), frame(Timestamp::now(), b"second")).unwrap();

    let mut reader = stream(&spool);
    reader
        .stage_from(InputAccess::within(vec![spool.clone()]))
        .unwrap();
    let unavailable = reader.poll(&Value::Null).unwrap();
    assert!(unavailable.material.is_none());
    assert!(unavailable.observation.unavailable.is_some());
    assert_eq!(unavailable.cursor_without_material, Value::Null);

    std::fs::remove_file(&first).unwrap();
    std::fs::write(&first, frame(Timestamp::now(), b"first")).unwrap();
    let acquired = reader.poll(&Value::Null).unwrap();
    assert_eq!(lines_of(&acquired), vec!["first"]);
    let next = reader.poll(&end_cursor(&acquired)).unwrap();
    assert_eq!(lines_of(&next), vec!["second"]);
    let cursor = end_cursor(&next);
    assert_eq!(reader.committed(&cursor).unwrap(), 0);
    assert_eq!(segments(&spool).unwrap(), vec![0, 1]);

    reader.stage_from(InputAccess::within(vec![])).unwrap();
    assert!(reader.poll(&cursor).is_err());
}

#[devkit::test]
fn parts_continue_across_segments() {
    let spool = dir();
    let rotation = Rotation {
        max_bytes: 1,
        max_age: Duration::from_secs(3600),
    };
    let mut writer = SpoolWriter::open(&spool, rotation).unwrap();
    writer.append(Timestamp::now(), b"one").unwrap();
    writer.sync().unwrap();
    let mut live = stream(&spool);
    let first = live.poll(&Value::Null).unwrap();
    let m1 = first.material.as_ref().unwrap();
    assert_eq!((m1.part_index, m1.previous_part), (0, None));
    let cursor = end_cursor(&first);

    writer.append(Timestamp::now(), b"two").unwrap(); // rotates first
    writer.append(Timestamp::now(), b"three").unwrap();
    writer.sync().unwrap();
    assert_eq!(segments(&spool).unwrap().len(), 3);

    let second = live.poll(&cursor).unwrap();
    assert_eq!(lines_of(&second), vec!["two"]);
    let m2 = second.material.as_ref().unwrap();
    assert_eq!(m2.part_index, 1);
    assert_eq!(m2.previous_part, Some(m1.id));
    let cursor = end_cursor(&second);

    let third = live.poll(&cursor).unwrap();
    assert_eq!(lines_of(&third), vec!["three"]);
    let m3 = third.material.as_ref().unwrap();
    assert_eq!((m3.part_index, m3.previous_part), (2, Some(m2.id)));
    let cursor = end_cursor(&third);
    assert!(live.poll(&cursor).unwrap().material.is_none());

    assert_eq!(live.committed(&cursor).unwrap(), 2);
    assert_eq!(segments(&spool).unwrap(), vec![2]);
}

#[devkit::test]
fn bytes_that_are_not_utf8_survive() {
    let record: Map<String, Value> =
        serde_json::from_slice(&frame(Timestamp::now(), &[0xff, b'a'])).unwrap();
    assert_eq!(received(&record).unwrap().1, vec![0xff, b'a']);
}

#[devkit::test]
fn a_restarted_capture_starts_a_new_segment() {
    let spool = dir();
    let mut w = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    w.append(Timestamp::now(), b"x").unwrap();
    drop(w);
    // A partial line left by a crash stays where it is.
    let mut f = OpenOptions::new()
        .append(true)
        .open(segment_path(&spool, 0))
        .unwrap();
    f.write_all(b"{\"partial").unwrap();
    let w = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    assert_eq!(w.segment(), 1);
}

#[devkit::test]
fn empty_spool_is_unchanged_not_an_error() {
    let spool = dir();
    std::fs::create_dir_all(&spool).unwrap();
    let mut live = stream(&spool);
    let a = live.poll(&Value::Null).unwrap();
    assert!(a.material.is_none());
    assert!(a.observation.unavailable.is_none() && !a.observation.changed);
    // Nor is a spool capture has not created yet.
    let missing = stream(&dir()).poll(&Value::Null).unwrap();
    assert!(missing.material.is_none() && missing.observation.unavailable.is_none());
}

#[devkit::test]
fn first_capture_after_an_empty_segment_poll_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open(dir.path(), Rotation::default()).unwrap();
    let mut live = stream(dir.path());
    let first = live.poll(&Value::Null).unwrap();
    assert!(first.material.is_none());
    let saved: Value =
        serde_json::from_slice(&serde_json::to_vec(&first.cursor_without_material).unwrap())
            .unwrap();
    assert!(live.poll(&saved).unwrap().material.is_none());
    writer
        .append(Timestamp::now(), b"first synthetic line")
        .unwrap();
    writer.sync().unwrap();
    let next = live.poll(&saved).unwrap();
    assert_eq!(lines_of(&next), ["first synthetic line"]);
    assert!(live.poll(&end_cursor(&next)).unwrap().material.is_none());
}

#[devkit::test]
fn closed_segments_continue_but_active_or_partial_eof_waits() {
    let spool = dir();
    let mut capture = SpoolWriter::open(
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
        let acquired = live.poll(&cursor).unwrap();
        assert_eq!(lines_of(&acquired), [wanted]);
        assert_eq!(live.has_more(), index < 2);
        cursor = end_cursor(&acquired);
    }
    let empty = live.poll(&cursor).unwrap();
    assert!(empty.material.is_none());
    assert!(!live.has_more());
    let mut tail = OpenOptions::new()
        .append(true)
        .open(segment_path(&spool, capture.segment()))
        .unwrap();
    tail.write_all(b"{\"partial").unwrap();
    let partial = live.poll(&empty.cursor_without_material).unwrap();
    assert!(partial.material.is_none());
    assert!(!live.has_more());
}

/// Reads captured lines only; a gap record reaching it is a failure.
struct LinesOnly;

impl crate::StatelessParser for LinesOnly {
    type Record<'a> = Map<String, Value>;
    type Payload = Gap;

    fn parse(
        &self,
        record: &Map<String, Value>,
        _: &crate::RecordContext<'_>,
    ) -> Result<Vec<Gap>, crate::RecordError> {
        received(record).map_err(crate::RecordError::new)?;
        Ok(vec![])
    }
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
    let mut writer = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    assert_eq!(unable()[0].1.since, since);
    let received_at = Timestamp::from_unix_secs(200).unwrap();
    writer.append(received_at, b"one").unwrap();
    writer.append(received_at, b"two").unwrap();
    writer.sync().unwrap();
    assert!(unable().iter().all(|(path, _)| path != &spool));
    assert!(!spool.join(UNABLE_FILE).exists());

    let acquired = stream(&spool).poll(&Value::Null).unwrap();
    let material = acquired.material.unwrap();
    assert_eq!(material.records.len(), 3);
    let output = crate::drain::drain(
        &crate::Stateless(LinesOnly),
        crate::DrainInput {
            source: "example.stream",
            class: sinex_model::Class::Guarded,
            material: material.id,
            bytes: crate::drain::RecordBytes::Slice(crate::test_support::body(&material)),
            records: &material.records,
            carry: Value::Null,
            reading_order: &*material.reading_order,
            limits: crate::Limits::default(),
            manifest: &material.manifest,
        },
    )
    .unwrap();
    let outcomes: Vec<_> = output.iter().flat_map(|o| o.outcomes.iter()).collect();
    assert_eq!(outcomes.len(), 3);
    let sinex_model::RecordOutcome::Events { events, .. } = outcomes[0] else {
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
    let raw = frame(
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
    let mut writer = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    writer
        .append(Timestamp::from_unix_secs(1).unwrap(), b"one")
        .unwrap();
    writer.sync().unwrap();
    let acquired = stream(&spool).poll(&Value::Null).unwrap();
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
        let bytes = std::fs::read(segment_path(spool, index)).unwrap();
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
    let mut writer = SpoolWriter::open_unwatched(&spool, Rotation::default()).unwrap();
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

    let mut writer = SpoolWriter::open_unwatched(&spool, Rotation::default()).unwrap();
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

/// A killed process leaves the mark as its capture last renewed it.
#[devkit::test]
fn a_kill_is_a_gap_from_the_last_time_the_mark_was_renewed() {
    let spool = dir();
    let mut writer = SpoolWriter::open_unwatched(&spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let running = std::fs::read(spool.join(UNABLE_FILE)).unwrap();
    drop(writer);
    std::fs::write(spool.join(UNABLE_FILE), running).unwrap();
    let renewed = Timestamp::from_unix_secs(4_000_000_000).unwrap();
    File::options()
        .write(true)
        .open(spool.join(UNABLE_FILE))
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(4_000_000_000))
        .unwrap();
    // A stop before the new capture watched says nothing about the kill.
    mark_stopped(&spool, Timestamp::now()).unwrap();
    new_process(&spool);
    // Neither does a failed start in between, which rewrites the mark.
    mark_unable(&spool, Timestamp::now(), Outage::CaptureFailed, "refused").unwrap();
    new_process(&spool);
    let mut writer = SpoolWriter::open_unwatched(&spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let gaps = spooled_gaps(&spool);
    assert_eq!(gaps.len(), 1);
    assert_eq!((gaps[0].0, gaps[0].2.as_str()), (renewed, "interrupted"));
}

/// The end of a capture is known first and its cause just after.
#[devkit::test]
fn a_known_cause_replaces_the_bare_end_of_capture() {
    let spool = dir();
    let mut writer = SpoolWriter::open_unwatched(&spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let before = Timestamp::now();
    drop(writer);
    let ended = Timestamp::now();
    mark_unable(&spool, Timestamp::now(), Outage::Disconnected, "closed").unwrap();
    mark_stopped(&spool, Timestamp::now()).unwrap();
    let mut writer = SpoolWriter::open_unwatched(&spool, Rotation::default()).unwrap();
    writer.watching().unwrap();
    let gaps = spooled_gaps(&spool);
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].2, "disconnected");
    assert!(before <= gaps[0].0 && gaps[0].0 <= ended);
}
