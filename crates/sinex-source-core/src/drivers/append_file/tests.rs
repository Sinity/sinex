use super::*;
use crate::test_support::NOW;

/// Bounds small enough for a test to reach.
pub(crate) const SMALL: TailBounds = TailBounds {
    bytes: 4096,
    records: 40,
};
use std::io::Write;

fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sinex-append-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(name)
}

fn records(a: &Acquired) -> Vec<String> {
    let m = a.material.as_ref().unwrap();
    m.records
        .iter()
        .map(|(s, e)| String::from_utf8(crate::test_support::body(m)[*s..*e].to_vec()).unwrap())
        .collect()
}

#[devkit::test]
fn a_cursor_between_two_batches_reads_on_though_the_file_is_unchanged() {
    let path = temp("h");
    std::fs::write(&path, b"a\nb\nc\n").unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let first = d
        .poll(NOW, &Value::Null, &mut AppendState::default())
        .unwrap();
    let m = first.material.unwrap();
    // The first batch (one record) committed; the process died before the next.
    let between = (m.cursor_at)(2).unwrap();
    let after = (m.cursor_at)(crate::test_support::body(&m).len()).unwrap();
    let again = d.poll(NOW, &between, &mut AppendState::default()).unwrap();
    assert_eq!(records(&again), vec!["b\n", "c\n"]);
    assert!(
        d.poll(NOW, &after, &mut AppendState::default())
            .unwrap()
            .material
            .is_none(),
        "a cursor covering the whole read skips the unchanged file"
    );
}

#[devkit::test]
fn appends_read_only_new_complete_records() {
    let path = temp("h");
    std::fs::write(&path, b"a\nb\npart").unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let mut state = AppendState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    assert_eq!(records(&first), vec!["a\n", "b\n"]);
    let m = first.material.as_ref().unwrap();
    let cursor = (m.cursor_at)(crate::test_support::body(m).len()).unwrap();
    assert_eq!(cursor["offset"], json!(4));

    // Unchanged stat: nothing read.
    let same = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(same.material.is_none() && !same.observation.changed);

    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"ial\nc\n")
        .unwrap();
    let next = d.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(next.revision, RevisionChange::Appended);
    assert_eq!(records(&next), vec!["partial\n", "c\n"]);
    let n = next.material.as_ref().unwrap();
    assert_eq!(n.part_index, 1);
    assert_eq!(n.previous_part, Some(m.id));
    assert_eq!((n.reading_order)(0), sinex_model::ReadingOrder(4));
    assert!(!n.aligned);
}

#[devkit::test]
fn a_rewrite_reads_only_records_the_previous_revision_did_not_hold() {
    let path = temp("h");
    std::fs::write(&path, b"a\nb\nc\n").unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let mut state = AppendState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.unwrap();
    let cursor = (m.cursor_at)(crate::test_support::body(&m).len()).unwrap();

    // zsh expired the duplicate "b" and appended "dd": a rewrite.
    std::fs::write(&path, b"a\nc\ndd\n").unwrap();
    // A restart in between: the state is rebuilt from the stored bytes.
    let mut rebuilt = AppendState::rebuild(
        [(m.id, crate::test_support::body(&m))],
        crate::Framer::incremental(lines),
    );
    assert_eq!(rebuilt, state);
    let again = d.poll(NOW, &cursor, &mut rebuilt).unwrap();
    assert_eq!(again.revision, RevisionChange::Rewritten);
    assert_eq!(records(&again), vec!["dd\n"]);
    let n = again.material.as_ref().unwrap();
    assert!(n.aligned);
    assert_eq!(
        n.part_index,
        m.part_index + 1,
        "parser parts continue across file revisions"
    );
    assert_eq!(n.previous_part, Some(m.id));
    assert_eq!(
        n.removed,
        vec![RecordLocation {
            material: m.id,
            record_offset: 2
        }],
        "the dropped \"b\" is reported where it was read"
    );
    assert_eq!(n.manifest.records, Some(vec![(4, 7)]));
    assert_eq!(
        crate::drivers::stored_records_from(
            &n.manifest,
            &mut crate::test_support::body(n),
            crate::Framer::incremental(lines)
        )
        .unwrap(),
        vec![(4, 7)]
    );
    // The cursor covers the whole rewritten file, skipped records included.
    let after = (n.cursor_at)(crate::test_support::body(n).len()).unwrap();
    assert_eq!(after["offset"], json!(7));
    assert!(
        d.poll(NOW, &after, &mut rebuilt)
            .unwrap()
            .material
            .is_none()
    );
}

#[devkit::test]
fn a_record_a_rewrite_kept_is_later_removed_where_its_reading_is() {
    let path = temp("h");
    std::fs::write(&path, b"a\nb\nc\n").unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let mut state = AppendState::default();
    let first = d
        .poll(NOW, &Value::Null, &mut state)
        .unwrap()
        .material
        .unwrap();
    let cursor = (first.cursor_at)(crate::test_support::body(&first).len()).unwrap();
    let at = |material: MaterialId, record_offset: u64| RecordLocation {
        material,
        record_offset,
    };

    // The middle record changes: its reading goes, the others stay where
    // they are, and the rewrite's manifest says where that is.
    std::fs::write(&path, b"a\nBB\nc\n").unwrap();
    let second = d.poll(NOW, &cursor, &mut state).unwrap().material.unwrap();
    assert_eq!(second.removed, vec![at(first.id, 2)]);
    assert_eq!(second.records, vec![(2, 5)]);
    assert_eq!(
        second.manifest.detail("kept"),
        &json!([[0, 2, first.id, 0], [5, 7, first.id, 4]])
    );
    let cursor = (second.cursor_at)(crate::test_support::body(&second).len()).unwrap();

    // A later rewrite drops a record the first one kept, and the one it
    // read: each is removed where its reading is.
    std::fs::write(&path, b"c\n").unwrap();
    let third = d.poll(NOW, &cursor, &mut state).unwrap().material.unwrap();
    assert_eq!(third.removed, vec![at(first.id, 0), at(second.id, 2)]);
    assert!(third.records.is_empty());
    assert_eq!(
        third.manifest.detail("kept"),
        &json!([[0, 2, first.id, 4]]),
        "a kept record still names its first reading, two rewrites on"
    );
}

fn saved(
    bytes: &[u8],
    fresh: Option<Vec<(usize, usize)>>,
    kept: Option<Value>,
) -> crate::StoredMaterial {
    struct Body(Vec<u8>);
    impl crate::drain::RecordRead for Body {
        fn length(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, start: u64, out: &mut [u8]) -> std::io::Result<()> {
            out.copy_from_slice(&self.0[start as usize..][..out.len()]);
            Ok(())
        }
    }

    let mut manifest = sinex_model::Manifest {
        file_offset: Some(0),
        records: fresh,
        ..Default::default()
    };
    if let Some(kept) = kept {
        manifest.details.insert("kept".into(), kept);
    }
    crate::StoredMaterial {
        admitted: Some(bytes.len() as u64),
        reference: sinex_model::MaterialRef {
            id: MaterialId::new(),
            input: None,
            blob: format!("blake3:{}", blake3::hash(bytes).to_hex()),
            length: bytes.len() as u64,
            part_index: u32::MAX,
            previous_part: Some(MaterialId::new()),
            parser: "test".into(),
            parser_version: 1,
            manifest,
        },
        bytes: std::sync::Arc::new(Body(bytes.to_vec())),
        same_revision: true,
    }
}

#[devkit::test]
fn listed_spans_reframe_only_fresh_records_and_restore_kept_offsets() {
    fn trimmed(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
        let (mut ranges, through) = lines(bytes);
        for (_, end) in &mut ranges {
            *end -= 1;
        }
        (ranges, through)
    }

    let old = MaterialId::new();
    let bytes = b"a\nb\nc\nd\ne\n";
    let material = saved(
        bytes,
        Some(vec![(0, 4), (8, 9)]),
        Some(json!([[4, 8, old, 30]])),
    );
    let driver = AppendFile {
        path: PathBuf::from("unused"),
        host: "test".into(),
        framer: Framer::incremental(trimmed).within_records(),
    };
    let replay = |manifest: &sinex_model::Manifest| {
        crate::drivers::stored_records_from(manifest, &mut &bytes[..], driver.framer)
    };
    assert_eq!(
        replay(&material.reference.manifest).unwrap(),
        [(0, 1), (2, 3), (8, 9)]
    );
    let mut tail = AppendTail::default();
    driver.restore_part(&material, None, &mut tail).unwrap();
    let mut state = tail.into_state().unwrap();
    let here = material.reference.id;
    for (byte, expected) in [
        (b'a', (here, 0)),
        (b'b', (here, 2)),
        (b'c', (old, 30)),
        (b'd', (old, 32)),
        (b'e', (here, 8)),
    ] {
        let at = state.take(&[byte]).unwrap();
        assert_eq!((at.material, at.record_offset), expected);
    }

    let mut partial = material;
    partial.admitted = Some(1);
    let mut tail = AppendTail::default();
    driver.restore_part(&partial, None, &mut tail).unwrap();
    assert_eq!(tail.into_state().unwrap().order.len(), 1);

    partial.reference.manifest.records = Some(vec![(1, 2)]);
    assert!(replay(&partial.reference.manifest).is_err());
}

#[devkit::test]
fn append_restore_refuses_inconsistent_locations() {
    let old = MaterialId::new();
    let driver = AppendFile {
        path: PathBuf::from("unused"),
        host: "test".into(),
        framer: Framer::LINES,
    };
    let cases = [
        (None, Some(json!([[0, 2, old, 0]])), "fresh record list"),
        (
            Some(vec![(2, 4)]),
            None,
            "no matching fresh range or kept run",
        ),
        (Some(vec![(2, 4), (0, 2)]), None, "unordered fresh"),
        (
            Some(vec![]),
            Some(json!([[2, 4, old, 2], [0, 2, old, 0]])),
            "unordered kept",
        ),
        (
            Some(vec![]),
            Some(json!([[0, 3, old, 0], [2, 4, old, 2]])),
            "unordered kept",
        ),
        (
            Some(vec![(2, 4)]),
            Some(json!([[0, 4, old, 0]])),
            "fresh records and kept runs overlap",
        ),
        (
            Some(vec![]),
            Some(json!([[0, 2, old, 0], [2, 4, old, 0]])),
            "overlapping reading locations",
        ),
        (
            Some(vec![]),
            Some(json!([[0, 4, old, u64::MAX - 2]])),
            "kept offset overflows",
        ),
        (
            Some(vec![]),
            Some(json!([[0, 1, old, 0], [1, 4, old, 1]])),
            "no matching fresh range or kept run",
        ),
        (
            Some(vec![(0, 2), (2, 3)]),
            Some(json!([[3, 4, old, 0]])),
            "no matching fresh range or kept run",
        ),
    ];
    for (fresh, kept, reason) in cases {
        let mut tail = AppendTail::default();
        let error = driver
            .restore_part(&saved(b"a\nb\n", fresh, kept), None, &mut tail)
            .unwrap_err();
        assert!(matches!(error, DriverError::InvalidMaterial(_)));
        assert!(error.to_string().contains(reason), "{error}");
        assert!(tail.into_state().unwrap().is_empty());
    }

    let mut overflow = saved(b"a\nb\n", None, None);
    overflow.reference.manifest.file_offset = Some(u64::MAX - 2);
    let error = driver
        .restore_part(&overflow, None, &mut AppendTail::default())
        .unwrap_err();
    assert!(
        error.to_string().contains("overflowing file range"),
        "{error}"
    );

    let mut self_kept = saved(b"a\nb\n", Some(vec![]), None);
    self_kept
        .reference
        .manifest
        .details
        .insert("kept".into(), json!([[0, 4, self_kept.reference.id, 0]]));
    let error = driver
        .restore_part(&self_kept, None, &mut AppendTail::default())
        .unwrap_err();
    assert!(
        error.to_string().contains("points to its own material"),
        "{error}"
    );
}

#[devkit::test]
fn append_restore_checks_all_admitted_ranges_and_keeps_a_bounded_tail() {
    let driver = AppendFile {
        path: PathBuf::from("unused"),
        host: "test".into(),
        framer: Framer::LINES,
    };
    let old = MaterialId::new();
    let bound = TailBounds::default().records;
    let pairs = bound / 2 + 5;
    let bytes = b"a\nb\n".repeat(pairs);
    let fresh: Vec<_> = (0..pairs).map(|i| (4 * i, 4 * i + 2)).collect();
    let kept: Vec<_> = (0..pairs)
        .map(|i| (4 * i + 2, 4 * i + 4, old, 2 * i as u64))
        .collect();
    let material = saved(&bytes, Some(fresh.clone()), Some(json!(kept)));
    let mut tail = AppendTail::default();
    assert_eq!(
        driver.restore_part(&material, None, &mut tail).unwrap(),
        (0, false)
    );
    let state = tail.into_state().unwrap();
    assert_eq!(state.order.len(), bound);
    let first = &state.order.front().unwrap().1;
    assert_eq!(
        (first.material, first.record_offset),
        (material.reference.id, 20)
    );
    let last = &state.order.back().unwrap().1;
    assert_eq!(
        (last.material, last.record_offset),
        (old, 2 * (pairs - 1) as u64)
    );

    let missing = saved(&bytes, Some(fresh), Some(json!(&kept[1..])));
    let error = driver
        .restore_part(&missing, None, &mut AppendTail::default())
        .unwrap_err();
    assert!(
        error.to_string().contains("record 2..4 has no matching"),
        "{error}"
    );
}

#[devkit::test]
fn append_restore_honors_the_admitted_prefix_and_empty_material() {
    let driver = AppendFile {
        path: PathBuf::from("unused"),
        host: "test".into(),
        framer: Framer::LINES,
    };
    let mut partial = saved(b"a\nb\n", None, None);
    partial.admitted = Some(2);
    let mut tail = AppendTail::default();
    assert_eq!(
        driver.restore_part(&partial, None, &mut tail).unwrap(),
        (0, false)
    );
    let state = tail.into_state().unwrap();
    assert_eq!(state.order.len(), 1);
    assert!(state.records.contains_key(blake3::hash(b"a\n").as_bytes()));

    let empty = saved(b"", Some(vec![]), None);
    let mut tail = AppendTail::default();
    assert_eq!(
        driver.restore_part(&empty, None, &mut tail).unwrap(),
        (0, false)
    );
    assert!(tail.into_state().unwrap().is_empty());
}

#[devkit::test]
fn rewritten_prefix_is_read_again_as_a_new_revision() {
    let path = temp("h");
    std::fs::write(&path, b"a\nb\n").unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let mut state = AppendState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.unwrap();
    let cursor = (m.cursor_at)(crate::test_support::body(&m).len()).unwrap();
    std::fs::write(&path, b"x\ny\nz\n").unwrap();
    let again = d.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(again.revision, RevisionChange::Rewritten);
    assert_eq!(records(&again), vec!["x\n", "y\n", "z\n"]);
    let n = again.material.unwrap();
    assert_eq!(n.part_index, m.part_index + 1);
    assert_eq!(n.previous_part, Some(m.id));
}

#[devkit::test]
fn missing_file_is_unavailable_not_empty() {
    let d = AppendFile {
        path: temp("absent"),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let a = d
        .poll(NOW, &Value::Null, &mut AppendState::default())
        .unwrap();
    assert!(a.observation.unavailable.is_some());
    assert!(a.material.is_none());
}

/// A small part, so a small file spans many.
const PART_SIZE: u64 = 4096;

#[devkit::test]
fn a_file_larger_than_a_part_is_read_in_bounded_parts_covering_every_record() {
    let path = temp("h");
    let mut text = String::new();
    for i in 0..5000 {
        text.push_str(&format!("record-{i:05}\n"));
    }
    // One record longer than a part is read whole, never refused.
    text.push_str(&format!("{}\n", "y".repeat(3 * PART_SIZE as usize)));
    std::fs::write(&path, text.as_bytes()).unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let mut state = AppendState::default();
    let mut cursor = Value::Null;
    let mut read = Vec::new();
    let mut polls = 0;
    loop {
        let a = d
            .poll_in_parts(NOW, &cursor, &mut state, PART_SIZE)
            .unwrap();
        let Some(m) = &a.material else { break };
        polls += 1;
        assert!(
            crate::test_support::body(m).len() as u64 <= PART_SIZE || m.records.len() == 1,
            "a part holds at most PART_SIZE bytes unless one record is longer"
        );
        read.extend(records(&a));
        cursor = (m.cursor_at)(crate::test_support::body(m).len()).unwrap();
    }
    assert!(polls > 10, "read in parts, not at once ({polls})");
    assert_eq!(read.concat(), text);
}

/// A part's bytes are in memory once: the material and its cursors share
/// them, and nothing holds room for more than was read.
#[devkit::test]
fn a_part_is_held_once() {
    let path = temp("once");
    let text: String = (0..2000).map(|i| format!("line {i}\n")).collect();
    std::fs::write(&path, text.as_bytes()).unwrap();
    let d = AppendFile {
        path,
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let a = d
        .poll(NOW, &Value::Null, &mut AppendState::default())
        .unwrap();
    let m = a.material.unwrap();
    assert!(m.bytes.is_empty());
    let Some(crate::drivers::StoredBytes::FramedMemory(bytes)) = &m.stored else {
        panic!("the bytes are shared, not copied: {:?}", m.stored)
    };
    assert_eq!(
        std::sync::Arc::strong_count(bytes),
        2,
        "the material and its cursors"
    );
    assert_eq!(bytes.capacity(), text.len());
}

#[devkit::test]
fn the_memory_keeps_a_bounded_tail_of_the_newest_records() {
    let mut state = AppendState::bounded(SMALL);
    let mut first = None;
    for m in 0..100 {
        let id = MaterialId::new();
        first.get_or_insert(id);
        for i in 0..10 {
            let mut r = vec![b'r'; 1000];
            r.extend_from_slice(format!("{m}-{i}\n").as_bytes());
            state.insert(&r, id, i * 1010);
        }
    }
    // 1000 records of ~1 KB: remembered by bytes, the newest only.
    assert!(state.bytes <= SMALL.bytes, "{} bytes kept", state.bytes);
    assert!(state.bytes + 1010 > SMALL.bytes);
    let first = first.unwrap();
    assert!(
        state
            .records
            .values()
            .flatten()
            .all(|l| l.material != first),
        "the oldest records are gone"
    );
    let remembered: usize = state
        .records
        .values()
        .map(|locations| locations.len())
        .sum();
    assert_eq!(remembered, state.order.len());
}

#[devkit::test]
fn short_records_are_bounded_by_count_within_one_material() {
    let mut state = AppendState::bounded(SMALL);
    let id = MaterialId::new();
    for i in 0..1000 {
        state.insert(format!("{i}\n").as_bytes(), id, i * 4);
    }
    // 1000 records of 2-4 bytes in one material: far under the byte tail,
    // remembered by count.
    assert_eq!(state.order.len(), SMALL.records);
    let remembered: usize = state
        .records
        .values()
        .map(|locations| locations.len())
        .sum();
    assert_eq!(remembered, SMALL.records);
    assert!(
        state.take(b"999\n").is_some(),
        "the newest record is remembered"
    );
    assert!(state.take(b"0\n").is_none(), "the oldest is not");
}

#[devkit::test]
fn rewrite_replace_and_truncate_keep_the_previous_parser_chain_and_reset_byte_offsets() {
    for change in [
        RevisionChange::Rewritten,
        RevisionChange::Replaced,
        RevisionChange::Truncated,
    ] {
        let path = temp("history");
        std::fs::write(&path, b"one-long-record\ntwo-long-record\n").unwrap();
        let driver = AppendFile {
            path: path.clone(),
            host: "h".into(),
            framer: Framer::incremental(lines),
        };
        let mut state = AppendState::default();
        let first = driver.poll(NOW, &Value::Null, &mut state).unwrap();
        let m = first.material.unwrap();
        let cursor = (m.cursor_at)(crate::test_support::body(&m).len()).unwrap();
        match change {
            RevisionChange::Rewritten => {
                std::fs::write(&path, b"two-long-record\none-long-record\nnew\n").unwrap()
            }
            RevisionChange::Replaced => {
                let replacement = path.with_extension("new");
                std::fs::write(&replacement, b"replacement\n").unwrap();
                std::fs::rename(replacement, &path).unwrap();
            }
            RevisionChange::Truncated => std::fs::write(&path, b"short\n").unwrap(),
            _ => unreachable!(),
        }
        let next = driver.poll(NOW, &cursor, &mut state).unwrap();
        assert_eq!(next.revision, change);
        let next = next.material.unwrap();
        assert_eq!(next.previous_part, Some(m.id));
        assert_eq!(next.part_index, m.part_index + 1);
        assert_eq!(next.manifest.file_offset, Some(0));
    }
}
#[devkit::test]
fn incomplete_rewrite_keeps_the_old_parser_cut_and_its_unrecorded_rewrite_kind() {
    let path = temp("history");
    std::fs::write(&path, b"old-long-record\n").unwrap();
    let driver = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: Framer::incremental(lines),
    };
    let mut state = AppendState::default();
    let first = driver.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.unwrap();
    let cursor = (m.cursor_at)(crate::test_support::body(&m).len()).unwrap();
    std::fs::write(&path, b"part").unwrap();
    let pending = driver.poll(NOW, &cursor, &mut state).unwrap();
    assert!(pending.material.is_none());
    let checkpoint: Cursor =
        serde_json::from_value(pending.cursor_without_material.clone()).unwrap();
    assert_eq!(checkpoint.material, Some(m.id));
    assert_eq!(checkpoint.through, crate::test_support::body(&m).len());
    assert_eq!(
        checkpoint.unrecorded_rewrite,
        Some(RevisionChange::Truncated)
    );
    std::fs::write(&path, b"part-completed\n").unwrap();
    let next = driver
        .poll(NOW, &pending.cursor_without_material, &mut state)
        .unwrap();
    assert_eq!(next.revision, RevisionChange::Truncated);
    let next = next.material.unwrap();
    assert_eq!(next.previous_part, Some(m.id));
    assert_eq!(next.part_index, m.part_index + 1);
}

#[devkit::test]
fn fresh_incomplete_files_emit_reusable_empty_prefix_cursors() {
    for initial in [b"".as_slice(), b"part"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history");
        std::fs::write(&path, initial).unwrap();
        let driver = AppendFile {
            path: path.clone(),
            host: "h".into(),
            framer: Framer::incremental(lines),
        };
        let first = driver
            .poll(NOW, &Value::Null, &mut AppendState::default())
            .unwrap();
        assert!(first.material.is_none());
        let saved: Value =
            serde_json::from_slice(&serde_json::to_vec(&first.cursor_without_material).unwrap())
                .unwrap();
        assert_eq!(saved["offset"], 0);
        assert_eq!(saved["window"], blake3::hash(b"").to_hex().as_str());
        let unchanged = driver
            .poll(NOW, &saved, &mut AppendState::default())
            .unwrap();
        assert!(unchanged.material.is_none());
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"-complete\n")
            .unwrap();
        let next = driver
            .poll(NOW, &saved, &mut AppendState::default())
            .unwrap();
        let mut expected = initial.to_vec();
        expected.extend_from_slice(b"-complete\n");
        assert_eq!(
            crate::test_support::body(next.material.as_ref().unwrap()),
            expected
        );
        assert_eq!(next.revision, RevisionChange::Appended);
        assert_eq!(next.material.as_ref().unwrap().part_index, 0);
        assert!(next.material.as_ref().unwrap().previous_part.is_none());
        let material = next.material.unwrap();
        let saved = (material.cursor_at)(crate::test_support::body(&material).len()).unwrap();
        assert!(
            driver
                .poll(NOW, &saved, &mut AppendState::default())
                .unwrap()
                .material
                .is_none()
        );
    }
}

#[devkit::test]
fn saved_unknown_prefixes_refuse_even_when_the_offset_is_zero() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history");
    std::fs::write(&path, b"a\n").unwrap();
    let driver = AppendFile {
        path,
        host: "h".into(),
        framer: Framer::incremental(lines),
    };
    let first = driver
        .poll(NOW, &Value::Null, &mut AppendState::default())
        .unwrap();
    let material = first.material.unwrap();
    let saved = (material.cursor_at)(crate::test_support::body(&material).len()).unwrap();
    for offset in [0, 2] {
        for missing in [false, true] {
            let mut unknown = saved.clone();
            unknown["offset"] = offset.into();
            if missing {
                unknown.as_object_mut().unwrap().remove("window");
            } else {
                unknown["window"] = Value::Null;
            }
            let error = driver
                .poll(NOW, &unknown, &mut AppendState::default())
                .err()
                .unwrap();
            assert!(matches!(error, DriverError::Cursor(_)));
            assert!(error.to_string().contains("window"), "{error}");
        }
    }
}

/// What a generated write did to the file, and how the next look must class it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum FileWrite {
    Append,
    /// A same-length edit of one line, in place.
    Edit,
    /// Cut to fewer lines, in place.
    Truncate,
    /// A new file renamed over the old one.
    Replace,
    /// The whole file written again, longer, in place.
    Rewrite,
}

/// Change classification under generated write histories: after every write,
/// one look classes it as the write was (an in-place same-length edit is a
/// rewrite, never an append or unchanged, however soon after the last look it
/// came), and every line the file now holds has been read.
#[devkit::test]
fn generated_write_histories_are_classified_and_nothing_is_missed() {
    let mut seed: u64 = 0x5eed_cafe;
    let mut next = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let mut fresh_id = 0u64;
    let mut line = || {
        fresh_id += 1;
        format!("line {fresh_id:08}\n")
    };
    for history in 0..10_000 {
        let path = temp(&format!("history-{history}"));
        let d = AppendFile {
            path: path.clone(),
            host: "h".into(),
            framer: crate::Framer::incremental(lines),
        };
        let mut content: Vec<String> = (0..1 + next(5)).map(|_| line()).collect();
        std::fs::write(&path, content.concat()).unwrap();
        let mut state = AppendState::default();
        let mut cursor = Value::Null;
        let mut read: std::collections::HashSet<String> = std::collections::HashSet::new();
        let look = |cursor: &mut Value,
                    state: &mut AppendState,
                    read: &mut std::collections::HashSet<String>|
         -> RevisionChange {
            let a = d.poll(NOW, cursor, state).unwrap();
            match &a.material {
                Some(m) => {
                    read.extend(records(&a));
                    *cursor = (m.cursor_at)(crate::test_support::body(m).len()).unwrap();
                    a.revision
                }
                None => {
                    *cursor = a.cursor_without_material.clone();
                    RevisionChange::Same
                }
            }
        };
        assert_eq!(
            look(&mut cursor, &mut state, &mut read),
            RevisionChange::Appended
        );
        for step in 0..if history < 60 { 25 } else { 5 } {
            let write = match next(5) {
                0 => FileWrite::Append,
                1 => FileWrite::Edit,
                2 if content.len() > 1 => FileWrite::Truncate,
                3 => FileWrite::Replace,
                4 => FileWrite::Rewrite,
                _ => FileWrite::Append,
            };
            match write {
                FileWrite::Append => {
                    let added: Vec<String> = (0..1 + next(3)).map(|_| line()).collect();
                    let mut f = std::fs::OpenOptions::new()
                        .append(true)
                        .open(&path)
                        .unwrap();
                    f.write_all(added.concat().as_bytes()).unwrap();
                    content.extend(added);
                }
                FileWrite::Edit => {
                    use std::os::unix::fs::FileExt;
                    let i = usize::try_from(next(content.len() as u64)).unwrap();
                    let at: usize = content[..i].iter().map(String::len).sum();
                    content[i] = line();
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .unwrap()
                        .write_all_at(content[i].as_bytes(), at as u64)
                        .unwrap();
                }
                FileWrite::Truncate => {
                    let keep = 1 + usize::try_from(next(content.len() as u64 - 1)).unwrap();
                    content.truncate(keep);
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .unwrap()
                        .set_len(content.concat().len() as u64)
                        .unwrap();
                }
                FileWrite::Replace => {
                    let i = usize::try_from(next(content.len() as u64)).unwrap();
                    content[i] = line();
                    let staged = path.with_extension("new");
                    std::fs::write(&staged, content.concat()).unwrap();
                    std::fs::rename(&staged, &path).unwrap();
                }
                FileWrite::Rewrite => {
                    let i = usize::try_from(next(content.len() as u64)).unwrap();
                    content[i] = line();
                    content.push(line());
                    let mut f = std::fs::OpenOptions::new()
                        .write(true)
                        .truncate(true)
                        .open(&path)
                        .unwrap();
                    f.write_all(content.concat().as_bytes()).unwrap();
                }
            }
            let class = look(&mut cursor, &mut state, &mut read);
            let expected = match write {
                FileWrite::Append => RevisionChange::Appended,
                FileWrite::Edit | FileWrite::Rewrite => RevisionChange::Rewritten,
                FileWrite::Truncate => RevisionChange::Truncated,
                FileWrite::Replace => RevisionChange::Replaced,
            };
            // A truncation whose kept lines were all read before reads
            // nothing new: no material, so no revision is recorded for it.
            let quiet = write == FileWrite::Truncate && class == RevisionChange::Same;
            assert!(
                class == expected || quiet,
                "history {history} step {step}: {write:?} classed as {class:?}"
            );
            let missed: Vec<&String> = content.iter().filter(|l| !read.contains(*l)).collect();
            assert!(
                missed.is_empty(),
                "history {history} step {step} after {write:?}: never read {missed:?}"
            );
            // A look straight after changes nothing.
            assert_eq!(
                look(&mut cursor, &mut state, &mut read),
                RevisionChange::Same
            );
        }
    }
}

/// A middle edit beyond the default part size still changes the prefix.
#[devkit::test]
fn large_prefixes_are_hashed_whole_without_changing_the_digest_at_a_part_boundary() {
    let mut file = tempfile::tempfile().unwrap();
    let length = (64 << 20) + 8192;
    file.set_len(length).unwrap();
    let before = Prefix::read(&mut file, length).unwrap();
    file.seek(SeekFrom::Start(length / 2)).unwrap();
    file.write_all(b"changed").unwrap();
    let after = Prefix::read(&mut file, length).unwrap();
    assert_ne!(before.digest(), after.digest());
    file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(b"appended").unwrap();
    assert_eq!(
        after.digest_after(b"appended"),
        Prefix::read(&mut file, length + 8).unwrap().digest(),
    );
}

static REWRITE_WHILE_FRAMING: std::sync::Mutex<Option<PathBuf>> = std::sync::Mutex::new(None);

fn rewrite_while_framing(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    if let Some(path) = REWRITE_WHILE_FRAMING.lock().unwrap().take() {
        std::fs::write(path, b"new\n").unwrap();
    }
    lines(bytes)
}

#[devkit::test]
fn a_rewrite_during_the_read_advances_nothing_and_is_read_on_the_next_poll() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history");
    std::fs::write(&path, b"old\n").unwrap();
    *REWRITE_WHILE_FRAMING.lock().unwrap() = Some(path.clone());
    let driver = AppendFile {
        path,
        host: "test".into(),
        framer: Framer::incremental(rewrite_while_framing),
    };
    let mut state = AppendState::default();
    let busy = driver.poll(NOW, &Value::Null, &mut state).unwrap();
    assert!(busy.material.is_none());
    assert!(busy.observation.unavailable.unwrap().contains("changed"));
    assert_eq!(busy.cursor_without_material, Value::Null);
    assert!(state.is_empty());
    let next = driver.poll(NOW, &Value::Null, &mut state).unwrap();
    assert_eq!(records(&next), ["new\n"]);
}

/// Opt-in measurement on an existing input, opened read-only. Output contains
/// counts and timings only; neither the path nor source content is printed.
#[devkit::test]
#[ignore = "requires SINEX_APPEND_MEASURE_INPUT naming a live append-file input"]
fn measure_live_append_prefix() {
    use std::time::Instant;
    let path =
        std::env::var_os("SINEX_APPEND_MEASURE_INPUT").expect("measurement input is required");
    let mut file = std::fs::File::open(&path).unwrap();
    let size = file.metadata().unwrap().len();
    fn io_bytes() -> u64 {
        std::fs::read_to_string("/proc/self/io")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("read_bytes: ")?.parse().ok())
            .unwrap()
    }
    fn peak_kib() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find_map(|line| {
                line.strip_prefix("VmHWM:")?
                    .split_whitespace()
                    .next()?
                    .parse()
                    .ok()
            })
            .unwrap()
    }
    for (mode, passes) in [("sampled", 0), ("full", 1), ("full_racy", 2)] {
        let mut elapsed = Vec::new();
        let before_io = io_bytes();
        for _ in 0..3 {
            let started = Instant::now();
            if passes == 0 {
                let length = size.min(4096);
                file.seek(SeekFrom::Start(size - length)).unwrap();
                let mut bytes = vec![0; usize::try_from(length).unwrap()];
                file.read_exact(&mut bytes).unwrap();
                std::hint::black_box(blake3::hash(&bytes));
            } else {
                for _ in 0..passes {
                    std::hint::black_box(Prefix::read(&mut file, size).unwrap().digest());
                }
            }
            elapsed.push(started.elapsed().as_secs_f64() * 1000.0);
        }
        let physical_bytes = io_bytes() - before_io;
        println!(
            "append_prefix_measure {}",
            serde_json::json!({
                "mode": mode, "input_bytes": size, "bytes_per_poll": if passes == 0 {size.min(4096)} else {size * passes},
                "elapsed_ms": elapsed, "physical_read_bytes": physical_bytes, "peak_rss_kib": peak_kib(),
            })
        );
    }
    let facts = crate::drivers::file_revision(std::path::Path::new(&path)).unwrap();
    let cursor = Cursor {
        offset: size,
        size,
        inode: facts.inode.unwrap(),
        mtime_ns: facts.mtime_ns.unwrap() - 1,
        ctime_ns: facts.ctime_ns.unwrap(),
        window: Some(Prefix::read(&mut file, size).unwrap().digest()),
        ..Default::default()
    };
    let driver = AppendFile {
        path: PathBuf::from(path),
        host: "measurement".into(),
        framer: crate::Framer::incremental(lines),
    };
    let before_io = io_bytes();
    let started = Instant::now();
    // An older stat forces verification without modifying the input. This
    // measures the real metadata-only poll, with no appended records.
    let acquired = driver
        .poll(
            NOW,
            &serde_json::to_value(cursor).unwrap(),
            &mut AppendState::default(),
        )
        .unwrap();
    let elapsed = started.elapsed().as_secs_f64() * 1000.0;
    assert!(acquired.material.is_none());
    println!(
        "append_prefix_measure {}",
        serde_json::json!({
            "mode": "metadata_poll", "input_bytes": size, "bytes_per_poll": size,
            "elapsed_ms": [elapsed], "physical_read_bytes": io_bytes() - before_io, "peak_rss_kib": peak_kib(),
        })
    );
    assert_eq!(
        file.metadata().unwrap().len(),
        size,
        "measurement input changed size"
    );
}

#[devkit::test]
fn append_cursors_require_the_stat_and_observation_times_used_for_prefix_checks() {
    let saved = serde_json::to_value(Cursor::default()).unwrap();
    for field in ["ctime_ns", "looked_ns"] {
        let mut missing = saved.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<Cursor>(missing).is_err());
    }
}

#[devkit::test]
fn following_from_the_existing_end_reads_only_later_records_and_a_rewrite_moves_the_boundary() {
    let path = temp("h");
    std::fs::write(&path, b"old 1\nold 2\npart").unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let boundary = d.follow_from(NOW).unwrap();
    let parsed: Cursor = serde_json::from_value(boundary.clone()).unwrap();
    assert_eq!(
        parsed.offset, 12,
        "the undecided trailing record follows the boundary"
    );
    assert!(parsed.history_waits && parsed.material.is_none());
    let mut state = AppendState::default();
    let unchanged = d.poll(NOW, &boundary, &mut state).unwrap();
    assert!(unchanged.material.is_none());
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"ial\nnew 1\n")
        .unwrap();
    let read = d
        .poll(NOW, &unchanged.cursor_without_material, &mut state)
        .unwrap();
    assert_eq!(records(&read), vec!["partial\n", "new 1\n"]);
    let m = read.material.as_ref().unwrap();
    assert_eq!(m.manifest.file_offset, Some(12));
    let after: Cursor =
        serde_json::from_value((m.cursor_at)(crate::test_support::body(m).len()).unwrap()).unwrap();
    assert!(after.history_waits);
    // A rewrite mixes the waiting bytes with later ones: nothing is read and
    // the binding follows the new revision from its end.
    std::fs::write(&path, b"old 2\nnew 1\nnew 2\n").unwrap();
    let rewritten = d
        .poll(NOW, &serde_json::to_value(&after).unwrap(), &mut state)
        .unwrap();
    assert!(rewritten.material.is_none());
    let moved: Cursor = serde_json::from_value(rewritten.cursor_without_material).unwrap();
    assert_eq!(moved.offset, 18);
    assert!(moved.history_waits);
}

#[devkit::test]
fn a_whole_file_rewrite_that_keeps_the_waiting_history_reads_the_records_added_after_it() {
    let path = temp("h");
    std::fs::write(&path, b"old 1\nold 2\n").unwrap();
    let d = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let boundary = d.follow_from(NOW).unwrap();
    let mut state = AppendState::default();
    // The writer replaces the file with its whole history plus new records,
    // as a shell without `histappend` does on exit.
    let replacement = path.with_extension("new");
    std::fs::write(&replacement, b"old 1\nold 2\nnew 1\nnew 2\n").unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let read = d.poll(NOW, &boundary, &mut state).unwrap();
    assert_eq!(records(&read), vec!["new 1\n", "new 2\n"]);
    let m = read.material.as_ref().unwrap();
    assert_eq!(m.manifest.file_offset, Some(12));
    let after: Cursor =
        serde_json::from_value((m.cursor_at)(crate::test_support::body(m).len()).unwrap()).unwrap();
    assert!(after.history_waits, "the earlier bytes still wait");
}

#[devkit::test]
fn a_staged_reader_uses_the_granted_input_at_poll_time() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let path = root.join("log");
    std::fs::write(&path, b"first\n").unwrap();
    let driver = AppendFile {
        path: path.clone(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    };
    let mut reader = crate::binding::appended(driver).into_polled().unwrap();
    reader
        .stage_from(InputAccess::within(vec![root.clone()]))
        .unwrap();
    std::fs::rename(&path, root.join("renamed")).unwrap();
    std::os::unix::fs::symlink(root.join("renamed"), &path).unwrap();
    assert!(reader.follow_from(NOW).is_err());
    let observation = reader.poll(NOW, &Value::Null).unwrap();
    assert!(observation.material.is_none());
    assert!(observation.observation.unavailable.is_some());
}

fn follow(path: &std::path::Path) -> AppendFile {
    AppendFile {
        path: path.to_owned(),
        host: "h".into(),
        framer: crate::Framer::incremental(lines),
    }
}

/// The cursor after everything `read` holds was stored.
fn stored(read: &Acquired) -> Value {
    let m = read.material.as_ref().unwrap();
    (m.cursor_at)(crate::test_support::body(m).len()).unwrap()
}

/// Both looks see the same inode and the same length; only the bytes differ.
#[devkit::test]
fn a_file_cut_and_grown_back_to_its_old_length_is_read_again() {
    use std::os::unix::fs::MetadataExt;
    let path = temp("log");
    std::fs::write(&path, b"old 1\nold 2\n").unwrap();
    let before = std::fs::metadata(&path).unwrap();
    let d = follow(&path);
    let mut state = AppendState::default();
    let cursor = stored(&d.poll(NOW, &Value::Null, &mut state).unwrap());
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    file.write_all(b"new 1\nnew 2\n").unwrap();
    let after = std::fs::metadata(&path).unwrap();
    assert_eq!(
        (before.ino(), before.len()),
        (after.ino(), after.len()),
        "the case under test"
    );
    let read = d.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(read.revision, RevisionChange::Rewritten);
    assert_eq!(records(&read), ["new 1\n", "new 2\n"]);
}

#[devkit::test]
fn an_empty_rotation_emits_no_material_and_the_next_record_continues_the_chain() {
    let path = temp("log");
    std::fs::write(&path, b"before\n").unwrap();
    let driver = follow(&path);
    let mut state = AppendState::default();
    let first = driver.poll(NOW, &Value::Null, &mut state).unwrap();
    let old = first.material.as_ref().unwrap();
    std::fs::rename(&path, path.with_extension("1")).unwrap();
    std::fs::write(&path, b"").unwrap();
    let empty = driver.poll(NOW, &stored(&first), &mut state).unwrap();
    assert!(empty.material.is_none());
    assert!(empty.observation.unavailable.is_none());
    let cursor = empty.cursor_without_material;
    let pending = driver.poll(NOW, &cursor, &mut state).unwrap();
    assert!(pending.material.is_none());
    let cursor = pending.cursor_without_material;
    std::fs::write(&path, b"after\n").unwrap();
    let read = driver.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(read.revision, RevisionChange::Replaced);
    assert_eq!(records(&read), ["after\n"]);
    let next = read.material.as_ref().unwrap();
    assert_eq!(next.previous_part, Some(old.id));
    assert_eq!(next.part_index, old.part_index + 1);
    assert_eq!(next.manifest.file_offset, Some(0));
    assert!(
        driver
            .poll(NOW, &stored(&read), &mut state)
            .unwrap()
            .material
            .is_none()
    );
}

/// Rotation by rename and by copy and truncate. The new file repeats the old
/// one's first line, and that line keeps its earlier reading. What the
/// writer added to the renamed file after the last look is not in the
/// followed path any more: the time since that look is recorded as a gap.
#[devkit::test]
fn a_rotated_file_is_read_from_its_start_and_continues_the_chain() {
    for (by_rename, expected) in [
        (true, RevisionChange::Replaced),
        (false, RevisionChange::Truncated),
    ] {
        let path = temp("log");
        let rotated = path.with_extension("1");
        std::fs::write(&path, b"header\nold 1\nold 2\n").unwrap();
        let d = follow(&path);
        let mut state = AppendState::default();
        let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
        let old = first.material.as_ref().unwrap();
        let cursor = stored(&first);
        if by_rename {
            std::fs::rename(&path, &rotated).unwrap();
            let between = d.poll(NOW, &cursor, &mut state).unwrap();
            assert!(
                between.observation.unavailable.is_some(),
                "a missing file is not an empty one"
            );
            assert_eq!(between.cursor_without_material, cursor);
        } else {
            std::fs::copy(&path, &rotated).unwrap();
        }
        std::fs::write(&path, b"header\nnew 1\n").unwrap();
        let read = d.poll(NOW, &cursor, &mut state).unwrap();
        assert_eq!(read.revision, expected);
        assert_eq!(records(&read), ["new 1\n"]);
        let new = read.material.as_ref().unwrap();
        assert_eq!(new.previous_part, Some(old.id));
        assert_eq!(new.part_index, 1);
        assert_eq!(
            crate::test_support::body(new),
            b"header\nnew 1\n",
            "the stored material is the whole new file"
        );
        assert_eq!(
            new.manifest.details.get("kept"),
            Some(&json!([[0, 7, old.id, 0]])),
            "the repeated line points at its earlier reading"
        );
        let gap = left_gap(&new.manifest, "example.log").map(Result::unwrap);
        assert_eq!(gap.is_some(), by_rename);
        if let Some((record, gap)) = gap {
            let last_look = first.observation.observed_at.unwrap();
            assert_eq!(record, 7, "cited at the first line that is new");
            assert_eq!(gap.stream, "example.log");
            assert_eq!(gap.start, Some(last_look));
            assert_eq!(gap.end, read.observation.observed_at);
            assert_eq!(gap.reason, "replaced");
            assert_eq!(
                new.manifest.details["left"]["file"]["offset"],
                json!(19),
                "how far the old file was read"
            );
        }
    }
}

/// The half line is in the first look's file but in none of its records. A
/// new process has only the saved cursor and the stored bytes.
#[devkit::test]
fn a_half_line_is_completed_after_a_restart() {
    let path = temp("log");
    std::fs::write(&path, b"one\ntw").unwrap();
    let first = follow(&path)
        .poll(NOW, &Value::Null, &mut AppendState::default())
        .unwrap();
    assert_eq!(records(&first), ["one\n"]);
    let m = first.material.as_ref().unwrap();
    let saved = serde_json::to_string(&stored(&first)).unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"o\nthree\n")
        .unwrap();
    let framer = crate::Framer::incremental(lines);
    let mut state = AppendState::rebuild([(m.id, crate::test_support::body(m))], framer);
    let cursor = serde_json::from_str(&saved).unwrap();
    let next = follow(&path).poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(next.revision, RevisionChange::Appended);
    assert_eq!(records(&next), ["two\n", "three\n"]);
}

/// The first look at the new file finds no complete line. The gap still
/// starts at the last look at the old one.
#[devkit::test]
fn a_file_replaced_by_a_half_line_keeps_its_gap_until_a_record_is_read() {
    let path = temp("log");
    std::fs::write(&path, b"old\n").unwrap();
    let d = follow(&path);
    let mut state = AppendState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    std::fs::rename(&path, path.with_extension("1")).unwrap();
    std::fs::write(&path, b"ne").unwrap();
    let half = d.poll(NOW, &stored(&first), &mut state).unwrap();
    assert!(half.material.is_none());
    std::fs::write(&path, b"new\n").unwrap();
    let read = d
        .poll(NOW, &half.cursor_without_material, &mut state)
        .unwrap();
    let (_, gap) = left_gap(&read.material.as_ref().unwrap().manifest, "example.log")
        .unwrap()
        .unwrap();
    assert_eq!(gap.start, first.observation.observed_at);
    assert_eq!(gap.end, half.observation.observed_at);
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"next\n")
        .unwrap();
    let next = d.poll(NOW, &stored(&read), &mut state).unwrap();
    assert!(left_gap(&next.material.unwrap().manifest, "example.log").is_none());
}

/// A shell on exit writes its whole history to a new file and renames it.
#[devkit::test]
fn a_replacement_that_carries_the_newest_record_over_is_no_gap() {
    let path = temp("history");
    std::fs::write(&path, b"one\ntwo\n").unwrap();
    let d = follow(&path);
    let mut state = AppendState::default();
    let cursor = stored(&d.poll(NOW, &Value::Null, &mut state).unwrap());
    let replacement = path.with_extension("new");
    std::fs::write(&replacement, b"two\nthree\n").unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let read = d.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(read.revision, RevisionChange::Replaced);
    assert_eq!(records(&read), ["three\n"]);
    assert!(left_gap(&read.material.unwrap().manifest, "example.log").is_none());
}
