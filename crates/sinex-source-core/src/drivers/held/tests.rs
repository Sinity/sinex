use super::*;
use crate::Framer;
use crate::binding::{Reader, StoredMaterial};
use crate::drain::RecordRead;
use crate::drivers::append_file::{AppendFile, lines};
use crate::test_support::NOW;
use sinex_model::{MaterialRef, RecordLocation};
use std::path::Path;

struct Body(Vec<u8>);
impl RecordRead for Body {
    fn length(&self) -> u64 {
        self.0.len() as u64
    }
    fn read_exact_at(&self, start: u64, out: &mut [u8]) -> std::io::Result<()> {
        out.copy_from_slice(
            self.0
                .get(start as usize..start as usize + out.len())
                .ok_or_else(|| std::io::Error::other("outside the bytes"))?,
        );
        Ok(())
    }
}

fn reader(path: &Path) -> Box<dyn Reader> {
    crate::binding::appended(AppendFile {
        path: path.to_owned(),
        host: "h".into(),
        framer: Framer::incremental(lines),
    })
    .into_polled()
    .unwrap()
}

/// What the store would hold for the material `acquired` read.
fn stored(acquired: &Acquired, cursor: &Value) -> StoredMaterial {
    let m = acquired.material.as_ref().unwrap();
    let length = m.records.last().unwrap().1;
    let bytes = m.record_bytes().record(0, length).unwrap().into_owned();
    StoredMaterial {
        admitted: super::super::cursor_material(cursor).and_then(|(_, through)| through),
        reference: MaterialRef {
            id: m.id,
            input: None,
            blob: format!("blake3:{}", blake3::hash(&bytes).to_hex()),
            length: length as u64,
            part_index: m.part_index,
            previous_part: m.previous_part,
            parser: "p".into(),
            parser_version: 1,
            manifest: m.manifest.clone(),
        },
        bytes: Arc::new(Body(bytes)),
        same_revision: true,
    }
}

#[devkit::test]
fn a_failed_admission_retries_the_same_bytes_until_the_final_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input");
    std::fs::write(&path, b"alpha\nbeta\n").unwrap();
    let mut reader = reader(&path);
    let acquired = reader.poll(NOW, &Value::Null).unwrap();
    let m = acquired.material.as_ref().unwrap();
    let first = (m.cursor_at)(6).unwrap();
    let id = m.id;
    std::fs::write(&path, b"beta\nalpha\nlater\n").unwrap();
    let retried = reader.poll(NOW, &Value::Null).unwrap();
    assert_eq!(retried.material.as_ref().unwrap().id, id);
    let rest = reader.poll(NOW, &first).unwrap();
    let rest = rest.material.as_ref().unwrap();
    assert_eq!(rest.id, id);
    assert_eq!(rest.records, vec![(6, 11)]);
    assert_eq!(
        rest.record_bytes().record(6, 11).unwrap().as_ref(),
        b"beta\n"
    );
}

#[devkit::test]
fn a_restart_remembers_the_admitted_records_for_aligning_a_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input");
    std::fs::write(&path, b"alpha\nbeta\n").unwrap();
    let acquired = reader(&path).poll(NOW, &Value::Null).unwrap();
    let m = acquired.material.as_ref().unwrap();
    let end = (m.cursor_at)(11).unwrap();
    let mut restarted = reader(&path);
    assert!(restarted.restore(&end, stored(&acquired, &end)).unwrap());
    restarted.restored().unwrap();
    std::fs::write(&path, b"beta\nalpha\nlater\n").unwrap();
    let rewritten = restarted.poll(NOW, &end).unwrap();
    let m = rewritten.material.as_ref().unwrap();
    assert!(m.aligned);
    assert_eq!(m.records, vec![(11, 17)], "only the new record is read");
    assert!(m.removed.is_empty());
}

#[devkit::test]
fn a_restart_inside_a_material_reads_on_from_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input");
    std::fs::write(&path, b"one\ntwo\nthree\n").unwrap();
    let acquired = reader(&path).poll(NOW, &Value::Null).unwrap();
    let m = acquired.material.as_ref().unwrap();
    let first = (m.cursor_at)(4).unwrap();
    let mut restarted = reader(&path);
    assert!(
        restarted
            .restore(&first, stored(&acquired, &first))
            .unwrap()
    );
    restarted.restored().unwrap();
    let next = restarted.poll(NOW, &first).unwrap();
    let next = next.material.unwrap();
    assert_ne!(next.id, m.id);
    assert_eq!(next.previous_part, Some(m.id));
    assert_eq!(next.manifest.file_offset, Some(4));
    assert_eq!(next.records, vec![(0, 4), (4, 10)]);
}

/// Once its final cursor is admitted the reader keeps none of the material's
/// bytes, without waiting for another poll. A file read to its end is not
/// polled again while it stays unchanged, so bytes kept until the next poll
/// stayed for the life of the daemon, one part for every such binding.
#[devkit::test]
fn an_admitted_material_is_released_without_another_poll() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input");
    std::fs::write(&path, b"alpha\nbeta\n").unwrap();
    let mut reader = reader(&path);
    let acquired = reader.poll(NOW, &Value::Null).unwrap();
    let m = acquired.material.as_ref().unwrap();
    let partial = (m.cursor_at)(6).unwrap();
    let end = (m.cursor_at)(11).unwrap();
    let kept: Box<dyn Fn() -> bool> = match m.stored.as_ref().unwrap() {
        StoredBytes::FramedMemory(bytes) => {
            let bytes = Arc::downgrade(bytes);
            Box::new(move || bytes.upgrade().is_some())
        }
        StoredBytes::FramedFile(file) => {
            let file = Arc::downgrade(file);
            Box::new(move || file.upgrade().is_some())
        }
        _ => panic!("an appended file holds framed bytes"),
    };
    drop(acquired);
    assert!(kept(), "the material is held until it is admitted");
    reader.committed(&partial).unwrap();
    assert!(kept(), "a cursor short of the end keeps the material");
    reader.committed(&end).unwrap();
    assert!(!kept(), "the admitted material's bytes are released");
}

/// Entries begin with `- ` at the start of a line; a line without it
/// continues the entry before it. The last entry runs to the last complete
/// line.
fn entries(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    let mut starts: Vec<usize> = Vec::new();
    if bytes.starts_with(b"- ") {
        starts.push(0);
    }
    starts.extend(
        bytes
            .windows(3)
            .enumerate()
            .filter(|(_, w)| w == b"\n- ")
            .map(|(i, _)| i + 1),
    );
    let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
    let mut out: Vec<(usize, usize)> = starts.windows(2).map(|w| (w[0], w[1])).collect();
    match starts.last() {
        Some(&last) if complete > last => {
            out.push((last, complete));
            (out, complete)
        }
        Some(&last) => (out, last),
        None => (out, complete),
    }
}

fn entry_reader(path: &Path) -> Box<dyn Reader> {
    crate::binding::appended(AppendFile {
        path: path.to_owned(),
        host: "h".into(),
        framer: Framer::incremental_with_growing_tail(entries),
    })
    .into_polled()
    .unwrap()
}

fn texts(acquired: &Acquired) -> Vec<String> {
    let m = acquired.material.as_ref().unwrap();
    m.records
        .iter()
        .map(|&(s, e)| {
            String::from_utf8(m.record_bytes().record(s, e).unwrap().into_owned()).unwrap()
        })
        .collect()
}

fn end(acquired: &Acquired) -> Value {
    let m = acquired.material.as_ref().unwrap();
    (m.cursor_at)(m.records.last().unwrap().1).unwrap()
}

fn append(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

#[devkit::test]
fn a_last_record_that_grows_is_read_again_and_replaces_its_reading() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    std::fs::write(&path, b"- one\n- two\n").unwrap();
    let mut reader = entry_reader(&path);
    let first = reader.poll(NOW, &Value::Null).unwrap();
    assert_eq!(texts(&first), ["- one\n", "- two\n"]);
    let first_id = first.material.as_ref().unwrap().id;
    let after_first = end(&first);
    assert_eq!(
        after_first["offset"], 6,
        "resting at the last entry's start"
    );
    assert!(reader.poll(NOW, &after_first).unwrap().material.is_none());

    // A continuation line: the entry is read whole again, and the shorter
    // reading is removed.
    append(&path, b"  more\n");
    let second = reader.poll(NOW, &after_first).unwrap();
    assert_eq!(texts(&second), ["- two\n  more\n"]);
    let m = second.material.as_ref().unwrap();
    assert_eq!(second.revision, RevisionChange::Appended);
    assert_eq!(m.manifest.file_offset, Some(6));
    assert_eq!(
        m.removed,
        vec![RecordLocation {
            material: first_id,
            record_offset: 6
        }]
    );
    let second_id = m.id;
    let after_second = end(&second);

    // A line still being written is not part of any entry yet.
    append(&path, b"- thr");
    let waiting = reader.poll(NOW, &after_second).unwrap();
    assert!(waiting.material.is_none());
    append(&path, b"ee\n");
    let third = reader.poll(NOW, &waiting.cursor_without_material).unwrap();
    assert_eq!(
        texts(&third),
        ["- three\n"],
        "the unchanged entry is not read again"
    );
    let m = third.material.as_ref().unwrap();
    assert!(m.removed.is_empty());
    assert_eq!(m.manifest.file_offset, Some(19));
    let third_id = m.id;
    let after_third = end(&third);
    assert!(reader.poll(NOW, &after_third).unwrap().material.is_none());

    // After a restart the stored parts are remembered without the reading
    // that was replaced: a rewrite dropping the first entry removes exactly
    // that entry, and the last entry keeps the place it was read at.
    let mut restarted = entry_reader(&path);
    for (part, cursor) in [
        (&third, &after_third),
        (&second, &after_second),
        (&first, &after_first),
    ] {
        assert!(
            restarted
                .restore(&after_third, stored(part, cursor))
                .unwrap()
        );
    }
    restarted.restored().unwrap();
    assert!(
        restarted
            .poll(NOW, &after_third)
            .unwrap()
            .material
            .is_none()
    );
    std::fs::write(&path, b"- two\n  more\n- three\n").unwrap();
    let rewritten = restarted.poll(NOW, &after_third).unwrap();
    let m = rewritten.material.as_ref().unwrap();
    assert!(m.aligned);
    assert!(
        m.records.is_empty(),
        "every remaining entry was read before"
    );
    assert_eq!(
        m.removed,
        vec![RecordLocation {
            material: first_id,
            record_offset: 0
        }]
    );
    let resting = (m.cursor_at)(21).unwrap();
    assert_eq!(resting["offset"], 13);
    assert_eq!(
        resting["open_record"]["material"],
        serde_json::json!(third_id)
    );
    assert_eq!(resting["open_record"]["record_offset"], 0);
    let _ = second_id;
}

/// The entry the cursor rests at is deleted in place: the file is read as a
/// new revision, and that entry's reading is removed.
#[devkit::test]
fn a_last_record_deleted_in_place_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    std::fs::write(&path, b"- one\n- two\n").unwrap();
    let mut reader = entry_reader(&path);
    let first = reader.poll(NOW, &Value::Null).unwrap();
    let first_id = first.material.as_ref().unwrap().id;
    let after_first = end(&first);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(6)
        .unwrap();
    let shortened = reader.poll(NOW, &after_first).unwrap();
    let m = shortened.material.as_ref().unwrap();
    assert_eq!(shortened.revision, RevisionChange::Rewritten);
    assert!(m.records.is_empty());
    assert_eq!(
        m.removed,
        vec![RecordLocation {
            material: first_id,
            record_offset: 6
        }]
    );
}
