use super::ReadMark;

#[devkit::test]
fn a_read_mark_covers_its_inputs_until_something_is_archived_or_tombstoned() {
    let read = ReadMark {
        changes: 7,
        tombstoned: 3,
    };
    assert!(read.covers(read));
    // A mark taken while a later reader had already seen more stays valid.
    assert!(read.covers(ReadMark {
        changes: 6,
        tombstoned: 3,
    }));
    assert!(!read.covers(ReadMark { changes: 8, ..read }));
    // A tombstone alone counts: it can arrive without a new archive change.
    assert!(!read.covers(ReadMark {
        tombstoned: 4,
        ..read
    }));
}
