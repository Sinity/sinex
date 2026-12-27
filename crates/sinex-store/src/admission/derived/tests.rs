use super::{DerivedScope, ReadMark};
use serde_json::json;

#[devkit::test]
fn computed_outputs_require_the_read_mark() {
    for mut scope in [
        json!({"keys": {"position": 0, "keys": [], "read": {"changes": 0, "tombstoned": 0}}}),
        json!({"position": {"inputs": [], "position": 0, "read": {"changes": 0, "tombstoned": 0}}}),
    ] {
        let parsed: DerivedScope = serde_json::from_value(scope.clone()).unwrap();
        assert_eq!(parsed.to_value(), scope);

        scope
            .as_object_mut()
            .unwrap()
            .values_mut()
            .next()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("read");
        assert!(serde_json::from_value::<DerivedScope>(scope).is_err());
    }

    assert!(serde_json::from_value::<DerivedScope>(json!({"recompute": {"keys": []}})).is_ok());
}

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
