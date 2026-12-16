use super::*;
use Edit::*;

#[devkit::test]
fn draft_preserves_citations_through_selection_paste_and_correction() {
    let time = |s| Timestamp::from_unix_secs(s).unwrap();
    let row = |n, editor, field, edit| EditRecord {
        at: time(n),
        editor,
        field,
        citation: n,
        edit,
    };
    let selected = |n, edit| row(n, "note", Field::Ordinary, edit);
    let events = [
        selected(0, Snapshot("before")),
        selected(1, Snapshot("red cat")),
        row(2, "elsewhere", Field::Ordinary, Insert("elsewhere")),
        row(3, "elsewhere", Field::Sensitive, Insert("excluded")),
        row(4, "elsewhere", Field::Unknown, Insert("unknown")),
        selected(5, Select(0..3)),
        selected(6, Paste(Some(("blue", 60)))),
        selected(7, Select(7..8)),
        selected(8, Insert("r")),
        selected(9, Select(4..4)),
        selected(10, Insert(" small")),
        selected(11, Uncertain),
        selected(12, Insert("unplaced")),
    ];
    let exact = recover("note", time(1)..time(11), &events).unwrap();
    assert_eq!(exact.text(), "blue small car");
    assert_eq!(exact.evidence, [1, 5, 6, 60, 7, 8, 9, 10]);
    assert_eq!(exact.uncertain, None);
    let partial = recover("note", time(1)..time(13), &events).unwrap();
    assert_eq!(partial.text(), exact.text());
    assert_eq!(partial.uncertain, Some(11));
    assert_eq!(recover("note", time(2)..time(6), &events), None);
}

#[devkit::test]
fn draft_never_invents_a_paste_or_splits_a_character() {
    let at = Timestamp::from_unix_secs(1).unwrap();
    let end = Timestamp::from_unix_secs(2).unwrap();
    let row = |citation, edit| EditRecord {
        at,
        editor: "note",
        field: Field::Ordinary,
        citation,
        edit,
    };
    for edit in [Paste(None), Select(1..2), Select(0..90), Uncertain] {
        let events = [
            row(1, Snapshot("é")),
            row(4, Select(2..2)),
            row(2, edit),
            row(3, Insert("x")),
        ];
        let partial = recover("note", at..end, &events).unwrap();
        assert_eq!(partial.text(), "é");
        assert_eq!(partial.uncertain, Some(2));
    }
}

#[devkit::test]
fn draft_stops_before_uncertain_fields_and_contradictory_snapshots() {
    let time = |s| Timestamp::from_unix_secs(s).unwrap();
    let row = |n, field, edit| EditRecord {
        at: time(n),
        editor: "note",
        field,
        citation: n,
        edit,
    };
    for (field, edit) in [
        (Field::Unknown, Insert("unknown")),
        (Field::Sensitive, Snapshot("excluded")),
        (Field::Ordinary, Snapshot("changed")),
    ] {
        let edits = [
            row(1, Field::Ordinary, Snapshot("known")),
            row(2, field, edit),
            row(3, Field::Ordinary, Select(0..1)),
            row(4, Field::Ordinary, Insert("x")),
            row(5, Field::Ordinary, Snapshot("later")),
        ];
        let partial = recover("note", time(0)..time(6), &edits).unwrap();
        assert_eq!(partial.text(), "known");
        assert_eq!(partial.coverage, time(1)..time(2));
        assert_eq!(partial.evidence, [1]);
        assert_eq!(partial.uncertain, Some(2));
    }
}
