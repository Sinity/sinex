use super::*;
use serde_json::json;

#[test]
fn explicit_references_keep_order_and_exclude_query_text() {
    let rows: Rows =
        serde_json::from_value(json!({"references":["sinex:ev/second","sinex:ev/first"]})).unwrap();
    rows.validate().unwrap();
    assert_eq!(
        rows.references.as_deref(),
        Some(["sinex:ev/second".to_owned(), "sinex:ev/first".to_owned()].as_slice())
    );
    let both: Rows =
        serde_json::from_value(json!({"selection":"events", "references":["sinex:ev/first"]}))
            .unwrap();
    assert_eq!(both.validate().unwrap_err().kind, FailureKind::BadRequest);
}

#[test]
fn full_reads_do_not_silently_ignore_trace_paging_options() {
    let full: Rows = serde_json::from_value(
        json!({"selection":"events", "steps":[{"verb":"read", "cursor":"page"}]}),
    )
    .unwrap();
    assert_eq!(full.validate().unwrap_err().kind, FailureKind::BadRequest);
    for option in [
        json!({"verb":"read","depth":0}),
        json!({"verb":"read","direction":"down"}),
    ] {
        let read: Rows =
            serde_json::from_value(json!({"selection":"events","steps":[option]})).unwrap();
        assert_eq!(read.validate().unwrap_err().kind, FailureKind::BadRequest);
    }
    let trace: Rows = serde_json::from_value(json!({"selection":"events", "steps":[{"verb":"read", "view":"trace", "cursor":"page", "page_size":2}]})).unwrap();
    trace.validate().unwrap();
}

#[test]
fn a_moment_note_needs_text_but_no_selection() {
    let note: Rows = serde_json::from_value(json!({"steps":[{"verb":"note","text":""}]})).unwrap();
    note.validate().unwrap();
    let selected: Rows = serde_json::from_value(
        json!({"selection":"events","steps":[{"verb":"note","text":"synthetic"}]}),
    )
    .unwrap();
    assert_eq!(
        selected.validate().unwrap_err().kind,
        FailureKind::BadRequest
    );
    assert!(serde_json::from_value::<Rows>(json!({"steps":[{"verb":"note"}]})).is_err());
}

#[test]
fn recall_needs_no_selection_and_stands_alone_on_its_line() {
    for line in [
        json!({"steps":[{"verb":"recall"}]}),
        json!({"selection":"yesterday","steps":[{"verb":"recall"}]}),
        json!({"selection":"latest","steps":[{"verb":"recall","cwd":"/src/tide"}]}),
    ] {
        serde_json::from_value::<Rows>(line.clone())
            .unwrap()
            .validate()
            .unwrap_or_else(|error| panic!("{line}: {error:?}"));
    }
    for line in [
        json!({"selection":"yesterday","steps":[{"verb":"recall"},{"verb":"read"}]}),
        json!({"references":["sinex:ev/first"],"steps":[{"verb":"recall"}]}),
        json!({"selection":"yesterday","steps":[{"verb":"recall"}],"accepted":"01900000-0000-7000-8000-000000000001"}),
    ] {
        let rows: Rows = serde_json::from_value(line.clone()).unwrap();
        assert_eq!(
            rows.validate().unwrap_err().kind,
            FailureKind::BadRequest,
            "{line}"
        );
    }
}

#[test]
fn trace_tree_draws_rows_under_their_links() {
    let rows = [
        json!({"id":"r","direction":"root","depth":0,"event_type":"example.root","state":"live","parents":["a","b"]}),
        json!({"id":"a","direction":"up","depth":1,"event_type":"example.a","state":"archived","parents":["c"]}),
        json!({"id":"b","direction":"up","depth":1,"event_type":"example.b","state":"live","parents":["c"]}),
        json!({"id":"c","direction":"up","depth":2,"event_type":"example.c","state":"tombstoned"}),
        json!({"id":"d","direction":"down","depth":1,"event_type":"example.d","state":"live","parents":["r"]}),
    ];
    let tree = trace_tree(&rows).unwrap();
    assert!(trace_tree(&[json!({"direction":"sideways","depth":1,"id":"x"})]).is_err());
    assert!(trace_tree(&[json!({"direction":"root","depth":0})]).is_err());
    let lines: Vec<_> = tree.lines().collect();
    assert_eq!(lines.len(), 5);
    for (line, prefix) in lines
        .iter()
        .zip(["root r ", "  ↑ a ", "    ↑ c ", "  ↑ b ", "  ↓ d "])
    {
        assert!(line.starts_with(prefix), "{tree}");
    }
    assert!(lines[2].contains("tombstoned"));
    assert!(lines[3].contains("c"));
}
