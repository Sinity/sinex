use super::*;
use serde_json::json;

#[devkit::test]
fn a_message_keeps_its_ids_and_unsent_state() {
    let row = json!({"_rowid": 1, "uid": "mid.$synthetic1", "thread_id": "100", "timestamp": 1_700_000_000_123i64,
        "author": "200", "text": "hello", "thread_name": null,
        "data": "{\"text\": \"hello\", \"unsent\": true, \"reply_to_id\": null}"});
    let out = MessengerSqliteParser
        .parse(
            row.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let m = &out[0];
    assert_eq!(m.message_id.as_deref(), Some("mid.$synthetic1"));
    assert_eq!((m.thread.as_str(), m.sender.as_str()), ("100", "200"));
    assert_eq!(
        m.sent_at,
        sinex_model::Timestamp::from_unix_ns(1_700_000_000_123_000_000).unwrap()
    );
    assert!(m.unsent);
    assert_eq!(m.unsent_at, None, "the row gives no time for it");
    assert_eq!(
        sinex_model::EventPayload::evaluate(m, sinex_model::Class::Open)
            .unwrap()
            .record_state,
        sinex_model::RecordState::Removed
    );
    assert_eq!(m.text.as_deref(), Some("hello"));
}

#[devkit::test]
fn the_driver_reads_messages_with_their_thread_names() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("messenger.sqlite");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE threads (uid TEXT PRIMARY KEY, message_count INTEGER, last_message_timestamp INTEGER, data JSON, name TEXT);
         CREATE TABLE messages (uid TEXT PRIMARY KEY, thread_id TEXT, timestamp INTEGER, data JSON, author TEXT, text TEXT);
         INSERT INTO threads VALUES ('100', 1, 1700000000123, '{}', 'Book club');
         INSERT INTO messages VALUES ('mid.1', '100', 1700000000123, '{\"unsent\": false}', '200', 'hello');",
    )
    .unwrap();
    drop(db);
    let mut state = sinex_source_core::drivers::sqlite_rows::RowState::default();
    let acquired = TABLE
        .at(path, "h".into())
        .poll(sinex_model::Timestamp::now, &Value::Null, &mut state)
        .unwrap();
    let material = acquired.material.unwrap();
    assert_eq!(material.records.len(), 1);
    let (start, end) = material.records[0];
    let raw = material.record_bytes().record(start, end).unwrap();
    let row: Map<String, Value> = serde_json::from_slice(&raw).unwrap();
    let out = MessengerSqliteParser
        .parse(&row, &sinex_source_core::RecordContext::none())
        .unwrap();
    assert_eq!(out[0].thread_name.as_deref(), Some("Book club"));
}

/// The store as readings would leave it: one poll's rows read through the
/// driver and parser, each reading replacing the live one with its key.
struct Live {
    cursor: Value,
    state: sinex_source_core::drivers::sqlite_rows::RowState,
    /// Identity key to the live reading's message ID and text.
    by_key: std::collections::BTreeMap<String, (String, Option<String>)>,
}

impl Live {
    fn poll(&mut self, path: &std::path::Path) -> usize {
        use sinex_model::{ReadingOrder, RecordOutcome};
        use std::os::unix::fs::FileExt;
        let read = TABLE
            .at(path.to_owned(), "h".into())
            .poll(sinex_model::Timestamp::now, &self.cursor, &mut self.state)
            .unwrap();
        let Some(material) = read.material else {
            self.cursor = read.cursor_without_material;
            return 0;
        };
        let Some(sinex_source_core::drivers::StoredBytes::FramedFile(file)) = &material.stored
        else {
            panic!("rows use staged bytes")
        };
        let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
        file.read_exact_at(&mut bytes, 0).unwrap();
        let chunks = sinex_source_core::drain(
            &Stateless(MessengerSqliteParser),
            sinex_source_core::DrainInput {
                manifest: &material.manifest,
                source: SPEC.name,
                class: sinex_model::Class::Open,
                material: material.id,
                bytes: bytes.as_slice().into(),
                records: &material.records,
                carry: Value::Null,
                reading_order: &|offset| ReadingOrder(offset as i64),
                limits: sinex_source_core::Limits::default(),
            },
        )
        .unwrap();
        let mut read = 0;
        for outcome in chunks.iter().flat_map(|chunk| &chunk.outcomes) {
            let RecordOutcome::Events { events, .. } = outcome else {
                panic!("{outcome:?}")
            };
            for event in events {
                let message: ConversationMessage =
                    serde_json::from_value(event.payload.clone()).unwrap();
                self.by_key.insert(
                    event.equivalence_key.clone().expect("a keyed message").0,
                    (message.message_id.unwrap(), message.text),
                );
                read += 1;
            }
        }
        self.cursor = (material.cursor_at)(bytes.len()).unwrap();
        read
    }

    fn messages(&self) -> Vec<(&str, Option<&str>)> {
        let mut messages: Vec<_> = self
            .by_key
            .values()
            .map(|(id, text)| (id.as_str(), text.as_deref()))
            .collect();
        messages.sort();
        messages
    }
}

/// Two messages one sender sent to one thread in the same millisecond have
/// different service IDs and stay two records, through a restart; a changed
/// row replaces only the reading of its own message.
#[devkit::test]
fn messages_in_the_same_millisecond_are_identified_by_their_service_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("messenger.sqlite");
    let database = rusqlite::Connection::open(&path).unwrap();
    database
        .execute_batch(
            "CREATE TABLE threads (uid TEXT PRIMARY KEY, name TEXT);
             CREATE TABLE messages (uid TEXT PRIMARY KEY, thread_id TEXT, timestamp INTEGER, author TEXT, text TEXT, data TEXT);
             INSERT INTO threads VALUES ('100', 'synthetic thread');
             INSERT INTO messages VALUES ('mid.$first', '100', 1700000000123, '200', 'one', '{}');
             INSERT INTO messages VALUES ('mid.$second', '100', 1700000000123, '200', 'two', '{}');",
        )
        .unwrap();
    let mut live = Live {
        cursor: Value::Null,
        state: Default::default(),
        by_key: Default::default(),
    };
    assert_eq!(live.poll(&path), 2);
    assert_eq!(
        live.messages(),
        [("mid.$first", Some("one")), ("mid.$second", Some("two"))]
    );
    // A restarted reader reads every row again: the same two records.
    live.state = Default::default();
    assert_eq!(live.poll(&path), 2);
    assert_eq!(live.by_key.len(), 2);
    // One row changes: its message's reading is replaced, the other stands.
    database
        .execute_batch("UPDATE messages SET text = 'one, edited' WHERE uid = 'mid.$first'")
        .unwrap();
    live.state = Default::default();
    live.poll(&path);
    assert_eq!(
        live.messages(),
        [
            ("mid.$first", Some("one, edited")),
            ("mid.$second", Some("two"))
        ]
    );
}
