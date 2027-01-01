use super::*;
use crate::sources::fields;
use serde_json::json;
use sinex_model::{Class, Timestamp};

const LOG: &[u8] = b"---\nid: logs.raw-log\n---\n\n- **2025-04-15 23:33:35** hello, world\n- **2025-04-15 23:34:10** another one\n  continued here\n- **2025-04-15 23:40:13** [mood] fine\n";

#[devkit::test]
fn entries_with_continuations() {
    let (records, covered) = frame_log(LOG);
    assert_eq!(records.len(), 3);
    assert_eq!(covered, LOG.len());
    let p = RawLogParser {
        zone: jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
    };
    let (a, b) = records[1];
    let out = p
        .parse(&&LOG[a..b], &sinex_source_core::RecordContext::none())
        .unwrap();
    assert_eq!(out[0].text, "another one\n  continued here");
    assert_eq!(
        out[0].written_at,
        fields::rfc3339("2025-04-15T21:34:10Z").ok()
    );
    let out = p
        .parse(
            &&b"- **SPECIAL:** [[note]].\n"[..],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(out[0].written_at, None);
    assert_eq!(out[0].label.as_deref(), Some("SPECIAL"));
    assert_eq!(out[0].text, "[[note]].");
    let out = p
        .parse(
            &&b"- **2025-08-18** a day\n"[..],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(
        (out[0].written_at, out[0].label.as_deref()),
        (None, Some("2025-08-18"))
    );
    let out = p
        .parse(
            &&b"- **2025-08-03:** a day\n"[..],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(out[0].label.as_deref(), Some("2025-08-03"));
    let out = p
        .parse(
            &&b"- **2025-07-30 21:57** minutes\n"[..],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(
        out[0].written_at,
        fields::rfc3339("2025-07-30T19:57:00Z").ok()
    );
}

#[devkit::test]
fn a_half_written_line_waits() {
    let cut = &LOG[..LOG.len() - 5];
    let (records, covered) = frame_log(cut);
    assert_eq!(records.len(), 2);
    assert!(covered < cut.len());
}

#[devkit::test]
fn steering_rows_take_their_tables_time() {
    let p = SteeringParser {
        table: "commitments",
    };
    let row = json!({"_rowid": 1, "id": "c1", "text": "x", "created_at": "2026-10-12T08:00:00+02:00",
        "status": "open", "forecast_p": 0.7});
    let out = p
        .parse(
            row.as_object().unwrap(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    use sinex_model::EventPayload;
    assert_eq!(
        out[0]
            .evaluate(sinex_model::Class::Open)
            .unwrap()
            .ts_orig
            .at,
        fields::rfc3339("2026-10-12T06:00:00Z").ok()
    );
    let wire = serde_json::to_value(&out[0]).unwrap();
    assert!(!wire["values"].as_object().unwrap().contains_key("_rowid"));
    let mut expected = row.clone();
    expected.as_object_mut().unwrap().remove("_rowid");
    assert_eq!(wire["values"], expected);
    assert!(steering("reviews").is_some());
    assert!(steering("nope").is_none());
    assert!(steering("").is_none());
    assert_eq!(
        STEERING
            .iter()
            .map(|s| s.parser_version)
            .collect::<Vec<_>>(),
        vec![3; 3]
    );
}

#[devkit::test]
fn each_steering_table_is_its_own_binding() {
    let settings = sinex_source_core::Settings {
        class: None,
        host: "h".into(),
        zone: None,
        options: Value::Null,
        export_date: None,
        inputs: Default::default(),
    };
    let planned = STEERING_FORMAT
        .plan(std::path::Path::new("/s.sqlite"), &settings)
        .unwrap();
    let mut names: Vec<&str> = planned.iter().map(|b| b.name.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), 3, "{names:?}");
    assert!(names.iter().any(|n| n.contains("#reviews@h")), "{names:?}");
}

#[devkit::test]
fn unknown_steering_shapes_are_accounted_without_losing_later_coordinates() {
    use sinex_model::{MaterialId, Origin, ReadingOrder, RecordLocation, RecordOutcome};
    use sinex_source_core::{DrainInput, Limits, Source};
    let bytes = b"{\"_rowid\":1,\"id\":\"c1\",\"status\":\"open\",\"text\":\"before\"}\n{\"_rowid\":2,\"id\":\"unknown\",\"future_column\":true}\n{\"_rowid\":3,\"id\":\"c3\",\"forecast_p\":null,\"text\":\"after\"}\n";
    let (records, covered) = sinex_source_core::drivers::append_file::lines(bytes);
    assert_eq!(covered, bytes.len());
    let material = MaterialId::new();
    let outputs = steering("commitments")
        .unwrap()
        .drain(DrainInput {
            source: "operator.steering",
            class: Class::Open,
            material,
            bytes: bytes.as_slice().into(),
            records: &records,
            carry: Value::Null,
            reading_order: &|at| ReadingOrder(at as i64),
            limits: Limits::default(),
            manifest: sinex_source_core::RecordContext::none().manifest,
        })
        .unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(
        (outputs[0].events, outputs[0].failures, outputs[0].end),
        (2, 1, bytes.len())
    );
    for (i, outcome) in outputs[0].outcomes.iter().enumerate() {
        let location = RecordLocation {
            material,
            record_offset: records[i].0 as u64,
        };
        match outcome {
            RecordOutcome::Failure {
                location: actual,
                reason,
            } => {
                assert_eq!(i, 1);
                assert_eq!(*actual, location);
                assert!(reason.contains("future_column"));
            }
            RecordOutcome::Events {
                location: actual,
                events,
            } => {
                assert_ne!(i, 1);
                assert_eq!(*actual, Some(location));
                assert_eq!(events.len(), 1);
                assert_eq!(
                    events[0].origin,
                    Origin::Record {
                        location,
                        output_index: 0
                    }
                );
                assert_eq!(
                    events[0].record_hash,
                    *blake3::hash(&bytes[records[i].0..records[i].1]).as_bytes()
                );
                assert_eq!(events[0].reading_order, ReadingOrder(records[i].0 as i64));
                assert!(
                    !events[0].payload["values"]
                        .as_object()
                        .unwrap()
                        .contains_key("_rowid")
                );
            }
        }
    }
}

/// The log as the store would show it after each read: the live entries by
/// where they were read, with removed readings taken out.
struct Log {
    reader: Box<dyn sinex_source_core::Reader>,
    cursor: Value,
    live: std::collections::BTreeMap<(sinex_model::MaterialId, u64), LogEntry>,
    materials: Vec<Vec<u8>>,
}

impl Log {
    fn open(path: &std::path::Path) -> Self {
        let settings = sinex_source_core::Settings {
            class: None,
            host: "h".into(),
            zone: Some("Europe/Warsaw".into()),
            options: Value::Null,
            export_date: None,
            inputs: Default::default(),
        };
        let binding = RAW_LOG_FORMAT.plan(path, &settings).unwrap().remove(0);
        Self {
            reader: (RAW_LOG_FORMAT.reader.unwrap())(sinex_model::Timestamp::now, &binding)
                .unwrap()
                .into_polled()
                .unwrap(),
            cursor: Value::Null,
            live: Default::default(),
            materials: Vec::new(),
        }
    }

    /// A restarted reader continuing from the committed cursor.
    fn restarted(self, path: &std::path::Path) -> Self {
        Self {
            reader: Self::open(path).reader,
            ..self
        }
    }

    fn poll(&mut self) {
        let read = self
            .reader
            .poll(sinex_model::Timestamp::now, &self.cursor)
            .unwrap();
        let Some(material) = read.material else {
            self.cursor = read.cursor_without_material;
            return;
        };
        let bytes = sinex_source_core::test_support::body(&material).to_vec();
        for removed in &material.removed {
            self.live
                .remove(&(removed.material, removed.record_offset))
                .expect("a removed reading was live");
        }
        let parser = RawLogParser {
            zone: jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        };
        for &(start, end) in &material.records {
            let entry = parser
                .parse(
                    &&bytes[start..end],
                    &sinex_source_core::RecordContext::none(),
                )
                .unwrap()
                .remove(0);
            self.live.insert((material.id, start as u64), entry);
        }
        self.cursor = (material.cursor_at)(bytes.len()).unwrap();
        self.materials.push(bytes);
    }

    fn entries(&self) -> Vec<(Option<Timestamp>, &str)> {
        let mut entries: Vec<_> = self
            .live
            .values()
            .map(|e| (e.written_at, e.text.as_str()))
            .collect();
        entries.sort();
        entries
    }
}

/// A line appended to the last entry after it was read belongs to that
/// entry: the entry is read again whole, once, with its own time.
#[devkit::test]
fn a_continuation_appended_after_the_last_entry_was_read_joins_it() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raw-log.md");
    std::fs::write(
        &path,
        "---\nid: logs.raw-log\n---\n\n- **2025-04-15 23:33:35** first line\n",
    )
    .unwrap();
    let append = |text: &str| {
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
    };
    let first_at = fields::rfc3339("2025-04-15T21:33:35Z").ok();
    let second_at = fields::rfc3339("2025-04-15T21:40:13Z").ok();
    let mut log = Log::open(&path);
    log.poll();
    assert_eq!(log.entries(), [(first_at, "first line")]);

    append("  second line\n");
    log.poll();
    assert_eq!(log.entries(), [(first_at, "first line\n  second line")]);
    log.poll();
    assert_eq!(log.entries().len(), 1, "an unchanged file reads nothing");

    append("- **2025-04-15 23:40:13** another entry\n");
    let mut log = log.restarted(&path);
    log.poll();
    assert_eq!(
        log.entries(),
        [
            (first_at, "first line\n  second line"),
            (second_at, "another entry")
        ]
    );
    log.poll();
    assert_eq!(log.entries().len(), 2);
    // Every byte of the file is in some stored material, the first reading
    // of the first entry included.
    assert_eq!(
        log.materials,
        [
            b"---\nid: logs.raw-log\n---\n\n- **2025-04-15 23:33:35** first line\n".to_vec(),
            b"- **2025-04-15 23:33:35** first line\n  second line\n".to_vec(),
            b"- **2025-04-15 23:40:13** another entry\n".to_vec(),
        ]
    );
}

#[devkit::test]
fn an_entry_in_the_repeated_hour_keeps_its_written_time_as_a_label() {
    let p = RawLogParser {
        zone: jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
    };
    let parse = |line: &[u8]| {
        p.parse(&line, &sinex_source_core::RecordContext::none())
            .unwrap()
            .remove(0)
    };
    // 02:30 happened twice on 2030-10-27 in Warsaw.
    let repeated = parse(b"- **2030-10-27 02:30:00** which one\n");
    assert_eq!(repeated.written_at, None);
    assert_eq!(repeated.label.as_deref(), Some("2030-10-27 02:30:00"));
    let after = parse(b"- **2030-10-27 03:30:00** after the change\n");
    assert_eq!(
        after.written_at,
        fields::rfc3339("2030-10-27T02:30:00Z").ok()
    );
    assert_eq!(after.label, None);
}
