//! Golden cases: real input shapes and their expected readings, as data.
//!
//! Each case is a directory `tests/sources/golden/<parser>/<case>/` at the crate
//! root holding:
//! - `input`: the material's bytes, exactly as the source stores them;
//! - `manifest.json` (optional): the material's manifest, for parsers that
//!   read a path or an archive member;
//! - `expected.json`: one entry per framed record, its events or its failure.
//!
//! The input is framed with the source's own framer and read through the
//! drain, the same path a backfill or a replay takes. Expectations are authored
//! independently of the parser and the harness only reads them.
use serde_json::{Value, json};
use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
use sinex_source_core::{DrainInput, Limits};
use std::path::Path;

#[path = "../sources/cases.rs"]
mod cases;
use cases::{HOST, cases_root, entries, manifest_of};

fn render(outcome: &RecordOutcome) -> Value {
    match outcome {
        RecordOutcome::Events { location, events } => json!({
            "record_offset": location.map(|l| l.record_offset),
            "events": events.iter().map(|e| json!({
                "type": e.event_type,
                "ts": e.ts_orig.at,
                "time": format!("{:?}", e.ts_orig.accuracy.quality),
                "key": e.equivalence_key.as_ref().map(|k| k.0.clone()),
                "state": format!("{:?}", e.record_state),
                "payload": e.payload,
            })).collect::<Vec<_>>(),
        }),
        RecordOutcome::Failure { location, reason } => json!({
            "record_offset": location.record_offset,
            "failure": reason,
        }),
    }
}

fn run_case(
    parser: &str,
    dir: &Path,
    manifest: &sinex_model::Manifest,
) -> (Value, sinex_model::Accounting) {
    let binding = sinex_sources::sources::binding_for_parser(parser, HOST)
        .unwrap_or_else(|| panic!("no source reads with parser {parser}"));
    let source = sinex_sources::sources::source_for(&binding).expect("source");
    let bytes = std::fs::read(dir.join("input")).expect("case input");
    let (records, _covered) = source.spec().framer.frame(&bytes);
    struct Fragmented<R>(R);
    impl<R: std::io::Read> std::io::Read for Fragmented<R> {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            let n = out.len().min(7);
            self.0.read(&mut out[..n])
        }
    }
    let streamed = source
        .spec()
        .framer
        .ranges(&mut Fragmented(std::io::Cursor::new(&bytes)))
        .expect("reader framing");
    assert_eq!(
        streamed,
        records,
        "reader framing: {parser}, {}",
        dir.display()
    );
    let order = |record_offset: usize| ReadingOrder(record_offset as i64);
    let chunks = source
        .drain(DrainInput {
            source: source.spec().name,
            class: source.spec().class,
            material: MaterialId::new(),
            bytes: bytes.as_slice().into(),
            records: &records,
            carry: Value::Null,
            reading_order: &order,
            limits: Limits::default(),
            manifest,
        })
        .expect("drain");
    let mut totals = sinex_model::Accounting {
        framed: records.len() as u64,
        ..Default::default()
    };
    for chunk in &chunks {
        totals.records(&chunk.outcomes);
        totals.readings += chunk.events as u64;
    }
    (
        Value::Array(
            chunks
                .iter()
                .flat_map(|c| c.outcomes.iter().map(render))
                .collect(),
        ),
        totals,
    )
}

// JSON groups repeated values by name. Export writes one field per value
// and uses a length prefix for multiline text as well as binary data.
fn journal_export(line: &str) -> Vec<u8> {
    let mut entry = Vec::new();
    if !line.is_empty() {
        let fields: serde_json::Map<String, Value> = serde_json::from_str(line).unwrap();
        for (name, value) in fields {
            let values = match value {
                Value::Array(items) if !items.iter().all(Value::is_u64) => items,
                one => vec![one],
            };
            for value in values {
                let bytes: Vec<u8> = match value {
                    Value::String(text) => text.into_bytes(),
                    bytes => serde_json::from_value(bytes).unwrap(),
                };
                entry.extend(name.as_bytes());
                if std::str::from_utf8(&bytes)
                    .is_ok_and(|s| s.chars().all(|c| c == '\t' || !c.is_control()))
                {
                    entry.push(b'=');
                } else {
                    entry.push(b'\n');
                    entry.extend((bytes.len() as u64).to_le_bytes());
                }
                entry.extend(bytes);
                entry.push(b'\n');
            }
        }
    }
    entry.push(b'\n');
    entry
}

#[devkit::test]
fn journal_fixture_frames_each_occurrence_including_embedded_line_breaks() {
    let row = json!({"FIELD":["a\tb", "x\n\ny", [0,255], [3,0]]});
    assert_eq!(
        journal_export(&row.to_string()),
        b"FIELD=a\tb\nFIELD\n\x04\0\0\0\0\0\0\0x\n\ny\nFIELD\n\x02\0\0\0\0\0\0\0\0\xff\nFIELD\n\x02\0\0\0\0\0\0\0\x03\0\n\n"
    );
}

#[devkit::test]
fn native_capture_preserves_the_golden_readings_at_their_new_byte_offsets() {
    use sinex_source_core::Reader;
    use sinex_source_core::drivers::live_stream::{LiveStream, SpoolWriter};
    for parser in ["journald-json", "hyprland-socket2"] {
        let binding = sinex_sources::sources::binding_for_parser(parser, HOST).unwrap();
        let source = sinex_sources::sources::source_for(&binding).unwrap();
        for case in entries(&cases_root().join(parser)).unwrap() {
            let dir = case.path();
            let spool = tempfile::tempdir().unwrap();
            let mut writer = SpoolWriter::open(
                sinex_model::Timestamp::now,
                spool.path(),
                Default::default(),
            )
            .unwrap();
            let mut expected: Vec<Value> =
                serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
            // The authored examples omit host metadata. Compare both encodings
            // with the capture host present and no session identifier.
            let mut manifest = manifest_of(&dir);
            manifest.details.insert("host".into(), json!(HOST));
            for record in &mut expected {
                for event in record["events"].as_array_mut().unwrap() {
                    if matches!(
                        event["type"].as_str(),
                        Some("window.focused" | "workspace.switched")
                    ) {
                        event["payload"]["host"] = json!(HOST);
                        event["payload"]["scope"] = json!(r#"["golden-host",null]"#);
                    }
                }
            }
            let (wrapped, _) = run_case(parser, &dir, &manifest);
            assert_eq!(wrapped.as_array().unwrap(), &expected, "{}", dir.display());
            // This synthetic JSON fixture spells printable ASCII as byte
            // values. Journal export has no memory of that JSON encoding.
            if dir.ends_with("journald-json/byte-array-field") {
                let field = &mut expected[0]["events"][0]["payload"]["fields"]["CUSTOM_FIELD"];
                assert_eq!(*field, json!([104, 101, 108, 108, 111]));
                *field = json!("hello");
            }
            let mut offset = 0;
            for (i, row) in std::fs::read_to_string(dir.join("input"))
                .unwrap()
                .lines()
                .enumerate()
            {
                let record: Value = serde_json::from_str(row).unwrap();
                let ns = record["received_ns"].as_str().unwrap().parse().unwrap();
                let line = record["line"].as_str().unwrap();
                let bytes = if parser == "journald-json" {
                    journal_export(line)
                } else {
                    format!("{line}\n").into_bytes()
                };
                expected[i]["record_offset"] = json!(offset);
                writer
                    .append(sinex_model::Timestamp::from_unix_ns(ns).unwrap(), &bytes)
                    .unwrap();
                offset += bytes.len();
            }
            writer.sync().unwrap();
            let input = sinex_model::InputRef {
                kind: "stream".into(),
                locator: parser.into(),
                host: HOST.into(),
            };
            let material = LiveStream::new(spool.path().to_owned(), input)
                .poll(sinex_model::Timestamp::now, &Value::Null)
                .unwrap()
                .material
                .unwrap();
            assert_eq!(material.manifest.detail("host"), manifest.detail("host"));
            assert_eq!(
                material.manifest.detail("session"),
                manifest.detail("session")
            );
            let chunks = source
                .drain(DrainInput {
                    source: source.spec().name,
                    class: source.spec().class,
                    material: material.id,
                    bytes: material.record_bytes(),
                    records: &material.records,
                    carry: Value::Null,
                    reading_order: &|at| ReadingOrder(at as i64),
                    limits: Limits::default(),
                    manifest: &material.manifest,
                })
                .unwrap();
            let got: Vec<_> = chunks
                .iter()
                .flat_map(|c| c.outcomes.iter().map(render))
                .collect();
            assert_eq!(got, expected, "{}", dir.display());
        }
    }
}

#[devkit::test]
fn golden_cases() {
    check_cases(&cases_root()).unwrap();
}

#[devkit::test]
fn an_incorrect_authored_reading_fails_without_rewriting_the_example() {
    let scratch = tempfile::tempdir().unwrap();
    let case = "zsh-extended-history/plain-line";
    let dir = scratch.path().join(case);
    std::fs::create_dir_all(&dir).unwrap();
    let original = cases_root().join(case);
    std::fs::copy(original.join("input"), dir.join("input")).unwrap();
    let mut expected: Value =
        serde_json::from_slice(&std::fs::read(original.join("expected.json")).unwrap()).unwrap();
    expected[0]["events"][0]["payload"]["command"] = json!("a different command");
    let changed = serde_json::to_vec(&expected).unwrap();
    std::fs::write(dir.join("expected.json"), &changed).unwrap();
    assert!(check_cases(scratch.path()).unwrap_err().contains(case));
    assert_eq!(std::fs::read(dir.join("expected.json")).unwrap(), changed);
}

fn check_cases(root: &Path) -> Result<(), String> {
    let mut failures = Vec::new();
    let mut ran = 0;
    let mut parsers = entries(root).expect("golden case directory is readable");
    parsers.sort_by_key(|e| e.file_name());
    for parser in parsers {
        let name = parser.file_name().to_string_lossy().into_owned();
        let mut cases = entries(&parser.path()).expect("parser cases are readable");
        cases.sort_by_key(|e| e.file_name());
        for case in cases {
            ran += 1;
            let dir = case.path();
            for check in [record_offsets_read_back, a_bad_record_fails_alone] {
                if let Err(e) = check(&name, &dir) {
                    failures.push(format!(
                        "{name}/{}: {e}",
                        case.file_name().to_string_lossy()
                    ));
                }
            }
            let (got, totals) = run_case(&name, &dir, &manifest_of(&dir));
            let expected_path = dir.join("expected.json");
            let expected: Value = serde_json::from_slice(
                &std::fs::read(&expected_path)
                    .unwrap_or_else(|_| panic!("{} has no expected.json", dir.display())),
            )
            .unwrap();
            // The authored ledger distinguishes a record making two
            // readings from two records, and a header from a failed read.
            let records = expected.as_array().unwrap();
            let counts = records
                .iter()
                .filter_map(|row| row["events"].as_array().map(Vec::len));
            let read = counts.clone().filter(|n| *n > 0).count();
            let headers = counts.clone().filter(|n| *n == 0).count();
            assert_eq!(
                (
                    totals.framed,
                    totals.read,
                    totals.headers,
                    totals.failures,
                    totals.readings
                ),
                (
                    records.len() as u64,
                    read as u64,
                    headers as u64,
                    (records.len() - read - headers) as u64,
                    counts.sum::<usize>() as u64
                ),
                "accounting: {}",
                dir.display()
            );
            if failure_kinds(&got, &expected) != expected {
                failures.push(format!(
                    "{name}/{}: expected\n{}\ngot\n{}",
                    case.file_name().to_string_lossy(),
                    serde_json::to_string_pretty(&expected).unwrap(),
                    serde_json::to_string_pretty(&got).unwrap()
                ));
            }
        }
    }
    assert!(ran > 0, "no golden cases found");
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{} of {ran} golden cases differ:\n{}",
            failures.len(),
            failures.join("\n\n")
        ))
    }
}

/// `got` with each failure written as its product reason when `expected`
/// names that reason. A reason built from a library error reads
/// "reason: cause"; the cause's wording belongs to the library, so a golden
/// pins the reason Sinex reports and leaves the cause out.
fn failure_kinds(got: &Value, expected: &Value) -> Value {
    let mut got = got.clone();
    if let (Some(got), Some(expected)) = (got.as_array_mut(), expected.as_array()) {
        for (got, expected) in got.iter_mut().zip(expected) {
            if let (Some(Value::String(reason)), Some(Value::String(kind))) =
                (got.get_mut("failure"), expected.get("failure"))
                && reason
                    .strip_prefix(kind.as_str())
                    .is_some_and(|cause| cause.starts_with(": "))
            {
                *reason = kind.clone();
            }
        }
    }
    got
}

#[devkit::test]
fn missing_or_empty_case_directories_fail() {
    let root = std::env::temp_dir().join(format!("golden-{}", uuid::Uuid::now_v7()));
    assert!(entries(&root).is_err());
    std::fs::create_dir(&root).unwrap();
    assert!(entries(&root).is_err());
    std::fs::remove_dir(root).unwrap();
}

/// The case input as stored and as the same text written differently: with
/// CRLF line ends, with a blank line after every line, and without its last
/// line end.
fn variants(bytes: &[u8]) -> Vec<(&'static str, Vec<u8>)> {
    let mut out = vec![("as stored", bytes.to_vec())];
    let lines: Vec<&[u8]> = bytes
        .split_inclusive(|b| *b == b'\n')
        .map(|l| l.strip_suffix(b"\n").unwrap_or(l))
        .map(|l| l.strip_suffix(b"\r").unwrap_or(l))
        .collect();
    let joined = |end: &[u8]| -> Vec<u8> {
        let mut text = Vec::new();
        for line in &lines {
            text.extend_from_slice(line);
            text.extend_from_slice(end);
        }
        text
    };
    out.push(("with CRLF line ends", joined(b"\r\n")));
    out.push(("with blank lines", joined(b"\n\n")));
    let mut unterminated = joined(b"\n");
    unterminated.pop();
    out.push(("without a last line end", unterminated));
    out
}

/// In each variant, the cited bytes with any required original line ending
/// must frame as exactly the cited range. Parsing those bytes with the
/// original carry (a CSV header, a span being merged) must give the same events.
fn record_offsets_read_back(parser: &str, dir: &Path) -> Result<(), String> {
    let binding = sinex_sources::sources::binding_for_parser(parser, HOST)
        .ok_or_else(|| format!("no source reads with parser {parser}"))?;
    let source = sinex_sources::sources::source_for(&binding).expect("source");
    let manifest = manifest_of(dir);
    let stored = std::fs::read(dir.join("input")).expect("case input");
    let read = |bytes: &[u8], records: &[(usize, usize)], carry: Value| {
        let order = |record_offset: usize| ReadingOrder(record_offset as i64);
        source
            .drain(DrainInput {
                source: source.spec().name,
                class: source.spec().class,
                material: MaterialId(uuid::Uuid::nil()),
                bytes: bytes.into(),
                records,
                carry,
                reading_order: &order,
                limits: Limits::default(),
                manifest: &manifest,
            })
            .expect("drain")
    };
    let events = |outcome: &RecordOutcome| match outcome {
        RecordOutcome::Events { events, .. } => events
            .iter()
            .map(|e| (e.event_type.clone(), e.payload.clone()))
            .collect(),
        RecordOutcome::Failure { .. } => Vec::new(),
    };
    for (variant, bytes) in variants(&stored) {
        let (records, _) = source.spec().framer.frame(&bytes);
        for outcome in read(&bytes, &records, Value::Null)
            .into_iter()
            .flat_map(|c| c.outcomes)
        {
            let RecordOutcome::Events {
                location: Some(location),
                events: readings,
            } = &outcome
            else {
                continue;
            };
            let record_offset = usize::try_from(location.record_offset).unwrap();
            let Some(&(start, end)) = records.iter().find(|(start, _)| *start == record_offset)
            else {
                return Err(format!(
                    "{variant}: record offset {record_offset} is not where a record starts"
                ));
            };
            let alone = &bytes[start..end];
            let framer = source.spec().framer;
            let (mut again, _) = framer.frame(alone);
            // A cast header is complete only at a newline. Keep the actual
            // terminator for framing, but never include it in the citation
            // or the bytes sent to the parser.
            if again.is_empty() {
                let suffix = &bytes[end..];
                let line_end = if suffix.starts_with(b"\r\n") {
                    2
                } else if suffix.starts_with(b"\n") {
                    1
                } else {
                    0
                };
                if line_end > 0 {
                    (again, _) = framer.frame(&bytes[start..end + line_end]);
                }
            }
            // A blank line in detected JSONL has no event citation. Alone
            // it can select CSV, which frames no record for that blank.
            if again.is_empty() && readings.is_empty() && alone.trim_ascii().is_empty() {
                continue;
            }
            if again != [(0, alone.len())] {
                return Err(format!(
                    "{variant}: the record at {record_offset} frames as {again:?} on its own"
                ));
            }
            // The state the parser carried into this record.
            let before: Vec<(usize, usize)> = records
                .iter()
                .copied()
                .filter(|(_, e)| *e <= start)
                .collect();
            let carry = read(&bytes, &before, Value::Null)
                .last()
                .map_or(Value::Null, |c| c.carry.clone());
            let reread: Vec<_> = read(alone, &again, carry)
                .iter()
                .flat_map(|c| &c.outcomes)
                .flat_map(events)
                .collect();
            if reread != events(&outcome) {
                return Err(format!(
                    "{variant}: the record at {record_offset} reads back as {reread:?}, not {:?}",
                    events(&outcome)
                ));
            }
        }
    }
    Ok(())
}

/// A bad record fails alone: a line of bytes no parser accepts, put between
/// the case's first and second records, is a record failure, and every other
/// record reads as before. Formats that do not frame such a line as a record
/// of its own (mail, where it joins the message before) are left out.
fn a_bad_record_fails_alone(parser: &str, dir: &Path) -> Result<(), String> {
    let binding = sinex_sources::sources::binding_for_parser(parser, HOST)
        .ok_or_else(|| format!("no source reads with parser {parser}"))?;
    let source = sinex_sources::sources::source_for(&binding).expect("source");
    let manifest = manifest_of(dir);
    let stored = std::fs::read(dir.join("input")).expect("case input");
    let (records, _) = source.spec().framer.frame(&stored);
    let Some(&(second, _)) = records.get(1) else {
        return Ok(());
    };
    let bad: &[u8] = b"\xff\xfe{ not a record\n";
    let mut bytes = stored[..second].to_vec();
    bytes.extend_from_slice(bad);
    bytes.extend_from_slice(&stored[second..]);
    let (with_bad, _) = source.spec().framer.frame(&bytes);
    if with_bad.len() != records.len() + 1 || !with_bad.contains(&(second, second + bad.len())) {
        return Ok(());
    }
    let read = |bytes: &[u8], records: &[(usize, usize)]| {
        let order = |record_offset: usize| ReadingOrder(record_offset as i64);
        source
            .drain(DrainInput {
                source: source.spec().name,
                class: source.spec().class,
                material: MaterialId(uuid::Uuid::nil()),
                bytes: bytes.into(),
                records,
                carry: Value::Null,
                reading_order: &order,
                limits: Limits::default(),
                manifest: &manifest,
            })
            .expect("drain")
            .into_iter()
            .flat_map(|c| c.outcomes)
            .map(|o| match o {
                RecordOutcome::Events { location, events } => (
                    location.map(|l| l.record_offset),
                    Ok(events
                        .into_iter()
                        .map(|e| (e.event_type, e.payload))
                        .collect::<Vec<_>>()),
                ),
                RecordOutcome::Failure { location, reason } => {
                    (Some(location.record_offset), Err(reason))
                }
            })
            .collect::<Vec<_>>()
    };
    let before = read(&stored, &records);
    let after = read(&bytes, &with_bad);
    let shift = |record_offset: Option<u64>| {
        record_offset.map(|a| {
            if a >= second as u64 {
                a + bad.len() as u64
            } else {
                a
            }
        })
    };
    let expected: Vec<_> = before.into_iter().map(|(a, o)| (shift(a), o)).collect();
    let (failed, rest): (Vec<_>, Vec<_>) = after
        .into_iter()
        .partition(|(a, _)| *a == Some(second as u64));
    if !matches!(failed.as_slice(), [(_, Err(_))]) {
        return Err(format!("the bad record read as {failed:?}"));
    }
    if rest != expected {
        return Err(format!(
            "a bad record changed its neighbours: {rest:?} instead of {expected:?}"
        ));
    }
    Ok(())
}
