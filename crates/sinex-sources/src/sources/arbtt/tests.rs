use super::*;

fn integer(v: i32) -> Vec<u8> {
    let mut out = vec![0];
    out.extend(v.to_be_bytes());
    out
}

fn big(v: u64) -> Vec<u8> {
    let digits: Vec<u8> = v
        .to_le_bytes()
        .into_iter()
        .rev()
        .skip_while(|b| *b == 0)
        .collect();
    let digits: Vec<u8> = digits.into_iter().rev().collect();
    let mut out = vec![1, 1];
    out.extend((digits.len() as u64).to_be_bytes());
    out.extend(digits);
    out
}

fn literal(s: &str) -> Vec<u8> {
    let mut out = vec![0];
    out.extend((s.chars().count() as u64).to_be_bytes());
    out.extend(s.as_bytes());
    out
}

fn sample(windows: &[(bool, Vec<u8>, Vec<u8>)], desktop: Vec<u8>) -> Vec<u8> {
    let mut out = vec![1];
    out.extend(integer(59_772)); // 2022-07-12
    out.extend(big(154_965_627_369)); // numerator
    out.extend(integer(5_000_000)); // denominator: 30993.125 s = 08:36:33.125
    out.extend(integer(60_000));
    out.push(3);
    out.extend((windows.len() as u64).to_be_bytes());
    for (active, t, p) in windows {
        out.push(u8::from(*active));
        out.extend(t);
        out.extend(p);
    }
    out.extend(integer(2_390));
    out.extend(desktop);
    out
}

#[devkit::test]
fn samples_decode_with_back_references_and_utc_times() {
    let mut file = MAGIC.to_vec();
    file.extend(sample(
        &[
            (false, literal("Program Manager"), literal("explorer.exe")),
            (true, literal("Ustawienia – Zażółć"), literal("app.exe")),
        ],
        literal(""),
    ));
    // The second sample refers back: title 3 and program 4 of the first.
    file.extend(sample(&[(true, vec![3], vec![4])], vec![5]));
    let (records, covered) = frame(&file);
    assert_eq!(records.len(), 2);
    assert_eq!(covered, file.len());
    let (a, b) = records[0];
    let (out, carry) = ArbttParser
        .parse(
            &&file[a..b],
            &vec![],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let s = &out[0];
    assert_eq!(
        s.sampled_at.unix_ns(),
        1_657_614_993_125_473_800,
        "2022-07-12T08:36:33.1254738Z"
    );
    assert_eq!((s.rate_ms, s.idle_ms), (60_000, 2_390));
    assert_eq!(s.active_title.as_deref(), Some("Ustawienia – Zażółć"));
    assert_eq!(s.desktop, None);
    let (a, b) = records[1];
    let (out, _) = ArbttParser
        .parse(
            &&file[a..b],
            &carry,
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(out[0].active_program.as_deref(), Some("app.exe"));
    assert_eq!(out[0].windows.len(), 1);
}

#[devkit::test]
fn a_cut_sample_waits_and_a_bad_reference_fails() {
    let mut file = MAGIC.to_vec();
    file.extend(sample(&[(true, literal("t"), literal("p"))], literal("")));
    let cut = &file[..file.len() - 3];
    let (records, covered) = frame(cut);
    assert!(records.is_empty());
    assert_eq!(covered, MAGIC.len());
    let one = sample(&[(true, vec![9], literal("p"))], literal(""));
    assert!(
        ArbttParser
            .parse(
                &one.as_slice(),
                &vec![],
                &sinex_source_core::RecordContext::none()
            )
            .is_err()
    );
}

#[devkit::test]
fn an_undecodable_sample_fails_with_the_rest_of_the_bytes() {
    let mut file = MAGIC.to_vec();
    file.extend(sample(&[(true, literal("t"), literal("p"))], literal("")));
    let first = file.len();
    let mut bad = sample(&[(true, literal("t"), literal("p"))], literal(""));
    bad[0] = 9;
    file.extend(bad);
    file.extend(sample(&[(true, literal("t"), literal("p"))], literal("")));
    let (records, covered) = frame(&file);
    assert_eq!(records, vec![(MAGIC.len(), first), (first, file.len())]);
    assert_eq!(covered, file.len());
    let error = ArbttParser
        .parse(
            &&file[first..],
            &vec![],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap_err();
    assert!(error.to_string().contains("sample tag 9"), "{error}");
}

type Reading = (usize, Result<Option<String>, String>);

/// What one poll of the file read: the stored bytes, and each record's file
/// offset with its sample's active title or its failure.
fn poll(
    path: &std::path::Path,
    cursor: &mut serde_json::Value,
    state: &mut sinex_source_core::drivers::append_file::AppendState,
    carry: &mut serde_json::Value,
) -> (Vec<u8>, Vec<Reading>) {
    use sinex_model::{ReadingOrder, RecordOutcome};
    use sinex_source_core::drivers::StoredBytes;
    let read = SPEC
        .framer
        .append_driver(path.to_owned(), "h".into())
        .poll(sinex_model::Timestamp::now, cursor, state)
        .unwrap();
    let Some(material) = read.material else {
        *cursor = read.cursor_without_material;
        return (Vec::new(), Vec::new());
    };
    let Some(StoredBytes::FramedMemory(bytes)) = &material.stored else {
        panic!("append materials are held in memory")
    };
    let base = material.manifest.file_offset.unwrap() as usize;
    let chunks = sinex_source_core::drain(
        &ArbttParser,
        sinex_source_core::DrainInput {
            manifest: &material.manifest,
            source: SPEC.name,
            class: sinex_model::Class::Open,
            material: material.id,
            bytes: bytes.as_slice().into(),
            records: &material.records,
            carry: carry.clone(),
            reading_order: &|offset| ReadingOrder(offset as i64),
            limits: sinex_source_core::Limits::default(),
        },
    )
    .unwrap();
    let mut out = Vec::new();
    for chunk in &chunks {
        for outcome in &chunk.outcomes {
            out.push(match outcome {
                RecordOutcome::Events { location, events } => (
                    base + location.unwrap().record_offset as usize,
                    Ok(events[0].payload["active_title"]
                        .as_str()
                        .map(str::to_owned)),
                ),
                RecordOutcome::Failure { location, reason } => {
                    (base + location.record_offset as usize, Err(reason.clone()))
                }
            });
        }
        *carry = chunk.carry.clone();
    }
    *cursor = (material.cursor_at)(bytes.len()).unwrap();
    (bytes.to_vec(), out)
}

/// Through the append driver: the samples before a malformed one are read,
/// the malformed one and every byte after it are stored and fail at their
/// offset, and samples appended later are read.
#[devkit::test]
fn a_malformed_sample_is_stored_and_fails_where_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("capture.log");
    let good = |title: &str| sample(&[(true, literal(title), literal("p"))], literal(""));
    let mut file = MAGIC.to_vec();
    file.extend(good("one"));
    let bad_at = file.len();
    let mut bad = good("two");
    bad[0] = 9;
    file.extend(bad);
    file.extend(good("three"));
    std::fs::write(&path, &file).unwrap();
    let (mut cursor, mut state, mut carry) = (
        serde_json::Value::Null,
        Default::default(),
        serde_json::Value::Null,
    );
    let (stored, read) = poll(&path, &mut cursor, &mut state, &mut carry);
    assert_eq!(stored, file, "every byte is kept, the unreadable ones too");
    assert_eq!(
        read,
        vec![
            (MAGIC.len(), Ok(Some("one".to_owned()))),
            (bad_at, Err("sample tag 9".to_owned())),
        ]
    );
    // A later append starts at a sample boundary and is read.
    let appended_at = file.len();
    file.extend(good("four"));
    std::fs::write(&path, &file).unwrap();
    let (stored, read) = poll(&path, &mut cursor, &mut state, &mut carry);
    assert_eq!(stored, file[appended_at..]);
    assert_eq!(read, vec![(appended_at, Ok(Some("four".to_owned())))]);
}

/// A sample still being written waits for its remaining bytes and is then
/// read once, with no failure for the incomplete look.
#[devkit::test]
fn a_sample_cut_by_a_live_write_is_read_once_when_it_completes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("capture.log");
    let mut file = MAGIC.to_vec();
    file.extend(sample(&[(true, literal("one"), literal("p"))], literal("")));
    let second_at = file.len();
    file.extend(sample(&[(true, literal("two"), literal("p"))], literal("")));
    std::fs::write(&path, &file[..file.len() - 3]).unwrap();
    let (mut cursor, mut state, mut carry) = (
        serde_json::Value::Null,
        Default::default(),
        serde_json::Value::Null,
    );
    let (_, read) = poll(&path, &mut cursor, &mut state, &mut carry);
    assert_eq!(read, vec![(MAGIC.len(), Ok(Some("one".to_owned())))]);
    let (_, read) = poll(&path, &mut cursor, &mut state, &mut carry);
    assert_eq!(read, vec![], "the cut sample is still waiting");
    std::fs::write(&path, &file).unwrap();
    let (_, read) = poll(&path, &mut cursor, &mut state, &mut carry);
    assert_eq!(read, vec![(second_at, Ok(Some("two".to_owned())))]);
    let (_, read) = poll(&path, &mut cursor, &mut state, &mut carry);
    assert_eq!(read, vec![]);
}
