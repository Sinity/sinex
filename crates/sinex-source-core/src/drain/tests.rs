use super::*;
use crate::{Stateless, StatelessParser};
use sinex_model::{Timestamp, event_types::CommandImported};

/// Lines `n:command`; carry counts records; "panic" panics; "bad" fails.
struct Lines;
impl Parser for Lines {
    type Record<'a> = &'a [u8];
    type Carry = u32;
    type Payload = CommandImported;
    fn parse(
        &self,
        record: &&[u8],
        carry: &u32,
        _context: &crate::RecordContext<'_>,
    ) -> Result<(Vec<CommandImported>, u32), RecordError> {
        let text = std::str::from_utf8(record)
            .map_err(|e| RecordError::new(format!("utf8: {e}")))?
            .trim_end();
        if text == "panic" {
            panic!("boom");
        }
        if text == "bad" {
            return Err(RecordError::new("bad record"));
        }
        let payload = CommandImported {
            command: text.into(),
            hostname: "h".into(),
            started_at: Some(Timestamp::from_unix_secs(i64::from(*carry)).unwrap()),
            header_elapsed: Some(0),
            paths: vec![],
            n: 0,
        };
        Ok((vec![payload], carry + 1))
    }
}

fn lines(bytes: &[u8]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut start = 0;
    for (i, b) in bytes.iter().enumerate() {
        if *b == b'\n' {
            out.push((start, i + 1));
            start = i + 1;
        }
    }
    out
}

fn run(bytes: &[u8], carry: Value, limits: Limits) -> Vec<DrainOutput> {
    let records = lines(bytes);
    drain(
        &Lines,
        DrainInput {
            source: "t",
            class: Class::Open,
            material: MaterialId(uuid::Uuid::nil()),
            bytes: bytes.into(),
            records: &records,
            carry,
            reading_order: &|a| ReadingOrder(a as i64),
            limits,
            manifest: crate::RecordContext::none().manifest,
        },
    )
    .unwrap()
}

fn commands(chunks: &[DrainOutput]) -> Vec<(u64, String)> {
    chunks
        .iter()
        .flat_map(|c| &c.outcomes)
        .filter_map(|o| match o {
            RecordOutcome::Events { location, events } => Some((
                location.unwrap().record_offset,
                events.first()?.payload["command"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            )),
            RecordOutcome::Failure { .. } => None,
        })
        .collect()
}

#[devkit::test]
fn panics_and_errors_fail_only_their_record() {
    let out = run(b"a\npanic\nbad\nb\n", Value::Null, Limits::default());
    assert_eq!(commands(&out), vec![(0, "a".into()), (12, "b".into())]);
    let failures: Vec<_> = out[0]
        .outcomes
        .iter()
        .filter_map(|o| match o {
            RecordOutcome::Failure { location, reason } => {
                Some((location.record_offset, reason.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        failures,
        vec![
            (2, "parser panicked: boom".into()),
            (8, "bad record".into())
        ]
    );
}

#[devkit::test]
fn chunks_respect_limits_and_carry_continues() {
    let bytes = b"a\nb\nc\nd\ne\n";
    let out = run(
        bytes,
        Value::Null,
        Limits {
            max_events: 2,
            max_bytes: 1 << 20,
        },
    );
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].end, 4);
    assert_eq!(out[0].carry, serde_json::json!(2));
    assert_eq!(out[2].carry, serde_json::json!(5));
    // Resuming from a chunk's carry gives the same events as one pass.
    let tail = run(&bytes[4..], out[0].carry.clone(), Limits::default());
    let times: Vec<_> = tail[0]
        .outcomes
        .iter()
        .map(|o| match o {
            RecordOutcome::Events { events, .. } => {
                events[0].ts_orig.at.unwrap().0.unix_timestamp()
            }
            _ => -1,
        })
        .collect();
    assert_eq!(times, vec![2, 3, 4]);
}

#[devkit::test]
fn oversized_record_goes_alone() {
    let big = format!("{}\n", "x".repeat(100));
    let bytes = format!("a\n{big}b\n");
    let out = run(
        bytes.as_bytes(),
        Value::Null,
        Limits {
            max_events: 100,
            max_bytes: 10,
        },
    );
    assert_eq!(
        out.iter().map(|c| c.outcomes.len()).collect::<Vec<_>>(),
        vec![1, 1, 1]
    );
}

#[devkit::test]
fn blank_records_count_as_headers_without_emitting_readings() {
    let out = run(b"a\n     \nb\n", Value::Null, Limits::default());
    assert_eq!(commands(&out), vec![(0, "a".into()), (8, "b".into())]);
    assert_eq!(out[0].failures, 0);
    assert_eq!(out[0].end, 10);
    let mut totals = sinex_model::Accounting {
        framed: 3,
        ..Default::default()
    };
    totals.records(&out[0].outcomes);
    assert_eq!((totals.read, totals.headers), (2, 1));
    totals.balanced().unwrap();
    let blanks = run(
        b"\n\n\n\n\n",
        Value::Null,
        Limits {
            max_events: 2,
            ..Limits::default()
        },
    );
    assert_eq!(
        blanks
            .iter()
            .map(|chunk| (chunk.end, chunk.outcomes.len()))
            .collect::<Vec<_>>(),
        [(2, 2), (4, 2), (5, 1)]
    );
    assert!(blanks.iter().all(|chunk| chunk.events == 0
        && chunk.failures == 0
        && chunk.carry == serde_json::json!(0)));
}

#[devkit::test]
fn nul_payloads_become_failures() {
    let out = run(b"private\0value\nsafe\n", Value::Null, Limits::default());
    let RecordOutcome::Failure { reason, location } = &out[0].outcomes[0] else {
        panic!("invalid record was admitted")
    };
    assert_eq!(location.record_offset, 0);
    assert!(reason.contains("unstorable_character"));
    assert!(reason.contains("/command"));
    assert!(!reason.contains("private"));
    assert_eq!(commands(&out), vec![(14, "safe".into())]);
    assert_eq!(out.last().unwrap().end, 19);
}

#[devkit::test]
fn temporary_file_records_match_slice_hashes_locations_carry_and_limits() {
    use std::io::Write;
    let bytes = b"alpha\nbad\n \nthird\npanic\nlast\n";
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    let records = lines(bytes);
    for max_events in [1, 2, 100] {
        for max_bytes in [1, 10, 1000] {
            let limits = Limits {
                max_events,
                max_bytes,
            };
            let expected = run(bytes, Value::Null, limits);
            let actual = drain(
                &Lines,
                DrainInput {
                    source: "t",
                    class: Class::Open,
                    material: MaterialId(uuid::Uuid::nil()),
                    bytes: RecordBytes::File(&file),
                    records: &records,
                    carry: Value::Null,
                    reading_order: &|a| ReadingOrder(a as i64),
                    limits,
                    manifest: crate::RecordContext::none().manifest,
                },
            )
            .unwrap();
            assert_eq!(actual.len(), expected.len());
            for (actual, expected) in actual.iter().zip(&expected) {
                assert_eq!(actual.end, expected.end);
                assert_eq!(actual.carry, expected.carry);
                assert_eq!(actual.events, expected.events);
                assert_eq!(actual.failures, expected.failures);
                assert_eq!(actual.outcomes.len(), expected.outcomes.len());
                for (actual, expected) in actual.outcomes.iter().zip(&expected.outcomes) {
                    match (actual, expected) {
                        (
                            RecordOutcome::Failure {
                                location: a,
                                reason: ar,
                            },
                            RecordOutcome::Failure {
                                location: b,
                                reason: br,
                            },
                        ) => {
                            assert_eq!(a, b);
                            assert_eq!(ar, br);
                        }
                        (
                            RecordOutcome::Events {
                                location: a,
                                events: ae,
                            },
                            RecordOutcome::Events {
                                location: b,
                                events: be,
                            },
                        ) => {
                            assert_eq!(a, b);
                            assert_eq!(ae.len(), be.len());
                            for (a, b) in ae.iter().zip(be) {
                                let mut a = a.clone();
                                a.id = b.id;
                                assert_eq!(&a, b);
                            }
                        }
                        _ => panic!("record outcome differs"),
                    }
                }
            }
        }
    }
}

#[devkit::test]
fn temporary_file_read_failure_stops_before_a_false_progress_chunk() {
    use std::io::Write;
    let bytes = b"alpha\nbeta\ngamma\ndelta\n";
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    let records = lines(bytes);
    let mut chunks = Drainer::new(
        &Lines,
        DrainInput {
            source: "t",
            class: Class::Open,
            material: MaterialId::new(),
            bytes: RecordBytes::File(&file),
            records: &records,
            carry: Value::Null,
            reading_order: &|a| ReadingOrder(a as i64),
            limits: Limits {
                max_events: 1,
                max_bytes: 1000,
            },
            manifest: crate::RecordContext::none().manifest,
        },
    )
    .unwrap();
    let first = chunks.next().unwrap().unwrap();
    assert_eq!(first.end, 6);
    file.set_len(11).unwrap();
    assert!(chunks.next().unwrap().is_err());
    assert!(chunks.next().is_none());
}

#[devkit::test]
fn invalid_staged_ranges_are_refused_before_record_allocation() {
    let file = tempfile::tempfile().unwrap();
    assert!(
        Drainer::new(
            &Lines,
            DrainInput {
                source: "t",
                class: Class::Open,
                material: MaterialId::new(),
                bytes: RecordBytes::File(&file),
                records: &[(0, usize::MAX)],
                carry: Value::Null,
                reading_order: &|_| ReadingOrder(0),
                limits: Limits::default(),
                manifest: crate::RecordContext::none().manifest,
            }
        )
        .is_err()
    );
}

#[devkit::test]
fn directory_tar_members_keep_distinct_record_offsets_and_reject_overlaps() {
    use crate::test_support::notes::NotesParser;
    let mut archive = tar::Builder::new(Vec::new());
    let mut records = Vec::new();
    let mut members = Vec::new();
    for (path, body) in [("a.md", b"alpha".as_slice()), ("b.md", b"".as_slice())] {
        archive
            .append_pax_extensions([("path", path.as_bytes())])
            .unwrap();
        let mut header = tar::Header::new_ustar();
        header.set_path(path).unwrap();
        header.set_size(body.len() as u64);
        header.set_mode(0o600);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        header.set_cksum();
        let start = archive.get_ref().len() + 512;
        archive.append(&header, body).unwrap();
        records.push((start, start + body.len()));
        members.push(serde_json::json!({"path":path, "stream_offset":start, "length":body.len()}));
    }
    let bytes = archive.into_inner().unwrap();
    let manifest = sinex_model::Manifest::from_json(serde_json::json!({
        "path":"synthetic-vault", "media_type":"application/x-tar", "scan_complete":true, "members":members,
    }));
    let run = |manifest: &sinex_model::Manifest, records: &[(usize, usize)]| {
        drain(
            &crate::Stateless(NotesParser),
            DrainInput {
                source: "synthetic",
                class: Class::Open,
                material: MaterialId::new(),
                bytes: bytes.as_slice().into(),
                records,
                carry: Value::Null,
                reading_order: &|_| ReadingOrder(0),
                limits: Limits {
                    max_events: 1,
                    max_bytes: 1,
                },
                manifest,
            },
        )
    };
    let chunks = run(&manifest, &records).unwrap();
    let outcomes: Vec<_> = chunks.into_iter().flat_map(|c| c.outcomes).collect();
    for (index, (path, text, record_offset)) in [
        ("a.md", "alpha", records[0].0 as u64),
        ("b.md", "", records[1].0 as u64),
    ]
    .into_iter()
    .enumerate()
    {
        let RecordOutcome::Events { location, events } = &outcomes[index] else {
            panic!()
        };
        assert_eq!(location.unwrap().record_offset, record_offset);
        assert_eq!(events[0].payload["path"], path);
        assert_eq!(events[0].payload["text"], text);
    }
    let mut overlap = manifest.clone();
    overlap.members[1] = sinex_model::Member {
        path: "b.md".into(),
        stream_offset: (records[0].0 + 2) as u64,
        length: 3,
        node: None,
        details: Default::default(),
    };
    assert!(run(&overlap, &[records[0], (records[0].0 + 2, records[0].1)]).is_err());
}

#[devkit::test]
fn stored_reader_holds_one_record_and_stops_at_a_read_fault() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Stored {
        peak: AtomicUsize,
        calls: AtomicUsize,
    }
    impl RecordRead for Stored {
        fn length(&self) -> u64 {
            1 << 40
        }
        fn read_exact_at(&self, start: u64, out: &mut [u8]) -> std::io::Result<()> {
            self.peak.fetch_max(out.len(), Ordering::Relaxed);
            self.calls.fetch_add(1, Ordering::Relaxed);
            if start >= 12 {
                return Err(std::io::Error::other("synthetic stored read failure"));
            }
            assert_eq!(out.len(), 6);
            out.copy_from_slice(if start == 0 { b"first\n" } else { b"other\n" });
            Ok(())
        }
    }
    let stored = Stored {
        peak: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
    };
    let mut chunks = Drainer::new(
        &Lines,
        DrainInput {
            source: "synthetic",
            class: Class::Open,
            material: MaterialId::new(),
            bytes: RecordBytes::Reader(&stored),
            records: &[(0, 6), (6, 12), (12, 18)],
            carry: Value::Null,
            reading_order: &|a| ReadingOrder(a as i64),
            limits: Limits {
                max_events: 1,
                max_bytes: 6,
            },
            manifest: crate::RecordContext::none().manifest,
        },
    )
    .unwrap();
    let first = chunks.next().unwrap().unwrap();
    assert_eq!(first.end, 6);
    assert_eq!(first.carry, serde_json::json!(1));
    assert_eq!(commands(&[first]), vec![(0, "first".into())]);
    let error = chunks.next().unwrap().unwrap_err();
    assert!(error.0.contains("synthetic stored read failure"));
    assert!(chunks.next().is_none());
    assert_eq!(stored.peak.load(Ordering::Relaxed), 6);
    assert_eq!(stored.calls.load(Ordering::Relaxed), 3);
}

#[devkit::test]
fn a_blank_record_leaves_the_carry_alone() {
    let bytes = b"  \nkept\n";
    let records = lines(bytes);
    let chunks = drain(
        &Lines,
        DrainInput {
            source: "t",
            class: Class::Open,
            material: MaterialId::new(),
            bytes: bytes.as_slice().into(),
            records: &records,
            carry: Value::Null,
            reading_order: &|a| ReadingOrder(a as i64),
            limits: Limits::default(),
            manifest: crate::RecordContext::none().manifest,
        },
    )
    .unwrap();
    assert_eq!(commands(&chunks), vec![(3, "kept".into())]);
    assert_eq!(chunks.last().unwrap().carry, serde_json::json!(1));
}

#[devkit::test]
fn an_export_tar_member_can_hold_several_records() {
    let bytes = b"a\nb\n";
    let records = lines(bytes);
    let manifest = sinex_model::Manifest::from_json(serde_json::json!({
        "media_type": "application/x-tar",
        "members": [{"path": "commands", "stream_offset": 0, "length": bytes.len()}],
    }));
    let chunks = drain(
        &Lines,
        DrainInput {
            source: "synthetic",
            class: Class::Open,
            material: MaterialId::new(),
            bytes: bytes.as_slice().into(),
            records: &records,
            carry: Value::Null,
            reading_order: &|record_offset| ReadingOrder(record_offset as i64),
            limits: Limits::default(),
            manifest: &manifest,
        },
    )
    .unwrap();
    assert_eq!(commands(&chunks), [(0, "a".into()), (2, "b".into())]);
}

#[devkit::test]
fn parser_carry_cites_the_last_nonblank_record_across_streamed_and_slice_chunks() {
    use std::io::Write;
    struct Remember;
    impl Parser for Remember {
        type Record<'a> = serde_json::Map<String, Value>;
        type Carry = Option<RecordLocation>;
        type Payload = CommandImported;
        fn parse(
            &self,
            _: &Self::Record<'_>,
            _: &Self::Carry,
            context: &RecordContext<'_>,
        ) -> Result<(Vec<Self::Payload>, Self::Carry), RecordError> {
            Ok((vec![], context.location))
        }
    }
    let raw = b"prefix{} {}";
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(raw).unwrap();
    for bytes in [RecordBytes::Slice(raw), RecordBytes::File(&file)] {
        let material = MaterialId::new();
        let chunks = drain(
            &Remember,
            DrainInput {
                source: "synthetic",
                class: Class::Open,
                material,
                bytes,
                records: &[(6, 8), (8, 9), (9, 11)],
                carry: Value::Null,
                reading_order: &|_| ReadingOrder(100),
                limits: Limits {
                    max_bytes: 2,
                    ..Limits::default()
                },
                manifest: RecordContext::none().manifest,
            },
        )
        .unwrap();
        assert_eq!(chunks.len(), 3);
        for (chunk, (record_offset, last_read, end)) in
            chunks.iter().zip([(6, 6, 8), (8, 6, 9), (9, 9, 11)])
        {
            let expected = RecordLocation {
                material,
                record_offset,
            };
            assert_eq!(chunk.end, end);
            assert_eq!(
                chunk.carry,
                serde_json::json!(RecordLocation {
                    material,
                    record_offset: last_read
                })
            );
            let [RecordOutcome::Events { location, .. }] = chunk.outcomes.as_slice() else {
                panic!("expected one record");
            };
            assert_eq!(*location, Some(expected));
        }
    }
}

#[devkit::test]
fn owned_json_records_decode_from_bounded_ranges_with_the_same_hash() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Object<const VOLATILE: bool>;
    impl<const VOLATILE: bool> StatelessParser for Object<VOLATILE> {
        type Record<'a> = serde_json::Map<String, Value>;
        type Payload = CommandImported;
        const VOLATILE: &'static [&'static str] = if VOLATILE { &["last_seen"] } else { &[] };
        fn parse(
            &self,
            record: &Self::Record<'_>,
            _: &RecordContext<'_>,
        ) -> Result<Vec<CommandImported>, RecordError> {
            Ok(vec![CommandImported {
                command: record["command"].as_str().unwrap().into(),
                hostname: "h".into(),
                started_at: None,
                header_elapsed: None,
                paths: vec![],
                n: 0,
            }])
        }
    }
    struct Stored {
        bytes: Vec<u8>,
        maximum: AtomicUsize,
    }
    impl RecordRead for Stored {
        fn length(&self) -> u64 {
            self.bytes.len() as u64
        }
        fn read_exact_at(&self, start: u64, out: &mut [u8]) -> std::io::Result<()> {
            assert!(
                out.len() <= 65536,
                "the storage path requested a whole record: {}",
                out.len()
            );
            self.maximum.fetch_max(out.len(), Ordering::Relaxed);
            out.copy_from_slice(&self.bytes[start as usize..start as usize + out.len()]);
            Ok(())
        }
    }
    let mut bytes = b"{\"command\":\"kept\",\"last_seen\":1,\"padding\":[".to_vec();
    bytes.resize(bytes.len() + (2 << 20), b' ');
    bytes.extend_from_slice(b"]}\n");
    let expected = blake3::hash(br#"{"command":"kept","padding":[]}"#);
    let stored = Stored {
        bytes,
        maximum: AtomicUsize::new(0),
    };
    let manifest = Manifest::default();
    let records = [(0, stored.bytes.len())];
    let input = || DrainInput {
        source: "synthetic",
        class: Class::Open,
        material: MaterialId::new(),
        bytes: RecordBytes::Reader(&stored),
        records: &records,
        carry: Value::Null,
        reading_order: &|_| ReadingOrder(0),
        limits: Limits::default(),
        manifest: &manifest,
    };
    let raw = blake3::hash(&stored.bytes);
    for bytes in [
        RecordBytes::Slice(&stored.bytes),
        RecordBytes::Reader(&stored),
    ] {
        let chunks = drain(&Stateless(Object::<false>), DrainInput { bytes, ..input() }).unwrap();
        let RecordOutcome::Events { events, .. } = &chunks[0].outcomes[0] else {
            panic!()
        };
        assert_eq!(&events[0].record_hash, raw.as_bytes());
    }
    let chunks = drain(&Stateless(Object::<true>), input()).unwrap();
    let RecordOutcome::Events { events, .. } = &chunks[0].outcomes[0] else {
        panic!()
    };
    assert_eq!(&events[0].record_hash, expected.as_bytes());
    assert_eq!(events[0].payload["command"], "kept");
    assert!(stored.maximum.load(Ordering::Relaxed) > 0);
}

/// Each line `elapsed,elapsed,...` gives one command per number, all with
/// the same key.
struct SameKey;
impl StatelessParser for SameKey {
    type Record<'a> = &'a [u8];
    type Payload = CommandImported;
    fn parse(
        &self,
        record: &&[u8],
        _context: &crate::RecordContext<'_>,
    ) -> Result<Vec<CommandImported>, RecordError> {
        Ok(std::str::from_utf8(record)
            .unwrap()
            .trim_end()
            .split(',')
            .map(|elapsed| CommandImported {
                command: "same".into(),
                hostname: "h".into(),
                started_at: Some(Timestamp::from_unix_secs(1).unwrap()),
                header_elapsed: Some(elapsed.parse().unwrap()),
                paths: vec![],
                n: 0,
            })
            .collect())
    }
}

#[devkit::test]
fn outputs_of_one_record_sharing_a_key_must_agree() {
    let bytes = b"1,2\n3,3\n";
    let records = lines(bytes);
    let out = drain(
        &Stateless(SameKey),
        DrainInput {
            source: "t",
            class: Class::Open,
            material: MaterialId(uuid::Uuid::nil()),
            bytes: bytes.as_slice().into(),
            records: &records,
            carry: Value::Null,
            reading_order: &|a| ReadingOrder(a as i64),
            limits: Limits::default(),
            manifest: crate::RecordContext::none().manifest,
        },
    )
    .unwrap();
    let outcomes: Vec<_> = out.iter().flat_map(|c| &c.outcomes).collect();
    let RecordOutcome::Failure { reason, location } = outcomes[0] else {
        panic!("one of two differing readings would have been lost")
    };
    assert_eq!(location.record_offset, 0);
    assert!(reason.contains("command.imported"), "{reason}");
    let RecordOutcome::Events { events, .. } = outcomes[1] else {
        panic!("equal outputs are one observation")
    };
    assert_eq!(events.len(), 2);
}
