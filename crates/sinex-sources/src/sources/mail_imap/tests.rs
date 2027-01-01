use super::*;
use sinex_source_core::test_support::NOW;
use std::net::TcpListener;

const M1: &str = "Message-ID: <1@x>\r\nFrom: a@x\r\nTo: b@x\r\nSubject: one\r\nDate: Mon, 5 Oct 2026 10:00:00 +0000\r\n\r\nhello\r\n";
const M2: &str = "Message-ID: <2@x>\r\nFrom: a@x\r\nTo: b@x\r\nSubject: two\r\nDate: Mon, 5 Oct 2026 11:00:00 +0000\r\n\r\nworld\r\n";

/// A poll by a reader that remembers no message.
trait PollFresh {
    fn poll_fresh(&self, cursor: &Value) -> Result<Acquired, DriverError>;
}

impl PollFresh for ImapMail {
    fn poll_fresh(&self, cursor: &Value) -> Result<Acquired, DriverError> {
        self.poll(NOW, cursor, &Known::new(), &Flags::new())
            .map(|p| p.acquired)
    }
}

/// A scripted IMAP server: answers LOGIN/AUTHENTICATE, SELECT and UID
/// FETCH from `messages` (uid, body); every message has no flags.
fn server(messages: Vec<(u32, &'static str)>, uid_validity: u32, expect_token: bool) -> u16 {
    flagged(
        messages
            .into_iter()
            .map(|(uid, body)| (uid, "", body))
            .collect(),
        uid_validity,
        expect_token,
    )
}

/// The same with each message's flags (uid, flags, body).
fn flagged(
    messages: Vec<(u32, &'static str, &'static str)>,
    uid_validity: u32,
    expect_token: bool,
) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming().take(4) {
            let mut s = stream.unwrap();
            let mut r = BufReader::new(s.try_clone().unwrap());
            s.write_all(b"* OK fake IMAP ready\r\n").unwrap();
            let mut line = String::new();
            while r.read_line(&mut line).unwrap_or(0) > 0 {
                let (tag, cmd) = line.trim_end().split_once(' ').unwrap();
                let (tag, cmd) = (tag.to_owned(), cmd.to_owned());
                line.clear();
                let reply = if cmd.starts_with("LOGIN") {
                    if !expect_token && cmd.contains("\"secret\"") {
                        format!("{tag} OK logged in\r\n")
                    } else {
                        format!("{tag} NO bad credentials\r\n")
                    }
                } else if cmd.starts_with("AUTHENTICATE XOAUTH2") {
                    let decoded = base64::engine::general_purpose::STANDARD
                        .decode(cmd.rsplit(' ').next().unwrap())
                        .unwrap();
                    if expect_token && String::from_utf8(decoded).unwrap().contains("Bearer tok") {
                        format!("{tag} OK authenticated\r\n")
                    } else {
                        format!("{tag} NO bad token\r\n")
                    }
                } else if cmd.starts_with("SELECT") {
                    let next = messages.iter().map(|(u, ..)| u + 1).max().unwrap_or(1);
                    format!(
                        "* {} EXISTS\r\n* OK [UIDVALIDITY {uid_validity}] ok\r\n* OK [UIDNEXT {next}] ok\r\n{tag} OK [READ-WRITE] selected\r\n",
                        messages.len()
                    )
                } else if let Some(rest) = cmd.strip_prefix("UID FETCH ") {
                    let (set, items) = rest.split_once(' ').unwrap();
                    let wanted = |uid: u32| {
                        set.split(',').any(|part| match part.split_once(':') {
                            Some((from, through)) => {
                                uid >= from.parse().unwrap() && uid <= through.parse().unwrap()
                            }
                            None => part.parse::<u32>().unwrap() == uid,
                        })
                    };
                    let mut out = String::new();
                    for (i, (uid, flags, body)) in messages.iter().enumerate() {
                        if !wanted(*uid) {
                            continue;
                        }
                        if items.contains("BODY") {
                            out.push_str(&format!(
                                "* {} FETCH (UID {uid} FLAGS ({flags}) BODY[] {{{}}}\r\n{body})\r\n",
                                i + 1,
                                body.len()
                            ));
                        } else {
                            out.push_str(&format!(
                                "* {} FETCH (FLAGS ({flags}) UID {uid})\r\n",
                                i + 1
                            ));
                        }
                    }
                    out + &format!("{tag} OK fetched\r\n")
                } else if let Some(range) = cmd.strip_prefix("UID SEARCH UID 1:") {
                    let highest: u32 = range.trim().parse().unwrap();
                    let uids: Vec<String> = messages
                        .iter()
                        .filter(|(uid, ..)| *uid <= highest)
                        .map(|(uid, ..)| uid.to_string())
                        .collect();
                    format!("* SEARCH {}\r\n{tag} OK searched\r\n", uids.join(" "))
                } else if cmd.starts_with("LOGOUT") {
                    // The peer may close as soon as it sends LOGOUT.
                    s.write_all(format!("* BYE\r\n{tag} OK bye\r\n").as_bytes())
                        .ok();
                    break;
                } else {
                    format!("{tag} BAD unknown\r\n")
                };
                s.write_all(reply.as_bytes()).unwrap();
            }
        }
    });
    port
}

fn mail(port: u16, password: Option<&str>, token: Option<&str>) -> ImapMail {
    let dir = std::env::temp_dir().join(format!("sinex-imap-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let write = |name: &str, v: Option<&str>| {
        v.map(|v| {
            let p = dir.join(name);
            std::fs::write(&p, v).unwrap();
            p
        })
    };
    ImapMail {
        config: ImapConfig {
            host: "127.0.0.1".into(),
            port,
            username: "me@x".into(),
            password_file: write("pw", password),
            token_file: write("tok", token),
            mailbox: "INBOX".into(),
            tls: false,
            batch: 200,
            idle_seconds: 0,
        },
        host: "h".into(),
    }
}

#[devkit::test]
fn new_messages_are_fetched_after_the_cursor_and_parse() {
    let port = server(vec![(4, M1), (7, M2)], 99, false);
    let imap = mail(port, Some("secret"), None);
    let a = imap.poll_fresh(&Value::Null).unwrap();
    let m = a.material.unwrap();
    assert_eq!(m.records.len(), 2);
    assert_eq!(&m.bytes[m.records[0].0..m.records[0].1], M1.as_bytes());
    assert_eq!(m.manifest.detail("uids"), &json!([4, 7]));
    let cursor: Cursor = serde_json::from_value((m.cursor_at)(m.bytes.len()).unwrap()).unwrap();
    assert_eq!((cursor.uid_validity, cursor.uid_next), (Some(99), 8));
    let parsed =
        super::super::mail::parse_message(&m.bytes[m.records[1].0..m.records[1].1]).unwrap();
    assert_eq!(parsed.subject.as_deref(), Some("two"));
    // Nothing after UID 7.
    let again = imap
        .poll_fresh(&serde_json::to_value(&cursor).unwrap())
        .unwrap();
    assert!(again.material.is_none());
}

#[devkit::test]
fn xoauth2_is_used_when_a_token_file_is_set_and_bad_credentials_fail_without_echoing_them() {
    let port = server(vec![(1, M1)], 5, true);
    assert!(
        mail(port, None, Some("tok"))
            .poll_fresh(&Value::Null)
            .unwrap()
            .material
            .is_some()
    );
    let port = server(vec![(1, M1)], 5, false);
    let err = match mail(port, Some("wrong-password"), None).poll_fresh(&Value::Null) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("bad credentials were accepted"),
    };
    assert!(
        err.contains("login") && !err.contains("wrong-password"),
        "{err}"
    );
}

#[devkit::test]
fn a_renumbered_mailbox_is_read_from_the_start() {
    let port = server(vec![(1, M1), (2, M2)], 200, false);
    let old = Cursor {
        uid_validity: Some(100),
        uid_next: 50,
        through: None,
        material: None,
        part_index: 0,
        ..Cursor::default()
    };
    let m = mail(port, Some("secret"), None)
        .poll_fresh(&serde_json::to_value(old).unwrap())
        .unwrap()
        .material
        .unwrap();
    // The gap of the renumbering, then both messages from the first UID.
    assert_eq!(m.records.len(), 3);
    assert_eq!(m.manifest.detail("uids"), &json!([0, 1, 2]));
    assert_eq!(&m.bytes[m.records[1].0..m.records[1].1], M1.as_bytes());
}

#[devkit::test]
fn an_empty_examined_window_reaches_the_later_message() {
    let port = server(vec![(201, M1)], 99, false);
    let imap = mail(port, Some("secret"), None);
    let first = imap.poll_fresh(&Value::Null).unwrap();
    assert!(first.material.is_none());
    let next: Cursor = serde_json::from_value(first.cursor_without_material.clone()).unwrap();
    assert_eq!(next.uid_next, 201);
    let second = imap
        .poll_fresh(&first.cursor_without_material)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(second.manifest.detail("uids"), &json!([201]));
    assert_eq!(second.bytes, M1.as_bytes());
}

/// A finite command transcript; joining also propagates server-side assertions.
fn scripted(responses: Vec<(&'static str, String)>) -> (u16, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut idle_tag = String::new();
        stream.write_all(b"* OK fake IMAP ready\r\n").unwrap();
        for (expected, response) in responses {
            let mut line = String::new();
            assert_ne!(
                reader.read_line(&mut line).unwrap(),
                0,
                "expected {expected}"
            );
            let (tag, command) = if line.trim_end() == "DONE" {
                (idle_tag.as_str(), "DONE")
            } else {
                line.trim_end().split_once(' ').unwrap()
            };
            assert_eq!(command, expected);
            stream
                .write_all(response.replace("{tag}", tag).as_bytes())
                .unwrap();
            if command == "IDLE" {
                idle_tag = tag.to_owned();
            }
        }
    });
    (port, handle)
}

fn selected(next: Option<u32>, validity: u32) -> String {
    let next = next
        .map(|n| format!("* OK [UIDNEXT {n}] ok\r\n"))
        .unwrap_or_default();
    format!("* OK [UIDVALIDITY {validity}] ok\r\n{next}{{tag}} OK selected\r\n")
}

#[devkit::test]
fn examined_empty_progress_is_clamped_and_unknown_or_stale_bounds_stay_put() {
    for (boundary, fetch, expected) in [
        (Some(51), "UID FETCH 1:50 (UID FLAGS BODY.PEEK[])", 51),
        (None, "UID FETCH 1:200 (UID FLAGS BODY.PEEK[])", 1),
        (Some(1), "UID FETCH 1:200 (UID FLAGS BODY.PEEK[])", 1),
        (Some(0), "UID FETCH 1:200 (UID FLAGS BODY.PEEK[])", 1),
    ] {
        let (port, server) = scripted(vec![
            ("LOGIN \"me@x\" \"secret\"", "{tag} OK login\r\n".into()),
            ("SELECT \"INBOX\"", selected(boundary, 99)),
            (fetch, "{tag} OK fetched\r\n".into()),
            ("LOGOUT", "{tag} OK bye\r\n".into()),
        ]);
        let acquired = mail(port, Some("secret"), None)
            .poll_fresh(&Value::Null)
            .unwrap();
        let cursor: Cursor = serde_json::from_value(acquired.cursor_without_material).unwrap();
        assert_eq!(cursor.uid_next, expected, "boundary={boundary:?}");
        server.join().unwrap();
    }
}

#[devkit::test]
fn failed_fetch_returns_no_progress_and_the_same_cursor_can_retry() {
    let previous = json!({"uid_validity": 99, "uid_next": 1, "material": null, "part_index": 0});
    let original = previous.clone();
    let (port, server) = scripted(vec![
        ("LOGIN \"me@x\" \"secret\"", "{tag} OK login\r\n".into()),
        ("SELECT \"INBOX\"", selected(Some(202), 99)),
        (
            "UID FETCH 1:200 (UID FLAGS BODY.PEEK[])",
            "{tag} NO fetch failed\r\n".into(),
        ),
    ]);
    assert!(
        mail(port, Some("secret"), None)
            .poll_fresh(&previous)
            .is_err()
    );
    server.join().unwrap();
    assert_eq!(previous, original);
    let (port, server) = scripted(vec![
        ("LOGIN \"me@x\" \"secret\"", "{tag} OK login\r\n".into()),
        ("SELECT \"INBOX\"", selected(Some(202), 99)),
        (
            "UID FETCH 1:200 (UID FLAGS BODY.PEEK[])",
            "{tag} OK fetched\r\n".into(),
        ),
        ("LOGOUT", "{tag} OK bye\r\n".into()),
    ]);
    let acquired = mail(port, Some("secret"), None)
        .poll_fresh(&previous)
        .unwrap();
    assert_eq!(acquired.cursor_without_material["uid_next"], 201);
    server.join().unwrap();
}

#[devkit::test]
fn idle_refreshes_uidnext_and_validity_before_the_next_fetch() {
    for (validity, next, fetch, expected) in [
        (99, 204, "UID FETCH 201:203 (UID FLAGS BODY.PEEK[])", 204),
        (100, 3, "UID FETCH 1:2 (UID FLAGS BODY.PEEK[])", 3),
    ] {
        let (port, server) = scripted(vec![
            ("LOGIN \"me@x\" \"secret\"", "{tag} OK login\r\n".into()),
            ("SELECT \"INBOX\"", selected(Some(201), 99)),
            ("IDLE", "+ idling\r\n* 1 EXISTS\r\n".into()),
            ("DONE", "{tag} OK idle ended\r\n".into()),
            ("SELECT \"INBOX\"", selected(Some(next), validity)),
            (fetch, "{tag} OK fetched\r\n".into()),
            ("LOGOUT", "{tag} OK bye\r\n".into()),
        ]);
        let mut imap = mail(port, Some("secret"), None);
        imap.config.idle_seconds = 1;
        let acquired = imap
            .poll_fresh(&json!({"uid_validity":99, "uid_next":201,
            "material":null, "part_index":0}))
            .unwrap();
        // A renumbering seen after the wait leaves its gap as a material.
        let cursor = match acquired.material {
            Some(material) => {
                assert_eq!(validity, 100);
                assert_eq!(material.manifest.detail("uids"), &json!([0]));
                (material.cursor_at)(material.bytes.len()).unwrap()
            }
            None => {
                assert_eq!(validity, 99);
                acquired.cursor_without_material
            }
        };
        assert_eq!(cursor["uid_next"], expected);
        assert_eq!(cursor["uid_validity"], validity);
        server.join().unwrap();
    }
}

#[devkit::test]
fn returned_uids_allow_progress_without_a_usable_uidnext() {
    for boundary in [None, Some(0), Some(1)] {
        let (port, server) = scripted(vec![
            ("LOGIN \"me@x\" \"secret\"", "{tag} OK login\r\n".into()),
            ("SELECT \"INBOX\"", selected(boundary, 99)),
            (
                "UID FETCH 1:200 (UID FLAGS BODY.PEEK[])",
                format!(
                    "* 1 FETCH (UID 4 BODY[] {{{}}}\r\n{M1})\r\n{{tag}} OK fetched\r\n",
                    M1.len()
                ),
            ),
            ("LOGOUT", "{tag} OK bye\r\n".into()),
        ]);
        let acquired = mail(port, Some("secret"), None)
            .poll_fresh(&Value::Null)
            .unwrap();
        let material = acquired.material.unwrap();
        assert_eq!(material.bytes, M1.as_bytes());
        assert_eq!(
            (material.cursor_at)(material.bytes.len()).unwrap()["uid_next"],
            5
        );
        server.join().unwrap();
    }
}

#[devkit::test]
fn partial_admission_keeps_unfed_uids_available_for_retry() {
    struct Discard;
    impl sinex_source_core::drivers::MaterialSink for Discard {
        fn put(&self, bytes: &[u8]) -> Result<String, String> {
            Ok(format!("blake3:{}", blake3::hash(bytes).to_hex()))
        }
        fn put_file(&self, _: &std::path::Path) -> Result<String, String> {
            panic!("IMAP supplies an in-memory answer")
        }
    }
    let port = server(vec![(4, M1), (7, M2)], 99, false);
    let imap = mail(port, Some("secret"), None);
    let acquired = imap.poll_fresh(&Value::Null).unwrap();
    let source = sinex_source_core::DeclaredSource {
        spec: SPEC,
        parser: Stateless(super::super::mail::MailParser::default()),
    };
    let prepared = sinex_source_core::drivers::prepare(
        &source,
        "imap-test",
        sinex_model::RunId::new(),
        acquired,
        Value::Null,
        &Discard,
        sinex_source_core::Limits {
            max_events: 1,
            max_bytes: usize::MAX,
        },
    )
    .unwrap();
    let batches = prepared
        .batches()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(batches.len(), 2);
    let progress = |batch: &sinex_model::Batch| {
        let sinex_model::BatchKind::Source(progress) = &batch.kind else {
            panic!()
        };
        progress.cursor.clone()
    };
    let partial = progress(&batches[0]);
    assert_eq!(partial["uid_next"], 1);
    let repeated = imap.poll_fresh(&partial).unwrap().material.unwrap();
    assert_eq!(repeated.manifest.detail("uids"), &json!([4, 7]));
    let complete = progress(&batches[1]);
    assert_eq!(complete["uid_next"], 8);
    assert!(imap.poll_fresh(&complete).unwrap().material.is_none());
}

#[devkit::test]
fn the_reader_retries_its_held_answer_without_asking_the_server_again() {
    use sinex_source_core::binding::Reader;
    let port = server(vec![(4, M1), (7, M2)], 99, false);
    let mut reader = ImapReader::new(mail(port, Some("secret"), None));
    let first = reader.poll(NOW, &Value::Null).unwrap();
    let material = first.material.unwrap();
    let partial = (material.cursor_at)(material.records[0].1).unwrap();
    // The server answered once; the retry comes from the held answer.
    let again = reader.poll(NOW, &partial).unwrap().material.unwrap();
    assert_eq!(again.id, material.id);
    assert_eq!(again.records, material.records[1..]);
    let retry = reader.poll(NOW, &Value::Null).unwrap().material.unwrap();
    assert_eq!(retry.id, material.id);
    assert_eq!(retry.records, material.records);
}

#[devkit::test]
fn an_expunged_message_is_removed_where_it_was_read() {
    use sinex_source_core::binding::Reader;
    let first_port = server(vec![(4, M1), (7, M2)], 99, false);
    let mut reader = ImapReader::new(mail(first_port, Some("secret"), None));
    let first = reader.poll(NOW, &Value::Null).unwrap().material.unwrap();
    let admitted = (first.cursor_at)(first.records.last().unwrap().1).unwrap();
    assert!(first.removed.is_empty());
    // UID 4 is gone from the server; nothing is new.
    reader.mail = mail(server(vec![(7, M2)], 99, false), Some("secret"), None);
    let second = reader.poll(NOW, &admitted).unwrap().material.unwrap();
    assert!(second.records.is_empty());
    assert_eq!(second.manifest.detail("expunged"), &json!([4]));
    assert_eq!(
        second.removed,
        vec![sinex_model::RecordLocation {
            material: first.id,
            record_offset: 0
        }]
    );
    let after: Cursor =
        serde_json::from_value((second.cursor_at)(second.bytes.len()).unwrap()).unwrap();
    assert_eq!(after.uid_next, 8, "the next UID is unchanged");
    // Once admitted, the reader no longer remembers UID 4.
    reader.mail = mail(server(vec![(7, M2)], 99, false), Some("secret"), None);
    let third = reader
        .poll(NOW, &serde_json::to_value(&after).unwrap())
        .unwrap();
    assert!(third.material.is_none());
    assert_eq!(reader.known.keys().copied().collect::<Vec<_>>(), [7]);
}

#[devkit::test]
fn a_renumbered_mailbox_removes_nothing() {
    let mut known = Known::new();
    known.insert(
        4,
        sinex_model::RecordLocation {
            material: MaterialId::new(),
            record_offset: 0,
        },
    );
    let port = server(vec![(1, M2)], 100, false);
    let polled = mail(port, Some("secret"), None)
        .poll(
            NOW,
            &json!({"uid_validity": 99, "uid_next": 8, "part_index": 0}),
            &known,
            &Flags::new(),
        )
        .unwrap();
    let m = polled.acquired.material.unwrap();
    assert!(m.removed.is_empty());
    assert_eq!(
        polled.known.unwrap().keys().copied().collect::<Vec<_>>(),
        [1]
    );
}

/// A stored material whose bytes the restore does not read.
struct NoBytes;

impl sinex_source_core::drain::RecordRead for NoBytes {
    fn length(&self) -> u64 {
        0
    }
    fn read_exact_at(&self, _: u64, _: &mut [u8]) -> std::io::Result<()> {
        Err(std::io::Error::other("the restore reads manifests only"))
    }
}

#[devkit::test]
fn a_restart_remembers_from_saved_memory_and_later_materials() {
    use sinex_source_core::binding::Reader;
    let older = MaterialId::new();
    let newer = MaterialId::new();
    let mut saved = Known::new();
    for uid in [1, 2, 3] {
        saved.insert(
            uid,
            sinex_model::RecordLocation {
                material: older,
                record_offset: u64::from(uid) * 100,
            },
        );
    }
    let memory = memory_of(&saved, &Flags::new(), Some(99));
    let manifest = sinex_model::Manifest::from_json(json!({
        "media_type": "message/rfc822", "uid_validity": 99, "uids": [5, 6],
        "expunged": [2], "records": [[0, 10], [10, 20]],
    }));
    let cursor = json!({"uid_validity": 99, "uid_next": 7, "material": newer,
        "part_index": 3, "through": 10});
    let mut reader = ImapReader::new(mail(1, None, None));
    assert_eq!(reader.history_from(&cursor), Some(newer));
    let more = reader
        .restore(
            &cursor,
            sinex_source_core::binding::StoredMaterial {
                admitted: Some(10),
                reference: sinex_model::MaterialRef {
                    id: newer,
                    input: None,
                    blob: String::new(),
                    length: 20,
                    part_index: 3,
                    previous_part: Some(older),
                    parser: "rfc5322-mail".into(),
                    parser_version: 1,
                    manifest,
                },
                bytes: std::sync::Arc::new(NoBytes),
                same_revision: true,
            },
        )
        .unwrap();
    assert!(more);
    reader.restore_memory(&memory, None, None).unwrap();
    reader.restored().unwrap();
    let uids: Vec<u32> = reader.known.keys().copied().collect();
    // UID 6 lies past the admitted cursor; UID 2 was expunged later.
    assert_eq!(uids, [1, 3, 5]);
    assert_eq!(reader.known[&5].material, newer);
}

/// The stored form of a polled material, as a restart is handed it.
fn stored(
    material: &NewMaterial,
    admitted: u64,
    previous: Option<MaterialId>,
) -> sinex_source_core::binding::StoredMaterial {
    sinex_source_core::binding::StoredMaterial {
        admitted: Some(admitted),
        reference: sinex_model::MaterialRef {
            id: material.id,
            input: None,
            blob: String::new(),
            length: admitted,
            part_index: 1,
            previous_part: previous,
            parser: "rfc5322-mail".into(),
            parser_version: SPEC.parser_version,
            manifest: material.manifest.clone(),
        },
        bytes: std::sync::Arc::new(NoBytes),
        same_revision: true,
    }
}

#[devkit::test]
fn a_renumbering_with_nothing_new_records_one_gap_and_keeps_stored_mail() {
    use sinex_source_core::StatelessParser;
    use sinex_source_core::binding::Reader;
    let mut reader = ImapReader::new(mail(
        server(vec![(4, M1), (7, M2)], 99, false),
        Some("secret"),
        None,
    ));
    let first = reader.poll(NOW, &Value::Null).unwrap().material.unwrap();
    let admitted = (first.cursor_at)(first.records[1].1).unwrap();
    // What the reader remembers under the old numbering, as it saves it.
    let mut old = Known::new();
    for (uid, record) in [(4u32, first.records[0]), (7, first.records[1])] {
        old.insert(
            uid,
            sinex_model::RecordLocation {
                material: first.id,
                record_offset: record.0 as u64,
            },
        );
    }
    let memory_before = memory_of(&old, &Flags::new(), Some(99));
    // The server renumbers the mailbox and holds nothing.
    reader.mail = mail(server(vec![], 100, false), Some("secret"), None);
    let reset = reader.poll(NOW, &admitted).unwrap().material.unwrap();
    assert!(reset.removed.is_empty());
    assert_eq!(
        reset.records.len(),
        1,
        "the gap and no message: {:?}",
        reset.manifest
    );
    let end = reset.records[0].1;
    let Some(sinex_source_core::drivers::StoredBytes::FramedMemory(bytes)) = &reset.stored else {
        panic!("the reader holds its answer in memory");
    };
    let member = reset.manifest.member_at(0).unwrap();
    let parsed = ImapParser
        .parse(
            &&bytes[..end],
            &sinex_source_core::RecordContext {
                location: None,
                manifest: &reset.manifest,
                member: Some(member),
            },
        )
        .unwrap();
    let [ImapRecord::Gap(gap)] = &parsed[..] else {
        panic!("{parsed:?}");
    };
    assert_eq!(
        (gap.stream.as_str(), gap.reason.as_str(), gap.start),
        ("communication.imap:INBOX", "provider", None)
    );
    assert!(gap.end.is_some());
    let after = (reset.cursor_at)(end).unwrap();
    let cursor: Cursor = serde_json::from_value(after.clone()).unwrap();
    assert_eq!((cursor.uid_validity, cursor.uid_next), (Some(100), 1));
    // The next poll of the new numbering finds none of the old UIDs and
    // removes nothing: the reader forgot them with their numbering.
    for _ in 0..2 {
        reader.mail = mail(server(vec![], 100, false), Some("secret"), None);
        let next = reader.poll(NOW, &after).unwrap();
        assert!(next.material.is_none(), "one gap, recorded once");
    }
    assert!(reader.known.is_empty());
    // A restart is handed the new numbering's material, then the memory
    // saved under the old one. It uses neither for a removal.
    let mut restarted = ImapReader::new(mail(server(vec![], 100, false), Some("secret"), None));
    assert!(
        restarted
            .restore(&after, stored(&reset, end as u64, Some(first.id)))
            .unwrap()
    );
    restarted
        .restore_memory(&memory_before, None, None)
        .unwrap();
    restarted.restored().unwrap();
    assert!(restarted.known.is_empty());
    assert!(restarted.poll(NOW, &after).unwrap().material.is_none());
}

#[devkit::test]
fn a_saved_memory_is_used_only_for_the_numbering_it_was_made_under() {
    use sinex_source_core::binding::Reader;
    let mut known = Known::new();
    known.insert(
        4,
        sinex_model::RecordLocation {
            material: MaterialId::new(),
            record_offset: 0,
        },
    );
    // A cursor a renumbering left with no material of its own: the saved
    // memory is all a restart is handed, and the first poll decides.
    let cursor = json!({"uid_validity": 100, "uid_next": 1, "part_index": 0});
    for (made_under, kept) in [(Some(100), true), (Some(99), false), (None, false)] {
        let mut reader = ImapReader::new(mail(server(vec![], 100, false), Some("secret"), None));
        reader
            .restore_memory(&memory_of(&known, &Flags::new(), made_under), None, None)
            .unwrap();
        reader.restored().unwrap();
        let polled = reader.poll(NOW, &cursor).unwrap();
        // Only a memory of this numbering names a message the server no
        // longer holds.
        assert_eq!(
            polled.material.is_some_and(|m| m.removed.len() == 1),
            kept,
            "{made_under:?}"
        );
    }
    // A memory saved before memories named their numbering has that of the
    // material it was saved with.
    let part = |validity: u32| sinex_model::MaterialRef {
        id: MaterialId::new(),
        input: None,
        blob: String::new(),
        length: 0,
        part_index: 0,
        previous_part: None,
        parser: "rfc5322-mail".into(),
        parser_version: 3,
        manifest: sinex_model::Manifest::from_json(json!({"uid_validity": validity})),
    };
    for (validity, kept) in [(100, true), (99, false)] {
        let mut reader = ImapReader::new(mail(server(vec![], 100, false), Some("secret"), None));
        reader
            .restore_memory(
                &memory_of(&known, &Flags::new(), None),
                Some(&part(validity)),
                None,
            )
            .unwrap();
        reader.restored().unwrap();
        let polled = reader.poll(NOW, &cursor).unwrap();
        assert_eq!(polled.material.is_some(), kept, "{validity}");
    }
}

#[devkit::test]
fn a_missing_or_malformed_search_answer_fails_the_poll_and_removes_nothing() {
    let mut known = Known::new();
    known.insert(
        4,
        sinex_model::RecordLocation {
            material: MaterialId::new(),
            record_offset: 0,
        },
    );
    let cursor = json!({"uid_validity": 99, "uid_next": 5, "part_index": 0});
    for answer in [
        "{tag} OK searched\r\n",
        "* SEARCH 7 x9\r\n{tag} OK searched\r\n",
    ] {
        let (port, server) = scripted(vec![
            ("LOGIN \"me@x\" \"secret\"", "{tag} OK\r\n".into()),
            ("SELECT \"INBOX\"", selected(Some(5), 99)),
            ("UID SEARCH UID 1:4", answer.into()),
        ]);
        let error = mail(port, Some("secret"), None)
            .poll(NOW, &cursor, &known, &Flags::new())
            .err()
            .expect("no answer about the mailbox is not an empty mailbox");
        assert!(error.to_string().contains("search"), "{error}");
        server.join().unwrap();
    }
    // A whole answer that lists no UID is one: the message is gone.
    let (port, server) = scripted(vec![
        ("LOGIN \"me@x\" \"secret\"", "{tag} OK\r\n".into()),
        ("SELECT \"INBOX\"", selected(Some(5), 99)),
        (
            "UID SEARCH UID 1:4",
            "* SEARCH\r\n{tag} OK searched\r\n".into(),
        ),
        ("UID FETCH 1:4 (UID FLAGS)", "{tag} OK\r\n".into()),
        (
            "UID FETCH 5:204 (UID FLAGS BODY.PEEK[])",
            "{tag} OK\r\n".into(),
        ),
        ("LOGOUT", "{tag} OK\r\n".into()),
    ]);
    let polled = mail(port, Some("secret"), None)
        .poll(NOW, &cursor, &known, &Flags::new())
        .unwrap();
    assert_eq!(polled.acquired.material.unwrap().removed.len(), 1);
    server.join().unwrap();
}

#[devkit::test]
fn a_flag_change_reads_the_message_again_and_an_unchanged_poll_reads_nothing() {
    use sinex_source_core::StatelessParser;
    use sinex_source_core::binding::Reader;
    let serving = |seen: &'static str| {
        mail(
            flagged(vec![(4, seen, M1), (7, "\\Recent", M2)], 99, false),
            Some("secret"),
            None,
        )
    };
    let mut reader = ImapReader::new(serving(""));
    let first = reader.poll(NOW, &Value::Null).unwrap().material.unwrap();
    assert_eq!(first.manifest.detail("flags"), &json!([[], []]));
    let admitted = (first.cursor_at)(first.records[1].1).unwrap();

    // The same flags, without the session's `\Recent`: nothing is read.
    reader.mail = mail(
        flagged(vec![(4, "", M1), (7, "", M2)], 99, false),
        Some("secret"),
        None,
    );
    assert!(reader.poll(NOW, &admitted).unwrap().material.is_none());

    // One message is marked read at the provider. It is read again, alone,
    // as the same message with its flags.
    reader.mail = serving("\\Seen $Label");
    let second = reader.poll(NOW, &admitted).unwrap().material.unwrap();
    assert_eq!(second.manifest.detail("uids"), &json!([4]));
    assert_eq!(
        second.manifest.detail("flags"),
        &json!([["$Label", "\\Seen"]])
    );
    assert!(second.removed.is_empty());
    assert_eq!(second.records.len(), 1);
    let Some(sinex_source_core::drivers::StoredBytes::FramedMemory(bytes)) = &second.stored else {
        panic!("the reader holds its answer in memory");
    };
    let member = |m: &NewMaterial, at: usize| m.manifest.member_at(at).unwrap().clone();
    assert_eq!(
        member(&second, 0).details["native_id"],
        member(&first, 0).details["native_id"],
        "the same message: its key does not change"
    );
    let parsed = ImapParser
        .parse(
            &&bytes[..second.records[0].1],
            &sinex_source_core::RecordContext {
                location: None,
                manifest: &second.manifest,
                member: Some(&member(&second, 0)),
            },
        )
        .unwrap();
    let [ImapRecord::Mail(message)] = &parsed[..] else {
        panic!("{parsed:?}");
    };
    assert_eq!(message.flags, ["$Label", "\\Seen"]);
    assert_eq!(message.subject.as_deref(), Some("one"));
    let after = (second.cursor_at)(second.records[0].1).unwrap();
    let cursor: Cursor = serde_json::from_value(after.clone()).unwrap();
    assert_eq!(cursor.uid_next, 8, "no new message was read");

    // Once admitted the message's reading is the new one, and a poll that
    // finds the same flags asks for no message.
    reader.mail = serving("\\Seen $Label");
    assert!(reader.poll(NOW, &after).unwrap().material.is_none());
    assert_eq!(reader.known[&4].material, second.id);
    assert_eq!(reader.known[&7].material, first.id);

    // A restart from the stored materials reads nothing again either, and
    // still sees a later change.
    let restarted = |serving: ImapMail| {
        let mut reader = ImapReader::new(serving);
        assert!(
            reader
                .restore(
                    &after,
                    stored(&second, second.records[0].1 as u64, Some(first.id))
                )
                .unwrap()
        );
        reader
            .restore(&after, stored(&first, first.records[1].1 as u64, None))
            .unwrap();
        reader.restored().unwrap();
        reader
    };
    let mut same = restarted(serving("\\Seen $Label"));
    assert_eq!(same.known[&4].material, second.id);
    assert!(same.poll(NOW, &after).unwrap().material.is_none());
    let mut later = restarted(serving("\\Seen"));
    let third = later.poll(NOW, &after).unwrap().material.unwrap();
    assert_eq!(third.manifest.detail("flags"), &json!([["\\Seen"]]));

    // The saved memory carries the flags as well.
    let mut flags = Flags::new();
    flags.insert(4, flags_digest(&["$Label", "\\Seen"]));
    let (validity, entries) = read_memory(&memory_of(&same.known, &flags, Some(99))).unwrap();
    assert_eq!(validity, Some(99));
    assert_eq!(
        entries
            .iter()
            .map(|(uid, _, f)| (*uid, *f))
            .collect::<Vec<_>>(),
        [(4, flags.get(&4).copied()), (7, None)]
    );
}

#[devkit::test]
fn a_message_read_before_flags_were_kept_takes_them_without_being_read_again() {
    let mut known = Known::new();
    known.insert(
        4,
        sinex_model::RecordLocation {
            material: MaterialId::new(),
            record_offset: 0,
        },
    );
    let cursor = json!({"uid_validity": 99, "uid_next": 5, "part_index": 0});
    // The exact commands: no message body is asked for.
    let (port, server) = scripted(vec![
        ("LOGIN \"me@x\" \"secret\"", "{tag} OK\r\n".into()),
        ("SELECT \"INBOX\"", selected(Some(5), 99)),
        ("UID SEARCH UID 1:4", "* SEARCH 4\r\n{tag} OK\r\n".into()),
        (
            "UID FETCH 1:4 (UID FLAGS)",
            "* 1 FETCH (UID 4 FLAGS (\\Seen))\r\n{tag} OK\r\n".into(),
        ),
        (
            "UID FETCH 5:204 (UID FLAGS BODY.PEEK[])",
            "{tag} OK\r\n".into(),
        ),
        ("LOGOUT", "{tag} OK\r\n".into()),
    ]);
    let polled = mail(port, Some("secret"), None)
        .poll(NOW, &cursor, &known, &Flags::new())
        .unwrap();
    assert!(polled.acquired.material.is_none());
    assert_eq!(polled.flags.get(&4), Some(&flags_digest(&["\\Seen"])));
    server.join().unwrap();
}

#[devkit::test]
fn an_unrepresentable_idle_timeout_fails_before_connecting() {
    let mut reader = mail(0, Some("synthetic"), None);
    reader.config.idle_seconds = u64::MAX;
    let error = Connection::open(&reader.config)
        .err()
        .expect("invalid timeout");
    assert!(error.to_string().contains("idle timeout"), "{error}");
}

#[devkit::test]
fn uid_coordinates_distinguish_equal_messages_and_survive_retries() {
    use sinex_model::EventPayload;
    use sinex_source_core::StatelessParser;
    const NO_ID: &str = "Subject: identical\r\n\r\nbody\r\n";
    let imap = mail(
        server(vec![(4, NO_ID), (7, NO_ID)], 99, false),
        Some("secret"),
        None,
    );
    let read = || {
        let material = imap.poll_fresh(&Value::Null).unwrap().material.unwrap();
        material
            .records
            .iter()
            .map(|(start, end)| {
                let context = sinex_source_core::RecordContext {
                    location: None,
                    manifest: &material.manifest,
                    member: material.manifest.member_at(*start),
                };
                super::super::mail::MailParser::default()
                    .parse(&&material.bytes[*start..*end], &context)
                    .unwrap()
                    .remove(0)
            })
            .collect::<Vec<_>>()
    };
    let first = read();
    let retry = read();
    assert_ne!(first[0].native_id, first[1].native_id);
    assert_eq!(first[0].native_id, retry[0].native_id);
    assert_eq!(first[1].native_id, retry[1].native_id);
    assert_eq!(first[0].message_id, None);
    assert_eq!(
        first[0]
            .evaluate(sinex_model::Class::Open)
            .unwrap()
            .equivalence_key,
        sinex_model::EquivalenceKey::of(
            "mail.message",
            &["account", "native_id"],
            &serde_json::to_value(&first[0]).unwrap()
        )
    );
}

#[devkit::test]
fn a_literal_longer_than_the_connection_sends_fails_without_allocating_its_claim() {
    for reply in [
        "* 1 FETCH (BODY[] {18446744073709551615}\r\nshort",
        "* 1 FETCH (BODY[] {10}\r\nshort",
    ] {
        let stream: Box<dyn Stream> = Box::new(std::io::Cursor::new(reply.as_bytes().to_vec()));
        let mut connection = Connection {
            reader: BufReader::new(stream),
            tag: 0,
        };
        let Err(error) = connection.read_line() else {
            panic!("a short literal was accepted")
        };
        assert!(error.to_string().contains("literal"), "{error}");
    }
    let stream: Box<dyn Stream> = Box::new(std::io::Cursor::new(
        b"* 1 FETCH (BODY[] {5}\r\nhello)\r\n".to_vec(),
    ));
    let mut connection = Connection {
        reader: BufReader::new(stream),
        tag: 0,
    };
    let line = connection.read_line().unwrap();
    assert_eq!(line.literals, vec![b"hello".to_vec()]);
}

#[devkit::test]
fn first_sight_takes_only_the_mailbox_position_and_never_opens_earlier_messages() {
    use sinex_source_core::Reader;
    for next in [None, Some(0), Some(5)] {
        let (port, handle) = scripted(vec![
            ("LOGIN \"me@x\" \"secret\"", "{tag} OK login\r\n".into()),
            ("SELECT \"INBOX\"", selected(next, 99)),
            ("LOGOUT", "{tag} OK bye\r\n".into()),
        ]);
        let mut reader = ImapReader::new(mail(port, Some("secret"), None));
        let result = reader.follow_from(NOW);
        handle.join().unwrap();
        if next != Some(5) {
            assert!(result.unwrap_err().to_string().contains("UIDNEXT"));
            continue;
        }
        let start = result.unwrap().unwrap();
        assert_eq!(start["uid_validity"], 99);
        assert_eq!(start["uid_next"], 5);
        let poll = |validity, cursor: &Value| {
            mail(
                server(vec![(4, M1), (7, M2)], validity, false),
                Some("secret"),
                None,
            )
            .poll_fresh(cursor)
        };
        let first = poll(99, &start).unwrap().material.unwrap();
        assert_eq!(first.manifest.detail("uids"), &json!([7]));
        let cursor = (first.cursor_at)(first.bytes.len()).unwrap();
        assert_eq!(cursor["follow_from_uid"], 5);
        assert!(poll(99, &cursor).unwrap().material.is_none());
        assert!(
            poll(100, &cursor)
                .err()
                .unwrap()
                .to_string()
                .contains("UIDVALIDITY changed")
        );
    }
}
