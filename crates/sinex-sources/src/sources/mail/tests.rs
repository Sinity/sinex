use super::*;
use sinex_model::Class;

const MESSAGE: &[u8] = b"From 1234@xxx Tue Mar 05 10:00:00 +0000 2024\n\
X-GM-THRID: 1790000000000000001\n\
X-Gmail-Labels: Inbox,\"Important\",Category Updates\n\
Message-ID: <abc@example.com>\n\
Date: Tue, 05 Mar 2024 10:00:00 +0100\n\
From: Ann Example <ann@example.com>\n\
To: bob@example.com, \"Carl\" <carl@example.com>\n\
Subject: =?UTF-8?Q?Za=C5=BC=C3=B3=C5=82=C4=87?=\n\
References: <a@x> <b@x>\n\
MIME-Version: 1.0\n\
Content-Type: multipart/mixed; boundary=\"b\"\n\
\n\
--b\n\
Content-Type: text/plain; charset=utf-8\n\
\n\
Hello\n\
>From the archive\n\
--b\n\
Content-Type: application/pdf; name=\"r.pdf\"\n\
Content-Disposition: attachment; filename=\"r.pdf\"\n\
Content-Transfer-Encoding: base64\n\
\n\
aGVsbG8=\n\
--b--\n";

#[devkit::test]
fn reads_headers_labels_text_and_attachments() {
    let m = MailParser::default()
        .parse(&MESSAGE, &sinex_source_core::RecordContext::none())
        .unwrap();
    let m = &m[0];
    assert_eq!(m.message_id.as_deref(), Some("abc@example.com"));
    assert_eq!(m.subject.as_deref(), Some("Zażółć"));
    assert_eq!(m.date, Timestamp::from_unix_secs(1_709_629_200).ok());
    assert_eq!(m.from, vec!["Ann Example <ann@example.com>"]);
    assert_eq!(m.to, vec!["bob@example.com", "Carl <carl@example.com>"]);
    assert_eq!(m.labels, vec!["Inbox", "Important", "Category Updates"]);
    assert_eq!(m.thread_id.as_deref(), Some("1790000000000000001"));
    assert_eq!(m.references, vec!["a@x", "b@x"]);
    // The newline before a boundary belongs to the boundary (RFC 2046).
    assert_eq!(m.text.as_deref(), Some("Hello\nFrom the archive"));
    assert_eq!(m.attachments.len(), 1);
    assert_eq!(m.attachments[0].filename.as_deref(), Some("r.pdf"));
    assert_eq!(m.attachments[0].size, 5);
    assert!(!m.html_only);
}

#[devkit::test]
fn a_message_without_id_or_date_keeps_both_unknown() {
    let m = MailParser::default()
        .parse(
            &&b"Subject: x\n\nbody\n"[..],
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(m[0].message_id, None);
    assert_eq!(m[0].native_id, None);
    assert_eq!(
        sinex_model::EventPayload::evaluate(&m[0], sinex_model::Class::Open)
            .unwrap()
            .equivalence_key,
        None
    );
    assert_eq!(m[0].date, None);
}

#[devkit::test]
fn maildir_selects_message_files() {
    let d = MAILDIR_FILES.at(PathBuf::from("/m"), "h".into());
    assert!((d.directory.select)("INBOX/cur/1.host:2,S"));
    assert!((d.directory.select)("new/2.host"));
    assert!(!(d.directory.select)("INBOX/tmp/3"));
    assert!(!(d.directory.select)("dovecot.index"));
}

fn parse(raw: &[u8]) -> MailMessage {
    MailParser::default()
        .parse(&raw, &sinex_source_core::RecordContext::none())
        .unwrap()
        .remove(0)
}

#[devkit::test]
fn an_mbox_frames_one_record_per_message_and_unquotes_from_lines() {
    let mbox = b"From a@x Mon Jan  1 00:00:00 2024\n\
Message-ID: <one@x>\n\
Subject: one\n\
\n\
>From the start\n\
>>From twice quoted\n\
\n\
From b@x Mon Jan  1 00:00:01 2024\n\
Message-ID: <two@x>\n\
Subject: two\n\
\n\
body\n";
    let (records, _) = MBOX.framer.frame(mbox);
    assert_eq!(records.len(), 2);
    let first = parse(&mbox[records[0].0..records[0].1]);
    assert_eq!(first.message_id.as_deref(), Some("one@x"));
    assert_eq!(
        first.text.as_deref().map(str::trim_end),
        Some("From the start\n>From twice quoted"),
        "one level of quoting is undone"
    );
    assert_eq!(
        parse(&mbox[records[1].0..records[1].1]).subject.as_deref(),
        Some("two")
    );
}

#[devkit::test]
fn html_only_groups_and_an_unreadable_date() {
    let m = parse(
        b"Message-ID: <h@x>\n\
Date: not a date\n\
To: Team: a@x, b@x;\n\
Content-Type: text/html; charset=utf-8\n\
\n\
<p>hi</p>\n",
    );
    assert!(m.html_only);
    assert_eq!(m.text, None);
    assert_eq!(m.date, None, "an unreadable date stays unknown");
    assert_eq!(m.to, vec!["a@x", "b@x"]);
}

#[devkit::test]
fn a_maildir_file_keeps_its_from_lines() {
    let m = parse(b"Message-ID: <m@x>\n\n>From here\n");
    assert_eq!(m.text.as_deref().map(str::trim_end), Some(">From here"));
}

fn walked(
    root: &std::path::Path,
) -> (
    sinex_source_core::drivers::dir_snapshot::DirSnapshot,
    sinex_source_core::drivers::dir_snapshot::DirState,
) {
    (
        MAILDIR_FILES.at(root.to_path_buf(), "h".into()),
        sinex_source_core::drivers::dir_snapshot::DirState::default(),
    )
}

#[devkit::test]
fn a_deleted_maildir_message_is_removed_where_it_was_read() {
    let owned = tempfile::tempdir().unwrap();
    let root = owned.path();
    std::fs::create_dir_all(root.join("cur")).unwrap();
    std::fs::create_dir_all(root.join("new")).unwrap();
    std::fs::write(root.join("cur/1.host:2,S"), "Message-ID: <1@x>\n\none\n").unwrap();
    std::fs::write(root.join("new/2.host"), "Message-ID: <2@x>\n\ntwo\n").unwrap();
    let (driver, mut state) = walked(root);
    let first = driver
        .poll(
            sinex_model::Timestamp::now,
            &serde_json::Value::Null,
            &mut state,
        )
        .unwrap();
    let first = first.material.unwrap();
    let path_at = |m: &sinex_source_core::drivers::NewMaterial, record_offset: u64| {
        m.manifest
            .member_at(record_offset as usize)
            .map(|member| member.path.clone())
    };
    let admitted = (first.cursor_at)(first.records.last().unwrap().1).unwrap();
    // A flag change renames the file; a deletion removes it.
    std::fs::rename(root.join("cur/1.host:2,S"), root.join("cur/1.host:2,RS")).unwrap();
    std::fs::remove_file(root.join("new/2.host")).unwrap();
    let second = driver
        .poll(sinex_model::Timestamp::now, &admitted, &mut state)
        .unwrap()
        .material
        .unwrap();
    let mut removed: Vec<Option<String>> = second
        .removed
        .iter()
        .map(|location| {
            assert_eq!(location.material, first.id);
            path_at(&first, location.record_offset)
        })
        .collect();
    removed.sort();
    assert_eq!(
        removed,
        [
            Some("cur/1.host:2,S".to_owned()),
            Some("new/2.host".to_owned())
        ]
    );
    // The renamed file is read again; the removal markers read as nothing.
    let chunks = sinex_source_core::drain(
        &Stateless(MailParser::default()),
        sinex_source_core::DrainInput {
            source: "communication.maildir",
            class: Class::Open,
            material: second.id,
            bytes: second.record_bytes(),
            records: &second.records,
            carry: serde_json::Value::Null,
            reading_order: &|_| sinex_model::ReadingOrder(0),
            limits: sinex_source_core::Limits::default(),
            manifest: &second.manifest,
        },
    )
    .unwrap();
    let events: usize = chunks
        .into_iter()
        .flat_map(|c| c.outcomes)
        .map(|o| match o {
            sinex_model::RecordOutcome::Events { events, .. } => events.len(),
            sinex_model::RecordOutcome::Failure { reason, .. } => panic!("{reason}"),
        })
        .sum();
    assert_eq!(events, 1);
}

#[devkit::test]
fn blind_copy_recipients_survive_a_non_utf8_body() {
    let mail = parse_message(b"Message-ID: <synthetic@example.org>\r\nFrom: sender@example.org\r\nBcc: Hidden <hidden@example.org>\r\nContent-Type: text/plain; charset=iso-8859-1\r\n\r\nCaf\xe9\r\n").unwrap();
    assert_eq!(mail.message_id.as_deref(), Some("synthetic@example.org"));
    assert_eq!(mail.bcc, ["Hidden <hidden@example.org>"]);
    assert!(mail.text.as_deref().unwrap().contains("Caf\u{e9}"));
}

#[devkit::test]
fn the_epoch_is_a_known_mail_date() {
    let mail = parse_message(b"Date: Thu, 01 Jan 1970 00:00:00 +0000\r\n\r\nbody").unwrap();
    assert_eq!(mail.date, Timestamp::from_unix_secs(0).ok());
    assert!(
        parse_message(b"Date: not a date\r\n\r\nbody")
            .unwrap()
            .date
            .is_none()
    );
}

#[devkit::test]
fn maildir_coordinates_distinguish_equal_messages_and_survive_flag_changes() {
    use sinex_model::{EventPayload, Manifest};
    let raw = &b"Subject: identical\n\nbody\n"[..];
    let read = |host: &str, root: &str, path: &str| {
        let manifest = Manifest::from_json(serde_json::json!({
            "host": host, "path": root,
            "members": [{"path": path, "stream_offset": 0, "length": raw.len()}],
        }));
        let context = RecordContext {
            location: None,
            manifest: &manifest,
            member: manifest.member_at(0),
        };
        MaildirParser.parse(&raw, &context).unwrap().remove(0)
    };
    let original = read("h", "/mail", "INBOX/new/one");
    let renamed = read("h", "/mail", "INBOX/cur/one:2,RS");
    assert_eq!(original.native_id, renamed.native_id);
    assert_eq!(
        original
            .evaluate(sinex_model::Class::Open)
            .unwrap()
            .equivalence_key,
        sinex_model::EquivalenceKey::of(
            "mail.message",
            &["native_id"],
            &serde_json::to_value(&original).unwrap()
        )
    );
    for other in [
        read("h", "/mail", "INBOX/new/two"),
        read("h", "/mail", "Archive/new/one"),
        read("h", "/other", "INBOX/new/one"),
        read("other", "/mail", "INBOX/new/one"),
    ] {
        assert_ne!(original.native_id, other.native_id);
        assert_eq!(original.text, other.text);
        assert_eq!(other.message_id, None);
    }
    let top_level = read("h", "/mail", "new/one");
    assert!(
        top_level.native_id.is_some(),
        "top-level Maildir has an empty folder name"
    );
}

#[devkit::test]
fn equal_mbox_messages_without_ids_use_their_own_locations() {
    use sinex_model::EventPayload;
    let message = b"From a@x Mon Jan  1 00:00:00 2024\nSubject: x\n\nbody\n\n";
    let mbox = [message.as_slice(), message.as_slice()].concat();
    let (records, _) = MBOX.framer.frame(&mbox);
    assert_eq!(records.len(), 2);
    for (start, end) in records {
        let parsed = parse(&mbox[start..end]);
        assert_eq!(parsed.message_id, None);
        assert_eq!(
            parsed
                .evaluate(sinex_model::Class::Open)
                .unwrap()
                .equivalence_key,
            None
        );
    }
}
#[devkit::test]
fn raw_byte_maildir_names_keep_identity_across_flag_changes() {
    use base64::Engine;
    let raw = &b"Subject: same\n\nbody\n"[..];
    let read = |path: &str, path_bytes: Option<&[u8]>| {
        let mut member = serde_json::json!({"path":path, "stream_offset":0,"length":raw.len()});
        if let Some(path_bytes) = path_bytes {
            member["native_path_bytes"] = base64::engine::general_purpose::STANDARD
                .encode(path_bytes)
                .into();
        }
        let manifest = sinex_model::Manifest::from_json(serde_json::json!({
            "host":"host", "path":"/mail", "members":[member],
        }));
        MaildirParser
            .parse(
                &raw,
                &RecordContext {
                    location: None,
                    manifest: &manifest,
                    member: manifest.member_at(0),
                },
            )
            .unwrap()
            .remove(0)
    };
    let raw_name = read("INBOX/new/a%FF", Some(b"INBOX/new/a\xff"));
    let renamed = read("INBOX/cur/a%FF:2,RS", Some(b"INBOX/cur/a\xff:2,RS"));
    let text = read("INBOX/new/a%FF", None);
    assert_eq!(raw_name.native_id, renamed.native_id);
    assert_ne!(raw_name.native_id, text.native_id);
    assert_eq!(raw_name.text, text.text);
}

#[devkit::test]
fn deeply_nested_mime_parts_parse_without_overflowing_the_stack() {
    // Each level is a multipart with its own boundary; the innermost part is
    // the text. Deep enough to overflow a test thread's 2 MiB stack if the
    // parse ran on it.
    let levels = 3_000;
    let mut message = String::from("Message-ID: <deep@example.com>\nMIME-Version: 1.0\n");
    for level in 0..levels {
        message.push_str(&format!(
            "Content-Type: multipart/mixed; boundary=\"b{level}\"\n\n--b{level}\n"
        ));
    }
    message.push_str("Content-Type: text/plain\n\ninnermost\n");
    for level in (0..levels).rev() {
        message.push_str(&format!("--b{level}--\n"));
    }
    let parsed = parse_message(message.as_bytes()).unwrap();
    assert_eq!(parsed.text.as_deref().map(str::trim), Some("innermost"));
}
