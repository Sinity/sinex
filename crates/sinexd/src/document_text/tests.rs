use super::extract::{Format, format, text};
use super::*;
use sinex_source_core::markup::text as markup_text;
use std::io::Write;

pub(crate) fn zip_of(members: &[(&str, &str)]) -> Vec<u8> {
    let mut bytes = Vec::new();
    {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(&mut bytes));
        for (name, content) in members {
            zip.start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(content.as_bytes()).unwrap();
        }
        zip.finish().unwrap();
    }
    bytes
}

#[devkit::test]
fn formats_come_from_the_bytes_and_text_from_the_extension() {
    assert_eq!(
        format("application/pdf", "/a/b.bin", b"%PDF-1.7").unwrap(),
        Some(Format::Pdf)
    );
    assert_eq!(
        format("text/plain", "/a/page.HTML", b"<p>x").unwrap(),
        Some(Format::Html)
    );
    assert_eq!(
        format("text/plain", "/a/notes.md", b"# x").unwrap(),
        Some(Format::Markdown)
    );
    assert_eq!(
        format("text/plain", "/a/readme", b"x").unwrap(),
        Some(Format::Text)
    );
    assert_eq!(format("image/png", "/a/b.png", b"\x89PNG").unwrap(), None);
    let docx = zip_of(&[("word/document.xml", "<w:p/>")]);
    assert_eq!(
        format("application/zip", "/a/b", &docx).unwrap(),
        Some(Format::Docx)
    );
    let odt = zip_of(&[
        ("mimetype", "application/vnd.oasis.opendocument.text"),
        ("content.xml", "<text:p/>"),
    ]);
    assert_eq!(
        format("application/zip", "/a/b", &odt).unwrap(),
        Some(Format::Odt)
    );
    let other = zip_of(&[("x.txt", "x")]);
    assert_eq!(format("application/zip", "/a/b.zip", &other).unwrap(), None);
    let truncated = &other[..other.len() / 2];
    assert!(format("application/zip", "/a/b.zip", truncated).is_err());
}

#[devkit::test]
fn markup_becomes_plain_text() {
    let html = r#"<html><head><title>A &amp; B</title><style>p{}</style></head>
        <body><h1>Heading</h1><p>One &lt;two&gt;&#x20;three&nbsp;four</p>
        <script>var x = "<p>";</script><ul><li>first</li><li>second &#8212; ok</li></ul></body></html>"#;
    let (title, read) = text(Format::Html, html.as_bytes()).unwrap();
    assert_eq!(title.as_deref(), Some("A & B"));
    assert_eq!(
        read,
        "Heading\nOne <two> three four\nfirst\nsecond \u{2014} ok"
    );
    let word = r#"<w:document><w:body><w:p><w:r><w:t>Zażółć</w:t></w:r><w:r><w:t xml:space="preserve"> gęślą</w:t></w:r></w:p><w:p><w:r><w:t>jaźń &amp; co</w:t></w:r></w:p></w:body></w:document>"#;
    assert_eq!(markup_text(word, &["w:p"], &[]), "Zażółć gęślą\njaźń & co");
    let (title, md) = text(Format::Markdown, "# Plan\n\nSteps.\n".as_bytes()).unwrap();
    assert_eq!(
        (title.as_deref(), md.as_str()),
        (Some("Plan"), "# Plan\n\nSteps.\n")
    );
    assert!(text(Format::Text, b"\xff\xfe").is_err());
}

#[devkit::test]
fn a_stored_document_requires_its_bytes_and_a_referenced_copy_gives_no_text() {
    let key = sinex_model::event_types::library::item_key("h", "/lib", "notes/page.html");
    let copy = sinex_model::event_types::library::FileCopy {
        scan: "scan".into(),
        part_index: 0,
        item: sinex_model::event_types::library::item_id(&key),
        item_key: key,
        scanned_at: sinex_model::Timestamp::from_unix_secs(1_800_000_000).unwrap(),
        host: "h".into(),
        root: "/lib".into(),
        path: "/lib/notes/page.html".into(),
        content: "blake3:00".into(),
        size: 10,
        sha256: String::new(),
        md5: String::new(),
        media_type: "text/plain".into(),
        width: None,
        height: None,
        duration_ms: None,
        stored: true,
        device: None,
        inode: None,
        modified_at: Some(sinex_model::Timestamp::from_unix_secs(1_800_000_000).unwrap()),
        moved_from: None,
        move_candidates: vec![],
        previous_content: None,
        vanished_at: None,
    };
    let event = Event::build(
        &copy,
        "library.scan",
        Origin::Record {
            location: sinex_model::RecordLocation {
                material: sinex_model::MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        sinex_model::Class::Open,
    )
    .unwrap();
    let d = DocumentText { pdf_reader: None };
    let mut video = event.clone();
    video.payload["media_type"] = serde_json::json!("video/mp4");
    assert_eq!(d.reads_for(&video), Reads::Nothing);
    let mut referenced = event.clone();
    referenced.payload["stored"] = serde_json::json!(false);
    assert_eq!(d.reads_for(&referenced), Reads::Nothing);
    let out = d
        .read_events(Input {
            event: &referenced,
            bytes: None,
        })
        .unwrap();
    assert_eq!(out.len(), 1);
    let reason = out[0].payload_as::<DocumentNoText>().unwrap();
    assert_eq!(reason.reason, NoTextReason::Located);
    assert_eq!(
        out[0].origin,
        Origin::Derived {
            parents: vec![referenced.id]
        }
    );
    assert_eq!(out[0].class, referenced.class);
    assert!(
        d.read_events(Input {
            event: &video,
            bytes: None
        })
        .unwrap()
        .is_empty()
    );

    let mut pdf = event.clone();
    pdf.payload["media_type"] = serde_json::json!("application/pdf");
    let graphics = pdf_document(&["10 10 40 50 re f\n"]);
    let outputs = DocumentText {
        pdf_reader: Some(pdf_reader().unwrap()),
    }
    .read_events(Input {
        event: &pdf,
        bytes: Some(&graphics),
    })
    .unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(
        outputs[0].payload_as::<DocumentNoText>().unwrap().reason,
        NoTextReason::NoExtractablePdfText
    );

    let archive = zip_of(&[("other.txt", "payload")]);
    for (media, bytes, reason) in [
        ("text/csv", None, NoTextReason::StructuredData),
        (
            "application/zip",
            Some(archive.as_slice()),
            NoTextReason::UnsupportedArchive,
        ),
        ("text/plain", Some(b"".as_slice()), NoTextReason::Empty),
    ] {
        let mut original = event.clone();
        original.payload["media_type"] = serde_json::json!(media);
        original.payload["path"] = serde_json::json!("/lib/example");
        let outputs = d
            .read_events(Input {
                event: &original,
                bytes,
            })
            .unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(
            outputs[0].payload_as::<DocumentNoText>().unwrap().reason,
            reason
        );
    }

    let env = Env::at(
        sinex_model::Timestamp::now(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let out = d
        .derive(
            Input {
                event: &event,
                bytes: Some(b"<title>T\0&#0;</title><p>Bo\0dy&#x0;</p>"),
            },
            &env,
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let t: DocumentTextPayload = out[0].payload_as().unwrap();
    assert_eq!(
        (t.format.as_str(), t.part, t.text.as_str()),
        ("html", 0, "T\nBody")
    );
    assert_eq!(t.title.as_deref(), Some("T"));
    assert_eq!(out[0].ts_orig.at, copy.modified_at);
    let mut other_copy = copy.clone();
    other_copy.path = "/lib/other/page.html".into();
    other_copy.item_key =
        sinex_model::event_types::library::item_key("h", "/lib", "other/page.html");
    other_copy.item = sinex_model::event_types::library::item_id(&other_copy.item_key);
    let other = Event::build(
        &other_copy,
        "library.scan",
        Origin::Record {
            location: sinex_model::RecordLocation {
                material: sinex_model::MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [1; 32],
        sinex_model::Class::Guarded,
    )
    .unwrap();
    let other_text = d
        .derive(
            Input {
                event: &other,
                bytes: Some(b"<title>T</title><p>Body</p>"),
            },
            &env,
        )
        .unwrap();
    assert_ne!(
        out[0].equivalence_key, other_text[0].equivalence_key,
        "identical bytes in different copies keep independent parents"
    );
    assert_eq!(other_text[0].class, sinex_model::Class::Guarded);
    let mut replayed = event.clone();
    replayed.id = sinex_model::EventId::new();
    let replayed_text = d
        .derive(
            Input {
                event: &replayed,
                bytes: Some(b"<title>T</title><p>Body</p>"),
            },
            &env,
        )
        .unwrap();
    assert_eq!(out[0].equivalence_key, replayed_text[0].equivalence_key);
    assert_eq!(
        replayed_text[0].origin,
        Origin::Derived {
            parents: vec![replayed.id]
        }
    );

    assert!(
        d.derive(
            Input {
                event: &event,
                bytes: None
            },
            &env
        )
        .is_err()
    );
}

#[devkit::test]
fn markup_keeps_quoted_angle_brackets_and_ignores_comments() {
    assert_eq!(
        markup_text(
            "<p title='x > y'>One</p><!-- hidden <p> --> <p>Two &#0000000000000000000065;</p>",
            &["p"],
            &[]
        ),
        "One\nTwo A"
    );
    assert!(text(Format::Html, b"\xff").is_err());
}

#[devkit::test]
fn installing_or_updating_the_pdf_reader_reprocesses_earlier_inputs() {
    let missing = DocumentText { pdf_reader: None };
    let installed = DocumentText {
        pdf_reader: Some("reader 1".into()),
    };
    let updated = DocumentText {
        pdf_reader: Some("reader 2".into()),
    };
    assert_ne!(PerEvent::version(&missing), PerEvent::version(&installed));
    assert_ne!(PerEvent::version(&installed), PerEvent::version(&updated));
}

pub(crate) fn pdf_document(pages: &[&str]) -> Vec<u8> {
    let kids = (0..pages.len())
        .map(|i| format!("{} 0 R", 4 + i * 2))
        .collect::<Vec<_>>()
        .join(" ");
    let mut objects = vec![
        "<< /Type /Catalog /Pages 2 0 R >>".to_owned(),
        format!("<< /Type /Pages /Kids [{kids}] /Count {} >>", pages.len()),
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".to_owned(),
    ];
    for contents in pages {
        let stream = objects.len() + 2;
        objects.push(format!("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 3 0 R >> >> /Contents {stream} 0 R >>"));
        objects.push(format!(
            "<< /Length {} >>\nstream\n{contents}endstream",
            contents.len()
        ));
    }
    let size = objects.len() + 1;
    let mut pdf = b"%PDF-1.4\n".to_vec();
    let mut offsets = Vec::new();
    for (index, object) in objects.iter().enumerate() {
        offsets.push(pdf.len());
        pdf.extend_from_slice(format!("{} 0 obj\n{object}\nendobj\n", index + 1).as_bytes());
    }
    let xref = pdf.len();
    pdf.extend_from_slice(format!("xref\n0 {size}\n0000000000 65535 f \n").as_bytes());
    for offset in offsets {
        pdf.extend_from_slice(format!("{offset:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!("trailer\n<< /Size {size} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n").as_bytes(),
    );
    pdf
}

#[devkit::test]
fn the_local_pdf_reader_extracts_the_stored_document() {
    assert!(
        pdf_reader().is_ok(),
        "the development shell provides pdftotext"
    );
    assert_eq!(
        pdf_pages(&pdf_document(&[
            "BT /F1 12 Tf 50 700 Td (Synthetic PDF) Tj ET\n"
        ]))
        .unwrap(),
        ["Synthetic PDF"]
    );
}

#[devkit::test]
fn html_titles_use_the_title_element_and_respect_quoted_attributes() {
    let (title, _) = text(
        Format::Html,
        b"<title-extra>Wrong</title-extra><title data-note='x > y'>Right &amp; complete</title>",
    )
    .unwrap();
    assert_eq!(title.as_deref(), Some("Right & complete"));
    assert_eq!(
        text(Format::Html, b"<title-extra>Wrong</title-extra>")
            .unwrap()
            .0,
        None
    );
}

#[devkit::test]
fn a_word_document_larger_than_one_read_is_read_in_pieces() {
    // Far more markup than one 64 KiB read, with a character and a tag cut
    // at read boundaries somewhere along the way.
    let paragraph = "<w:p><w:r><w:t>zażółć</w:t></w:r></w:p>";
    let body = paragraph.repeat(20_000);
    let docx = zip_of(&[(
        "word/document.xml",
        &format!("<w:document>{body}</w:document>"),
    )]);
    let (_, read) = text(Format::Docx, &docx).unwrap();
    assert_eq!(read.lines().count(), 20_000);
    assert!(read.lines().all(|line| line == "zażółć"));
}

#[devkit::test]
fn a_pdf_reader_that_does_not_finish_in_time_is_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let reader = dir.path().join("stuck-reader");
    std::fs::write(&reader, "#!/bin/sh\nexec sleep 60\n").unwrap();
    let mut permissions = std::fs::metadata(&reader).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&reader, permissions).unwrap();
    let error = pdf_pages_within(
        b"%PDF-1.4",
        std::time::Duration::from_millis(500),
        reader.to_str().unwrap(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("did not finish"), "{error}");
}

#[devkit::test]
fn the_pdf_time_limit_grows_with_the_document() {
    assert!(pdf_time(100 * 1024 * 1024) > pdf_time(1024 * 1024));
}

#[devkit::test]
fn structured_formats_are_excluded_before_fetch_even_when_previously_plain_text() {
    for path in [
        "/library/a.json",
        "/library/a.JSONL",
        "/library/a.ndjson",
        "/library/a.csv",
        "/library/a.TSV",
    ] {
        assert!(!super::extract::reads_bytes("text/plain", path));
        assert_eq!(format("text/plain", path, b"{}\n").unwrap(), None);
    }
    for media in [
        "application/json",
        "application/x-ndjson",
        "application/jsonl",
        "text/csv",
        "text/tab-separated-values",
    ] {
        assert!(!super::extract::reads_bytes(media, "/library/no-extension"));
    }
    for (media, path) in [
        ("text/plain", "notes.txt"),
        ("text/plain", "notes"),
        ("text/markdown", "notes.md"),
        ("text/html", "page.html"),
        ("application/pdf", "book.pdf"),
        ("application/zip", "book.zip"),
        (
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "book.docx",
        ),
        ("application/vnd.oasis.opendocument.text", "book.odt"),
    ] {
        assert!(super::extract::reads_bytes(media, path), "{media}: {path}");
    }
}

#[devkit::test]
fn plain_text_byte_ranges_start_at_the_original_indentation() {
    let original = "   λ\r\n\t\\u2603  \n";
    for format in [Format::Text, Format::Markdown] {
        let (_, body) = text(format, original.as_bytes()).unwrap();
        assert_eq!(body.as_bytes(), original.as_bytes());
        assert_eq!(&body.as_bytes()[3..5], "λ".as_bytes());
    }
}

#[devkit::test]
fn document_text_drops_nul() {
    let original = b"  A\0B\nC  ";
    assert_eq!(
        text(Format::Text, original).unwrap(),
        (None, "  AB\nC  ".into())
    );
    assert_eq!(
        text(Format::Markdown, b"# A\0B\nC\0D").unwrap(),
        (Some("AB".into()), "# AB\nCD".into())
    );
    let html = b"<title>A\0B&#0;</title><p>C\0D&#x0;</p>";
    assert_eq!(
        text(Format::Html, html).unwrap(),
        (Some("AB".into()), "AB\nCD".into())
    );
    let word = zip_of(&[("word/document.xml", "<w:p>A\0B&#0;C</w:p>")]);
    assert_eq!(text(Format::Docx, &word).unwrap(), (None, "ABC".into()));
    let odt = zip_of(&[("content.xml", "<text:p>A\0B&#0;C</text:p>")]);
    assert_eq!(text(Format::Odt, &odt).unwrap(), (None, "ABC".into()));
}

#[devkit::test]
fn pdf_text_drops_nul_without_changing_page_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let reader = dir.path().join("synthetic-reader");
    std::fs::write(
        &reader,
        "#!/bin/sh\nprintf 'A\\000B\\fC\\000D\\f' > \"$4\"\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&reader).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&reader, permissions).unwrap();
    let pages = pdf_pages_within(
        b"%PDF-1.4",
        std::time::Duration::from_secs(10),
        reader.to_str().unwrap(),
    )
    .unwrap();
    assert_eq!(pages, ["AB", "CD"]);
}

#[devkit::test]
fn a_captured_document_is_read_from_its_member() {
    let captured = DocumentCaptured {
        host: "h".into(),
        root: "/documents".into(),
        path: "notes/plan.md".into(),
        native_path_bytes: None,
        size: Some(16),
        modified_at: Some(sinex_model::Timestamp::from_unix_secs(1_800_000_000).unwrap()),
        media_type: Some("text/plain".into()),
        content: Some("blake3:00".into()),
        removed_at: None,
        located: false,
    };
    let build = |captured: &DocumentCaptured| {
        Event::build(
            captured,
            "knowledge.documents",
            Origin::Record {
                location: sinex_model::RecordLocation {
                    material: sinex_model::MaterialId::new(),
                    record_offset: 512,
                },
                output_index: 0,
            },
            ReadingOrder(0),
            [0; 32],
            sinex_model::Class::Guarded,
        )
        .unwrap()
    };
    let d = DocumentText { pdf_reader: None };
    let event = build(&captured);
    assert_eq!(d.reads_for(&event), Reads::Member);
    for unread in [
        DocumentCaptured {
            located: true,
            ..captured.clone()
        },
        DocumentCaptured {
            removed_at: captured.modified_at,
            content: None,
            ..captured.clone()
        },
        // File facts without contents, as the library records metadata-only roots.
        DocumentCaptured {
            content: None,
            media_type: None,
            ..captured.clone()
        },
        DocumentCaptured {
            path: "tables/data.csv".into(),
            ..captured.clone()
        },
    ] {
        assert_eq!(d.reads_for(&build(&unread)), Reads::Nothing, "{unread:?}");
    }
    let env = Env::at(
        sinex_model::Timestamp::now(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let out = d
        .derive(
            Input {
                event: &event,
                bytes: Some(b"# Plan\n\nSteps.\n"),
            },
            &env,
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let text: DocumentTextPayload = out[0].payload_as().unwrap();
    assert_eq!(text.path, "/documents/notes/plan.md");
    assert_eq!(text.format, "markdown");
    assert_eq!(text.content, "blake3:00");
    assert_eq!(text.text, "# Plan\n\nSteps.\n");
    assert!(text.record.contains("document.captured"));
    assert_eq!(out[0].class, sinex_model::Class::Guarded);
    assert_eq!(
        out[0].origin,
        Origin::Derived {
            parents: vec![event.id]
        }
    );
}

/// A ZIP that names an ODT's members but whose `mimetype` member cannot be
/// read is a failed read of a document, not an archive that is no document.
#[devkit::test]
fn a_document_archive_with_an_unreadable_mimetype_member_is_refused() {
    let mut bytes = Vec::new();
    {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(&mut bytes));
        let stored = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        zip.start_file("mimetype", stored).unwrap();
        zip.write_all(b"application/vnd.oasis.opendocument.text")
            .unwrap();
        zip.start_file("content.xml", stored).unwrap();
        zip.write_all(b"<text:p>x</text:p>").unwrap();
        zip.finish().unwrap();
    }
    // Change one stored byte so the member fails its checksum.
    let at = bytes
        .windows(12)
        .position(|w| w == b"opendocument")
        .unwrap();
    bytes[at] = b'O';
    let captured = DocumentCaptured {
        host: "h".into(),
        root: "/documents".into(),
        path: "notes/plan.zip".into(),
        native_path_bytes: None,
        size: Some(bytes.len() as u64),
        modified_at: Some(sinex_model::Timestamp::from_unix_secs(1_800_000_000).unwrap()),
        media_type: Some("application/zip".into()),
        content: Some("blake3:00".into()),
        removed_at: None,
        located: false,
    };
    let event = Event::build(
        &captured,
        "knowledge.documents",
        Origin::Record {
            location: sinex_model::RecordLocation {
                material: sinex_model::MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        sinex_model::Class::Guarded,
    )
    .unwrap();
    let env = Env::at(
        sinex_model::Timestamp::now(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let read = DocumentText { pdf_reader: None }.derive(
        Input {
            event: &event,
            bytes: Some(&bytes),
        },
        &env,
    );
    assert!(read.is_err(), "{read:?}");
}
