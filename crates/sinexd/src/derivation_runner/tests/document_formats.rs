use super::*;
use sinex_derivations::{Input, PerEvent, Reads};
use sinex_model::EventPayload;
use sinex_model::event_types::library::{DocumentNoText, DocumentText, FileCopy, NoTextReason};

fn copy(path: &str, content: &str, size: u64, record_offset: u64) -> Event {
    let item_key = sinex_model::event_types::library::item_key("box", "/library", path);
    let copy = FileCopy {
        scan: "synthetic-scan".into(),
        part_index: 0,
        item: sinex_model::event_types::library::item_id(&item_key),
        item_key,
        scanned_at: at(0),
        host: "box".into(),
        root: "/library".into(),
        path: format!("/library/{path}"),
        content: content.into(),
        size,
        sha256: String::new(),
        md5: String::new(),
        media_type: "text/plain".into(),
        width: None,
        height: None,
        duration_ms: None,
        stored: true,
        device: None,
        inode: None,
        modified_at: Some(at(0)),
        moved_from: None,
        move_candidates: vec![],
        previous_content: None,
        vanished_at: None,
    };
    Event::build(
        &copy,
        "library.scan",
        location(record_offset),
        ReadingOrder(0),
        *blake3::hash(path.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

/// The previous version's generic text output, with a small synthetic text instead
/// of constructing an oversized public fixture.
struct PreviousDocumentText;
impl PerEvent for PreviousDocumentText {
    const NAME: &'static str = "document.text";
    const VERSION: u32 = 1;
    const INPUTS: &'static [&'static str] = &[FileCopy::EVENT_TYPE];
    const OUTPUTS: &'static [&'static str] = &[DocumentText::EVENT_TYPE];
    const READS: Reads = Reads::Nothing;
    fn derive(
        &self,
        input: Input<'_>,
        _: &Env,
    ) -> Result<Vec<Event>, sinex_derivations::ComputationError> {
        let copy: FileCopy = input.event.payload_as().unwrap();
        let payload = DocumentText {
            record: serde_json::to_string(&(
                &input.event.source,
                &input.event.event_type,
                sinex_model::record::identity(input.event),
            ))
            .unwrap(),
            content: copy.content,
            path: copy.path,
            format: "text".into(),
            part: 0,
            title: None,
            text: "previous generic text".into(),
            reader: "sinexd".into(),
            modified_at: copy.modified_at,
        };
        Ok(vec![
            Event::build(
                &payload,
                Self::NAME,
                Origin::Derived {
                    parents: vec![input.event.id],
                },
                ReadingOrder(0),
                input.event.record_hash,
                input.event.class,
            )
            .unwrap(),
        ])
    }
}

#[devkit::test]
async fn structured_inputs_skip_blob_reads_and_replay_replaces_text(db: devkit::pg::TestDatabase) {
    let directory = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(directory.path()).unwrap();
    let w = World::with_store(db, vec![], Some(blobs.clone())).await;
    let mut read_conn = <sqlx::PgConnection as sqlx::Connection>::connect(&w.url)
        .await
        .unwrap();
    let original = b"{\"text\":\"original structured content\"}\n";
    let structured_blob = blobs.put(original).unwrap();
    let plain = b"complete plain document";
    let plain_blob = blobs.put(plain).unwrap();
    let events = vec![
        copy("dataset.jsonl", &structured_blob, 348_589_691, 0),
        copy("records.NDJSON", &structured_blob, original.len() as u64, 1),
        copy("notes.txt", &plain_blob, plain.len() as u64, 2),
    ];
    w.admit(events.clone()).await;
    // Both readers use the same catalog. Corrupt only the structured frame in
    // a synthetic segment copy: fetching it must fail while plain text remains
    // readable and the original store's bytes remain intact.
    let structured = blobs
        .locate(&mut read_conn, &structured_blob)
        .await
        .unwrap();
    let descriptor =
        hashed_blobs::Extent::decode(&blobs.descriptors(&structured).unwrap()[0]).unwrap();
    let mut segment = std::fs::read(directory.path().join(&descriptor.segment)).unwrap();
    segment[descriptor.offset as usize..descriptor.end() as usize].fill(0);
    let reader_directory = tempfile::tempdir().unwrap();
    let target = reader_directory.path().join(&descriptor.segment);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(target, segment).unwrap();
    let reader_blobs = Blobs::open(reader_directory.path()).unwrap();
    assert!(reader_blobs.read(&structured).is_err());
    let readable = reader_blobs
        .locate(&mut read_conn, &plain_blob)
        .await
        .unwrap();
    assert_eq!(reader_blobs.read(&readable).unwrap(), plain);
    let mut old = w
        .driver_with(vec![], vec![Box::new(PreviousDocumentText)])
        .await;
    old.catch_up().await.unwrap();
    assert_eq!(w.live::<DocumentText>().await.len(), 3);
    old.end_runs().await.unwrap();
    let mut current = w
        .driver_with(
            vec![],
            vec![Box::new(crate::document_text::DocumentText {
                pdf_reader: None,
            })],
        )
        .await
        .with_blobs(reader_blobs);
    let comparison = current.compare("document.text", None, 10).await.unwrap();
    assert_eq!(comparison.removed, 2);
    current
        .switch("document.text", comparison.id.unwrap(), "test")
        .await
        .unwrap();
    current.catch_up().await.unwrap();
    let outputs = w.live::<DocumentText>().await;
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].text.as_bytes(), plain);
    let skipped = w.live::<DocumentNoText>().await;
    assert_eq!(skipped.len(), 2);
    assert!(
        skipped
            .iter()
            .all(|row| row.reason == NoTextReason::StructuredData)
    );
    assert_eq!(current.counts["document.text"].failed, 0);
    assert_eq!(w.live::<FileCopy>().await.len(), 3);
    assert_eq!(
        blobs
            .read(
                &blobs
                    .locate(&mut read_conn, &structured_blob)
                    .await
                    .unwrap()
            )
            .unwrap(),
        original
    );
    assert_eq!(
        w.count("SELECT commit_seq FROM core.consumer_positions WHERE consumer = 'derivation/document.text'")
            .await,
        w.count("SELECT max(commit_seq) FROM core.events WHERE event_type='library.copy'")
            .await
    );
    current.catch_up().await.unwrap();
    assert_eq!(w.live::<DocumentText>().await, outputs);
    assert_eq!(
        blobs
            .read(
                &blobs
                    .locate(&mut read_conn, &structured_blob)
                    .await
                    .unwrap()
            )
            .unwrap(),
        original
    );
}

/// Members of one material share one manifest decode and one location of its
/// bytes within a pass, however many of its members are documents.
#[devkit::test]
async fn members_of_one_material_load_its_manifest_once(db: devkit::pg::TestDatabase) {
    use sinex_model::event_types::documents::DocumentCaptured;
    let directory = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(directory.path()).unwrap();
    let w = World::with_store(db, vec![], Some(blobs.clone())).await;
    let texts = ["first note", "second note", "third note", "fourth note"];
    let bytes: Vec<u8> = texts.concat().into_bytes();
    let blob = blobs.put(&bytes).unwrap();
    let mut offset = 0;
    let members: Vec<_> = texts
        .iter()
        .enumerate()
        .map(|(i, text)| {
            let member = json!({"path": format!("notes/{i}.txt"), "stream_offset": offset, "length": text.len()});
            offset += text.len() as u64;
            member
        })
        .collect();
    let material = MaterialId::new();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    sqlx::query("INSERT INTO core.blobs (hash, size, status) VALUES ($1, $2, 'present') ON CONFLICT DO NOTHING")
        .bind(&blob)
        .bind(bytes.len() as i64)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO raw.materials (id, blob, length, manifest, parser, parser_version) VALUES ($1, $2, $3, $4, 'synthetic', 1)")
        .bind(material.0)
        .bind(&blob)
        .bind(bytes.len() as i64)
        .bind(json!({ "members": members }))
        .execute(&mut conn)
        .await
        .unwrap();
    let events: Vec<_> = members
        .iter()
        .enumerate()
        .map(|(i, member)| {
            Event::build(
                &DocumentCaptured {
                    host: "box".into(),
                    root: "/documents".into(),
                    path: format!("notes/{i}.txt"),
                    native_path_bytes: None,
                    size: Some(texts[i].len() as u64),
                    modified_at: Some(at(0)),
                    media_type: Some("text/plain".into()),
                    content: Some(format!("blake3:{i:02}")),
                    removed_at: None,
                    located: false,
                },
                "knowledge.documents",
                Origin::Record {
                    location: RecordLocation {
                        material,
                        record_offset: member["stream_offset"].as_u64().unwrap(),
                    },
                    output_index: 0,
                },
                ReadingOrder(i as i64),
                *blake3::hash(texts[i].as_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap()
        })
        .collect();
    w.admit(events).await;
    let mut runner = w
        .driver_with(
            vec![],
            vec![Box::new(crate::document_text::DocumentText {
                pdf_reader: None,
            })],
        )
        .await
        .with_blobs(blobs);
    runner.catch_up().await.unwrap();
    let mut read: Vec<_> = w
        .live::<DocumentText>()
        .await
        .into_iter()
        .map(|output| output.text)
        .collect();
    read.sort();
    let mut expected: Vec<_> = texts.iter().map(|text| (*text).to_owned()).collect();
    expected.sort();
    assert_eq!(read, expected);
    assert_eq!(runner.counts["document.text"].failed, 0);
    assert_eq!(runner.bytes.material_loads, 1);
}
