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
    // A previous reader has already passed this input. Starting the new
    // reader must leave that output and its original producer intact.
    let old_text = b"old original";
    let old_blob = blobs.put(old_text).unwrap();
    w.admit(vec![copy("old.txt", &old_blob, old_text.len() as u64, 0)])
        .await;
    let mut old = w
        .driver_with(vec![], vec![Box::new(PreviousDocumentText)])
        .await;
    old.catch_up().await.unwrap();
    old.end_runs().await.unwrap();

    let dense = format!("head{}tail", "\0".repeat(8192));
    let texts = [
        "first note",
        "second note",
        "third note",
        "fourth note",
        "headtail",
        &dense,
        "x",
    ];
    let bytes: Vec<u8> = texts.concat().into_bytes();
    let blob = blobs.put(&bytes).unwrap();
    let mut offset = 0;
    let mut members: Vec<_> = texts
        .iter()
        .enumerate()
        .map(|(i, text)| {
            let member = json!({"path": format!("notes/{i}.txt"), "stream_offset": offset, "length": text.len()});
            offset += text.len() as u64;
            member
        })
        .collect();
    // Identical logical bytes in a sparse and a dense member. The final
    // one-byte member declares a hole beyond the decoded document limit.
    let sparse = |size: u64, ranges: Value| {
        json!({
            "size": size, "sparse": ranges, "mode": 0, "uid": 0, "gid": 0,
            "inode": 1, "device_id": 1, "links": 1,
            "mtime_ns": "0", "atime_ns": "0", "ctime_ns": "0",
            "content_hash": vec![0u8; 32], "extended_attributes": []
        })
    };
    members[4]["node"] = sparse(
        dense.len() as u64,
        json!([
            {"offset":0,"length":4}, {"offset":dense.len()-4,"length":4}
        ]),
    );
    members[6]["node"] = sparse(
        sinex_source_core::drivers::export_archive::group::MAX_INDEXED_DOCUMENT_BYTES + 1,
        json!([{"offset":0,"length":1}]),
    );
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
        .bind(json!({ "members": members, "media_type":"application/x-tar", "scan_complete":true }))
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
                    size: Some(
                        member["node"]["size"]
                            .as_u64()
                            .unwrap_or(texts[i].len() as u64),
                    ),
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
    let mut source = EventBytes {
        blobs: Some(blobs.clone()),
        ..Default::default()
    };
    for event in &events[4..6] {
        assert_eq!(
            source.member_of(&mut conn, event).await.unwrap(),
            dense.as_bytes()
        );
    }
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
    let mut expected: Vec<_> = texts[..6]
        .iter()
        .map(|text| text.replace('\0', ""))
        .collect();
    expected.push("previous generic text".into());
    expected.sort();
    assert_eq!(read, expected);
    assert_eq!(runner.counts["document.text"].failed, 1);
    assert_eq!(runner.bytes.material_loads, 1);
    // The oversized input was refused once. A later commit is still
    // processed without returning to the bad member or the old output.
    w.admit(vec![copy("new.txt", &old_blob, old_text.len() as u64, 1)])
        .await;
    runner.catch_up().await.unwrap();
    assert_eq!(runner.counts["document.text"].failed, 1);
    assert_eq!(runner.bytes.material_loads, 1);
    let outputs = w.live::<DocumentText>().await;
    assert!(outputs.iter().any(|doc| doc.text.as_bytes() == old_text));
    let ids = sqlx::query_scalar::<_, uuid::Uuid>(
        "SELECT id FROM core.events WHERE event_type='document.text'",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap()
    .into_iter()
    .map(sinex_model::EventId)
    .collect::<Vec<_>>();
    let versions = derivations::producer_versions(&mut conn, &ids)
        .await
        .unwrap();
    let readers = versions
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["manifest"] == "document.text")
        .collect::<Vec<_>>();
    assert_eq!(readers.len(), 2);
    assert!(
        readers
            .iter()
            .any(|row| row["version"] == "1" && row["events"] == 1)
    );
}

/// Capture first, then remove the selected root. Extraction and the search
/// trace must use the stored member, never a second read of the original.
#[devkit::test]
async fn selected_documents_prune_before_open_and_trace_a_second_page_phrase(
    db: devkit::pg::TestDatabase,
) {
    use crate::binding_reader::{BindingReader, once};
    use crate::document_text::tests::{pdf_document, zip_of};
    use rustix::fs::inotify;
    use sinex_model::event_types::documents::DocumentCaptured;
    use sinex_query::Reference;
    use sinex_sources::sources::documents;
    use sinex_store::query;
    use std::mem::MaybeUninit;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("selected");
    let excluded = root.join("elsewhere");
    std::fs::create_dir_all(&excluded).unwrap();
    let pdf = pdf_document(&[
        "BT /F1 12 Tf 50 700 Td (Kingfisher above the marsh) Tj ET\n",
        "BT /F1 12 Tf 50 700 Td (Kingfisher returns) Tj ET\n",
    ]);
    let zip = zip_of(&[("misc.dat", "Kingfisher returns")]);
    std::fs::write(root.join("field-guide.pdf"), &pdf).unwrap();
    std::fs::write(excluded.join("other.pdf"), &pdf).unwrap();
    std::fs::write(root.join("unknown.zip"), &zip).unwrap();
    let watch = inotify::init(inotify::CreateFlags::NONBLOCK).unwrap();
    let included = inotify::add_watch(&watch, &root, inotify::WatchFlags::OPEN).unwrap();
    let omitted = inotify::add_watch(&watch, &excluded, inotify::WatchFlags::OPEN).unwrap();
    let blobs = Blobs::open(&dir.path().join("store")).unwrap();
    let world = World::with_store(db, vec![], Some(blobs.clone())).await;
    let mut conn = PgConnection::connect(&world.url).await.unwrap();
    let mut settings = sinex_source_core::Settings::new("fixture");
    settings.options = json!({"excluded_roots":[excluded]});
    let readers = documents::FORMAT
        .plan(&root, &settings)
        .unwrap()
        .into_iter()
        .map(|b| BindingReader::new(&documents::FORMAT, b).unwrap())
        .collect();
    once(&mut conn, &blobs, &world.handle, readers)
        .await
        .unwrap();
    let mut buffer = [MaybeUninit::uninit(); 1024];
    let mut events = inotify::Reader::new(watch, &mut buffer);
    let mut opened = [0, 0];
    loop {
        match events.next() {
            Ok(event) if event.wd() == omitted => opened[1] += 1,
            Ok(event) if event.wd() == included && event.file_name().is_none() => opened[0] += 1,
            Ok(_) => {}
            Err(rustix::io::Errno::WOULDBLOCK) => break,
            Err(error) => panic!("read directory watches: {error}"),
        }
    }
    assert!(opened[0] > 0);
    assert_eq!(opened[1], 0);
    std::fs::remove_dir_all(&root).unwrap();

    let mut runner = world
        .driver_with(
            vec![],
            vec![Box::new(crate::document_text::DocumentText {
                pdf_reader: Some(crate::document_text::pdf_reader().unwrap()),
            })],
        )
        .await
        .with_blobs(blobs.clone());
    runner.catch_up().await.unwrap();
    let originals = world.live::<DocumentCaptured>().await;
    assert_eq!(originals.len(), 2);
    let archive = originals
        .iter()
        .find(|doc| doc.path == "unknown.zip")
        .unwrap();
    assert_eq!(
        archive.content,
        Some(format!("blake3:{}", blake3::hash(&zip)))
    );
    let skipped = world.live::<DocumentNoText>().await;
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].reason, NoTextReason::UnsupportedArchive);

    let mut conn = world.index_fixture().await;
    let phrase = r#""kingfisher returns""#;
    assert!(search_fixture(&mut conn, "", phrase).await.is_empty());
    let hits = search_fixture(&mut conn, "guarded", phrase).await;
    assert_eq!(hits.len(), 1);
    let hit = query::read_live_event(&mut conn, &hits[0])
        .await
        .unwrap()
        .unwrap();
    let text = hit.payload_as::<DocumentText>().unwrap();
    assert_eq!(text.part, 2);
    assert_eq!(text.text, "Kingfisher returns");
    let Origin::Derived { parents } = hit.origin else {
        panic!("missing input")
    };
    assert_eq!(parents.len(), 1);
    let parent = query::read_live_event(&mut conn, &Reference::Event(parents[0].0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parent.payload_as::<DocumentCaptured>().unwrap().path,
        "field-guide.pdf"
    );
    let Origin::Record { location, .. } = parent.origin else {
        panic!("missing record")
    };
    let (blob, manifest): (String, Value) =
        sqlx::query_as("SELECT blob,manifest FROM raw.materials WHERE id=$1")
            .bind(location.material.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let manifest = sinex_model::Manifest::from_json(manifest);
    let member = manifest.member_at(location.record_offset as usize).unwrap();
    assert_eq!(member.path, "field-guide.pdf");
    let located = blobs.locate(&mut conn, &blob).await.unwrap();
    let read = |member: &sinex_model::Member| {
        blobs
            .read_range(&located, member.stream_offset, member.length)
            .unwrap()
    };
    assert_eq!(read(member), pdf);
    let other = manifest
        .members
        .iter()
        .find(|m| m.path == "unknown.zip")
        .unwrap();
    assert_eq!(read(other), zip);
}
