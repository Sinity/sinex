use super::*;
use std::io::Write;
use std::path::Path;

fn time_settings() -> sinex_model::time_settings::TimeSettings {
    sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).expect("fixture day setting")
}

fn request(items: Vec<Item>) -> Request {
    Request {
        items,
        account: Some("owner@example.test".into()),
        export_date: Some("2030-01-02".into()),
        host: "fixture-host".into(),
        zone: Some("UTC".into()),
        batch_events: None,
    }
}

fn detected(path: &Path) -> Item {
    Item {
        path: path.to_path_buf(),
        parser: None,
    }
}

fn named(path: &Path, parser: &str) -> Item {
    Item {
        path: path.to_path_buf(),
        parser: Some(parser.into()),
    }
}

#[test]
fn unparsed_capture_refuses_a_replaced_file_and_accepts_retry() {
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(&dir.path().join("store")).unwrap();
    let path = dir.path().join("input");
    let replaced = dir.path().join("replacement");
    std::fs::write(&path, b"first file").unwrap();
    let input = InputFile::open(&path).unwrap();
    std::fs::write(&replaced, b"other file").unwrap();
    std::fs::rename(replaced, &path).unwrap();

    let error = prepare_unparsed_file(&blobs.preparations(), &path, &input).unwrap_err();
    assert!(error.to_string().contains("file changed during capture"));

    let retry = InputFile::open(&path).unwrap();
    let (blob, length, observation) =
        prepare_unparsed_file(&blobs.preparations(), &path, &retry).unwrap();
    assert_eq!(blob, blobs.put(b"other file").unwrap());
    assert_eq!(length, 10);
    assert!(drivers::same_file(
        &observation,
        &drivers::file_revision(&path).unwrap()
    ));
}

async fn stage(db: &devkit::pg::TestDatabase, store: &Path, items: Vec<Item>) -> Report {
    let outcome = local(&db.url(None), store, request(items), time_settings())
        .await
        .unwrap();
    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    outcome
}

fn zip(path: &Path, members: &[(&str, String)]) {
    let mut writer = zip::ZipWriter::new(std::fs::File::create(path).unwrap());
    for (name, body) in members {
        writer
            .start_file(*name, zip::write::SimpleFileOptions::default())
            .unwrap();
        writer.write_all(body.as_bytes()).unwrap();
    }
    writer.finish().unwrap();
}

fn note(title: &str, created: i64) -> String {
    json!({"title": title, "textContent": "synthetic", "createdTimestampUsec": created,
        "userEditedTimestampUsec": created + 1, "isTrashed": false, "isPinned": false,
        "isArchived": false})
    .to_string()
}

fn chrome_history() -> String {
    json!({"Browser History": [
        {"url": "https://example.test/a", "title": "A", "time_usec": 1_565_000_000_000_001i64,
         "page_transition": "LINK"},
        {"url": "https://example.test/b", "title": "B", "time_usec": 1_565_000_000_000_002i64,
         "page_transition": "TYPED"}
    ]})
    .to_string()
}

/// A Takeout export in three parts: Keep notes in the first two (one of
/// them unreadable), Chrome history, members no parser reads, and a part
/// holding only those.
fn multipart_takeout(dir: &Path) -> [PathBuf; 3] {
    let parts = [
        dir.join("takeout-20300101T000000Z-001.zip"),
        dir.join("takeout-20300101T000000Z-002.zip"),
        dir.join("takeout-20300101T000000Z-003.zip"),
    ];
    zip(
        &parts[0],
        &[
            ("Takeout/archive_browser.html", "<html></html>".into()),
            (
                "Takeout/Keep/First.json",
                note("first", 1_739_887_192_500_000),
            ),
            ("Takeout/Keep/Broken.json", r#"{"title":"no time"}"#.into()),
            ("Takeout/Chrome/History.json", chrome_history()),
            ("Takeout/Travel/Trips.json", "{}".into()),
        ],
    );
    zip(
        &parts[1],
        &[(
            "Takeout/Keep/Second.json",
            note("second", 1_739_887_292_500_000),
        )],
    );
    zip(
        &parts[2],
        &[("Takeout/Drive/Document.pdf", "%PDF-1.7 synthetic".into())],
    );
    parts
}

// Check the serialized inventory as held by the operation and CLI.
fn files(outcome: &Report) -> Vec<Value> {
    outcome
        .inventory
        .files
        .iter()
        .map(|file| serde_json::to_value(file).unwrap())
        .collect()
}

fn accounting(file: &Value, source: &str) -> Accounting {
    serde_json::from_value(file["products"][source]["accounting"].clone())
        .unwrap_or_else(|e| panic!("{source}: {e}: {file}"))
}

#[devkit::test]
fn a_partly_read_takeout_cannot_relabel_finished_or_checkpointed_members() {
    let dir = tempfile::tempdir().unwrap();
    let parts = multipart_takeout(dir.path());
    let request = request(vec![detected(&parts[0])]);
    let original = request.plan().unwrap();
    let binding = original
        .bindings()
        .find(|(_, b)| b.source == "google.keep")
        .unwrap()
        .1
        .name
        .clone();
    let empty = Progress::new(original).inventory;
    let mut partial = empty.clone();
    let file = &mut partial.files[0];
    file.products
        .get_mut("browser.takeout-chrome-history")
        .unwrap()
        .state = ProductState::Read;
    file.products.get_mut("google.keep").unwrap().state = ProductState::Failed;
    sinex_sources::stage::mark_failed(&mut file.members, "google.keep", "synthetic failure");
    let retry = Progress::resumed(request.plan().unwrap(), partial.clone().into(), &[]).unwrap();
    assert_eq!(retry.pending.len(), 1);
    assert!(
        retry.pending[0]
            .bindings
            .iter()
            .all(|(_, binding)| binding.source == "google.keep")
    );
    zip(
        &parts[0],
        &[
            (
                "Takeout/Keep/First.json",
                note("first", 1_739_887_192_500_000),
            ),
            ("Takeout/Chrome/BrowserHistory.json", chrome_history()),
        ],
    );
    let fresh = Progress::new(request.plan().unwrap());
    assert!(
        fresh.inventory.files[0]
            .products
            .keys()
            .eq(empty.files[0].products.keys())
    );
    let mut checkpointed: SavedProgress = empty.clone().into();
    checkpointed.checkpoints.insert(
        binding,
        sinex_model::stage::Checkpoint {
            accounting: Accounting::default(),
        },
    );
    for saved in [partial.into(), checkpointed] {
        assert!(Progress::resumed(request.plan().unwrap(), saved, &[]).is_err());
    }
    let retry = Progress::resumed(request.plan().unwrap(), empty.into(), &[]).unwrap();
    assert_eq!(retry.inventory, fresh.inventory);
}

#[devkit::test]
async fn a_multipart_takeout_is_inventoried_and_accounted(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let export = dir.path().join("export");
    std::fs::create_dir(&export).unwrap();
    let parts = multipart_takeout(&export);
    let store = dir.path().join("store");
    let outcome = stage(&db, &store, vec![detected(&export)]).await;
    assert_eq!(outcome.result, Some(OperationResult::Ok));
    let files = files(&outcome);
    assert_eq!(files.len(), 3);

    // Every member of every part appears exactly once.
    for (file, part) in files.iter().zip(&parts) {
        assert_eq!(file["path"], json!(part));
        let mut archive = zip::ZipArchive::new(std::fs::File::open(part).unwrap()).unwrap();
        let listed: Vec<String> = (0..archive.len())
            .map(|i| archive.by_index(i).unwrap().name().to_owned())
            .collect();
        let inventoried: Vec<String> = file["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["name"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(inventoried, listed);
    }
    let member_outcome = |file: &Value, name: &str| {
        file["members"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap()["disposition"]
            .clone()
    };
    assert_eq!(member_outcome(&files[0], "Takeout/Keep/First.json"), "read");
    assert_eq!(
        member_outcome(&files[0], "Takeout/Travel/Trips.json"),
        "stored_not_interpreted"
    );
    assert_eq!(files[2]["reading"]["as"], "unparsed");

    // Each product's accounting balances and says what became of its records.
    let keep = accounting(&files[0], "google.keep");
    assert_eq!(keep.balanced(), Ok(()));
    assert_eq!((keep.framed, keep.read, keep.failures), (2, 1, 1));
    assert_eq!((keep.readings, keep.new), (1, 1));
    assert!(keep.first_failure.is_some());
    let chrome = accounting(&files[0], "browser.takeout-chrome-history");
    assert_eq!(chrome.balanced(), Ok(()));
    assert_eq!((chrome.framed, chrome.read, chrome.new), (2, 2, 2));
    let second = accounting(&files[1], "google.keep");
    assert_eq!((second.framed, second.new), (1, 1));
    let total: Accounting = outcome.counts.as_ref().unwrap().accounting.clone();
    assert_eq!(total.balanced(), Ok(()));
    assert_eq!(total.new, 4);
    assert_eq!(outcome.counts.as_ref().unwrap().stored_without_parser, 1);

    let mut conn = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    // The part no parser reads is kept whole, with no parser.
    let (parser, manifest): (Option<String>, Value) = sqlx::query_as(
        "SELECT m.parser, m.manifest FROM raw.materials m JOIN raw.inputs i ON i.id = m.input_id WHERE i.locator = $1",
    )
    .bind(parts[2].display().to_string())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(parser, None);
    assert_eq!(manifest["candidates"], json!([]));
    assert_eq!(manifest["account"], "owner@example.test");
    assert_eq!(manifest["export_date"], "2030-01-02");
    // Parsed readings are ordered by the stated export date, not the file's
    // modification time.
    let order: i64 = sqlx::query_scalar(
        "SELECT min(reading_order) FROM core.events WHERE source = 'google.keep'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let dated = sinex_source_core::binding::export_order("2030-01-02").unwrap();
    assert!(
        (dated..dated + (1 << 40)).contains(&order),
        "{order} is not ordered by the export date {dated}"
    );
    // The parts parsers read are kept whole too, as their original archives.
    let originals: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT m.blob) FROM raw.materials m WHERE m.manifest->>'role' = 'original-archive'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(originals, 2);
    // The stage is one operation that ended ok, with its scope as asked.
    let stored = sinex_store::stages::show(&mut conn, outcome.operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.result, Some(OperationResult::Ok));
    assert_eq!(stored.actor, "operator");
    assert_eq!(stored.scope["account"], "owner@example.test");
    assert_eq!(stored.inventory.inventory, outcome.inventory);
    assert!(stored.end_seq >= stored.start_seq);
}

#[devkit::test]
async fn identical_bytes_from_two_paths_are_two_materials_and_one_live_reading(
    db: devkit::pg::TestDatabase,
) {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("a.zip");
    zip(
        &first,
        &[
            ("Takeout/Keep/One.json", note("one", 1_739_887_192_500_000)),
            ("Takeout/Keep/Two.json", note("two", 1_739_887_192_600_000)),
        ],
    );
    let second = dir.path().join("b.zip");
    std::fs::copy(&first, &second).unwrap();
    let store = dir.path().join("store");
    let outcome = stage(&db, &store, vec![detected(&first)]).await;
    assert_eq!(accounting(&files(&outcome)[0], "google.keep").new, 2);
    let outcome = stage(&db, &store, vec![detected(&second)]).await;
    let again = accounting(&files(&outcome)[0], "google.keep");
    assert_eq!((again.new, again.same), (0, 2));

    let mut conn = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let originals: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raw.materials WHERE manifest->>'role' = 'original-archive'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(originals, 2);
    let live: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events e WHERE e.event_type <> 'source.coverage' AND e.id IN (SELECT event_id FROM core.live_equivalence UNION ALL SELECT event_id FROM core.live_locations)",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(live, 2);

    // The same unchanged path staged again is finished: nothing new is read.
    let outcome = stage(&db, &store, vec![detected(&first)]).await;
    let finished = accounting(&files(&outcome)[0], "google.keep");
    assert_eq!((finished.framed, finished.readings), (0, 0));
    let after: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raw.materials WHERE manifest->>'role' = 'original-archive'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(after, 2);
}

#[devkit::test]
async fn a_file_no_parser_recognises_is_kept_byte_for_byte(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let unknown = dir.path().join("unknown.bin");
    let bytes: Vec<u8> = (0..=255u8).cycle().take(70_000).collect();
    std::fs::write(&unknown, &bytes).unwrap();
    let store = dir.path().join("store");
    let first = stage(&db, &store, vec![detected(&unknown)]).await;
    assert_eq!(files(&first)[0]["reading"]["as"], "unparsed");
    let material: uuid::Uuid =
        serde_json::from_value(files(&first)[0]["material"].clone()).unwrap();
    // Staged again, it is a new material of the same input.
    let second = stage(&db, &store, vec![detected(&unknown)]).await;
    let again: uuid::Uuid = serde_json::from_value(files(&second)[0]["material"].clone()).unwrap();
    assert_ne!(material, again);

    let mut conn = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let rows: Vec<(Option<String>, Option<i32>, String, i64)> = sqlx::query_as(
        "SELECT m.parser, m.parser_version, m.blob, m.length FROM raw.materials m JOIN raw.inputs i ON i.id = m.input_id WHERE i.locator = $1 ORDER BY m.id",
    )
    .bind(unknown.display().to_string())
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    let blobs = Blobs::open(&store).unwrap();
    blobs.load(&mut conn).await.unwrap();
    for (parser, version, blob, length) in &rows {
        assert_eq!((parser, version), (&None, &None));
        assert_eq!(*length, bytes.len() as i64);
        assert_eq!(
            blobs
                .read(&blobs.locate(&mut conn, blob).await.unwrap())
                .unwrap(),
            bytes
        );
    }
    // Replay has nothing to read it with until a parser is assigned.
    let error = sinex_store::material_bytes::reference(&mut conn, MaterialId(material))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("stored without a parser"),
        "{error}"
    );
}

fn messenger_export(path: &Path) -> rusqlite::Connection {
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch(
        "CREATE TABLE threads (uid TEXT PRIMARY KEY, name TEXT);
         CREATE TABLE messages (uid TEXT PRIMARY KEY, thread_id TEXT, timestamp INTEGER, data JSON, author TEXT, text TEXT);
         INSERT INTO threads VALUES ('100', 'Book club');
         INSERT INTO messages VALUES ('mid.1', '100', 1700000000123, '{}', '200', 'hello');",
    ).unwrap();
    db
}

#[devkit::test]
async fn frozen_sqlite_copies_retain_each_original_and_replay_one_native_message(
    db: devkit::pg::TestDatabase,
) {
    const SOURCE: &str = "communication.messenger-sqlite";
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let path = dir.path().join("export.sqlite");
    let copy = dir.path().join("renamed.sqlite");
    drop(messenger_export(&path));
    let bytes = std::fs::read(&path).unwrap();
    std::fs::copy(&path, &copy).unwrap();
    let mut originals = Vec::new();
    for file in [&path, &copy] {
        let outcome = stage(&db, &store, vec![named(file, "messenger-sqlite")]).await;
        assert_eq!(outcome.counts.unwrap().stored_without_parser, 0);
        let inventory = &outcome.inventory.files[0];
        let original = inventory.material.unwrap();
        assert!(inventory.finished());
        let counts = &inventory.products[SOURCE].accounting;
        assert_eq!(
            (counts.read, counts.new, counts.same),
            if originals.is_empty() {
                (1, 1, 0)
            } else {
                (1, 0, 1)
            }
        );
        let parts = manifests(&db, file).await;
        let typed: Vec<Manifest> = parts
            .iter()
            .cloned()
            .map(|m| serde_json::from_value(m).unwrap())
            .collect();
        assert!(
            typed
                .iter()
                .any(|m| m.role == sinex_model::MaterialRole::Input
                    && m.media_type.as_deref() == Some("application/vnd.sqlite3"))
        );
        assert!(
            parts
                .iter()
                .any(|m| m["role"] == "records" && m["acquisition_material"] == json!(original)),
            "{parts:?}"
        );
        originals.push(original);
        std::fs::remove_file(file).unwrap();
    }
    assert_ne!(originals[0], originals[1]);
    let mut ctx =
        crate::reader_context::ReaderContext::open(&db.url(None), &store, time_settings())
            .await
            .unwrap();
    let mut names = Vec::new();
    for id in originals {
        let blob = sinex_store::material_bytes::material_blob(&mut ctx.read_conn, id)
            .await
            .unwrap()
            .unwrap();
        let located = ctx.blobs.locate(&mut ctx.read_conn, &blob).await.unwrap();
        assert_eq!(ctx.blobs.read(&located).unwrap(), bytes);
        names.push(blob);
    }
    assert_eq!(names[0], names[1]);
    let extents: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.blob_extents WHERE hash=$1 AND NOT deleting")
            .bind(&names[0])
            .fetch_one(&mut ctx.read_conn)
            .await
            .unwrap();
    assert_eq!(extents, 1);
    let replayed = crate::replay::run(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        crate::replay::Options {
            scope: crate::replay::Scope {
                event_types: Some(vec!["conversation.message".into()]),
                ..Default::default()
            },
            compare: false,
            resume: None,
            actor: "test".into(),
            unlock: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (replayed.archived, replayed.admitted, replayed.failures),
        (1, 1, 0),
        "{replayed:?}"
    );
    let live: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.live_equivalence WHERE source=$1")
            .bind(SOURCE)
            .fetch_one(&mut ctx.read_conn)
            .await
            .unwrap();
    assert_eq!(live, 1);
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn frozen_sqlite_resume_keeps_the_image_before_rows_commit(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("export.db");
    drop(messenger_export(&path));
    let request = request(vec![named(&path, "messenger-sqlite")]);
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        &dir.path().join("store"),
        time_settings(),
    )
    .await
    .unwrap();
    let operation = OperationId::new();
    let (running, stop) = watch::channel(true);
    let mut stage = Staging {
        confine: Some(vec![dir.path().to_owned()]),
        read_conn: &mut ctx.read_conn,
        blobs: &ctx.blobs,
        writer: &ctx.writer,
        access: Access::default(),
        stop,
    };
    let stopped = stage
        .run(
            operation,
            "operator",
            &request,
            request.plan().unwrap(),
            tokio::sync::oneshot::channel().0,
        )
        .await
        .unwrap();
    // A pre-existing stop must not publish the image. Interrupt the next
    // attempt at the event write, after the image commits in its own transaction.
    assert!(stopped.inventory.files[0].material.is_none());
    assert!(!stopped.inventory.files[0].finished());
    running.send(false).unwrap();
    let mut observer = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let interrupted = crate::writer::tests::interrupt_write(
        &mut observer,
        "LOCK TABLE core.events IN SHARE MODE",
        stage.resume(
            operation,
            &request,
            request.plan().unwrap(),
            tokio::sync::oneshot::channel().0,
        ),
        || running.send(true).unwrap(),
    )
    .await
    .unwrap();
    let before = &interrupted.inventory.files[0];
    let material = before.material.unwrap();
    let saved = sinex_store::stages::show(&mut observer, operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.inventory.inventory.files[0].material, Some(material));
    assert!(saved.inventory.checkpoints.is_empty());
    // Coverage records the interrupted read independently. The attempted
    // conversation row and its checkpoint must both roll back.
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT event_type FROM core.events")
            .fetch_all(&mut observer)
            .await
            .unwrap(),
        ["source.coverage"]
    );
    assert!(!before.finished());
    running.send(false).unwrap();
    // Matching file size and parser do not authorize a different image.
    let bytes = std::fs::read(&path).unwrap();
    let writer = rusqlite::Connection::open(&path).unwrap();
    writer
        .execute_batch("UPDATE messages SET text='other'")
        .unwrap();
    drop(writer);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), bytes.len() as u64);
    let changed = stage
        .resume(
            operation,
            &request,
            request.plan().unwrap(),
            tokio::sync::oneshot::channel().0,
        )
        .await
        .unwrap();
    assert!(
        changed
            .failures
            .iter()
            .any(|e| e.contains("differs from its retained image")),
        "{changed:?}"
    );
    assert_eq!(changed.inventory.files[0].material, Some(material));
    std::fs::write(&path, bytes).unwrap();
    let resumed = stage
        .resume(
            operation,
            &request,
            request.plan().unwrap(),
            tokio::sync::oneshot::channel().0,
        )
        .await
        .unwrap();
    assert!(resumed.failures.is_empty(), "{:?}", resumed.failures);
    assert_eq!(resumed.inventory.files[0].material, Some(material));
    assert_eq!(resumed.counts.unwrap().accounting.new, 1);
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn live_sqlite_binding_keeps_committed_wal_rows_without_an_image(
    db: devkit::pg::TestDatabase,
) {
    use crate::binding_reader::{BindingReader, Rounds, read};
    use sinex_sources::sources::messenger_sqlite;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.sqlite");
    let store = dir.path().join("store");
    let writer = messenger_export(&path);
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         INSERT INTO messages VALUES ('mid.2', '100', 1700000000124, '{}', '200', 'second');
         BEGIN;
         INSERT INTO messages VALUES ('mid.3', '100', 1700000000125, '{}', '200', 'uncommitted');",
        )
        .unwrap();
    assert!(
        DatabaseInput::export(&path, &InputAccess::Local)
            .unwrap_err()
            .to_string()
            .contains("write-ahead log")
    );
    let mut ctx =
        crate::reader_context::ReaderContext::open(&db.url(None), &store, time_settings())
            .await
            .unwrap();
    let binding = Binding::of(
        &messenger_sqlite::SPEC,
        &path,
        Settings::new("fixture-host"),
    );
    let reader = BindingReader::new(&messenger_sqlite::FORMAT, binding).unwrap();
    let (_running, stop) = watch::channel(false);
    let mut results = read(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        &Sink(ctx.blobs.clone()),
        &mut [reader],
        &mut Rounds::default(),
        stop,
        Access::default(),
        ReadMode::ToEnd,
        &mut |_, _| {},
    )
    .await;
    assert_eq!(results.pop().unwrap().1.unwrap().accounting.new, 2);
    let parts = manifests(&db, &path).await;
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0]["role"], "records");
    assert!(parts[0].get("acquisition_material").is_none());
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn each_staged_shape_makes_its_material_an_operation_and_a_run(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let history = dir.path().join("history");
    std::fs::write(
        &history,
        ": 1600000000:0;synthetic one\n: 1600000001:0;synthetic two\n",
    )
    .unwrap();
    let database = dir.path().join("atuin.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE history (id TEXT PRIMARY KEY, timestamp INTEGER, duration INTEGER, exit INTEGER, command TEXT, cwd TEXT, session TEXT, hostname TEXT, deleted_at INTEGER);
             INSERT INTO history VALUES ('a1', 1600000000000000000, 1, 0, 'synthetic', '/', 's', 'h', NULL);",
        )
        .unwrap();
    drop(connection);
    let vault = dir.path().join("vault");
    std::fs::create_dir(&vault).unwrap();
    std::fs::write(vault.join("note.md"), "# Synthetic\n").unwrap();
    let archive = dir.path().join("takeout.zip");
    zip(
        &archive,
        &[("Takeout/Keep/One.json", note("one", 1_739_887_192_500_000))],
    );
    let store = dir.path().join("store");

    let mut operations = Vec::new();
    for (item, source) in [
        (detected(&history), "terminal.zsh-history"),
        (detected(&database), "terminal.atuin-history"),
        (named(&vault, "notes"), "knowledge.notes-vault"),
        (detected(&archive), "google.keep"),
    ] {
        let outcome = stage(&db, &store, vec![item]).await;
        let file = &files(&outcome)[0];
        assert_eq!(file["products"][source]["state"], "read", "{file}");
        assert!(accounting(file, source).new > 0, "{file}");
        operations.push((outcome.operation, source));
    }
    let mut conn = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    for (operation, source) in operations {
        let kind: String = sqlx::query_scalar("SELECT kind FROM core.operations WHERE id = $1")
            .bind(operation.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(kind, "stage");
        let runs: i64 = sqlx::query_scalar("SELECT count(*) FROM core.runs WHERE name = $1")
            .bind(source)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert!(runs >= 1, "{source} has no run");
    }
    // A live database is read as rows, never as an image of the file.
    let rows = manifests(&db, &database).await;
    assert!(!rows.is_empty());
    assert!(
        rows.iter()
            .all(|m| m["role"] == "records" && m["table"] == "history"),
        "{rows:?}"
    );
    // A directory is one tar material.
    let tars = manifests(&db, &vault).await;
    assert!(!tars.is_empty());
    assert!(
        tars.iter().all(|m| m["media_type"] == "application/x-tar"),
        "{tars:?}"
    );
    // An archive is kept whole beside its record parts.
    let kept = manifests(&db, &archive).await;
    assert!(
        kept.iter().any(|m| m["role"] == "original-archive"),
        "{kept:?}"
    );
    assert!(kept.iter().any(|m| m["role"] == "records"), "{kept:?}");
}

/// The manifests of the materials staged from `locator`.
async fn manifests(db: &devkit::pg::TestDatabase, locator: &Path) -> Vec<Value> {
    let mut conn = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    sqlx::query_scalar(
        "SELECT m.manifest FROM raw.materials m JOIN raw.inputs i ON i.id = m.input_id
         WHERE i.locator = $1 AND i.kind <> 'source-observation'",
    )
    .bind(locator.display().to_string())
    .fetch_all(&mut conn)
    .await
    .unwrap()
}

#[devkit::test]
fn parsers_pair_with_paths_once_or_one_each() {
    let paths = ["/a".to_owned(), "/b".to_owned()];
    let none = items(&paths, &[]).unwrap();
    assert!(none.iter().all(|i| i.parser.is_none()));
    let one = items(&paths, &["zsh".into()]).unwrap();
    assert!(one.iter().all(|i| i.parser.as_deref() == Some("zsh")));
    let each = items(&paths, &["zsh".into(), "atuin".into()]).unwrap();
    assert_eq!(each[1].parser.as_deref(), Some("atuin"));
    let error = items(&paths, &["a".into(), "b".into(), "c".into()]).unwrap_err();
    assert!(
        error.to_string().contains("3 parsers for 2 paths"),
        "{error}"
    );
}

#[devkit::test]
fn a_relative_path_is_refused() {
    let error = request(vec![detected(Path::new("relative/export.zip"))])
        .plan()
        .unwrap_err();
    assert!(error.to_string().contains("absolute"), "{error}");
}

#[devkit::test]
async fn a_resumed_stage_keeps_what_it_finished(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let inputs = dir.path().join("inputs");
    std::fs::create_dir(&inputs).unwrap();
    let history = inputs.join("history");
    std::fs::write(&history, ": 1600000000:0;synthetic one\n").unwrap();
    let unknown = inputs.join("unknown.bin");
    std::fs::write(&unknown, b"synthetic bytes no parser declares").unwrap();
    let store = dir.path().join("store");
    let items = vec![detected(&inputs)];
    let first = stage(&db, &store, items.clone()).await;

    // A stage interrupted after it had read and stored everything: its
    // record holds the progress it saved, and it has no result.
    let mut ctx =
        crate::reader_context::ReaderContext::open(&db.url(None), &store, time_settings())
            .await
            .unwrap();
    let interrupted = OperationId::new();
    let request = request(items);
    ctx.writer
        .stage(StageWrite::Begin {
            operation: interrupted,
            actor: "operator".into(),
            scope: request.scope(),
            inventory: first.inventory.clone(),
        })
        .await
        .unwrap();
    ctx.writer
        .stage(StageWrite::End {
            operation: interrupted,
            result: OperationResult::StoppedEarly,
            counts: first.counts.clone().unwrap(),
            inventory: first.inventory.clone(),
            refusals: vec!["synthetic interruption".into()],
        })
        .await
        .unwrap();
    ctx.writer
        .stage(StageWrite::Reopen {
            operation: interrupted,
        })
        .await
        .unwrap();
    let running = sinex_store::stages::show(&mut ctx.read_conn, interrupted)
        .await
        .unwrap()
        .unwrap();
    assert!(running.result.is_none() && running.counts.is_none() && running.end_seq.is_none());
    assert!(running.failures.is_empty());
    assert_eq!(running.inventory.inventory, first.inventory);
    let before = material_count(&mut ctx.read_conn).await;
    // A replacement with a different size and parser, a vanished member,
    // and a late arrival must not rewrite this operation's accepted inventory.
    std::fs::remove_file(&history).unwrap();
    std::fs::write(&unknown, ": 1600000001:0;synthetic replacement command\n").unwrap();
    std::fs::write(inputs.join("later.bin"), b"new arrival").unwrap();
    let plan = request.plan().unwrap();
    assert_ne!(plan.files[1].size, first.inventory.files[1].size);
    let (begun, _) = tokio::sync::oneshot::channel();
    let (_running, stop) = watch::channel(false);
    let resumed = Staging {
        confine: None,
        read_conn: &mut ctx.read_conn,
        blobs: &ctx.blobs,
        writer: &ctx.writer,
        access: Access::default(),
        stop,
    }
    .resume(interrupted, &request, plan, begun)
    .await
    .unwrap();
    assert!(resumed.failures.is_empty(), "{:?}", resumed.failures);
    // Nothing finished is read or stored again, and the accounting is kept.
    assert_eq!(material_count(&mut ctx.read_conn).await, before);
    assert_eq!(resumed.counts, first.counts);
    assert_eq!(resumed.inventory, first.inventory);
    assert_eq!(
        resumed.inventory.files[1].material,
        first.inventory.files[1].material
    );
    // A delayed fallback after a lost commit response must not replace ok.
    let fallback = ctx
        .writer
        .stage(StageWrite::End {
            operation: interrupted,
            result: OperationResult::StoppedEarly,
            counts: first.counts.clone().unwrap(),
            inventory: first.inventory.clone(),
            refusals: vec!["synthetic lost acknowledgement".into()],
        })
        .await;
    assert!(fallback.is_err());
    let stored = sinex_store::stages::show(&mut ctx.read_conn, interrupted)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.result, Some(OperationResult::Ok));
    assert_eq!(stored.inventory.inventory, first.inventory);
    assert!(stored.failures.is_empty());
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn a_stage_interrupted_inside_a_file_accounts_for_all_of_it_once_resumed(
    db: devkit::pg::TestDatabase,
) {
    const SOURCE: &str = "terminal.zsh-history";
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    // A small file gives the readings one record makes.
    let sample = dir.path().join("sample_history");
    std::fs::write(
        &sample,
        ": 1500000000:0;sample one\n: 1500000001:0;sample two\n",
    )
    .unwrap();
    let small = accounting(
        &files(&stage(&db, &store, vec![detected(&sample)]).await)[0],
        SOURCE,
    );
    assert_eq!(small.framed, 2);
    assert_eq!(small.readings % 2, 0);
    let per_record = small.readings / 2;
    assert!(per_record > 0);

    // One material of several batches (10,000 records each).
    let records = 50_000u64;
    let history = dir.path().join("history");
    {
        let mut file = std::io::BufWriter::new(std::fs::File::create(&history).unwrap());
        for i in 0..records {
            writeln!(file, ": {}:0;synthetic command {i}", 1_600_000_000 + i).unwrap();
        }
        file.flush().unwrap();
    }
    let request = request(vec![detected(&history)]);
    let operation = OperationId::new();
    let mut ctx =
        crate::reader_context::ReaderContext::open(&db.url(None), &store, time_settings())
            .await
            .unwrap();
    let mut watcher = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();

    // Stop the stage once a batch has committed, as the daemon's shutdown
    // does.
    let (stopping, stop) = watch::channel(false);
    let (begun, _) = tokio::sync::oneshot::channel();
    let mut first = Staging {
        confine: None,
        read_conn: &mut ctx.read_conn,
        blobs: &ctx.blobs,
        writer: &ctx.writer,
        access: Access::default(),
        stop,
    };
    let staging = first.run(
        operation,
        "operator",
        &request,
        request.plan().unwrap(),
        begun,
    );
    let interrupt = async {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            assert!(
                Instant::now() < deadline,
                "no batch of the stage committed within two minutes"
            );
            let committed: Option<bool> = sqlx::query_scalar(
                "SELECT progress ? 'checkpoints' FROM core.operations WHERE id = $1",
            )
            .bind(operation.0)
            .fetch_optional(&mut watcher)
            .await
            .unwrap();
            if committed == Some(true) {
                stopping.send(true).unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let (interrupted, ()) = tokio::join!(staging, interrupt);
    let interrupted = interrupted.unwrap();
    drop(first);
    assert_eq!(interrupted.result, Some(OperationResult::StoppedEarly));
    let saved = sinex_store::stages::show(&mut watcher, operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.result, Some(OperationResult::StoppedEarly));
    let checkpoints = &saved.inventory.checkpoints;
    assert_eq!(checkpoints.len(), 1, "{checkpoints:?}");
    let before = &checkpoints.values().next().unwrap().accounting;
    // The checkpoint is part of the file, and balances on its own.
    assert!(before.framed > 0 && before.framed < records, "{before:?}");
    before.balanced().unwrap();

    let (_running, stop) = watch::channel(false);
    let (begun, _) = tokio::sync::oneshot::channel();
    let resumed = Staging {
        confine: None,
        read_conn: &mut ctx.read_conn,
        blobs: &ctx.blobs,
        writer: &ctx.writer,
        access: Access::default(),
        stop,
    }
    .resume(operation, &request, request.plan().unwrap(), begun)
    .await
    .unwrap();
    assert!(resumed.failures.is_empty(), "{:?}", resumed.failures);
    assert_eq!(resumed.result, Some(OperationResult::Ok));
    // Every record is accounted for once, before and after the interruption.
    let whole = accounting(&files(&resumed)[0], SOURCE);
    whole.balanced().unwrap();
    assert_eq!(
        (whole.framed, whole.read, whole.headers, whole.failures),
        (records, records, 0, 0),
        "{whole:?}"
    );
    assert_eq!(whole.readings, records * per_record, "{whole:?}");
    assert_eq!((whole.new, whole.same), (whole.readings, 0), "{whole:?}");
    let total: Accounting = resumed.counts.as_ref().unwrap().accounting.clone();
    assert_eq!(total, whole);
    let ended = sinex_store::stages::show(&mut watcher, operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended.result, Some(OperationResult::Ok));
    ctx.close().await.unwrap();
}

async fn material_count(conn: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM raw.materials")
        .fetch_one(conn)
        .await
        .unwrap()
}

#[test]
fn a_resume_requires_an_inventory_instead_of_discarding_saved_progress() {
    assert!(serde_json::from_value::<SavedProgress>(json!({"checkpoints":{}})).is_err());
}

#[devkit::test]
async fn netflow_keeps_local_records_in_material(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let lake = dir.path().join("lake");
    let lane = lake.join("device/fixture-host/netflow");
    std::fs::create_dir_all(&lane).unwrap();
    let mut bytes = Vec::new();
    for (i, (src, dst)) in [
        ("127.0.0.2", "127.1.0.1"),
        ("::1", "::ffff:127.0.0.8"),
        ("192.0.2.1", "192.0.2.1"),
        ("::ffff:192.0.2.1", "192.0.2.1"),
        ("192.0.2.1", "192.0.2.2"),
        ("2001:db8::1", "2001:db8::2"),
        ("127.0.0.1", "192.0.2.2"),
    ]
    .into_iter()
    .enumerate()
    {
        serde_json::to_writer(
            &mut bytes,
            &json!({
                "schema":"sinnix-capture-v1", "schema_version":1, "lane":"netflow",
                "host":"fixture-host", "ts":1760000000.0, "seq":i+1,
                "payload":{"src":src,"dst":dst,"proto":"tcp","bytes":10,"packets":1},
            }),
        )
        .unwrap();
        bytes.push(b'\n');
    }
    std::fs::write(lane.join("netflow-20251009.jsonl"), &bytes).unwrap();
    let store = dir.path().join("store");
    stage(&db, &store, vec![named(&lake, "sinnix-lake")]).await;

    let mut conn = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let (material, blob): (uuid::Uuid, String) = sqlx::query_as(
        "SELECT id, blob FROM raw.materials WHERE parser = 'sinnix-lake:network.netflow'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let readings: Vec<i64> = sqlx::query_scalar(
        "SELECT (payload->>'seq')::bigint FROM core.events WHERE material_id = $1 ORDER BY record_offset",
    )
    .bind(material)
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(readings, [5, 6, 7]);
    let blobs = Blobs::open(&store).unwrap();
    blobs.load(&mut conn).await.unwrap();
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &blob).await.unwrap())
            .unwrap(),
        bytes
    );
}

/// A temporary directory spelled without links, since an agent's roots must
/// be reached without any.
fn real_tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .tempdir_in(std::fs::canonicalize(std::env::temp_dir()).unwrap())
        .unwrap()
}

#[test]
fn an_agent_path_reached_through_a_symbolic_link_is_outside_its_roots() {
    let root = real_tempdir();
    let outside = real_tempdir();
    std::fs::write(outside.path().join("secret"), "outside").unwrap();
    std::fs::create_dir(root.path().join("inner")).unwrap();
    std::fs::write(root.path().join("inner/export.json"), "{}").unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("linked")).unwrap();
    std::os::unix::fs::symlink(
        outside.path().join("secret"),
        root.path().join("inner/secret"),
    )
    .unwrap();
    let roots = [root.path().to_owned()];
    let check = |relative: &str| within_roots([root.path().join(relative).as_path()], &roots);

    check("inner/export.json").unwrap();
    check("inner").unwrap();
    within_roots([root.path()], &roots).unwrap();
    for refused in [
        "linked/secret",
        "linked",
        "inner/secret",
        "inner/../linked/secret",
    ] {
        let error = check(refused).unwrap_err();
        assert!(
            error.to_string().contains("symbolic link"),
            "{refused}: {error}"
        );
    }
    within_roots([outside.path().join("secret").as_path()], &roots).unwrap_err();

    // A directory replaced by a link after it was planned no longer counts.
    let planned = root.path().join("inner/export.json");
    std::fs::rename(root.path().join("inner"), root.path().join("moved")).unwrap();
    std::fs::write(outside.path().join("export.json"), "{}").unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("inner")).unwrap();
    within_roots([planned.as_path()], &roots).unwrap_err();
}

#[test]
fn an_agent_stage_checks_each_file_found_in_a_directory_before_reading_it() {
    let root = real_tempdir();
    let outside = real_tempdir();
    std::fs::write(outside.path().join("notes.txt"), "outside").unwrap();
    std::fs::create_dir(root.path().join("staged")).unwrap();
    std::fs::write(root.path().join("staged/kept.txt"), "inside").unwrap();
    std::os::unix::fs::symlink(
        outside.path().join("notes.txt"),
        root.path().join("staged/secret-name.txt"),
    )
    .unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("staged/linked-dir")).unwrap();
    let roots = [root.path().to_owned()];
    let staged = request(vec![detected(&root.path().join("staged"))]);
    let error = staged.plan_within(&roots).unwrap_err().to_string();
    assert!(error.contains("staged"), "{error}");
    assert!(
        !error.contains("secret-name"),
        "the refusal names the staged item, not what was found: {error}"
    );
    // The operator's plan follows the directory link, as discovery does.
    let plan = staged.plan().unwrap();
    let paths: Vec<_> = plan.files.iter().map(|f| f.path.clone()).collect();
    assert!(
        paths
            .iter()
            .any(|p| p.starts_with(root.path().join("staged/linked-dir"))),
        "{paths:?}"
    );
    // A link the agent's walk finds is refused whatever it points at.
    std::fs::remove_file(root.path().join("staged/secret-name.txt")).unwrap();
    staged.plan_within(&roots).unwrap_err();
    // Without links the agent may stage it.
    std::fs::remove_file(root.path().join("staged/linked-dir")).unwrap();
    staged.plan_within(&roots).unwrap();
}

#[test]
fn a_root_replaced_by_a_link_admits_nothing_through_it() {
    let home = real_tempdir();
    let outside = real_tempdir();
    std::fs::write(outside.path().join("shadow"), "outside").unwrap();
    let root = home.path().join("declared");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("journal"), "inside").unwrap();
    let roots = [root.clone()];
    within_roots([root.join("journal").as_path()], &roots).unwrap();
    within_roots([root.as_path()], &roots).unwrap();
    // The agent replaces the declared root with a link to elsewhere.
    std::fs::remove_dir_all(&root).unwrap();
    std::os::unix::fs::symlink(outside.path(), &root).unwrap();
    for path in [root.clone(), root.join("shadow")] {
        let error = within_roots([path.as_path()], &roots).unwrap_err();
        assert!(
            error.to_string().contains("symbolic link"),
            "{path:?}: {error}"
        );
        assert!(open_within(&path, &roots).is_err());
    }
    // A root that is a file has nothing under it.
    std::fs::remove_file(&root).unwrap();
    std::fs::write(&root, "a file").unwrap();
    within_roots([root.as_path()], &roots).unwrap();
    within_roots([root.join("child").as_path()], &roots).unwrap_err();
}

#[test]
fn open_within_reads_the_checked_file() {
    let root = real_tempdir();
    std::fs::write(root.path().join("kept"), "inside").unwrap();
    let roots = [root.path().to_owned()];
    let mut text = String::new();
    std::io::Read::read_to_string(
        &mut open_within(&root.path().join("kept"), &roots).unwrap(),
        &mut text,
    )
    .unwrap();
    assert_eq!(text, "inside");
}

/// Stage `request` with this process's own writer and wait for the end, as
/// `sinexd admin stage` does, for tests that stage in process.
pub(crate) async fn local(
    database: &str,
    store: &std::path::Path,
    request: Request,
    time_settings: sinex_model::time_settings::TimeSettings,
) -> Result<Report> {
    let mut ctx =
        crate::reader_context::ReaderContext::open(database, store, time_settings).await?;
    let planned = request.clone();
    let plan = tokio::task::spawn_blocking(move || planned.plan()).await??;
    let (begun, _) = tokio::sync::oneshot::channel();
    let (_running, stop) = watch::channel(false);
    let outcome = Staging {
        confine: None,
        read_conn: &mut ctx.read_conn,
        blobs: &ctx.blobs,
        writer: &ctx.writer,
        access: Access {
            recipient: ctx.writer.class_recipient.as_deref(),
            unlock: None,
        },
        stop,
    }
    .run(OperationId::new(), "operator", &request, plan, begun)
    .await;
    ctx.close().await?;
    outcome
}

#[devkit::test]
async fn one_record_can_emit_two_readings_and_another_none(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.json");
    let start = json!({
        "__CURSOR": "synthetic-entry", "__REALTIME_TIMESTAMP":"1700000000000000",
        "_COMM":"systemd", "UNIT":"example.service",
        "MESSAGE_ID":"39f53479d3a045ac8e11786248231fbf"
    });
    // The journal parser accounts for a whitespace-only line without
    // emitting an event. The service start yields both the entry and a change.
    std::fs::write(&path, format!("{start}\n   \n")).unwrap();
    let report = stage(
        &db,
        &dir.path().join("store"),
        vec![named(&path, "journal-json")],
    )
    .await;
    let product = accounting(&files(&report)[0], "machine.journald-export");
    assert_eq!((product.framed, product.read, product.headers), (2, 1, 1));
    assert_eq!((product.readings, product.new, product.failures), (2, 2, 0));
    assert_eq!(report.counts.as_ref().unwrap().accounting, product);
    product.balanced().unwrap();
}

#[devkit::test]
async fn notification_words_and_pixel_material_survive_replay_once(db: devkit::pg::TestDatabase) {
    use crate::{reader_context::ReaderContext, replay};
    use sinex_store::query;
    let dir = tempfile::tempdir().unwrap();
    let lake = dir.path().join("lake");
    let lane = lake.join("activity/desktop/notification");
    std::fs::create_dir_all(&lane).unwrap();
    let pixels = vec![237u8; 64 * 64 * 4];
    let mut bytes=serde_json::to_vec(&json!({
        "schema":"sinnix-capture-v1","schema_version":1,"lane":"notifications",
        "ts":1760000000.0,"host":"fixture-host","seq":1,
        "payload":{"summary":"Kingfisher arrived","hints":{"image-data":[64,64,256,true,8,4,pixels]}}
    })).unwrap();
    bytes.push(b'\n');
    std::fs::write(lane.join("notifications-20251009.jsonl"), &bytes).unwrap();
    let store = dir.path().join("store");
    stage(&db, &store, vec![named(&lake, "sinnix-lake")]).await;
    let mut ctx = ReaderContext::open(&db.url(None), &store, time_settings())
        .await
        .unwrap();
    let conn = &mut ctx.read_conn;
    let (material, blob): (uuid::Uuid, String) = sqlx::query_as(
        "SELECT id,blob FROM raw.materials WHERE parser='sinnix-lake:desktop.notifications'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    let stored = ctx
        .blobs
        .read(&ctx.blobs.locate(conn, &blob).await.unwrap())
        .unwrap();
    assert_eq!(stored, bytes);
    let mut location = None;
    for replayed in [false, true] {
        if replayed {
            let report = replay::run(
                conn,
                &ctx.blobs,
                &ctx.writer,
                replay::Options {
                    scope: replay::Scope {
                        materials: vec![material],
                        ..Default::default()
                    },
                    compare: false,
                    resume: None,
                    actor: "operator".into(),
                    unlock: None,
                },
            )
            .await
            .unwrap();
            assert_eq!((report.archived, report.admitted), (1, 1));
        }
        let context = sinex_query::Context::utc("2026-01-01T00:00:00Z".parse().unwrap());
        query::set_grants(conn, "guarded").await.unwrap();
        let hits = query::run(
            conn,
            "events where event_type = lake.observed AND source = desktop.notifications | fields id",
            None,
            &context,
            &query::Page::default(),
        )
        .await
        .unwrap()
        .rows;
        assert_eq!(hits.len(), 1);
        let reference =
            sinex_query::Reference::Event(serde_json::from_value(hits[0]["id"].clone()).unwrap());
        let event = query::read_live_event(conn, &reference)
            .await
            .unwrap()
            .unwrap();
        let sinex_model::Origin::Record { location: at, .. } = event.origin else {
            panic!("expected a source reading")
        };
        assert_eq!(*location.get_or_insert(at), at);
        assert_eq!(at.material, sinex_model::MaterialId(material));
        assert_eq!(at.record_offset, 0);
        let hint = &event.payload["payload"]["hints"]["image-data"];
        assert_eq!(hint["pixel_bytes"], pixels.len());
        let words = sinex_model::search_text::text(&event.payload, &[]);
        assert!(words.contains("kingfisher arrived"));
        assert!(!words.contains("237"));
    }
    ctx.close().await.unwrap();
}
