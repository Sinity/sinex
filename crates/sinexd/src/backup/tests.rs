use super::*;
use sqlx::{Connection, PgConnection};
use std::os::unix::fs::PermissionsExt;

fn assert_private_roots(artifact: &Path) {
    for directory in [
        artifact.to_owned(),
        artifact.join("main"),
        artifact.join("keys"),
    ] {
        assert_eq!(
            std::fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
            0o700,
            "artifact root must be private: {}",
            directory.display(),
        );
    }
}

#[test]
fn artifact_roots_are_private_before_producers_write() {
    let output = tempfile::tempdir().unwrap();
    let artifact = output.path().join("artifact");
    create(&artifact).unwrap();
    assert_private_roots(&artifact);
    assert!(!artifact.join("main/local-sources").exists());
    assert!(create(&artifact).is_err());
}

// Replace only this devkit-owned fixture, like a logical restore into a
// newly created database on the same cluster.
pub(crate) async fn recreate_restore_target(db: &devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut admin_url = url::Url::parse(&url).unwrap();
    admin_url.set_path("/postgres");
    let mut admin = PgConnection::connect(admin_url.as_str()).await.unwrap();
    let name = format!("\"{}\"", db.name.replace('"', "\"\""));
    sqlx::query(&format!("DROP DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    sqlx::query(&format!("CREATE DATABASE {name} TEMPLATE template0"))
        .execute(&mut admin)
        .await
        .unwrap();
    admin.close().await.unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let role: String = sqlx::query_scalar("SELECT current_user")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    sinex_schema::prepare(&mut conn, &role).await.unwrap();
    conn.close().await.unwrap();
}

async fn key(conn: &mut PgConnection, name: &str, bytes: &[u8]) {
    sqlx::query("INSERT INTO privacy.data_keys(material_id,key_ref,class,wrapped_key) VALUES($1,$2,'sealed',$3)")
        .bind(uuid::Uuid::now_v7()).bind(name).bind(bytes).execute(conn).await.unwrap();
}

#[test]
fn producer_inventory_requires_distinct_answers_and_run_identities() {
    let mut snapshot = sinex_model::backup::ProducerSnapshot {
        producer: "reader".into(),
        run_id: Some(uuid::Uuid::now_v7().to_string()),
        files: vec![],
        unavailable: None,
    };
    let required = Some(vec![snapshot.producer.clone()]);
    let complete = |s: &sinex_model::backup::ProducerSnapshot| {
        producers_complete(std::slice::from_ref(s), &required)
    };
    assert!(complete(&snapshot));
    assert!(!producers_complete(
        &[snapshot.clone(), snapshot.clone()],
        &required
    ));
    snapshot.run_id = Some("invalid".into());
    assert!(!complete(&snapshot));
    snapshot.run_id = None;
    assert!(!complete(&snapshot));
    snapshot.producer = "@daemon".into();
    assert!(producers_complete(
        &[snapshot],
        &Some(vec!["@daemon".into()])
    ));
}

#[devkit::test]
async fn unavailable_producers_stop_before_dumps_or_segment_copy(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    for required in [None, Some(vec!["synthetic-producer".into()])] {
        let (hold, _) = backup::hold(&mut conn, sinex_model::OperationId::new(), "test")
            .await
            .unwrap();
        let snapshot = Snapshot::export(
            PgConnection::connect(&url).await.unwrap(),
            hold.clone(),
            url.clone(),
        )
        .await
        .unwrap();
        let output = tempfile::tempdir().unwrap();
        let artifact = output.path().join("incomplete");
        create(&artifact).unwrap();
        let (_sender, stop) = watch::channel(false);
        let error = prepare(
            snapshot,
            Path::new("/nonexistent-synthetic-store"),
            &artifact,
            stop,
            "synthetic".into(),
            vec![sinex_model::backup::ProducerSnapshot {
                producer: "synthetic-producer".into(),
                run_id: Some("original-run".into()),
                files: vec![],
                unavailable: Some("original pause is no longer held".into()),
            }],
            required,
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("required producer snapshots are incomplete")
        );
        for path in [
            "main/sinex.dump",
            "keys/data-keys.dump",
            "main/segments",
            "manifest.json",
        ] {
            assert!(
                !artifact.join(path).exists(),
                "unexpected bulk artifact {path}"
            );
        }
        let recorded: Manifest =
            serde_json::from_reader(File::open(artifact.join("producer-snapshots.json")).unwrap())
                .unwrap();
        assert_eq!(recorded.boundary, hold);
        assert_eq!(
            recorded.producer_snapshots[0].run_id.as_deref(),
            Some("original-run")
        );
        assert!(!recorded.producers_complete);
        assert!(
            backup::get(&mut conn, hold.id)
                .await
                .unwrap()
                .unwrap()
                .released_at
                .is_none()
        );
    }
}

/// The two real pg_dump children import one still-live snapshot. Admission
/// and wrapped keys changed after the hold are absent from both SQL dumps
/// and the immutable byte prefix, without stopping the original writer.
#[devkit::test]
async fn segment_copy_keeps_holes_and_the_hold_state_while_the_writer_advances(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let source = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let artifact = output.path().join("artifact");
    create(&artifact).unwrap();
    let blobs = sinex_store::Blobs::open(source.path()).unwrap();
    blobs.load(&mut conn).await.unwrap();
    let original_name = blobs.put(b"original independent byte oracle").unwrap();
    // A real released encoded extent leaves a large hole beside the survivor.
    let mut discarded = vec![0; 8 << 20];
    blake3::Hasher::new().finalize_xof().fill(&mut discarded);
    let discarded_name = blobs.put(&discarded).unwrap();
    sinex_store::blobs::commit_pending_extents(
        &mut conn,
        &blobs,
        &[original_name.clone(), discarded_name.clone()],
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,32,'present')")
        .bind(&original_name)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        sinex_store::blobs::delete_unreferenced_extents(&mut conn, &blobs)
            .await
            .unwrap(),
        [discarded_name],
    );
    key(&mut conn, "original-key", b"original-wrapped-key").await;
    let original = std::fs::read(source.path().join("segments/current.hb")).unwrap();
    let (writer, queues) = crate::writer::channels();
    let task = tokio::spawn(crate::writer::run(
        url.clone(),
        crate::writer::claim(PgConnection::connect(&url).await.unwrap())
            .await
            .unwrap(),
        queues,
        std::sync::Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    // pg_dump takes relation locks in OID order. This later relation stops
    // the real dump after it has locked the declared admission template.
    sqlx::query("CREATE TABLE public.dump_pause (id bigint)")
        .execute(&mut conn)
        .await
        .unwrap();
    let mut snapshot = writer
        .backup_snapshot(sinex_model::OperationId::new(), "operator")
        .await
        .unwrap();
    let at_hold: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(snapshot.connection())
        .await
        .unwrap();
    assert_eq!(at_hold, 0);
    let hold = snapshot.hold.id;
    assert_eq!(snapshot.database.name, db.name);
    let mut blocker = PgConnection::connect(&url).await.unwrap();
    sqlx::raw_sql("BEGIN; LOCK TABLE public.dump_pause IN ACCESS EXCLUSIVE MODE")
        .execute(&mut blocker)
        .await
        .unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut blocker)
        .await
        .unwrap();
    let copied_source = source.path().to_owned();
    let copied_artifact = artifact.clone();
    let (_stop, stop) = watch::channel(false);
    let copying = tokio::spawn(async move {
        prepare(
            snapshot,
            &copied_source,
            &copied_artifact,
            stop,
            "synthetic-source-revision".into(),
            Vec::new(),
            Some(Vec::new()),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let held: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid WHERE l.relation='core.admission_stage'::regclass AND l.mode='AccessShareLock' AND l.granted AND a.application_name='pg_dump' AND $1=ANY(pg_blocking_pids(a.pid)))")
                .bind(blocker_pid).fetch_one(&mut conn).await.unwrap();
            if held { break; }
            assert!(!copying.is_finished(), "dump must reach its held relation");
            tokio::task::yield_now().await;
        }
    }).await.expect("real pg_dump holds admission template while waiting on dump_pause");
    let later = b"post-boundary append must not be copied";
    let later_blob = blobs.put(later).unwrap();
    let stage = sinex_model::OperationId::new();
    let mut inventory = sinex_model::stage::Inventory {
        files: vec![sinex_model::stage::File {
            path: "synthetic-after-hold".into(),
            container: None,
            size: Some(later.len() as u64),
            reading: sinex_model::stage::FileReading::Unparsed { candidates: vec![] },
            members: vec![],
            products: Default::default(),
            material: None,
        }],
    };
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        writer
            .stage(crate::writer::StageWrite::Begin {
                operation: stage,
                actor: "operator".into(),
                scope: serde_json::json!({"items": [{"path": "synthetic-after-hold"}]}),
                inventory: inventory.clone(),
            })
            .await?;
        let id = sinex_model::MaterialId::new();
        inventory.files[0].material = Some(id);
        writer
            .stage(crate::writer::StageWrite::Progress {
                check: std::sync::Arc::new(|| Ok(())),
                operation: stage,
                inventory,
                unparsed: Some(Box::new(sinex_store::stages::Unparsed {
                    id,
                    binding: "synthetic-after-hold".into(),
                    input: sinex_model::InputRef {
                        kind: "file".into(),
                        locator: "synthetic-after-hold".into(),
                        host: "test".into(),
                    },
                    observation: Default::default(),
                    blob: later_blob,
                    length: later.len() as u64,
                    manifest: Default::default(),
                })),
            })
            .await?;
        writer
            .submit(
                crate::writer::Priority::Live,
                live_batch(&blobs, "after-hold-admission"),
            )
            .await
    })
    .await
    .expect("admission completes while pg_dump retains its locks")
    .unwrap();
    assert_eq!(outcome.admitted, 1);
    assert!(
        !copying.is_finished(),
        "dump remains blocked until admission commits"
    );
    key(&mut conn, "later-key", b"later-wrapped-key").await;
    let current: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(current, 1);
    sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
    let manifest = copying.await.unwrap().unwrap();
    assert_private_roots(&artifact);
    assert_eq!(manifest.boundary.id, hold);
    assert!(manifest.producers_complete);
    assert_eq!(
        std::fs::read(artifact.join("main/segments/current.hb")).unwrap(),
        original
    );
    assert_ne!(
        std::fs::read(source.path().join("segments/current.hb")).unwrap(),
        original
    );
    use std::os::unix::fs::MetadataExt;
    let copied = std::fs::metadata(artifact.join("main/segments/current.hb")).unwrap();
    assert!(
        copied.blocks() * 512 < copied.len() / 2,
        "released bytes stay sparse in the artifact"
    );
    let recorded = manifest
        .files
        .iter()
        .find(|file| file.path == "main/segments/current.hb")
        .unwrap();
    assert_eq!(recorded.bytes, original.len() as u64);
    assert_eq!(
        recorded.blake3,
        blake3::hash(&original).to_hex().to_string()
    );
    assert_eq!(
        std::fs::read(artifact.join("main/manifest.json")).unwrap(),
        std::fs::read(artifact.join("keys/manifest.json")).unwrap()
    );
    assert!(artifact.join("manifest.json").is_file());
    assert!(
        sinex_store::backup::get(&mut conn, hold)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_none()
    );
    // Restore the key dump, rather than inferring its contents from its name
    // or pg_dump's exit status.
    sqlx::query("DELETE FROM privacy.data_keys")
        .execute(&mut conn)
        .await
        .unwrap();
    let status = pg_command("pg_restore", &url)
        .unwrap()
        .args(["--no-password", "--exit-on-error", "--data-only"])
        .arg(artifact.join("keys/data-keys.dump"))
        .status()
        .await
        .unwrap();
    assert!(status.success());
    let restored: Vec<(String, Vec<u8>)> =
        sqlx::query_as("SELECT key_ref,wrapped_key FROM privacy.data_keys ORDER BY key_ref")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        restored,
        vec![("original-key".into(), b"original-wrapped-key".to_vec())]
    );
    // Inspect the dumped core operation stream through pg_restore.
    let result = tokio::process::Command::new("pg_restore")
        .args(["--data-only", "--table=operations", "--file=-"])
        .arg(artifact.join("main/sinex.dump"))
        .output()
        .await
        .unwrap();
    assert!(result.status.success());
    let dumped = String::from_utf8(result.stdout).unwrap();
    assert!(dumped.contains(&hold.to_string()));
    assert!(!dumped.contains("after-hold-admission"));
    let descriptor = blobs
        .descriptors(&blobs.locate(&mut conn, &original_name).await.unwrap())
        .unwrap();
    assert!(
        hashed_blobs::Reader::new(artifact.join("main"))
            .scan(&[hashed_blobs::Extent::decode(&descriptor[0]).unwrap()])
            .is_empty()
    );
    assert_eq!(
        hashed_blobs::Reader::new(artifact.join("main"))
            .read(
                &[hashed_blobs::Extent::decode(&descriptor[0]).unwrap()],
                None
            )
            .unwrap(),
        b"original independent byte oracle",
    );
    drop(writer);
    task.await.unwrap().unwrap();
}

#[devkit::test]
async fn stopping_preparation_never_publishes_an_artifact(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let (hold, _) = backup::hold(&mut conn, sinex_model::OperationId::new(), "test")
        .await
        .unwrap();
    let snapshot = Snapshot::export(
        PgConnection::connect(&url).await.unwrap(),
        hold.clone(),
        url,
    )
    .await
    .unwrap();
    let output = tempfile::tempdir().unwrap();
    let artifact = output.path().join("stopped");
    create(&artifact).unwrap();
    let (_sender, stop) = watch::channel(true);
    let result = prepare(
        snapshot,
        output.path(),
        &artifact,
        stop,
        "synthetic".into(),
        Vec::new(),
        Some(Vec::new()),
    )
    .await;
    assert!(result.is_err());
    assert!(!artifact.join("manifest.json").exists());
    assert!(artifact.join("boundary.json").is_file());
    assert!(
        backup::get(&mut conn, hold.id)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_none()
    );
    assert!(
        create(&artifact).is_err(),
        "an incomplete attempt cannot acquire a new snapshot under its old directory"
    );
}

pub(crate) fn live_batch(blobs: &sinex_store::Blobs, text: &str) -> sinex_model::Batch {
    blobs.put(text.as_bytes()).unwrap();
    use sinex_model::{
        Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
        RecordOutcome, RunId, Timestamp,
    };
    let event = Event::build(
        &sinex_model::event_types::CommandImported {
            command: text.into(),
            hostname: "synthetic".into(),
            started_at: Some(Timestamp::from_unix_secs(1).unwrap()),
            header_elapsed: Some(0),
            paths: vec![],
            n: 0,
        },
        "t",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [1; 32],
        Class::Open,
    )
    .unwrap();
    Batch {
        run: RunId::new(),
        kind: BatchKind::Source(Box::new(crate::fixture_source::progress(
            event.location().unwrap().0.material,
            text.as_bytes(),
        ))),
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![event],
        }],
        archive: vec![],
    }
}

#[devkit::test]
async fn legacy_restore_refuses_a_cursor_from_a_divergent_history(db: devkit::pg::TestDatabase) {
    use sinex_store::commit_log::StreamStart;
    use sinex_store::query::{Page, run};

    async fn admit(url: &str, blobs: &sinex_store::Blobs, command: &str) {
        let mut writer = sinex_store::AdmissionContext::connect(url)
            .await
            .unwrap()
            .with_blobs(Some(blobs.clone()));
        let mut tx = writer.begin().await.unwrap();
        let outcome = tx
            .admit(&live_batch(blobs, command), &sinex_store::NoDerivations)
            .await
            .unwrap();
        assert_eq!(outcome.admitted, 1);
        tx.commit().await.unwrap();
        writer.close().await.unwrap();
    }

    let url = db.url(None);
    let source = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let artifact = output.path().join("artifact");
    create(&artifact).unwrap();
    let blobs = sinex_store::Blobs::open(source.path()).unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    blobs.recover(&mut conn).await.unwrap();
    admit(&url, &blobs, "a common command").await;
    let obsolete = blobs.put(b"unused range beside the original").unwrap();
    sinex_store::blobs::commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&obsolete))
        .await
        .unwrap();
    assert_eq!(
        sinex_store::blobs::delete_unreferenced_extents(&mut conn, &blobs)
            .await
            .unwrap(),
        [obsolete]
    );
    drop(blobs);
    let blobs =
        sinex_store::Blobs::open_with_segment_bytes(source.path(), std::num::NonZeroU64::MIN)
            .unwrap();
    blobs.recover(&mut conn).await.unwrap();
    key(&mut conn, "original-key", b"original wrapped key").await;
    let (hold, _) = backup::hold(&mut conn, OperationId::new(), "operator")
        .await
        .unwrap();
    let held = hold.id;
    let original: String = sqlx::query_scalar("SELECT hash FROM core.blobs")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let identity = StreamStart::establish(&mut conn).await.unwrap();
    let snapshot = Snapshot::export(
        PgConnection::connect(&url).await.unwrap(),
        hold,
        url.clone(),
    )
    .await
    .unwrap();

    // Reproduce the previous artifact with its cursor key row still present.
    let main = output.path().join("legacy.dump");
    let status = pg_command("pg_dump", &url)
        .unwrap()
        .args([
            "--no-password",
            "--format=custom",
            "--exclude-table-data=privacy.data_keys",
            "--exclude-table-data=core.search_text",
        ])
        .arg(format!("--snapshot={}", snapshot.exported))
        .arg("--file")
        .arg(&main)
        .status()
        .await
        .unwrap();
    assert!(status.success());
    let (_sender, stop) = watch::channel(false);
    // Use the real backup pair and its held segment prefixes, substituting
    // the historical main dump from exactly the same exported snapshot.
    let mut manifest = prepare(
        snapshot,
        source.path(),
        &artifact,
        stop.clone(),
        "legacy-query-key".into(),
        Vec::new(),
        Some(Vec::new()),
    )
    .await
    .unwrap();
    std::fs::rename(main, artifact.join("main/sinex.dump")).unwrap();
    *manifest
        .files
        .iter_mut()
        .find(|f| f.path == "main/sinex.dump")
        .unwrap() = digest(&artifact, "main/sinex.dump", &stop).unwrap();
    let encoded = serde_json::to_vec(&manifest).unwrap();
    for name in ["main/manifest.json", "keys/manifest.json", "manifest.json"] {
        std::fs::write(artifact.join(name), &encoded).unwrap();
    }
    let copied_store = tempfile::tempdir().unwrap();
    sinex_transport::backup::capture_tree(
        &artifact.join("main/segments"),
        &copied_store.path().join("segments"),
        &std::sync::atomic::AtomicBool::new(false),
    )
    .unwrap();

    admit(&url, &blobs, "z original branch").await;
    let context = sinex_query::Context::utc("2026-01-01T00:00:00Z".parse().unwrap());
    let selection = "commands | sort by command | fields id,command";
    let first = Page {
        total: false,
        size: Some(1),
        cursor: None,
    };
    let before = run(&mut conn, selection, None, &context, &first)
        .await
        .unwrap();
    let old_next = Page {
        cursor: before.page.cursor.clone(),
        ..first.clone()
    };
    assert!(old_next.cursor.is_some());
    let original_next = run(&mut conn, selection, None, &context, &old_next)
        .await
        .unwrap();
    assert_eq!(original_next.rows[0]["command"], "z original branch");
    assert!(
        sinex_store::writer_lock::try_claim(&mut conn)
            .await
            .unwrap()
    );
    // The second admission sealed the file named in the paired backup.
    // Replace its live bytes while the old snapshot remains outstanding.
    drop(blobs);
    let sealed = source.path().join("segments/current.hb");
    let bytes = std::fs::read(&sealed).unwrap();
    let copied =
        sinex_store::blobs::compact_segment(&mut conn, source.path(), "segments/current.hb")
            .await
            .unwrap();
    assert!(copied > 0);
    assert_eq!(std::fs::read(&sealed).unwrap(), bytes);
    backup::release(&mut conn, held, OperationId::new(), "operator")
        .await
        .unwrap();
    let current = sinex_store::Blobs::open(source.path()).unwrap();
    current.recover(&mut conn).await.unwrap();
    assert!(!sealed.exists());
    assert_eq!(
        current
            .read(&current.locate(&mut conn, &original).await.unwrap())
            .unwrap(),
        b"a common command"
    );
    drop(current);
    let busy = restore_database(&url, &artifact, None).await.unwrap_err();
    assert!(busy.to_string().contains("stop the Sinex writer"), "{busy}");
    // Closing a client can return before PostgreSQL has torn down its
    // session. Confirm the lock is free before testing the next refusal.
    let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
        .bind(sinex_schema::WRITER_LOCK)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(released);
    conn.close().await.unwrap();

    let populated = restore_database(&url, &artifact, None).await.unwrap_err();
    assert!(
        populated.to_string().contains("newly created database"),
        "{populated}"
    );
    recreate_restore_target(&db).await;
    restore_database(&url, &artifact, None).await.unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    assert_eq!(StreamStart::establish(&mut conn).await.unwrap(), identity);
    let wrapped: Vec<u8> = sqlx::query_scalar(
        "SELECT wrapped_key FROM privacy.data_keys WHERE key_ref='original-key'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(wrapped, b"original wrapped key");

    let blobs = sinex_store::Blobs::open(copied_store.path()).unwrap();
    blobs.load(&mut conn).await.unwrap();
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &original).await.unwrap())
            .unwrap(),
        b"a common command"
    );
    admit(&url, &blobs, "z restored branch").await;
    let after = run(&mut conn, selection, None, &context, &first)
        .await
        .unwrap();
    assert_eq!(before.resolved.commit_seq, after.resolved.commit_seq);
    assert_eq!(before.rows, after.rows);
    assert!(matches!(
        run(&mut conn, selection, None, &context, &old_next).await,
        Err(sinex_store::Error::Invalid(_) | sinex_store::Error::StaleCursor)
    ));
    let new_next = Page {
        cursor: after.page.cursor,
        ..first
    };
    assert!(new_next.cursor.is_some());
    let restored_next = run(&mut conn, selection, None, &context, &new_next)
        .await
        .unwrap();
    assert_eq!(restored_next.rows[0]["command"], "z restored branch");
}

#[devkit::test]
async fn exporter_loss_between_dumps_refuses_second_dump(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    key(&mut conn, "before-loss", b"wrapped").await;
    let (hold, _) = backup::hold(&mut conn, sinex_model::OperationId::new(), "test")
        .await
        .unwrap();
    let mut snapshot = Snapshot::export(
        PgConnection::connect(&url).await.unwrap(),
        hold.clone(),
        url,
    )
    .await
    .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(snapshot.connection())
        .await
        .unwrap();
    let output = tempfile::tempdir().unwrap();
    for name in ["main", "keys"] {
        std::fs::create_dir(output.path().join(name)).unwrap();
    }
    let (_sender, stop) = watch::channel(false);
    dump(&snapshot, output.path(), false, stop.clone())
        .await
        .unwrap();
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(terminated);
    assert!(dump(&snapshot, output.path(), true, stop).await.is_err());
    assert!(!output.path().join("manifest.json").exists());
    assert!(
        backup::get(&mut conn, hold.id)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_none()
    );
}

/// Restore the older SQL checkpoint and the copied source spool after
/// publication advanced and deleted the original segment. Resume must admit
/// the stored pending record rather than skip it using the newer checkpoint.
#[devkit::test]
async fn backup_mid_acquisition_restores_pending_spool(db: devkit::pg::TestDatabase) {
    use crate::{
        binding_reader::{self, BindingReader, Rounds},
        material_access::{Access, Sink},
        reader_context::ReaderContext,
    };
    use sinex_source_core::{
        Binding, Settings,
        drivers::live_stream::{Rotation, SpoolWriter},
    };
    use sinex_sources::sources::journald;
    use sinex_transport::backup::capture_tree;
    let root = tempfile::tempdir().unwrap();
    let spool = root.path().join("spool");
    let source = root.path().join("store");
    let artifact = root.path().join("artifact");
    let restored_store = root.path().join("restored-store");
    let url = db.url(None);
    let settings = sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).unwrap();
    let mut context = ReaderContext::open(&url, &source, settings.clone())
        .await
        .unwrap();
    let binding = Binding::of(&journald::SPEC, &spool, Settings::new("synthetic-host"));
    let mut reader = vec![BindingReader::new(&journald::FORMAT, binding.clone()).unwrap()];
    let mut rounds = Rounds::default();
    let sink = Sink(context.blobs.clone());
    let (_stop, stop) = watch::channel(false);
    let append = |writer: &mut SpoolWriter, cursor: &str, message: &str| {
        let entry = format!(
            "__CURSOR={cursor}\n__REALTIME_TIMESTAMP=1000000\nMESSAGE={message}\n_HOSTNAME=synthetic-host\n\n"
        );
        writer
            .append(sinex_model::Timestamp::now(), entry.as_bytes())
            .unwrap();
        writer.sync().unwrap();
    };
    let mut capture =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    append(
        &mut capture,
        "s=0123456789abcdef0123456789abcdef;i=10;b=sample",
        "original-record",
    );
    for (_, result) in binding_reader::read(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        &sink,
        &mut reader,
        &mut rounds,
        stop.clone(),
        Access::default(),
        crate::stage::ReadMode::ToEnd,
        &mut |_, _| {},
    )
    .await
    {
        result.unwrap();
    }
    let original_ids: Vec<uuid::Uuid> = sqlx::query_scalar(
        "SELECT id FROM core.events WHERE source='machine.journald' ORDER BY id",
    )
    .fetch_all(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(original_ids.len(), 1);
    append(
        &mut capture,
        "s=0123456789abcdef0123456789abcdef;i=11;b=sample",
        "pending-before-hold",
    );
    let segment = spool.join("000000000000.stream");
    let pending = std::fs::read(&segment).unwrap();
    // Keep a real binding round in acquisition while backup fixes its position.
    // Only the wrapper's first poll is stopped; the real spool driver,
    // admission, cursor and spool file removal paths stay in use.
    struct PausedPoll {
        inner: Box<dyn sinex_source_core::Reader>,
        entered: Option<tokio::sync::oneshot::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
    }
    impl sinex_source_core::Reader for PausedPoll {
        fn poll(
            &mut self,
            clock: sinex_source_core::Clock,
            cursor: &serde_json::Value,
        ) -> Result<sinex_source_core::drivers::Acquired, sinex_source_core::drivers::DriverError>
        {
            if let Some(entered) = self.entered.take() {
                entered.send(()).unwrap();
                self.release.recv().map_err(|error| {
                    sinex_source_core::drivers::DriverError::Read(error.to_string())
                })?;
            }
            self.inner.poll(clock, cursor)
        }
        fn committed(
            &mut self,
            cursor: &serde_json::Value,
        ) -> Result<usize, sinex_source_core::drivers::DriverError> {
            self.inner.committed(cursor)
        }
    }
    let sinex_source_core::Reading::Polled(inner) =
        (journald::FORMAT.reader.unwrap())(sinex_model::Timestamp::now, &binding).unwrap()
    else {
        panic!("journald has a polled spool reader")
    };
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    reader = vec![
        BindingReader::with_reading(
            &journald::FORMAT,
            binding.clone(),
            sinex_source_core::Reading::Polled(Box::new(PausedPoll {
                inner,
                entered: Some(entered),
                release: resume,
            })),
        )
        .unwrap(),
    ];
    let mut report = |_: &str, _: &Result<crate::stage::Totals>| {};
    let reading = binding_reader::read(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        &sink,
        &mut reader,
        &mut rounds,
        stop.clone(),
        Access::default(),
        crate::stage::ReadMode::ToEnd,
        &mut report,
    );
    let copying = async {
        waiting.await.unwrap();
        let publication = context.writer.source_publication();
        let copied = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let _paused: tokio::sync::OwnedRwLockWriteGuard<()> = publication.pause().await;
            let snapshot = context
                .writer
                .backup_snapshot(sinex_model::OperationId::new(), "synthetic-backup")
                .await
                .unwrap();
            create(&artifact).unwrap();
            assert_private_roots(&artifact);
            let local = local_sources(Ok(vec![binding.clone()]), &artifact).await;
            assert_eq!(local.unavailable, None);
            assert!(
                !local.files.is_empty(),
                "built-in source bytes must be acquired"
            );
            assert_private_roots(&artifact);
            (snapshot, local)
        })
        .await;
        let prepared = match copied {
            Ok((snapshot, local)) => {
                prepare(
                    snapshot,
                    &source,
                    &artifact,
                    stop.clone(),
                    "synthetic-source-backup".into(),
                    vec![local],
                    Some(vec!["@daemon".into()]),
                )
                .await
            }
            Err(error) => Err(crate::Error::internal(format!(
                "backup waited for unfinished acquisition: {error}"
            ))),
        };
        // Keep acquisition unfinished through both real dumps and manifest
        // publication, and release it even when preparation failed.
        release.send(()).unwrap();
        prepared.unwrap()
    };
    let (read, manifest) = tokio::join!(reading, copying);
    for (_, result) in read {
        result.unwrap();
    }
    drop(capture);
    let mut next =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    append(&mut next, "later-cursor", "after-hold-record");
    for (_, result) in binding_reader::read(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        &sink,
        &mut reader,
        &mut rounds,
        stop.clone(),
        Access::default(),
        crate::stage::ReadMode::ToEnd,
        &mut |_, _| {},
    )
    .await
    {
        result.unwrap();
    }
    assert!(
        !segment.try_exists().unwrap(),
        "acknowledged segment remains"
    );
    let current: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE source='machine.journald'")
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
    assert_eq!(current, 3);
    assert!(manifest.producers_complete);
    assert_private_roots(&artifact);
    drop(next);
    drop(sink);
    context.close().await.unwrap();
    recreate_restore_target(&db).await;
    restore_database(&url, &artifact, None).await.unwrap();
    std::fs::remove_dir_all(&spool).unwrap();
    capture_tree(
        &artifact.join("main/local-sources/spool/0"),
        &spool,
        &std::sync::atomic::AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(std::fs::read(&segment).unwrap(), pending);
    capture_tree(
        &artifact.join("main/segments"),
        &restored_store.join("segments"),
        &std::sync::atomic::AtomicBool::new(false),
    )
    .unwrap();
    let mut context = ReaderContext::open(&url, &restored_store, settings)
        .await
        .unwrap();
    let restored_ids: Vec<uuid::Uuid> = sqlx::query_scalar(
        "SELECT id FROM core.events WHERE source='machine.journald' ORDER BY id",
    )
    .fetch_all(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(restored_ids, original_ids);
    // The dump carries the cursor's head and its event once. A confirmation
    // must still be able to recover the exact event hash after restoration.
    let restored: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.live_equivalence k
         JOIN core.head_hashes($1) h ON h.id=k.event_id
         JOIN core.events e ON e.id=h.id
         WHERE k.record_hash IS NULL AND h.record_hash=e.record_hash
           AND get_byte(k.equivalence_key,0)=4
           AND core.decode_equivalence_key(k.equivalence_key)=e.equivalence_key",
    )
    .bind(&restored_ids)
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(restored, 1);
    let sink = Sink(context.blobs.clone());
    let mut resumed = vec![BindingReader::new(&journald::FORMAT, binding).unwrap()];
    for (_, result) in binding_reader::read(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        &sink,
        &mut resumed,
        &mut Rounds::default(),
        stop,
        Access::default(),
        crate::stage::ReadMode::ToEnd,
        &mut |_, _| {},
    )
    .await
    {
        result.unwrap();
    }
    let payloads: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT payload FROM core.events WHERE source='machine.journald' ORDER BY id",
    )
    .fetch_all(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(payloads.len(), 2);
    let encoded = serde_json::to_string(&payloads).unwrap();
    assert!(encoded.contains("pending-before-hold"));
    assert!(!encoded.contains("after-hold-record"));
    drop(sink);
    context.close().await.unwrap();
}

#[devkit::test]
fn libpq_uri_passwords_stay_in_the_child_environment_and_plain_names_stay_plain() {
    use std::ffi::OsStr;
    for (uri, expected) in [
        (
            "POSTGRESQL://neutral:synthetic+%2B%25%2F%40%E7%A7%98%E5%AF%86@localhost/database?sslmode=require&application_name=neutral",
            "synthetic++%/@秘密",
        ),
        (
            "postgresql://neutral:userinfo%2Bignored@localhost/database?password=first%2Bignored&sslmode=require&password=last%2B%25%2F%40%E7%A7%98%E5%AF%86&application_name=neutral",
            "last+%/@秘密",
        ),
        (
            "postgresql://neutral@localhost/database?password=left+right&sslmode=require&application_name=neutral",
            "left right",
        ),
    ] {
        for program in ["pg_dump", "pg_restore"] {
            let command = pg_command(program, uri).unwrap();
            let command = command.as_std();
            let args = command.get_args().collect::<Vec<_>>();
            assert_eq!(args.len(), 2);
            assert_eq!(args[0], OsStr::new("--dbname"));
            let public = url::Url::parse(args[1].to_str().unwrap()).unwrap();
            assert!(public.password().is_none());
            let pairs = public.query_pairs().collect::<Vec<_>>();
            assert!(!pairs.iter().any(|(key, _)| key == "password"));
            assert!(
                pairs
                    .iter()
                    .any(|(key, value)| key == "sslmode" && value == "require")
            );
            assert!(
                pairs
                    .iter()
                    .any(|(key, value)| key == "application_name" && value == "neutral")
            );
            let password = command
                .get_envs()
                .find(|(key, _)| *key == "PGPASSWORD")
                .unwrap()
                .1;
            assert_eq!(password, Some(OsStr::new(expected)));
            assert_eq!(
                command
                    .get_envs()
                    .find(|(key, _)| *key == "PGDATABASE")
                    .unwrap()
                    .1,
                None
            );
        }
    }
    let command = pg_command("pg_dump", "neutral_database").unwrap();
    assert_eq!(command.as_std().get_args().count(), 0);
    assert_eq!(
        command
            .as_std()
            .get_envs()
            .find(|(key, _)| *key == "PGDATABASE")
            .unwrap()
            .1,
        Some(OsStr::new("neutral_database"))
    );
    let command = pg_command(
        "pg_dump",
        "postgresql:///database?host=%2Fsynthetic%2Fsocket",
    )
    .unwrap();
    assert_eq!(
        command.as_std().get_args().next(),
        Some(OsStr::new("--dbname"))
    );
    assert!(
        !command
            .as_std()
            .get_envs()
            .any(|(key, _)| key == "PGPASSWORD")
    );
}

#[devkit::test]
fn libpq_uri_options_preserve_spaces_and_literal_plus_signs() {
    for program in ["pg_dump", "pg_restore"] {
        let command = pg_command(
            program,
            "postgresql:///database?host=%2Fsynthetic%2Fprivate%20socket&options=-c%20statement_timeout%3D5000+-c%20application_name%3Dleft%2Bright",
        )
        .unwrap();
        let uri = command.as_std().get_args().nth(1).unwrap();
        let uri = url::Url::parse(uri.to_str().unwrap()).unwrap();
        // This is libpq's percent decoding, without form decoding '+' as space.
        let options = uri
            .query()
            .unwrap()
            .split('&')
            .map(|pair| {
                let (key, value) = pair.split_once('=').unwrap();
                (
                    percent_encoding::percent_decode_str(key)
                        .decode_utf8()
                        .unwrap()
                        .into_owned(),
                    percent_encoding::percent_decode_str(value)
                        .decode_utf8()
                        .unwrap()
                        .into_owned(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            options,
            [
                ("host".into(), "/synthetic/private socket".into()),
                (
                    "options".into(),
                    "-c statement_timeout=5000 -c application_name=left+right".into()
                ),
            ]
        );
        assert!(!uri.query().unwrap().contains('+'));
    }
}

/// Index search over the committed events, page by page, the way the search
/// reader does.
/// What the search reader does from its start until it has caught up.
async fn index_search(conn: &mut PgConnection) {
    let mut position =
        sinex_store::commit_log::consumer_position(conn, sinex_store::read_models::SEARCH_TEXT)
            .await
            .unwrap();
    loop {
        let page = sinex_store::commit_log::after_in_one_snapshot(
            conn,
            position,
            100,
            sinex_store::PAGE_BYTES,
            |_, _| true,
        )
        .await
        .unwrap();
        let Some(up_to) = page.up_to else { return };
        let mut tx = conn.begin().await.unwrap();
        sinex_store::read_models::apply_search_text(&mut tx, &page.events)
            .await
            .unwrap();
        sinex_store::commit_log::set_consumer_position(
            &mut tx,
            sinex_store::read_models::SEARCH_TEXT,
            up_to,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        position = up_to;
    }
}

async fn search_rows(conn: &mut PgConnection) -> Vec<(uuid::Uuid, String)> {
    sqlx::query_as("SELECT event_id, text FROM core.search_text ORDER BY event_id")
        .fetch_all(conn)
        .await
        .unwrap()
}

/// Native zstd compression preserves restored bytes. Search tables and their
/// position are excluded; the reader rebuilds them from the restored events.
#[devkit::test]
async fn restore_without_search_tables_rebuilds_search(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let source = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let artifact = output.path().join("artifact");
    create(&artifact).unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let blobs = sinex_store::Blobs::open(source.path()).unwrap();
    blobs.load(&mut conn).await.unwrap();
    let original_bytes = [0, 1, b'\t', b'\n', b'\\', b'\r', 0x80, 0xff].repeat(1 << 20);
    sqlx::query(
        "CREATE TABLE public.backup_payload (id bigint PRIMARY KEY, payload bytea NOT NULL)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("INSERT INTO public.backup_payload VALUES(1,$1)")
        .bind(&original_bytes)
        .execute(&mut conn)
        .await
        .unwrap();
    let (writer, queues) = crate::writer::channels();
    let task = tokio::spawn(crate::writer::run(
        url.clone(),
        crate::writer::claim(PgConnection::connect(&url).await.unwrap())
            .await
            .unwrap(),
        queues,
        std::sync::Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    for command in ["cargo build --release", "git rebase origin/master"] {
        let outcome = writer
            .submit(crate::writer::Priority::Live, live_batch(&blobs, command))
            .await
            .unwrap();
        assert_eq!(outcome.admitted, 1);
    }
    // Three captures with identical bytes. Only one was complete at
    // this cut under the selected root. Even the partial one will have
    // its entire stored extent checked.
    let bytes = b"{\"seq\":1}\n";
    for (path, pending) in [
        ("/synthetic/activity/clipboard-20000101.jsonl", 0),
        ("/synthetic/activity/clipboard-20000102.jsonl", 1),
        ("/other/activity/clipboard-20000101.jsonl", 0),
    ] {
        let id = sinex_model::MaterialId::new();
        let mut progress = crate::fixture_source::progress(id, bytes);
        progress.binding = path.into();
        progress.input.locator = path.into();
        let material = progress.material.as_mut().unwrap();
        material.parser = "sinnix-lake:desktop.clipboard".into();
        material.manifest.path = Some(path.into());
        material.manifest.file_offset = Some(0);
        material.blob = blobs.put(bytes).unwrap();
        progress.cursor = serde_json::json!({
            "material":id, "offset":bytes.len(), "size":bytes.len()+pending, "through":bytes.len()
        });
        let batch = sinex_model::Batch {
            run: sinex_model::RunId::new(),
            kind: sinex_model::BatchKind::Source(Box::new(progress)),
            records: vec![],
            archive: vec![],
        };
        writer
            .submit(crate::writer::Priority::Live, batch)
            .await
            .unwrap();
    }
    // Index before the fixed position, so the dump has search rows to leave
    // out and a position that covered them.
    index_search(&mut conn).await;
    assert_eq!(search_rows(&mut conn).await.len(), 2);
    assert!(
        sinex_store::commit_log::consumer_position(
            &mut conn,
            sinex_store::read_models::SEARCH_TEXT
        )
        .await
        .unwrap()
            > 0
    );
    let mut snapshot = writer
        .backup_snapshot(sinex_model::OperationId::new(), "operator")
        .await
        .unwrap();
    // What the dump holds, read through the exported snapshot itself.
    let at_cut: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM core.events ORDER BY id")
        .fetch_all(snapshot.connection())
        .await
        .unwrap();
    let head_at_cut: i64 =
        sqlx::query_scalar("SELECT value FROM core.counters WHERE name = 'commit_seq'")
            .fetch_one(snapshot.connection())
            .await
            .unwrap();
    let (_stop, stop) = watch::channel(false);
    prepare(
        snapshot,
        source.path(),
        &artifact,
        stop,
        "synthetic-source-revision".into(),
        Vec::new(),
        Some(Vec::new()),
    )
    .await
    .unwrap();
    drop(writer);
    task.await.unwrap().unwrap();
    // The hold commits its own operation event inside the snapshot. Index
    // everything, then expect the rows of exactly the events the dump holds.
    index_search(&mut conn).await;
    let indexed: Vec<(uuid::Uuid, String)> = search_rows(&mut conn)
        .await
        .into_iter()
        .filter(|(id, _)| at_cut.contains(id))
        .collect();
    let indexed_trigram: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT event_id,text FROM core.search_text WHERE trigram AND event_id=ANY($1) ORDER BY event_id, part",
    )
    .bind(&at_cut)
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert!(!indexed_trigram.is_empty());
    conn.close().await.unwrap();
    let listing = tokio::process::Command::new("pg_restore")
        .arg("--list")
        .arg(artifact.join("main/sinex.dump"))
        .output()
        .await
        .unwrap();
    assert!(listing.status.success());
    let listing = String::from_utf8(listing.stdout).unwrap();
    assert!(
        listing.contains("Compression: zstd"),
        "the custom archive must use native zstd compression:\n{listing}"
    );

    let dump_bytes = std::fs::metadata(artifact.join("main/sinex.dump"))
        .unwrap()
        .len();
    eprintln!(
        "custom dump: {dump_bytes} bytes for {} synthetic payload bytes",
        original_bytes.len()
    );
    assert!(
        dump_bytes < original_bytes.len() as u64 / 2,
        "the real dump must compress the synthetic byte payload, not stage its dense COPY text"
    );

    assert!(!listing.contains("TABLE DATA core query_cursor_key"));
    recreate_restore_target(&db).await;
    // Reject mixed snapshots and same-size corruption before starting
    // PostgreSQL recovery. The intact pair must still restore into this target.
    let pair = artifact.join("keys/manifest.json");
    let original = std::fs::read(&pair).unwrap();
    let mut other: Manifest = serde_json::from_slice(&original).unwrap();
    other.boundary.id = OperationId::new();
    std::fs::write(&pair, serde_json::to_vec_pretty(&other).unwrap()).unwrap();
    let error = restore_database(&url, &artifact, None).await.unwrap_err();
    assert!(error.to_string().contains("manifests differ"), "{error}");
    std::fs::write(&pair, original).unwrap();
    for archive in ["main/sinex.dump", "keys/data-keys.dump"] {
        let path = artifact.join(archive);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[0] ^= 1;
        std::fs::write(&path, &bytes).unwrap();
        let error = restore_database(&url, &artifact, None).await.unwrap_err();
        assert!(
            error.to_string().contains(&format!("{archive} differs")),
            "{error}"
        );
        bytes[0] ^= 1;
        std::fs::write(&path, bytes).unwrap();
    }
    let mut inventory = Vec::new();
    restore_database(
        &url,
        &artifact,
        Some(sinex_store::backup::CaptureInventory {
            realm: Path::new("/synthetic"),
            host: "synthetic",
            output: &mut inventory,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&inventory).unwrap(),
        serde_json::json!({
            "path":"activity/clipboard-20000101.jsonl", "closed":true,
            "bytes":bytes.len(), "blake3":blake3::hash(bytes).to_hex().as_str(),
        })
    );
    let mut restored = PgConnection::connect(&url).await.unwrap();
    assert!(
        sinex_store::query::continuation::seal_key(&mut restored)
            .await
            .is_ok()
    );
    let restored_bytes: Vec<u8> =
        sqlx::query_scalar("SELECT payload FROM public.backup_payload WHERE id=1")
            .fetch_one(&mut restored)
            .await
            .unwrap();
    assert_eq!(
        restored_bytes, original_bytes,
        "native pg_restore must preserve every byte"
    );
    let events: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM core.events ORDER BY id")
        .fetch_all(&mut restored)
        .await
        .unwrap();
    assert_eq!(events, at_cut);
    // The restored copy has none of the index rows the backup's position
    // covered; the restore rewound that position to the beginning.
    assert!(search_rows(&mut restored).await.is_empty());
    assert_eq!(
        sinex_store::commit_log::consumer_position(
            &mut restored,
            sinex_store::read_models::SEARCH_TEXT
        )
        .await
        .unwrap(),
        0
    );
    index_search(&mut restored).await;
    assert_eq!(search_rows(&mut restored).await, indexed);
    let rebuilt_trigram: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT event_id,text FROM core.search_text WHERE trigram ORDER BY event_id, part",
    )
    .fetch_all(&mut restored)
    .await
    .unwrap();
    assert_eq!(rebuilt_trigram, indexed_trigram);

    assert_eq!(
        sinex_store::commit_log::consumer_position(
            &mut restored,
            sinex_store::read_models::SEARCH_TEXT
        )
        .await
        .unwrap(),
        head_at_cut
    );
}

#[test]
fn backup_sync_leaves_the_async_worker_available() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dump");
    std::fs::write(&path, b"synthetic dump").unwrap();
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    runtime.block_on(async {
        let blocking = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            released.recv().unwrap();
        });
        running.await.unwrap();
        let mut syncing = Box::pin(sync_file(&path));
        let mut context = Context::from_waker(Waker::noop());
        let first = syncing.as_mut().poll(&mut context);
        // Release before asserting so a failed assertion cannot strand the worker.
        release.send(()).unwrap();
        assert!(matches!(first, Poll::Pending));
        blocking.await.unwrap();
        syncing.await.unwrap();
    });
}

#[test]
fn copy_identity_is_bounded_and_preserves_other_connection_options() {
    let id = OperationId::new();
    assert_eq!(policy::application(id).len(), 45);
    let parsed = url::Url::parse(
        &copy_url(
            "postgresql://user:p%2Bass@localhost/db?options=a%2Bb+c&application_name=old",
            id,
        )
        .unwrap(),
    )
    .unwrap();
    let pairs: Vec<_> = parsed.query_pairs().collect();
    assert_eq!(
        pairs
            .iter()
            .filter(|(key, _)| key == "application_name")
            .count(),
        1
    );
    assert!(
        pairs
            .iter()
            .any(|(key, value)| key == "options" && value == "a+b c")
    );
    assert_eq!(parsed.password(), Some("p%2Bass"));
}

#[devkit::test]
async fn leader_crash_reaps_real_dump_waiting_on_a_relation_lock(db: devkit::pg::TestDatabase) {
    use sqlx::Connection;
    let url = db.url(None);
    let operation = OperationId::new();
    let tag = policy::application(operation);
    let mut policy_owner = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    policy::pause(&mut policy_owner, operation, "synthetic")
        .await
        .unwrap();
    let mut exporter = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query("CREATE TABLE public.synthetic_backup_lock(value integer)")
        .execute(&mut exporter)
        .await
        .unwrap();
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut exporter)
        .await
        .unwrap();
    let snapshot: String = sqlx::query_scalar("SELECT pg_export_snapshot()")
        .fetch_one(&mut exporter)
        .await
        .unwrap();
    let mut blocker = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query("BEGIN").execute(&mut blocker).await.unwrap();
    sqlx::query("LOCK TABLE public.synthetic_backup_lock IN ACCESS EXCLUSIVE MODE")
        .execute(&mut blocker)
        .await
        .unwrap();
    let mut observer = sqlx::PgConnection::connect(&url).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut command = std::process::Command::new("sh");
    command.args(["-c",
        "pg_dump --dbname=\"$DATABASE\" --schema-only --snapshot=\"$SNAPSHOT\" > /dev/null & child=$!; printf '%s %s\\n' $$ $child > \"$1\"; wait", "synthetic-backup"]).arg(root.path().join("pids"));
    command
        .env("DATABASE", &url)
        .env("PGAPPNAME", &tag)
        .env("SNAPSHOT", snapshot);
    let (registered, ready) = tokio::sync::oneshot::channel();
    let process = tokio::task::spawn_blocking(move || {
        let mut child = sinex_process::Child::spawn(&mut command).unwrap();
        assert!(registered.send(child.control()).is_ok());
        child.wait().unwrap()
    });
    struct Stop(std::sync::Arc<sinex_process::Control>);
    impl Drop for Stop {
        fn drop(&mut self) {
            self.0.kill();
        }
    }
    let _stop: Stop = Stop(ready.await.unwrap());
    let crashed = async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND application_name=$1 AND wait_event_type='Lock')").bind(&tag).fetch_one(&mut observer).await.unwrap();
            if waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
        let pids: Vec<u32> = std::fs::read_to_string(root.path().join("pids"))
            .unwrap()
            .split_whitespace()
            .map(|pid| pid.parse().unwrap())
            .collect();
        let leader = pids[0];
        rustix::process::kill_process(
            rustix::process::Pid::from_raw(leader.try_into().unwrap()).unwrap(),
            rustix::process::Signal::KILL,
        )
        .unwrap();
        process.await.unwrap()
    };
    let status = tokio::time::timeout(std::time::Duration::from_secs(30), crashed)
        .await
        .expect("leader death must reap locked dump");
    assert!(!status.success());
    for pid in std::fs::read_to_string(root.path().join("pids"))
        .unwrap()
        .split_whitespace()
    {
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}")).exists(),
            "owned child must be reaped"
        );
    }
    // The client owns OS reaping; the daemon owns departure of its tagged
    // database sessions, including a backend still waiting on this lock.
    policy::finish(&mut policy_owner, operation).await.unwrap();
    loop {
        let remaining:i64=sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name=$1").bind(&tag).fetch_one(&mut observer).await.unwrap();
        if remaining == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
    sqlx::query("ROLLBACK")
        .execute(&mut exporter)
        .await
        .unwrap();
    policy_owner.close().await.unwrap();
}
