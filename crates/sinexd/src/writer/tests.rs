use super::*;
mod replay;
mod requests;
use crate::Error;
use sinex_model::{
    BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation, RecordOutcome,
    RunId, Timestamp, event_types::CommandImported,
};

fn batch(tag: &str) -> Batch {
    let event = Event::build(
        &CommandImported {
            command: tag.into(),
            hostname: "h".into(),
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
        kind: BatchKind::Api { actor: "t".into() },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![event],
        }],
        archive: vec![],
    }
}

// Prepare the inputs before queueing anything. Priority and cancellation
// tests depend on submission doing no database work before the writer runs.
async fn batches<const N: usize>(
    conn: &mut PgConnection,
    tags: [impl AsRef<str>; N],
) -> [Batch; N] {
    let batches = tags.map(|tag| batch(tag.as_ref()));
    crate::fixture_materials::register(conn, batches.iter().flat_map(Batch::events))
        .await
        .unwrap();
    batches
}

#[devkit::test]
async fn live_batches_go_before_queued_bulk_work(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    let bulk = batches(
        &mut connection,
        std::array::from_fn::<_, 5, _>(|i| format!("bulk{i}")),
    )
    .await;
    let [live_batch] = batches(&mut connection, ["live"]).await;
    let (handle, queues) = channels();
    let mut waits = Vec::new();
    for item in bulk {
        let h = handle.clone();
        waits.push(tokio::spawn(
            async move { h.submit(Priority::Bulk, item).await },
        ));
    }
    let h = handle.clone();
    let live = tokio::spawn(async move { h.submit(Priority::Live, live_batch).await });
    // Everything is queued before the writer starts.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let writer = tokio::spawn(run(
        url,
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    let live_seq = live.await.unwrap().unwrap().commit_seq.unwrap().0;
    let mut bulk_seqs = Vec::new();
    for w in waits {
        bulk_seqs.push(w.await.unwrap().unwrap().commit_seq.unwrap().0);
    }
    assert_eq!(live_seq, 1, "the live batch committed first");
    assert!(bulk_seqs.iter().all(|s| *s > live_seq));
    drop(handle);
    writer.await.unwrap().unwrap();
}

#[devkit::test]
async fn a_refused_batch_does_not_stop_the_writer(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    let [mut bad, good] = batches(&mut connection, ["x", "ok"]).await;
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url,
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    if let RecordOutcome::Events { events, .. } = &mut bad.records[0] {
        events[0].payload["command"] = serde_json::json!("nul\u{0}");
    }
    assert!(matches!(
        handle.submit(Priority::Live, bad).await,
        Err(WriteError::InvalidData(code)) if code == "22P05"
    ));
    assert_eq!(
        handle.submit(Priority::Live, good).await.unwrap().admitted,
        1
    );
    drop(handle);
    writer.await.unwrap().unwrap();
}

/// No silent loss under backpressure: with the writer stalled, far
/// more batches than the queues hold are handed over; producers wait
/// rather than drop, and once the writer runs each is admitted once.
#[devkit::test]
async fn a_stalled_writer_makes_producers_wait_and_loses_nothing(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    const N: usize = DEPTH * 10;
    let bulk = batches(
        &mut connection,
        std::array::from_fn::<_, N, _>(|i| format!("b{i}")),
    )
    .await;
    let (handle, queues) = channels();
    let waits: Vec<_> = bulk
        .into_iter()
        .map(|item| {
            let h = handle.clone();
            tokio::spawn(async move { h.submit(Priority::Bulk, item).await })
        })
        .collect();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        waits.iter().all(|w| !w.is_finished()),
        "nothing completes while the writer is stalled"
    );
    let writer = tokio::spawn(run(
        url,
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    let mut seqs = std::collections::BTreeSet::new();
    for w in waits {
        let out = w.await.unwrap().unwrap();
        assert_eq!(out.admitted, 1);
        assert!(
            seqs.insert(out.commit_seq.unwrap().0),
            "one commit_seq per batch"
        );
    }
    assert_eq!(seqs.len(), N);
    drop(handle);
    writer.await.unwrap().unwrap();
}

/// One writer per database: a second claim is refused while the
/// first connection lives, and granted once it is gone.
#[devkit::test]
async fn only_one_connection_can_claim_the_writer(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let first = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    let first = claim(first).await.unwrap();
    let second = PgConnection::connect(&url).await.unwrap();
    assert!(claim(second).await.is_err());
    first.close().await.unwrap();
    let second = PgConnection::connect(&url).await.unwrap();
    claim(second).await.unwrap();
}

#[devkit::test]
async fn queued_checks_reject_a_revoked_unlock_and_roll_back_before_commit(
    db: devkit::pg::TestDatabase,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let url = db.url(None);
    let mut connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    let [revoked, cancel, retry] = batches(
        &mut connection,
        ["revoked", "cancel-before-commit", "unrelated retry"],
    )
    .await;
    let (handle, queues) = channels();
    let unlock = crate::material_access::sealing::Unlock::new(
        sinex_sealing::Identity::generate(),
        std::time::Duration::from_secs(30),
    )
    .unwrap();
    let check_unlock = unlock.clone();
    let h = handle.clone();
    let queued = tokio::spawn(async move {
        h.submit_checked(
            Priority::Bulk,
            revoked,
            Arc::new(move || check_unlock.check()),
            None,
        )
        .await
    });
    while queues.bulk.len() != 1 {
        tokio::task::yield_now().await;
    }
    unlock.revoke();
    let writer = tokio::spawn(run(
        url.clone(),
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    assert!(matches!(queued.await.unwrap(), Err(WriteError::Refused(_))));
    let calls = Arc::new(AtomicUsize::new(0));
    let checked = calls.clone();
    let result = handle
        .submit_checked(
            Priority::Bulk,
            cancel,
            Arc::new(move || {
                if checked.fetch_add(1, Ordering::SeqCst) == 0 {
                    Ok(())
                } else {
                    Err(Error::internal("capture canceled before commit"))
                }
            }),
            None,
        )
        .await;
    assert!(matches!(result, Err(WriteError::Refused(_))));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the second check is inside the admission transaction"
    );
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "revoked queued work and canceled uncommitted events remain absent"
    );
    assert_eq!(
        handle.submit(Priority::Live, retry).await.unwrap().admitted,
        1
    );
    drop(handle);
    writer.await.unwrap().unwrap();
}

/// A capture that stored its bytes before a tombstone removed the same bytes
/// is refused, rather than registering a material whose file is gone.
#[devkit::test]
async fn a_batch_whose_bytes_are_not_stored_is_refused(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    let bytes = b"synthetic stored bytes";
    let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
    let source = || Batch {
        run: RunId::new(),
        kind: BatchKind::Source(Box::new(sinex_model::SourceProgress {
            source: None,
            host: None,
            binding: "synthetic".into(),
            data_keys: Vec::new(),
            input: sinex_model::InputRef {
                kind: "file".into(),
                locator: "synthetic".into(),
                host: "h".into(),
            },
            observation: Default::default(),
            revision: sinex_model::RevisionChange::Appended,
            material: Some(sinex_model::MaterialRef {
                id: MaterialId(uuid::Uuid::from_u128(7)),
                input: None,
                blob: blob.clone(),
                length: bytes.len() as u64,
                part_index: 0,
                previous_part: None,
                parser: "zsh".into(),
                parser_version: 1,
                manifest: sinex_model::Manifest::from_json(serde_json::json!({})),
            }),
            cursor: serde_json::json!({"offset": 1}),
            carry: serde_json::Value::Null,
            memory: None,
        })),
        records: vec![],
        archive: vec![],
    };
    let refused = handle.submit(Priority::Bulk, source()).await.unwrap_err();
    assert!(refused.to_string().contains("does not hold"), "{refused}");
    blobs.put(bytes).unwrap();
    let obstruction = dir.path().join("segments");
    std::fs::write(&obstruction, b"synthetic filesystem obstruction").unwrap();
    let error = handle
        .submit_source(Priority::Bulk, source(), Arc::new(|| Ok(())), None)
        .await
        .unwrap_err();
    assert!(matches!(error, WriteError::Unavailable(_)));
    let mut reader = PgConnection::connect(&url).await.unwrap();
    let positions: i64 = sqlx::query_scalar("SELECT count(*) FROM raw.positions")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    assert_eq!(
        positions, 0,
        "an I/O failure cannot acknowledge source progress"
    );
    std::fs::remove_file(obstruction).unwrap();
    handle
        .submit_source(Priority::Bulk, source(), Arc::new(|| Ok(())), None)
        .await
        .unwrap();
    let cursor: Value =
        sqlx::query_scalar("SELECT cursor FROM raw.positions WHERE binding='synthetic'")
            .fetch_one(&mut reader)
            .await
            .unwrap();
    assert_eq!(cursor, serde_json::json!({"offset":1}));

    // The writer checks an encoding again at append, after preparation.
    // Its original stays available even when the prepared inode changed.
    use std::os::unix::fs::FileExt;
    let original = b"separate original whose preparation will change";
    let scratch = tempfile::tempdir().unwrap();
    let prepared = hashed_blobs::Preparation::new(scratch.path())
        .unwrap()
        .plain_checked(original.as_slice(), 3, || Ok::<_, hashed_blobs::Error>(()))
        .unwrap();
    let descriptor = prepared.descriptor();
    let file = prepared.into_file();
    let corruptor = file.try_clone().unwrap();
    let name = blobs
        .put_prepared(hashed_blobs::Prepared::from_own_encoding(file, descriptor).unwrap())
        .unwrap();
    let mut first = [0];
    corruptor.read_exact_at(&mut first, 0).unwrap();
    corruptor.write_all_at(&[first[0] ^ 1], 0).unwrap();
    let mut damaged = source();
    if let BatchKind::Source(progress) = &mut damaged.kind {
        progress.binding = "damaged-preparation".into();
        progress.input.locator = "synthetic-damaged".into();
        let material = progress.material.as_mut().unwrap();
        material.id = MaterialId::new();
        material.blob = name;
        material.length = original.len() as u64;
    }
    let error = handle
        .submit_source(Priority::Bulk, damaged, Arc::new(|| Ok(())), None)
        .await
        .unwrap_err();
    assert!(
        matches!(error, WriteError::StorageRefused(reason) if reason.contains("prepared encoding changed before append"))
    );
    let damaged_positions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raw.positions WHERE binding='damaged-preparation'",
    )
    .fetch_one(&mut reader)
    .await
    .unwrap();
    assert_eq!(
        damaged_positions, 0,
        "integrity refusal cannot be recorded as source success"
    );
    drop(handle);
    writer.await.unwrap().unwrap();
}

#[devkit::test]
async fn source_content_refusals_keep_material_failures_and_advance_the_cursor(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::{InputRef, Manifest, MaterialRef, RevisionChange, SourceProgress};
    let url = db.url(None);
    let connection = AdmissionContext::connect(&url).await.unwrap();
    let mut reader = PgConnection::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let bytes = b"unknown source kind";
    let blob = blobs.put(bytes).unwrap();
    let material = MaterialId::new();
    let progress = SourceProgress {
        source: None,
        host: None,
        binding: "synthetic-refusal".into(),
        data_keys: vec![],
        input: InputRef {
            kind: "file".into(),
            locator: "synthetic".into(),
            host: "h".into(),
        },
        observation: Default::default(),
        revision: RevisionChange::Appended,
        material: Some(MaterialRef {
            id: material,
            input: None,
            blob: blob.clone(),
            length: bytes.len() as u64,
            part_index: 0,
            previous_part: None,
            parser: "synthetic".into(),
            parser_version: 1,
            manifest: Manifest::default(),
        }),
        cursor: serde_json::json!({"offset": 7}),
        carry: serde_json::Value::Null,
        memory: None,
    };
    let source = |command: &str, record_offset: u64, offset: usize| {
        let mut offered = batch(command);
        let mut progress = progress.clone();
        if record_offset != 0 {
            progress.material = None;
            progress.revision = RevisionChange::Same;
        }
        progress.cursor = serde_json::json!({"offset": offset});
        offered.kind = BatchKind::Source(Box::new(progress));
        let location = RecordLocation {
            material,
            record_offset,
        };
        if let RecordOutcome::Events {
            location: record_location,
            events,
        } = &mut offered.records[0]
        {
            *record_location = Some(location);
            events[0].origin = Origin::Record {
                location,
                output_index: 0,
            };
        }
        offered
    };
    let mut bad = source("x", 0, 7);
    if let RecordOutcome::Events { events, .. } = &mut bad.records[0] {
        events[0].event_type = "synthetic.unknown".into();
    }
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url,
        connection,
        queues,
        Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    let mut separate_file = bad.clone();
    let owned = b"separately owned source bytes";
    let owned_blob = blobs.put(owned).unwrap();
    if let RecordOutcome::Events { events, .. } = &mut separate_file.records[0] {
        events[0].owned_blobs.push(sinex_model::OwnedBlob {
            blob: owned_blob.clone(),
            size: owned.len() as u64,
        });
    }
    assert!(matches!(
        handle
            .submit_source(Priority::Live, separate_file, Arc::new(|| Ok(())), None)
            .await,
        Err(WriteError::Refused(_))
    ));
    let positions: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raw.positions WHERE binding='synthetic-refusal'")
            .fetch_one(&mut reader)
            .await
            .unwrap();
    assert_eq!(positions, 0);
    assert!(blobs.contains(&mut reader, &owned_blob).await.unwrap());
    let unlock = crate::material_access::sealing::Unlock::new(
        sinex_sealing::Identity::generate(),
        Duration::from_secs(60),
    )
    .unwrap();
    let checked = unlock.clone();
    let cancelled = interrupt_write(
        &mut reader,
        "LOCK TABLE core.blob_extents IN SHARE MODE",
        handle.submit_source(
            Priority::Live,
            bad.clone(),
            Arc::new(move || checked.check()),
            None,
        ),
        || unlock.revoke(),
    )
    .await;
    assert!(matches!(cancelled, Err(WriteError::Refused(_))));
    let empty: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT FROM raw.positions) AND NOT EXISTS(SELECT FROM raw.failures) AND NOT EXISTS(SELECT FROM core.events) AND NOT EXISTS(SELECT FROM core.blob_extents)").fetch_one(&mut reader).await.unwrap();
    assert!(
        empty,
        "a revoked refusal cannot publish a cursor or its material"
    );
    let outcome = handle
        .submit_source(Priority::Live, bad, Arc::new(|| Ok(())), None)
        .await
        .unwrap();
    assert_eq!(outcome.admitted, 0);
    assert_eq!(outcome.failures, 1);
    let failures: i64 = sqlx::query_scalar("SELECT count(*) FROM raw.failures WHERE material_id=$1 AND record_offset=0 AND reason LIKE 'content refused:%'").bind(material.0).fetch_one(&mut reader).await.unwrap();
    assert_eq!(failures, 1);
    let cursor: Value =
        sqlx::query_scalar("SELECT cursor FROM raw.positions WHERE binding='synthetic-refusal'")
            .fetch_one(&mut reader)
            .await
            .unwrap();
    assert_eq!(cursor["offset"], 7);
    // A valid envelope cannot lend its coordinates to an invalid event.
    for bad_kind in [false, true] {
        let mut mismatched = source("mismatched", 1, 12);
        if let RecordOutcome::Events { events, .. } = &mut mismatched.records[0] {
            if let Origin::Record { location, .. } = &mut events[0].origin {
                location.material = MaterialId::new();
            }
            if bad_kind {
                events[0].event_type = "synthetic.unknown".into();
            }
        }
        assert!(matches!(
            handle
                .submit_source(Priority::Live, mismatched, Arc::new(|| Ok(())), None)
                .await,
            Err(WriteError::Refused(_))
        ));
    }
    let state: (Value, i64) = sqlx::query_as(
        "SELECT cursor, (SELECT count(*) FROM raw.failures) FROM raw.positions WHERE binding='synthetic-refusal'",
    ).fetch_one(&mut reader).await.unwrap();
    assert_eq!(state, (cursor, 1));
    // Bypass the native builder deliberately: this exercises PostgreSQL's
    // final data-refusal boundary for an outside offered payload.
    let mut nul = source("placeholder", 8, 15);
    if let RecordOutcome::Events { events, .. } = &mut nul.records[0] {
        events[0].payload["command"] = serde_json::json!("private\0value");
    }
    let outcome = handle
        .submit_source(Priority::Live, nul, Arc::new(|| Ok(())), None)
        .await
        .unwrap();
    assert_eq!(outcome.failures, 1);
    let reason: String = sqlx::query_scalar(
        "SELECT reason FROM raw.failures WHERE material_id=$1 AND record_offset=8",
    )
    .bind(material.0)
    .fetch_one(&mut reader)
    .await
    .unwrap();
    assert!(reason.contains("database refused invalid data"), "{reason}");
    assert!(!reason.contains("private"));
    assert!(blobs.contains(&mut reader, &blob).await.unwrap());
    // One refused record among several: only it is charged; the valid
    // records of the same batch are admitted with the cursor.
    let mut mixed = source("valid first", 9, 15);
    for (record_offset, command) in [(10, "refused"), (11, "valid last")] {
        let mut record = source(command, record_offset, 15).records.remove(0);
        if command == "refused"
            && let RecordOutcome::Events { events, .. } = &mut record
        {
            events[0].payload["command"] = serde_json::json!("private\0value");
        }
        mixed.records.push(record);
    }
    let outcome = handle
        .submit_source(Priority::Live, mixed, Arc::new(|| Ok(())), None)
        .await
        .unwrap();
    assert_eq!((outcome.admitted, outcome.failures), (2, 1));
    let charged: Vec<i64> = sqlx::query_scalar(
        "SELECT record_offset FROM raw.failures WHERE material_id=$1 AND record_offset BETWEEN 9 AND 11",
    )
    .bind(material.0)
    .fetch_all(&mut reader)
    .await
    .unwrap();
    assert_eq!(charged, [10]);
    assert_eq!(
        handle
            .submit_source(
                Priority::Live,
                source("after refusal", 16, bytes.len()),
                Arc::new(|| Ok(())),
                None
            )
            .await
            .unwrap()
            .admitted,
        1
    );
    let cursor: Value =
        sqlx::query_scalar("SELECT cursor FROM raw.positions WHERE binding='synthetic-refusal'")
            .fetch_one(&mut reader)
            .await
            .unwrap();
    assert_eq!(cursor["offset"], bytes.len());
    drop(handle);
    writer.await.unwrap().unwrap();
}

#[devkit::test]
async fn temporary_database_errors_remain_retryable(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    sqlx::query("SET statement_timeout = '5ms'")
        .execute(&mut *conn)
        .await
        .unwrap();
    let timeout = sqlx::query("SELECT pg_sleep(1)")
        .execute(&mut *conn)
        .await
        .unwrap_err();
    assert!(matches!(
        WriteError::from(sinex_store::Error::from(timeout)),
        WriteError::Unavailable(_)
    ));
    sqlx::query("SET statement_timeout = 0")
        .execute(&mut *conn)
        .await
        .unwrap();
    let invalid = sqlx::query("SELECT 'invalid'::integer")
        .execute(&mut *conn)
        .await
        .unwrap_err();
    assert!(matches!(
        WriteError::from(sinex_store::Error::from(invalid)),
        WriteError::InvalidData(_)
    ));
    let [after] = batches(&mut conn, ["after-timeout"]).await;
    let outcome = admit_batch(
        &mut conn,
        &Admit::plain(Arc::new(after)),
        &sinex_store::NoDerivations,
        None,
    )
    .await
    .unwrap()
    .outcome;
    assert_eq!(outcome.admitted, 1);
}

#[devkit::test]
async fn only_transient_sqlstates_are_retryable(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    for (code, temporary) in [
        ("08006", true),
        ("40001", true),
        ("40P01", true),
        ("53100", true),
        ("57014", true),
        ("58030", true),
        ("22021", false),
        ("22P05", false),
        ("23505", false),
        ("54000", false),
        ("42601", false),
    ] {
        let query = format!(
            "DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = '{code}', MESSAGE = 'synthetic admission failure'; END $$"
        );
        let error = sqlx::query(&query).execute(&mut conn).await.unwrap_err();
        let error = WriteError::from(sinex_store::Error::from(error));
        assert_eq!(
            matches!(error, WriteError::Unavailable(_)),
            temporary,
            "{code}"
        );
        assert_eq!(
            matches!(error, WriteError::InvalidData(_)),
            code.starts_with("22"),
            "{code}"
        );
        assert!(
            !error.to_string().contains("synthetic admission failure"),
            "database details must stay private"
        );
        let refusal = error.content_refusal();
        assert_eq!(
            refusal.is_some(),
            matches!(code, "22021" | "22P05" | "23505" | "54000"),
            "{code}"
        );
        let failure = command_surface::Failure::from(error);
        assert_eq!(failure.retryable, temporary, "{code}");
    }
    for error in [
        sqlx::Error::Io(std::io::Error::other("synthetic")),
        sqlx::Error::PoolClosed,
        sqlx::Error::PoolTimedOut,
        sqlx::Error::WorkerCrashed,
    ] {
        assert!(matches!(
            WriteError::from(sinex_store::Error::from(error)),
            WriteError::Unavailable(_)
        ));
    }
}

#[devkit::test]
async fn schema_is_validated_after_waiting_for_the_writer_claim(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut upgrade = PgConnection::connect(&url).await.unwrap();
    let mut tx = upgrade.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(sinex_schema::WRITER_LOCK)
        .execute(&mut *tx)
        .await
        .unwrap();
    let holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let claimant_url = url.clone();
    let waiting =
        tokio::spawn(
            async move { claim(PgConnection::connect(&claimant_url).await.unwrap()).await },
        );
    // The claim is really waiting on the lock, not merely not yet started.
    // The holder's own activity view is fixed for its transaction, so a third
    // connection watches.
    let mut watch = PgConnection::connect(&url).await.unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> $1 AND wait_event_type = 'Lock'",
    )
    .bind(holder)
    .fetch_one(&mut watch)
    .await
    .unwrap()
        == 0
    {
        assert!(!waiting.is_finished(), "the claim ended without waiting");
        assert!(std::time::Instant::now() < deadline, "the claim never waited for the lock");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(!waiting.is_finished());
    sqlx::query("UPDATE sinex_schema.applied SET version=version+1")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let error = waiting.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("schema version"));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM privacy.settings")
            .fetch_one(&mut upgrade)
            .await
            .unwrap(),
        0
    );
    // A refused version check closes its claimed session.
    let won: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(sinex_schema::WRITER_LOCK)
        .fetch_one(&mut upgrade)
        .await
        .unwrap();
    assert!(won);
}

/// A writer that loses its connection answers the job it was running and
/// stops, so the daemon restarts through its recovery instead of resuming
/// on a fresh connection.
#[devkit::test]
async fn a_lost_connection_stops_the_writer(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = claim(PgConnection::connect(&url).await.unwrap())
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut connection)
        .await
        .unwrap();
    let [warm, lost, after] = batches(
        &mut connection,
        ["warm", "lost connection", "after the loss"],
    )
    .await;
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        connection,
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    handle.submit(Priority::Live, warm).await.unwrap();
    let mut other = PgConnection::connect(&url).await.unwrap();
    sqlx::query("SELECT pg_terminate_backend($1, 5000)")
        .bind(pid)
        .execute(&mut other)
        .await
        .unwrap();
    assert!(handle.submit(Priority::Live, lost).await.is_err());
    assert!(
        writer.await.unwrap().is_err(),
        "the writer stops with the connection error"
    );
    assert!(matches!(
        handle.submit(Priority::Live, after).await,
        Err(WriteError::Stopped)
    ));
}

#[devkit::test]
async fn backup_release_dirties_held_punches_for_the_next_group_without_reopen(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    blobs.load(&mut conn).await.unwrap();
    let bytes = b"bytes protected by the two writer holds";
    let name = blobs.put(bytes).unwrap();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,$2,'present')")
        .bind(&name)
        .bind(bytes.len() as i64)
        .execute(&mut conn)
        .await
        .unwrap();
    let orphan = blobs.put(b"orphan protected by the same holds").unwrap();
    sinex_store::blobs::commit_pending_extents(&mut conn, &blobs, &[name.clone(), orphan.clone()])
        .await
        .unwrap();
    let before = std::fs::read(root.path().join("segments/current.hb")).unwrap();
    let [during, after] = batches(
        &mut conn,
        ["while-second-hold-is-open", "after-last-release"],
    )
    .await;
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        claim(PgConnection::connect(&url).await.unwrap())
            .await
            .unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    let one = handle.backup_hold("one").await.unwrap();
    let two = handle.backup_hold("two").await.unwrap();
    sqlx::query("UPDATE core.blobs SET status='deleting' WHERE hash=$1")
        .bind(&name)
        .execute(&mut conn)
        .await
        .unwrap();
    // Mirror the marker a real tombstone commits.
    sqlx::query("UPDATE core.blob_extents SET deleting=true WHERE hash=ANY($1)")
        .bind([name.clone(), orphan.clone()])
        .execute(&mut conn)
        .await
        .unwrap();
    handle.backup_release(one.id, "operator").await.unwrap();
    handle.submit(Priority::Live, during).await.unwrap();
    assert_eq!(
        &std::fs::read(root.path().join("segments/current.hb")).unwrap()[..before.len()],
        before
    );
    handle.backup_release(two.id, "operator").await.unwrap();
    handle.submit(Priority::Live, after).await.unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM core.blobs WHERE hash=$1")
        .bind(&name)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(status, "removed");
    let orphan_exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM core.blob_extents WHERE hash=$1)")
            .bind(orphan)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(!orphan_exists);
    assert_ne!(
        &std::fs::read(root.path().join("segments/current.hb")).unwrap()[..before.len()],
        before
    );
    drop(handle);
    writer.await.unwrap().unwrap();
}

#[test]
fn a_moved_signal_checkpoint_is_a_stale_write() {
    assert!(matches!(
        WriteError::from(sinex_store::Error::StaleCheckpoint),
        WriteError::Stale(_)
    ));
    assert!(matches!(
        WriteError::from(sinex_store::Error::Invalid(
            "signal checkpoint changed".into()
        )),
        WriteError::Refused(_)
    ));
}

mod source_turns;

#[devkit::test]
fn required_blob_refusals_stop_while_storage_io_remains_retryable() {
    for error in [
        hashed_blobs::Error::Refused("required encoding identity differs".into()),
        hashed_blobs::Error::Corrupt {
            segment: "synthetic".into(),
            offset: 0,
            len: 1,
            what: "required bytes changed".into(),
        },
    ] {
        let error = sinex_store::Error::Blob(error);
        let expected = error.to_string();
        let error = WriteError::from(error);
        assert!(
            error.content_refusal().is_none(),
            "integrity failures cannot become recorded content refusals"
        );
        assert!(matches!(error, WriteError::StorageRefused(reason) if reason == expected));
    }
    for kind in [
        std::io::ErrorKind::PermissionDenied,
        std::io::ErrorKind::ReadOnlyFilesystem,
    ] {
        let error = sinex_store::Error::Blob(hashed_blobs::Error::Io(std::io::Error::from(kind)));
        let error = WriteError::from(error);
        assert!(error.content_refusal().is_none());
        assert!(matches!(error, WriteError::StorageRefused(_)));
    }
    let error = std::io::Error::from_raw_os_error(5);
    assert!(matches!(
        WriteError::from(sinex_store::Error::Blob(hashed_blobs::Error::Io(error))),
        WriteError::Unavailable(_)
    ));
}

impl WriterHandle {
    pub(crate) async fn lifecycle_step(
        &self,
        operation: &lifecycle::Operation,
        roots: lifecycle::Roots,
    ) -> Result<LifecycleStep, WriteError> {
        self.lifecycle_batch(operation, roots, None).await
    }
}

#[devkit::test]
async fn failed_export_releases_only_its_fresh_hold(db: devkit::pg::TestDatabase) {
    use sinex_store::backup;

    let mut conn = claim(PgConnection::connect(&db.url(None)).await.unwrap())
        .await
        .unwrap();
    let manual = OperationId::new();
    backup::hold(&mut conn, manual, "operator").await.unwrap();
    let socket = tempfile::tempdir().unwrap();
    let unavailable = format!("postgresql:///fixture?host={}", socket.path().display());
    let mut dirty = false;
    let failed = OperationId::new();
    let error = backup_snapshot(&mut conn, &unavailable, failed, "operator", &mut dirty)
        .await
        .err()
        .expect("no exporter on the fixture socket");
    assert!(matches!(error, WriteError::Unavailable(_)));
    assert!(dirty);
    assert!(
        backup::get(&mut conn, failed)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_some()
    );
    dirty = false;
    assert!(matches!(
        backup_snapshot(&mut conn, &unavailable, manual, "operator", &mut dirty).await,
        Err(WriteError::Refused(_))
    ));
    assert!(!dirty);
    assert!(
        backup::get(&mut conn, manual)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_none()
    );

    sqlx::query("ALTER TABLE core.backup_holds ADD CONSTRAINT fixture_refusal CHECK (released_at IS NULL) NOT VALID")
        .execute(&mut *conn).await.unwrap();
    let retained = OperationId::new();
    let failure = backup_snapshot(&mut conn, &unavailable, retained, "operator", &mut dirty)
        .await
        .err()
        .expect("release must be refused")
        .to_string();
    assert!(failure.contains(&error.to_string()), "{failure}");
    assert!(failure.contains(&retained.to_string()), "{failure}");
    assert!(!dirty);
    assert!(
        backup::get(&mut conn, retained)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_none()
    );
}

/// Block the actual side write, leaving preceding reads and admission free.
pub(crate) async fn interrupt_write<T>(
    conn: &mut PgConnection,
    lock: &'static str,
    write: impl std::future::Future<Output = T>,
    interrupt: impl FnOnce(),
) -> T {
    let mut tx = conn.begin().await.unwrap();
    sqlx::query(lock).execute(&mut *tx).await.unwrap();
    let blocked = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))"
            ).fetch_one(&mut *tx).await.unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        interrupt();
        tx.rollback().await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(write, blocked).0
    })
    .await
    .expect("writer did not reach the locked side write")
}

#[devkit::test]
async fn cancelled_stage_sync_stays_private_across_an_unrelated_commit(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::stage::{File, FileReading, Inventory};
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        AdmissionContext::connect(&url).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    let inventory = |tag: &str, material| Inventory {
        files: vec![File {
            path: tag.into(),
            container: None,
            size: Some(tag.len() as u64),
            reading: FileReading::Unparsed { candidates: vec![] },
            members: vec![],
            products: Default::default(),
            material,
        }],
    };
    let begin = |tag: &str, operation| {
        handle.stage(StageWrite::Begin {
            operation,
            actor: "operator".into(),
            scope: serde_json::json!({"items":[{"path":tag}]}),
            inventory: inventory(tag, None),
        })
    };
    let progress = |tag: &str, operation, id, blob: String, check| {
        handle.stage(StageWrite::Progress {
            operation,
            check,
            inventory: inventory(tag, Some(id)),
            unparsed: Some(Box::new(sinex_store::stages::Unparsed {
                id,
                binding: tag.into(),
                input: sinex_model::InputRef {
                    kind: "file".into(),
                    locator: tag.into(),
                    host: "test".into(),
                },
                observation: Default::default(),
                blob,
                length: tag.len() as u64,
                manifest: Default::default(),
            })),
        })
    };
    let a = OperationId::new();
    let id = MaterialId::new();
    begin("first", a).await.unwrap();
    let owner = blobs.preparations();
    let name = owner
        .put_prepared(
            blobs
                .prepare_seekable(std::io::Cursor::new(b"first"))
                .unwrap(),
        )
        .unwrap();
    let (stop, requested) = watch::channel(false);
    let check: AdmissionCheck = Arc::new(move || {
        if *requested.borrow() {
            Err(Error::refused("stopped stage"))
        } else {
            Ok(())
        }
    });
    let result = interrupt_write(
        &mut conn,
        "LOCK TABLE core.blob_extents IN SHARE MODE",
        progress("first", a, id, name.clone(), check),
        || stop.send(true).unwrap(),
    )
    .await;
    assert!(
        matches!(result,Err(WriteError::Refused(message)) if message.contains("stopped stage"))
    );
    drop(owner);
    let saved = sinex_store::stages::show(&mut conn, a)
        .await
        .unwrap()
        .unwrap();
    assert!(saved.inventory.inventory.files[0].material.is_none());
    let empty: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT FROM raw.materials) AND NOT EXISTS(SELECT FROM core.blob_extents) AND NOT EXISTS(SELECT FROM core.blob_segments)").fetch_one(&mut conn).await.unwrap();
    assert!(empty);

    let b = OperationId::new();
    begin("second", b).await.unwrap();
    let other = blobs.put(b"second").unwrap();
    progress(
        "second",
        b,
        MaterialId::new(),
        other.clone(),
        Arc::new(|| Ok(())),
    )
    .await
    .unwrap();
    let published: Vec<String> = sqlx::query_scalar("SELECT hash FROM core.blob_extents")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(published, vec![other]);
    let end = std::fs::metadata(dir.path().join("segments/current.hb"))
        .unwrap()
        .len();
    progress("first", a, id, name.clone(), Arc::new(|| Ok(())))
        .await
        .unwrap();
    assert_eq!(
        std::fs::metadata(dir.path().join("segments/current.hb"))
            .unwrap()
            .len(),
        end
    );
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &name).await.unwrap())
            .unwrap(),
        b"first"
    );
    drop(handle);
    writer.await.unwrap().unwrap();
}
