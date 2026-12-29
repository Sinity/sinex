use super::*;

#[tokio::test]
async fn shutdown_summary_keeps_unjoined_completions_and_actual_cancellations() {
    let mut tasks = Tasks::default();
    let writer = tasks.spawn("writer", async { Ok(()) });
    let (entered, ready) = tokio::sync::oneshot::channel();
    tasks.spawn("held", async move {
        entered.send(()).unwrap();
        std::future::pending().await
    });
    ready.await.unwrap();
    while !writer.is_finished() {
        tokio::task::yield_now().await;
    }
    let summary = tasks.finish(Duration::ZERO).await;
    assert_eq!(summary.requested, 2);
    assert_eq!(summary.joined, 2);
    assert!(summary.writer_joined);
    assert_eq!(summary.abort_requested, 1);
    assert_eq!(summary.cancelled, 1);
    assert_eq!(summary.failed, 0);
    assert_eq!(summary.panicked, 0);
    let reported = serde_json::to_value(summary).unwrap();
    assert_eq!(reported["tasks"][0]["name"], "writer");
    assert_eq!(reported["tasks"][0]["outcome"], "complete");
    assert_eq!(reported["tasks"][1]["name"], "held");
    assert_eq!(reported["tasks"][1]["outcome"], "cancelled");
}

fn shutdown_batch(tag: &str) -> sinex_model::Batch {
    use sinex_model::{
        Batch, BatchKind, Class, Event, IngressFrame, MaterialId, Origin, ReadingOrder,
        RecordLocation, RecordOutcome, RunId, Timestamp, event_types::CommandImported,
    };
    let event = Event::build(
        &CommandImported {
            command: tag.into(),
            hostname: "synthetic".into(),
            started_at: Some(Timestamp::from_unix_secs(1).unwrap()),
            header_elapsed: Some(0),
            paths: vec![],
            n: 0,
        },
        "synthetic-shutdown",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(tag.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap();
    Batch {
        run: RunId::new(),
        kind: BatchKind::Ingress(Box::new(IngressFrame {
            body: sinex_protocol::Ingress::body_identity(None, tag.as_bytes()),
            built_in_source: None,
            source_fingerprint: None,
            host: None,
            family: None,
            write_kind_prefixes: vec![],
            assign_orders: vec![],
            producer: "synthetic-shutdown".into(),
            frame: tag.into(),
            material: None,
            refusal: None,
            declarations: vec![],
            source: None,
            event_types: vec![],
            replace: None,
        })),
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![event],
        }],
        archive: vec![],
    }
}

#[devkit::test]
async fn interrupted_writer_rolls_back_after_disconnect_and_allows_exact_frame_retry(
    db: devkit::pg::TestDatabase,
) {
    use sinex_store::NoDerivations;
    let url = db.url(None);
    let mut observer = connect(&url, "sinex.test").await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE public.shutdown_probe(id uuid PRIMARY KEY);
        CREATE FUNCTION public.hold_shutdown_insert() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          INSERT INTO public.shutdown_probe VALUES(NEW.id);
          PERFORM pg_advisory_xact_lock(927161);
          RETURN NEW;
        END $$;
        CREATE TRIGGER hold_shutdown_insert AFTER INSERT ON core.events
        FOR EACH ROW WHEN (NEW.payload->>'command' LIKE 'held-%')
        EXECUTE FUNCTION public.hold_shutdown_insert()",
    )
    .execute(&mut observer)
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    blobs.load(&mut observer).await.unwrap();
    let offered = |tag: &str| {
        let mut batch = shutdown_batch(tag);
        let id = batch
            .events()
            .next()
            .unwrap()
            .location()
            .unwrap()
            .0
            .material;
        let sinex_model::BatchKind::Ingress(frame) = &mut batch.kind else {
            unreachable!()
        };
        blobs.put(tag.as_bytes()).unwrap();
        frame.material = Some(crate::fixture_source::progress(id, tag.as_bytes()));
        batch
    };
    let committed = offered("acknowledged");
    let mut connection = writer::claim(connect(&url, "sinex.test").await.unwrap())
        .await
        .unwrap()
        .with_blobs(Some(blobs.clone()));
    let mut tx = connection.begin().await.unwrap();
    let acknowledged = tx.admit(&committed, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    connection.close().await.unwrap();
    let recorded:serde_json::Value=sqlx::query_scalar("SELECT to_jsonb(f) FROM core.ingress_frames f WHERE producer='synthetic-shutdown' AND frame='acknowledged'")
        .fetch_one(&mut observer).await.unwrap();
    // Watch the fixture's advisory lock directly. The backend's reported
    // wait event can change while the lock request is still pending.
    let waits_on_probe = "SELECT EXISTS(SELECT 1 FROM pg_locks
        WHERE pid=$1 AND locktype='advisory' AND classid=0
          AND objid=927161 AND objsubid=1 AND NOT granted)";
    for detects_disconnect in [false, true] {
        let mut blocker = connect(&url, "sinex.test").await.unwrap();
        sqlx::query("SELECT pg_advisory_lock(927161)")
            .execute(&mut blocker)
            .await
            .unwrap();
        let mut connection = writer::claim(connect(&url, "sinex.test").await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW client_connection_check_interval")
                .fetch_one(&mut *connection)
                .await
                .unwrap(),
            "1s"
        );
        if !detects_disconnect {
            // Reproduce the preceding connection behavior, even after joining
            // the aborted future: its server statement still owns the claim.
            sqlx::query("SET client_connection_check_interval=0")
                .execute(&mut *connection)
                .await
                .unwrap();
        }
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        let (handle, queues) = writer::channels();
        let mut tasks = Tasks::default();
        let database = url.clone();
        let store = blobs.clone();
        tasks.spawn("writer", async move {
            writer::run(
                database,
                connection,
                queues,
                Arc::new(NoDerivations),
                Some(store),
            )
            .await
        });
        let pending = offered(if detects_disconnect {
            "held-new"
        } else {
            "held-old"
        });
        let submitted = pending.clone();
        let waiting =
            tokio::spawn(async move { handle.submit(writer::Priority::Live, submitted).await });
        // The actual writer statement reaches its held transaction.
        until(&mut observer, waits_on_probe, pid).await;
        if detects_disconnect {
            assert_eq!(tasks.finish(Duration::ZERO).await.cancelled, 1);
        } else {
            tasks.running.abort_all();
            while tasks.join_next().await.is_some() {}
            assert!(
                sqlx::query_scalar::<_, bool>(waits_on_probe)
                    .bind(pid)
                    .fetch_one(&mut observer)
                    .await
                    .unwrap(),
                "old disconnect left the writer backend alive"
            );
            assert!(
                !sinex_store::writer_lock::try_claim(&mut observer)
                    .await
                    .unwrap()
            );
            assert!(
                sqlx::query_scalar::<_, bool>("SELECT pg_cancel_backend($1)")
                    .bind(pid)
                    .fetch_one(&mut observer)
                    .await
                    .unwrap()
            );
        }
        assert!(
            matches!(waiting.await.unwrap(), Err(writer::WriteError::Stopped)),
            "an interrupted frame has no acknowledgment"
        );
        // The writer backend exits.
        until(
            &mut observer,
            "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)",
            pid,
        )
        .await;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.shutdown_probe")
                .fetch_one(&mut observer)
                .await
                .unwrap(),
            if detects_disconnect { 1 } else { 0 }
        );
        let after:serde_json::Value=sqlx::query_scalar("SELECT to_jsonb(f) FROM core.ingress_frames f WHERE producer='synthetic-shutdown' AND frame='acknowledged'")
            .fetch_one(&mut observer).await.unwrap();
        assert_eq!(
            after, recorded,
            "prior committed acknowledgment is unchanged"
        );
        let frame = match &pending.kind {
            sinex_model::BatchKind::Ingress(f) => &f.frame,
            _ => unreachable!(),
        };
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM core.ingress_frames WHERE producer='synthetic-shutdown' AND frame=$1")
            .bind(frame).fetch_one(&mut observer).await.unwrap(),0,"unfinished frame and its acknowledgment rolled back");
        sqlx::query("SELECT pg_advisory_unlock(927161)")
            .execute(&mut blocker)
            .await
            .unwrap();
        blocker.close().await.unwrap();
        let mut fresh = writer::claim(connect(&url, "sinex.test").await.unwrap())
            .await
            .unwrap()
            .with_blobs(Some(blobs.clone()));
        let mut tx = fresh.begin().await.unwrap();
        let retried = tx.admit(&pending, &NoDerivations).await.unwrap();
        assert_eq!(retried.admitted, 1);
        let duplicate = tx.admit(&pending, &NoDerivations).await.unwrap();
        assert_eq!(retried.commit_seq, duplicate.commit_seq);
        assert_eq!(retried.admitted_ids, duplicate.admitted_ids);
        tx.commit().await.unwrap();
        fresh.close().await.unwrap();
    }
    assert_eq!(acknowledged.admitted, 1);
}

#[devkit::test]
async fn shutdown_releases_source_and_backup_waiting_on_publication(db: devkit::pg::TestDatabase) {
    use sinex_store::NoDerivations;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let url = db.url(None);
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(&root.path().join("store")).unwrap();
    let original = b"synthetic stored source record\n";
    let blob = blobs.put(original).unwrap();
    let mut observer = connect(&url, "sinex.test").await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE public.backup_shutdown_probe(id uuid PRIMARY KEY);
        CREATE FUNCTION public.hold_backup_shutdown() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO public.backup_shutdown_probe VALUES(NEW.id);
          PERFORM pg_advisory_xact_lock(927162); RETURN NEW; END $$;
        CREATE TRIGGER hold_backup_shutdown AFTER INSERT ON core.events
        FOR EACH ROW EXECUTE FUNCTION public.hold_backup_shutdown()",
    )
    .execute(&mut observer)
    .await
    .unwrap();
    let mut blocker = connect(&url, "sinex.test").await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(927162)")
        .execute(&mut blocker)
        .await
        .unwrap();
    let mut connection = writer::claim(connect(&url, "sinex.test").await.unwrap())
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    let (handle, queues) = writer::channels();
    let mut tasks = Tasks::default();
    let database = url.clone();
    let store = blobs.clone();
    tasks.spawn("writer", async move {
        writer::run(
            database,
            connection,
            queues,
            Arc::new(NoDerivations),
            Some(store),
        )
        .await
    });
    let mut pending = shutdown_batch("held-publication");
    let event = pending.records.first_mut().unwrap();
    let sinex_model::RecordOutcome::Events { events, .. } = event else {
        unreachable!()
    };
    let material = match events[0].origin {
        sinex_model::Origin::Record { location, .. } => location.material,
        _ => unreachable!(),
    };
    let progress = sinex_model::SourceProgress {
        source: None,
        host: None,
        binding: "synthetic-backup-shutdown".into(),
        data_keys: vec![],
        input: sinex_model::InputRef {
            kind: "file".into(),
            locator: "synthetic".into(),
            host: "synthetic".into(),
        },
        observation: Default::default(),
        revision: sinex_model::RevisionChange::Appended,
        material: Some(sinex_model::MaterialRef {
            id: material,
            input: None,
            blob: blob.clone(),
            length: original.len() as u64,
            part_index: 0,
            previous_part: None,
            parser: "synthetic".into(),
            parser_version: 1,
            manifest: Default::default(),
        }),
        cursor: serde_json::json!({"offset": original.len()}),
        carry: serde_json::Value::Null,
        memory: None,
    };
    let sinex_model::BatchKind::Ingress(frame) = &mut pending.kind else {
        unreachable!()
    };
    frame.material = Some(progress);
    let submitted = pending.clone();
    let source_handle = handle.clone();
    let (source_done, source_result) = tokio::sync::oneshot::channel();
    tasks.spawn("source", async move {
        let result = source_handle
            .submit_source(writer::Priority::Bulk, submitted, Arc::new(|| Ok(())), None)
            .await;
        assert!(
            source_done.send(result).is_ok(),
            "source result receiver closed"
        );
        Ok(())
    });
    // The source owns an admitted writer and publication read guard.
    until(
        &mut observer,
        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock')",
        pid,
    )
    .await;
    let broker = devkit::nats::test_nats().unwrap();
    let client = async_nats::connect(broker.url()).await.unwrap();
    let subjects = sinex_protocol::Subjects::sinex();
    let producer = broker.prefix().to_owned();
    use futures::{FutureExt, StreamExt};
    let mut requests = client.subscribe(subjects.backup(&producer)).await.unwrap();
    // An ordered broker response proves the subscription is installed.
    async_nats::jetstream::new(client.clone())
        .query_account()
        .await
        .unwrap();
    let producer_client = client.clone();
    let reads = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .unwrap();
    let (stop, stopped) = watch::channel(false);
    let api = Api {
        changes: None,
        backup_copy: Default::default(),
        backup_producers: Some((client, subjects, vec![producer])),
        source_config: Default::default(),
        source_status: Default::default(),
        sampler: Default::default(),
        running_stages: Default::default(),
        sql_cursors: Default::default(),
        stop: stopped.clone(),
        reads,
        writer: Some(handle.clone()),
        blobs: blobs.clone(),
        zone: jiff::tz::TimeZone::get("UTC").unwrap(),
        day_start: jiff::civil::Time::constant(4, 0, 0, 0),
        derivations: crate::derivation_runner::Catalog::new(&Default::default()).unwrap(),
        agent_grants: vec![],
        unlock: Default::default(),
        host: "synthetic".into(),
        library_roots: vec![],
        library_cache: root.path().join("library-cache"),
    };
    let active_copy = api.backup_copy.clone();
    let socket = root.path().join("api.sock");
    let config = api::Config {
        socket: socket.clone(),
        listen: None,
        tokens: api::Tokens::new(None, None, Some("operator".into())),
        notify: None,
    };
    let (_commits, commits) = watch::channel(0);
    let (_models, models) = watch::channel(());
    let mut api_stop = stopped;
    tasks.spawn(
        "API",
        api::serve(
            config,
            api.clone(),
            std::sync::Arc::new(api::operation_table(api)),
            commits,
            models,
            async move {
                crate::daemon::wait_for_stop(&mut api_stop).await;
            },
        ),
    );
    // The real API listener accepts.
    let mut request = loop {
        match tokio::net::UnixStream::connect(&socket).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(POLL).await,
        }
    };
    // The socket appears only once it is the daemon user's alone.
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&socket).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let names: Vec<_> = std::fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().starts_with(".api.sock"))
            .collect();
        assert!(names.is_empty(), "the private bind name is left: {names:?}");
    }
    let output = root.path().join("backup");
    request.write_all(format!("GET /v1/backup/prepare?to={} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer operator\r\nConnection: close\r\n\r\n", output.display()).as_bytes()).await.unwrap();
    // The admitted request owns the copy while its policy pause waits
    // behind the source writer blocked above.
    while active_copy.try_lock().is_ok() {
        tokio::time::sleep(POLL).await;
    }
    assert!(!root.path().join("backup/boundary.json").exists());
    drop(handle);
    stop.send_replace(true);
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT pg_cancel_backend($1)")
            .bind(pid)
            .fetch_one(&mut observer)
            .await
            .unwrap()
    );
    // Shutdown joins the source, the writer and the backup API.
    let summary = tasks.finish(Duration::from_millis(100)).await;
    assert_eq!(summary.requested, summary.joined);
    assert!(
        source_result.await.unwrap().is_err(),
        "no acknowledgment on canceled source"
    );
    let mut response = Vec::new();
    // The owned HTTP request is released.
    request.read_to_end(&mut response).await.unwrap();
    async_nats::jetstream::new(producer_client)
        .query_account()
        .await
        .unwrap();
    assert!(
        requests.next().now_or_never().is_none(),
        "cancellation before preparation must not pause a producer"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.backup_shutdown_probe")
            .fetch_one(&mut observer)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raw.positions WHERE binding='synthetic-backup-shutdown'"
        )
        .fetch_one(&mut observer)
        .await
        .unwrap(),
        0
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM core.ingress_frames WHERE producer='synthetic-shutdown' AND frame='held-publication'")
        .fetch_one(&mut observer).await.unwrap(), 0);
    // The writer's backend exits. PostgreSQL removes it from
    // pg_stat_activity after the client side has closed, so wait for it.
    until(
        &mut observer,
        "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)",
        pid,
    )
    .await;
    sqlx::query("SELECT pg_advisory_unlock(927162)")
        .execute(&mut blocker)
        .await
        .unwrap();
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut observer, &blob).await.unwrap())
            .unwrap(),
        original,
        "pending original bytes remain available"
    );
    let mut fresh = writer::claim(connect(&url, "sinex.test").await.unwrap())
        .await
        .unwrap();
    let mut tx = fresh.begin().await.unwrap();
    let admitted = tx.admit(&pending, &NoDerivations).await.unwrap();
    assert_eq!(admitted.admitted, 1);
    let duplicate = tx.admit(&pending, &NoDerivations).await.unwrap();
    assert_eq!(duplicate.commit_seq, admitted.commit_seq);
    tx.commit().await.unwrap();
    fresh.close().await.unwrap();
}

#[devkit::test]
async fn source_copy_cancellation_keeps_pending_frame_and_progress_for_retry(
    db: devkit::pg::TestDatabase,
) {
    use sinex_store::NoDerivations;
    let url = db.url(None);
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let original = b"synthetic pending source bytes\n";
    let blob = blobs.put(original).unwrap();
    let mut observer = connect(&url, "sinex.test").await.unwrap();
    let mut connection = writer::claim(connect(&url, "sinex.test").await.unwrap())
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TABLE public.source_copy_mutation(ord bigint); CREATE FUNCTION public.hold_source_copy() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO public.source_copy_mutation VALUES(NEW.ord); PERFORM pg_advisory_xact_lock(927164); RETURN NEW; END $$; CREATE TRIGGER hold_source_copy AFTER INSERT ON pg_temp.admission_stage FOR EACH ROW WHEN (NEW.ord=0) EXECUTE FUNCTION public.hold_source_copy()")
        .execute(&mut *connection).await.unwrap();
    let mut blocker = connect(&url, "sinex.test").await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(927164)")
        .execute(&mut blocker)
        .await
        .unwrap();
    let pid = sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    let (handle, queues) = writer::channels();
    let mut tasks = Tasks::default();
    let database = url.clone();
    let store = blobs.clone();
    tasks.spawn("writer", async move {
        writer::run(
            database,
            connection,
            queues,
            Arc::new(NoDerivations),
            Some(store),
        )
        .await
    });
    let mut pending = shutdown_batch("copy-pending");
    let sinex_model::RecordOutcome::Events { events, .. } = &mut pending.records[0] else {
        unreachable!()
    };
    // First COPY row reaches a PostgreSQL lock; the escaped second row fills the
    // socket so task cancellation exercises the streaming encoder itself.
    let large = {
        let mut payload: sinex_model::event_types::CommandImported =
            serde_json::from_value(events[0].payload.clone()).unwrap();
        payload.command = [char::from(34), char::from(92), char::from(10), '🦀']
            .into_iter()
            .collect::<String>()
            .repeat(2 << 20);
        let mut origin = events[0].origin.clone();
        if let sinex_model::Origin::Record { location, .. } = &mut origin {
            location.record_offset = 1;
        }
        sinex_model::Event::build(
            &payload,
            &events[0].source,
            origin,
            sinex_model::ReadingOrder(2),
            *blake3::hash(payload.command.as_bytes()).as_bytes(),
            events[0].class,
        )
        .unwrap()
    };
    events.push(large);
    let material = match events[0].origin {
        sinex_model::Origin::Record { location, .. } => location.material,
        _ => unreachable!(),
    };
    let sinex_model::BatchKind::Ingress(frame) = &mut pending.kind else {
        unreachable!()
    };
    frame.material = Some(sinex_model::SourceProgress {
        source: None,
        host: None,
        binding: "synthetic-copy-pending".into(),
        data_keys: vec![],
        input: sinex_model::InputRef {
            kind: "file".into(),
            locator: "synthetic".into(),
            host: "synthetic".into(),
        },
        observation: Default::default(),
        revision: sinex_model::RevisionChange::Appended,
        material: Some(sinex_model::MaterialRef {
            id: material,
            input: None,
            blob: blob.clone(),
            length: original.len() as u64,
            part_index: 0,
            previous_part: None,
            parser: "synthetic".into(),
            parser_version: 1,
            manifest: Default::default(),
        }),
        cursor: serde_json::json!({"offset":original.len()}),
        carry: serde_json::Value::Null,
        memory: None,
    });
    let offered = pending.clone();
    let waiting = tokio::spawn(async move {
        handle
            .submit_source(writer::Priority::Bulk, offered, Arc::new(|| Ok(())), None)
            .await
    });
    // The real source COPY reaches its held first row.
    until(
        &mut observer,
        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND query LIKE 'COPY pg_temp.admission_stage%' AND wait_event_type='Lock')",
        pid,
    )
    .await;
    // The streaming COPY yields to writer cancellation: finishing returns.
    let summary = tasks.finish(Duration::ZERO).await;
    assert_eq!(summary.cancelled, 1);
    assert!(
        matches!(waiting.await.unwrap(), Err(writer::WriteError::Stopped)),
        "aborted source has no final refusal or ACK"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.source_copy_mutation")
            .fetch_one(&mut observer)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raw.positions WHERE binding='synthetic-copy-pending'"
        )
        .fetch_one(&mut observer)
        .await
        .unwrap(),
        0
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM core.ingress_frames WHERE producer='synthetic-shutdown' AND frame='copy-pending'").fetch_one(&mut observer).await.unwrap(),0);
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut observer, &blob).await.unwrap())
            .unwrap(),
        original
    );
    sqlx::query("SELECT pg_advisory_unlock(927164)")
        .execute(&mut blocker)
        .await
        .unwrap();
    let mut fresh = writer::claim(connect(&url, "sinex.test").await.unwrap())
        .await
        .unwrap();
    let mut tx = fresh.begin().await.unwrap();
    let first = tx.admit(&pending, &NoDerivations).await.unwrap();
    let repeated = tx.admit(&pending, &NoDerivations).await.unwrap();
    assert_eq!(first.admitted, 2);
    assert_eq!(first.commit_seq, repeated.commit_seq);
    assert_eq!(first.admitted_ids, repeated.admitted_ids);
    tx.commit().await.unwrap();
    fresh.close().await.unwrap();
}

/// How often a test looks again for the state it waits on.
const POLL: Duration = Duration::from_millis(5);

/// Wait until `probe`, asked about backend `pid`, holds: the event the test
/// waits on. There is no deadline; a loaded machine only makes the event
/// later, and one that never comes is a hang the test runner's limit reports.
async fn until(observer: &mut sqlx::PgConnection, probe: &str, pid: i32) {
    while !sqlx::query_scalar::<_, bool>(probe)
        .bind(pid)
        .fetch_one(&mut *observer)
        .await
        .unwrap()
    {
        tokio::time::sleep(POLL).await;
    }
}

/// A task that fails while the daemon stops (here the writer) makes the stop
/// a failure, whatever began it; a cancellation does not.
#[tokio::test]
async fn shutdown_reports_a_task_that_failed_while_stopping() {
    let mut tasks = Tasks::default();
    tasks.spawn("writer", async {
        Err(Error::internal("the accepted job's commit failed"))
    });
    tasks.spawn("held", std::future::pending());
    let (summary, failure) = tasks.finish_reporting(Duration::from_secs(5)).await;
    assert_eq!(summary.failed, 1);
    assert_eq!(summary.cancelled, 1);
    let failure = failure.expect("the writer's failure is reported");
    assert!(failure.to_string().contains("commit failed"), "{failure}");
}

#[tokio::test(start_paused = true)]
async fn commits_reach_followers_at_once_after_a_pause_and_then_once_a_second() {
    let (commits, receiver) = watch::channel(0u64);
    let mut followed = gathered(receiver);
    let start = tokio::time::Instant::now();
    let source = tokio::spawn(async move {
        // Two seconds of a commit every 50 ms, a pause, then one more.
        for _ in 0..40 {
            commits.send_modify(|n| *n += 1);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_secs(8)).await;
        commits.send_modify(|n| *n += 1);
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let mut wakes = Vec::new();
    while followed.changed().await.is_ok() {
        wakes.push((start.elapsed().as_secs(), *followed.borrow_and_update()));
    }
    source.await.unwrap();
    let seconds: Vec<_> = wakes.iter().map(|(at, _)| *at).collect();
    assert_eq!(seconds, [0, 1, 2, 10], "{wakes:?}");
    // The last wake of a burst covers all of it.
    assert_eq!(wakes[2].1, 40, "{wakes:?}");
    assert_eq!(wakes[3].1, 41, "{wakes:?}");
}

#[devkit::test]
async fn only_followers_leave_their_commits_to_the_next_flush(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    // The test cluster has it off for everybody, a deployment on.
    let mut owner = connect(&url, "test").await.unwrap();
    sqlx::raw_sql(&format!(
        "ALTER DATABASE \"{}\" SET synchronous_commit = on",
        db.name
    ))
    .execute(&mut owner)
    .await
    .unwrap();
    for (mut conn, expected) in [
        (connect(&url, "sinex.writer").await.unwrap(), "on"),
        (
            connect_follower(&url, "sinex.publisher").await.unwrap(),
            "off",
        ),
    ] {
        let setting: String = sqlx::query_scalar("SHOW synchronous_commit")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(setting, expected);
    }
}
