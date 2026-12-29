use super::*;
use crate::lifecycle::{self, Answer};
use crate::writer::WriteError;
use sinex_model::Class;
use sinex_model::lifecycle::{Act, Scope as LifecycleScope};
use sinex_source_core::{DrainOutput, RecordError, SourceSpec};
use sinex_store::{lifecycle as store_lifecycle, query};
use std::sync::Mutex;
use tokio::sync::oneshot;

/// Pause after more batches than the former read-ahead channel could hold.
/// The old streaming writer had to own its transaction to reach this point.
struct PausedParser {
    source: Box<dyn Source>,
    reached: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    _alive: oneshot::Sender<()>,
}

impl Source for PausedParser {
    fn spec(&self) -> &SourceSpec {
        self.source.spec()
    }

    fn drainer<'a>(
        &'a self,
        input: DrainInput<'a>,
    ) -> std::result::Result<
        Box<dyn Iterator<Item = std::result::Result<DrainOutput, RecordError>> + Send + 'a>,
        RecordError,
    > {
        let chunks = self.source.drainer(input)?;
        Ok(Box::new(chunks.enumerate().map(move |(index, chunk)| {
            if index == 5
                && let Some(reached) = self.reached.lock().unwrap().take()
            {
                reached.send(()).unwrap();
                self.release
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .blocking_recv()
                    .unwrap();
            }
            chunk
        })))
    }
}

async fn context(db: &devkit::pg::TestDatabase) -> (tempfile::TempDir, ReaderContext) {
    let directory = tempfile::tempdir().unwrap();
    let mut context = ReaderContext::open(
        &db.url(None),
        &directory.path().join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let text: String = (1..=10)
        .map(|i| format!(": {i}:0;original-{i}\n"))
        .collect();
    let path = history(directory.path(), &text);
    ingest(&mut context, &path, &mut AppendState::default()).await;
    (directory, context)
}

pub(super) async fn reader(context: &mut ReaderContext) -> (SequenceReader, Value) {
    let scope = Scope {
        batch_events: Some(1),
        ..whole_binding()
    };
    let materials = replay::select(
        &mut context.read_conn,
        &[],
        scope.binding.as_deref(),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let inputs = replay::inputs_of(&mut context.read_conn, &materials)
        .await
        .unwrap();
    let sequence = replay::materials_of(&mut context.read_conn, &inputs, &materials)
        .await
        .unwrap();
    let parsers = sources_of(&mut context.read_conn, &sequence).await.unwrap();
    let bytes = crate::material_access::sealing::replay_bytes(
        &mut context.read_conn,
        &context.blobs,
        sequence
            .iter()
            .filter(|material| material.manifest.role != sinex_model::MaterialRole::OriginalArchive)
            .map(|material| (material.id, material.blob.clone()))
            .collect(),
        None,
    )
    .await
    .unwrap();
    let mut saved_scope = scope.to_json();
    saved_scope["identity"] = build_identity().unwrap();
    saved_scope["selected_materials"] = json!(materials);
    saved_scope["sealed"] = json!(false);
    (
        SequenceReader {
            blobs: context.blobs.clone(),
            sequence,
            parsers,
            in_scope: materials.into_iter().collect(),
            scope,
            operation: OperationId::new(),
            bytes,
            unlock: None,
            cut_through: None,
        },
        saved_scope,
    )
}

fn pause(
    reader: &mut SequenceReader,
) -> (
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
    oneshot::Receiver<()>,
) {
    let (reached, wait) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let (alive, dropped) = oneshot::channel();
    let parser = reader.parsers.remove(0);
    reader.parsers.insert(
        0,
        LocalReplaySource {
            host: parser.host,
            source: Box::new(PausedParser {
                source: parser.source,
                reached: Mutex::new(Some(reached)),
                release: Mutex::new(Some(resume)),
                _alive: alive,
            }),
        },
    );
    (wait, release, dropped)
}

/// One command of another binding, admitted as live capture.
async fn admit_live(context: &mut ReaderContext, directory: &Path, command: &str) {
    let path = history(&directory.join("live"), &format!(": 20:0;{command}\n"));
    let acquired = zsh::driver(path, "h".into())
        .poll(&Value::Null, &mut AppendState::default())
        .unwrap();
    let sink = Sink(context.blobs.clone());
    for batch in drivers::batches(
        &zsh::source("h".into()),
        "live@h",
        RunId::new(),
        acquired,
        Value::Null,
        &sink,
        Limits::default(),
    )
    .unwrap()
    {
        context.writer.submit(Priority::Live, batch).await.unwrap();
    }
}

#[devkit::test]
async fn live_admission_between_replay_ranges_survives_restart(db: devkit::pg::TestDatabase) {
    let (directory, mut context) = context(&db).await;
    let original = live_ids(&mut context.read_conn).await;
    let (reader, scope) = reader(&mut context).await;
    let operation = reader.operation;
    let root = reader.sequence[0].id;
    let (mut plan, _) = reader.prepare(&mut context.read_conn).await.unwrap();
    let batches = plan.next(1).unwrap().unwrap();
    let next = batches.range().end.unwrap();
    assert_eq!(next.material.0, root);
    assert_eq!(next.record_offset, b": 1:0;original-1\n".len() as u64);
    let (results, diff) = context
        .writer
        .replay(ReplaySequence {
            operation,
            root,
            scope,
            actor: "t".into(),
            batches,
            mode: crate::writer::ReplayMode::Apply,
            check: std::sync::Arc::new(|| Ok(())),
        })
        .await
        .unwrap();
    drop(plan);
    assert_eq!(diff.unchanged, 1);
    let first = results
        .iter()
        .find_map(|o| o.admitted_ids.first())
        .unwrap()
        .0;
    assert_eq!(
        replay::next_record(&mut context.read_conn, operation, root)
            .await
            .unwrap(),
        Some(next)
    );
    assert!(
        replay::sequences_done(&mut context.read_conn, operation)
            .await
            .unwrap()
            .is_empty()
    );
    let prefix = live_ids(&mut context.read_conn).await;
    assert_eq!(prefix.len(), 10);
    assert_eq!(prefix.iter().filter(|id| original.contains(id)).count(), 9);
    assert!(prefix.contains(&first));
    admit_live(&mut context, directory.path(), "between-ranges").await;
    context.close().await.unwrap();

    let mut context = ReaderContext::open(
        &db.url(None),
        &directory.path().join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let request = || Options {
        resume: Some(operation),
        ..options(whole_binding(), false)
    };
    let mut second = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let (a, b) = tokio::try_join!(
        run(
            &mut context.read_conn,
            &context.blobs,
            &context.writer,
            request()
        ),
        run(&mut second, &context.blobs, &context.writer, request()),
    )
    .unwrap();
    assert_eq!(a.events_read + b.events_read, 9);
    assert_eq!(a.archived + b.archived, 9);
    assert_eq!(a.admitted + b.admitted, 9);
    assert_eq!(a.diff.unchanged + b.diff.unchanged, 9);
    assert_eq!(
        replay::next_record(&mut context.read_conn, operation, root)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        replay::sequences_done(&mut context.read_conn, operation)
            .await
            .unwrap(),
        [root]
    );
    let after = live_ids(&mut context.read_conn).await;
    assert_eq!(after.len(), 11);
    assert!(after.contains(&first));
    assert!(original.iter().all(|id| !after.contains(id)));
    assert!(
        live_commands(&mut context.read_conn)
            .await
            .contains(&"between-ranges".to_owned())
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn live_admission_commits_while_replay_parser_is_paused_then_replay_resumes_after_restart(
    db: devkit::pg::TestDatabase,
) {
    let (directory, mut context) = context(&db).await;
    let original = live_ids(&mut context.read_conn).await;
    let (mut reader, scope) = reader(&mut context).await;
    let operation = reader.operation;
    let (reached, release, _) = pause(&mut reader);
    let writer = context.writer.clone();
    let mut reading = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let replaying = tokio::spawn(async move {
        reader
            .replace(&mut reading, &writer, "test".into(), scope, false)
            .await
    });
    reached.await.unwrap();
    admit_live(&mut context, directory.path(), "live-during-replay").await;
    let during = live_ids(&mut context.read_conn).await;
    assert!(original.iter().all(|id| during.contains(id)));
    assert_eq!(during.len(), original.len() + 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM audit.archived WHERE operation_id=$1")
            .bind(operation.0)
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap(),
        0,
        "preparation cannot expose a partial replacement"
    );
    release.send(()).unwrap();
    let read = replaying.await.unwrap().unwrap();
    assert_eq!(read.events_read, 10);
    let after = live_ids(&mut context.read_conn).await;
    assert_eq!(after.len(), 11);
    assert!(original.iter().all(|id| !after.contains(id)));
    assert!(
        live_commands(&mut context.read_conn)
            .await
            .contains(&"live-during-replay".to_owned())
    );
    context.close().await.unwrap();
    let mut context = ReaderContext::open(
        &db.url(None),
        &directory.path().join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let mut request = options(whole_binding(), false);
    request.resume = Some(operation);
    let resumed = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        request,
    )
    .await
    .unwrap();
    assert_eq!((resumed.sequences, resumed.sequences_skipped), (0, 1));
    assert_eq!(live_ids(&mut context.read_conn).await, after);
    context.close().await.unwrap();
}

#[devkit::test]
async fn cancelled_replay_preparation_keeps_all_old_readings_and_can_retry(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let original = live_ids(&mut context.read_conn).await;
    let (mut reader, scope) = reader(&mut context).await;
    let (reached, release, dropped) = pause(&mut reader);
    let writer = context.writer.clone();
    let mut reading = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let replaying = tokio::spawn(async move {
        reader
            .replace(&mut reading, &writer, "test".into(), scope, false)
            .await
    });
    reached.await.unwrap();
    replaying.abort();
    assert!(replaying.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    assert!(
        dropped.await.is_err(),
        "the parser holds its sender until drop"
    );
    assert_eq!(live_ids(&mut context.read_conn).await, original);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.replayed_sequences")
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap(),
        0
    );
    let replayed = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert_eq!(replayed.events_read, 10);
    let after = live_ids(&mut context.read_conn).await;
    assert!(original.iter().all(|id| !after.contains(id)));
    context.close().await.unwrap();
}

#[devkit::test]
async fn archiving_a_material_during_preparation_refuses_the_late_replacement(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let (mut reader, scope) = reader(&mut context).await;
    let materials: Vec<MaterialId> = reader.in_scope.iter().copied().map(MaterialId).collect();
    let operation = reader.operation;
    let (reached, release, _) = pause(&mut reader);
    let writer = context.writer.clone();
    let mut reading = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let replaying = tokio::spawn(async move {
        reader
            .replace(&mut reading, &writer, "test".into(), scope, false)
            .await
    });
    reached.await.unwrap();
    let archived = crate::lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        sinex_model::lifecycle::Act::Archive,
        "agent:test",
        sinex_model::lifecycle::Scope::Materials {
            materials: materials.clone(),
        },
        false,
    )
    .await
    .unwrap();
    assert!(matches!(archived, crate::lifecycle::Answer::Done(_)));
    let after_archive = live_ids(&mut context.read_conn).await;
    assert!(after_archive.is_empty());
    release.send(()).unwrap();
    let error = replaying.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("restore it before replaying it"));
    assert_eq!(live_ids(&mut context.read_conn).await, after_archive);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.events WHERE run_id=$1")
            .bind(operation.0)
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap(),
        0,
        "preparation cannot resurrect readings of an archived material"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM raw.material_state WHERE id=$1")
        .bind(materials[0].0)
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap();
    assert_eq!(status, "archived");
    context.close().await.unwrap();
}

async fn material_scope(context: &mut ReaderContext) -> (Uuid, LifecycleScope) {
    let material = sqlx::query_scalar("SELECT id FROM raw.materials")
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap();
    (
        material,
        LifecycleScope::Materials {
            materials: vec![MaterialId(material)],
        },
    )
}

async fn material_and_bytes(context: &mut ReaderContext, material: Uuid) -> (String, bool) {
    sqlx::query_as(
        "SELECT status, core.blob_descriptors(blob) IS NOT NULL
         FROM raw.material_state WHERE id=$1",
    )
    .bind(material)
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap()
}

async fn current_readings(context: &mut ReaderContext) -> Vec<Uuid> {
    query::run(
        &mut context.read_conn,
        r#"events where event_type = "command.imported" | fields id | sort by id"#,
        None,
        &sinex_query::Context::utc(jiff::Timestamp::UNIX_EPOCH),
        &query::Page::default(),
    )
    .await
    .unwrap()
    .rows
    .into_iter()
    .map(|row| row["id"].as_str().unwrap().parse().unwrap())
    .collect()
}

#[devkit::test]
async fn accepted_material_archive_refuses_a_replay_that_won_the_writer(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let (material, scope) = material_scope(&mut context).await;
    let originals = current_readings(&mut context).await;
    let operation = store_lifecycle::begin(&mut context.read_conn, Act::Archive, "test", scope)
        .await
        .unwrap();
    let replay = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert_eq!(replay.admitted, 10);
    let replacements = current_readings(&mut context).await;
    assert_eq!(replacements.len(), 10);
    assert!(originals.iter().all(|id| !replacements.contains(id)));
    let after_replay = query::current_seq(&mut context.read_conn).await.unwrap();
    assert!(after_replay > operation.start_seq);

    let Answer::Done(preview) = lifecycle::preview(&mut context.read_conn, &operation)
        .await
        .unwrap()
    else {
        panic!("expected a comparison");
    };
    assert_eq!(preview["would_refuse"], true);
    assert_eq!(preview["cascade"]["materials"], 0);
    let answer = lifecycle::retry(
        &mut context.read_conn,
        &context.writer,
        &operation,
        "guarded",
    )
    .await
    .unwrap();
    assert!(
        matches!(answer, Answer::Refused(ref reason) if reason.contains("still live")),
        "{answer:?}"
    );
    assert!(
        store_lifecycle::recorded(&mut context.read_conn, operation.id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        query::current_seq(&mut context.read_conn).await.unwrap(),
        after_replay
    );
    assert_eq!(current_readings(&mut context).await, replacements);
    assert_eq!(
        material_and_bytes(&mut context, material).await,
        ("live".into(), true)
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn replay_during_material_archive_preserves_its_committed_prefix_and_grants(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let (material, scope) = material_scope(&mut context).await;
    let operation = store_lifecycle::begin(&mut context.read_conn, Act::Archive, "test", scope)
        .await
        .unwrap();
    let first = context
        .writer
        .lifecycle_step(&operation, store_lifecycle::Roots::Query(1))
        .await
        .unwrap();
    let store_lifecycle::Step::Moved {
        progress,
        done: false,
        ..
    } = first.step
    else {
        panic!("expected a committed first batch");
    };
    let archived = progress.after.unwrap();
    let mut expected_live = current_readings(&mut context).await;
    assert_eq!(expected_live.len(), 9);
    assert!(!expected_live.contains(&archived));

    // Replay just the archived record, under the parser's new disclosure class.
    let second: i64 = sqlx::query_scalar(
        "SELECT extract(epoch FROM ts_orig)::bigint FROM core.events WHERE id=$1",
    )
    .bind(archived)
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    let (mut reader, mut saved_scope) = reader(&mut context).await;
    reader.scope.from = Some(Timestamp::from_unix_secs(second).unwrap());
    reader.scope.until = Some(Timestamp::from_unix_secs(second + 1).unwrap());
    saved_scope["from"] = json!(reader.scope.from);
    saved_scope["until"] = json!(reader.scope.until);
    let mut source = zsh::source("h".into());
    source.spec.class = Class::Guarded;
    reader.parsers[0].source = Box::new(source);
    let replay_operation = reader.operation;
    let read = reader
        .replace(
            &mut context.read_conn,
            &context.writer,
            "test".into(),
            saved_scope,
            false,
        )
        .await
        .unwrap();
    assert_eq!(read.admitted, 1);
    let replacement: Uuid =
        sqlx::query_scalar("SELECT id FROM core.events WHERE run_id=$1 AND class='guarded'")
            .bind(replay_operation.0)
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
    expected_live.push(replacement);
    expected_live.sort_unstable();
    let after_replay = query::current_seq(&mut context.read_conn).await.unwrap();
    let Err(denied) = context
        .writer
        .lifecycle_batch(&operation, store_lifecycle::Roots::Query(20), Some(""))
        .await
    else {
        panic!("the late reading's grant must be checked before disclosure");
    };
    assert!(
        matches!(denied, WriteError::Unauthorized(ref reason) if !reason.contains(&replacement.to_string()))
    );

    let stopped = context
        .writer
        .lifecycle_batch(
            &operation,
            store_lifecycle::Roots::Query(20),
            Some("guarded"),
        )
        .await
        .unwrap();
    let store_lifecycle::Step::Refused {
        progress: saved,
        refusals,
    } = stopped.step
    else {
        panic!("expected the writer to refuse the material transition");
    };
    assert_eq!(saved, progress);
    assert_eq!(refusals.len(), 1);
    assert_eq!(refusals[0].member, material);
    assert_eq!(refusals[0].related_event, Some(replacement));
    assert_eq!(
        query::current_seq(&mut context.read_conn).await.unwrap(),
        after_replay
    );
    assert_eq!(current_readings(&mut context).await, expected_live);
    assert_eq!(
        material_and_bytes(&mut context, material).await,
        ("live".into(), true)
    );

    let error = lifecycle::retry(&mut context.read_conn, &context.writer, &operation, "")
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Store(sinex_store::Error::LifecycleGrant)
    ));
    query::set_grants(&mut context.read_conn, "guarded")
        .await
        .unwrap();
    for _ in 0..2 {
        let answer = lifecycle::retry(
            &mut context.read_conn,
            &context.writer,
            &operation,
            "guarded",
        )
        .await
        .unwrap();
        let Answer::StoppedEarly(_, receipt) = answer else {
            panic!("expected the committed prefix");
        };
        assert_eq!(receipt["operation"], json!(operation.id));
        assert_eq!(receipt["batches"], 1);
        assert_eq!(receipt["cascade"]["archived"]["command.imported"], 1);
        assert_eq!(receipt["cascade"]["materials"], 0);
        assert_eq!(receipt["refusals"][0]["related_event"], json!(replacement));
    }
    assert_eq!(current_readings(&mut context).await, expected_live);
    assert_eq!(
        query::current_seq(&mut context.read_conn).await.unwrap(),
        after_replay
    );
    context.close().await.unwrap();
}

/// Readings that are live although their material is not.
async fn live_readings_of_archived_materials(context: &mut ReaderContext) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM raw.material_state m JOIN core.events e ON e.material_id = m.id
         WHERE m.status <> 'live'
           AND (EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = e.id)
             OR EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = e.id))",
    )
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap()
}

/// Readings `operation` archived, as the audit log holds them.
async fn archived_by(context: &mut ReaderContext, operation: OperationId) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM audit.archived WHERE operation_id = $1")
        .bind(operation.0)
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap()
}

/// A replay of the whole material and live input of another binding both
/// commit between two batches of the material's archive. The archive stops
/// with what it moved; accepted again it moves everything, and its restore
/// lets the material be replayed.
#[devkit::test]
async fn a_material_archive_overtaken_by_a_replay_can_be_accepted_again_and_restored(
    db: devkit::pg::TestDatabase,
) {
    let (directory, mut context) = context(&db).await;
    let (material, scope) = material_scope(&mut context).await;
    let operation =
        store_lifecycle::begin(&mut context.read_conn, Act::Archive, "test", scope.clone())
            .await
            .unwrap();
    let paused = context
        .writer
        .lifecycle_batch(&operation, store_lifecycle::Roots::Query(4), None)
        .await
        .unwrap();
    assert!(
        matches!(
            paused.step,
            store_lifecycle::Step::Moved { done: false, .. }
        ),
        "{:?}",
        paused.step
    );
    admit_live(&mut context, directory.path(), "live-while-archiving").await;
    let whole = || Scope {
        materials: vec![material],
        ..Scope::default()
    };
    let replayed = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(whole(), false),
    )
    .await
    .unwrap();
    assert_eq!((replayed.admitted, replayed.archived), (10, 6));
    assert_eq!(archived_by(&mut context, replayed.operation).await, 6);

    let stopped = lifecycle::resume(&mut context.read_conn, &context.writer, operation.id, None)
        .await
        .unwrap();
    let Answer::StoppedEarly(_, receipt) = stopped else {
        panic!("the replacements are outside the accepted archive: {stopped:?}");
    };
    assert_eq!(
        receipt["cascade"]["archived"],
        json!({"command.imported": 4})
    );
    assert_eq!(receipt["cascade"]["materials"], 0);
    assert_eq!(archived_by(&mut context, operation.id).await, 4);
    assert_eq!(live_ids(&mut context.read_conn).await.len(), 11);
    assert_eq!(live_readings_of_archived_materials(&mut context).await, 0);

    let again = lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        Act::Archive,
        "test",
        scope,
        false,
    )
    .await
    .unwrap();
    let Answer::Done(receipt) = again else {
        panic!("{again:?}");
    };
    assert_eq!(
        live_commands(&mut context.read_conn).await,
        ["live-while-archiving"]
    );
    assert_eq!(
        material_and_bytes(&mut context, material).await.0,
        "archived"
    );
    assert_eq!(live_readings_of_archived_materials(&mut context).await, 0);
    let refused = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(whole(), false),
    )
    .await
    .unwrap_err();
    assert!(
        refused.to_string().contains("restore it before replaying"),
        "{refused}"
    );

    let restored = lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        Act::Restore,
        "test",
        LifecycleScope::Operation {
            operation: serde_json::from_value(receipt["operation"].clone()).unwrap(),
        },
        false,
    )
    .await
    .unwrap();
    assert!(matches!(restored, Answer::Done(_)), "{restored:?}");
    let replayed = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(whole(), false),
    )
    .await
    .unwrap();
    assert_eq!((replayed.admitted, replayed.archived), (10, 10));
    assert_eq!(live_ids(&mut context.read_conn).await.len(), 11);
    assert_eq!(live_readings_of_archived_materials(&mut context).await, 0);
    context.close().await.unwrap();
}

#[devkit::test]
async fn accepted_material_tombstone_keeps_bytes_when_later_readings_survive(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let (material, scope) = material_scope(&mut context).await;
    let archive = lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        Act::Archive,
        "operator",
        scope.clone(),
        false,
    )
    .await
    .unwrap();
    assert!(matches!(archive, Answer::Done(_)), "{archive:?}");
    let tombstone = store_lifecycle::begin(
        &mut context.read_conn,
        Act::Tombstone,
        "operator",
        scope.clone(),
    )
    .await
    .unwrap();

    let restored = lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        Act::Restore,
        "operator",
        scope.clone(),
        false,
    )
    .await
    .unwrap();
    assert!(matches!(restored, Answer::Done(_)), "{restored:?}");
    let replayed = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert_eq!(replayed.admitted, 10);
    let new_readings = current_readings(&mut context).await;
    let archive = lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        Act::Archive,
        "operator",
        scope,
        false,
    )
    .await
    .unwrap();
    assert!(matches!(archive, Answer::Done(_)), "{archive:?}");
    let cut = query::current_seq(&mut context.read_conn).await.unwrap();

    let answer = lifecycle::retry(
        &mut context.read_conn,
        &context.writer,
        &tombstone,
        "guarded",
    )
    .await
    .unwrap();
    assert!(
        matches!(answer, Answer::Refused(ref reason) if reason.contains("would survive")),
        "{answer:?}"
    );
    assert_eq!(
        query::current_seq(&mut context.read_conn).await.unwrap(),
        cut
    );
    assert_eq!(
        material_and_bytes(&mut context, material).await,
        ("archived".into(), true)
    );
    let archived_readings: i64 =
        sqlx::query_scalar("SELECT count(*) FROM audit.archived WHERE event_id=ANY($1)")
            .bind(new_readings)
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
    assert_eq!(archived_readings, 10);
    let removed: i64 = sqlx::query_scalar("SELECT count(*) FROM core.event_tombstones")
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap();
    assert_eq!(removed, 0);
    context.close().await.unwrap();
}

#[devkit::test]
async fn sealed_replay_preparation_preserves_ciphertext_and_requires_its_unlock(
    db: devkit::pg::TestDatabase,
) {
    let (directory, mut context) = context(&db).await;
    let path = history(
        &directory.path().join("sealed"),
        ": 30:0;synthetic-sealed-one\n: 31:0;synthetic-sealed-two\n",
    );
    let identity = sinex_sealing::Identity::generate();
    let recipient = identity.to_public();
    let unlock = crate::material_access::sealing::Unlock::new(
        identity,
        std::time::Duration::from_secs(3600),
    )
    .unwrap();
    let sink = crate::material_access::sealing::SealingSink::new(context.blobs.clone(), recipient);
    let source = zsh::source("h".into());
    let acquired = zsh::driver(path, "h".into())
        .poll(&Value::Null, &mut AppendState::default())
        .unwrap();
    let prepared = drivers::prepare(
        &source,
        "sealed@h",
        RunId::new(),
        acquired,
        Value::Null,
        &sink,
        Limits {
            max_events: 1,
            ..Limits::default()
        },
    )
    .unwrap();
    for batch in prepared.batches().unwrap() {
        let mut batch = [batch.unwrap()];
        sink.seal(&mut batch).unwrap();
        context
            .writer
            .submit(Priority::Bulk, batch.into_iter().next().unwrap())
            .await
            .unwrap();
    }
    let materials = replay::select(
        &mut context.read_conn,
        &[],
        Some("sealed@h"),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let scope = Scope {
        materials: materials.clone(),
        batch_events: Some(1),
        ..Scope::default()
    };
    let before = live_ids(&mut context.read_conn).await;
    let locked = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(scope.clone(), false),
    )
    .await
    .unwrap_err();
    assert!(
        locked
            .to_string()
            .contains("sealed replay needs an operator unlock")
    );
    assert_eq!(live_ids(&mut context.read_conn).await, before);
    let key = unlock
        .data_key(&mut context.read_conn, MaterialId(materials[0]))
        .await
        .unwrap();
    let mut request = options(scope.clone(), false);
    request.unlock = Some(unlock.clone());
    let replayed = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        request,
    )
    .await
    .unwrap();
    assert_eq!(replayed.events_read, 2);
    let payloads: Vec<Value> =
        sqlx::query_scalar("SELECT payload FROM core.events WHERE run_id=$1 ORDER BY ts_orig,id")
            .bind(replayed.operation.0)
            .fetch_all(&mut context.read_conn)
            .await
            .unwrap();
    assert_eq!(payloads.len(), 2);
    let commands: Vec<_> = payloads
        .iter()
        .map(|payload| {
            assert!(sinex_sealing::is_sealed(payload));
            assert!(!payload.to_string().contains("synthetic-sealed"));
            sinex_sealing::unseal_payload(payload, &key.key).unwrap()["command"].clone()
        })
        .collect();
    assert_eq!(
        commands,
        vec![json!("synthetic-sealed-one"), json!("synthetic-sealed-two")]
    );
    let after = live_ids(&mut context.read_conn).await;
    unlock.revoke();
    let mut request = options(scope, false);
    request.unlock = Some(unlock);
    assert!(
        run(
            &mut context.read_conn,
            &context.blobs,
            &context.writer,
            request,
        )
        .await
        .is_err()
    );
    assert_eq!(live_ids(&mut context.read_conn).await, after);
    context.close().await.unwrap();
}
