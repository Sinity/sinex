mod admission;

use super::*;
use crate::lifecycle::{self, Answer};
use crate::writer::WriteError;
use sinex_model::Class;
use sinex_model::lifecycle::{Act, Scope as LifecycleScope};
use sinex_source_core::drivers::sqlite_rows::{Changes, RowState, SqliteRows, Table};
use sinex_source_core::{DrainOutput, RecordError, SourceSpec};
use sinex_sources::sources::atuin;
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

async fn open_context(db: &devkit::pg::TestDatabase, directory: &Path) -> ReaderContext {
    ReaderContext::open(
        &db.url(None),
        &directory.join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap()
}

async fn context(db: &devkit::pg::TestDatabase) -> (tempfile::TempDir, ReaderContext) {
    let directory = tempfile::tempdir().unwrap();
    let mut context = open_context(db, directory.path()).await;
    let text: String = (1..=10)
        .map(|i| format!(": {i}:0;original-{i}\n"))
        .collect();
    let path = history(directory.path(), &text);
    ingest(&mut context, &path, &mut AppendState::default()).await;
    (directory, context)
}

pub(super) async fn reader(context: &mut ReaderContext) -> (SequenceReader, Value) {
    reader_for(context, whole_binding()).await
}

async fn reader_for(context: &mut ReaderContext, mut scope: Scope) -> (SequenceReader, Value) {
    scope.batch_events.get_or_insert(1);
    let materials = replay::select(
        &mut context.read_conn,
        &scope.materials,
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
    let selected = materials.iter().copied().collect();
    let sequences = accepted_sequences(&sequence, &selected).unwrap();
    let bindings = ReplayBindings::load(&mut context.read_conn, &sequences)
        .await
        .unwrap();
    let parsers = bindings
        .sources(&sequence.iter().collect::<Vec<_>>())
        .unwrap();
    let bytes = crate::material_access::sealing::replay_bytes(
        &mut context.read_conn,
        &context.blobs,
        sequence
            .iter()
            .filter(|material| material.overview.role != sinex_model::MaterialRole::OriginalArchive)
            .map(|material| (material.id, material.blob.clone()))
            .collect(),
        None,
    )
    .await
    .unwrap();
    let mut saved_scope = json!(scope);
    saved_scope["identity"] = build_identity().unwrap();
    saved_scope["selected_materials"] = json!(materials);
    saved_scope["sealed"] = json!(false);
    pin_context(
        &mut saved_scope,
        &sequence,
        &selected,
        &sequences,
        &bindings,
    )
    .unwrap();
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
    let acquired = zsh::SPEC
        .framer
        .append_driver(path, "h".into())
        .poll(
            sinex_model::Timestamp::now,
            &Value::Null,
            &mut AppendState::default(),
        )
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
async fn a_later_receipt_can_refuse_the_whole_replay_before_any_sequence_commits(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 10:0;first\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    admit_live(&mut f.ctx, &f.dir, "second").await;
    let ctx = &mut f.ctx;
    let old = live_ids(&mut ctx.read_conn).await;
    let before = live_commands(&mut ctx.read_conn).await;
    assert_eq!(before, ["first", "second"]);
    // The earlier sequence may emit this kind. Only the later sequence
    // needs an exception, even though both use the same parser.
    let ids = replay::select(&mut ctx.read_conn, &[], None, None, None, None)
        .await
        .unwrap();
    let parts = replay::materials_of(&mut ctx.read_conn, &[], &ids)
        .await
        .unwrap();
    assert_eq!(parts.len(), 2);
    for (part, prefix) in parts.iter().zip(["command.*", "editor"]) {
        sqlx::query(
            "INSERT INTO core.ingress_frames
            (producer,frame,material_id,outcome,source_name,write_kind_prefixes)
            VALUES ('fixture',$1,$2,'{}',$3,ARRAY[$4::text])",
        )
        .bind(part.id.to_string())
        .bind(part.id)
        .bind(zsh::SPEC.name)
        .bind(prefix)
        .execute(&mut ctx.read_conn)
        .await
        .unwrap();
    }
    let error = run(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        options(Scope::default(), false),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("command.imported (1)"), "{error}");
    assert!(!error.contains("--kind command.imported"), "{error}");
    assert_eq!(live_ids(&mut ctx.read_conn).await, old);

    let mut request = options(
        Scope {
            allow_kind: vec!["command.imported".into()],
            ..Scope::default()
        },
        false,
    );
    request.actor = "operator".into();
    let report = run(&mut ctx.read_conn, &ctx.blobs, &ctx.writer, request)
        .await
        .unwrap();
    assert_eq!(
        (report.sequences, report.admitted, report.diff.unchanged),
        (2, 2, 2)
    );
    assert_eq!(live_commands(&mut ctx.read_conn).await, before);
    assert!(
        live_ids(&mut ctx.read_conn)
            .await
            .iter()
            .all(|id| !old.contains(id))
    );
}

#[devkit::test]
async fn a_masked_key_moving_earlier_is_replaced_with_its_old_location(
    db: devkit::pg::TestDatabase,
) {
    use sinex_store::privacy::{self, Action, NewRule};
    let mut f = fixture(db).await;
    privacy::add_rule(
        &mut f.ctx.read_conn,
        &NewRule {
            name: "hide command".into(),
            source: zsh::SPEC.name.into(),
            event_type: None,
            field: Some("/command".into()),
            matcher: "all".into(),
            matcher_arg: None,
            class: Class::Guarded,
            action: Action::Mask,
            author: "operator".into(),
        },
    )
    .await
    .unwrap();
    let path = history(&f.dir, ": 1:0;first\n: 2:0;second\n");
    let acquired = zsh::SPEC
        .framer
        .append_driver(path, "h".into())
        .poll(
            sinex_model::Timestamp::now,
            &Value::Null,
            &mut AppendState::default(),
        )
        .unwrap();
    let mut batches = drivers::batches(
        &zsh::source("h".into()),
        "zsh@h",
        RunId::new(),
        acquired,
        Value::Null,
        &Sink(f.ctx.blobs.clone()),
        Limits::default(),
    )
    .unwrap();
    // The old parser emitted the first command only at the second record.
    // The new parser offers the same key and record hash at byte zero.
    let [
        RecordOutcome::Events { events: first, .. },
        RecordOutcome::Events { events: second, .. },
    ] = batches[0].records.as_mut_slice()
    else {
        panic!("expected two commands")
    };
    let mut moved = first.pop().unwrap();
    moved.origin = second[0].origin.clone();
    moved.reading_order = second[0].reading_order;
    let key = moved.equivalence_key.clone().unwrap();
    second[0] = moved;
    for batch in batches {
        f.ctx.writer.submit(Priority::Bulk, batch).await.unwrap();
    }
    let old: (String, i64) = sqlx::query_as("SELECT e.equivalence_key, e.record_offset FROM core.events e JOIN core.live_equivalence l ON l.event_id=e.id")
        .fetch_one(&mut f.ctx.read_conn).await.unwrap();
    assert_ne!(old.0, key.0);
    assert!(old.1 > 0);
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(
            Scope {
                batch_events: Some(1),
                ..whole_binding()
            },
            false,
        ),
    )
    .await
    .unwrap();
    assert_eq!((report.archived, report.admitted), (1, 2));
    let offset: i64 = sqlx::query_scalar("SELECT e.record_offset FROM core.events e JOIN core.live_equivalence l ON l.event_id=e.id WHERE e.equivalence_key=$1")
        .bind(old.0).fetch_one(&mut f.ctx.read_conn).await.unwrap();
    assert_eq!(offset, 0);
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        [privacy::MASK, privacy::MASK]
    );
}

/// Commit one range and drop the prepared file, as on interruption.
async fn start_replay(
    context: &mut ReaderContext,
    scope: Scope,
) -> (OperationId, Uuid, RecordLocation, Uuid) {
    let (reader, scope) = reader_for(context, scope).await;
    let operation = reader.operation;
    let root = reader.sequence[0].id;
    let mut plan = reader
        .prepare(&mut context.read_conn, None)
        .await
        .unwrap()
        .plan;
    let batches = plan.next(1).unwrap().unwrap();
    let next = batches.range().end.unwrap();
    context
        .writer
        .record_replay(operation, "t".into(), scope, vec![], None)
        .await
        .unwrap();
    let (results, diff) = context
        .writer
        .replay(ReplaySequence {
            operation,
            root,
            actor: "t".into(),
            batches,
            mode: crate::writer::ReplayMode::Apply,
            check: std::sync::Arc::new(|| Ok(())),
        })
        .await
        .unwrap();
    assert_eq!(diff.unchanged, 1);
    let first = results
        .iter()
        .find_map(|o| o.admitted_ids.first())
        .unwrap()
        .0;
    (operation, root, next, first)
}

async fn resume_replay(context: &mut ReaderContext, operation: OperationId) -> Result<Report> {
    run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        Options {
            resume: Some(operation),
            ..options(Scope::default(), false)
        },
    )
    .await
}

#[devkit::test]
async fn a_different_actor_cannot_advance_an_accepted_replay(db: devkit::pg::TestDatabase) {
    let (_directory, mut context) = context(&db).await;
    let (operation, root, next, _) = start_replay(&mut context, whole_binding()).await;
    let before = live_ids(&mut context.read_conn).await;
    let mut request = options(whole_binding(), false);
    request.resume = Some(operation);
    request.actor = "different".into();
    let error = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        request,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("actor"), "{error}");
    assert_eq!(live_ids(&mut context.read_conn).await, before);
    assert_eq!(
        replay::next_record(&mut context.read_conn, operation, root)
            .await
            .unwrap(),
        Some(next)
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn unfinished_replay_without_accepted_context_leaves_the_prefix_alone(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let (operation, root, next, _) = start_replay(&mut context, whole_binding()).await;
    let before = live_ids(&mut context.read_conn).await;
    sqlx::query("UPDATE core.operations SET scope = scope - 'context_materials' - 'context_identity' WHERE id=$1")
        .bind(operation.0).execute(&mut context.read_conn).await.unwrap();
    let error = resume_replay(&mut context, operation).await.unwrap_err();
    assert!(error.to_string().contains("replay context"), "{error}");
    assert_eq!(live_ids(&mut context.read_conn).await, before);
    assert_eq!(
        replay::next_record(&mut context.read_conn, operation, root)
            .await
            .unwrap(),
        Some(next)
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn restored_reading_between_ranges_is_replaced_once(db: devkit::pg::TestDatabase) {
    let (_directory, mut context) = context(&db).await;
    let id: Uuid =
        sqlx::query_scalar("SELECT id FROM core.events ORDER BY record_offset DESC LIMIT 1")
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
    archive(&mut context, sinex_model::EventId(id)).await;
    let (operation, _, _, first) = start_replay(&mut context, whole_binding()).await;
    let restored = lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        Act::Restore,
        "agent:test",
        LifecycleScope::Events {
            events: vec![sinex_model::EventId(id)],
            query: None,
        },
        false,
    )
    .await
    .unwrap();
    assert!(matches!(restored, Answer::Done(_)), "{restored:?}");
    assert!(live_ids(&mut context.read_conn).await.contains(&id));
    let report = resume_replay(&mut context, operation).await.unwrap();
    assert_eq!((report.archived, report.admitted), (9, 9));
    let live = live_ids(&mut context.read_conn).await;
    assert_eq!(live.len(), 10);
    assert!(live.contains(&first));
    assert!(!live.contains(&id));
    context.close().await.unwrap();
}

#[devkit::test]
async fn replay_fetches_capture_ranges_and_times_only_for_the_accepted_manifest(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let (id, _) = material_scope(&mut context).await;
    let times: Vec<_> = (0..4096).map(|i| (100 + i).to_string()).collect();
    let records: Vec<(usize, usize)> = (0..4096).map(|i| (i, i + 1)).collect();
    sqlx::query("UPDATE raw.materials SET manifest=manifest || $2 WHERE id=$1")
        .bind(id)
        .bind(json!({"records":records, "received_ns":times}))
        .execute(&mut context.read_conn)
        .await
        .unwrap();
    let parts = replay::materials_of(&mut context.read_conn, &[], &[id])
        .await
        .unwrap();
    assert!(parts[0].overview.records.is_none());
    assert!(parts[0].overview.detail("received_ns").is_null());
    let full = replay::manifest(&mut context.read_conn, id, &parts[0].manifest_hash)
        .await
        .unwrap();
    assert_eq!(full.records.as_deref(), Some(records.as_slice()));
    assert_eq!(full.detail("received_ns"), &json!(times));
    sqlx::query("UPDATE raw.materials SET manifest = manifest - 'received_ns' WHERE id=$1")
        .bind(id)
        .execute(&mut context.read_conn)
        .await
        .unwrap();
    assert!(
        replay::manifest(&mut context.read_conn, id, &parts[0].manifest_hash)
            .await
            .is_err()
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn losing_an_unselected_predecessor_cannot_restart_a_committed_prefix(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;earlier\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b": 2:0;one\n: 3:0;two\n")
        .unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    let selected: Uuid =
        sqlx::query_scalar("SELECT id FROM raw.materials WHERE previous_part_id IS NOT NULL")
            .fetch_one(&mut f.ctx.read_conn)
            .await
            .unwrap();
    let (operation, root, next, _) = start_replay(
        &mut f.ctx,
        Scope {
            materials: vec![selected],
            ..Default::default()
        },
    )
    .await;
    assert_ne!(root, selected);
    assert_eq!(next.material.0, selected);
    for act in [Act::Archive, Act::Tombstone] {
        let answer = lifecycle::run(
            &mut f.ctx.read_conn,
            &f.ctx.writer,
            act,
            "operator",
            LifecycleScope::Materials {
                materials: vec![MaterialId(root)],
            },
            false,
        )
        .await
        .unwrap();
        assert!(matches!(answer, Answer::Done(_)), "{answer:?}");
    }
    let before = live_ids(&mut f.ctx.read_conn).await;
    let err = resume_replay(&mut f.ctx, operation).await.unwrap_err();
    assert!(err.to_string().contains("replay context"), "{err}");
    assert_eq!(
        replay::next_record(&mut f.ctx.read_conn, operation, root)
            .await
            .unwrap(),
        Some(next)
    );
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, before);
}

fn sqlite_history(dir: &Path) -> (rusqlite::Connection, SqliteRows) {
    let path = dir.join("history.db");
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite.execute_batch("CREATE TABLE history(id TEXT, timestamp INTEGER, duration INTEGER, exit INTEGER, command TEXT, cwd TEXT, session TEXT, hostname TEXT);
        INSERT INTO history VALUES ('a',1,-1,-1,'first','/synthetic','s','h'), ('b',2,-1,-1,'second','/synthetic','s','h');").unwrap();
    let driver = Table {
        changes: Changes::InPlace {
            mutable: "duration = -1",
            full_pass_secs: 0,
        },
        ..atuin::TABLE
    }
    .at(path, "h".into());
    (sqlite, driver)
}

#[devkit::test]
async fn sqlite_removal_appended_between_ranges_does_not_change_the_accepted_replay(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let (sqlite, driver) = sqlite_history(&f.dir);
    let mut state = RowState::default();
    ingest_as(&mut f.ctx, &atuin::source(), |cursor| {
        driver
            .poll(sinex_model::Timestamp::now, cursor, &mut state)
            .unwrap()
    })
    .await;
    let (operation, _, _, _) = start_replay(&mut f.ctx, whole_binding()).await;
    sqlite
        .execute_batch("DELETE FROM history WHERE id='a'")
        .unwrap();
    ingest_as(&mut f.ctx, &atuin::source(), |cursor| {
        driver
            .poll(sinex_model::Timestamp::now, cursor, &mut state)
            .unwrap()
    })
    .await;
    let before = live_states(&mut f.ctx.read_conn).await;
    assert_eq!(
        before,
        [
            ("first".into(), "removed".into()),
            ("second".into(), "present".into())
        ]
    );
    let resumed = resume_replay(&mut f.ctx, operation).await.unwrap();
    assert_eq!((resumed.events_read, resumed.admitted), (1, 1));
    assert_eq!(live_states(&mut f.ctx.read_conn).await, before);
}

#[devkit::test]
async fn repeated_sqlite_offers_are_withdrawn_at_the_surviving_head(db: devkit::pg::TestDatabase) {
    let mut f = fixture(db).await;
    let (sqlite, driver) = sqlite_history(&f.dir);
    // Two full snapshots with the same database identity and identical rows.
    let mut initial = RowState::default();
    ingest_as(&mut f.ctx, &atuin::source(), |cursor| {
        driver
            .poll(sinex_model::Timestamp::now, cursor, &mut initial)
            .unwrap()
    })
    .await;
    let first = live_ids(&mut f.ctx.read_conn).await;
    let mut state = RowState::default();
    ingest_as(&mut f.ctx, &atuin::source(), |cursor| {
        driver
            .poll(sinex_model::Timestamp::now, cursor, &mut state)
            .unwrap()
    })
    .await;
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, first);
    sqlite
        .execute_batch("DELETE FROM history WHERE id='a'")
        .unwrap();
    ingest_as(&mut f.ctx, &atuin::source(), |cursor| {
        driver
            .poll(sinex_model::Timestamp::now, cursor, &mut state)
            .unwrap()
    })
    .await;
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(
            Scope {
                batch_events: Some(1),
                ..whole_binding()
            },
            false,
        ),
    )
    .await
    .unwrap();
    assert_eq!(report.events_read, 4);
    assert_eq!(
        live_states(&mut f.ctx.read_conn).await,
        [
            ("first".into(), "removed".into()),
            ("second".into(), "present".into())
        ]
    );
}

/// The byte limit alone creates three turns. Reopen after each nonfinal
/// commit, with a live submission arriving during the indivisible middle one.
#[devkit::test]
async fn replay_reopens_at_every_cut_around_an_oversized_record(db: devkit::pg::TestDatabase) {
    let directory = tempfile::tempdir().unwrap();
    let line = ": 1:0;repeat\n";
    // Untimed history uses its location as the key. The matching timed
    // commands on either side need the original parser carry to stay distinct.
    let large = format!("{}\n", "x".repeat(1 << 20));
    let path = history(directory.path(), &format!("{line}{large}{line}"));
    let scope = Scope {
        batch_events: Some(10),
        ..whole_binding()
    };
    let mut context = open_context(&db, directory.path()).await;
    ingest(&mut context, &path, &mut AppendState::default()).await;
    let (operation, root, next, first) = start_replay(&mut context, scope.clone()).await;
    let at = |offset: usize| RecordLocation {
        material: MaterialId(root),
        record_offset: offset as u64,
    };
    assert_eq!(next, at(line.len()));
    context.close().await.unwrap();

    let mut context = open_context(&db, directory.path()).await;
    let (mut reader, _) = reader_for(&mut context, scope).await;
    reader.operation = operation;
    let mut plan = reader
        .prepare(&mut context.read_conn, None)
        .await
        .unwrap()
        .plan;
    let batches = plan.next(1).unwrap().unwrap();
    drop(plan);
    let last = at(line.len() + large.len());
    assert_eq!(batches.range(), Some(next)..Some(last));
    assert_eq!(batches.bytes(), large.len() as u64);
    assert_eq!(batches.counts(), (1, 0));
    let (started, wait) = oneshot::channel();
    let started = Mutex::new(Some(started));
    let writer = context.writer.clone();
    let replacing = writer.replay(ReplaySequence {
        operation,
        root,
        actor: "t".into(),
        batches,
        mode: crate::writer::ReplayMode::Apply,
        check: std::sync::Arc::new(move || {
            if let Some(started) = started.lock().unwrap().take() {
                started.send(()).unwrap();
            }
            Ok(())
        }),
    });
    let (replaced, ()) = tokio::join!(replacing, async {
        wait.await.unwrap();
        admit_live(&mut context, directory.path(), "live").await;
    });
    drop(writer);
    let (outcomes, diff) = replaced.unwrap();
    assert_eq!(diff.unchanged, 1);
    let middle = outcomes
        .iter()
        .find_map(|o| o.admitted_ids.first())
        .unwrap()
        .0;
    assert_eq!(
        replay::next_record(&mut context.read_conn, operation, root)
            .await
            .unwrap(),
        Some(last)
    );
    assert!(
        replay::sequences_done(&mut context.read_conn, operation)
            .await
            .unwrap()
            .is_empty()
    );
    context.close().await.unwrap();

    let mut context = open_context(&db, directory.path()).await;
    let report = resume_replay(&mut context, operation).await.unwrap();
    assert_eq!(
        (
            report.events_read,
            report.archived,
            report.admitted,
            report.diff.unchanged
        ),
        (1, 1, 1, 1)
    );
    let rows: Vec<(Uuid, i64, Vec<u8>, String, i64, i64)> = sqlx::query_as(
        "SELECT id, record_offset, record_hash, payload->>'command', (payload->>'n')::bigint, commit_seq
         FROM core.events WHERE run_id=$1 AND material_id=$2 ORDER BY record_offset"
    ).bind(operation.0).bind(root).fetch_all(&mut context.read_conn).await.unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!((rows[0].0, rows[1].0), (first, middle));
    for ((_, offset, hash, command, n, _), (start, raw, occurrence)) in rows.iter().zip([
        (0, line, 0),
        (line.len(), large.as_str(), 0),
        (line.len() + large.len(), line, 1),
    ]) {
        assert_eq!(*offset, start as i64);
        assert_eq!(hash.as_slice(), blake3::hash(raw.as_bytes()).as_bytes());
        assert_eq!(*n, occurrence);
        let expected = raw
            .trim_end()
            .strip_prefix(": 1:0;")
            .unwrap_or(raw.trim_end());
        assert!(command == expected, "wrong command at {start}");
    }
    let live: i64 =
        sqlx::query_scalar("SELECT commit_seq FROM core.events WHERE payload->>'command'='live'")
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
    assert!(rows[1].5 < live && live < rows[2].5);
    let ids = live_ids(&mut context.read_conn).await;
    assert_eq!(ids.len(), 4);
    assert!(rows.iter().all(|row| ids.contains(&row.0)));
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
    context.close().await.unwrap();
}

#[devkit::test]
async fn live_admission_between_replay_ranges_survives_restart(db: devkit::pg::TestDatabase) {
    let (directory, mut context) = context(&db).await;
    let original = live_ids(&mut context.read_conn).await;
    let (operation, root, next, first) = start_replay(&mut context, whole_binding()).await;
    let accepted = replay::scope_of(&mut context.read_conn, operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.material.0, root);
    assert_eq!(next.record_offset, b": 1:0;original-1\n".len() as u64);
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

    let mut context = open_context(&db, directory.path()).await;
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
    for conn in [&mut context.read_conn, &mut second] {
        assert_eq!(
            replay::sequences_done(conn, operation).await.unwrap(),
            [root]
        );
        assert_eq!(
            replay::scope_of(conn, operation).await.unwrap().as_ref(),
            Some(&accepted)
        );
    }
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
            .accept_and_replace(&mut reading, &writer, "test".into(), scope, false)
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
    let mut context = open_context(&db, directory.path()).await;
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
            .accept_and_replace(&mut reading, &writer, "test".into(), scope, false)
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
            .accept_and_replace(&mut reading, &writer, "test".into(), scope, false)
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
        .accept_and_replace(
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

fn assert_no_private_commands(text: &str) {
    for secret in ["original-1", "synthetic-mask-target", "synthetic-sealed"] {
        assert!(!text.contains(secret));
    }
}

// Simulate a source offering Open both times, so only the admission rule can
// raise the ordinary reading. Its host has no other commands that could
// independently raise the derived session's class.
async fn offer_command(context: &mut ReaderContext, directory: &Path, binding: &str) -> Uuid {
    let path = history(&directory.join(binding), ": 20:0;synthetic-mask-target\n");
    let mut source = zsh::source("isolated".into());
    source.spec.class = Class::Open;
    let acquired = zsh::SPEC
        .framer
        .append_driver(path, "isolated".into())
        .poll(
            sinex_model::Timestamp::now,
            &Value::Null,
            &mut AppendState::default(),
        )
        .unwrap();
    let run = RunId::new();
    for batch in drivers::batches(
        &source,
        binding,
        run,
        acquired,
        Value::Null,
        &Sink(context.blobs.clone()),
        Limits::default(),
    )
    .unwrap()
    {
        context.writer.submit(Priority::Live, batch).await.unwrap();
    }
    run.0
}

async fn stored_command(conn: &mut PgConnection, run: Uuid) -> (Uuid, String, Value) {
    sqlx::query_as("SELECT id, class, payload FROM core.events WHERE run_id=$1")
        .bind(run)
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn mixed_commands(context: &mut ReaderContext, directory: &Path) -> OperationId {
    use sinex_store::privacy::{self, Action, NewRule};
    context
        .writer
        .submit(
            Priority::Live,
            crate::backup::live_batch(&context.blobs, "synthetic-open"),
        )
        .await
        .unwrap();
    let mut rule = NewRule {
        name: "mask one command".into(),
        source: zsh::SPEC.name.into(),
        event_type: None,
        field: Some("/command".into()),
        matcher: "pattern".into(),
        matcher_arg: Some("synthetic-mask-target".into()),
        class: Class::Open,
        action: Action::Mask,
        author: "operator".into(),
    };
    privacy::add_rule(&mut context.read_conn, &rule)
        .await
        .unwrap();
    let original = offer_command(context, directory, "history@isolated").await;
    let (_, class, payload) = stored_command(&mut context.read_conn, original).await;
    assert_eq!(class, "open");
    assert_eq!(payload["command"], privacy::MASK);

    rule.class = Class::Guarded;
    privacy::add_rule(&mut context.read_conn, &rule)
        .await
        .unwrap();
    let scope = Scope {
        binding: Some("history@isolated".into()),
        ..Scope::default()
    };
    let replayed = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(scope, false),
    )
    .await
    .unwrap();
    assert_eq!((replayed.archived, replayed.admitted), (1, 1));
    assert_no_private_commands(&replayed.to_json(false, true).to_string());
    // Only one reading of this command can be live. Compare the replay to
    // ordinary admission of the same bytes, then restore the replayed row.
    let (id, class, payload) = stored_command(&mut context.read_conn, replayed.operation.0).await;
    archive(context, sinex_model::EventId(id)).await;
    let fresh = offer_command(context, directory, "fresh@isolated").await;
    let (fresh_id, expected, masked) = stored_command(&mut context.read_conn, fresh).await;
    assert_eq!(expected, "guarded");
    assert_eq!(masked["command"], privacy::MASK);
    assert_eq!(class, expected);
    assert_eq!(payload, masked);
    archive(context, sinex_model::EventId(fresh_id)).await;
    let restored = lifecycle::run(
        &mut context.read_conn,
        &context.writer,
        Act::Restore,
        "agent:test",
        LifecycleScope::Events {
            events: vec![sinex_model::EventId(id)],
            query: None,
        },
        false,
    )
    .await
    .unwrap();
    assert!(matches!(restored, Answer::Done(_)), "{restored:?}");
    assert!(live_ids(&mut context.read_conn).await.contains(&id));
    assert_eq!(
        stored_command(&mut context.read_conn, replayed.operation.0).await,
        (id, expected, masked)
    );
    replayed.operation
}

async fn assert_command_visibility(
    conn: &mut PgConnection,
    masked: OperationId,
    sealed: OperationId,
) {
    let (_, class, payload) = stored_command(conn, masked.0).await;
    assert_eq!(class, "guarded");
    assert_eq!(payload["command"], sinex_store::privacy::MASK);
    let ctx = sinex_query::Context::utc("2026-01-01T00:00:00Z".parse().unwrap());
    for grant in ["", "guarded", ""] {
        query::set_grants(conn, grant).await.unwrap();
        let answer = query::run(
            conn,
            "commands | fields command",
            None,
            &ctx,
            &query::Page::default(),
        )
        .await
        .unwrap();
        let contains = |text: &str| answer.rows.iter().any(|row| row["command"] == text);
        assert!(contains("synthetic-open"));
        assert_eq!(contains("original-1"), grant == "guarded");
        assert_eq!(contains(sinex_store::privacy::MASK), grant == "guarded");
        let visible = serde_json::to_string(&answer.rows).unwrap();
        assert!(!visible.contains("synthetic-mask-target"));
        assert!(!visible.contains("synthetic-sealed"));
        let hidden: Vec<Value> =
            sqlx::query_scalar("SELECT payload FROM core.visible_events WHERE run_id=$1")
                .bind(sealed.0)
                .fetch_all(&mut *conn)
                .await
                .unwrap();
        assert_eq!(hidden, vec![json!({"withheld":"sealed"}); 2]);
        let session: Value = sqlx::query_scalar(
            "SELECT s.payload FROM core.visible_events s JOIN core.events parent
             ON parent.id = ANY(core.event_parent_ids(s.id))
             WHERE s.event_type='shell.session' AND s.class='guarded' AND parent.run_id=$1",
        )
        .bind(masked.0)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        if grant == "guarded" {
            assert_eq!(session["commands"], 1);
        } else {
            assert_eq!(session, json!({"withheld":"guarded"}));
        }
    }
    let log: Vec<String> =
        sqlx::query_scalar("SELECT to_jsonb(o)::text FROM core.operations o WHERE id=ANY($1)")
            .bind([masked.0, sealed.0].as_slice())
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(log.len(), 2);
    for entry in log {
        assert_no_private_commands(&entry);
    }
}

async fn sealed_payloads(conn: &mut PgConnection, operation: OperationId) -> Vec<Value> {
    sqlx::query_scalar("SELECT payload FROM core.events WHERE run_id=$1 ORDER BY ts_orig,id")
        .bind(operation.0)
        .fetch_all(conn)
        .await
        .unwrap()
}

pub(super) async fn session_runner(
    db: &devkit::pg::TestDatabase,
    context: &ReaderContext,
    host: &str,
) -> crate::derivation_runner::DerivationRunner {
    use sqlx::Connection;
    crate::derivation_runner::DerivationRunner::start_for_test(
        PgConnection::connect(&db.url(None)).await.unwrap(),
        context.writer.clone(),
        crate::analysis::tests::keyed()
            .into_iter()
            .filter(|d| d.name() == "shell.sessions")
            .map(std::sync::Arc::from)
            .collect(),
        vec![],
        host,
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
        crate::build_identity::current().unwrap(),
    )
    .await
    .unwrap()
}

pub(super) async fn backup_and_restore(
    directory: &Path,
    context: &ReaderContext,
) -> (
    devkit::pg::TestDatabase,
    PathBuf,
    sinex_model::backup::Manifest,
) {
    let artifact = directory.join("artifact");
    crate::backup::create(&artifact).unwrap();
    let snapshot = context
        .writer
        .backup_snapshot(OperationId::new(), "operator")
        .await
        .unwrap();
    let (_stop, stop) = tokio::sync::watch::channel(false);
    let manifest = crate::backup::prepare(
        snapshot,
        &directory.join("store"),
        &artifact,
        stop,
        "synthetic-revision".into(),
        Vec::new(),
        Some(Vec::new()),
    )
    .await
    .unwrap();
    let target = devkit::pg::test_database().unwrap();
    crate::backup::recreate_restore_target(&target).await;
    crate::admin::run(
        crate::admin::Admin::RestoreDatabase {
            database: target.url(None),
            from: artifact.clone(),
            capture_inventory: None,
            realm_root: None,
            capture_host: None,
        },
        None,
        directory.join("cache"),
        false,
    )
    .await
    .unwrap();
    (target, artifact.join("main"), manifest)
}

#[devkit::test]
async fn sealed_replay_preparation_preserves_ciphertext_and_requires_its_unlock(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let (directory, mut context) = context(&db).await;
    let masked = mixed_commands(&mut context, directory.path()).await;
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
    let acquired = zsh::SPEC
        .framer
        .append_driver(path, "h".into())
        .poll(
            sinex_model::Timestamp::now,
            &Value::Null,
            &mut AppendState::default(),
        )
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
    assert_no_private_commands(&replayed.to_json(false, true).to_string());
    let payloads = sealed_payloads(&mut context.read_conn, replayed.operation).await;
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
    let mut runner = session_runner(&db, &context, "h").await;
    runner.catch_up().await.unwrap();
    runner.end_runs().await.unwrap();
    drop(runner);
    assert_command_visibility(&mut context.read_conn, masked, replayed.operation).await;

    let (target, _, manifest) = backup_and_restore(directory.path(), &context).await;
    assert_no_private_commands(&serde_json::to_string(&manifest).unwrap());
    let mut restored = PgConnection::connect(&target.url(None)).await.unwrap();
    assert_command_visibility(&mut restored, masked, replayed.operation).await;
    let restored_key = unlock
        .data_key(&mut restored, MaterialId(materials[0]))
        .await
        .unwrap();
    let restored_payloads = sealed_payloads(&mut restored, replayed.operation).await;
    assert_eq!(restored_payloads, payloads);
    for (payload, command) in restored_payloads.iter().zip(commands) {
        assert_eq!(
            sinex_sealing::unseal_payload(payload, &restored_key.key).unwrap()["command"],
            command
        );
    }
    let after = live_ids(&mut context.read_conn).await;
    unlock.revoke();
    assert!(
        unlock
            .data_key(&mut restored, MaterialId(materials[0]))
            .await
            .is_err()
    );
    restored.close().await.unwrap();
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

fn saved_history_binding() -> bindings::Stored {
    bindings::Stored {
        binding: "zsh@h".into(),
        source: zsh::SPEC.name.into(),
        input: "/synthetic/private-input".into(),
        key_input: Some("/synthetic/private-input".into()),
        part: None,
        settings: json!({"host":"h", "options":{"label":"synthetic-private-option"}}),
    }
}

/// Compare readings including the complete source location, record order,
/// bytes digest and privacy class. Only interpretation IDs and processing
/// clocks differ between the interrupted and uninterrupted runs.
async fn replay_evidence(conn: &mut PgConnection, operation: OperationId) -> Vec<Value> {
    sqlx::query_scalar(
        "SELECT to_jsonb(e) - ARRAY['id','run_id','commit_seq','ts_persisted','ts_coided']
         FROM core.events e WHERE run_id=$1 ORDER BY material_id, record_offset, output_index",
    )
    .bind(operation.0)
    .fetch_all(conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn changed_parser_settings_cannot_split_a_replay_across_two_hosts(
    db: devkit::pg::TestDatabase,
) {
    let (directory, mut context) = context(&db).await;
    let original = saved_history_binding();
    bindings::save(&mut context.read_conn, &original)
        .await
        .unwrap();
    let uninterrupted = run(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    let expected = replay_evidence(&mut context.read_conn, uninterrupted.operation).await;
    assert_eq!(expected.len(), 10);
    let (operation, root, next, first) = start_replay(&mut context, whole_binding()).await;
    let before = live_ids(&mut context.read_conn).await;
    let saved = replay::scope_of(&mut context.read_conn, operation)
        .await
        .unwrap()
        .unwrap();
    assert!(!saved.to_string().contains("synthetic-private-option"));
    assert!(!saved.to_string().contains("private-input"));
    let (target, store, manifest) = backup_and_restore(directory.path(), &context).await;
    assert!(
        !serde_json::to_string(&manifest)
            .unwrap()
            .contains("synthetic-private-option")
    );
    context.close().await.unwrap();

    let mut context = ReaderContext::open(
        &target.url(None),
        &store,
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let mut changed = original.clone();
    changed.settings["host"] = json!("synthetic-private-new-host");
    bindings::save(&mut context.read_conn, &changed)
        .await
        .unwrap();
    let error = resume_replay(&mut context, operation).await.unwrap_err();
    assert!(error.to_string().contains("replay context"), "{error}");
    assert!(!error.to_string().contains("synthetic-private"));
    assert_eq!(live_ids(&mut context.read_conn).await, before);
    assert_eq!(
        replay::next_record(&mut context.read_conn, operation, root)
            .await
            .unwrap(),
        Some(next)
    );

    // An unrelated binding can change freely, and restoring exactly the
    // selected inputs lets the original operation finish its suffix.
    changed.binding = "unrelated".into();
    changed.key_input = Some("/synthetic/unrelated".into());
    bindings::save(&mut context.read_conn, &changed)
        .await
        .unwrap();
    bindings::save(&mut context.read_conn, &original)
        .await
        .unwrap();
    let report = resume_replay(&mut context, operation).await.unwrap();
    assert_eq!(
        (report.events_read, report.admitted, report.archived),
        (9, 9, 9)
    );
    assert_eq!(
        replay_evidence(&mut context.read_conn, operation).await,
        expected
    );
    let ids = live_ids(&mut context.read_conn).await;
    assert!(ids.contains(&first));
    assert_eq!(ids.len(), 10);
    assert_eq!(
        replay::sequences_done(&mut context.read_conn, operation)
            .await
            .unwrap(),
        [root]
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn malformed_private_settings_stay_out_of_replay_replies_and_receipts(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let mut binding = saved_history_binding();
    binding.settings["class"] = json!("synthetic-private-invalid-class");
    bindings::save(&mut context.read_conn, &binding)
        .await
        .unwrap();
    let before = live_ids(&mut context.read_conn).await;
    for compare in [true, false] {
        let report = run(
            &mut context.read_conn,
            &context.blobs,
            &context.writer,
            options(whole_binding(), compare),
        )
        .await
        .unwrap();
        assert_eq!(report.refused.len(), 1);
        assert!(
            report.refused[0]["detail"]
                .as_str()
                .unwrap()
                .contains("invalid stored parser settings")
        );
        assert!(
            !report
                .to_json(compare, true)
                .to_string()
                .contains("synthetic-private")
        );
        let receipts: Vec<Value> =
            sqlx::query_scalar("SELECT refusal FROM core.replay_refusals WHERE operation_id = $1")
                .bind(report.operation.0)
                .fetch_all(&mut context.read_conn)
                .await
                .unwrap();
        if compare {
            assert!(receipts.is_empty());
        } else {
            assert_eq!(receipts, report.refused);
        }
        assert_eq!(live_ids(&mut context.read_conn).await, before);
    }
    context.close().await.unwrap();
}

#[devkit::test]
async fn invalid_saved_position_neither_restarts_the_prefix_nor_quotes_the_bad_value(
    db: devkit::pg::TestDatabase,
) {
    let (_directory, mut context) = context(&db).await;
    let (operation, root, _, _) = start_replay(&mut context, whole_binding()).await;
    let before = live_ids(&mut context.read_conn).await;
    sqlx::query("UPDATE core.operations SET progress=jsonb_set(progress, ARRAY[$2::text,'record_offset'], $3) WHERE id=$1")
        .bind(operation.0)
        .bind(root.to_string())
        .bind(json!("synthetic-private-bad-offset"))
        .execute(&mut context.read_conn)
        .await
        .unwrap();
    let error = resume_replay(&mut context, operation).await.unwrap_err();
    assert!(
        error.to_string().contains("stored replay position"),
        "{error}"
    );
    assert!(!error.to_string().contains("synthetic-private"));
    assert_eq!(live_ids(&mut context.read_conn).await, before);
    assert!(
        replay::sequences_done(&mut context.read_conn, operation)
            .await
            .unwrap()
            .is_empty()
    );
    context.close().await.unwrap();
}
