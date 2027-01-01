//! Replay through the real writer and source drivers, on a real database.
mod golden;
mod preparation;
mod session;
use super::*;
use crate::material_access::Sink;
use crate::reader_context::ReaderContext;
use crate::writer::Priority;
use sinex_model::RunId;
use sinex_source_core::drivers::append_file::AppendState;
use sinex_sources::sources::zsh;
use sinex_store::positions;
use sqlx::PgConnection;
use std::path::{Path, PathBuf};

impl SequenceReader {
    /// Tests with a substituted parser start below run's acceptance step.
    async fn accept_and_replace(
        self,
        conn: &mut PgConnection,
        writer: &WriterHandle,
        actor: String,
        scope: Value,
        compare: bool,
    ) -> Result<Read> {
        if !compare {
            writer
                .record_replay(self.operation, actor.clone(), scope, vec![], None)
                .await?;
        }
        self.prepare(conn, None)
            .await?
            .replace(conn, writer, actor, compare)
            .await
    }
}

/// Archive the reading `target`, as the API's `archive` does.
async fn archive(ctx: &mut ReaderContext, target: sinex_model::EventId) {
    let scope = sinex_model::lifecycle::Scope::Events {
        events: vec![target],
        query: None,
    };
    let answer = crate::lifecycle::run(
        &mut ctx.read_conn,
        &ctx.writer,
        sinex_model::lifecycle::Act::Archive,
        "agent:test",
        scope,
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(answer, crate::lifecycle::Answer::Done(_)),
        "{answer:?}"
    );
}

struct Fixture {
    _db: devkit::pg::TestDatabase,
    ctx: ReaderContext,
    dir: PathBuf,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.dir) {
            eprintln!("failed to remove test directory: {error}");
        }
    }
}

async fn fixture(db: devkit::pg::TestDatabase) -> Fixture {
    let url = db.url(None);
    let dir = std::env::temp_dir().join(format!("sinexd-replay-{}", Uuid::now_v7()));
    let ctx = ReaderContext::open(
        &url,
        &dir.join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    Fixture { _db: db, ctx, dir }
}

/// Read `path` through the zsh driver to the end, as a stage does.
async fn ingest(ctx: &mut ReaderContext, path: &Path, state: &mut AppendState) {
    let driver = zsh::SPEC.framer.append_driver(path.to_owned(), "h".into());
    ingest_with(ctx, |cursor| {
        driver
            .poll(sinex_model::Timestamp::now, cursor, state)
            .unwrap()
    })
    .await;
}

async fn ingest_with(ctx: &mut ReaderContext, poll: impl FnMut(&Value) -> drivers::Acquired) {
    ingest_as(ctx, &zsh::source("h".into()), poll).await;
}

async fn ingest_as(
    ctx: &mut ReaderContext,
    source: &dyn Source,
    mut poll: impl FnMut(&Value) -> drivers::Acquired,
) -> usize {
    let mut records = 0;
    let sink = Sink(ctx.blobs.clone());
    loop {
        let (cursor, carry) = positions::load(&mut ctx.read_conn, "zsh@h")
            .await
            .unwrap()
            .unwrap_or((Value::Null, Value::Null));
        let mut acquired = poll(&cursor);
        drivers::note_previous_through(&cursor, &mut acquired);
        let more = acquired.material.is_some();
        if let Some(part) = &acquired.material {
            records += part.records.len();
        }
        for batch in drivers::batches(
            source,
            "zsh@h",
            RunId::new(),
            acquired,
            carry,
            &sink,
            Limits::default(),
        )
        .unwrap()
        {
            ctx.writer.submit(Priority::Bulk, batch).await.unwrap();
        }
        if !more {
            return records;
        }
    }
}

async fn live_commands(conn: &mut PgConnection) -> Vec<String> {
    sqlx::query_scalar!(
        r#"SELECT e.payload->>'command' AS "c!" FROM (SELECT event_id FROM core.live_locations
             UNION ALL SELECT event_id FROM core.live_equivalence) l
           JOIN core.events e ON e.id = l.event_id ORDER BY (e.payload->>'started_at'), e.id"#
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap()
}

async fn live_ids(conn: &mut PgConnection) -> Vec<Uuid> {
    sqlx::query_scalar!(
        r#"SELECT event_id AS "id!" FROM (SELECT event_id FROM core.live_locations
             UNION ALL SELECT event_id FROM core.live_equivalence) l ORDER BY event_id"#
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap()
}

fn history(dir: &Path, text: &str) -> PathBuf {
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("zsh_history");
    std::fs::write(&path, text).unwrap();
    path
}

fn whole_binding() -> Scope {
    Scope {
        binding: Some("zsh@h".into()),
        ..Scope::default()
    }
}

fn options(scope: Scope, compare: bool) -> Options {
    Options {
        scope,
        compare,
        resume: None,
        actor: "t".into(),
        unlock: None,
    }
}

#[devkit::test]
async fn replay_cites_stored_sides_and_previews_only_what_the_caller_can_read(
    db: devkit::pg::TestDatabase,
) {
    use sinex_store::privacy::{self, Action, NewRule};
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;synthetic-private-command\n");
    let ctx = &mut f.ctx;
    ingest(ctx, &path, &mut AppendState::default()).await;
    let (old, key): (Uuid, String) = sqlx::query_as(
        "SELECT id, equivalence_key FROM core.events WHERE event_type='command.imported'",
    )
    .fetch_one(&mut ctx.read_conn)
    .await
    .unwrap();
    privacy::add_rule(
        &mut ctx.read_conn,
        &NewRule {
            name: "hide command".into(),
            source: zsh::SPEC.name.into(),
            event_type: None,
            field: Some("/command".into()),
            matcher: "all".into(),
            matcher_arg: None,
            class: sinex_model::Class::Guarded,
            action: Action::Mask,
            author: "operator".into(),
        },
    )
    .await
    .unwrap();
    for (grant, preview) in [
        ("", true),
        ("guarded", true),
        ("", true),
        ("guarded", false),
    ] {
        sinex_store::query::set_grants(&mut ctx.read_conn, grant)
            .await
            .unwrap();
        let report = run(
            &mut ctx.read_conn,
            &ctx.blobs,
            &ctx.writer,
            options(whole_binding(), preview),
        )
        .await
        .unwrap();
        let answer = report.to_json(preview, true);
        let changes = answer["changes"].to_string();
        assert!(
            !changes.contains("synthetic-private-command") && !changes.contains(&key),
            "{changes}"
        );
        assert!(changes.contains(&format!("sinex:ev/{old}")), "{changes}");
        assert_eq!(
            changes.contains(privacy::MASK),
            preview && grant == "guarded",
            "{changes}"
        );
        assert_eq!(
            changes.contains(r#"{"withheld":"guarded"}"#),
            preview && grant.is_empty(),
            "{changes}"
        );
        let ids = live_ids(&mut ctx.read_conn).await;
        if preview {
            assert_eq!(ids, [old]);
            assert_eq!(changes.matches("sinex:ev/").count(), 1);
        } else {
            assert_ne!(ids, [old]);
            assert!(
                changes.contains(&format!("sinex:ev/{}", ids[0])),
                "{changes}"
            );
        }
    }
}

#[devkit::test]
async fn taskwarrior_export_confirms_the_replayed_head(db: devkit::pg::TestDatabase) {
    use crate::binding_reader::{BindingReader, Rounds, read};
    use sinex_source_core::{Binding, Settings};
    use sinex_sources::sources::taskwarrior;
    use std::time::{Duration, UNIX_EPOCH};

    async fn export(f: &mut Fixture, time: u64, id: u32) -> (Uuid, Vec<u8>, i64) {
        let path = f.dir.join(format!("{time}.json"));
        let tasks = format!(r#"[{{"id":{id},"status":"pending","urgency":1,"uuid":"u"}}]"#);
        std::fs::write(&path, tasks).unwrap();
        std::fs::File::open(&path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(time))
            .unwrap();
        let binding = Binding::of(&taskwarrior::SPEC, &path, Settings::new("h"));
        let reader = BindingReader::new(&taskwarrior::FORMAT, binding).unwrap();
        let (_stop, stop) = tokio::sync::watch::channel(false);
        let mut results = read(
            &mut f.ctx.read_conn,
            &f.ctx.blobs,
            &f.ctx.writer,
            &Sink(f.ctx.blobs.clone()),
            &mut [reader],
            &mut Rounds::default(),
            stop,
            crate::material_access::Access::default(),
            crate::stage::ReadMode::ToEnd,
            &mut |_, _| {},
        )
        .await;
        results.pop().unwrap().1.unwrap();
        head(&mut f.ctx.read_conn).await
    }

    async fn head(conn: &mut PgConnection) -> (Uuid, Vec<u8>, i64) {
        sqlx::query_as("SELECT event_id,record_hash,reading_order FROM core.live_equivalence WHERE source='tasks.taskwarrior'")
            .fetch_one(conn).await.unwrap()
    }

    let mut f = fixture(db).await;
    let (first, hash, order) = export(&mut f, 10, 1).await;
    let expected = blake3::hash(br#"{"uuid":"u","status":"pending"}"#);
    assert_eq!(hash.as_slice(), expected.as_bytes());
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(
            Scope {
                event_types: Some(vec!["task.revised".into()]),
                ..Scope::default()
            },
            false,
        ),
    )
    .await
    .unwrap();
    assert_eq!((report.archived, report.admitted), (1, 1));
    let (replayed, hash, replay_order) = head(&mut f.ctx.read_conn).await;
    assert_ne!(replayed, first);
    assert_eq!(hash.as_slice(), expected.as_bytes());
    assert_eq!(replay_order, order);

    let (confirmed, _, later) = export(&mut f, 30, 4).await;
    assert_eq!(confirmed, replayed);
    assert!(later > order);
}

#[devkit::test]
async fn replay_reads_every_record_again_with_new_ids_and_the_same_content(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;ls\n: 2:0;echo a\\\nb\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    std::fs::write(&path, ": 1:0;ls\n: 2:0;echo a\\\nb\n: 3:0;make\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    let before = live_commands(&mut f.ctx.read_conn).await;
    let ids_before = live_ids(&mut f.ctx.read_conn).await;
    assert_eq!(before, vec!["ls", "echo a\nb", "make"]);

    let compared = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), true),
    )
    .await
    .unwrap();
    assert_eq!(
        (
            compared.sequences,
            compared.materials,
            compared.archived,
            compared.admitted
        ),
        (1, 2, 3, 3)
    );
    assert_eq!(compared.diff.unchanged, 3);
    assert!(compared.diff.changed.is_empty() && compared.diff.removed.is_empty());
    assert_eq!(
        live_ids(&mut f.ctx.read_conn).await,
        ids_before,
        "compare keeps nothing"
    );
    let ops: i64 = sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM core.operations"#)
        .fetch_one(&mut f.ctx.read_conn)
        .await
        .unwrap();
    assert_eq!(ops, 0);

    let applied = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert_eq!(
        (applied.archived, applied.admitted, applied.diff.unchanged),
        (3, 3, 3)
    );
    assert_eq!(live_commands(&mut f.ctx.read_conn).await, before);
    let ids_after = live_ids(&mut f.ctx.read_conn).await;
    assert!(
        ids_after.iter().all(|id| !ids_before.contains(id)),
        "replay assigns new IDs"
    );
    let archived: i64 = sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM audit.archived WHERE reason = 'replay' AND operation_id = $1"#,
        applied.operation.0
    )
    .fetch_one(&mut f.ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(archived, 3);

    // Resuming the finished operation skips its sequence.
    let resumed = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        Options {
            resume: Some(applied.operation),
            ..options(Scope::default(), false)
        },
    )
    .await
    .unwrap();
    assert_eq!((resumed.sequences, resumed.sequences_skipped), (0, 1));
}

#[devkit::test]
async fn a_narrowed_replay_touches_only_its_window_and_reads_an_archived_record_again(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 100:0;one\n: 200:0;two\n: 300:0;three\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    let two: Uuid =
        sqlx::query_scalar!(r#"SELECT id FROM core.events WHERE payload->>'command' = 'two'"#)
            .fetch_one(&mut f.ctx.read_conn)
            .await
            .unwrap();
    archive(&mut f.ctx, sinex_model::EventId(two)).await;
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(
            Scope {
                from: Some(Timestamp::from_unix_secs(150).unwrap()),
                ..Scope::default()
            },
            false,
        ),
    )
    .await
    .unwrap();
    // "two" is archived, so only "three" was live in the window and only it
    // is replaced; archiving is not hiding, so the new reading of "two" is
    // admitted live.
    assert_eq!((report.archived, report.admitted), (1, 2));
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        vec!["one", "two", "three"]
    );
}

/// Capture admitted only a prefix of part A before stopping, and read the rest
/// again into part B, which records where A stopped. Replaying A alone reads
/// it only that far: B, though outside the replay, still holds the rest.
#[devkit::test]
async fn replaying_an_interrupted_part_alone_stops_where_its_successor_starts(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 100:0;one\n: 200:0;two\n");
    let mut state = AppendState::default();
    {
        // The first part's first batch commits; the daemon stops before the rest.
        let driver = zsh::SPEC.framer.append_driver(path.clone(), "h".into());
        let source = zsh::source("h".into());
        let mut acquired = driver
            .poll(sinex_model::Timestamp::now, &Value::Null, &mut state)
            .unwrap();
        drivers::note_previous_through(&Value::Null, &mut acquired);
        let first = drivers::batches(
            &source,
            "zsh@h",
            RunId::new(),
            acquired,
            Value::Null,
            &Sink(f.ctx.blobs.clone()),
            sinex_source_core::drain::Limits {
                max_events: 1,
                ..Default::default()
            },
        )
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
        f.ctx.writer.submit(Priority::Bulk, first).await.unwrap();
    }
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        vec!["one", "two"]
    );
    let parts: Vec<(Uuid, Option<Uuid>)> =
        sqlx::query_as("SELECT id, previous_part_id FROM raw.materials ORDER BY part_index")
            .fetch_all(&mut f.ctx.read_conn)
            .await
            .unwrap();
    assert_eq!(parts.len(), 2, "{parts:?}");
    assert_eq!(
        parts[1].1,
        Some(parts[0].0),
        "the second part continues the first"
    );

    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(
            Scope {
                materials: vec![parts[0].0],
                ..Scope::default()
            },
            false,
        ),
    )
    .await
    .unwrap();
    // Only what the first part admitted is read again; a keyed reading of the
    // rest would merely repeat, but a keyless one would be a second reading.
    assert_eq!(report.events_read, 1, "{report:?}");
    assert_eq!((report.archived, report.admitted), (1, 1), "{report:?}");
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        vec!["one", "two"]
    );
    let two_from: Uuid = sqlx::query_scalar(
        "SELECT e.material_id FROM core.events e JOIN core.live_locations l ON l.event_id = e.id
         WHERE e.payload->>'command' = 'two'
         UNION ALL SELECT e.material_id FROM core.events e JOIN core.live_equivalence l ON l.event_id = e.id
         WHERE e.payload->>'command' = 'two'",
    )
    .fetch_one(&mut f.ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(
        two_from, parts[1].0,
        "the rest stays read from the second part"
    );
}

#[devkit::test]
async fn a_rewritten_history_file_is_aligned_and_replays_without_duplicates(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;a\n: 2:0;b\n: 3:0;a\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    // zsh expires the older duplicate and appends a new command.
    std::fs::write(&path, ": 2:0;b\n: 3:0;a\n: 4:0;c\n").unwrap();
    // The driver restarts: its state comes back from the stored bytes.
    let mut restarted = sinex_source_core::binding::appended(
        zsh::SPEC.framer.append_driver(path.clone(), "h".into()),
    )
    .into_polled()
    .unwrap();
    let (_stop, stop) = tokio::sync::watch::channel(false);
    crate::binding_reader::restore_reader(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        restarted.as_mut(),
        "zsh@h",
        None,
        &stop,
    )
    .await
    .unwrap();
    ingest_with(&mut f.ctx, |cursor| {
        restarted.poll(sinex_model::Timestamp::now, cursor).unwrap()
    })
    .await;
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        vec!["a", "b", "a", "c"],
        "only the new command was read from the rewrite"
    );
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), true),
    )
    .await
    .unwrap();
    assert_eq!(
        report.sequences, 1,
        "the aligned rewrite continues the previous revision's parser sequence"
    );
    let revisions: i64 = sqlx::query_scalar("SELECT count(*) FROM raw.revisions")
        .fetch_one(&mut f.ctx.read_conn)
        .await
        .unwrap();
    assert_eq!(
        revisions, 2,
        "byte revisions stay distinct from the parser carry sequence"
    );
    assert_eq!(
        (
            report.diff.unchanged,
            report.diff.added.len(),
            report.diff.removed.len()
        ),
        (4, 0, 0),
        "a replay of the aligned rewrite reads only its new record"
    );
}

/// Each live reading's command and record state, in start order.
async fn live_states(conn: &mut PgConnection) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT e.payload->>'command', e.record_state FROM (SELECT event_id FROM core.live_locations
           UNION ALL SELECT event_id FROM core.live_equivalence) l
         JOIN core.events e ON e.id = l.event_id ORDER BY (e.payload->>'started_at'), e.id",
    )
    .fetch_all(conn)
    .await
    .unwrap()
}

/// A restarted zsh reader, its state restored from the stored materials.
async fn restarted(f: &mut Fixture, path: &Path) -> Box<dyn sinex_source_core::Reader> {
    let mut reader = sinex_source_core::binding::appended(
        zsh::SPEC.framer.append_driver(path.to_owned(), "h".into()),
    )
    .into_polled()
    .unwrap();
    let (_stop, stop) = tokio::sync::watch::channel(false);
    crate::binding_reader::restore_reader(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        reader.as_mut(),
        "zsh@h",
        None,
        &stop,
    )
    .await
    .unwrap();
    reader
}

/// zsh trims its own history. A line a rewrite no longer holds was expired,
/// not deleted: its reading stays visible and gets no removal, through the
/// rewrite and through restarts before and after it.
#[devkit::test]
async fn an_expired_history_line_keeps_its_reading_through_a_rewrite_and_restarts(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;old\n: 2:0;kept\n: 3:0;kept\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    let first_ids = live_ids(&mut f.ctx.read_conn).await;
    assert_eq!(first_ids.len(), 3);

    // The shell expires the oldest line and appends a new command.
    std::fs::write(&path, ": 2:0;kept\n: 3:0;kept\n: 4:0;new\n").unwrap();
    let mut reader = restarted(&mut f, &path).await;
    ingest_with(&mut f.ctx, |cursor| {
        reader.poll(sinex_model::Timestamp::now, cursor).unwrap()
    })
    .await;
    assert_eq!(
        live_states(&mut f.ctx.read_conn).await,
        [
            ("old", "present"),
            ("kept", "present"),
            ("kept", "present"),
            ("new", "present")
        ]
        .map(|(command, state)| (command.to_owned(), state.to_owned()))
    );
    let after_rewrite = live_ids(&mut f.ctx.read_conn).await;
    assert!(
        first_ids.iter().all(|id| after_rewrite.contains(id)),
        "the readings from before the rewrite are the same readings"
    );

    // A restart after the rewrite, then one more command: read once.
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b": 5:0;later\n")
        .unwrap();
    let mut reader = restarted(&mut f, &path).await;
    ingest_with(&mut f.ctx, |cursor| {
        reader.poll(sinex_model::Timestamp::now, cursor).unwrap()
    })
    .await;
    assert_eq!(
        live_states(&mut f.ctx.read_conn).await,
        [
            ("old", "present"),
            ("kept", "present"),
            ("kept", "present"),
            ("new", "present"),
            ("later", "present")
        ]
        .map(|(command, state)| (command.to_owned(), state.to_owned()))
    );
    let removed: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE record_state = 'removed'")
            .fetch_one(&mut f.ctx.read_conn)
            .await
            .unwrap();
    assert_eq!(removed, 0);
}

/// A file whose dropped records are deletions (the framing without expiry).
/// A record one rewrite keeps and a later one drops is removed at source,
/// in one process and across a restart between the rewrites.
async fn a_second_rewrite_drops_a_kept_record(db: devkit::pg::TestDatabase, restart: bool) {
    {
        let mut f = fixture(db).await;
        let path = history(
            &f.dir,
            ": 1:0;first\n: 2:0;second\n: 3:0;third\n: 3:0;third\n",
        );
        let driver = || sinex_source_core::drivers::append_file::AppendFile {
            framer: sinex_source_core::Framer::incremental(zsh::frame),
            ..zsh::SPEC.framer.append_driver(path.clone(), "h".into())
        };
        let reader = || {
            sinex_source_core::binding::appended(driver())
                .into_polled()
                .unwrap()
        };
        let mut running = reader();
        ingest_with(&mut f.ctx, |cursor| {
            running.poll(sinex_model::Timestamp::now, cursor).unwrap()
        })
        .await;

        // One record changes; the others are kept.
        std::fs::write(
            &path,
            ": 1:0;first\n: 2:0;SECOND\n: 3:0;third\n: 3:0;third\n",
        )
        .unwrap();
        ingest_with(&mut f.ctx, |cursor| {
            running.poll(sinex_model::Timestamp::now, cursor).unwrap()
        })
        .await;
        if restart {
            let old_blob: String =
                sqlx::query_scalar("SELECT blob FROM raw.materials WHERE part_index = 0")
                    .fetch_one(&mut f.ctx.read_conn)
                    .await
                    .unwrap();
            // Suppress location of the earliest blob while retaining its
            // material identity and the latest rewrite's stored bytes.
            let result =
                sqlx::query("UPDATE core.blob_extents SET deleting = true WHERE hash = $1")
                    .bind(&old_blob)
                    .execute(&mut f.ctx.read_conn)
                    .await
                    .unwrap();
            assert_eq!(result.rows_affected(), 1);
            assert!(
                f.ctx
                    .blobs
                    .locate(&mut f.ctx.read_conn, &old_blob)
                    .await
                    .is_err()
            );
            running = reader();
            let (_stop, stop) = tokio::sync::watch::channel(false);
            crate::binding_reader::restore_reader(
                &mut f.ctx.read_conn,
                &f.ctx.blobs,
                running.as_mut(),
                "zsh@h",
                None,
                &stop,
            )
            .await
            .unwrap();
            sqlx::query("UPDATE core.blob_extents SET deleting = false WHERE hash = $1")
                .bind(&old_blob)
                .execute(&mut f.ctx.read_conn)
                .await
                .unwrap();
        }
        // The next rewrite drops the first record and one exact duplicate.
        std::fs::write(&path, ": 2:0;SECOND\n: 3:0;third\n").unwrap();
        ingest_with(&mut f.ctx, |cursor| {
            running.poll(sinex_model::Timestamp::now, cursor).unwrap()
        })
        .await;
        let mut states = live_states(&mut f.ctx.read_conn).await;
        states.sort();
        assert_eq!(
            states,
            [
                ("SECOND", "present"),
                ("first", "removed"),
                ("second", "removed"),
                ("third", "present"),
                ("third", "removed")
            ]
            .map(|(command, state)| (command.to_owned(), state.to_owned())),
            "restart: {restart}"
        );
        let third: Vec<(String, String)> = sqlx::query_as(
            "SELECT e.payload->>'n', e.record_state FROM core.live_equivalence l
             JOIN core.events e ON e.id = l.event_id
             WHERE e.payload->>'command' = 'third' ORDER BY e.payload->>'n'",
        )
        .fetch_all(&mut f.ctx.read_conn)
        .await
        .unwrap();
        assert_eq!(
            third,
            [
                ("0".into(), "present".into()),
                ("1".into(), "removed".into())
            ],
            "the duplicate locations survive the two rewrites, restart: {restart}"
        );
        let readings: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM core.events WHERE payload->>'command' = 'third'",
        )
        .fetch_one(&mut f.ctx.read_conn)
        .await
        .unwrap();
        assert_eq!(
            readings, 3,
            "two originals and one removal, restart: {restart}"
        );
    }
}

#[devkit::test]
async fn a_record_dropped_by_a_second_rewrite_is_removed_at_source(db: devkit::pg::TestDatabase) {
    a_second_rewrite_drops_a_kept_record(db, false).await;
}

#[devkit::test]
async fn a_record_dropped_by_a_second_rewrite_after_a_restart_is_removed_at_source(
    db: devkit::pg::TestDatabase,
) {
    a_second_rewrite_drops_a_kept_record(db, true).await;
}

#[devkit::test]
async fn append_restart_refuses_a_rewrite_that_omits_the_kept_witness(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;old\n: 2:0;kept\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    std::fs::write(&path, ": 2:0;kept\n: 3:0;new\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    // This later part restores successfully before the rewrite is reached.
    std::fs::write(&path, ": 2:0;kept\n: 3:0;new\n: 4:0;later\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    let before = positions::load(&mut f.ctx.read_conn, "zsh@h")
        .await
        .unwrap();
    let ids = live_ids(&mut f.ctx.read_conn).await;
    let (id, original): (Uuid, Value) =
        sqlx::query_as("SELECT id, manifest FROM raw.materials WHERE part_index = 1")
            .fetch_one(&mut f.ctx.read_conn)
            .await
            .unwrap();
    let manifest: Value = sqlx::query_scalar(
        "UPDATE raw.materials SET manifest = manifest - 'kept'
         WHERE id = $1 AND manifest ? 'kept' RETURNING manifest",
    )
    .bind(id)
    .fetch_one(&mut f.ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(manifest["records"], serde_json::json!([[11, 21]]));

    let mut reader =
        sinex_source_core::binding::appended(zsh::SPEC.framer.append_driver(path, "h".into()))
            .into_polled()
            .unwrap();
    let (_stop, stop) = tokio::sync::watch::channel(false);
    let error = crate::binding_reader::restore_reader(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        reader.as_mut(),
        "zsh@h",
        None,
        &stop,
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("record 0..11 has no matching fresh range or kept run"),
        "{error}"
    );
    assert_eq!(
        positions::load(&mut f.ctx.read_conn, "zsh@h")
            .await
            .unwrap(),
        before
    );
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, ids);
    let after: Value = sqlx::query_scalar("SELECT manifest FROM raw.materials WHERE id = $1")
        .bind(id)
        .fetch_one(&mut f.ctx.read_conn)
        .await
        .unwrap();
    assert_eq!(after, manifest);

    sqlx::query("UPDATE raw.materials SET manifest = $2 WHERE id = $1")
        .bind(id)
        .bind(original)
        .execute(&mut f.ctx.read_conn)
        .await
        .unwrap();
    crate::binding_reader::restore_reader(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        reader.as_mut(),
        "zsh@h",
        None,
        &stop,
    )
    .await
    .unwrap();
    assert_eq!(
        positions::load(&mut f.ctx.read_conn, "zsh@h")
            .await
            .unwrap(),
        before
    );
}

#[devkit::test]
async fn a_later_material_read_failure_rolls_back_the_entire_replay_sequence(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;first\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    std::fs::write(&path, ": 1:0;first\n: 2:0;second\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    let before = live_ids(&mut f.ctx.read_conn).await;
    assert_eq!(before.len(), 2);
    let parts: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM raw.materials ORDER BY part_index")
        .fetch_all(&mut f.ctx.read_conn)
        .await
        .unwrap();
    assert_eq!(parts.len(), 2);
    // The first part prepares normally. The next part cannot supply its
    // declared range, so none of the replacement reaches admission.
    sqlx::query("UPDATE raw.materials SET manifest=jsonb_set(manifest,'{records}','[[0,99999]]') WHERE id=$1")
        .bind(parts[1]).execute(&mut f.ctx.read_conn).await.unwrap();
    let error = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("record range exceeds material"),
        "{error}"
    );
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, before);
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        vec!["first", "second"]
    );
    let archived: i64 =
        sqlx::query_scalar("SELECT count(*) FROM audit.archived WHERE reason='replay'")
            .fetch_one(&mut f.ctx.read_conn)
            .await
            .unwrap();
    let operations: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.operations WHERE kind='replay'")
            .fetch_one(&mut f.ctx.read_conn)
            .await
            .unwrap();
    let completed: i64 = sqlx::query_scalar("SELECT count(*) FROM core.replayed_sequences")
        .fetch_one(&mut f.ctx.read_conn)
        .await
        .unwrap();
    assert_eq!((archived, operations, completed), (0, 1, 0));
}

#[devkit::test]
async fn aligned_rewrite_replay_uses_the_same_previous_carry_as_capture(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(
        &f.dir,
        ": 1700000000:0;duplicate\n: 1700000000:1;duplicate\n",
    );
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    std::fs::write(&path,"prefix-other\n: 1700000000:0;duplicate\n: 1700000000:1;duplicate\n: 1700000000:2;duplicate\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    let before:Vec<(String,Value,String,Vec<u8>)>=sqlx::query_as("SELECT e.source,e.payload,e.equivalence_key,e.record_hash FROM core.events e JOIN core.live_equivalence l ON l.event_id=e.id ORDER BY e.payload::text").fetch_all(&mut f.ctx.read_conn).await.unwrap();
    let seen = before
        .iter()
        .filter(|(_, payload, _, _)| payload["command"] == "duplicate")
        .map(|(_, payload, _, _)| payload["n"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(seen, vec![0, 1, 2]);
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert_eq!(report.sequences, 1);
    let after:Vec<(String,Value,String,Vec<u8>)>=sqlx::query_as("SELECT e.source,e.payload,e.equivalence_key,e.record_hash FROM core.events e JOIN core.live_equivalence l ON l.event_id=e.id ORDER BY e.payload::text").fetch_all(&mut f.ctx.read_conn).await.unwrap();
    assert_eq!(
        after, before,
        "rewriting the file continues the same parser stream without duplicating or renumbering old occurrences"
    );
}

#[devkit::test]
async fn an_unfinished_replay_refuses_changed_builds_before_archiving(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 100:0;one\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    let before = live_ids(&mut f.ctx.read_conn).await;
    sqlx::query("DELETE FROM core.replayed_sequences WHERE operation_id=$1")
        .bind(report.operation.0)
        .execute(&mut f.ctx.read_conn)
        .await
        .unwrap();
    sqlx::query("UPDATE core.operations SET scope=jsonb_set(scope,'{identity,build}','\"different-executable\"') WHERE id=$1").bind(report.operation.0).execute(&mut f.ctx.read_conn).await.unwrap();
    let error = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        Options {
            resume: Some(report.operation),
            ..options(Scope::default(), false)
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("replay_build_changed"));
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, before);
}

#[devkit::test]
async fn unavailable_parsers_leave_readings_live_and_persist_each_refusal(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 100:0;one\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    let before = live_ids(&mut f.ctx.read_conn).await;
    sqlx::query("UPDATE raw.materials SET parser='removed-parser',parser_version=7")
        .execute(&mut f.ctx.read_conn)
        .await
        .unwrap();
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert_eq!(report.sequences, 0);
    assert_eq!(report.refused.len(), 1);
    assert_eq!(report.refused[0]["reason"], json!("parser_unavailable"));
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, before);
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.replay_refusals WHERE operation_id=$1")
            .bind(report.operation.0)
            .fetch_one(&mut f.ctx.read_conn)
            .await
            .unwrap();
    assert_eq!(count, 1);
    assert_eq!(report.to_json(false, true)["partial"], json!(true));
}

struct ReplayParser {
    source: Box<dyn Source>,
    empty: bool,
}

impl Source for ReplayParser {
    fn spec(&self) -> &sinex_source_core::SourceSpec {
        self.source.spec()
    }

    fn drainer<'a>(
        &'a self,
        input: DrainInput<'a>,
    ) -> std::result::Result<
        Box<
            dyn Iterator<
                    Item = std::result::Result<
                        sinex_source_core::DrainOutput,
                        sinex_source_core::RecordError,
                    >,
                > + Send
                + 'a,
        >,
        sinex_source_core::RecordError,
    > {
        let chunks = self.source.drainer(input)?;
        Ok(Box::new(chunks.map(move |chunk| {
            let mut chunk = chunk?;
            for outcome in &mut chunk.outcomes {
                if let RecordOutcome::Events { location, events } = outcome {
                    if self.empty {
                        events.clear();
                    } else if let Some(location) =
                        location.filter(|location| location.record_offset == 0)
                    {
                        *outcome = RecordOutcome::Failure {
                            location,
                            reason: "synthetic parser failure".into(),
                        };
                    }
                }
            }
            Ok(chunk)
        })))
    }
}

async fn changed_parser(context: &mut ReaderContext, empty: bool) -> (SequenceReader, Value) {
    let (mut reader, scope) = preparation::reader(context).await;
    reader.parsers = reader
        .parsers
        .into_iter()
        .map(|parser| LocalReplaySource {
            source: Box::new(ReplayParser {
                source: parser.source,
                empty,
            }),
            host: parser.host,
        })
        .collect();
    (reader, scope)
}

async fn first_command_id(conn: &mut PgConnection) -> Uuid {
    let events = sinex_store::derivations::InputStream::Admissions
        .page(
            conn,
            &["command.imported".into()],
            Default::default(),
            2,
            i64::MAX,
        )
        .await
        .unwrap();
    events
        .into_iter()
        .find(|row| row.event.payload["command"] == "first")
        .unwrap()
        .event
        .id
        .0
}

#[devkit::test]
async fn a_record_that_fails_on_replay_keeps_its_old_reading(db: devkit::pg::TestDatabase) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;first\n: 2:0;second\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    let before = live_ids(&mut f.ctx.read_conn).await;
    let first = first_command_id(&mut f.ctx.read_conn).await;
    let second = *before.iter().find(|id| **id != first).unwrap();
    let (reader, scope) = changed_parser(&mut f.ctx, false).await;
    let read = reader
        .accept_and_replace(
            &mut f.ctx.read_conn,
            &f.ctx.writer,
            "test".into(),
            scope,
            false,
        )
        .await
        .unwrap();
    assert_eq!(read.failures, 1);
    assert_eq!(read.archived, 1);
    let after = live_ids(&mut f.ctx.read_conn).await;
    assert!(
        after.contains(&first),
        "the failed record keeps its prior reading"
    );
    assert!(
        !after.contains(&second),
        "the successful record gets a new reading"
    );
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        vec!["first", "second"]
    );
}

#[devkit::test]
async fn a_material_that_yields_nothing_keeps_its_readings(db: devkit::pg::TestDatabase) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;first\n: 2:0;second\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    let before = live_ids(&mut f.ctx.read_conn).await;
    let (reader, scope) = changed_parser(&mut f.ctx, true).await;
    let materials: Vec<_> = reader.in_scope.iter().copied().map(MaterialId).collect();
    let read = reader
        .accept_and_replace(
            &mut f.ctx.read_conn,
            &f.ctx.writer,
            "test".into(),
            scope,
            false,
        )
        .await
        .unwrap();
    assert_eq!(read.materials_without_events, materials);
    assert_eq!(read.archived, 0);
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, before);
    let answer = Report {
        materials_without_events: read.materials_without_events,
        ..Report::default()
    }
    .to_json(false, false);
    assert_eq!(answer["materials_without_events"], json!(materials));
}

#[devkit::test]
async fn undo_after_a_partly_failed_replay_restores_the_prior_readings(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;first\n: 2:0;second\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    let before = live_ids(&mut f.ctx.read_conn).await;
    let first = first_command_id(&mut f.ctx.read_conn).await;
    let second = *before.iter().find(|id| **id != first).unwrap();
    let (reader, scope) = changed_parser(&mut f.ctx, false).await;
    let operation = reader.operation;
    reader
        .accept_and_replace(
            &mut f.ctx.read_conn,
            &f.ctx.writer,
            "test".into(),
            scope,
            false,
        )
        .await
        .unwrap();
    let replaced = live_ids(&mut f.ctx.read_conn).await;
    assert!(replaced.contains(&first));
    assert!(!replaced.contains(&second));
    let undone = crate::lifecycle::run(
        &mut f.ctx.read_conn,
        &f.ctx.writer,
        sinex_model::lifecycle::Act::Undo,
        "test",
        sinex_model::lifecycle::Scope::Operation { operation },
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(undone, crate::lifecycle::Answer::Done(_)),
        "{undone:?}"
    );
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, before);
    assert_eq!(
        live_commands(&mut f.ctx.read_conn).await,
        vec!["first", "second"]
    );
}

/// A live reading by its place, without IDs, positions and reading times.
type Placed = (i64, String, Option<String>, Value, String, Option<i64>);

async fn placed(conn: &mut PgConnection) -> (Vec<Placed>, Vec<(i64, String)>) {
    let readings = sqlx::query_as(
        "SELECT e.record_offset, e.event_type, e.equivalence_key,
                e.payload, e.class, extract(epoch FROM e.ts_orig)::bigint
         FROM (SELECT event_id FROM core.live_locations
               UNION SELECT event_id FROM core.live_equivalence) l
         JOIN core.events e ON e.id = l.event_id ORDER BY e.record_offset",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    // A replay reads a failed record again and records that it still fails.
    let failures =
        sqlx::query_as("SELECT DISTINCT record_offset, reason FROM raw.failures ORDER BY 1")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    (readings, failures)
}

/// Reading stored bytes again with a parser that says something else about
/// every record gives what a new store reads with that parser alone.
#[devkit::test]
async fn a_replay_under_a_changed_parser_equals_a_new_store_read_with_it(
    db: devkit::pg::TestDatabase,
) {
    // The host is part of every payload and key.
    let changed = || zsh::source("renamed".into());
    let bytes = b": 1:0;first\n: 2:0;bad \xff\xfe bytes\n: 3:0;second\n: 3:0;second\n";
    let write = |dir: &Path| {
        std::fs::create_dir_all(dir).unwrap();
        let path = dir.join("zsh_history");
        std::fs::write(&path, bytes).unwrap();
        path
    };

    let mut replayed = fixture(db).await;
    let path = write(&replayed.dir);
    ingest(&mut replayed.ctx, &path, &mut AppendState::default()).await;
    let before = placed(&mut replayed.ctx.read_conn).await;
    let (mut reader, scope) = preparation::reader(&mut replayed.ctx).await;
    reader.parsers = vec![LocalReplaySource {
        source: Box::new(changed()),
        host: Some("h".into()),
    }];
    reader
        .accept_and_replace(
            &mut replayed.ctx.read_conn,
            &replayed.ctx.writer,
            "t".into(),
            scope,
            false,
        )
        .await
        .unwrap();

    let mut clean = fixture(devkit::pg::test_database().unwrap()).await;
    let driver = zsh::SPEC
        .framer
        .append_driver(write(&clean.dir), "h".into());
    let mut state = AppendState::default();
    ingest_as(&mut clean.ctx, &changed(), |cursor| {
        driver
            .poll(sinex_model::Timestamp::now, cursor, &mut state)
            .unwrap()
    })
    .await;

    let after = placed(&mut replayed.ctx.read_conn).await;
    assert_eq!(after, placed(&mut clean.ctx.read_conn).await);
    assert_eq!((after.0.len(), after.1.len()), (3, 1));
    for (old, new) in before.0.iter().zip(&after.0) {
        assert_eq!(old.0, new.0);
        assert!(old.2 != new.2 && old.3 != new.3, "{old:?} {new:?}");
    }
}

/// Two runs resuming one operation can both read a sequence as unfinished;
/// the writer replaces it once, and the later run leaves the earlier run's
/// readings live.
#[devkit::test]
async fn two_runs_of_one_operation_replace_a_sequence_once(db: devkit::pg::TestDatabase) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;first\n: 2:0;second\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    let (first, scope) = preparation::reader(&mut f.ctx).await;
    let operation = first.operation;
    let (mut second, _) = preparation::reader(&mut f.ctx).await;
    second.operation = operation;
    let read = first
        .accept_and_replace(
            &mut f.ctx.read_conn,
            &f.ctx.writer,
            "t".into(),
            scope.clone(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(read.archived, 2);
    let live = live_ids(&mut f.ctx.read_conn).await;
    let read = second
        .accept_and_replace(
            &mut f.ctx.read_conn,
            &f.ctx.writer,
            "t".into(),
            scope,
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        read.archived, 0,
        "the second run replaced the sequence again"
    );
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, live);
}

/// Detach the parts after the first from their predecessors, or point them
/// all at the first part, past the immutable-row guards a fixture skips.
async fn relink(conn: &mut PgConnection, to_first: bool) {
    sqlx::raw_sql(&format!(
        "SET session_replication_role = replica;
         UPDATE raw.materials m SET previous_part_id = {}
           WHERE m.previous_part_id IS NOT NULL;
         SET session_replication_role = origin;",
        if to_first {
            "(SELECT id FROM raw.materials WHERE previous_part_id IS NULL ORDER BY id LIMIT 1)"
        } else {
            "NULL"
        }
    ))
    .execute(conn)
    .await
    .unwrap();
}

/// A replay of several sequences reports each sequence's changes: the
/// readings an earlier sequence archived are not the later one's removals.
#[devkit::test]
async fn a_replay_of_two_sequences_reports_no_spurious_removals(db: devkit::pg::TestDatabase) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;ls\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    std::fs::write(&path, ": 1:0;ls\n: 2:0;make\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    relink(&mut f.ctx.read_conn, false).await;
    for compare in [true, false] {
        let report = run(
            &mut f.ctx.read_conn,
            &f.ctx.blobs,
            &f.ctx.writer,
            options(whole_binding(), compare),
        )
        .await
        .unwrap();
        assert_eq!(report.sequences, 2);
        assert_eq!(
            report.diff,
            replay::Diff {
                unchanged: 2,
                ..Default::default()
            }
        );
    }
}

/// Where a part has two successors, each branch is replayed; none is
/// silently left with its old readings.
#[devkit::test]
async fn a_replay_reads_every_branch_of_a_forked_lineage(db: devkit::pg::TestDatabase) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;ls\n");
    let mut state = AppendState::default();
    ingest(&mut f.ctx, &path, &mut state).await;
    std::fs::write(&path, ": 1:0;ls\n: 2:0;make\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    std::fs::write(&path, ": 1:0;ls\n: 2:0;make\n: 3:0;pwd\n").unwrap();
    ingest(&mut f.ctx, &path, &mut state).await;
    relink(&mut f.ctx.read_conn, true).await;
    let compared = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), true),
    )
    .await
    .unwrap();
    assert_eq!((compared.materials, compared.archived), (3, 3));
}

/// A producer's material replays here as the built-in source its frame named;
/// one sent as a source the daemon cannot read needs its producer.
#[devkit::test]
async fn a_producer_material_of_a_built_in_source_replays_locally(db: devkit::pg::TestDatabase) {
    let mut f = fixture(db).await;
    let path = history(&f.dir, ": 1:0;ls\n: 2:0;make\n");
    ingest(&mut f.ctx, &path, &mut AppendState::default()).await;
    sqlx::query(
        "INSERT INTO core.ingress_frames (producer, frame, material_id, outcome, source_name)
         SELECT 'session', 'material-' || id, id, '{}', 'outside.history' FROM raw.materials",
    )
    .execute(&mut f.ctx.read_conn)
    .await
    .unwrap();
    let refused = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert_eq!(refused.admitted, 0);
    assert_eq!(refused.refused.len(), 1);
    assert_eq!(refused.refused[0]["reason"], "producer_required");

    sqlx::query("UPDATE core.ingress_frames SET source_name = $1")
        .bind(zsh::SPEC.name)
        .execute(&mut f.ctx.read_conn)
        .await
        .unwrap();
    let report = run(
        &mut f.ctx.read_conn,
        &f.ctx.blobs,
        &f.ctx.writer,
        options(whole_binding(), false),
    )
    .await
    .unwrap();
    assert!(report.refused.is_empty(), "{:?}", report.refused);
    assert_eq!((report.archived, report.admitted), (2, 2));
    assert_eq!(live_commands(&mut f.ctx.read_conn).await, ["ls", "make"]);
}
