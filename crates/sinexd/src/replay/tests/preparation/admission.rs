//! One closed-loop live producer against an idle writer and a split replay.
//! Prepare both inputs before timing. No artificial pause in the writer.
use super::*;
use sinex_model::Batch;
use std::time::Duration;

#[devkit::test]
async fn paired_live_admission_during_split_replay(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let text: String = (0..256)
        .map(|i| format!(": {i}:0;original-{i}\n"))
        .collect();
    paired(db, Part::Zsh(history(dir.path(), &text))).await;
}

#[devkit::test]
async fn paired_live_admission_during_atuin_replay(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let (sqlite, driver) = sqlite_history(dir.path());
    sqlite.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(3) UNION ALL SELECT i+1 FROM n WHERE i<256)
         INSERT INTO history SELECT 'id-'||i, i, 123, 0, 'original-'||i, '/synthetic', 's', 'h' FROM n"
    ).unwrap();
    drop(sqlite);
    paired(db, Part::Atuin(driver.path)).await;
}

#[devkit::test]
#[ignore = "requires a private copy of one complete zsh history part"]
async fn paired_live_admission_on_copied_part(db: devkit::pg::TestDatabase) {
    let copy = tempfile::tempdir().unwrap();
    let path = copy.path().join("zsh_history");
    std::fs::copy(private_fixture().join("zsh_history"), &path).unwrap();
    paired(db, Part::Zsh(path)).await;
}

#[devkit::test]
#[ignore = "requires a private standalone SQLite backup of Atuin history"]
async fn paired_live_admission_on_copied_atuin(db: devkit::pg::TestDatabase) {
    let dir = private_fixture();
    for file in ["history.db-wal", "history.db-journal"] {
        assert!(
            !dir.join(file).try_exists().unwrap(),
            "supply a standalone SQLite backup"
        );
    }
    let copy = tempfile::tempdir().unwrap();
    let path = copy.path().join("history.db");
    std::fs::copy(dir.join("history.db"), &path).unwrap();
    paired(db, Part::Atuin(path)).await;
}

fn private_fixture() -> PathBuf {
    PathBuf::from(
        std::env::var_os("SINEX_TEST_HISTORY_DIR").expect("supply a private fixture directory"),
    )
}

enum Part {
    Zsh(PathBuf),
    Atuin(PathBuf),
}

impl Part {
    async fn stage(&self, context: &mut ReaderContext) -> usize {
        match self {
            Self::Zsh(path) => {
                let driver = zsh::SPEC.framer.append_driver(path.clone(), "h".into());
                let mut state = AppendState::default();
                ingest_as(context, &zsh::source("h".into()), |cursor| {
                    driver
                        .poll(sinex_model::Timestamp::now, cursor, &mut state)
                        .unwrap()
                })
                .await
            }
            Self::Atuin(path) => {
                let driver = atuin::TABLE.at(path.clone(), "h".into());
                let mut state = RowState::default();
                ingest_as(context, &atuin::source(), |cursor| {
                    driver
                        .poll(sinex_model::Timestamp::now, cursor, &mut state)
                        .unwrap()
                })
                .await
            }
        }
    }
}

const SAMPLES: usize = 100;

fn live_batches(context: &ReaderContext, dir: &Path) -> Vec<Batch> {
    let text: String = (0..SAMPLES)
        .map(|i| format!(": {i}:0;live-{i}\n"))
        .collect();
    let path = history(&dir.join("live"), &text);
    let acquired = zsh::SPEC
        .framer
        .append_driver(path, "probe".into())
        .poll(
            sinex_model::Timestamp::now,
            &Value::Null,
            &mut AppendState::default(),
        )
        .unwrap();
    let batches = drivers::batches(
        &zsh::source("probe".into()),
        "live@probe",
        RunId::new(),
        acquired,
        Value::Null,
        &Sink(context.blobs.clone()),
        Limits {
            max_events: 1,
            ..Limits::default()
        },
    )
    .unwrap();
    assert_eq!(batches.len(), SAMPLES);
    assert!(batches.iter().all(|b| b.event_count() == 1));
    batches
}

async fn live(writer: &WriterHandle, batches: Vec<Batch>) -> (Vec<Uuid>, f64) {
    let mut ids = Vec::new();
    let mut samples = Vec::new();
    for batch in batches {
        let outcome = writer.submit(Priority::Live, batch).await.unwrap();
        assert_eq!(outcome.admitted_ids.len(), 1);
        ids.push(outcome.admitted_ids[0].0);
        samples.push(outcome.timings["queue"] + outcome.timings["service"]);
    }
    samples.sort_unstable();
    let p99 = samples[(99 * samples.len()).div_ceil(100) - 1];
    (ids, p99.as_secs_f64() * 1000.)
}

async fn paired(db: devkit::pg::TestDatabase, part: Part) {
    let dir = tempfile::tempdir().unwrap();
    let mut control = open_context(&db, dir.path()).await;
    let records = part.stage(&mut control).await;
    let readings = live_ids(&mut control.read_conn).await.len();
    // Request enough explicit turns to keep the live stream inside replay.
    // Key groups can still coalesce cuts. Verify the actual overlap below.
    let limit = readings / (SAMPLES + 1);
    assert!(limit > 0, "need more records than live submissions");
    let scope = Scope {
        batch_events: Some(limit as u64),
        ..whole_binding()
    };
    let (reader, _) = reader_for(&mut control, scope.clone()).await;
    assert_eq!(reader.sequence.len(), 1);
    let digest = reader.sequence[0].blob.clone();
    let bytes = reader.sequence[0].length;
    let parser = reader.sequence[0].parser.clone().unwrap();
    // Atuin stores framed rows from a committed view, not the database file.
    if let Part::Zsh(path) = &part {
        assert_eq!(bytes as u64, path.metadata().unwrap().len());
    }
    drop(reader);
    let (_, idle) = live(&control.writer, live_batches(&control, dir.path())).await;
    control.close().await.unwrap();

    let db = devkit::pg::test_database().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut context = open_context(&db, dir.path()).await;
    assert_eq!(part.stage(&mut context).await, records);
    let batches = live_batches(&context, dir.path());
    let (reader, saved) = reader_for(&mut context, scope).await;
    assert_eq!(reader.sequence.len(), 1);
    assert_eq!(reader.sequence[0].blob, digest);
    let Replacement {
        mut plan,
        operation,
        root,
        ..
    } = reader.prepare(&mut context.read_conn, None).await.unwrap();
    let writer = &context.writer;
    writer
        .record_replay(operation, "t".into(), saved, vec![], None)
        .await
        .unwrap();
    let (send, wait) = oneshot::channel();
    let started = Mutex::new(Some(send));
    let check: crate::writer::AdmissionCheck = std::sync::Arc::new(move || {
        if let Some(send) = started.lock().unwrap().take() {
            send.send(()).unwrap();
        }
        Ok(())
    });
    let replaying = async {
        let mut holds = Vec::<(Duration, u64)>::new();
        let mut unchanged = 0;
        // An explicit event limit means one prepared group per turn.
        while let Some(batches) = plan.next(1).unwrap() {
            assert_eq!(batches.counts().1, 0, "replay rejected an input record");
            let bytes = batches.bytes();
            let (outcomes, diff) = writer
                .replay(ReplaySequence {
                    operation,
                    root,
                    actor: "t".into(),
                    batches,
                    mode: crate::writer::ReplayMode::Apply,
                    check: check.clone(),
                })
                .await
                .unwrap();
            holds.push((outcomes[0].timings["replay_transaction"], bytes));
            unchanged += diff.unchanged;
        }
        assert_eq!(unchanged, readings);
        holds
    };
    let (holds, (ids, concurrent)) = tokio::join!(replaying, async {
        wait.await.unwrap();
        live(writer, batches).await
    });
    let span = sqlx::query!(
        r#"SELECT min(commit_seq) AS "first!", max(commit_seq) AS "last!", count(*) AS "readings!"
           FROM core.events WHERE run_id=$1 AND material_id=$2"#,
        operation.0,
        root
    )
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(span.readings as usize, readings);
    let between = sqlx::query_scalar!(
        r#"SELECT count(*) AS "count!" FROM core.events
           WHERE id=ANY($1) AND commit_seq > $2 AND commit_seq < $3"#,
        &ids,
        span.first,
        span.last
    )
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert!(holds.len() > 1);
    assert_eq!(
        between as usize, SAMPLES,
        "incomplete overlap invalidates the pair"
    );
    assert_eq!(
        live_ids(&mut context.read_conn).await.len(),
        readings + SAMPLES
    );
    context.close().await.unwrap();
    let (longest, held_bytes) = holds.iter().max().unwrap();
    eprintln!(
        "{}",
        json!({
            "split_replay": {
                "parser": parser, "part": digest, "bytes": bytes, "records": records, "readings": readings,
                "batch_events": limit, "transactions": holds.len(),
                "longest_hold_ms": longest.as_secs_f64() * 1000., "longest_hold_bytes": held_bytes,
            },
            "live_capture": {
                "batches": between, "events_per_batch": 1,
                "submission_to_commit_p99_ms": {"idle": idle, "during_replay": concurrent},
            }
        })
    );
}
