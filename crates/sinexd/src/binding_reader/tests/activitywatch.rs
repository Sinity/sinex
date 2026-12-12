use super::*;
use crate::derivation_runner::DerivationRunner;
use sinex_model::time_settings::TimeSettings;
use sinex_source_core::drain::RecordRead;
use sinex_sources::sources::activitywatch;
use sinex_store::query::{self, Page};
use sqlx::Connection;
use std::path::Path;

const START: i64 = 1_704_077_998; // Two seconds before the logical day starts.
const BUCKET: &str = "aw-watcher-window_synthetic";

fn sqlite(path: &Path, rows: &[i64]) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE buckets (id INTEGER PRIMARY KEY, name TEXT, type TEXT);
         INSERT INTO buckets VALUES (1, '{BUCKET}', 'currentwindow');
         CREATE TABLE events (id INTEGER PRIMARY KEY, bucketrow INTEGER,
                              starttime INTEGER, endtime INTEGER, data TEXT);"
    ))
    .unwrap();
    for &row in rows {
        let start = START + 2 * (row - 1);
        let title = if row == 1 {
            "⠋ synthetic"
        } else {
            "⠙ synthetic"
        };
        conn.execute(
            "INSERT INTO events VALUES (?1, 1, ?2, ?3, ?4)",
            rusqlite::params![
                row,
                start * 1_000_000_000,
                (start + 2) * 1_000_000_000,
                json!({"app":"kitty","title":title}).to_string(),
            ],
        )
        .unwrap();
    }
    conn
}

async fn capture(ctx: &mut ReaderContext, binding: &Binding) {
    // A restart causes a complete pass over the same committed reader state.
    let reader = BindingReader::new(&activitywatch::FORMAT, binding.clone()).unwrap();
    let (_stop, stop) = watch::channel(false);
    let results = read(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        &Sink(ctx.blobs.clone()),
        &mut [reader],
        &mut Rounds::default(),
        stop,
        Access::default(),
        stage::ReadMode::ToEnd,
        &mut |_, _| {},
    )
    .await;
    for (_, report) in results {
        report.unwrap();
    }
}

async fn query_rows(ctx: &mut ReaderContext, selection: &str) -> Vec<Value> {
    query::run(
        &mut ctx.read_conn,
        selection,
        None,
        &sinex_query::Context::utc(jiff::Timestamp::UNIX_EPOCH),
        &Page::default(),
    )
    .await
    .unwrap()
    .rows
}

async fn spans(ctx: &mut ReaderContext) -> Vec<Value> {
    query_rows(
        ctx,
        "events where event_type = window.span | sort by when | fields id, parents, payload",
    )
    .await
}

async fn windows(ctx: &mut ReaderContext) -> Vec<Value> {
    query_rows(
        ctx,
        "events where event_type = window.row | sort by when | fields id, material, offset, payload",
    )
    .await
}

fn interval(span: &Value) -> (i128, i128, u64, &str) {
    let when = |field: &str| {
        serde_json::from_value::<sinex_model::Timestamp>(span["payload"][field].clone())
            .unwrap()
            .unix_ns()
            / 1_000_000_000
    };
    (
        when("started_at"),
        when("ended_at"),
        span["payload"]["merged"].as_u64().unwrap(),
        span["payload"]["title"].as_str().unwrap(),
    )
}

async fn settle(runner: &mut DerivationRunner) {
    while runner.pass().await.unwrap() > 0 {}
}

async fn fixture(
    db: &devkit::pg::TestDatabase,
    directory: &Path,
) -> (ReaderContext, DerivationRunner) {
    let url = db.url(None);
    let settings = TimeSettings::new("Europe/Warsaw", 4, 0).unwrap();
    let mut ctx = ReaderContext::open(&url, &directory.join("sinex"), settings.clone())
        .await
        .unwrap();
    query::set_grants(&mut ctx.read_conn, "guarded")
        .await
        .unwrap();
    let runner = DerivationRunner::start_for_test(
        PgConnection::connect(&url).await.unwrap(),
        ctx.writer.clone(),
        vec![Arc::new(sinex_derivations::activitywatch::Windows)],
        vec![],
        "synthetic",
        settings,
        "activitywatch-test",
    )
    .await
    .unwrap();
    (ctx, runner)
}

async fn check_removal(
    db: devkit::pg::TestDatabase,
    deleted: i64,
    expected: (i128, i128, u64, &str),
) {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, mut runner) = fixture(&db, dir.path()).await;
    let path = dir.path().join("incremental.db");
    let aw = sqlite(&path, &[1, 2]);
    let binding = Binding::of(&activitywatch::SPEC, &path, Settings::new("synthetic"));
    capture(&mut ctx, &binding).await;
    settle(&mut runner).await;
    let original = spans(&mut ctx).await;
    assert_eq!(original.len(), 1);
    assert_eq!(
        interval(&original[0]),
        (START.into(), (START + 4).into(), 2, "synthetic")
    );
    let before = windows(&mut ctx).await;
    assert_eq!(before.len(), 2);
    for row in &before {
        assert!(
            original[0]["parents"]
                .as_array()
                .unwrap()
                .contains(&row["id"])
        );
    }

    aw.execute(
        "UPDATE events SET endtime = ?1 WHERE id = 2",
        [(START + 5) * 1_000_000_000],
    )
    .unwrap();
    capture(&mut ctx, &binding).await;
    settle(&mut runner).await;
    let extended = spans(&mut ctx).await;
    assert_eq!(extended.len(), 1);
    assert_eq!(
        interval(&extended[0]),
        (START.into(), (START + 5).into(), 2, "synthetic")
    );

    if deleted == 2 {
        let chunks: Vec<String> = sqlx::query_scalar("SELECT show_chunks('core.events')::text")
            .fetch_all(&mut ctx.read_conn)
            .await
            .unwrap();
        assert!(!chunks.is_empty());
        for chunk in chunks {
            sqlx::query("SELECT compress_chunk($1::regclass)")
                .bind(chunk)
                .execute(&mut ctx.read_conn)
                .await
                .unwrap();
        }
    }
    aw.execute("DELETE FROM events WHERE id = ?1", [deleted])
        .unwrap();
    capture(&mut ctx, &binding).await;
    settle(&mut runner).await;
    let incremental = spans(&mut ctx).await;
    assert_eq!(incremental.len(), 1);
    assert_eq!(interval(&incremental[0]), expected);
    let (marker, digest): (uuid::Uuid, String) = sqlx::query_as(
        "SELECT id, blob FROM raw.materials WHERE parser = 'activitywatch-events'
         ORDER BY part_index DESC LIMIT 1",
    )
    .fetch_one(&mut ctx.read_conn)
    .await
    .unwrap();
    let opened = crate::material_access::open(
        &mut ctx.read_conn,
        &ctx.blobs,
        sinex_model::MaterialId(marker),
        None,
    )
    .await
    .unwrap();
    assert_eq!(opened.reference.manifest.records, Some(Vec::new()));
    assert_eq!(opened.reference.manifest.detail("full_pass"), &json!(true));
    let mut bytes = vec![0; opened.body.length() as usize];
    opened.body.read_exact_at(0, &mut bytes).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["_full_pass"]["missing_rowids"],
        json!([deleted])
    );
    let removed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events WHERE event_type='window.row'
         AND record_state='removed' AND payload->>'row' = $1",
    )
    .bind(deleted.to_string())
    .fetch_one(&mut ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(removed, 1);

    let report = crate::replay::run(
        &mut ctx.read_conn,
        &ctx.blobs,
        &ctx.writer,
        crate::replay::Options {
            scope: crate::replay::Scope {
                binding: Some(binding.name.clone()),
                ..Default::default()
            },
            compare: false,
            resume: None,
            actor: "synthetic".into(),
            unlock: None,
        },
    )
    .await
    .unwrap();
    assert!(report.refused.is_empty(), "{:?}", report.refused);
    settle(&mut runner).await;
    let replayed = spans(&mut ctx).await;
    assert_eq!(replayed.len(), 1);
    assert_eq!(interval(&replayed[0]), expected);
    let stored: String = sqlx::query_scalar("SELECT blob FROM raw.materials WHERE id = $1")
        .bind(marker)
        .fetch_one(&mut ctx.read_conn)
        .await
        .unwrap();
    assert_eq!(stored, digest);

    let fresh_path = dir.path().join("fresh.db");
    let other = sqlite(&fresh_path, &[3 - deleted]);
    other
        .execute(
            "UPDATE events SET endtime = ?1 WHERE id = 2",
            [(START + 5) * 1_000_000_000],
        )
        .unwrap();
    let fresh_binding = Binding::of(
        &activitywatch::SPEC,
        &fresh_path,
        Settings::new("synthetic"),
    );
    capture(&mut ctx, &fresh_binding).await;
    settle(&mut runner).await;
    let both = spans(&mut ctx).await;
    assert_eq!(both.len(), 2);
    assert_ne!(
        both[0]["payload"]["database_generation"],
        both[1]["payload"]["database_generation"]
    );
    assert!(both.iter().all(|span| interval(span) == expected));
    assert!(
        both.iter()
            .all(|span| span["parents"].as_array().unwrap().len() == 1)
    );
    if deleted == 2 {
        let compressed = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM timescaledb_information.chunks
             WHERE hypertable_schema='core' AND hypertable_name='events' AND is_compressed)",
        )
        .fetch_one(&mut ctx.read_conn)
        .await
        .unwrap();
        assert!(compressed);
    }
    drop(runner);
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn windows_match_fresh_after_deleting_first_contributor(db: devkit::pg::TestDatabase) {
    check_removal(
        db,
        1,
        ((START + 2).into(), (START + 5).into(), 1, "synthetic"),
    )
    .await;
}

#[devkit::test]
async fn windows_match_fresh_after_deleting_last_contributor(db: devkit::pg::TestDatabase) {
    check_removal(db, 2, (START.into(), (START + 2).into(), 1, "synthetic")).await;
}

#[devkit::test]
async fn activitywatch_an_interposed_window_breaks_overlapping_readings(
    db: devkit::pg::TestDatabase,
) {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, mut runner) = fixture(&db, dir.path()).await;
    let path = dir.path().join("overlaps.db");
    let aw = sqlite(&path, &[1, 2, 3, 4]);
    for (row, from, until) in [(1, 0, 100), (2, 10, 11), (3, 50, 51), (4, 20, 21)] {
        aw.execute(
            "UPDATE events SET starttime = ?2, endtime = ?3 WHERE id = ?1",
            rusqlite::params![
                row,
                (START + from) * 1_000_000_000,
                (START + until) * 1_000_000_000
            ],
        )
        .unwrap();
    }
    aw.execute(
        "UPDATE events SET data = ?1 WHERE id = 4",
        [json!({"app":"browser","title":"interruption"}).to_string()],
    )
    .unwrap();
    let binding = Binding::of(&activitywatch::SPEC, &path, Settings::new("synthetic"));
    capture(&mut ctx, &binding).await;
    settle(&mut runner).await;
    assert_eq!(
        spans(&mut ctx)
            .await
            .iter()
            .map(interval)
            .collect::<Vec<_>>(),
        [
            (START.into(), (START + 100).into(), 2, "synthetic"),
            ((START + 20).into(), (START + 21).into(), 1, "interruption"),
            ((START + 50).into(), (START + 51).into(), 1, "synthetic"),
        ],
    );
    aw.execute("DELETE FROM events WHERE id = 4", []).unwrap();
    capture(&mut ctx, &binding).await;
    settle(&mut runner).await;
    let joined = spans(&mut ctx).await;
    assert_eq!(joined.len(), 1);
    assert_eq!(
        interval(&joined[0]),
        (START.into(), (START + 100).into(), 3, "synthetic")
    );
    assert_eq!(joined[0]["parents"].as_array().unwrap().len(), 3);
    drop(runner);
    ctx.close().await.unwrap();
}
