use super::*;
use crate::Result;
use crate::writer::{self, Priority, WriterHandle};
use serde_json::json;
use sinex_model::lifecycle::{Act, Scope};
use sinex_model::{
    Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
    RecordOutcome, RunId, Timestamp, event_types::CommandImported,
};
use sinex_store::lifecycle;
use std::sync::Arc;

/// The record of `command`, alone in material `n + 1`, started `n` seconds in.
fn imported(command: &str, n: u64) -> Event {
    Event::build(
        &CommandImported {
            command: command.into(),
            hostname: "h".into(),
            started_at: Some(Timestamp::from_unix_secs(1_700_000_000 + n as i64).unwrap()),
            header_elapsed: Some(0),
            paths: vec![],
            n: 0,
        },
        "zsh",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId(uuid::Uuid::from_u128(u128::from(n) + 1)),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        *blake3::hash(command.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

async fn api_batch(conn: &mut PgConnection, events: Vec<Event>) -> Batch {
    crate::fixture_materials::register(conn, &events)
        .await
        .unwrap();
    Batch {
        run: RunId::new(),
        kind: BatchKind::Api { actor: "t".into() },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    }
}

/// A read model for tests: records what it was fed, in its own table.
struct Counter;
impl ReadModel for Counter {
    fn name(&self) -> &'static str {
        "test.counter"
    }
    fn wants(&self, event_type: &str) -> bool {
        event_type == "command.imported"
    }
    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        _: i64,
        _: i64,
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for e in events.iter().filter(|e| self.wants(&e.row.event_type)) {
                sqlx::query("INSERT INTO test_counter (seq, command) VALUES ($1, $2)")
                    .bind(e.row.commit_seq)
                    .bind(e.row.payload["command"].as_str())
                    .execute(&mut *tx)
                    .await?;
            }
            Ok(())
        })
    }
}

async fn position(conn: &mut PgConnection, model: &dyn ReadModel) -> i64 {
    commit_log::consumer_position(conn, model.name())
        .await
        .unwrap()
}

async fn counted(conn: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM test_counter")
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn wait_until(conn: &mut PgConnection, n: i64) {
    for _ in 0..500 {
        if counted(conn).await >= n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the read model did not catch up to {n}");
}

async fn submit(conn: &mut PgConnection, handle: &WriterHandle, range: std::ops::Range<u64>) {
    for i in range {
        handle
            .submit(
                Priority::Live,
                api_batch(conn, vec![imported(&format!("c{i}"), i)]).await,
            )
            .await
            .unwrap();
    }
}

#[devkit::test]
async fn read_models_get_every_event_once_across_restarts(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let connection = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    let mut check = PgConnection::connect(&url).await.unwrap();
    // The primary key makes a second application of an event fail.
    sqlx::query("CREATE TABLE test_counter (seq bigint PRIMARY KEY, command text)")
        .execute(&mut check)
        .await
        .unwrap();
    let (handle, queues) = writer::channels();
    let (commits_tx, commits) = watch::channel(0);
    let writer = tokio::spawn(writer::run_notifying(
        url.clone(),
        connection,
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
        commits_tx,
    ));
    submit(&mut check, &handle, 0..3).await;

    let start_reader = |commits: watch::Receiver<u64>| {
        let url = url.clone();
        let (stop_tx, stop) = watch::channel(false);
        let task = tokio::spawn(async move {
            let reader = Reader::open(
                PgConnection::connect(&url).await.unwrap(),
                vec![Box::new(Counter)],
            )
            .await
            .unwrap();
            reader.run(commits, watch::channel(()).0, stop).await
        });
        (stop_tx, task)
    };

    let (stop, reader) = start_reader(commits.clone());
    wait_until(&mut check, 3).await;
    // Woken by commits, not by polling: a commit while it runs is picked up.
    submit(&mut check, &handle, 3..4).await;
    wait_until(&mut check, 4).await;
    stop.send(true).unwrap();
    reader.await.unwrap().unwrap();

    // Events committed while the reader is down are handled after it
    // restarts, and the earlier ones are not handled again.
    submit(&mut check, &handle, 4..6).await;
    let (stop, reader) = start_reader(commits.clone());
    wait_until(&mut check, 6).await;
    stop.send(true).unwrap();
    reader.await.unwrap().unwrap();

    // A power loss takes back the last pages, each with its position.
    sqlx::raw_sql(
        "BEGIN; DELETE FROM test_counter WHERE seq > 3;
         UPDATE core.consumer_positions SET commit_seq = 3 WHERE consumer = 'test.counter'; COMMIT",
    )
    .execute(&mut check)
    .await
    .unwrap();
    let (stop, reader) = start_reader(commits.clone());
    wait_until(&mut check, 6).await;
    stop.send(true).unwrap();
    reader.await.unwrap().unwrap();

    assert_eq!(counted(&mut check).await, 6);
    let position = commit_log::consumer_position(&mut check, "test.counter")
        .await
        .unwrap();
    assert_eq!(position, 6);
    drop(handle);
    writer.await.unwrap().unwrap();
}

#[devkit::test]
async fn tombstoned_events_never_reach_consumers(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    let secret = imported("secret", 0);
    let keep = imported("keep", 1);
    let tombstoned = secret.id;
    let keep_id = keep.id;
    let mut tx = connection.begin().await.unwrap();
    let batch = api_batch(&mut tx, vec![secret, keep]).await;
    tx.admit(&batch, &sinex_store::NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    for act in [Act::Archive, Act::Tombstone] {
        let scope = Scope::Events {
            events: vec![tombstoned],
            query: None,
        };
        let op = lifecycle::begin(&mut connection, act, "agent:test", scope)
            .await
            .unwrap();
        let ended = lifecycle::drive_on(
            &mut connection,
            &op,
            lifecycle::Progress::default(),
            64,
            &sinex_store::NoDerivations,
        )
        .await
        .unwrap();
        assert!(matches!(ended, lifecycle::Ended::Ok { .. }), "{ended:?}");
    }
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let page = commit_log::after_in_one_snapshot(&mut conn, 0, 10, i64::MAX, |_, _| true)
        .await
        .unwrap();
    let removed_at: i64 =
        sqlx::query_scalar("SELECT commit_seq FROM core.event_tombstones WHERE event_id=$1")
            .bind(tombstoned.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let latest = sinex_store::query::current_seq(&mut conn).await.unwrap();
    assert!(removed_at <= latest);
    assert_eq!(
        page.up_to,
        Some(latest),
        "the event reader covers the tombstone's lifecycle positions even though its removed payload is absent"
    );
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].row.id, keep_id.0);
    assert_eq!(
        page.events[0].row.payload,
        json!({"command": "keep", "hostname": "h", "started_at": "2023-11-14T22:13:21Z", "header_elapsed": 0, "n": 0})
    );
    let event = sinex_model::Event::try_from(page.events[0].row.clone()).unwrap();
    assert_eq!(event.event_type, "command.imported");
    assert!(event.location().is_some());
}

struct FailingSearch {
    fail: Arc<std::sync::atomic::AtomicBool>,
    rejected: tokio::sync::mpsc::UnboundedSender<()>,
}

impl ReadModel for FailingSearch {
    fn name(&self) -> &'static str {
        SearchText.name()
    }
    fn wants(&self, event_type: &str) -> bool {
        SearchText.wants(event_type)
    }
    fn initialize<'a>(&'a self, conn: &'a mut PgConnection) -> BoxFuture<'a, Result<()>> {
        SearchText.initialize(conn)
    }
    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        _: i64,
        _: i64,
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            SearchText.apply(events, 0, 0, tx).await?;
            if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
                self.rejected.send(()).unwrap();
                return Err(crate::Error::internal("stopped before saving position"));
            }
            Ok(())
        })
    }
}

fn embeddings(target: sinex_model::EventId) -> [Event; 2] {
    use sinex_model::event_types::embedding::{EmbeddingSpace, SuppliedEmbedding, TextEmbedding};
    let supplied = SuppliedEmbedding {
        target,
        input_record: format!("record:{target}"),
        input_hash: blake3::hash(b"neutral input").to_hex().to_string(),
        space: EmbeddingSpace {
            provider: "supplied".into(),
            model: "neutral".into(),
            revision: "1".into(),
            settings_hash: blake3::hash(b"settings").to_hex().to_string(),
            dimensions: 2,
        },
        vector: vec![1.0, 0.0],
        embedded_at: None,
    };
    let evidence = Event::build(
        &supplied,
        "fixture.supplied",
        Origin::Derived {
            parents: vec![target],
        },
        ReadingOrder(1),
        [1; 32],
        Class::Open,
    )
    .unwrap();
    let embedding = Event::build(
        &TextEmbedding {
            target,
            supplied: evidence.id,
            input_record: supplied.input_record,
            input_hash: supplied.input_hash,
            space: supplied.space,
            vector: supplied.vector,
            embedded_at: None,
        },
        "text.embeddings",
        Origin::Derived {
            parents: vec![evidence.id],
        },
        ReadingOrder(1),
        [2; 32],
        Class::Open,
    )
    .unwrap();
    [evidence, embedding]
}

async fn admit_one_at_a_time(
    conn: &mut sinex_store::AdmissionContext,
    events: impl IntoIterator<Item = Event>,
) {
    for event in events {
        let mut tx = conn.begin().await.unwrap();
        let batch = api_batch(&mut tx, vec![event]).await;
        tx.admit(&batch, &sinex_store::NoDerivations).await.unwrap();
        tx.commit().await.unwrap();
    }
}

#[devkit::test]
async fn healthy_model_reaches_the_second_page_while_search_retries(db: devkit::pg::TestDatabase) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let url = db.url(None);
    let mut conn = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    let target = imported("cargo test", 0);
    let target_id = target.id.0;
    let [supplied, embedding] = embeddings(target.id);
    let embedding_id = embedding.id.0;
    admit_one_at_a_time(&mut conn, [target, supplied, embedding]).await;

    // Force maintenance to read both pages from the log. Admission already
    // writes search rows and first-time vector initialization rebuilds.
    sqlx::query("DELETE FROM core.search_text")
        .execute(&mut conn)
        .await
        .unwrap();
    commit_log::set_consumer_position(&mut conn, EmbeddingVectors.name(), 0)
        .await
        .unwrap();
    let first =
        commit_log::after_in_one_snapshot(&mut conn, 0, 2, sinex_store::PAGE_BYTES, |_, _| true)
            .await
            .unwrap();
    assert_eq!(first.up_to, Some(2));
    assert!(first.events.iter().all(|e| e.row.id != embedding_id));

    let fail = Arc::new(AtomicBool::new(true));
    let (rejected, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    let start = || {
        let (stop_tx, stop) = watch::channel(false);
        let (completed, progress) = watch::channel(());
        let conn_url = url.clone();
        let fail = fail.clone();
        let rejected = rejected.clone();
        let commits = watch::channel(0);
        let task = tokio::spawn(async move {
            let (_commits_tx, commits_rx) = commits;
            let reader = Reader::open(
                PgConnection::connect(&conn_url).await.unwrap(),
                vec![
                    Box::new(FailingSearch { fail, rejected }),
                    Box::new(EmbeddingVectors),
                ],
            )
            .await
            .unwrap();
            reader.run_pages(commits_rx, completed, stop, 2).await
        });
        (stop_tx, progress, task)
    };
    let (stop, mut progress, reader) = start();
    tokio::time::timeout(Duration::from_secs(15), async {
        // The retry timer must wake the reader even though the writer is idle.
        attempts.recv().await.unwrap();
        attempts.recv().await.unwrap();
        while position(&mut conn, &EmbeddingVectors).await < 3 {
            progress.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(position(&mut conn, &SearchText).await, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.visible_search_text")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_as::<_, (uuid::Uuid, uuid::Uuid)>(
            "SELECT embedding_id, target_id FROM core.visible_embedding_vectors WHERE coverage='indexed'"
        ).fetch_all(&mut conn).await.unwrap(),
        vec![(embedding_id, target_id)]
    );

    fail.store(false, Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(15), async {
        while position(&mut conn, &SearchText).await < 3 {
            progress.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    stop.send(true).unwrap();
    reader.await.unwrap().unwrap();

    let later = imported("cargo check", 1);
    let later_id = later.id.0;
    let mut tx = conn.begin().await.unwrap();
    let batch = api_batch(&mut tx, vec![later]).await;
    tx.admit(&batch, &sinex_store::NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    let (stop, mut progress, reader) = start();
    tokio::time::timeout(Duration::from_secs(15), async {
        while position(&mut conn, &SearchText).await < 4
            || position(&mut conn, &EmbeddingVectors).await < 4
        {
            progress.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    stop.send(true).unwrap();
    reader.await.unwrap().unwrap();
    let mut expected = vec![target_id, later_id];
    expected.sort();
    assert_eq!(
        sqlx::query_scalar::<_, uuid::Uuid>(
            "SELECT event_id FROM core.visible_search_text ORDER BY event_id"
        )
        .fetch_all(&mut conn)
        .await
        .unwrap(),
        expected,
    );
}

#[devkit::test]
async fn a_held_vector_lock_leaves_search_free_to_read_the_next_page(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut conn = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    let target = imported("cargo test", 0);
    let [supplied, embedding] = embeddings(target.id);
    let embedding_id = embedding.id.0;
    let later = imported("cargo check", 1);
    let later_id = later.id.0;
    admit_one_at_a_time(&mut conn, [target, supplied, embedding, later]).await;
    sqlx::query("DELETE FROM core.search_text")
        .execute(&mut conn)
        .await
        .unwrap();
    commit_log::set_consumer_position(&mut conn, EmbeddingVectors.name(), 0)
        .await
        .unwrap();

    let mut locker = PgConnection::connect(&url).await.unwrap();
    let mut held = locker.begin().await.unwrap();
    sqlx::query("LOCK TABLE core.embedding_vectors IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *held)
        .await
        .unwrap();
    let (_commits, commits) = watch::channel(0);
    let (stop_tx, stop) = watch::channel(false);
    let (completed, mut progress) = watch::channel(());
    let reader = Reader::open(PgConnection::connect(&url).await.unwrap(), read_models())
        .await
        .unwrap();
    let reader = tokio::spawn(reader.run_pages(commits, completed, stop, 3));
    tokio::time::timeout(Duration::from_secs(15), async {
        while position(&mut conn, &SearchText).await < 4 {
            progress.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(position(&mut conn, &EmbeddingVectors).await, 0);
    let search: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM core.visible_search_text WHERE event_id=$1)",
    )
    .bind(later_id)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(search);

    held.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while position(&mut conn, &EmbeddingVectors).await < 4 {
            progress.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let indexed: Vec<uuid::Uuid> = sqlx::query_scalar(
        "SELECT embedding_id FROM core.visible_embedding_vectors WHERE coverage='indexed'",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(indexed, [embedding_id]);
    stop_tx.send(true).unwrap();
    reader.await.unwrap().unwrap();
}

struct BatchSizes(tokio::sync::mpsc::UnboundedSender<usize>);
impl ReadModel for BatchSizes {
    fn name(&self) -> &'static str {
        "test.batch_sizes"
    }
    fn wants(&self, _: &str) -> bool {
        true
    }
    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        _: i64,
        _: i64,
        _: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.0.send(events.len()).map_err(Error::from) })
    }
}

#[devkit::test]
async fn maintenance_batches_immediate_backlog_and_flushes_small_tail(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut conn = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    let batch = api_batch(&mut tx, (0..10_001).map(|n| imported("cargo", n)).collect()).await;
    tx.admit(&batch, &sinex_store::NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    drop(conn);
    let conn = PgConnection::connect(&url).await.unwrap();
    let (sender, mut batches) = tokio::sync::mpsc::unbounded_channel();
    let (_commits, commits) = watch::channel(0);
    let (stop_tx, stop) = watch::channel(false);
    let reader = Reader::open(conn, vec![Box::new(BatchSizes(sender))])
        .await
        .unwrap();
    let reader = tokio::spawn(reader.run(commits, watch::channel(()).0, stop));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(30), batches.recv())
            .await
            .unwrap(),
        Some(10_000)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(30), batches.recv())
            .await
            .unwrap(),
        Some(1)
    );
    stop_tx.send(true).unwrap();
    reader.await.unwrap().unwrap();
    let mut check = PgConnection::connect(&url).await.unwrap();
    assert_eq!(
        commit_log::consumer_position(&mut check, "test.batch_sizes")
            .await
            .unwrap(),
        10_001
    );
}

#[devkit::test]
async fn maintenance_byte_budget_accepts_oversized_first_event_and_commit_gaps(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sinex_store::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    // Random-looking bytes keep PostgreSQL from compressing the payload
    // below the byte budget before commit-log pagination measures it.
    let mut command = String::new();
    for n in 0u64..200_000 {
        command.push_str(blake3::hash(&n.to_le_bytes()).to_hex().as_str());
    }
    let batch = api_batch(&mut tx, vec![imported(&command, 0), imported("tail", 1)]).await;
    tx.admit(&batch, &sinex_store::NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    let first =
        commit_log::after_in_one_snapshot(&mut conn, 0, PAGE, sinex_store::PAGE_BYTES, |_, _| true)
            .await
            .unwrap();
    assert_eq!(first.events.len(), 1);
    assert_eq!(
        first.events[0].row.payload["command"].as_str(),
        Some(command.as_str())
    );
    let tail = commit_log::after_in_one_snapshot(
        &mut conn,
        first.up_to.unwrap(),
        PAGE,
        sinex_store::PAGE_BYTES,
        |_, _| true,
    )
    .await
    .unwrap();
    assert_eq!(tail.events.len(), 1);
    // Positions whose events are gone (tombstoned) are covered without events
    // by the page that reads the tombstone's own later position.
    sqlx::raw_sql(
        "SELECT set_config('sinex.tombstone_operation', gen_random_uuid()::text, false);
         DELETE FROM core.events;
         RESET sinex.tombstone_operation;
         UPDATE core.counters SET value = 3 WHERE name = 'commit_seq'",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let gap =
        commit_log::after_in_one_snapshot(&mut conn, 0, PAGE, sinex_store::PAGE_BYTES, |_, _| true)
            .await
            .unwrap();
    assert!(gap.events.is_empty());
    assert_eq!(gap.up_to, Some(3));
    apply_page(&mut conn, &SearchText, &gap.events, 0, 3)
        .await
        .unwrap();
    assert_eq!(
        commit_log::consumer_position(&mut conn, sinex_store::read_models::SEARCH_TEXT)
            .await
            .unwrap(),
        3
    );
}

mod search_memory;

/// Records the positions each model was applied through, in order.
struct Applies(
    &'static str,
    Arc<std::sync::Mutex<Vec<(&'static str, i64)>>>,
);
impl ReadModel for Applies {
    fn name(&self) -> &'static str {
        self.0
    }
    fn wants(&self, _: &str) -> bool {
        false
    }
    fn apply<'a>(
        &'a self,
        _: &'a [Committed],
        _: i64,
        up_to: i64,
        _: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        self.1.lock().unwrap().push((self.0, up_to));
        Box::pin(async { Ok(()) })
    }
}

/// A model rebuilding from the first position, one page at a time, does not
/// hold back a model already at the head: the first round serves both.
#[devkit::test]
async fn a_rebuilding_model_does_not_hold_back_one_at_the_head(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    for n in 0..4 {
        let mut tx = connection.begin().await.unwrap();
        let batch = api_batch(&mut tx, vec![imported(&format!("c{n}"), n)]).await;
        tx.admit(&batch, &sinex_store::NoDerivations).await.unwrap();
        tx.commit().await.unwrap();
    }
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let head = sinex_store::query::current_seq(&mut conn).await.unwrap();
    commit_log::set_consumer_position(&mut conn, "test.head", head - 1)
        .await
        .unwrap();
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let reader = Reader::open(
        conn,
        vec![
            Box::new(Applies("test.rebuild", log.clone())),
            Box::new(Applies("test.head", log.clone())),
        ],
    )
    .await
    .unwrap();
    let (_commits, commits) = watch::channel(0);
    let (stop_tx, stop) = watch::channel(false);
    let reader = tokio::spawn(reader.run_pages(commits, watch::channel(()).0, stop, 1));
    for _ in 0..500 {
        if log.lock().unwrap().contains(&("test.rebuild", head)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop_tx.send(true).unwrap();
    reader.await.unwrap().unwrap();
    let log = log.lock().unwrap().clone();
    assert!(log[0].0 == "test.rebuild" && log[0].1 < head, "{log:?}");
    assert_eq!(log[1], ("test.head", head), "{log:?}");
    assert!(log.contains(&("test.rebuild", head)), "{log:?}");
}
