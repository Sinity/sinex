//! The API against a real database and the real writer.
use crate::Result;
mod backups;
mod deadlines;
mod exact_payloads;
mod library;
mod material_only;
mod outside_analysis;
mod outside_library;
mod protocol;
mod query_examples;
mod sql_boundary;
mod surface;
mod versions;
use super::*;
use crate::writer;
use axum::body::Body;
use axum::http::Request as HttpRequest;
use http_body_util::BodyExt;
use sinex_model::event_types::CommandExecuted;
use sinex_model::{
    Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
    RecordOutcome, RunId, Timestamp,
};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;

const READ_CONNECTIONS: u32 = 4;
const READ: &str = "read-token";
const AGENT: &str = "agent-token";
const OPERATOR: &str = "operator-token";

struct World {
    _db: devkit::pg::TestDatabase,
    app: Router,
    commits: watch::Sender<u64>,
    /// Kept so the commit reader runs until the test ends.
    _stop: watch::Sender<bool>,
    read_model_task: Option<tokio::task::JoinHandle<Result<()>>>,
    read_models: watch::Sender<()>,
    writer: writer::WriterHandle,
    reads: sqlx::PgPool,
}

impl Drop for World {
    fn drop(&mut self) {
        self._stop.send_replace(true);
    }
}

fn command(text: &str, i: i64) -> Event {
    Event::build(
        &CommandExecuted {
            native_id: format!("n{i}"),
            command: text.into(),
            cwd: "/src/tide".into(),
            session: "s".into(),
            hostname: "kestrel".into(),
            started_at: Timestamp::from_unix_secs(1_789_372_800 + 60 * i).unwrap(),
            duration_ns: None,
            exit_code: Some(0),
            deleted_at: None,
            author: None,
            intent: None,
            shell: None,
            extra: Default::default(),
        },
        "terminal.atuin",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(text.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

async fn admit(w: &World, texts: &[&str], from: i64) {
    let events = texts
        .iter()
        .enumerate()
        .map(|(i, t)| command(t, from + i as i64))
        .collect();
    admit_events(w, events).await;
}

async fn submit_events(w: &World, events: Vec<Event>) -> i64 {
    submit_for_run(w, events, None).await
}

async fn submit_for_run(w: &World, events: Vec<Event>, run: Option<RunId>) -> i64 {
    crate::fixture_materials::register(&mut w.reads.acquire().await.unwrap(), &events)
        .await
        .unwrap();
    let mut pending = events;
    while !pending.is_empty() {
        let ids: std::collections::BTreeSet<_> = pending.iter().map(|event| event.id).collect();
        let (ready, remaining): (Vec<_>, Vec<_>) =
            pending.into_iter().partition(|event| match &event.origin {
                Origin::Record { .. } => true,
                Origin::Derived { parents } => parents.iter().all(|parent| !ids.contains(parent)),
            });
        assert!(
            !ready.is_empty(),
            "synthetic event graph has a dependency cycle"
        );
        w.writer
            .submit(
                writer::Priority::Live,
                Batch {
                    run: run.unwrap_or_default(),
                    kind: BatchKind::Api {
                        actor: "test".into(),
                    },
                    records: vec![RecordOutcome::Events {
                        location: None,
                        events: ready,
                    }],
                    archive: vec![],
                },
            )
            .await
            .unwrap();
        pending = remaining;
    }
    let seq = sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
        .await
        .unwrap();
    w.commits.send_replace(seq as u64);
    seq
}

async fn admit_events(w: &World, events: Vec<Event>) {
    let seq = submit_events(w, events).await;
    // The commit reader indexes the new events' text.
    loop {
        let indexed = sinex_store::commit_log::consumer_position(
            &mut w.reads.acquire().await.unwrap(),
            sinex_store::read_models::SEARCH_TEXT,
        )
        .await
        .unwrap();
        if indexed >= seq {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn world(db: devkit::pg::TestDatabase) -> World {
    world_with_config(db, Default::default()).await
}

async fn world_with_config(
    db: devkit::pg::TestDatabase,
    source_config: crate::binding_runner::Config,
) -> World {
    world_with_reads(
        db,
        source_config,
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
    )
    .await
}

/// A world whose read pool is built from `reads`.
async fn world_with_reads(
    db: devkit::pg::TestDatabase,
    source_config: crate::binding_runner::Config,
    reads: PgPoolOptions,
) -> World {
    world_with_api(db, source_config, reads, |_| {}).await
}

async fn world_with_api(
    db: devkit::pg::TestDatabase,
    source_config: crate::binding_runner::Config,
    reads: PgPoolOptions,
    configure: impl FnOnce(&mut Api),
) -> World {
    let url = db.url(None);
    let connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    let store = std::env::temp_dir().join(format!("sinexd-api-{}", uuid::Uuid::now_v7()));
    let blobs = sinex_store::Blobs::open(&store).unwrap();
    let mut connection = writer::claim(connection).await.unwrap();
    crate::catalog::install_built_in_sources(&mut connection)
        .await
        .unwrap();
    let exclusions = source_config
        .exclude
        .iter()
        .filter_map(|(name, exclusion)| {
            exclusion
                .as_ref()
                .map(|exclusion| (name.clone(), exclusion.reason.clone()))
        })
        .collect();
    sinex_store::registry::write_exclusions(&mut connection, &exclusions)
        .await
        .unwrap();
    let (handle, queues) = writer::channels();
    tokio::spawn(writer::run(
        url.clone(),
        connection,
        queues,
        Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    let reads = reads
        .connect_with(
            url.parse::<sqlx::postgres::PgConnectOptions>()
                .unwrap()
                .application_name("sinex.api"),
        )
        .await
        .unwrap();
    let (stop, stopped) = watch::channel(false);
    let (commits, rx) = watch::channel(0u64);
    let (read_models_tx, read_models) = watch::channel(());
    let mut api = Api {
        changes: Some((rx.clone(), read_models.clone())),
        backup_copy: Default::default(),
        backup_producers: None,
        source_config: Arc::new(source_config),
        source_status: Default::default(),
        sampler: Default::default(),
        running_stages: Default::default(),
        sql_cursors: Default::default(),
        stop: stopped.clone(),
        reads: reads.clone(),
        writer: Some(handle.clone()),
        blobs,
        zone: jiff::tz::TimeZone::get("UTC").unwrap(),
        day_start: jiff::civil::Time::constant(4, 0, 0, 0),
        derivations: crate::derivation_runner::Catalog::new(&Default::default()).unwrap(),
        agent_grants: vec![],
        unlock: Default::default(),
        host: "h".into(),
        library_roots: Vec::new(),
        library_cache: store.join("library-cache"),
    };
    configure(&mut api);
    let read_model_task =
        start_read_models(&url, rx.clone(), read_models_tx.clone(), stopped).await;
    let tokens = Tokens::new(Some(READ.into()), Some(AGENT.into()), Some(OPERATOR.into()));
    World {
        _db: db,
        app: router(
            api.clone(),
            Arc::new(operation_table(api)),
            tokens,
            rx,
            read_models,
        ),
        commits,
        _stop: stop,
        read_model_task: Some(read_model_task),
        read_models: read_models_tx,
        writer: handle,
        reads,
    }
}

async fn start_read_models(
    url: &str,
    commits: watch::Receiver<u64>,
    completed: watch::Sender<()>,
    stop: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<Result<()>> {
    let conn = <sqlx::PgConnection as sqlx::Connection>::connect(url)
        .await
        .unwrap();
    let reader = crate::commit_reader::Reader::open(conn, crate::commit_reader::read_models())
        .await
        .unwrap();
    tokio::spawn(reader.run(commits, completed, stop))
}

/// Exercise the declared route and its real authentication. The functional
/// fixtures do not depend on the latency budget of the host running them.
async fn declared(
    w: &World,
    token: Option<&str>,
    mut request: command_surface::RunnableRequest,
) -> (StatusCode, Value) {
    request.deadline = command_surface::Deadline::None;
    let route = sinex_commands::declarations()
        .spec_named(&request.operation)
        .and_then(|spec| spec.http_route.as_deref())
        .unwrap_or_else(|| panic!("no HTTP route for {}", request.operation));
    post_json(w, route, token, serde_json::to_value(request).unwrap()).await
}

async fn domain(
    w: &World,
    token: Option<&str>,
    operation: &str,
    arguments: Value,
) -> (StatusCode, Value) {
    let request = command_surface::RunnableRequest::new(
        operation,
        arguments,
        sinex_model::OperationId::new().to_string(),
    );
    declared(w, token, request).await
}

async fn post_json(
    w: &World,
    route: &str,
    token: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut req = HttpRequest::post(route).header("content-type", "application/json");
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let resp = w
        .app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// `w` served on a socket, and a client of it holding `token`.
fn serve(w: &World, token: &str) -> (tempfile::TempDir, sinex_client::Client) {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("s");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    tokio::spawn(axum::serve(listener, w.app.clone()).into_future());
    let client = sinex_client::Client {
        endpoint: sinex_client::Endpoint::Unix(socket),
        token: token.into(),
        deadline: command_surface::Deadline::None,
    };
    (directory, client)
}

#[devkit::test]
async fn tokens_grant_levels(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (status, _) = surface::status_call(&w, None, json!({})).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = surface::status_call(&w, Some("wrong"), json!({})).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, body) = surface::status_call(&w, Some(READ), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], json!("ok"));
    let (status, body) =
        surface::rows_as(&w, READ, surface::lifecycle_request("x", "archive")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body["error"]["message"].as_str().unwrap().contains("write"));
    let (status, _) = domain(&w, Some(AGENT), "tombstone", json!({"target": "x"})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = domain(
        &w,
        Some(AGENT),
        "library_release_copy",
        json!({"event": uuid::Uuid::nil(),
               "content": format!("blake3:{}", "0".repeat(64))}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[devkit::test]
async fn bad_queries_are_refused_with_the_place(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (_, body) = query(&w, READ, "events where exit_cod = 1", None, None).await;
    assert_eq!(body["outcome"], json!("error"));
    assert_eq!(body["error"]["kind"], json!("unknown_field"), "{body}");
    assert!(body["error"]["caret"].as_str().unwrap().contains('^'));
    let (status, body) = query(&w, READ, "related x", None, None).await;
    assert_eq!(body["error"]["kind"], json!("not_built"), "{body}");
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
}

#[devkit::test]
async fn replay_is_offered_through_the_api(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "replay",
        json!({"binding": "nothing@here", "dry_run": true}),
    )
    .await;
    assert_eq!(body["outcome"], json!("ok"), "{body}");
    assert_eq!(body["value"]["sequences"], json!(0));
    assert_eq!(body["value"]["compare_only"], json!(true));
    for token in [AGENT, OPERATOR] {
        let (_, body) = domain(
            &w,
            Some(token),
            "replay",
            json!({"sealed":true,"binding":"nothing@here"}),
        )
        .await;
        assert_eq!(body["outcome"], "error", "{body}");
    }
    let identity = sinex_sealing::Identity::generate();
    use age::secrecy::ExposeSecret;
    let (_, body) = domain(
        &w,
        Some(OPERATOR),
        "unlock",
        json!({"identity":identity.to_string().expose_secret()}),
    )
    .await;
    assert_eq!(body["outcome"], "ok", "{body}");
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "replay",
        json!({"sealed":true,"binding":"nothing@here"}),
    )
    .await;
    assert_eq!(body["outcome"], "error", "{body}");
    let (_, body) = domain(
        &w,
        Some(OPERATOR),
        "replay",
        json!({"sealed":true,"binding":"nothing@here"}),
    )
    .await;
    assert_eq!(body["outcome"], "ok", "{body}");
}

#[devkit::test]
async fn archive_and_restore_go_through_the_writer(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["ls", "pwd"], 0).await;
    let (_, body) = query(&w, READ, "events where ls", None, None).await;
    assert_eq!(body["outcome"], "ok", "archive target query: {body}");
    assert_eq!(
        body["value"]["population"]["rows"].as_array().map(Vec::len),
        Some(1),
        "archive target query: {body}"
    );
    let id = body["value"]["population"]["rows"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let (_, body) = surface::rows_as(
        &w,
        AGENT,
        surface::lifecycle_request(format!("sinex:ev/{id}"), "archive"),
    )
    .await;
    assert_eq!(body["outcome"], json!("ok"), "{body}");
    assert_eq!(
        surface::lifecycle_receipt(&body)["actor"],
        json!("agent"),
        "{body}"
    );
    let (_, body) = query(&w, READ, "events", None, None).await;
    assert_eq!(body["value"]["population"]["total"], json!(1));
    let (_, body) = read_event(&w, READ, &id.to_string()).await;
    assert_eq!(event(&body)["state"], json!("archived"), "{body}");
    let (_, body) = surface::rows_as(
        &w,
        AGENT,
        surface::lifecycle_request(id.to_string(), "restore"),
    )
    .await;
    assert_eq!(body["outcome"], json!("ok"), "{body}");
    let (_, body) = query(&w, READ, "events", None, None).await;
    assert_eq!(body["value"]["population"]["total"], json!(2));
}

#[devkit::test]
async fn sql_reads_as_the_reader_role(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["ls"], 0).await;
    let (_, body) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(
            "SELECT count(*) AS n FROM core.visible_events",
            None,
            None,
            command_surface::Deadline::None,
        ),
    )
    .await;
    assert_eq!(body["value"]["rows"], json!([{"n": 1}]), "{body}");
    let (_, body) = surface::request_as(
        &w,
        "/v1/sql",
        OPERATOR,
        sql_request(
            "DELETE FROM core.events RETURNING id",
            None,
            None,
            command_surface::Deadline::None,
        ),
    )
    .await;
    assert_eq!(body["outcome"], json!("error"));
}

#[devkit::test]
async fn sql_answers_a_page_at_a_time_and_every_row_is_reachable(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let sql = "SELECT n FROM generate_series(1, 7) AS n";
    let mut cursor: Option<String> = None;
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let (_, body) = surface::request_as(
            &w,
            "/v1/sql",
            READ,
            sql_request(
                sql,
                Some(3),
                cursor.as_deref(),
                command_surface::Deadline::None,
            ),
        )
        .await;
        let rows = body["value"]["rows"]
            .as_array()
            .unwrap_or_else(|| panic!("{body}"));
        assert!(rows.len() <= 3, "{body}");
        seen.extend(rows.iter().map(|r| r["n"].as_i64().unwrap()));
        pages += 1;
        cursor = body["value"]["page"]["cursor"].as_str().map(String::from);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen, (1..=7).collect::<Vec<_>>());
    assert_eq!(pages, 3);
}

#[devkit::test]
async fn sql_pages_end_early_once_they_hold_their_bytes(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    // Rows of 3 MiB each: an 8 MiB page holds three at most, whatever the
    // row count asked for, and the rest stay reachable.
    let sql = "SELECT repeat('x', 3 * 1024 * 1024) AS wide FROM generate_series(1, 5)";
    let (_, body) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(sql, Some(10), None, command_surface::Deadline::None),
    )
    .await;
    let first = body["value"]["rows"].as_array().unwrap().len();
    assert!((1..=3).contains(&first), "{first} rows on the first page");
    let cursor = body["value"]["page"]["cursor"].as_str().unwrap().to_owned();
    let (_, body) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(
            sql,
            Some(10),
            Some(&cursor),
            command_surface::Deadline::None,
        ),
    )
    .await;
    assert!(
        !body["value"]["rows"].as_array().unwrap().is_empty(),
        "{body}"
    );
}

#[devkit::test]
async fn an_sql_cursor_serves_only_its_statement_and_caller(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let sql = "SELECT n FROM generate_series(1, 4) AS n";
    let (_, body) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(sql, Some(1), None, command_surface::Deadline::None),
    )
    .await;
    let cursor = body["value"]["page"]["cursor"].as_str().unwrap().to_owned();
    let (_, other) = surface::request_as(
        &w,
        "/v1/sql",
        OPERATOR,
        sql_request(sql, Some(1), Some(&cursor), command_surface::Deadline::None),
    )
    .await;
    assert_eq!(other["outcome"], json!("error"), "{other}");
    let (_, other) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(
            "SELECT 1 AS n",
            Some(1),
            Some(&cursor),
            command_surface::Deadline::None,
        ),
    )
    .await;
    assert_eq!(other["outcome"], json!("error"), "{other}");
    let (_, next) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(sql, Some(1), Some(&cursor), command_surface::Deadline::None),
    )
    .await;
    assert_eq!(next["value"]["rows"], json!([{"n": 2}]), "{next}");
}

#[devkit::test]
async fn sql_reads_a_column_named_like_the_row_alias(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (_, body) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request("SELECT 1 AS q", None, None, command_surface::Deadline::None),
    )
    .await;
    assert_eq!(body["value"]["rows"], json!([{"q": 1}]), "{body}");
}

#[devkit::test]
async fn sql_runs_under_a_statement_time_limit(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["ls"], 0).await;
    let (_, body) = surface::request_as(
        &w,
        "/v1/sql", READ,
        sql_request("SELECT extract(epoch FROM current_setting('statement_timeout')::interval)*1000 AS bound", None, None, command_surface::Deadline::Milliseconds(2000)),
    )
    .await;
    let bound = body["value"]["rows"][0]["bound"].as_f64().unwrap();
    assert!(bound > 0. && bound <= 2000., "{body}");
}

/// Read the stream until `needle` appears, for at most ten seconds.
async fn read_until(body: &mut Body, seen: &mut String, needle: &str) {
    let read = async {
        while !seen.contains(needle) {
            let frame = body.frame().await.unwrap().unwrap();
            if let Some(data) = frame.data_ref() {
                seen.push_str(std::str::from_utf8(data).unwrap());
            }
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), read)
        .await
        .unwrap_or_else(|_| panic!("`{needle}` did not arrive"));
}

#[devkit::test]
async fn follow_streams_new_matching_events_once(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["before"], 0).await;
    let req = HttpRequest::get("/v1/follow?deadline=none&query=events%20where%20cargo")
        .header("authorization", format!("Bearer {READ}"))
        .body(Body::empty())
        .unwrap();
    let resp = w.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body();
    let mut seen = String::new();
    read_until(&mut body, &mut seen, "event: notice").await;
    admit(&w, &["cargo build", "ls"], 1).await;
    read_until(&mut body, &mut seen, "cargo build").await;
    assert!(!seen.contains("\"before\""));
    assert_eq!(seen.matches("cargo build").count(), 1);
}

#[devkit::test]
async fn follow_notice_waits_for_the_initial_cursor(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["before"], 0).await;

    // Leave exactly one known backend for the subscription's cursor query.
    let mut connections = Vec::new();
    for _ in 0..READ_CONNECTIONS {
        connections.push(w.reads.acquire().await.unwrap());
    }
    let mut snapshot = connections.pop().unwrap();
    let snapshot_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *snapshot)
        .await
        .unwrap();
    let mut locker = connections.pop().unwrap();
    let locker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *locker)
        .await
        .unwrap();
    let mut monitor = connections.pop().unwrap();
    let mut locked = sqlx::Connection::begin(&mut *locker).await.unwrap();
    sqlx::query("LOCK TABLE core.counters IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *locked)
        .await
        .unwrap();
    drop(snapshot);

    let req = HttpRequest::get("/v1/follow?deadline=none&query=events%20where%20cargo")
        .header("authorization", format!("Bearer {READ}"))
        .body(Body::empty())
        .unwrap();
    let resp = w.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let blocked: bool = sqlx::query_scalar("SELECT $1 = ANY(pg_blocking_pids($2))")
                .bind(locker_pid)
                .bind(snapshot_pid)
                .fetch_one(&mut *monitor)
                .await
                .unwrap();
            if blocked {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("subscription cursor did not reach the held counter lock");

    let premature_notice = {
        let frame = body.frame();
        tokio::pin!(frame);
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(frame.as_mut(), cx))
        })
        .await
        .is_ready()
    };
    // Release owned database resources before reporting an ordering failure.
    locked.rollback().await.unwrap();
    drop((locker, monitor, connections));
    assert!(
        !premature_notice,
        "follow notice preceded its initial cursor"
    );

    let mut seen = String::new();
    read_until(&mut body, &mut seen, "event: notice").await;
    admit(&w, &["cargo build", "ls"], 1).await;
    read_until(&mut body, &mut seen, "cargo build").await;
    assert!(!seen.contains("\"before\""));
    assert_eq!(seen.matches("cargo build").count(), 1);
    drop(body);
    drop(w);
}

#[devkit::test]
async fn follow_wakes_when_delayed_search_read_model_commits(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    admit(&w, &["before"], 0).await;
    // Pause the read-model maintainer after a committed baseline. Search text itself
    // is also written by admission, so locking it would block the writer.
    w._stop.send_replace(true);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        w.read_model_task.take().unwrap(),
    )
    .await
    .expect("read-model maintainer did not stop")
    .unwrap()
    .unwrap();
    let req = HttpRequest::get("/v1/follow?deadline=none&query=events%20where%20cargo")
        .header("authorization", format!("Bearer {READ}"))
        .body(Body::empty())
        .unwrap();
    let mut body = w.app.clone().oneshot(req).await.unwrap().into_body();
    let mut seen = String::new();
    read_until(&mut body, &mut seen, "event: notice").await;

    let mut positions = w.reads.acquire().await.unwrap();
    let positions_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *positions)
        .await
        .unwrap();
    let mut positions_lock = sqlx::Connection::begin(&mut *positions).await.unwrap();
    sqlx::query("LOCK TABLE core.consumer_positions IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *positions_lock)
        .await
        .unwrap();
    submit_events(&w, vec![command("cargo build", 1)]).await;
    let mut monitor = w.reads.acquire().await.unwrap();
    // The writer wake has been consumed when follow reaches its blocked
    // read-model position query. The search maintainer is stopped.
    let follow_pid = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let pid: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)) LIMIT 1",
            )
            .bind(positions_pid)
            .fetch_optional(&mut *monitor)
            .await
            .unwrap();
            if let Some(pid) = pid {
                break pid;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("follow did not inspect the delayed read-model position");
    positions_lock.rollback().await.unwrap();
    drop(positions);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let idle: bool =
                sqlx::query_scalar("SELECT state = 'idle' FROM pg_stat_activity WHERE pid = $1")
                    .bind(follow_pid)
                    .fetch_one(&mut *monitor)
                    .await
                    .unwrap();
            if idle {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("follow did not finish inspecting the old read-model position");
    drop(monitor);
    let (stop, stopped) = watch::channel(false);
    w._stop = stop;
    w.read_model_task = Some(
        start_read_models(
            &w._db.url(None),
            w.commits.subscribe(),
            w.read_models.clone(),
            stopped,
        )
        .await,
    );

    // No second writer commit occurs: only committed read-model progress can wake it.
    read_until(&mut body, &mut seen, "cargo build").await;
    assert_eq!(seen.matches("cargo build").count(), 1);
    assert!(!seen.contains("\"before\""));
    drop(body);
    drop(w);
}

/// A follow whose initial commit position cannot be read within its deadline
/// ends with an `error` event naming the failure, not a silent close.
#[devkit::test]
async fn follow_reports_a_failed_initial_position(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["before"], 0).await;
    let mut locker = w.reads.acquire().await.unwrap();
    let mut locked = sqlx::Connection::begin(&mut *locker).await.unwrap();
    sqlx::query("LOCK TABLE core.counters IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *locked)
        .await
        .unwrap();
    let req = HttpRequest::get("/v1/follow?deadline=300&query=events%20where%20cargo")
        .header("authorization", format!("Bearer {READ}"))
        .body(Body::empty())
        .unwrap();
    let resp = w.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body();
    let mut seen = String::new();
    read_until(&mut body, &mut seen, "event: error").await;
    assert!(!seen.contains("event: notice"), "{seen}");
    locked.rollback().await.unwrap();
}

/// A follow whose position read fails after it started ends with an `error`
/// event, like a failed page read.
#[devkit::test]
async fn follow_reports_a_failed_follow_position(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["before"], 0).await;
    let req = HttpRequest::get("/v1/follow?deadline=300&query=events%20where%20cargo")
        .header("authorization", format!("Bearer {READ}"))
        .body(Body::empty())
        .unwrap();
    let mut body = w.app.clone().oneshot(req).await.unwrap().into_body();
    let mut seen = String::new();
    read_until(&mut body, &mut seen, "event: notice").await;
    let mut locker = w.reads.acquire().await.unwrap();
    let mut locked = sqlx::Connection::begin(&mut *locker).await.unwrap();
    sqlx::query("LOCK TABLE core.consumer_positions IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *locked)
        .await
        .unwrap();
    submit_events(&w, vec![command("cargo build", 1)]).await;
    read_until(&mut body, &mut seen, "event: error").await;
    locked.rollback().await.unwrap();
}

#[devkit::test]
async fn guarded_values_follow_the_token(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    // An agent may raise a minimum class.
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "privacy_class",
        json!({"source": "terminal.atuin", "class": "guarded"}),
    )
    .await;
    assert_eq!(body["outcome"], json!("ok"), "{body}");
    admit(&w, &["ssh vault.internal"], 0).await;
    let rows = |body: &Value| body["value"]["population"]["rows"][0].to_string();

    let (_, read) = query(&w, READ, "events", None, None).await;
    assert_eq!(read["value"]["population"]["total"], json!(1), "{read}");
    assert!(
        !rows(&read).contains("vault"),
        "read token sees a guarded value: {read}"
    );
    let (_, agent) = query(&w, AGENT, "events", None, None).await;
    assert!(
        !rows(&agent).contains("vault"),
        "agent without a grant: {agent}"
    );
    let (_, op) = query(&w, OPERATOR, "events", None, None).await;
    assert!(
        rows(&op).contains("vault"),
        "the operator token holds guarded: {op}"
    );
    let (_, s) = query(&w, READ, "events where vault", None, None).await;
    assert_eq!(
        s["value"]["population"]["total"],
        json!(0),
        "search must not match withheld text: {s}"
    );

    // Lowering a minimum class weakens protection: the operator's alone.
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "privacy_class",
        json!({"source": "terminal.atuin", "class": "open"}),
    )
    .await;
    assert_eq!(body["outcome"], json!("error"), "{body}");
    let (status, _) = domain(&w, Some(AGENT), "privacy_end", json!({"name": "x"})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "privacy_rule",
        json!({"name": "implicit", "source": "terminal.atuin"}),
    )
    .await;
    assert_eq!(body["outcome"], json!("error"), "{body}");
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "privacy_rule",
        json!({"name": "pw", "source": "terminal.atuin",
               "matcher": "pattern", "pattern": "PW=\\S+"}),
    )
    .await;
    assert_eq!(body["outcome"], json!("ok"), "{body}");
    let (_, body) = domain(&w, Some(READ), "privacy_verify", json!({})).await;
    assert_eq!(body["value"]["below_minimum"], json!(0), "{body}");
}

/// Sealed values: unreadable at rest and while locked, readable to the
/// operator while unlocked, and gone everywhere once their key is destroyed
/// (vh0 AC2).
#[devkit::test]
async fn sealed_values_need_the_unlocked_operator_and_die_with_their_key(
    db: devkit::pg::TestDatabase,
) {
    use sinex_store::sealed;
    let w = world(db).await;
    let identity = sinex_sealing::Identity::generate();
    let key = sinex_sealing::new_key().unwrap();
    let material = MaterialId::new();
    let mut e = command("gpg --decrypt diary.age", 0);
    e.origin = Origin::Record {
        location: RecordLocation {
            material,
            record_offset: 0,
        },
        output_index: 0,
    };
    sinex_sealing::seal_event(&mut e, &key).unwrap();
    {
        let mut conn = w.reads.acquire().await.unwrap();
        let wrapped = sinex_sealing::wrap(&key, &identity.to_public()).unwrap();
        crate::fixture_materials::register(&mut conn, [&e])
            .await
            .unwrap();
        sealed::store_key(&mut conn, material, &key.key_ref, &wrapped)
            .await
            .unwrap();
    }
    w.writer
        .submit(
            writer::Priority::Live,
            Batch {
                run: RunId::new(),
                kind: BatchKind::Api {
                    actor: "test".into(),
                },
                records: vec![RecordOutcome::Events {
                    location: None,
                    events: vec![e],
                }],
                archive: vec![],
            },
        )
        .await
        .unwrap();
    let stored: String = sqlx::query_scalar!("SELECT payload::text AS \"p!\" FROM core.events")
        .fetch_one(&w.reads)
        .await
        .unwrap();
    assert!(!stored.contains("diary"), "at rest the value is ciphertext");

    let first = |body: &Value| body["value"]["population"]["rows"][0].to_string();
    let (_, locked) = query(&w, OPERATOR, "events", None, None).await;
    assert!(!first(&locked).contains("diary"), "locked: {locked}");
    use age::secrecy::ExposeSecret;
    let (_, body) = domain(
        &w,
        Some(OPERATOR),
        "unlock",
        json!({"identity": identity.to_string().expose_secret(), "minutes": 5}),
    )
    .await;
    assert_eq!(body["outcome"], json!("ok"), "{body}");
    let (_, open) = query(&w, OPERATOR, "events", None, None).await;
    assert!(first(&open).contains("diary"), "unlocked operator: {open}");
    let (_, agent) = query(&w, AGENT, "events", None, None).await;
    assert!(
        !first(&agent).contains("diary"),
        "the agent never reads sealed: {agent}"
    );
    let (status, _) = domain(&w, Some(AGENT), "lock", json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[devkit::test]
async fn analysis_calls_run_and_brief_through_the_api(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (status, body) = domain(&w, Some(READ), "analysis_catalog", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let commands = body["value"]["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "shell.commands")
        .unwrap()
        .clone();
    assert_eq!(commands["counts"][0]["event_type"], "command.fused");

    let run = json!({"recipe": "deviations", "first": "2026-09-01", "last": "2026-09-30"});
    let (status, body) = domain(&w, Some(READ), "analysis_run", run).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["value"]["tables"]["metrics"][0]["anomaly"]["status"], "not_estimable",
        "nothing observed: an answer, not a number"
    );

    let (status, body) = domain(&w, Some(READ), "brief", json!({"day": "2026-09-14"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let text = body["value"]["text"].as_str().unwrap();
    assert!(
        text.contains("## Data quality") && text.contains("days 04:00:00 UTC"),
        "{text}"
    );

    let (_, body) = domain(
        &w,
        Some(READ),
        "analysis_run",
        json!({"recipe": "astrology", "first": "2026-09-01", "last": "2026-09-02"}),
    )
    .await;
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("no recipe astrology")
    );
}

#[devkit::test]
async fn analysis_panel_and_why_answer_through_the_api(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (status, body) = domain(
        &w,
        Some(READ),
        "analysis_panel",
        json!({"first": "2026-09-14", "last": "2026-09-15", "metric": ["shell.commands"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let cells = body["value"]["cells"].as_array().unwrap();
    assert_eq!(cells.len(), 2, "one total cell per day: {body}");
    assert_eq!(
        cells[0]["cell"]["reason"], "no_coverage",
        "nothing stored: missing, never zero"
    );
    assert!(
        body["value"]["text"]
            .as_str()
            .unwrap()
            .contains("2026-09-14")
    );

    let (status, body) = domain(
        &w,
        Some(READ),
        "analysis_why",
        json!({"metric": "shell.commands", "day": "2026-09-14"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body["value"]["text"]
            .as_str()
            .unwrap()
            .contains("no declared temporal coverage stored"),
        "{body}"
    );
    assert!(
        body["value"]["text"]
            .as_str()
            .unwrap()
            .contains("Stored panel: sinex:ev/"),
        "{body}"
    );

    let (_, body) = domain(
        &w,
        Some(READ),
        "analysis_why",
        json!({"metric": "astrology", "day": "2026-09-14"}),
    )
    .await;
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("no metric astrology")
    );
}

mod discovery;
mod staging;

mod recall;

mod cursor;

mod archive_history;

mod forecast;

mod fusion;

mod queries;

mod enable_status;

mod comparisons;
mod disclosure;
mod dry_run;
mod examples;
mod failures;
mod status;

#[devkit::test]
async fn declaration_discovery_pages_through_the_public_commands(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut cursor: Option<String> = None;
    let mut names = std::collections::BTreeSet::new();
    loop {
        let (status, body) =
            operation(&w, READ, "kinds", json!({"page_size":7}), cursor.as_deref()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        for row in body["value"]["kinds"]
            .as_array()
            .unwrap_or_else(|| panic!("{body}"))
        {
            assert!(names.insert(row["declaration"]["kind"].clone().to_string()));
        }
        // The ready request repeats the same read with the next cursor.
        cursor = body["next"][0]["request"]["cursor"]
            .as_str()
            .map(String::from);
        if let Some(next) = body["next"].as_array().and_then(|next| next.first()) {
            assert_eq!(next["request"]["operation"], "kinds");
            assert_eq!(next["request"]["arguments"], json!({"page_size":7}));
        }
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(names.len(), sinex_model::event_types::ALL.len());
    let (status, body) = operation(
        &w,
        READ,
        "fields",
        json!({"kind":"command.executed","page_size":1}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["value"]["fields"].as_array().unwrap().len(), 1);
    assert!(body["next"][0]["request"]["cursor"].is_string(), "{body}");
}

/// Saved-question fixtures use the actual typed route and require a committed
/// write, rather than treating an outer answer containing a failed step as success.
async fn save_question(
    world: &World,
    name: &str,
    query: &str,
    parameters: &[&str],
) -> std::result::Result<Value, command_surface::Failure> {
    use command_surface::Outcome;
    use sinex_protocol::rows::{StepOutcome, StepReply};
    let (_,body)=surface::rows_as(world,OPERATOR,json!({
        "operation":"rows","request_id":sinex_model::OperationId::new(),"deadline":null,
        "arguments":{"selection":query,"steps":[{"verb":"save","name":name,"parameter":parameters}]},
    })).await;
    let answer: command_surface::Answer<sinex_protocol::rows::RowsReply> =
        serde_json::from_value(body).unwrap();
    match answer.outcome {
        Outcome::Ok(rows) => {
            assert!(
                rows.population.is_none(),
                "saving a question must not execute it"
            );
            assert_eq!(rows.steps.len(), 1);
            let step = rows.steps.into_iter().next().unwrap();
            assert_eq!(step.verb, "save");
            match step.outcome {
                StepOutcome::Done {
                    reply: StepReply::Written(receipt),
                } => Ok(receipt),
                StepOutcome::Failed { error } => Err(error),
                other => panic!("save has no committed receipt or diagnosed error: {other:?}"),
            }
        }
        Outcome::Error(error) => Err(error),
        other => panic!("unexpected saved-question outcome: {other:?}"),
    }
}

fn moment_request(mut note: Value) -> Value {
    note["verb"] = json!("note");
    json!({"operation":"rows", "request_id":sinex_model::OperationId::new().to_string(),
        "deadline":null, "arguments":{"steps":[note]}})
}

fn sql_request(
    statement: &str,
    page_size: Option<u64>,
    cursor: Option<&str>,
    deadline: command_surface::Deadline,
) -> Value {
    let mut request = command_surface::RunnableRequest::new(
        "sql",
        serde_json::to_value(sinex_protocol::sql::Sql {
            sql: statement.into(),
            page_size,
        })
        .unwrap(),
        sinex_model::OperationId::new().to_string(),
    );
    request.cursor = cursor.map(str::to_owned);
    request.deadline = deadline;
    serde_json::to_value(request).unwrap()
}

/// A typed rows read of `selection`: one page of `page_size` rows, continuing
/// from `cursor`, with no deadline.
fn rows_request(selection: &str, page_size: Option<u64>, cursor: Option<&str>) -> Value {
    let mut request = command_surface::RunnableRequest::new(
        "rows",
        serde_json::to_value(sinex_protocol::rows::Rows {
            selection: Some(selection.into()),
            page_size,
            ..Default::default()
        })
        .unwrap(),
        sinex_model::OperationId::new().to_string(),
    );
    request.cursor = cursor.map(str::to_owned);
    request.deadline = command_surface::Deadline::None;
    serde_json::to_value(request).unwrap()
}

/// A typed recall line. `line` holds the optional `selection`, `cwd`,
/// `page_size` and `cursor`; the answer's population is the recall page and
/// its one step reply ([`pack`]) the rendered pack.
async fn recall(w: &World, token: &str, line: Value) -> (StatusCode, Value) {
    let text = |name: &str| line.get(name).and_then(Value::as_str).map(str::to_owned);
    let mut request = command_surface::RunnableRequest::new(
        "rows",
        serde_json::to_value(sinex_protocol::rows::Rows {
            selection: text("selection"),
            page_size: line.get("page_size").and_then(Value::as_u64),
            steps: vec![sinex_protocol::rows::Step::Recall(
                sinex_protocol::rows::Recall { cwd: text("cwd") },
            )],
            ..Default::default()
        })
        .unwrap(),
        sinex_model::OperationId::new().to_string(),
    );
    request.cursor = text("cursor");
    request.deadline = command_surface::Deadline::None;
    surface::rows_as(w, token, serde_json::to_value(request).unwrap()).await
}

/// One event in full: the reference as a selection, read.
async fn read_event(w: &World, token: &str, reference: &str) -> (StatusCode, Value) {
    let mut request = command_surface::RunnableRequest::new(
        "rows",
        json!({"selection":reference,"steps":[{"verb":"read"}]}),
        sinex_model::OperationId::new().to_string(),
    );
    request.deadline = command_surface::Deadline::None;
    surface::rows_as(w, token, serde_json::to_value(request).unwrap()).await
}

/// The event of a [`read_event`] answer.
fn event(answer: &Value) -> &Value {
    &answer["value"]["steps"][0]["outcome"]["reply"]["reply"][0]
}

/// A declared read operation at its own route, with no deadline.
async fn operation(
    w: &World,
    token: &str,
    name: &str,
    arguments: Value,
    cursor: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = command_surface::RunnableRequest::new(
        name,
        arguments,
        sinex_model::OperationId::new().to_string(),
    );
    request.cursor = cursor.map(str::to_owned);
    request.deadline = command_surface::Deadline::None;
    surface::request_as(
        w,
        &format!("/v1/{name}"),
        token,
        serde_json::to_value(request).unwrap(),
    )
    .await
}

/// The rendered pack of a recall line's answer.
fn pack(answer: &Value) -> &Value {
    &answer["value"]["steps"][0]["outcome"]["reply"]["reply"]
}

async fn query(
    w: &World,
    token: &str,
    selection: &str,
    page_size: Option<u64>,
    cursor: Option<&str>,
) -> (StatusCode, Value) {
    surface::rows_as(w, token, rows_request(selection, page_size, cursor)).await
}

/// A socket path that fits `SUN_LEN` binds even when its private binding
/// directory's path would not, and ends up restricted, reachable and alone.
#[devkit::test]
async fn a_socket_path_at_the_length_limit_binds_privately() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let base = root.path().as_os_str().len();
    // 107 bytes in all, the longest path sun_path holds.
    let directory = root
        .path()
        .join("d".repeat(107 - base - "/api.sock".len() - 1));
    std::fs::create_dir(&directory).unwrap();
    let socket = directory.join("api.sock");
    assert_eq!(socket.as_os_str().len(), 107);
    let listener = super::bind_private(&socket).unwrap();
    assert_eq!(
        std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::read_dir(&directory).unwrap().count(),
        1,
        "only the socket remains"
    );
    let connect = tokio::net::UnixStream::connect(&socket);
    let (accepted, connected) = tokio::join!(listener.accept(), connect);
    accepted.unwrap();
    connected.unwrap();
}

impl Tokens {
    pub(crate) fn new(
        read: Option<String>,
        agent: Option<String>,
        operator: Option<String>,
    ) -> Self {
        Self {
            read,
            agent,
            operator,
        }
    }
}

#[devkit::test]
async fn follow_after_position_delivers_once(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = submit_events(&w, vec![command("earlier", 0)]).await;
    let next = submit_events(&w, vec![command("during disconnect", 1)]).await;
    for after in [first, next, next + 1] {
        let request = HttpRequest::get(
            "/v1/follow?deadline=none&query=events%20%7C%20fields%20text&until_idle=true",
        )
        .header("authorization", format!("Bearer {READ}"))
        .header("Last-Event-ID", after.to_string())
        .body(Body::empty())
        .unwrap();
        let response = w.app.clone().oneshot(request).await.unwrap();
        let data = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            response.into_body().collect(),
        )
        .await
        .unwrap()
        .unwrap()
        .to_bytes();
        let text = std::str::from_utf8(&data).unwrap();
        if after > next {
            assert!(text.contains("position gap"), "{text}");
        } else {
            assert!(!text.contains("earlier"), "{text}");
            assert_eq!(
                text.matches("during disconnect").count(),
                usize::from(after == first),
                "{text}"
            );
            assert!(text.contains(&format!("id: {next}\n")), "{text}");
            assert!(!text.contains("commit_seq"), "{text}");
        }
    }
}

#[devkit::test]
async fn follow_replays_only_matching_lifecycle_changes(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let selected = command("selected", 0);
    let id = selected.id.0;
    let other = command("irrelevant", 1);
    let other_id = other.id.0;
    let after = submit_events(&w, vec![selected, other]).await;
    for verb in ["archive", "restore"] {
        for event in [id, other_id] {
            let (_, answer) = surface::rows_as(
                &w,
                AGENT,
                surface::lifecycle_request(format!("sinex:ev/{event}"), verb),
            )
            .await;
            assert_eq!(answer["outcome"], "ok", "{answer}");
        }
    }
    let request = HttpRequest::get(format!(
        "/v1/follow?deadline=none&query=events%20where%20id%20%3D%20{id}&until_idle=true"
    ))
    .header("authorization", format!("Bearer {READ}"))
    .header("Last-Event-ID", after.to_string())
    .body(Body::empty())
    .unwrap();
    let response = w.app.clone().oneshot(request).await.unwrap();
    let data = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        response.into_body().collect(),
    )
    .await
    .unwrap()
    .unwrap()
    .to_bytes();
    let text = std::str::from_utf8(&data).unwrap();
    assert_eq!(text.matches("event: archive").count(), 1, "{text}");
    assert_eq!(text.matches("event: restore").count(), 1, "{text}");
    assert!(!text.contains(&other_id.to_string()), "{text}");
}
