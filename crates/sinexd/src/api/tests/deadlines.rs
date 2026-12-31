//! Lock waits exercise the request lifetime and database cancellation.
use super::*;
use sqlx::Connection;
use std::time::Duration;

async fn locked(w: &World, mode: &str) -> sqlx::PgConnection {
    let mut conn = sqlx::PgConnection::connect(&w._db.url(None)).await.unwrap();
    sqlx::query("BEGIN").execute(&mut conn).await.unwrap();
    sqlx::query(&format!("LOCK TABLE core.events IN {mode} MODE"))
        .execute(&mut conn)
        .await
        .unwrap();
    conn
}
async fn active_readers(conn: &mut sqlx::PgConnection) -> i64 {
    // PostgreSQL caches current-query information within a transaction.
    // The lock holder must discard that snapshot before observing a new phase.
    sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND application_name='sinex.api' AND state='active' AND wait_event_type='Lock' AND query NOT LIKE 'LOCK TABLE%'")
        .fetch_one(conn).await.unwrap()
}

/// A typed rows read of every event under `deadline`: milliseconds, `null`
/// for none, or absent for the declared class default.
fn events_read(deadline: Option<Value>) -> Value {
    let mut body = rows_request("events", None, None);
    match deadline {
        Some(deadline) => body["deadline"] = deadline,
        None => {
            body.as_object_mut().unwrap().remove("deadline");
        }
    }
    body
}

async fn wait_for_reader(conn: &mut sqlx::PgConnection) {
    wait_for_readers(
        conn,
        |n| n > 0,
        "unbounded read did not reach the locked query",
    )
    .await;
}

/// Wait until the locked readers satisfy `done`. A cancelled backend reports
/// itself idle only when it is ready for its next query, which can be after
/// its client has already received the error.
async fn wait_for_readers(conn: &mut sqlx::PgConnection, done: impl Fn(i64) -> bool, what: &str) {
    let limit = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let readers = active_readers(conn).await;
        if done(readers) {
            return;
        }
        assert!(
            std::time::Instant::now() < limit,
            "{what}: {readers} readers"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[devkit::test]
async fn api_read_past_its_deadline_answers_timeout_and_cancels_the_query(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let mut lock = locked(&w, "ACCESS EXCLUSIVE").await;
    let (_, reply) = surface::rows_as(&w, READ, events_read(Some(json!(200)))).await;
    assert_eq!(reply["error"]["kind"], "timeout", "{reply}");
    assert_eq!(reply["error"]["retryable"], true, "{reply}");
    assert_eq!(command_surface::FailureKind::Timeout.exit_code(), 7);
    wait_for_readers(
        &mut lock,
        |n| n == 0,
        "the timed-out backend released its read",
    )
    .await;
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
    let (_, reply) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(
            "SELECT current_setting('statement_timeout') AS budget",
            None,
            None,
            command_surface::Deadline::None,
        ),
    )
    .await;
    assert_eq!(reply["value"]["rows"], json!([{"budget":"0"}]), "{reply}");
}

#[devkit::test]
async fn deadline_none_waits_and_does_not_inherit_an_earlier_budget(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (_, first) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(
            "SELECT pg_backend_pid() AS pid",
            None,
            None,
            command_surface::Deadline::Milliseconds(500),
        ),
    )
    .await;
    assert_eq!(first["outcome"], "ok", "{first}");
    let mut lock = locked(&w, "ACCESS EXCLUSIVE").await;
    // Prime an empty activity snapshot before the request starts. Arrival
    // must be observed from a later snapshot in this same lock transaction.
    assert_eq!(active_readers(&mut lock).await, 0);
    let app = w.app.clone();
    let request = tokio::spawn(async move {
        let response = app
            .oneshot(
                HttpRequest::post("/v1/rows")
                    .header("authorization", format!("Bearer {READ}"))
                    .header("content-type", "application/json")
                    .body(Body::from(events_read(Some(Value::Null)).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        serde_json::from_slice::<Value>(&response.into_body().collect().await.unwrap().to_bytes())
            .unwrap()
    });
    wait_for_reader(&mut lock).await;
    // A read with the earlier budget, started after the unbounded one, times
    // out: a budget the unbounded read inherited would have ended it first.
    let (_, bounded) = surface::rows_as(&w, READ, events_read(Some(json!(500)))).await;
    assert_eq!(bounded["error"]["kind"], "timeout", "{bounded}");
    assert!(
        !request.is_finished(),
        "an explicitly unbounded read must still be waiting"
    );
    // The bounded read's query ends; only the unbounded one keeps waiting.
    wait_for_readers(&mut lock, |n| n == 1, "the timed-out read kept its query").await;
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
    let reply = request.await.unwrap();
    // The read completed: no events is an empty answer, not a failure.
    assert_eq!(reply["outcome"], "empty", "{reply}");
}

#[devkit::test]
async fn admitted_mutation_returns_ack_after_read_deadline(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    // Preflight SELECTs can run. Admission's INSERT waits until we release it.
    let mut lock = locked(&w, "SHARE").await;
    let app = w.app.clone();
    let request = tokio::spawn(async move {
        let response = app
            .oneshot(
                HttpRequest::post("/v1/rows")
                    .header("authorization", format!("Bearer {OPERATOR}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        {
                            let mut body =
                                moment_request(json!({"text":"synthetic deadline acknowledgment"}));
                            body["deadline"] = json!(200);
                            body
                        }
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        serde_json::from_slice::<Value>(&response.into_body().collect().await.unwrap().to_bytes())
            .unwrap()
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !request.is_finished(),
        "the owned mutation still awaits its writer"
    );
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
    let reply = request.await.unwrap();
    assert_eq!(reply["outcome"], "ok", "{reply}");
    assert!(
        reply["value"]["steps"][0]["outcome"]["reply"]["reply"]["event"].is_string(),
        "{reply}"
    );
}

#[devkit::test]
async fn disconnect_after_admission_does_not_revoke_the_owned_mutation(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let mut lock = locked(&w, "SHARE").await;
    let app = w.app.clone();
    let request = tokio::spawn(async move {
        app.oneshot(
            HttpRequest::post("/v1/rows")
                .header("authorization", format!("Bearer {OPERATOR}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    moment_request(json!({"text":"synthetic disconnected acknowledgment"}))
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let blocked:bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND application_name='sinex.writer' AND wait_event_type='Lock')").fetch_one(&mut lock).await.unwrap();
        if blocked {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "writer did not take the mutation"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    request.abort();
    assert!(matches!(request.await, Err(error) if error.is_cancelled()));
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
    loop {
        let completed:bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM core.events e JOIN core.runs r ON r.id=e.run_id WHERE e.event_type='operator.mark' AND e.payload->>'text'='synthetic disconnected acknowledgment' AND r.ended_at IS NOT NULL)").fetch_one(&mut lock).await.unwrap();
        if completed {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the admitted mutation was not completed after disconnect"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[devkit::test]
async fn an_absent_deadline_uses_the_declared_query_class(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut lock = locked(&w, "ACCESS EXCLUSIVE").await;
    let (_, reply) = tokio::time::timeout(
        Duration::from_secs(3),
        surface::rows_as(&w, READ, events_read(None)),
    )
    .await
    .expect("the class default must bound the locked read");
    assert_eq!(reply["error"]["kind"], "timeout", "{reply}");
    assert_eq!(reply["error"]["retryable"], true, "{reply}");
    wait_for_readers(&mut lock, |n| n == 0, "the timed-out read kept its query").await;
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
}

#[devkit::test]
async fn large_finite_budget_keeps_pool_reuse_and_does_not_become_a_postgres_cap(
    db: devkit::pg::TestDatabase,
) {
    let w = world_with_reads(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(1),
    )
    .await;
    let (_, first) = surface::request_as(
        &w,
        "/v1/sql",
        READ,
        sql_request(
            "SELECT pg_backend_pid() AS pid",
            None,
            None,
            command_surface::Deadline::Milliseconds(2000),
        ),
    )
    .await;
    assert_eq!(first["outcome"], "ok", "{first}");
    // SQL cursors detach their connection by design. Query pages use
    // the pool, so inspect its connection before and after a successful read.
    let pool_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *w.reads.acquire().await.unwrap())
        .await
        .unwrap();
    let (_, answer) = surface::rows_as(&w, READ, events_read(Some(json!(u64::MAX)))).await;
    assert_eq!(answer["outcome"], "empty", "{answer}");
    let mut conn = w.reads.acquire().await.unwrap();
    let after: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(after, pool_pid, "healthy query pages keep pool reuse");
    let deadline: String =
        sqlx::query_scalar("SELECT current_setting('sinex.request_deadline',true)")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(
        deadline.is_empty(),
        "a completed request left a budget on the pool connection"
    );
}

#[devkit::test]
async fn disconnect_cancels_an_unbounded_read_backend(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut lock = locked(&w, "ACCESS EXCLUSIVE").await;
    // Prime an empty activity snapshot before the request starts. Arrival
    // must be observed from a later snapshot in this same lock transaction.
    assert_eq!(active_readers(&mut lock).await, 0);
    let app = w.app.clone();
    let read = tokio::spawn(async move {
        app.oneshot(
            HttpRequest::post("/v1/rows")
                .header("authorization", format!("Bearer {READ}"))
                .header("content-type", "application/json")
                .body(Body::from(events_read(Some(Value::Null)).to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    let limit = std::time::Instant::now() + Duration::from_secs(3);
    wait_for_reader(&mut lock).await;
    read.abort();
    assert!(matches!(read.await, Err(error) if error.is_cancelled()));
    while active_readers(&mut lock).await != 0 {
        assert!(
            std::time::Instant::now() < limit,
            "disconnect left its unbounded backend running"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
}

#[devkit::test]
async fn disconnect_cancels_a_typed_sql_reader(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut lock = locked(&w, "ACCESS EXCLUSIVE").await;
    assert_eq!(active_readers(&mut lock).await, 0);
    let app = w.app.clone();
    let read = tokio::spawn(async move {
        app.oneshot(
            HttpRequest::post("/v1/sql")
                .header("authorization", format!("Bearer {READ}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    sql_request(
                        "SELECT count(*) FROM core.visible_events",
                        None,
                        None,
                        command_surface::Deadline::None,
                    )
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    let limit = std::time::Instant::now() + Duration::from_secs(3);
    wait_for_reader(&mut lock).await;
    read.abort();
    assert!(matches!(read.await, Err(error) if error.is_cancelled()));
    while active_readers(&mut lock).await != 0 {
        assert!(
            std::time::Instant::now() < limit,
            "disconnect left its typed SQL backend running"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
}

#[devkit::test]
async fn a_first_sql_page_timeout_does_not_publish_an_unread_cursor(db: devkit::pg::TestDatabase) {
    use age::secrecy::ExposeSecret;
    let cursors = methods::SqlCursors::default();
    let w = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
        |api| api.sql_cursors = cursors.clone(),
    )
    .await;
    let identity = sinex_sealing::Identity::generate();
    let (_, unlocked) = domain(
        &w,
        Some(OPERATOR),
        "unlock",
        json!({"identity":identity.to_string().expose_secret(), "minutes":5}),
    )
    .await;
    assert_eq!(unlocked["outcome"], "ok", "{unlocked}");
    let mut event = command("synthetic sealed page", 0);
    sinex_sealing::seal_event(&mut event, &sinex_sealing::new_key().unwrap()).unwrap();
    let statement = format!(
        "SELECT '{}'::jsonb AS payload FROM generate_series(1,3)",
        event.payload.to_string().replace('\'', "''")
    );
    let mut lock = sqlx::PgConnection::connect(&w._db.url(None)).await.unwrap();
    sqlx::query("BEGIN").execute(&mut lock).await.unwrap();
    sqlx::query("LOCK TABLE privacy.data_keys IN ACCESS EXCLUSIVE MODE")
        .execute(&mut lock)
        .await
        .unwrap();
    let (_, reply) = surface::request_as(
        &w,
        "/v1/sql",
        OPERATOR,
        sql_request(
            &statement,
            Some(1),
            None,
            command_surface::Deadline::Milliseconds(200),
        ),
    )
    .await;
    assert_eq!(reply["error"]["kind"], "timeout", "{reply}");
    assert_eq!(
        cursors.len().await,
        0,
        "a failed first page published an unreachable cursor"
    );
    wait_for_sql_backends(&mut lock, 0).await;
    wait_for_readers(&mut lock, |n| n == 0, "the timed-out read kept its query").await;
    sqlx::query("ROLLBACK").execute(&mut lock).await.unwrap();
}

// A detached backend can outlive the client socket briefly. In a transaction
// each observation needs fresh activity statistics, even after disconnect.
async fn wait_for_sql_backends(conn: &mut sqlx::PgConnection, expected: i64) {
    let until = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        sqlx::query("SELECT pg_stat_clear_snapshot()")
            .execute(&mut *conn)
            .await
            .unwrap();
        let held: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='sinex.api' AND state IN ('idle in transaction','idle in transaction (aborted)')")
            .fetch_one(&mut *conn).await.unwrap();
        if held == expected {
            return;
        }
        assert!(
            std::time::Instant::now() < until,
            "expected {expected} idle transactions, saw {held}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[devkit::test]
async fn idle_sql_cursors_expire_without_a_client_call(db: devkit::pg::TestDatabase) {
    let cursors = methods::SqlCursors::with_idle(Duration::from_secs(1));
    let w = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
        |api| api.sql_cursors = cursors.clone(),
    )
    .await;
    let mut conn = sqlx::PgConnection::connect(&w._db.url(None)).await.unwrap();
    async fn read(w: &World, cursor: Option<&str>) -> Value {
        surface::request_as(
            w,
            "/v1/sql",
            READ,
            sql_request(
                "SELECT n FROM generate_series(1,4) n",
                Some(1),
                cursor,
                command_surface::Deadline::None,
            ),
        )
        .await
        .1
    }
    let first = read(&w, None).await;
    let second = read(&w, None).await;
    let abandoned = first["value"]["page"]["cursor"].as_str().unwrap();
    let continued = second["value"]["page"]["cursor"].as_str().unwrap();
    assert_eq!(cursors.len().await, 2);
    tokio::time::sleep(Duration::from_millis(600)).await;
    let third = read(&w, Some(continued)).await;
    let refreshed = third["value"]["page"]["cursor"].as_str().unwrap();
    wait_for_sql_backends(&mut conn, 1).await;
    assert_eq!(cursors.len().await, 1);
    assert_eq!(
        read(&w, Some(abandoned)).await["error"]["kind"],
        "stale_cursor"
    );
    assert_eq!(read(&w, Some(refreshed)).await["value"]["rows"][0]["n"], 3);
    wait_for_sql_backends(&mut conn, 0).await;
    assert_eq!(cursors.len().await, 0);
}
