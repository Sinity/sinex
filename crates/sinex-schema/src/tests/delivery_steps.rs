use super::*;
use serde_json::{Value, json};
use sqlx::Executor;

/// The schema before the empty-position, request-population and epoch steps:
/// the empty-position log with rows, statement triggers that fire on every
/// run and registry write, and requests accepted before they recorded their
/// population. The legacy requests have this live shape: a finished archive
/// whose request scope names only the operation and its steps, and whose
/// one plan holds the event scope and its cut.
async fn before_delivery_steps(conn: &mut PgConnection) -> i32 {
    // The version the first of these steps upgrades from; later steps run too.
    let before = crate::test_support::version_before(
        |step| matches!(step, crate::upgrades::Step::Sql { name, .. } if *name == "no_empty_position_log"),
    );
    conn.execute(format!(
        "UPDATE sinex_schema.applied SET version = {before}, declaration_hash = NULL;
         CREATE TABLE core.commit_log (commit_seq bigint PRIMARY KEY, persisted_at timestamptz DEFAULT now());
         INSERT INTO core.commit_log (commit_seq) VALUES (3), (4), (9);
         DROP TRIGGER query_metadata ON core.runs;
         DROP TRIGGER query_metadata ON registry.sources;
         CREATE TRIGGER query_metadata BEFORE INSERT OR UPDATE OR DELETE ON core.runs FOR EACH STATEMENT EXECUTE FUNCTION core.advance_query_metadata();
         CREATE TRIGGER query_metadata BEFORE INSERT OR UPDATE OR DELETE ON registry.sources FOR EACH STATEMENT EXECUTE FUNCTION core.advance_query_metadata()"
    ).as_str())
    .await
    .unwrap();
    before
}

fn legacy_request(events: &[&str], start_seq: i64) -> (Value, Value) {
    let scope = json!({"by": "events", "events": events});
    let plan = json!({"id": "01800000-0000-7000-8000-0000000000aa", "act": "archive",
        "actor": "agent", "scope": scope, "start_seq": start_seq});
    (
        json!({"steps": ["archive"], "operation": "rows"}),
        json!({"steps": {"0": {"reply": {"act": "archive", "result": "ok", "scope": scope}}},
               "lifecycle": {"0": plan}}),
    )
}

async fn insert_request(
    conn: &mut PgConnection,
    id: &str,
    scope: &Value,
    progress: &Value,
    result: Option<&str>,
) {
    sqlx::query(
        "INSERT INTO core.operations (id, kind, actor, scope, start_seq, end_seq, result, progress)
         VALUES ($1::uuid, 'request', 'agent', $2, 3, 4, $3, $4)",
    )
    .bind(id)
    .bind(scope)
    .bind(result)
    .bind(progress)
    .execute(conn)
    .await
    .unwrap();
}

async fn population(conn: &mut PgConnection, id: &str) -> Option<Value> {
    sqlx::query_scalar(
        "SELECT progress->'lifecycle_population' FROM core.operations WHERE id=$1::uuid",
    )
    .bind(id)
    .fetch_one(conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn delivery_steps_upgrade_legacy_requests_positions_and_triggers(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    let before = before_delivery_steps(&mut conn).await;
    let one = "01800000-0000-7000-8000-000000000001";
    let three = "01800000-0000-7000-8000-000000000002";
    let without_plan = "01800000-0000-7000-8000-000000000003";
    let broken = "01800000-0000-7000-8000-000000000004";
    let (scope, progress) = legacy_request(&["01800000-0000-7000-8000-0000000000e1"], 33);
    insert_request(&mut conn, one, &scope, &progress, Some("ok")).await;
    let events = [
        "01800000-0000-7000-8000-0000000000e2",
        "01800000-0000-7000-8000-0000000000e3",
        "01800000-0000-7000-8000-0000000000e4",
    ];
    let (scope, progress) = legacy_request(&events, 41);
    insert_request(&mut conn, three, &scope, &progress, Some("ok")).await;
    insert_request(
        &mut conn,
        without_plan,
        &json!({"operation": "rows"}),
        &json!({"steps": {}}),
        Some("ok"),
    )
    .await;
    // A finished request whose plan lost its cut selects nothing again.
    insert_request(
        &mut conn,
        broken,
        &scope,
        &json!({"lifecycle": {"0": {"scope": {"by": "events", "events": []}}}}),
        Some("ok"),
    )
    .await;

    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: before,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    assert_eq!(
        population(&mut conn, one).await,
        Some(
            json!({"scope": {"by": "events", "events": ["01800000-0000-7000-8000-0000000000e1"]},
                    "count": 1, "position": 33})
        )
    );
    assert_eq!(
        population(&mut conn, three).await,
        Some(json!({"scope": {"by": "events", "events": events}, "count": 3, "position": 41}))
    );
    assert_eq!(population(&mut conn, without_plan).await, None);
    assert_eq!(population(&mut conn, broken).await, None);
}

#[devkit::test]
async fn an_unfinished_request_without_a_usable_plan_refuses_the_upgrade(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let before = before_delivery_steps(&mut conn).await;
    insert_request(
        &mut conn,
        "01800000-0000-7000-8000-000000000005",
        &json!({"steps": ["archive"], "operation": "rows"}),
        &json!({"lifecycle": {"0": {"scope": {"by": "events", "events": []}}}}),
        None,
    )
    .await;
    assert!(apply(&mut conn).await.is_err());
    let version: i32 = sqlx::query_scalar("SELECT max(version) FROM sinex_schema.applied")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(version, before, "the refused upgrade changed nothing");
    let log: Option<String> = sqlx::query_scalar("SELECT to_regclass('core.commit_log')::text")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(log.is_some());
}
