use super::*;
use sqlx::Connection;

async fn scalar(db: &devkit::pg::TestDatabase, fragment: SqlFragment) -> serde_json::Value {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let (sql, values) = fragment.render();
    bind_scalar(sqlx::query_scalar(&sql), values)
        .fetch_one(&mut conn)
        .await
        .unwrap()
}

/// Each value reaches the placeholder where it was pushed, across nesting.
#[devkit::test]
async fn nested_parameters_reach_their_own_placeholders(db: devkit::pg::TestDatabase) {
    let mut inner = SqlFragment::text("");
    inner.param(41i64).push("::bigint + 1");
    let mut outer = SqlFragment::text("SELECT jsonb_build_array(");
    outer
        .param("a")
        .push("::text, ")
        .append(inner.parenthesized())
        .push(", ")
        .param(true)
        .push("::boolean)");
    assert_eq!(scalar(&db, outer).await, serde_json::json!(["a", 42, true]));
}

/// Joined fragments keep every value in order past single-digit placeholders.
#[devkit::test]
async fn joined_parameters_stay_in_order_past_nine(db: devkit::pg::TestDatabase) {
    let parts = (0..12i64)
        .map(|i| {
            let mut f = SqlFragment::text("");
            f.param(i * 10).push("::bigint");
            f
        })
        .collect();
    let mut sql = SqlFragment::text("SELECT jsonb_build_array");
    sql.append(SqlFragment::join(parts, ", ").parenthesized());
    assert_eq!(
        scalar(&db, sql).await,
        serde_json::json!([0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110])
    );
}
