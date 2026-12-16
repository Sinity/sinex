use super::*;
use sqlx::Connection;

mod changes;

mod pages;

/// A page of every kind after `after`. Outside one repeatable-read snapshot, a
/// statement planned before a commit can miss that commit's new chunk while
/// its head covers it, so production readers use `after_in_one_snapshot`.
pub(crate) async fn after(
    conn: &mut PgConnection,
    after: i64,
    limit: i64,
    bytes: i64,
) -> Result<Page> {
    after_wanted(conn, after, limit, bytes, |_, _| true).await
}
