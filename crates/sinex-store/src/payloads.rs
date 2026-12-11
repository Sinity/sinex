//! Reading event payloads by field, for code that keeps its current state as
//! events and reads it back (the media library). The caller names the event
//! type and the payload path; this module knows neither. "Live" is the live
//! reading of each keyed record (`core.live_equivalence`).
#[cfg(test)]
mod tests;

use crate::Result;
use serde_json::Value;
use sqlx::PgConnection;

/// Which live readings to read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordStates {
    /// Only records present at their source (not removed or withdrawn).
    Present,
    /// Present or removed.
    Any,
}

/// The fields indexed for copy lookup.
pub enum CopyField {
    Content,
    Path,
}

/// Live copy payloads matching a content name or path, in commit order.
pub async fn live_copies(
    conn: &mut PgConnection,
    field: CopyField,
    values: &[String],
) -> Result<Vec<Value>> {
    let field = match field {
        CopyField::Content => "content",
        CopyField::Path => "path",
    };
    Ok(sqlx::query_file_scalar!(
        "src/payloads/live_copies.sql",
        field,
        values,
        sinex_schema::COPY_FIELDS_EVENT_TYPE,
    )
    .fetch_all(&mut *conn)
    .await?)
}

impl RecordStates {
    fn present_only(self) -> bool {
        self == RecordStates::Present
    }
}

fn path(p: &[&str]) -> Vec<String> {
    p.iter().map(|s| (*s).to_owned()).collect()
}

/// Read live payloads of one kind from the exact key of a derivation, in commit order.
pub async fn live_derived(
    conn: &mut PgConnection,
    derivation: &str,
    key: &Value,
    event_type: &str,
) -> Result<Vec<Value>> {
    Ok(
        sqlx::query_file_scalar!("src/payloads/live_derived.sql", derivation, key, event_type)
            .fetch_all(&mut *conn)
            .await?,
    )
}

/// Live payloads of `event_type` whose text at `field` (a payload path) is
/// one of `values`, in commit order.
pub async fn live_where(
    conn: &mut PgConnection,
    event_type: &str,
    field: &[&str],
    values: &[String],
    state: RecordStates,
) -> Result<Vec<Value>> {
    live_where_matching(conn, event_type, field, values, state, false).await
}

/// Live matching payloads visible under the connection's grants.
pub async fn live_where_visible(
    conn: &mut PgConnection,
    event_type: &str,
    field: &[&str],
    values: &[String],
    state: RecordStates,
) -> Result<Vec<Value>> {
    live_where_matching(conn, event_type, field, values, state, true).await
}

async fn live_where_matching(
    conn: &mut PgConnection,
    event_type: &str,
    field: &[&str],
    values: &[String],
    state: RecordStates,
    require_grant: bool,
) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT e.payload AS "payload!"
           FROM core.events e JOIN core.live_equivalence le ON le.event_id = e.id
           WHERE e.event_type = $1 AND e.payload #>> $2::text[] = ANY($3::text[])
             AND (NOT $4 OR e.record_state = 'present')
             AND (NOT $5 OR core.class_visible(e.class))
           ORDER BY e.commit_seq"#,
        event_type,
        &path(field),
        values,
        state.present_only(),
        require_grant
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// Live payloads of `event_type` whose array at `field` holds any of
/// `values`, in commit order.
pub async fn live_containing(
    conn: &mut PgConnection,
    event_type: &str,
    field: &[&str],
    values: &[String],
    state: RecordStates,
) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT e.payload AS "payload!"
           FROM core.events e JOIN core.live_equivalence le ON le.event_id = e.id
           WHERE e.event_type = $1 AND (e.payload #> $2::text[]) ?| $3::text[]
             AND (NOT $4 OR e.record_state = 'present')
           ORDER BY e.commit_seq"#,
        event_type,
        &path(field),
        values,
        state.present_only()
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// Every live payload of `event_type`, in commit order.
pub async fn live_all(
    conn: &mut PgConnection,
    event_type: &str,
    state: RecordStates,
) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT e.payload AS "payload!"
           FROM core.events e JOIN core.live_equivalence le ON le.event_id = e.id
           WHERE e.event_type = $1 AND (NOT $2 OR e.record_state = 'present')
           ORDER BY e.commit_seq"#,
        event_type,
        state.present_only()
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// Every reading of `event_type` with `field` equal to `value`, live and
/// archived, in commit order: a record's history.
pub async fn history(
    conn: &mut PgConnection,
    event_type: &str,
    field: &[&str],
    value: &str,
) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT e.payload AS "payload!"
           FROM core.events e
           WHERE e.event_type = $1 AND e.payload #>> $2::text[] = $3
           ORDER BY e.commit_seq"#,
        event_type,
        &path(field),
        value
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// What changed under a planned read since its position.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadChanges {
    /// The store's last commit position when the check ran.
    pub head: i64,
    /// Readings in a scope admitted, archived or restored after the position,
    /// in the order of their first such change.
    pub readings: Vec<sinex_model::EventId>,
    /// Tombstones of a scope's kind after the position. Their payloads are
    /// gone, so any of them counts: whether it was in a scope is unknowable.
    pub tombstoned: u64,
    /// The position is after this store's last commit: it was read from
    /// another history (a store restored from an older backup since).
    pub ahead: bool,
}

impl ReadChanges {
    pub fn unchanged(&self) -> bool {
        self.readings.is_empty() && self.tombstoned == 0 && !self.ahead
    }
}

/// What changed under `read` after its position: readings of its scopes
/// admitted, archived or restored, tombstones of its kinds, or a position
/// this store has not reached. With `classes`, only readings and tombstones
/// of those classes count. One statement does the whole check, so a
/// statement timeout bounds all of it; its work is proportional to the
/// changes after the position, scanned once for all scopes.
pub async fn changed_since_read(
    conn: &mut PgConnection,
    read: &sinex_model::planned_read::PlannedRead,
    classes: Option<&[String]>,
) -> Result<ReadChanges> {
    let scopes = serde_json::to_value(&read.scopes).expect("scopes serialize");
    let row = sqlx::query_file!(
        "src/payloads/changed_since_read.sql",
        read.position,
        scopes,
        classes as Option<&[String]>
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(ReadChanges {
        head: row.head,
        readings: row.readings.into_iter().map(sinex_model::EventId).collect(),
        tombstoned: u64::try_from(row.tombstoned).unwrap_or_default(),
        ahead: row.head < read.position,
    })
}

/// [`changed_since_read`] within `budget`, inside the caller's transaction:
/// `None` when the check took longer. A statement cancelled by the budget
/// aborts the transaction, so the caller rolls back; otherwise the
/// transaction's statement timeout is as it was.
pub async fn changed_since_read_within(
    conn: &mut PgConnection,
    read: &sinex_model::planned_read::PlannedRead,
    classes: Option<&[String]>,
    budget: std::time::Duration,
) -> Result<Option<ReadChanges>> {
    let read = read.clone();
    let classes = classes.map(<[String]>::to_vec);
    within_statement_timeout(conn, budget, move |conn| {
        Box::pin(async move { changed_since_read(conn, &read, classes.as_deref()).await })
    })
    .await
}

/// Run a bounded database check in an open transaction. On timeout the
/// transaction is aborted and its caller must roll it back.
pub async fn within_statement_timeout<T>(
    conn: &mut PgConnection,
    budget: std::time::Duration,
    check: impl for<'c> FnOnce(&'c mut PgConnection) -> futures::future::BoxFuture<'c, Result<T>>,
) -> Result<Option<T>> {
    let previous: String =
        sqlx::query_scalar!(r#"SELECT current_setting('statement_timeout') AS "setting!""#)
            .fetch_one(&mut *conn)
            .await?;
    crate::lifecycle::set_batch_statement_timeout(conn, budget).await?;
    match check(conn).await {
        Ok(changes) => {
            sqlx::query!("SELECT set_config('statement_timeout', $1, true)", previous)
                .fetch_one(&mut *conn)
                .await?;
            Ok(Some(changes))
        }
        Err(error)
            if matches!(
                crate::failure::admission_database_failure(&error),
                Some(crate::failure::AdmissionDatabaseFailure::Cancelled(_))
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
