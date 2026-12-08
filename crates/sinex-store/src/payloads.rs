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
    Ok(sqlx::query_scalar!(
        r#"SELECT e.payload AS "payload!"
           FROM core.events e JOIN core.live_equivalence le ON le.event_id = e.id
           WHERE e.event_type = $1 AND e.payload #>> $2::text[] = ANY($3::text[])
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

/// The readings in `read`'s scopes admitted, archived or restored after its
/// position: what changed under a plan made from that read. With `classes`,
/// only readings of those classes count.
pub async fn changed_since_read(
    conn: &mut PgConnection,
    read: &sinex_model::planned_read::PlannedRead,
    classes: Option<&[String]>,
) -> Result<Vec<sinex_model::EventId>> {
    let mut changed = Vec::new();
    for scope in &read.scopes {
        let contains = scope.test == sinex_model::planned_read::Test::Contains;
        let ids: Vec<uuid::Uuid> = sqlx::query_scalar!(
            r#"WITH changed AS (
                 SELECT e.id, e.commit_seq AS seq FROM core.events e
                 WHERE e.commit_seq > $1 AND e.event_type = $2
                 UNION ALL
                 SELECT c.event_id, c.commit_seq FROM audit.archive_changes c
                 WHERE c.commit_seq > $1
               )
               SELECT e.id AS "id!" FROM changed c JOIN core.events e ON e.id = c.id
               WHERE e.event_type = $2 AND ($6::text[] IS NULL OR e.class = ANY($6))
                 AND CASE WHEN $5 THEN (e.payload #> $3::text[]) ?| $4::text[]
                          ELSE e.payload #>> $3::text[] = ANY($4::text[]) END
               GROUP BY e.id ORDER BY min(c.seq)"#,
            read.position,
            scope.kind,
            &scope.field,
            &scope.values,
            contains,
            classes as Option<&[String]>
        )
        .fetch_all(&mut *conn)
        .await?;
        changed.extend(ids.into_iter().map(sinex_model::EventId));
    }
    changed.sort_unstable();
    changed.dedup();
    Ok(changed)
}
