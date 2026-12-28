//! Live events read through the caller's visibility (`core.visible_events`),
//! for commands that check the events they cite.
use crate::Result;
use serde_json::Value;
use sinex_model::RecordLocation;
use sqlx::PgConnection;
use uuid::Uuid;

/// A live event's class and its payload as the caller may see it.
pub async fn class_and_payload(
    conn: &mut PgConnection,
    id: Uuid,
) -> Result<Option<(String, Option<Value>)>> {
    Ok(sqlx::query!(
        r#"SELECT e.class AS "class!", e.payload FROM core.visible_events e
           WHERE e.id = $1 AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
        id
    )
    .fetch_optional(&mut *conn)
    .await?
    .map(|row| (row.class, row.payload)))
}

/// Where each of these events is in its lifecycle now, as the caller may
/// know it: `live`, `archived`, `tombstoned` or `withheld`.
pub async fn states(conn: &mut PgConnection, ids: &[Uuid]) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT CASE
             WHEN coalesce(e.class, t.class) IS NULL
               OR NOT core.class_visible(coalesce(e.class, t.class)) THEN 'withheld'
             WHEN t.event_id IS NOT NULL THEN 'tombstoned'
             WHEN EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id) THEN 'archived'
             ELSE 'live' END AS "state!"
           FROM unnest($1::uuid[]) WITH ORDINALITY AS asked(id, position)
           LEFT JOIN core.visible_events e ON e.id = asked.id
           LEFT JOIN core.event_tombstones t ON t.event_id = asked.id
           ORDER BY asked.position"#,
        ids
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// One live event of a listed type.
pub struct LiveEvent {
    pub id: Uuid,
    pub event_type: String,
    pub kind_version: i64,
    pub validation: String,
    pub payload: Option<Value>,
}

/// Every live event of these types, in commit order.
pub async fn of_types(conn: &mut PgConnection, types: &[String]) -> Result<Vec<LiveEvent>> {
    Ok(sqlx::query_as!(
        LiveEvent,
        r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.payload FROM core.visible_events e
           WHERE e.event_type = ANY($1)
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
           ORDER BY e.commit_seq, e.id"#,
        types
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// The live event read from the record at `location`, output `output`.
pub async fn at(
    conn: &mut PgConnection,
    location: RecordLocation,
    output: u64,
) -> Result<Option<Uuid>> {
    let record_offset = i64::try_from(location.record_offset)
        .map_err(|error| crate::Error::Invalid(format!("record offset beyond i64: {error}")))?;
    let output = i64::try_from(output)
        .map_err(|error| crate::Error::Invalid(format!("output number beyond i64: {error}")))?;
    Ok(sqlx::query_scalar!(
        r#"SELECT e.id AS "id!" FROM core.visible_events e
           WHERE e.material_id = $1 AND e.record_offset = $2 AND e.output_index = $3
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
        location.material.0,
        record_offset,
        output
    )
    .fetch_optional(&mut *conn)
    .await?)
}
