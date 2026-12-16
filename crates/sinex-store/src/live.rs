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

/// The live `capture.gap` records of these sources whose class the caller
/// may see, in commit order. A payload the caller may not read arrives
/// withheld, so its bounds are unknown to that caller.
pub async fn capture_gaps(
    conn: &mut PgConnection,
    sources: &[String],
) -> Result<Vec<(String, Option<Value>)>> {
    Ok(sqlx::query!(
        r#"SELECT e.source AS "source!", e.payload FROM core.visible_events e
           WHERE e.event_type = 'capture.gap' AND e.source = ANY($1)
             AND core.class_visible(e.class)
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
           ORDER BY e.commit_seq, e.id"#,
        sources
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|row| (row.source, row.payload))
    .collect())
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
        .map_err(|_| crate::Error::Invalid("record offset beyond i64".into()))?;
    let output = i64::try_from(output)
        .map_err(|_| crate::Error::Invalid("output number beyond i64".into()))?;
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
