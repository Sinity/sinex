//! Archive history, the live count of each source, the live
//! intervals and the ranges live outputs cover are written together.
use crate::Result;
use sinex_model::{ArchiveReason, DbCheck};
use sqlx::PgConnection;
use uuid::Uuid;

/// A non-event change receives a writer position, not an Event.
pub(crate) async fn position(conn: &mut PgConnection) -> Result<i64> {
    crate::commit_log::allocate_position(conn).await
}

pub(crate) async fn archive_at(
    conn: &mut PgConnection,
    ids: &[Uuid],
    position: i64,
    reason: ArchiveReason,
    replacements: Option<&[Uuid]>,
    operation: Option<Uuid>,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    if replacements.is_some_and(|replacements| replacements.len() != ids.len()) {
        return Err(crate::Error::Invalid(
            "replacement IDs do not cover archived events".into(),
        ));
    }
    let first = ids.iter().min();
    let last = ids.iter().max();
    let applied = sqlx::query_scalar!(r#"WITH selected AS (
        SELECT DISTINCT ON (event_id) event_id, replaced_by, ordinal
        FROM unnest($1::uuid[],$2::uuid[]) WITH ORDINALITY AS r(event_id,replaced_by,ordinal)
        ORDER BY event_id, ordinal),
      added AS (
        INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason,replaced_by,operation_id)
        SELECT r.event_id,$3,true,$4,r.replaced_by,$5 FROM selected r
        WHERE NOT coalesce((SELECT c.archived FROM audit.archive_changes c
                            WHERE c.event_id=r.event_id ORDER BY c.commit_seq DESC LIMIT 1),false)
        ORDER BY r.ordinal
        RETURNING event_id,replaced_by),
      resolved AS (
        SELECT added.event_id, live.source FROM added
        -- A replaced reading's live row already names its replacement, a
        -- reading of the same record and so of the same source.
        LEFT JOIN LATERAL (
          SELECT source FROM core.live_equivalence
          WHERE event_id = coalesce(added.replaced_by, added.event_id) OFFSET 0
        ) live ON true),
      sources AS (
        SELECT source FROM resolved WHERE source IS NOT NULL
        UNION ALL
        SELECT e.source FROM core.events e JOIN resolved r ON r.event_id = e.id
        WHERE r.source IS NULL AND e.id = ANY($1) AND e.id >= $6 AND e.id <= $7),
      counted AS (
        UPDATE core.source_counts c SET events = c.events - left_live.n
        FROM (SELECT source, count(*) AS n FROM sources GROUP BY source) left_live
        WHERE c.source = left_live.source)
      SELECT event_id AS "event_id!" FROM added"#,
      ids,replacements,position,reason.as_db(),operation,first,last)
      .fetch_all(&mut *conn).await?;
    crate::live_intervals::archived(conn, ids).await?;
    crate::output_ranges::archived(conn, ids).await?;
    crate::status_readings::visibility_changed(conn, &applied, false).await?;
    // The input is no longer eligible for derivation. Its original reading
    // remains archived; the current-work diagnosis has no remaining owner.
    let inputs: Vec<String> = ids.iter().map(Uuid::to_string).collect();
    sqlx::query!(
        "DELETE FROM derivation.refusals WHERE input ? 'input' AND input->>'input'=ANY($1)",
        &inputs
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Take `events` out of the archive at `position`, under `operation`, and
/// count them live again. Returns the events that were archived.
pub(crate) async fn restore_at(
    conn: &mut PgConnection,
    events: &[Uuid],
    position: i64,
    operation: Uuid,
) -> Result<Vec<Uuid>> {
    let restored = sqlx::query_scalar!(
        r#"WITH restored AS (
        INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason,operation_id)
        SELECT event_id,$2,false,'restore',$3 FROM audit.archived WHERE event_id = ANY($1)
        RETURNING event_id),
      counted AS (
        UPDATE core.source_counts c SET events = c.events + back.n
        FROM (SELECT e.source, count(*) AS n FROM core.events e
              WHERE e.id IN (SELECT event_id FROM restored) GROUP BY e.source) back
        WHERE c.source = back.source)
      SELECT event_id AS "event_id!" FROM restored"#,
        events,
        position,
        operation
    )
    .fetch_all(&mut *conn)
    .await?;
    crate::live_intervals::restored(conn, &restored).await?;
    crate::status_readings::visibility_changed(conn, &restored, true).await?;
    Ok(restored)
}
