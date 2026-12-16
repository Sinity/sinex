//! Current reading and material state is a read of their recorded transitions.
//!
//! `core.events` holds live and archived readings in place. `audit.archive_changes`
//! records every archive and restore with position, time, reason and operation;
//! `audit.archived` selects the latest transition of each archived reading, and
//! its unique `(event_id, commit_seq)` index serves as-of reads in both
//! directions. `core.event_tombstones` holds skeletons with the key hash and
//! both positions; a check leaves older rows with unknown position or class
//! and requires complete metadata on every later write.
//! `raw.material_changes` records material moves, read through
//! `raw.material_state`. An operation is a row of `core.operations`, written
//! by its first batch.
use sqlx::{Executor, PgConnection};

pub(crate) const ARCHIVE_OPERATION: &str = "CREATE INDEX archive_changes_operation ON audit.archive_changes (operation_id, event_id) WHERE archived AND operation_id IS NOT NULL";
pub(crate) const MATERIALS_BLOB: &str = "CREATE INDEX materials_blob ON raw.materials (blob)";

/// Tombstones supersede the latest archive transition without erasing it.
pub(crate) const ARCHIVED: &str = "CREATE VIEW audit.archived AS
SELECT c.event_id, c.change_seq, c.commit_seq AS archived_seq, c.reason,
       c.replaced_by, c.operation_id, c.recorded_at AS archived_at
FROM audit.archive_changes c
WHERE c.archived
  AND NOT EXISTS (SELECT 1 FROM audit.archive_changes later
                  WHERE later.event_id = c.event_id AND later.commit_seq > c.commit_seq)
  AND NOT EXISTS (SELECT 1 FROM core.event_tombstones t WHERE t.event_id = c.event_id)";

/// A registered material starts live. Only an actual move records a change.
pub(crate) const MATERIAL_STATE: &str = "CREATE VIEW raw.material_state AS
SELECT m.*, coalesce(c.status, 'live') AS status, c.operation_id AS status_operation
FROM raw.materials m
LEFT JOIN LATERAL (
  SELECT status, operation_id FROM raw.material_changes
  WHERE material_id = m.id ORDER BY commit_seq DESC LIMIT 1
) c ON true";

pub(crate) async fn upgrade(conn: &mut PgConnection) -> Result<(), crate::Error> {
    conn.execute("ALTER TABLE audit.archived RENAME TO archived_v60")
        .await?;
    conn.execute(ARCHIVED).await?;
    // Version 60 wrote each pair atomically. Refuse a divergent pair before
    // discarding evidence, rather than guessing which answer to expose.
    conn.execute(
        "DO $$ BEGIN
           IF EXISTS (
             SELECT 1 FROM audit.archived_v60 previous
             FULL JOIN audit.archived current USING (event_id)
             WHERE previous IS DISTINCT FROM current
           ) THEN
             RAISE EXCEPTION 'schema 61: current archive and archive history disagree';
           END IF;
           IF EXISTS (
             SELECT 1
             FROM (SELECT id, status, status_operation FROM raw.materials
                   WHERE status <> 'live' OR status_operation IS NOT NULL) previous
             FULL JOIN (SELECT DISTINCT ON (material_id) material_id, status, operation_id
                        FROM raw.material_changes ORDER BY material_id, commit_seq DESC) current
               ON current.material_id = previous.id
             WHERE (previous.id, previous.status, previous.status_operation)
               IS DISTINCT FROM (current.material_id, current.status, current.operation_id)
           ) THEN
             RAISE EXCEPTION 'schema 61: current material status and material history disagree';
           END IF;
         END $$",
    )
    .await?;
    conn.execute("ALTER TABLE audit.archive_changes ALTER COLUMN change_seq ADD GENERATED ALWAYS AS IDENTITY")
        .await?;
    // Consumed identities include rolled-back writes and a tail may have
    // been published already. Transfer the allocator, not just max(change_seq).
    conn.execute(
        "SELECT setval(pg_get_serial_sequence('audit.archive_changes', 'change_seq'),
                       greatest(old.last_value, coalesce(history.last, 1)),
                       old.is_called OR history.last IS NOT NULL)
         FROM audit.archived_change_seq_seq old
         CROSS JOIN (SELECT max(change_seq) AS last FROM audit.archive_changes) history",
    )
    .await?;
    conn.execute(ARCHIVE_OPERATION).await?;
    // Replace the views' dependencies in place, preserving their identities
    // and grants. A dependency outside the declared schema makes DROP refuse.
    for view in crate::description::Description::current().views {
        conn.execute(
            view.statement
                .replacen("CREATE VIEW", "CREATE OR REPLACE VIEW", 1)
                .as_str(),
        )
        .await?;
    }
    conn.execute("DROP TABLE audit.archived_v60").await?;
    conn.execute("ALTER TABLE raw.materials DROP COLUMN status, DROP COLUMN status_operation")
        .await?;
    conn.execute(MATERIAL_STATE).await?;
    conn.execute(MATERIALS_BLOB).await?;
    conn.execute(crate::query_cursors::trigger("raw.material_changes").as_str())
        .await?;
    Ok(())
}
