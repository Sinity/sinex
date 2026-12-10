ALTER VIEW audit.archived RENAME TO archived_v61;
ALTER TABLE audit.archive_changes ALTER COLUMN change_seq DROP IDENTITY;
CREATE TABLE audit.archived (
  event_id uuid PRIMARY KEY,
  change_seq bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
  archived_seq bigint NOT NULL,
  reason text NOT NULL CHECK (reason IN ('archive', 'replay', 'newer_reading', 'version_change', 'recomputed')),
  replaced_by uuid,
  operation_id uuid,
  archived_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX archived_operation ON audit.archived (operation_id) WHERE operation_id IS NOT NULL;
INSERT INTO audit.archived OVERRIDING SYSTEM VALUE SELECT * FROM audit.archived_v61;
SELECT setval(pg_get_serial_sequence('audit.archived', 'change_seq'),
              coalesce(max(change_seq), 1), count(*) > 0) FROM audit.archive_changes;
DROP INDEX audit.archive_changes_operation;
DROP INDEX raw.materials_blob;
DROP TRIGGER query_metadata ON raw.material_changes;
ALTER TABLE raw.materials ADD COLUMN status text NOT NULL DEFAULT 'live'
  CHECK (status IN ('live', 'archived', 'tombstoned')), ADD COLUMN status_operation uuid;
UPDATE raw.materials m SET status = c.status, status_operation = c.status_operation
FROM raw.material_state c WHERE m.id = c.id AND c.status_operation IS NOT NULL;
DROP VIEW raw.material_state;
