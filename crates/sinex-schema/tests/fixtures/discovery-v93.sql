-- Explicit reversal rehearsal on an isolated v94 database, with writers stopped.
BEGIN;
DO $$
BEGIN
  IF NOT pg_try_advisory_xact_lock(8316299569006072404) THEN
    RAISE EXCEPTION 'stop the writer before reversing discovery boundaries';
  END IF;
  IF (SELECT version FROM sinex_schema.applied ORDER BY version DESC LIMIT 1) IS DISTINCT FROM 94
     OR NOT EXISTS (SELECT FROM sinex_schema.applied WHERE version=94 AND declaration_hash='cea75a0f2c67779902b26dc5409d89139c908c96c5724431b22c8afca5aa49ba')
  THEN
    RAISE EXCEPTION 'expected the v94 declaration';
  END IF;
  -- Restore v93 receipt times, including rows admitted since the upgrade.
  UPDATE core.coverage_readings c SET seen_at = uuid_extract_timestamp(c.event_id)
    WHERE c.seen_at IS NULL AND NOT c.missing
      AND (SELECT e.payload->>'bounded_by' FROM core.events e WHERE e.id=c.event_id)
          = 'discovery; no read attempt';
END $$;
DELETE FROM sinex_schema.applied WHERE version=94;
INSERT INTO sinex_schema.applied(version,declaration_hash)
VALUES (93,'0c893779b1e8e57cb267ced85da92a8bb67adaf5a561b928b3393eb996844e46')
ON CONFLICT(version) DO UPDATE SET declaration_hash=EXCLUDED.declaration_hash;
COMMIT;
