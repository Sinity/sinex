-- Count the same entries as the per-event reader, without loading their
-- payloads or ordering them. A restored input can arrive at a new position.
-- A NULL $4 covers the whole commit. Keep a scalar bound for chunk skipping.
-- Each part stops after $3 matching entries. Its cost is bounded by $3 plus
-- the archived or other-kind rows it scans past on the way; the caller
-- reports a count reaching $3 as a lower bound.
SELECT
  (SELECT count(*) FROM (
     SELECT 1 FROM core.events e
     WHERE e.commit_seq >= $2
       AND (e.commit_seq, e.id) > ($2, coalesce($4::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
       AND e.event_type = ANY($1::text[])
       AND (SELECT a.event_id FROM audit.archived a WHERE a.event_id = e.id) IS NULL
     LIMIT $3) live)
  +
  (SELECT count(*) FROM (
     SELECT 1 FROM audit.archive_changes c
     WHERE c.commit_seq >= $2
       AND (c.commit_seq, c.event_id) > ($2, coalesce($4::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
       AND NOT c.archived
       AND (SELECT a.event_id FROM audit.archived a WHERE a.event_id = c.event_id) IS NULL
       AND (SELECT e.id FROM core.events e WHERE e.id = c.event_id AND e.event_type = ANY($1::text[])) IS NOT NULL
     LIMIT $3) restored)
  AS "waiting!"
