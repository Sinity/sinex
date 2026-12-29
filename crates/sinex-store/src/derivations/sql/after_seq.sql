-- Positions only: payloads are read afterwards, once, by ID, kind and time.
-- Only the production stream ($5) follows restore notifications.
-- One restore gives all its readings one position, so the cursor is
-- (position, event ID); a NULL event ID ($4) covers the whole position.
SELECT q.id AS "id!", q.seq AS "commit_seq!", q.event_type AS "event_type!", q.ts_orig FROM (
  SELECT s.id, s.commit_seq AS seq, s.event_type, s.ts_orig
  FROM core.events s
  WHERE (s.commit_seq, s.id) > ($2, coalesce($4::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
    AND s.event_type = ANY($1)
    AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = s.id)
  UNION ALL
  SELECT c.event_id AS id, c.commit_seq AS seq, s.event_type, s.ts_orig
  FROM audit.archive_changes c JOIN core.events s ON s.id = c.event_id
  WHERE $5::boolean AND (c.commit_seq, c.event_id) > ($2, coalesce($4::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
    AND NOT c.archived AND s.event_type = ANY($1)
    AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = s.id)
  ORDER BY seq, id LIMIT $3
) q
ORDER BY q.seq, q.id
