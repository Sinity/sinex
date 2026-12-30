-- Positions only: payloads are read afterwards, once, by ID, kind and time.
-- Only the production stream ($4) follows restore notifications.
-- One restore gives all its readings one position, so the cursor is
-- (position, event ID); a NULL event ID ($3) covers the whole position.
SELECT q.seq, q.id, q.event_type, q.ts_orig FROM (
  SELECT s.id, s.commit_seq AS seq, s.event_type, s.ts_orig
  FROM core.events s
  -- Chunk skipping needs a scalar lower bound. Keep the whole boundary
  -- commit eligible until the tuple comparison resolves ties.
  WHERE s.commit_seq >= {seq}
    AND (s.commit_seq, s.id) > ({seq}, coalesce($3::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
    AND s.event_type = ANY($1)
    AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = s.id)
  UNION ALL
  SELECT c.event_id AS id, c.commit_seq AS seq, s.event_type, s.ts_orig
  FROM audit.archive_changes c
  -- A restored event can be much older than its change. Drive the unique
  -- ID lookup from the restore, so an empty tail opens no event chunks.
  CROSS JOIN LATERAL (
    SELECT e.event_type, e.ts_orig FROM core.events e
    WHERE e.id = c.event_id AND e.event_type = ANY($1)
    LIMIT 1
  ) s
  WHERE $4::boolean AND (c.commit_seq, c.event_id) > ({seq}, coalesce($3::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
    AND NOT c.archived
    AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = c.event_id)
  ORDER BY seq, id LIMIT $2
) q
ORDER BY q.seq, q.id
