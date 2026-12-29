-- Ranged key discovery needs only indexed positions. The shared reader
-- fetches and charges each payload after selection.
SELECT s.id, s.event_type, s.ts_orig AS "ts_orig!", s.commit_seq AS "commit_seq!"
FROM core.events s
WHERE s.event_type = ANY($1)
  AND s.ts_orig >= coalesce($2::timestamptz, '-infinity')
  AND s.ts_orig < coalesce($3::timestamptz, 'infinity')
  AND (s.ts_orig, s.commit_seq) > (coalesce($2::timestamptz, '-infinity'), $4)
  AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = s.id)
ORDER BY s.ts_orig, s.commit_seq
LIMIT $5
