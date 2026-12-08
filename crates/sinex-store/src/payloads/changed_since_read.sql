-- Readings of one scope admitted, archived or restored after a position.
-- Both branches read only rows after the position through their commit-order
-- indexes, so the cost follows the number of changes since then.
WITH changed AS (
  SELECT e.id, e.commit_seq AS seq FROM core.events e
  WHERE e.commit_seq > $1 AND e.event_type = $2
  UNION ALL
  SELECT c.event_id, c.commit_seq FROM audit.archive_changes c
  WHERE c.commit_seq > $1
)
SELECT e.id AS "id!" FROM changed c JOIN core.events e ON e.id = c.id
WHERE e.event_type = $2 AND ($6::text[] IS NULL OR e.class = ANY($6))
  AND CASE WHEN $5 THEN (e.payload #> $3::text[]) ?| $4::text[]
           ELSE e.payload #>> $3::text[] = ANY($4::text[]) END
GROUP BY e.id ORDER BY min(c.seq)
