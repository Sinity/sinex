-- Readings of one scope admitted, archived or restored after a position.
-- Both branches start from rows after the position through their
-- commit-order indexes; an archive change finds its reading by ID, one
-- lookup per change. The cost follows the number of changes since the
-- position, never the size of the kind.
WITH archived AS MATERIALIZED (
  SELECT c.event_id AS id, c.commit_seq AS seq FROM audit.archive_changes c
  WHERE c.commit_seq > $1
)
SELECT q.id AS "id!" FROM (
  SELECT e.id, e.commit_seq AS seq, e.class, e.payload FROM core.events e
  WHERE e.commit_seq > $1 AND e.event_type = $2
  UNION ALL
  SELECT a.id, a.seq, e.class, e.payload FROM archived a
  CROSS JOIN LATERAL (
    SELECT e.class, e.payload FROM core.events e
    WHERE e.id = a.id AND e.event_type = $2 OFFSET 0
  ) e
) q
WHERE ($6::text[] IS NULL OR q.class = ANY($6))
  AND CASE WHEN $5 THEN (q.payload #> $3::text[]) ?| $4::text[]
           ELSE q.payload #>> $3::text[] = ANY($4::text[]) END
GROUP BY q.id ORDER BY min(q.seq)
