-- Everything a planned read's check needs, in one statement, so one
-- statement timeout bounds the whole check: the store's head, the readings
-- of any scope admitted, archived or restored after the position, and the
-- tombstones of the scopes' kinds after it. Both reading branches start from
-- rows after the position through their commit-order indexes and scan that
-- gap once for all scopes; an archive change finds its reading by ID, one
-- lookup per change. The cost follows the number of changes since the
-- position, never the size of a kind or the number of scopes.
WITH scopes AS MATERIALIZED (
  SELECT s.kind,
         ARRAY(SELECT jsonb_array_elements_text(s.field)) AS field,
         ARRAY(SELECT jsonb_array_elements_text(s."values")) AS vals,
         s.test = 'contains' AS contains
  FROM jsonb_to_recordset($2::jsonb) AS s(kind text, field jsonb, "values" jsonb, test text)
),
kinds AS MATERIALIZED (SELECT array_agg(DISTINCT kind) AS names FROM scopes),
archived AS MATERIALIZED (
  SELECT c.event_id AS id, c.commit_seq AS seq FROM audit.archive_changes c
  WHERE c.commit_seq > $1
),
candidates AS (
  SELECT e.id, e.commit_seq AS seq, e.event_type, e.class, e.payload
  FROM core.events e CROSS JOIN kinds k
  WHERE e.commit_seq > $1 AND e.event_type = ANY(k.names)
  UNION ALL
  SELECT a.id, a.seq, e.event_type, e.class, e.payload
  FROM archived a CROSS JOIN kinds k
  CROSS JOIN LATERAL (
    SELECT e.event_type, e.class, e.payload FROM core.events e
    WHERE e.id = a.id AND e.event_type = ANY(k.names) OFFSET 0
  ) e
),
changed AS (
  SELECT q.id, min(q.seq) AS seq FROM candidates q
  WHERE ($3::text[] IS NULL OR q.class = ANY($3))
    AND EXISTS (
      SELECT 1 FROM scopes s
      WHERE s.kind = q.event_type
        AND CASE WHEN s.contains THEN (q.payload #> s.field) ?| s.vals
                 ELSE q.payload #>> s.field = ANY(s.vals) END)
  GROUP BY q.id
)
SELECT
  (SELECT c.value FROM core.counters c WHERE c.name = 'commit_seq') AS "head!",
  (SELECT coalesce(array_agg(ch.id ORDER BY ch.seq), '{}') FROM changed ch) AS "readings!",
  (SELECT count(*) FROM core.event_tombstones t CROSS JOIN kinds k
   WHERE t.commit_seq > $1 AND t.event_type = ANY(k.names)
     AND ($3::text[] IS NULL OR t.class = ANY($3))) AS "tombstoned!"
