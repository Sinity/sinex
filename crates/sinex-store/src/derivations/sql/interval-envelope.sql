-- Visit the two edges of the current envelope. An interval strictly inside
-- them cannot extend either bound. Points have no live_intervals row, so
-- the event-start index also participates at the two edges.
WITH RECURSIVE previous AS MATERIALIZED (
  SELECT e.ts_orig, e.payload
  FROM core.events e
  WHERE $2::text IS NOT NULL
    AND e.event_type=$1 AND e.record_state='present' AND e.payload @> $4::jsonb
    AND e.ts_orig >= $5::timestamptz - interval '1 microsecond' * $7::bigint AND e.ts_orig < $5
    AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id=e.id)
  ORDER BY e.ts_orig DESC
  LIMIT 2
), bounds(lo, hi, expanded) AS (
  SELECT $5::timestamptz, $6::timestamptz, false
  -- A sole row following one unambiguous compatible predecessor already
  -- belongs to the predecessor's span. Ties and near-gap boundaries need
  -- the full fold because the payload keeps finer time than PostgreSQL.
  WHERE NOT EXISTS (
    SELECT FROM previous p
    WHERE p.ts_orig=(SELECT max(ts_orig) FROM previous) AND p.payload->>$3::text = $2
      AND core.payload_time(p.payload->>'ended_at') >= $5 - interval '1 microsecond' * ($7 - 3)
      AND (SELECT count(*) FROM previous WHERE ts_orig=p.ts_orig)=1
      AND (SELECT count(*) FROM core.events e
           WHERE e.event_type=$1 AND e.ts_orig=$5 AND e.record_state='present' AND e.payload @> $4::jsonb
             AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id=e.id))=1
  )
  UNION ALL
  SELECT next.lo, next.hi, true
  FROM bounds b
  CROSS JOIN LATERAL (
    SELECT least(b.lo, min(edge.started_at)) AS lo,
           greatest(b.hi, max(edge.ended_at)) AS hi
    FROM (
      SELECT i.started_at, i.ended_at
      FROM core.live_intervals i
      JOIN core.events e ON e.id=i.event_id AND e.event_type=i.event_type AND e.ts_orig=i.started_at
      WHERE i.event_type=$1 AND ($2::text IS NULL OR i.narrowing=$2)
        AND i.ended_at IS NOT NULL
        AND (tstzrange(i.started_at, i.ended_at, '[]') &&
             tstzrange(b.lo - interval '1 microsecond' * $7::bigint, b.lo, '[]')
          OR tstzrange(i.started_at, i.ended_at, '[]') &&
             tstzrange(b.hi, b.hi + interval '1 microsecond' * $7::bigint, '[]'))
        AND e.record_state='present' AND e.payload @> $4::jsonb
      UNION ALL
      SELECT e.ts_orig, e.ts_orig
      FROM core.events e
      WHERE $2 IS NOT NULL
        AND e.event_type=$1
        AND (e.ts_orig BETWEEN b.lo - interval '1 microsecond' * $7 AND b.lo
          OR e.ts_orig BETWEEN b.hi AND b.hi + interval '1 microsecond' * $7)
        AND e.payload->>$3::text = $2
        AND e.payload @> $4::jsonb AND e.record_state='present'
        AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id=e.id)
    ) edge
  ) next
  WHERE (NOT b.expanded OR $2 IS NOT NULL)
    AND (next.lo < b.lo OR next.hi > b.hi)
)
SELECT min(lo) AS start, max(hi) + interval '1 microsecond' * ($7 + 1) AS until
FROM bounds
