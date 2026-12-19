-- Expand both edges through touching intervals. A change seeds its own
-- extent. A boundary read also needs the next completed group, so seed
-- through its first start (or up to the clock when there is no next one).
WITH RECURSIVE matching AS NOT MATERIALIZED (
    SELECT e.id, e.event_type, e.ts_orig, e.payload
    FROM core.events e
    WHERE e.event_type = ANY($1)
      AND EXISTS (
          SELECT FROM unnest($1::text[], $2::jsonb[]) k(event_type, contains)
          WHERE e.event_type = k.event_type AND (k.contains = '{}'::jsonb OR (e.payload @> k.contains
            AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                            WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text)))
      )
), seed AS (
    SELECT $3::timestamptz AS lo, coalesce((
        SELECT e.ts_orig
        FROM matching e
        JOIN unnest($6::text[], $7::text[], $8::text[]) d(event_type, rule, field)
          ON d.event_type=e.event_type
        WHERE e.ts_orig > $4 AND e.ts_orig <= $5
          AND core.interval_end(d.rule, e.ts_orig, e.payload->d.field) <= $5
          AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id=e.id)
        ORDER BY e.ts_orig LIMIT 1
    ), $5::timestamptz, $4::timestamptz) AS hi
), bounds(lo, hi) AS (
    SELECT lo, hi FROM seed
    UNION ALL
    SELECT edge.lo, edge.hi
    FROM bounds b
    CROSS JOIN LATERAL (
        SELECT least(b.lo, min(i.started_at)) AS lo, greatest(b.hi, max(i.ended_at)) AS hi
        FROM core.live_intervals i
        JOIN matching e ON e.id=i.event_id AND e.event_type=i.event_type AND e.ts_orig=i.started_at
        WHERE i.event_type = ANY($1) AND i.ended_at IS NOT NULL
          AND ($5 IS NULL OR i.ended_at <= $5)
          AND (tstzrange(i.started_at, i.ended_at, '[]') @> b.lo
            OR tstzrange(i.started_at, i.ended_at, '[]') @> b.hi)
    ) edge
    WHERE edge.lo < b.lo OR edge.hi > b.hi
)
SELECT min(lo) AS "lo!", max(hi) AS "hi!" FROM bounds
