-- Probe the (event_type, ts_orig) index once per distinct kind. Each kind's
-- first page contains every row it could contribute to the merged page.
-- Keep timestamp ties at both limits, even across kinds and overlapping filters.
WITH rules AS MATERIALIZED (
  SELECT name, version, replace_rule
  FROM registry.event_types WHERE name = ANY($1::text[])
)
SELECT e.id AS "id!",
       e.event_type AS "event_type!",
       e.kind_version AS "kind_version!",
       e.validation AS "validation!",
       e.source AS "source!",
       e.material_id,
       e.record_offset,
       e.output_index AS "output_index!",
       CASE WHEN e.material_id IS NULL THEN core.event_parent_ids(e.id) END AS "parents?",
       e.ts_orig,
       e.ts_quality AS "ts_quality!",
       e.ts_precision,
       e.ts_until,
       e.payload AS "payload!",
       e.equivalence_key,
       e.reading_order AS "reading_order!",
       e.record_hash AS "record_hash!",
       e.record_state AS "record_state!",
       e.class AS "class!",
       e.commit_seq AS "commit_seq!",
       r.replace_rule AS "replace_rule?"
FROM (SELECT DISTINCT unnest($1::text[]) AS name) kind
CROSS JOIN LATERAL (
  SELECT e.*
  FROM core.events e
  WHERE e.event_type = kind.name
    AND e.ts_orig >= coalesce($3::timestamptz, '-infinity')
    AND e.ts_orig < $4::timestamptz
    AND e.payload @> ANY($5::jsonb[])
    AND EXISTS (SELECT FROM unnest($1::text[], $2::jsonb[]) k(event_type, contains)
                WHERE k.event_type = e.event_type AND e.payload @> k.contains)
    AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id = e.id)
  ORDER BY e.ts_orig DESC
  FETCH FIRST $6 ROWS WITH TIES
) e
LEFT JOIN rules r ON r.name = e.event_type AND r.version = e.kind_version
ORDER BY e.ts_orig DESC
FETCH FIRST $6 ROWS WITH TIES
