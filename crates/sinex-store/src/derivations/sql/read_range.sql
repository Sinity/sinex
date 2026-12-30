-- Many events in the window share one rule. Read the selected kinds once,
-- including historical versions, even for a generic plan that expects a
-- narrow window. A reading without a registry entry still has no rule.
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
FROM (
  SELECT * FROM core.events
  WHERE event_type = ANY($1::text[])
    AND ts_orig >= coalesce($2::timestamptz, '-infinity')
    AND ts_orig < coalesce($3::timestamptz, 'infinity')
  UNION ALL
  SELECT * FROM core.events
  WHERE $5 AND event_type = ANY($1) AND ts_orig IS NULL
) e
LEFT JOIN rules r ON r.name = e.event_type AND r.version = e.kind_version
WHERE EXISTS (
  SELECT 1 FROM unnest($1::text[], $4::jsonb[]) AS k(event_type, contains)
  WHERE k.event_type = e.event_type
    AND (k.contains = '{}'::jsonb OR (e.payload @> k.contains
         AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                         WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text)))
)
AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
