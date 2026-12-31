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
    SELECT e.*
    FROM core.events e
    WHERE e.event_type = ANY($1::text[])
      AND e.ts_orig >= $3::timestamptz
      AND e.ts_orig < coalesce($4::timestamptz, 'infinity')
      AND EXISTS (SELECT FROM unnest($1::text[], $2::jsonb[]) k(event_type, contains)
                  WHERE k.event_type = e.event_type AND e.payload @> k.contains)
      AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id = e.id)
      AND (cardinality($6::jsonb[]) = 0 OR e.event_type = ANY($7::text[]) OR e.payload @> ANY($6))
    -- Only a bounded page needs a timestamp cut before the rule join.
    ORDER BY CASE WHEN $5::bigint IS NOT NULL THEN e.ts_orig END
    FETCH FIRST $5 ROWS WITH TIES
) e
LEFT JOIN rules r ON r.name = e.event_type AND r.version = e.kind_version
-- The whole day is sorted once with its predecessors in Fold::advance_if.
-- Routed interruptions and forward pages stream in timestamp order.
ORDER BY CASE WHEN $5 IS NOT NULL OR cardinality($6) > 0 THEN e.ts_orig END
