-- Probe the (event_type, ts_orig) index once per distinct kind. Each kind's
-- first page contains every row it could contribute to the merged page.
-- Keep timestamp ties at both limits, even across kinds and overlapping filters.
SELECT e.id AS "id!", e.event_type AS "event_type!", e.source AS "source!", e.material_id, e.record_offset, e.output_index AS "output_index!",
       e.ts_orig AS "at!", e.reading_order AS "reading_order!", e.equivalence_key, e.record_hash AS "record_hash!",
       coalesce((SELECT jsonb_object_agg(field, e.payload->field)
                 FROM unnest($5::text[]) field WHERE e.payload ? field), '{}'::jsonb) AS "payload!"
FROM (SELECT DISTINCT unnest($1::text[]) AS name) kind
CROSS JOIN LATERAL (
  SELECT e.*
  FROM core.events e
  WHERE e.event_type = kind.name
    AND e.ts_orig >= coalesce($3::timestamptz, '-infinity')
    AND e.ts_orig < $4::timestamptz
    AND e.payload @> ANY($6::jsonb[])
    AND EXISTS (SELECT FROM unnest($1::text[], $2::jsonb[]) k(event_type, contains)
                WHERE k.event_type = e.event_type AND e.payload @> k.contains)
    AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id = e.id)
  ORDER BY e.ts_orig DESC
  FETCH FIRST $7 ROWS WITH TIES
) e
ORDER BY e.ts_orig DESC
FETCH FIRST $7 ROWS WITH TIES
