-- Never split the final candidate timestamp. The hot index and compressed
-- order both support time, not a secondary ordering by commit position.
SELECT e.id AS "id!", e.event_type AS "event_type!", e.source AS "source!", e.material_id, e.record_offset, e.output_index AS "output_index!",
       e.ts_orig AS "at!", e.reading_order AS "reading_order!", e.equivalence_key, e.record_hash AS "record_hash!",
       coalesce((SELECT jsonb_object_agg(field, e.payload->field)
                 FROM unnest($5::text[]) field WHERE e.payload ? field), '{}'::jsonb) AS "payload!"
FROM core.events e
WHERE e.event_type = ANY($1::text[])
  AND e.ts_orig >= coalesce($3::timestamptz, '-infinity')
  AND e.ts_orig < $4::timestamptz
  AND e.payload @> ANY($6::jsonb[])
  AND EXISTS (SELECT FROM unnest($1::text[], $2::jsonb[]) k(event_type, contains)
              WHERE k.event_type = e.event_type AND e.payload @> k.contains)
  AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id = e.id)
ORDER BY e.ts_orig DESC
FETCH FIRST $7 ROWS WITH TIES
