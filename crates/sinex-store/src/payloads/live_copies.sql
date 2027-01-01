WITH candidates AS (
  SELECT f.event_id FROM core.library_copy_fields f WHERE $1 = 'content'
    AND f.content_hash = ANY(ARRAY(SELECT sha256(convert_to(v, 'UTF8')) FROM unnest($2::text[]) v))
  UNION ALL
  SELECT f.event_id FROM core.library_copy_fields f WHERE $1 = 'path'
    AND f.path_hash = ANY(ARRAY(SELECT sha256(convert_to(v, 'UTF8')) FROM unnest($2::text[]) v))
)
SELECT f.event_id AS "event!", reading.payload AS "payload!", released.operation_id AS "release_operation?"
FROM candidates f
CROSS JOIN LATERAL (
  SELECT l.source FROM core.live_equivalence l
  WHERE l.event_id = f.event_id AND l.event_type = $3 LIMIT 1
) live
CROSS JOIN LATERAL (
  SELECT e.payload, e.commit_seq, e.material_id, e.record_offset, e.output_index FROM core.events e
  WHERE e.id = f.event_id AND e.source = live.source AND e.event_type = $3
    AND e.payload->>$1::text = ANY($2::text[]) AND core.class_visible(e.class) LIMIT 1
) reading
-- Replaying the same record can change its event ID. A later acquisition
-- of the same bytes elsewhere has a different record and its own custody.
LEFT JOIN raw.owned_blob_releases released
  ON (released.material_id, released.record_offset, released.output_index, released.event_type, released.blob)
   = (reading.material_id, reading.record_offset, reading.output_index, $3, reading.payload->>'content')
ORDER BY reading.commit_seq
