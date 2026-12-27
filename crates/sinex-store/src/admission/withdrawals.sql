-- A source withdrawal follows the last confirmation of the live reading.
-- Ordinary event and confirmed-stream reads retain e.reading_order.
SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!",
       e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!",
       e.material_id, e.record_offset, e.output_index AS "output_index!", CASE WHEN e.material_id IS NULL THEN core.event_parent_ids(e.id) END AS "parents?", e.ts_orig,
       e.ts_quality AS "ts_quality!", e.ts_precision, e.ts_until, e.ts_coided, e.ts_persisted AS "ts_persisted!",
       e.payload AS "payload!", e.equivalence_key, live.reading_order AS "reading_order!",
       e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!",
       e.commit_seq AS "commit_seq!", NULL::text AS replace_rule
FROM unnest($1::uuid[], $2::bigint[]) AS l(material_id, record_offset)
JOIN core.events e ON e.material_id = l.material_id AND e.record_offset = l.record_offset
CROSS JOIN LATERAL (
    SELECT reading_order FROM core.live_equivalence WHERE event_id = e.id
    UNION ALL
    SELECT reading_order FROM core.live_locations WHERE event_id = e.id
    OFFSET 0
) live
WHERE e.record_state <> 'removed'
ORDER BY e.commit_seq
