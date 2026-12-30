-- Full unique keys keep the probes bounded even with a generic plan.
-- Classification separately rejects a conflicting source at a live location.
SELECT i.source AS "source!", i.event_type AS "event_type!", i.key_hash AS "key_hash!",
       greatest(
           (SELECT reading_order FROM core.producer_orders
            WHERE source = i.source AND event_type = i.event_type AND key_hash = i.key_hash),
           CASE WHEN i.equivalence_key IS NOT NULL THEN
               (SELECT reading_order FROM core.live_equivalence
                WHERE source = i.source AND event_type = i.event_type
                  AND equivalence_key = ANY(core.live_keys(i.event_type, i.equivalence_key, i.position::jsonb)))
           ELSE
               (SELECT reading_order FROM core.live_locations
                WHERE material_id = i.material_id AND record_offset = i.record_offset
                  AND event_type = i.event_type AND output_index = i.output_index)
           END
       ) AS floor
FROM unnest($1::text[], $2::text[], $3::bytea[], $4::text[],
            $5::uuid[], $6::bigint[], $7::bigint[], $8::text[])
    AS i(source, event_type, key_hash, equivalence_key, material_id, record_offset, output_index, position)
