WITH input AS (
      SELECT * FROM unnest($1::text[],$2::text[],$3::bytea[],$4::text[],$5::uuid[],$6::bigint[],$7::bigint[],$8::bool[])
        AS i(source,event_type,key_hash,equivalence_key,material_id,record_offset,output_index,needs_counter)),
      -- Only a pair's first counter-bearing frame reads stored history. Check
      -- each offered pair once, before looking at individual keys.
      source_types AS MATERIALIZED (
        SELECT f.source,f.event_type FROM (SELECT DISTINCT source,event_type FROM input) f
        LEFT JOIN LATERAL (
          SELECT true AS counted FROM core.producer_orders c
          WHERE c.source=f.source AND c.event_type=f.event_type
          ORDER BY c.key_hash LIMIT 1
        ) c ON true WHERE c.counted IS NULL),
      selected_history AS MATERIALIZED (
        SELECT e.* FROM source_types f CROSS JOIN LATERAL (
          SELECT e.source,e.event_type,e.equivalence_key,e.material_id,e.record_offset,e.output_index,e.reading_order
          FROM core.events e WHERE e.source=f.source AND e.event_type=f.event_type OFFSET 0
        ) e),
      history AS (SELECT source,event_type,key_hash,max(reading_order) AS reading_order FROM (
        SELECT m.source,m.event_type,m.key_hash,e.reading_order FROM input m JOIN selected_history e
          ON e.source=m.source AND e.event_type=m.event_type AND e.equivalence_key=m.equivalence_key WHERE m.equivalence_key IS NOT NULL
        UNION ALL
        SELECT m.source,m.event_type,m.key_hash,e.reading_order FROM input m JOIN selected_history e
          ON e.source=m.source AND e.event_type=m.event_type AND e.material_id=m.material_id AND e.record_offset=m.record_offset AND e.output_index=m.output_index WHERE m.equivalence_key IS NULL
      ) readings GROUP BY source,event_type,key_hash)
      SELECT i.source AS "source!",i.event_type AS "event_type!",i.key_hash AS "key_hash!",coalesce(c.reading_order,h.reading_order) AS base
      FROM input i
      LEFT JOIN LATERAL (
        SELECT c.reading_order FROM core.producer_orders c
        WHERE i.needs_counter AND c.source=i.source AND c.event_type=i.event_type AND c.key_hash=i.key_hash
        LIMIT 1
      ) c ON true
      LEFT JOIN history h USING(source,event_type,key_hash)
