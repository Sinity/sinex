WITH input AS (
    SELECT * FROM unnest($1::text[], $2::text[], $3::bytea[], $4::text[],
                         $5::uuid[], $6::bigint[], $7::bigint[], $8::bool[])
        AS i(source, event_type, key_hash, equivalence_key, material_id,
             record_offset, output_index, needs_counter)
), offered AS MATERIALIZED (
    -- Explicit orders only need the monotone upsert. Keep per-key counter
    -- probes off that path, including when a frame mixes the two modes.
    SELECT i.*, c.reading_order AS counter
    FROM input i LEFT JOIN LATERAL (
        SELECT reading_order FROM core.producer_orders
        WHERE i.needs_counter AND source = i.source AND event_type = i.event_type
          AND key_hash = i.key_hash
        LIMIT 1
    ) c ON true
), first_pairs AS MATERIALIZED (
    SELECT p.* FROM (
        SELECT DISTINCT source, event_type FROM input WHERE NOT needs_counter
    ) p LEFT JOIN LATERAL (
        SELECT true AS counted FROM core.producer_orders
        WHERE source = p.source AND event_type = p.event_type
        ORDER BY key_hash LIMIT 1
    ) c ON true WHERE c.counted IS NULL
), missing AS MATERIALIZED (
    -- Preserve first-frame historical floors for explicit offers. Assignment
    -- needs the history of each missing key even after a sibling was counted.
    SELECT o.* FROM offered o LEFT JOIN first_pairs p USING (source, event_type)
    WHERE o.counter IS NULL AND (o.needs_counter OR p.source IS NOT NULL)
), history AS (
    -- A field key may span many acquisitions. Read each affected pair once,
    -- keeping only the maxima for requested keys, including archived events.
    SELECT p.source, p.event_type, h.key_hash, h.reading_order
    FROM (SELECT DISTINCT source, event_type FROM missing WHERE equivalence_key IS NOT NULL) p
    CROSS JOIN LATERAL (
        SELECT m.key_hash, max(e.reading_order) AS reading_order
        FROM core.events e JOIN missing m ON m.equivalence_key = e.equivalence_key
        WHERE e.source = p.source AND e.event_type = p.event_type
          AND m.source = p.source AND m.event_type = p.event_type
        GROUP BY m.key_hash
    ) h
    UNION ALL
    -- A keyless output is confined to its material. Keyed readings at the
    -- same coordinates belong to a different subject.
    SELECT p.source, p.event_type, h.key_hash, h.reading_order
    FROM (
        SELECT source, event_type, array_agg(DISTINCT material_id) AS materials
        FROM missing WHERE equivalence_key IS NULL GROUP BY source, event_type
    ) p CROSS JOIN LATERAL (
        SELECT m.key_hash, max(e.reading_order) AS reading_order
        FROM core.events e JOIN missing m USING (material_id, record_offset, output_index)
        WHERE e.source = p.source AND e.event_type = p.event_type
          AND m.source = p.source AND m.event_type = p.event_type
          AND e.material_id = ANY(p.materials)
          AND e.equivalence_key IS NULL AND m.equivalence_key IS NULL
        GROUP BY m.key_hash
    ) h
)
SELECT o.source AS "source!", o.event_type AS "event_type!", o.key_hash AS "key_hash!",
       coalesce(o.counter, h.reading_order) AS base
FROM offered o LEFT JOIN history h USING (source, event_type, key_hash)
