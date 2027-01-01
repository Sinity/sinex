-- A declared key spans materials. A keyless output occupies one physical
-- slot, even if two offers disagree about which source owns that slot.
WITH s AS MATERIALIZED (
    SELECT st.ord, st.source, st.event_type, st.material_id, st.record_offset, st.output_index,
           core.live_keys(st.event_type, st.equivalence_key, st.payload) AS live_keys,
           st.reading_order, st.record_hash, st.record_state, st.replace_rule,
           row_number() OVER reading AS rank,
           first_value(st.source) OVER reading AS first_source,
           CASE WHEN $2::boolean THEN first_value(st.ord) OVER reading END AS first_ord,
           CASE WHEN $2::boolean THEN first_value(st.record_hash) OVER reading END AS first_hash
    FROM admission_stage st
    WINDOW reading AS (
        PARTITION BY st.event_type, st.equivalence_key,
            CASE WHEN st.equivalence_key IS NOT NULL THEN st.source END,
            CASE WHEN st.equivalence_key IS NULL THEN st.material_id END,
            CASE WHEN st.equivalence_key IS NULL THEN st.record_offset END,
            CASE WHEN st.equivalence_key IS NULL THEN st.output_index END
        ORDER BY st.reading_order DESC, st.record_hash DESC, st.ord DESC)
), heads AS MATERIALIZED (
    SELECT s.*, live.event_id, live.reading_order AS live_order, live.record_hash AS live_hash,
           live.event_id IS NOT NULL AND live.record_hash IS NULL AND (
               s.record_state = 'removed' OR s.replace_rule <> 'suppress_repeat'
               OR (s.material_id IS NOT NULL AND s.reading_order > live.reading_order)
           ) AS needs_hash
    FROM s
    LEFT JOIN LATERAL (
        -- Probe the exact physical keys of each winning subject. A transaction's newly
        -- registered material cannot already have a head at a physical slot.
        SELECT event_id, reading_order, record_hash
        FROM core.live_equivalence k
        WHERE s.rank = 1 AND s.live_keys IS NOT NULL
          AND k.source = s.source AND k.event_type = s.event_type AND k.equivalence_key = ANY(s.live_keys)
        UNION ALL
        SELECT event_id, reading_order, record_hash
        FROM core.live_locations l
        WHERE s.rank = 1 AND s.live_keys IS NULL AND s.material_id <> ALL($1::uuid[])
          AND l.material_id = s.material_id AND l.record_offset = s.record_offset
          AND l.event_type = s.event_type AND l.output_index = s.output_index
        OFFSET 0
    ) live ON true
), history AS MATERIALIZED (
    -- Only a later observation, removal or changed rule can need the
    -- original hash of a stream head. An empty aggregate skips the lookup.
    SELECT * FROM core.head_hashes((SELECT array_agg(event_id) FROM heads WHERE needs_hash))
)
SELECT s.ord AS "ord!",
       CASE
           WHEN s.needs_hash AND h.id IS NULL THEN 'missing_event'
           WHEN s.source <> s.first_source THEN 'source_conflict'
           WHEN s.rank > 1 THEN 'superseded'
           WHEN s.event_id IS NULL THEN 'new'
           -- Only an actual re-observation of the same source content can
           -- advance the head without admitting an event. Derived outputs
           -- take their order from admitted work.
           WHEN coalesce(s.live_hash, h.record_hash) = s.record_hash THEN
               CASE WHEN s.material_id IS NOT NULL AND s.reading_order > s.live_order
                    THEN 'confirm' ELSE 'repeat' END
           -- A removal can replace even an otherwise immutable record.
           WHEN (s.reading_order, s.record_hash) > (s.live_order, coalesce(s.live_hash, h.record_hash))
             AND (s.record_state = 'removed' OR s.replace_rule <> 'suppress_repeat') THEN 'newer'
           WHEN s.replace_rule = 'suppress_repeat' THEN 'repeat'
           ELSE 'older'
       END AS "state!",
       s.event_id AS live_id,
       coalesce(s.reading_order > s.live_order, false) AS "ahead!",
       CASE WHEN s.rank > 1 AND s.first_hash = s.record_hash THEN s.first_ord END AS same_reading_as
FROM heads s
LEFT JOIN history h ON h.id = s.event_id AND h.source = s.source AND h.event_type = s.event_type
ORDER BY s.ord
