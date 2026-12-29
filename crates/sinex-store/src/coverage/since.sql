-- A NULL hour removes a discovered name. An hour disappears only when
-- every reading of the requested kinds in it arrived after the cut.
WITH later AS MATERIALIZED (
    SELECT source, event_type, ts_orig, commit_seq AS seq, id
    FROM core.visible_events
    WHERE commit_seq > $1 AND commit_seq <= $2 AND source = ANY($4)
    UNION ALL
    SELECT source, event_type, ts_orig, original_commit_seq, NULL::uuid
    FROM core.event_tombstones
    WHERE original_commit_seq > $1 AND original_commit_seq <= $2
      AND class IS NOT NULL AND source = ANY($4)
), changed AS (
    SELECT source, date_bin('1 hour', ts_orig, TIMESTAMPTZ 'epoch') AS hour, count(*) AS n
    FROM later WHERE seq <= $3 AND ts_orig IS NOT NULL AND event_type <> 'capture.gap'
      AND ($5::text[] IS NULL OR event_type = ANY($5))
    GROUP BY 1, 2
), lost AS MATERIALIZED (
    SELECT c.source, c.hour FROM changed c
    WHERE c.n = (SELECT sum(h.readings) FROM core.visible_coverage_hours h
                 WHERE h.source = c.source AND h.hour = c.hour
                   AND ($5::text[] IS NULL OR h.event_type = ANY($5)))
)
SELECT source AS "source!", hour AS "hour?" FROM lost WHERE hour >= $7 AND hour < $8
UNION ALL
SELECT l.source, NULL::timestamptz
FROM (
    -- Compare live counts only with live admissions. Archive history is
    -- indexed by event and is needed only for unfiltered discovery.
    SELECT source, count(*) FILTER (WHERE $5::text[] IS NULL AND id IS NOT NULL
                                    AND NOT audit.is_archived_at(id, $2)) AS live
    FROM later e WHERE $6::boolean
      AND NOT EXISTS (SELECT FROM registry.sources r WHERE r.name = e.source
                      AND ($5::text[] IS NULL OR r.event_types && $5))
    GROUP BY source
) l
WHERE NOT EXISTS (SELECT FROM core.source_counts s
                  WHERE $5::text[] IS NULL AND s.source = l.source AND s.events > l.live)
  AND NOT EXISTS (SELECT FROM core.visible_coverage_hours h
                  WHERE h.source = l.source AND ($5::text[] IS NULL OR h.event_type = ANY($5))
                    AND NOT EXISTS (SELECT FROM lost d WHERE d.source = h.source AND d.hour = h.hour)
                  OFFSET 0)
