SELECT e.payload AS "sample!: sqlx::types::Json<Sample>"
FROM core.visible_events e
JOIN core.runs r ON r.id = e.run_id
WHERE e.event_type = $1 AND e.source = $1 AND r.host = $2
  AND e.class = 'open' AND e.payload->>'component' = 'filesystem'
  AND e.ts_orig > now() - $3 * interval '1 second' AND e.ts_orig <= now()
  AND (SELECT a.event_id FROM audit.archived a WHERE a.event_id = e.id) IS NULL
ORDER BY e.ts_orig, e.id
