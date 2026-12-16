SELECT DISTINCT ON (e.payload->>'name')
       e.id AS "id!", e.payload AS "sample!: sqlx::types::Json<Sample>"
FROM core.visible_events e
JOIN core.runs r ON r.id = e.run_id
WHERE e.event_type = $1 AND e.source = $1 AND r.host = $2
  AND e.class = 'open' AND e.payload->>'component' = 'filesystem'
  AND e.ts_orig > now() - $3 * interval '1 second' AND e.ts_orig <= now()
  AND e.commit_seq <= $4 AND NOT audit.is_archived_at(e.id, $4)
ORDER BY e.payload->>'name', e.ts_orig DESC, e.commit_seq DESC, e.id DESC
