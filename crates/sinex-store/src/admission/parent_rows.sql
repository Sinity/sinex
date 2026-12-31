SELECT e.id, e.class,
       CASE WHEN e.equivalence_key IS NULL THEN
           EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id=e.id)
       ELSE
           EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id=e.id)
       END AS "live!"
FROM core.events e WHERE e.id = ANY($1::uuid[])
