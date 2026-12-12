-- The first later transition of each kind and captured scope names the
-- next day that can depend on this one. Grouping by all raw scope fields
-- is conservative when a field shadows another. Containment alone must
-- never let a shadowed bucket hide the real next transition.
SELECT DISTINCT ON (e.event_type, ARRAY(SELECT e.payload->f FROM unnest($3::text[]) f))
       e.id AS "id!"
FROM core.events e
WHERE e.event_type = ANY($1::text[])
  AND e.ts_orig >= $2::timestamptz
  AND (cardinality($4::jsonb[]) = 0 OR e.payload @> ANY($4))
  AND EXISTS (SELECT 1 FROM unnest($1::text[], $5::jsonb[]) AS k(event_type, contains)
              WHERE k.event_type = e.event_type AND e.payload @> k.contains
                AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                                WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text))
  AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id = e.id)
ORDER BY e.event_type, ARRAY(SELECT e.payload->f FROM unnest($3::text[]) f), e.ts_orig, e.commit_seq
