-- Enumerate each current input at its admission, independent of how many
-- times it was hidden and restored. Unknown event times participate too.
SELECT s.id, s.commit_seq AS "commit_seq!", s.event_type, s.ts_orig
FROM core.events s
WHERE (s.commit_seq, s.id) > ($2, coalesce($4::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
  AND s.event_type = ANY($1)
  AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = s.id)
ORDER BY s.commit_seq, s.id
LIMIT $3
