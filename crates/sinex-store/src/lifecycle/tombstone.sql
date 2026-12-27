WITH gone AS (
    DELETE FROM core.events WHERE id = ANY($1) AND id >= $2 AND id <= $3
    RETURNING id, run_id, source, event_type, ts_orig, ts_quality, ts_precision, ts_until, commit_seq, class,
              material_id, record_offset, output_index,
              encode(sha256(convert_to(equivalence_key, 'UTF8')), 'hex') AS key_hash
), skeletons AS (
    INSERT INTO core.event_tombstones (
        event_id, source, event_type, ts_orig, ts_quality, ts_precision, ts_until, operation_id,
        commit_seq, original_commit_seq, class, reason,
        material_id, record_offset, output_index, key_hash
    )
    SELECT e.id, e.source, e.event_type, e.ts_orig, e.ts_quality, e.ts_precision, e.ts_until, $4,
           $5, e.commit_seq, e.class, a.reason,
           e.material_id, e.record_offset, e.output_index, e.key_hash
    FROM gone e JOIN audit.archived a ON a.event_id = e.id
    RETURNING event_id
)
SELECT g.run_id AS "run_id!" FROM gone g JOIN skeletons s ON s.event_id = g.id
