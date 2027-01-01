-- Explicit reversal rehearsal on an isolated v93 database only.
-- Run as the schema owner in one session with errors fatal. The head scan
-- and NOT NULL validation are intentionally absent from forward upgrades.
BEGIN;
DO $$
DECLARE
  heads CURSOR FOR
    SELECT event_id FROM core.live_equivalence
    WHERE record_hash IS NULL OR (event_type='journal.entry' AND get_byte(equivalence_key,0)=4);
  ids uuid[];
  subject uuid;
  changed bigint;
BEGIN
  IF NOT pg_try_advisory_xact_lock(8316299569006072404) THEN
    RAISE EXCEPTION 'stop the writer before reversing live heads';
  END IF;
  IF (SELECT version FROM sinex_schema.applied ORDER BY version DESC LIMIT 1) IS DISTINCT FROM 93
     OR NOT EXISTS (SELECT FROM sinex_schema.applied WHERE version=93 AND declaration_hash='0c893779b1e8e57cb267ced85da92a8bb67adaf5a561b928b3393eb996844e46')
  THEN
    RAISE EXCEPTION 'expected the v93 declaration';
  END IF;
  LOCK TABLE core.live_equivalence IN ACCESS EXCLUSIVE MODE;
  OPEN heads;
  LOOP
    ids := '{}';
    FOR i IN 1..256 LOOP
      FETCH heads INTO subject;
      EXIT WHEN NOT FOUND;
      ids := array_append(ids, subject);
    END LOOP;
    EXIT WHEN cardinality(ids) = 0;
    -- The comparison order may have advanced since the event was admitted.
    -- Only its hash is authoritative here. Keep the order and event ID.
    UPDATE core.live_equivalence k
    SET record_hash=h.record_hash,
        equivalence_key=CASE WHEN k.event_type='journal.entry'
            THEN core.encode_equivalence_key(core.decode_equivalence_key(k.equivalence_key))
            ELSE k.equivalence_key END
    FROM core.head_hashes(ids) h
    WHERE k.event_id=ANY(ids) AND k.event_id=h.id AND k.source=h.source AND k.event_type=h.event_type
      AND (k.record_hash IS NULL OR k.record_hash=h.record_hash);
    GET DIAGNOSTICS changed = ROW_COUNT;
    IF changed <> cardinality(ids) THEN
      RAISE EXCEPTION 'missing or inconsistent head history';
    END IF;
  END LOOP;
  CLOSE heads;
END $$;
ALTER TABLE core.live_equivalence ALTER COLUMN record_hash SET NOT NULL;
ALTER TABLE core.live_equivalence RESET (fillfactor);
DROP FUNCTION core.head_hashes(uuid[]);

-- The exact v92 lookup, including its legacy probes for terminal and pointer keys.
CREATE OR REPLACE FUNCTION core.live_keys(kind text, key text, body jsonb)
RETURNS bytea[] LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN key IS NULL THEN NULL
    WHEN kind = 'terminal.output' AND length(key) = 64 AND key COLLATE "C" ~ '^[0-9a-f]{64}$'
         AND body->>'recording' IS NOT NULL AND body->>'sequence' COLLATE "C" ~ '^[0-9]{1,20}$'
    THEN ARRAY[decode('04', 'hex')
               || substring(sha256(convert_to((body->>'recording') || ':' ||
                    div((body->>'sequence')::numeric, 128)::text, 'UTF8')) FROM 1 FOR 4)
               || decode(key, 'hex'), decode('00' || key, 'hex')]
    WHEN kind IN ('pointer.moved', 'pointer.scrolled')
         AND length(key) = 64 AND key COLLATE "C" ~ '^[0-9a-f]{64}$'
         AND body->>'session' IS NOT NULL AND body->>'logged_at' IS NOT NULL
    THEN ARRAY[decode('04', 'hex')
               || substring(sha256(convert_to((body->>'session') || ':' ||
                    left(body->>'logged_at', 16), 'UTF8')) FROM 1 FOR 4)
               || decode(key, 'hex'), decode('00' || key, 'hex')]
    ELSE ARRAY[core.encode_equivalence_key(key)]
  END
$$;

DELETE FROM sinex_schema.applied WHERE version=93;
INSERT INTO sinex_schema.applied(version,declaration_hash)
VALUES (92,'a6135e67be1ef5412250b2dc6ab5c0a3118d92144ff70c0a02239411ca9136cd')
ON CONFLICT(version) DO UPDATE SET declaration_hash=EXCLUDED.declaration_hash;
COMMIT;
