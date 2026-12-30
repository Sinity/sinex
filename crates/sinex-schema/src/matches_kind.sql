-- Existing selectors are objects of literal field names and values.
-- Nested selectors are arrays of [path components, expected value] pairs.
-- Compare the complete JSON value, including array order and numeric
-- representation. A missing field differs from JSON null.
CREATE OR REPLACE FUNCTION core.matches_kind(payload jsonb, fields jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE WHEN jsonb_typeof(fields) = 'array' THEN NOT EXISTS (
    SELECT FROM jsonb_array_elements(fields) AS f(pair)
    WHERE (payload #> ARRAY(SELECT jsonb_array_elements_text(f.pair->0)))::text
          IS DISTINCT FROM (f.pair->1)::text
  ) ELSE payload @> fields AND NOT EXISTS (
    SELECT FROM jsonb_each(fields) AS f(name, expected)
    WHERE (payload->f.name)::text IS DISTINCT FROM f.expected::text
  ) END
$$
