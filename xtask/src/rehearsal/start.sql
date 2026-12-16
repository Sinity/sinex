CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
DO $$
BEGIN
  PERFORM pg_stat_statements_reset();
  PERFORM pg_stat_reset_shared('io');
END $$;
SELECT max(version) FROM sinex_schema.applied;
