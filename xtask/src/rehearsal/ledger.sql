SELECT json_build_object(
  'statements', (SELECT json_agg(s ORDER BY total_exec_time DESC) FROM (
    SELECT queryid, calls, total_plan_time, total_exec_time, rows,
           shared_blks_read, shared_blks_hit, temp_blks_written, wal_bytes
    FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  ) s),
  'io', (SELECT json_agg(i) FROM pg_stat_io i)
);
