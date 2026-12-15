//! What a read path costs, measured as the blocks PostgreSQL's cumulative
//! statistics count for the relations it should touch: heap, index and TOAST
//! blocks, from cache or disk alike, so the figure does not depend on the
//! machine. A hypertable counts with its chunks and their compressed chunks.
//!
//! The counters are per relation, not per session: measure while nothing
//! else reads those relations, and settle autovacuum's thresholds first
//! ([`settle`]) so it does not start in the middle of a measurement.
use sqlx::{Executor, PgConnection};

const BLOCKS: &str = "
WITH named AS (SELECT unnest($1::text[])::regclass AS relid),
hypertables AS (
  SELECT h.id FROM _timescaledb_catalog.hypertable h
  JOIN named n ON n.relid = format('%I.%I', h.schema_name, h.table_name)::regclass
),
relations AS (
  SELECT relid FROM named
  UNION ALL
  SELECT format('%I.%I', c.schema_name, c.table_name)::regclass
  FROM _timescaledb_catalog.chunk c JOIN hypertables h ON c.hypertable_id = h.id
  UNION ALL
  SELECT format('%I.%I', z.schema_name, z.table_name)::regclass
  FROM _timescaledb_catalog.chunk c JOIN hypertables h ON c.hypertable_id = h.id
  JOIN _timescaledb_catalog.chunk z ON z.id = c.compressed_chunk_id
)
SELECT coalesce(sum(
  coalesce(heap_blks_read, 0) + coalesce(heap_blks_hit, 0)
  + coalesce(idx_blks_read, 0) + coalesce(idx_blks_hit, 0)
  + coalesce(toast_blks_read, 0) + coalesce(toast_blks_hit, 0)
  + coalesce(tidx_blks_read, 0) + coalesce(tidx_blks_hit, 0)), 0)::bigint
FROM pg_statio_all_tables JOIN relations USING (relid)";

/// The blocks read so far from `relations`, including everything `conn` has
/// read. `conn`'s own counts reach the shared statistics when it next goes
/// idle, which the first statement here forces.
pub(crate) async fn blocks(conn: &mut PgConnection, relations: &[&str]) -> i64 {
    conn.execute("SELECT pg_stat_force_next_flush()")
        .await
        .unwrap();
    sqlx::query_scalar(BLOCKS)
        .bind(relations)
        .persistent(false)
        .fetch_one(conn)
        .await
        .unwrap()
}

/// Vacuum and analyze `relations` after a fixture wrote them, so the planner
/// sees their size and autovacuum has nothing left to start.
pub(crate) async fn settle(conn: &mut PgConnection, relations: &[&str]) {
    for relation in relations {
        conn.execute(format!("VACUUM ANALYZE {relation}").as_str())
            .await
            .unwrap();
    }
}
