//! Tombstoning readings, and removing stored bytes nothing holds any more.
//! A tombstone keeps a skeleton (identity, time, the record's place, why it
//! left the live set, its parent edges) and clears every place that held the payload: the
//! event row, its search text, its embedding, its keyed output row and the
//! bytes it owned beyond its material. Its confirmed-stream messages are
//! erased by the publisher, which finds them through the skeleton.
use crate::Result;
use sinex_model::OperationId;
use sqlx::{Connection, PgConnection};
use std::collections::BTreeSet;
use uuid::Uuid;

/// Tombstone `events`, all archived. Returns the stored bytes they owned that
/// nothing else holds, marked for removal after commit. The batch has
/// already reserved the search and vector indexes.
pub(super) async fn tombstone_events(
    conn: &mut PgConnection,
    events: &[Uuid],
    operation: OperationId,
    seq: i64,
) -> Result<Vec<String>> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let mut ordered = events.to_vec();
    ordered.sort_unstable();
    let (first, last) = (ordered.first(), ordered.last());
    sqlx::query!(
        r#"INSERT INTO core.event_tombstones (event_id, source, event_type, ts_orig, ts_quality, operation_id,
             commit_seq, original_commit_seq, class, reason, material_id, record_offset, output_index, key_hash)
           SELECT e.id, e.source, e.event_type, e.ts_orig, e.ts_quality, $2, $3, e.commit_seq, e.class,
             a.reason, e.material_id, e.record_offset, e.output_index,
             CASE WHEN e.equivalence_key IS NOT NULL
               THEN encode(sha256(convert_to(e.equivalence_key, 'UTF8')), 'hex') END
           FROM core.events e LEFT JOIN audit.archived a ON a.event_id = e.id
           WHERE e.id = ANY($1) AND e.id >= $4 AND e.id <= $5"#,
        events,
        operation.0,
        seq,
        first,
        last,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM core.search_text WHERE event_id = ANY($1)",
        events
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM core.embedding_vectors WHERE embedding_id = ANY($1) OR target_id = ANY($1)",
        events
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM derivation.outputs WHERE event_id = ANY($1)",
        events
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM core.library_copy_fields WHERE event_id = ANY($1)",
        events
    )
    .execute(&mut *conn)
    .await?;
    crate::status_readings::tombstoned(conn, events).await?;
    sqlx::query!(
        r#"UPDATE core.runs r SET events = r.events - gone.n
           FROM (SELECT run_id, count(*) AS n FROM core.events
                 WHERE id = ANY($1) AND id >= $2 AND id <= $3 GROUP BY run_id) gone
           WHERE r.id = gone.run_id"#,
        events,
        first,
        last
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "SELECT set_config('sinex.tombstone_operation', $1, true)",
        operation.0.to_string()
    )
    .fetch_one(&mut *conn)
    .await?;
    let deleted = delete_events(conn, &ordered).await?;
    sqlx::query!("SELECT set_config('sinex.tombstone_operation', '', true)")
        .fetch_one(&mut *conn)
        .await?;
    sqlx::query!(
        "UPDATE core.counters SET value = value + $1 WHERE name = 'tombstoned'",
        i64::try_from(deleted).expect("deleted count fits bigint"),
    )
    .execute(&mut *conn)
    .await?;
    let owned: BTreeSet<String> = sqlx::query_scalar!(
        "DELETE FROM core.event_blobs WHERE event_id = ANY($1) RETURNING blob",
        events
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .collect();
    let mut remove = Vec::new();
    for blob in owned {
        if unreferenced(conn, &blob).await? {
            mark_removing(conn, &blob).await?;
            remove.push(blob);
        }
    }
    Ok(remove)
}

/// Delete the event rows `ordered` names, given in ID order, one statement
/// for each of `delete_groups`.
async fn delete_events(conn: &mut PgConnection, ordered: &[Uuid]) -> Result<u64> {
    // A chunk holds the IDs made before its end and not before its start,
    // here in milliseconds, the precision of an ID's time. The caller has
    // read these events in this transaction, and compression cannot finish
    // a chunk while a reader's lock on it is held, so the states read here
    // hold for the deletes.
    let chunks: Vec<(i64, bool)> = sqlx::query!(
        r#"SELECT (extract(epoch FROM range_end) * 1000)::bigint AS "end!", is_compressed AS "compressed!"
           FROM timescaledb_information.chunks
           WHERE hypertable_schema = 'core' AND hypertable_name = 'events'
             AND range_end > uuid_extract_timestamp($1) AND range_start <= uuid_extract_timestamp($2)
           ORDER BY range_end"#,
        ordered.first(),
        ordered.last(),
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|chunk| (chunk.end, chunk.compressed))
    .collect();
    let mut deleted = 0;
    for group in delete_groups(ordered, &chunks) {
        deleted += sqlx::query!(
            "DELETE FROM core.events WHERE id = ANY($1) AND id >= $2 AND id <= $3",
            group,
            group.first(),
            group.last(),
        )
        .execute(&mut *conn)
        .await?
        .rows_affected();
    }
    Ok(deleted)
}

/// TimescaleDB refuses a statement that decompresses more than 100,000 rows
/// (`timescaledb.max_tuples_decompressed_per_dml_transaction`, which counts
/// per statement). A batch holds at most 1,000 rows and an event is in one
/// batch, so a delete of this many events stays within it.
const EVENTS_PER_DELETE: usize = 100;

/// Sorted `ids` split into the groups one delete statement each covers,
/// bounded by its group's first and last ID. `chunks` are the events table's
/// chunks that can hold them, in order, as (end in milliseconds of ID time,
/// whether compressed).
///
/// On a compressed chunk TimescaleDB decompresses every batch that holds a
/// row between a delete's bounds; the array of IDs narrows nothing. So a
/// group stays within one chunk, and on a compressed chunk it has no other
/// ID between its first and last and at most `EVENTS_PER_DELETE` members. IDs
/// are UUIDv7 with a counter above 32 random bits, so two whose upper 96
/// bits are equal or one apart were made one after the other; any other pair
/// starts a new group. A chunk that is not compressed takes one group, as
/// bounds decompress nothing there.
pub(super) fn delete_groups<'a>(ids: &'a [Uuid], chunks: &[(i64, bool)]) -> Vec<&'a [Uuid]> {
    let chunk_of = |id: &Uuid| {
        let made = (id.as_u128() >> 80) as i64;
        chunks.partition_point(|(end, _)| *end <= made)
    };
    let mut groups = Vec::new();
    for in_chunk in ids.chunk_by(|a, b| chunk_of(a) == chunk_of(b)) {
        if chunks
            .get(chunk_of(&in_chunk[0]))
            .is_none_or(|(_, compressed)| *compressed)
        {
            groups.extend(
                in_chunk
                    .chunk_by(|a, b| (b.as_u128() >> 32) - (a.as_u128() >> 32) <= 1)
                    .flat_map(|consecutive| consecutive.chunks(EVENTS_PER_DELETE)),
            );
        } else {
            groups.push(in_chunk);
        }
    }
    groups
}

pub(super) async fn mark_removing(conn: &mut PgConnection, blob: &str) -> Result<()> {
    sqlx::query!(
        "WITH marked AS (
           UPDATE core.blobs SET status='deleting' WHERE hash=$1 AND status='present' RETURNING hash
         ) UPDATE core.blob_extents SET deleting=true
           WHERE hash IN (SELECT hash FROM marked) AND NOT deleting
             AND NOT EXISTS (SELECT 1 FROM core.blob_chunks c JOIN core.blobs b ON b.hash=c.blob
                             WHERE c.chunk=$1 AND c.blob<>$1 AND b.status<>'removed')",
        blob
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Whether no material that is not tombstoned and no event holds `blob`.
pub(super) async fn unreferenced(conn: &mut PgConnection, blob: &str) -> Result<bool> {
    Ok(sqlx::query_scalar!(
        r#"SELECT NOT EXISTS (SELECT 1 FROM raw.material_state WHERE blob = $1 AND status <> 'tombstoned')
             AND NOT EXISTS (SELECT 1 FROM core.event_blobs WHERE blob = $1) AS "gone!""#,
        blob
    )
    .fetch_one(&mut *conn)
    .await?)
}

/// Finish committed removal work under the writer claim. The returned names
/// describe catalog transitions and direct removals still blocked by a hold.
/// A released name may still serve as a chunk or have a detached range queued.
pub async fn remove_unreferenced(
    conn: &mut PgConnection,
    blobs: &crate::Blobs,
) -> Result<(Vec<String>, Vec<String>)> {
    let mut tx = conn.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    let waiting = sqlx::query_scalar!(
        "SELECT hash FROM core.blobs WHERE status='deleting' ORDER BY hash FOR UPDATE"
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut retire = Vec::new();
    for name in waiting {
        // Check after taking the catalog locks so references committed while
        // waiting for a lock are visible.
        if unreferenced(&mut tx, &name).await? {
            retire.push(name);
        } else {
            sqlx::query!(
                "WITH restored AS (
                   UPDATE core.blobs SET status='present' WHERE hash=$1 RETURNING hash
                 ) UPDATE core.blob_extents SET deleting=false
                   WHERE hash IN (SELECT hash FROM restored) AND deleting",
                name
            )
            .execute(&mut *tx)
            .await?;
        }
    }
    if !retire.is_empty() {
        crate::blobs::mark_detached_extents(&mut tx, &retire).await?;
    }
    tx.commit().await?;

    let finished = crate::blobs::finish_deleting_extents(conn, blobs).await?;
    if retire.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut removed = sqlx::query_scalar!(
        "UPDATE core.blobs b SET status='removed'
         WHERE b.hash=ANY($1) AND b.status='deleting'
           AND (b.hash=ANY($2) OR NOT EXISTS (
                  SELECT 1 FROM core.blob_extents e WHERE e.hash=b.hash AND e.deleting
                ))
         RETURNING b.hash",
        &retire,
        &finished.pending
    )
    .fetch_all(conn)
    .await?;
    removed.sort_unstable();
    let left = retire
        .into_iter()
        .filter(|name| removed.binary_search(name).is_err())
        .collect();
    Ok((removed, left))
}
