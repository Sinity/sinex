//! Tombstoning readings, and removing stored bytes nothing holds any more.
//! A tombstone keeps a skeleton (identity, time, the record's place, why it
//! left the live set, its parent edges) and clears every place that held the payload: the
//! event row, its search text, its embedding, its keyed output row and the
//! bytes it owned beyond its material. Its confirmed-stream references stay:
//! they carry only skeleton fields.
//!
//! On a compressed chunk each DELETE is bounded to one exact ID, because
//! TimescaleDB picks batches from the bound range before applying `ANY`; only
//! a known uncompressed chunk takes a set of IDs in one statement.
use crate::{Error, Result};
use sinex_model::OperationId;
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

/// Tombstone `members`, all archived. Returns the stored bytes they owned that
/// nothing else holds, marked for removal after commit. The batch has
/// already reserved the search and vector indexes.
pub(super) async fn tombstone_events(
    conn: &mut PgConnection,
    members: &[super::Member],
    operation: OperationId,
    seq: i64,
) -> Result<Vec<String>> {
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let mut ordered: Vec<_> = members.iter().map(|member| member.id).collect();
    ordered.sort_unstable();
    let events = ordered.as_slice();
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
    // The memberships hold the key; keep only its digest and this position,
    // so a replacement planned before the erasure is stale.
    sqlx::query!(
        "INSERT INTO derivation.erased_keys (derivation, key_hash, erased_seq)
         SELECT DISTINCT derivation, md5(key::text)::uuid, $2::bigint
         FROM derivation.outputs WHERE event_id = ANY($1)
         ON CONFLICT (derivation, key_hash)
         DO UPDATE SET erased_seq = greatest(derivation.erased_keys.erased_seq, EXCLUDED.erased_seq)",
        events,
        seq,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM derivation.outputs WHERE event_id = ANY($1)",
        events
    )
    .execute(&mut *conn)
    .await?;
    // Archival keeps input memberships so a restore reads the same inputs;
    // a tombstoned input is gone for good.
    sqlx::query!(
        "DELETE FROM derivation.inputs WHERE event_id = ANY($1)",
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
        "SELECT set_config('sinex.tombstone_operation', $1, true)",
        operation.0.to_string()
    )
    .fetch_one(&mut *conn)
    .await?;
    let runs = move_to_skeletons(conn, events, operation, seq).await?;
    sqlx::query!("SELECT set_config('sinex.tombstone_operation', '', true)")
        .fetch_one(&mut *conn)
        .await?;
    sqlx::query!(
        r#"UPDATE core.runs r SET events = r.events - gone.n
           FROM (SELECT run_id, count(*) AS n FROM unnest($1::uuid[]) AS u(run_id)
                 GROUP BY run_id) gone
           WHERE r.id = gone.run_id"#,
        &runs
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "UPDATE core.counters SET value = value + $1 WHERE name = 'tombstoned'",
        i64::try_from(runs.len()).expect("deleted count fits bigint"),
    )
    .execute(&mut *conn)
    .await?;
    let owned = sqlx::query_scalar!(
        "DELETE FROM core.event_blobs WHERE event_id = ANY($1) RETURNING blob",
        events
    )
    .fetch_all(&mut *conn)
    .await?;
    let remove = unreferenced(conn, &owned).await?;
    mark_removing(conn, &remove).await?;
    Ok(remove)
}

/// Only rows actually deleted supply skeletons and run counts. Bound the
/// DELETE itself: on compressed chunks TimescaleDB picks batches from the
/// range before applying ANY. Even UUIDs sharing all but their low 32 bits
/// can enclose unrelated events, so use identical bounds for a single ID.
/// Heap-only chunks can still move all selected rows in one statement.
async fn move_to_skeletons(
    conn: &mut PgConnection,
    events: &[Uuid],
    operation: OperationId,
    seq: i64,
) -> Result<Vec<Uuid>> {
    // The plan already read these rows. Its locks prevent compression
    // finishing on their chunks before this transaction ends. Only group
    // IDs when one known uncompressed chunk contains the entire range.
    let heaps = sqlx::query!(
        r#"SELECT (extract(epoch FROM range_start) * 1000)::bigint AS "start!",
                  (extract(epoch FROM range_end) * 1000)::bigint AS "end!"
           FROM timescaledb_information.chunks
           WHERE hypertable_schema = 'core' AND hypertable_name = 'events' AND NOT is_compressed
             AND range_end > uuid_extract_timestamp($1) AND range_start <= uuid_extract_timestamp($2)
           ORDER BY range_end"#,
        events.first(),
        events.last(),
    )
    .fetch_all(&mut *conn)
    .await?;
    let millis = |id: &Uuid| (id.as_u128() >> 80) as i64;
    let mut runs = Vec::with_capacity(events.len());
    for group in events.chunk_by(|a, b| {
        let i = heaps.partition_point(|chunk| chunk.end <= millis(a));
        heaps
            .get(i)
            .is_some_and(|chunk| chunk.start <= millis(a) && millis(b) < chunk.end)
    }) {
        let moved = sqlx::query_file_scalar!(
            "src/lifecycle/tombstone.sql",
            group,
            group.first(),
            group.last(),
            operation.0,
            seq
        )
        .fetch_all(&mut *conn)
        .await?;
        if moved.len() != group.len() {
            return Err(Error::Invalid(
                "not every selected reading became a tombstone".into(),
            ));
        }
        runs.extend(moved);
    }
    Ok(runs)
}

pub(super) async fn mark_removing(conn: &mut PgConnection, names: &[String]) -> Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        "WITH marked AS (
           UPDATE core.blobs SET status='deleting' WHERE hash=ANY($1) AND status='present' RETURNING hash
         ) UPDATE core.blob_extents e SET deleting=true
           WHERE e.hash IN (SELECT hash FROM marked) AND NOT e.deleting
             AND NOT EXISTS (SELECT 1 FROM core.blob_chunks c JOIN core.blobs b ON b.hash=c.blob
                             WHERE c.chunk=e.hash AND c.blob<>e.hash AND b.status<>'removed')",
        names
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Logical names without a surviving material or event. A shared physical
/// chunk may still be needed after its logical name retires.
pub(super) async fn unreferenced(conn: &mut PgConnection, names: &[String]) -> Result<Vec<String>> {
    retiring(conn, names, &[], &[]).await
}

/// A preview still sees the selected claims. An applied batch has
/// already removed them. Count each digest once across both kinds.
pub(super) async fn retiring(
    conn: &mut PgConnection,
    names: &[String],
    materials: &[Uuid],
    events: &[Uuid],
) -> Result<Vec<String>> {
    if names.is_empty() && events.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar!(
        r#"WITH candidates(hash) AS (
             SELECT unnest($1::text[])
             UNION SELECT blob FROM core.event_blobs WHERE event_id=ANY($3)
           )
           SELECT n.hash COLLATE "C" AS "hash!" FROM candidates n
           WHERE NOT EXISTS (SELECT 1 FROM raw.material_state m WHERE m.blob=n.hash
                             AND m.status<>'tombstoned' AND NOT (m.id=ANY($2)))
             AND NOT EXISTS (SELECT 1 FROM core.event_blobs b WHERE b.blob=n.hash
                             AND NOT (b.event_id=ANY($3)))
           ORDER BY 1"#,
        names,
        materials,
        events
    )
    .fetch_all(conn)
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
    // A separate statement after acquiring the catalog locks sees any
    // references committed while waiting, even under READ COMMITTED.
    let retire = unreferenced(&mut tx, &waiting).await?;
    if retire.len() != waiting.len() {
        sqlx::query!(
            "WITH restored AS (
               UPDATE core.blobs SET status='present' WHERE hash=ANY($1) AND NOT (hash=ANY($2))
               RETURNING hash
             ) UPDATE core.blob_extents SET deleting=false
               WHERE hash IN (SELECT hash FROM restored) AND deleting",
            &waiting,
            &retire
        )
        .execute(&mut *tx)
        .await?;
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
