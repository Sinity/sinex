//! Durable extent marks are the only input to physical removal.
use super::*;
use sqlx::{Connection, PgConnection};

/// Detach the representations of names being retired. Clearing their chunk
/// lists and marking newly unowned extents must commit together, before a punch
/// can make any of those lists unsafe to reuse.
pub(crate) async fn mark_detached_extents(conn: &mut PgConnection, names: &[String]) -> Result<()> {
    sqlx::query!(
        "WITH detached AS (
           DELETE FROM core.blob_chunks WHERE blob=ANY($1) RETURNING chunk
         ), candidates AS (
           SELECT chunk AS hash FROM detached UNION SELECT unnest($1::text[])
         )
         UPDATE core.blob_extents e SET deleting=true
         WHERE e.hash IN (SELECT hash FROM candidates) AND NOT e.deleting
           AND NOT EXISTS (SELECT 1 FROM core.blobs b WHERE b.hash=e.hash AND b.status='present')
           AND NOT EXISTS (SELECT 1 FROM core.blob_chunks c
                           WHERE c.chunk=e.hash AND NOT (c.blob=ANY($1)))",
        names
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The caller owns the writer claim. Discover previously unowned extents,
/// independently of retrying work that already has a committed mark.
#[cfg(any(test, feature = "test-faults"))]
pub async fn delete_unreferenced_extents(
    conn: &mut PgConnection,
    blobs: &Blobs,
) -> Result<Vec<String>> {
    mark_legacy_orphans(conn).await?;
    Ok(finish_deleting_extents(conn, blobs).await?.punched)
}

pub(super) async fn mark_legacy_orphans(conn: &mut PgConnection) -> Result<()> {
    let mut tx = conn.begin().await?;
    sqlx::query!(
        "DELETE FROM core.blob_chunks c WHERE NOT EXISTS (
           SELECT 1 FROM core.blobs b WHERE b.hash=c.blob AND b.status<>'removed'
         )"
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE core.blob_extents e SET deleting=true WHERE NOT e.deleting
           AND NOT EXISTS (SELECT 1 FROM core.blobs b WHERE b.hash=e.hash AND b.status<>'removed')
           AND NOT EXISTS (SELECT 1 FROM core.blob_chunks c WHERE c.chunk=e.hash)"
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

#[derive(Default)]
pub(crate) struct Finished {
    pub(crate) punched: Vec<String>,
    pub(crate) pending: Vec<String>,
}

/// The writer serializes admission and hold changes with this transaction.
/// Leave pending and covered ranges marked. Acknowledge only the exact
/// descriptors whose holes have been synced.
pub(crate) async fn finish_deleting_extents(
    conn: &mut PgConnection,
    blobs: &Blobs,
) -> Result<Finished> {
    let mut tx = conn.begin().await?;
    let rows = sqlx::query!(
        r#"SELECT e.hash, e.descriptor, e.segment, s.committed_end AS "end?",
                  (EXISTS (SELECT 1 FROM core.blobs b WHERE b.hash=e.hash AND b.status='present')
                   OR EXISTS (SELECT 1 FROM raw.material_state m WHERE m.blob=e.hash AND m.status<>'tombstoned')
                   OR EXISTS (SELECT 1 FROM core.event_blobs b WHERE b.blob=e.hash)
                   OR EXISTS (SELECT 1 FROM core.blob_chunks c WHERE c.chunk=e.hash)) AS "survives!"
           FROM core.blob_extents e LEFT JOIN core.blob_segments s ON s.segment=e.segment
           WHERE e.deleting ORDER BY e.hash FOR UPDATE OF e"#
    )
    .fetch_all(&mut *tx)
    .await?;
    if rows.is_empty() {
        return Ok(Finished::default());
    }
    let prefixes = crate::backup::open_prefixes(&mut tx).await?;
    let mut finished = Finished::default();
    let mut cancelled = Vec::new();
    let mut descriptors = Vec::new();
    {
        let _claims: std::sync::RwLockWriteGuard<'_, ()> =
            blobs.0.pending_claims.write().map_err(claim_lock_error)?;
        let mut state = blobs.state()?;
        state.require_known_punch()?;
        let mut pending: BTreeMap<Hash, Vec<&Extent>> = BTreeMap::new();
        for (hash, extent) in state
            .unrecorded_chunk_lists
            .values()
            .flatten()
            .filter_map(|chunk| chunk.held.as_ref())
            .flat_map(|located| &located.values)
            .filter_map(|part| match part {
                located::Part::Stored(extent) => Some((extent.hash, extent)),
                located::Part::Prepared(_) => None,
            })
        {
            pending.entry(hash).or_default().push(extent);
        }
        let mut extents = BTreeMap::<(String, u64), Vec<Extent>>::new();
        for row in rows {
            if row.survives {
                cancelled.push(row.hash);
                continue;
            }
            let extent =
                located::decode_extent(parse(&row.hash)?, &row.descriptor, &row.segment, row.end)?;
            if pending
                .get(&extent.hash)
                .is_some_and(|held| held.contains(&&extent))
            {
                finished.pending.push(row.hash);
            } else if prefixes
                .get(&extent.segment)
                .is_none_or(|end| extent.offset >= *end)
            {
                finished.punched.push(row.hash);
                descriptors.push(row.descriptor);
                extents
                    .entry((row.segment, row.end.expect("checked boundary") as u64))
                    .or_default()
                    .push(extent);
            }
        }
        if !extents.is_empty() {
            blobs.open_writer(&mut state)?;
            // An error from punch or commit can leave the marker over punched
            // bytes. Admission may reuse marked bytes only after normal recovery.
            state.punch_incomplete = true;
            for ((segment, end), ranges) in extents {
                if segment == segments::name(state.base) {
                    state
                        .writer
                        .as_mut()
                        .expect("writer opened")
                        .punch(&ranges)?;
                } else {
                    // Open must never truncate a sealed file to fit a stale snapshot.
                    if segments::base(&segment)? >= state.base
                        || blobs.root().join(&segment).metadata()?.len() != end
                    {
                        return Err(crate::Error::Invalid(
                            "sealed segment differs from its committed boundary".into(),
                        ));
                    }
                    SegmentWriter::open(blobs.root(), segment, end, &[], 0o600)?.punch(&ranges)?;
                }
            }
        }
    }
    if !cancelled.is_empty() {
        sqlx::query!(
            "UPDATE core.blob_extents SET deleting=false WHERE hash=ANY($1) AND deleting",
            &cancelled
        )
        .execute(&mut *tx)
        .await?;
    }
    if !finished.punched.is_empty() {
        let removed = sqlx::query!(
            "DELETE FROM core.blob_extents e USING unnest($1::text[], $2::bytea[]) AS done(hash, descriptor)
             WHERE e.hash=done.hash AND e.descriptor=done.descriptor AND e.deleting",
            &finished.punched,
            &descriptors
        )
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if removed != finished.punched.len() as u64 {
            return Err(crate::Error::Invalid(
                "punched extent differs from its marked descriptor".into(),
            ));
        }
    }
    tx.commit().await?;
    blobs.state()?.punch_incomplete = false;
    Ok(finished)
}
