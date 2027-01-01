//! Material status. A phase's materials move after its last batch of
//! readings, so a material is archived only once every reading read from it
//! is, and tombstoned only once every one is a skeleton.
use super::{Operation, Phase, Refusal};
use crate::Result;
use sinex_model::DbCheck;
use sinex_model::lifecycle::{MaterialStatus, Scope};
use sqlx::PgConnection;
use uuid::Uuid;

#[derive(Debug, Default)]
pub(super) struct Moved {
    pub materials: u64,
    /// Stored bytes marked for removal.
    pub remove: Vec<String>,
    /// Tombstoned materials whose bytes another material still holds.
    pub kept: Vec<Uuid>,
}

pub(super) enum Finish {
    Moved(Moved),
    Refused(Refusal),
}

/// At the writer boundary, no reading may remain live when archiving a
/// material, or survive as more than a skeleton when tombstoning it. A replay
/// above the accepted cut or a restore behind the cursor can leave such a
/// reading. The finite operation cannot add it to its population.
async fn remaining(
    conn: &mut PgConnection,
    ids: &[Uuid],
    to: MaterialStatus,
    excluded: &[Uuid],
    check_grants: bool,
) -> Result<Option<Refusal>> {
    if ids.is_empty() || to == MaterialStatus::Live {
        return Ok(None);
    }
    let blocker = sqlx::query!(
        r#"SELECT e.material_id AS "material!", e.id
           FROM core.events e
           WHERE e.material_id = ANY($1)
             AND ($2 OR EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = e.id)
                     OR EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = e.id))
             AND NOT EXISTS (SELECT 1 FROM unnest($3::uuid[]) moved(id) WHERE moved.id = e.id)
           LIMIT 1"#,
        ids,
        to == MaterialStatus::Tombstoned,
        excluded,
    )
    .fetch_optional(&mut *conn)
    .await?;
    let Some(blocker) = blocker else {
        return Ok(None);
    };
    if check_grants {
        super::grants::events(conn, &[blocker.id]).await?;
    }
    let reason = match to {
        MaterialStatus::Archived => {
            "a reading is still live outside this archive's remaining selection"
        }
        MaterialStatus::Tombstoned => "a reading would survive this tombstone",
        MaterialStatus::Live => unreachable!(),
    };
    Ok(Some(Refusal {
        member: blocker.material,
        related_event: Some(blocker.id),
        reason: format!("{reason}: {}", blocker.id),
    }))
}

/// The materials a phase moves, and the status they move to.
async fn selected(
    conn: &mut PgConnection,
    op: &Operation,
    phase: Phase,
) -> Result<(Vec<Uuid>, MaterialStatus)> {
    let to = match phase {
        Phase::Archive | Phase::ArchiveMadeLive => MaterialStatus::Archived,
        Phase::Restore => MaterialStatus::Live,
        Phase::Tombstone => MaterialStatus::Tombstoned,
    };
    let from = match to {
        MaterialStatus::Archived => MaterialStatus::Live,
        MaterialStatus::Live | MaterialStatus::Tombstoned => MaterialStatus::Archived,
    };
    let ids = match (&op.scope, phase) {
        (Scope::Materials { materials }, _) => {
            let materials: Vec<Uuid> = materials.iter().map(|m| m.0).collect();
            sqlx::query_scalar!(
                r#"SELECT id AS "id!" FROM raw.material_state WHERE id = ANY($1) AND status = $2 ORDER BY id"#,
                &materials,
                from.as_db()
            )
            .fetch_all(&mut *conn)
            .await?
        }
        // Undo only the operation's transitions that still determine status.
        (Scope::Operation { operation }, _) => sqlx::query_scalar!(
            r#"SELECT c.material_id FROM raw.material_changes c
               WHERE c.operation_id = $1 AND c.status = $2
                 AND NOT EXISTS (SELECT 1 FROM raw.material_changes later
                                 WHERE later.material_id = c.material_id AND later.commit_seq > c.commit_seq)
               ORDER BY c.material_id"#,
            operation.0,
            from.as_db()
        )
        .fetch_all(&mut *conn)
        .await?,
        _ => Vec::new(),
    };
    Ok((ids, to))
}

/// Move the phase's materials and, for a tombstone, mark their bytes for
/// removal where nothing else holds them.
pub(super) async fn finish_phase(
    conn: &mut PgConnection,
    op: &Operation,
    phase: Phase,
    seq: i64,
    check_grants: bool,
) -> Result<Finish> {
    let (ids, to) = selected(conn, op, phase).await?;
    if check_grants {
        super::grants::materials(conn, &ids).await?;
    }
    if let Some(refusal) = remaining(conn, &ids, to, &[], check_grants).await? {
        return Ok(Finish::Refused(refusal));
    }
    let mut moved = Moved {
        materials: ids.len() as u64,
        ..Moved::default()
    };
    if ids.is_empty() {
        return Ok(Finish::Moved(moved));
    }
    sqlx::query!(
        r#"INSERT INTO raw.material_changes (material_id, commit_seq, status, operation_id)
           SELECT id, $2, $3, $4 FROM unnest($1::uuid[]) id"#,
        &ids,
        seq,
        to.as_db(),
        op.id.0
    )
    .execute(&mut *conn)
    .await?;
    if to == MaterialStatus::Tombstoned {
        // What the material's records held goes with it: their failures and
        // the parser memory saved at it.
        sqlx::query!("DELETE FROM raw.failures WHERE material_id = ANY($1)", &ids)
            .execute(&mut *conn)
            .await?;
        sqlx::query!(
            "DELETE FROM raw.reader_memory WHERE material_id = ANY($1)",
            &ids
        )
        .execute(&mut *conn)
        .await?;
        let (remove, kept) = unshared(conn, &ids, &[]).await?;
        super::bytes::mark_removing(conn, &remove).await?;
        moved.remove = remove;
        moved.kept = kept;
    }
    Ok(Finish::Moved(moved))
}

/// What [`finish_phase`] would move, read-only.
pub(super) async fn compare_phase(
    conn: &mut PgConnection,
    op: &Operation,
    phase: Phase,
    moving: impl Iterator<Item = Uuid>,
    check_grants: bool,
) -> Result<Finish> {
    let (ids, to) = selected(conn, op, phase).await?;
    if check_grants {
        super::grants::materials(conn, &ids).await?;
    }
    let excluded: Vec<_> =
        if to == MaterialStatus::Tombstoned || (!ids.is_empty() && to != MaterialStatus::Live) {
            moving.collect()
        } else {
            Vec::new()
        };
    if !ids.is_empty()
        && to != MaterialStatus::Live
        && let Some(refusal) = remaining(conn, &ids, to, &excluded, check_grants).await?
    {
        return Ok(Finish::Refused(refusal));
    }
    let mut moved = Moved {
        materials: ids.len() as u64,
        ..Moved::default()
    };
    if to == MaterialStatus::Tombstoned {
        (moved.remove, moved.kept) = unshared(conn, &ids, &excluded).await?;
    }
    Ok(Finish::Moved(moved))
}

/// Include event claims that would disappear in the same operation.
async fn unshared(
    conn: &mut PgConnection,
    materials: &[Uuid],
    events: &[Uuid],
) -> Result<(Vec<String>, Vec<Uuid>)> {
    if materials.is_empty() {
        return Ok((
            super::bytes::retiring(conn, &[], &[], events).await?,
            Vec::new(),
        ));
    }
    let (ids, names): (Vec<_>, Vec<_>) = sqlx::query!(
        "SELECT id, blob FROM raw.materials WHERE id = ANY($1) ORDER BY id",
        materials
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|r| (r.id, r.blob))
    .unzip();
    let remove = super::bytes::retiring(conn, &names, materials, events).await?;
    let kept = ids
        .into_iter()
        .zip(names)
        .filter_map(|(id, name)| remove.binary_search(&name).is_err().then_some(id))
        .collect();
    Ok((remove, kept))
}
