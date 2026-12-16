//! A key selects exact output readings. A membership outlives a key's
//! selection and a reading's visibility, so membership history survives.
use crate::Result;
use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

/// Select outputs for keys. A membership withdrawn earlier is selected again.
pub(crate) async fn join_outputs(
    conn: &mut PgConnection,
    derivation: &str,
    keys: &[Value],
    outputs: &[Uuid],
) -> Result<()> {
    if outputs.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        r#"INSERT INTO derivation.outputs AS membership (derivation, key, event_id, selected)
           SELECT DISTINCT $1, f.key, f.event_id, true
           FROM unnest($2::jsonb[], $3::uuid[]) AS f(key, event_id)
           ON CONFLICT (derivation, key, event_id) DO UPDATE SET selected = true
             WHERE membership.selected IS DISTINCT FROM true"#,
        derivation,
        keys,
        outputs,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Withdraw the previous selections the new membership set does not keep.
/// Returns live readings that would have no owner after the offered joins.
/// An existing bounded replacement may narrow the withdrawal to one group.
pub(crate) async fn leave_outputs(
    conn: &mut PgConnection,
    derivation: &str,
    replacing: &[Value],
    offered: (&[Value], &[Uuid]),
    only: Option<&[Uuid]>,
) -> Result<Vec<Uuid>> {
    if replacing.is_empty() {
        return Ok(Vec::new());
    }
    let (out_keys, out_ids) = offered;
    Ok(sqlx::query_scalar!(
        r#"WITH withdrawn AS (
             UPDATE derivation.outputs o
             SET selected = false
             WHERE o.derivation = $1 AND o.key = ANY($2) AND o.selected IS NOT FALSE
               AND ($5::uuid[] IS NULL OR o.event_id = ANY($5))
               AND NOT EXISTS (
                 SELECT 1 FROM unnest($3::jsonb[], $4::uuid[]) pair(key, event_id)
                 WHERE pair.key = o.key AND pair.event_id = o.event_id)
               AND (o.selected OR EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = o.event_id)
                 OR EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = o.event_id))
             RETURNING o.event_id
           )
           SELECT DISTINCT w.event_id AS "event_id!" FROM withdrawn w
           WHERE NOT (w.event_id = ANY($4))
             AND (EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = w.event_id)
               OR EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = w.event_id))
             AND NOT EXISTS (
               SELECT 1 FROM derivation.outputs other WHERE other.event_id = w.event_id
                 AND other.selected IS NOT FALSE
                 AND NOT (other.derivation = $1 AND other.key = ANY($2)))
           ORDER BY 1"#,
        derivation,
        replacing,
        out_keys,
        out_ids,
        only,
    )
    .fetch_all(conn)
    .await?)
}

struct Membership {
    event_id: Uuid,
    derivation: String,
    key: Value,
    selected: Option<bool>,
    outside: bool,
}

async fn memberships(conn: &mut PgConnection, ids: &[Uuid]) -> Result<Vec<Membership>> {
    Ok(sqlx::query_as!(
        Membership,
        r#"SELECT o.event_id, o.derivation, o.key, o.selected,
          EXISTS (SELECT 1 FROM core.events e WHERE e.id = o.event_id
                  AND e.producer_identity IS NOT NULL) AS "outside!"
          FROM derivation.outputs o WHERE o.event_id = ANY($1)"#,
        ids
    )
    .fetch_all(conn)
    .await?)
}

/// A selected outside result can return as it was even if another key
/// withdrew its membership. Unknown historical selection is insufficient.
pub(crate) async fn held(
    conn: &mut PgConnection,
    ids: &[Uuid],
) -> Result<std::collections::HashSet<Uuid>> {
    let mut held = std::collections::HashSet::new();
    let mut returning = std::collections::HashSet::new();
    for row in memberships(conn, ids).await? {
        held.insert(row.event_id);
        if row.outside && row.selected == Some(true) {
            returning.insert(row.event_id);
        }
    }
    held.retain(|id| !returning.contains(id));
    Ok(held)
}

/// Only the daemon can consume its dirty keys.
pub(crate) async fn recomputable(
    conn: &mut PgConnection,
    ids: &[Uuid],
    keys: &dyn crate::DirtyKeys,
) -> Result<Vec<(String, Value)>> {
    let mut seen = std::collections::HashSet::new();
    Ok(memberships(conn, ids)
        .await?
        .into_iter()
        .filter(|row| !row.outside && row.selected != Some(false) && keys.computes(&row.derivation))
        .map(|row| (row.derivation, row.key))
        .filter(|pair| seen.insert(pair.clone()))
        .collect())
}
