//! The visibility of subjects and effects is checked against the caller of
//! this attempt. The request and operation tables retain identities only.
use super::Operation;
use crate::{Error, Result};
use sinex_model::lifecycle::Scope;
use sqlx::PgConnection;
use uuid::Uuid;

pub(super) fn require(allowed: bool) -> Result<()> {
    if allowed {
        Ok(())
    } else {
        Err(Error::LifecycleGrant)
    }
}

pub(super) async fn events(conn: &mut PgConnection, ids: &[Uuid]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    require(
        sqlx::query_scalar!(
            r#"SELECT NOT EXISTS (
             SELECT 1 FROM unnest($1::uuid[]) n(id)
             JOIN LATERAL (
               SELECT class FROM core.events WHERE id=n.id
               UNION ALL SELECT class FROM core.event_tombstones WHERE event_id=n.id
             ) subject ON true WHERE NOT core.class_visible(subject.class)
           ) AS "allowed!""#,
            ids
        )
        .fetch_one(conn)
        .await?,
    )
}

pub(super) async fn materials(conn: &mut PgConnection, ids: &[Uuid]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    require(sqlx::query_scalar!(
        r#"SELECT NOT EXISTS (
             SELECT 1 FROM privacy.data_keys WHERE material_id=ANY($1) AND NOT core.class_visible(class)
           ) AS "allowed!""#,
        ids,
    ).fetch_one(conn).await?)
}

/// Refuse an entire selected population rather than silently dropping any
/// protected subjects from a move or from its retained answer.
pub async fn check_scope_grants(
    conn: &mut PgConnection,
    scope: &Scope,
    position: i64,
) -> Result<()> {
    match scope {
        Scope::Events { events: ids, .. } => {
            events(conn, &ids.iter().map(|id| id.0).collect::<Vec<_>>()).await
        }
        Scope::Materials { materials: ids } => {
            let ids: Vec<_> = ids.iter().map(|id| id.0).collect();
            materials(conn, &ids).await?;
            require(
                sqlx::query_scalar!(
                    r#"SELECT NOT EXISTS (
                     SELECT 1 FROM core.events WHERE material_id=ANY($1)
                       AND commit_seq<=$2 AND NOT core.class_visible(class)
                   ) AS "allowed!""#,
                    &ids,
                    position,
                )
                .fetch_one(conn)
                .await?,
            )
        }
        Scope::Run { run } => require(
            sqlx::query_scalar!(
                r#"SELECT NOT EXISTS (
                 SELECT 1 FROM core.events WHERE run_id=$1 AND commit_seq<=$2
                   AND NOT core.class_visible(class)
               ) AS "allowed!""#,
                run.0,
                position,
            )
            .fetch_one(conn)
            .await?,
        ),
        Scope::Source {
            source,
            after,
            before,
        } => require(
            sqlx::query_scalar!(
                r#"SELECT NOT EXISTS (
                 SELECT 1 FROM core.events WHERE source=$1 AND commit_seq<=$2
                   AND ($3::timestamptz IS NULL OR ts_orig>=$3)
                   AND ($4::timestamptz IS NULL OR ts_orig<$4)
                   AND NOT core.class_visible(class)
               ) AS "allowed!""#,
                source,
                position,
                after.map(|time| time.0),
                before.map(|time| time.0),
            )
            .fetch_one(conn)
            .await?,
        ),
        Scope::Operation { operation } => changes(conn, operation.0).await,
        Scope::MaterialOnly { .. } => Err(Error::LifecycleGrant),
    }
}

async fn changes(conn: &mut PgConnection, operation: Uuid) -> Result<()> {
    require(
        sqlx::query_scalar!(
            r#"SELECT NOT EXISTS (
             SELECT 1 FROM audit.archive_changes c
             JOIN LATERAL (
               SELECT class FROM core.events WHERE id=c.event_id
               UNION ALL SELECT class FROM core.event_tombstones WHERE event_id=c.event_id
             ) subject ON true
             WHERE c.operation_id=$1 AND NOT core.class_visible(subject.class)
             UNION ALL
             SELECT 1 FROM raw.material_changes c JOIN privacy.data_keys k USING (material_id)
             WHERE c.operation_id=$1 AND NOT core.class_visible(k.class)
           ) AS "allowed!""#,
            operation,
        )
        .fetch_one(conn)
        .await?,
    )
}

pub async fn check_receipt_grants(
    conn: &mut PgConnection,
    op: &Operation,
    refusals: &[super::Refusal],
) -> Result<()> {
    check_scope_grants(conn, &op.scope, op.start_seq).await?;
    changes(conn, op.id.0).await?;
    let mut event_ids = Vec::new();
    super::Refusal::extend_disclosed_events(refusals, &mut event_ids)?;
    events(conn, &event_ids).await?;
    let members: Vec<_> = refusals.iter().map(|refusal| refusal.member).collect();
    materials(conn, &members).await
}

/// Refuse a producer's selection unless the producer produced every subject:
/// each selected reading carries its identity, each material arrived in one of
/// its frames and a named operation was its own. The cascade from those
/// subjects follows the lifecycle's whole-chain rule under the grants check.
pub async fn check_scope_owner(
    conn: &mut PgConnection,
    scope: &Scope,
    position: i64,
    producer: &str,
) -> Result<()> {
    let owned =
        match scope {
            Scope::Events { events, .. } => {
                let ids: Vec<Uuid> = events.iter().map(|id| id.0).collect();
                sqlx::query_scalar!(
                    r#"SELECT NOT EXISTS (
                     SELECT 1 FROM unnest($1::uuid[]) n(id)
                     LEFT JOIN core.events e ON e.id = n.id
                     WHERE e.producer_identity IS DISTINCT FROM $2
                   ) AS "owned!""#,
                    &ids,
                    producer,
                )
                .fetch_one(&mut *conn)
                .await?
            }
            Scope::Materials { materials } => {
                let ids: Vec<Uuid> = materials.iter().map(|id| id.0).collect();
                sqlx::query_scalar!(
                    r#"SELECT NOT EXISTS (
                     SELECT 1 FROM unnest($1::uuid[]) n(id)
                     WHERE NOT EXISTS (
                       SELECT 1 FROM core.ingress_frames f
                       WHERE f.material_id = n.id AND f.producer = $2 AND f.refusal IS NULL)
                   ) AND NOT EXISTS (
                     SELECT 1 FROM core.events WHERE material_id = ANY($1) AND commit_seq <= $3
                       AND producer_identity IS DISTINCT FROM $2
                   ) AS "owned!""#,
                    &ids,
                    producer,
                    position,
                )
                .fetch_one(&mut *conn)
                .await?
            }
            Scope::Run { run } => sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM core.events WHERE run_id = $1 AND commit_seq <= $3)
                 AND NOT EXISTS (
                   SELECT 1 FROM core.events WHERE run_id = $1 AND commit_seq <= $3
                     AND producer_identity IS DISTINCT FROM $2
                 ) AS "owned!""#,
                run.0,
                producer,
                position,
            )
            .fetch_one(&mut *conn)
            .await?,
            Scope::Source {
                source,
                after,
                before,
            } => {
                sqlx::query_scalar!(
                    r#"SELECT NOT EXISTS (
                 SELECT 1 FROM core.events WHERE source = $1 AND commit_seq <= $2
                   AND ($3::timestamptz IS NULL OR ts_orig >= $3)
                   AND ($4::timestamptz IS NULL OR ts_orig < $4)
                   AND producer_identity IS DISTINCT FROM $5
               ) AS "owned!""#,
                    source,
                    position,
                    after.map(|time| time.0),
                    before.map(|time| time.0),
                    producer,
                )
                .fetch_one(&mut *conn)
                .await?
            }
            Scope::Operation { operation } => {
                sqlx::query_scalar!(
                    r#"SELECT EXISTS (
                 SELECT 1 FROM core.operations WHERE id = $1 AND actor = 'producer:' || $2
               ) AS "owned!""#,
                    operation.0,
                    producer,
                )
                .fetch_one(&mut *conn)
                .await?
            }
            Scope::MaterialOnly { .. } => false,
        };
    if owned {
        Ok(())
    } else {
        Err(Error::LifecycleOwner)
    }
}
