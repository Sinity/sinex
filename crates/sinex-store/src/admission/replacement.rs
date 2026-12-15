//! Membership and reading identity are separate. Only a replacement may
//! supersede a keyed reading directly, and only under that reading's key.
use super::classify::Classified;
use crate::{Error, Result};
use sinex_model::{Class, Event, FrameReplacement};
use sqlx::PgConnection;

pub struct Member {
    pub producer_identity: Option<String>,
    pub producer_family: Option<String>,
    pub event_type: String,
    pub kind_version: i64,
    pub source: String,
    pub source_version: Option<i64>,
    class: String,
    pub live: bool,
    pub shared: bool,
    pub tombstoned: bool,
    pub changed: bool,
}

impl Member {
    pub fn class(&self) -> Result<Class> {
        crate::privacy::parse_class(&self.class)
    }
}

/// Current outputs, plus visibility changes after the plan. Returns only
/// metadata. Historical memberships retain the changes for an emptied key.
pub async fn members(conn: &mut PgConnection, replace: &FrameReplacement) -> Result<Vec<Member>> {
    Ok(sqlx::query_as!(
        Member,
        r#"SELECT e.producer_identity, e.producer_family,
                  COALESCE(e.event_type, t.event_type) AS "event_type!",
                  COALESCE(e.kind_version, 0) AS "kind_version!",
                  COALESCE(e.source, t.source) AS "source!", e.source_version,
                  COALESCE(e.class, t.class, 'sealed') AS "class!",
                  m.live AS "live!", t.event_id IS NOT NULL AS "tombstoned!",
                  (m.live AND EXISTS (SELECT 1 FROM derivation.outputs other
                     WHERE other.event_id=m.event_id AND other.selected IS NOT FALSE
                       AND (other.derivation, other.key) <> ($1, $2))) AS "shared!",
                  (m.changed OR e.commit_seq > $3) AS "changed!"
           FROM (
             SELECT o.event_id, (
               EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id=o.event_id)
               OR EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id=o.event_id)
             ) AS live, EXISTS (
               SELECT 1 FROM audit.archive_changes a
               WHERE a.event_id=o.event_id AND a.commit_seq > $3
             ) AS changed
             FROM derivation.outputs o WHERE o.derivation=$1 AND o.key=$2
           ) m LEFT JOIN LATERAL (
             SELECT producer_identity, producer_family, event_type, kind_version, source,
                    source_version, class, commit_seq
             FROM core.events WHERE id=m.event_id OFFSET 0
           ) e ON true LEFT JOIN core.event_tombstones t ON t.event_id=m.event_id AND m.changed
           WHERE (m.live OR m.changed) AND (e.commit_seq IS NOT NULL OR t.event_id IS NOT NULL)"#,
        replace.derivation,
        replace.key,
        replace.position,
    )
    .fetch_all(conn)
    .await?)
}

/// Whether a tombstone erased an output of the replacement's key after its
/// planned read. The erasure removed the key's memberships, so [`members`]
/// no longer sees the change.
pub async fn erased_since(conn: &mut PgConnection, replace: &FrameReplacement) -> Result<bool> {
    Ok(sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM derivation.erased_keys
             WHERE derivation = $1 AND key_hash = md5($2::jsonb::text)::uuid
               AND erased_seq > $3) AS "erased!""#,
        replace.derivation,
        replace.key,
        replace.position,
    )
    .fetch_one(conn)
    .await?)
}

/// Classification precedes any archive or insert. Check both outcomes that
/// reuse a live ID and those that would supersede one with a new ID.
pub(super) async fn check_classified(
    conn: &mut PgConnection,
    replace: Option<&FrameReplacement>,
    events: &[Event],
    classified: &Classified,
) -> Result<()> {
    let mut targets: Vec<_> = classified.changes().map(|(_, id)| id).collect();
    if replace.is_some() {
        targets.extend(
            events
                .iter()
                .zip(&classified.resolved)
                .filter_map(|(event, id)| id.filter(|id| *id != event.id.0)),
        );
    }
    if targets.is_empty() {
        return Ok(());
    }
    let conflicting = sqlx::query_scalar!(
        r#"SELECT EXISTS (
           SELECT 1 FROM unnest($1::uuid[]) target(id)
           WHERE EXISTS (
               SELECT 1 FROM derivation.outputs o WHERE o.event_id=target.id
                 AND o.selected IS NOT FALSE
                 AND ($2::text IS NULL OR (o.derivation, o.key) <> ($2, $3::jsonb))
           ) OR ($2 IS NOT NULL AND NOT EXISTS (
               SELECT 1 FROM derivation.outputs o WHERE o.event_id=target.id
                 AND o.derivation=$2 AND o.key=$3
           ))
         ) AS "conflicting!""#,
        &targets,
        replace.map(|r| r.derivation.as_str()),
        replace.map(|r| &r.key),
    )
    .fetch_one(conn)
    .await?;
    if conflicting {
        return Err(Error::KeyOwnership);
    }
    Ok(())
}

pub(super) fn archive_limit(outputs: usize) -> Error {
    Error::Invalid(format!(
        "the replacement would archive {outputs} earlier outputs of its key; one write archives at most {}",
        crate::ARCHIVED_PER_TRANSACTION
    ))
}
