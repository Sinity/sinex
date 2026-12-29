//! What the offline diagnostics read while the daemon is down: a read-only
//! snapshot of the database's state, and the stored blob names to verify.
//! Nothing here writes.
//!
//! Fusion figures by access class: the archive journal decides which
//! readings enter or leave the count in the transition's transaction, and the
//! writer keeps figure and class by event ID so restoring a cold reading needs
//! no payload read; tombstoning the archived reading erases that lookup.
use crate::Result;
use sqlx::{Connection, PgConnection};

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub commit_seq: i64,
    /// The newest applied schema version, `None` when the database has none.
    pub schema_version: Option<i32>,
    pub search_position: Option<i64>,
    pub failures_24h: i64,
    pub blobs: i64,
}

pub async fn connect(url: &str) -> Result<PgConnection> {
    Ok(PgConnection::connect(url).await?)
}

/// The database's state, read in one read-only transaction.
pub async fn snapshot(conn: &mut PgConnection) -> Result<Snapshot> {
    let mut tx = conn.begin().await?;
    sqlx::query!("SET TRANSACTION READ ONLY")
        .execute(&mut *tx)
        .await?;
    let has_schema = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = 'sinex_schema' AND tablename = 'applied') AS "exists!""#,
    )
    .fetch_one(&mut *tx)
    .await?;
    if !has_schema {
        return Ok(Snapshot {
            commit_seq: 0,
            schema_version: None,
            search_position: None,
            failures_24h: 0,
            blobs: 0,
        });
    }
    let positions = positions(&mut tx).await?;
    let row = sqlx::query!(
        r#"SELECT
             (SELECT count(*) FROM core.blobs WHERE status = 'present') AS "blobs!""#,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.rollback().await?;
    Ok(Snapshot {
        commit_seq: positions.commit_seq,
        schema_version: positions.schema_version,
        search_position: positions.search_position,
        failures_24h: positions.failures_24h,
        blobs: row.blobs,
    })
}

/// How far commits, the schema and the search index are.
pub struct Positions {
    pub commit_seq: i64,
    pub schema_version: Option<i32>,
    pub search_position: Option<i64>,
    pub failures_24h: i64,
}

pub async fn positions(conn: &mut PgConnection) -> Result<Positions> {
    Ok(sqlx::query_as!(
        Positions,
        r#"SELECT
             (SELECT value FROM core.counters WHERE name = 'commit_seq') AS "commit_seq!",
             (SELECT max(version) FROM sinex_schema.applied) AS schema_version,
             (SELECT commit_seq FROM core.consumer_positions WHERE consumer = $1) AS search_position,
             (SELECT count(*) FROM raw.failures WHERE failed_at > now() - interval '24 hours') AS "failures_24h!""#,
        crate::read_models::SEARCH_TEXT,
    )
    .fetch_one(&mut *conn)
    .await?)
}

/// The names of every blob the database says is stored, in table order. That
/// is close to append order, so a check of them all reads the segment forward.
pub async fn blob_names(conn: &mut PgConnection) -> Result<Vec<String>> {
    Ok(
        sqlx::query_scalar!("SELECT hash FROM core.blobs WHERE status = 'present'")
            .fetch_all(&mut *conn)
            .await?,
    )
}

/// Recorded refusals in the last 24 hours, counted once for each event type
/// in a frame. A frame without a source or event type keeps that value unknown.
#[derive(Debug, serde::Serialize)]
pub struct IngressRefusals {
    pub producer: String,
    pub source: Option<String>,
    pub event_type: Option<String>,
    pub refusal_kind: Option<String>,
    pub frames: i64,
}

pub async fn ingress_refusals(conn: &mut PgConnection) -> Result<Vec<IngressRefusals>> {
    Ok(sqlx::query_as!(IngressRefusals, r#"SELECT f.producer,
        f.outcome->>'source' AS source, kinds.event_type,
        f.outcome->>'kind' AS refusal_kind, count(*) AS "frames!"
        FROM core.ingress_frames f
        LEFT JOIN LATERAL jsonb_array_elements_text(f.outcome->'event_types') kinds(event_type) ON true
        WHERE f.refusal IS NOT NULL AND f.received_at > now() - interval '24 hours'
        GROUP BY f.producer, f.outcome->>'source', kinds.event_type, f.outcome->>'kind'
        ORDER BY f.producer, source, kinds.event_type, refusal_kind"#)
        .fetch_all(&mut *conn).await?)
}

/// The newest recorded malformed refusal of every producer that has one.
#[derive(Debug, serde::Serialize)]
pub struct ProducerError {
    pub producer: String,
    /// Only the receipt number is public. Frame names and decoder
    /// diagnostics can both include supplied data.
    pub number: i64,
}

pub async fn producer_errors(conn: &mut PgConnection) -> Result<Vec<ProducerError>> {
    Ok(sqlx::query_as!(
        ProducerError,
        r#"SELECT DISTINCT ON (producer)
        producer, number FROM core.ingress_frames
        WHERE refusal IS NOT NULL AND outcome->>'kind' = 'malformed'
        ORDER BY producer, number DESC"#
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// One fusion family's ambiguity: the pairs it had to choose about by
/// decision state, and its fused records chosen among several candidates.
#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub struct FusionAmbiguity {
    pub family: String,
    pub undecided: i64,
    pub decided: i64,
    pub ambiguous_fused: i64,
}

/// Ambiguity per fusion family over the live records the caller can see.
/// `families` pairs each family with its fused kind, so fused records with
/// `ambiguous > 1` count under their family. Results sort by family name, keeping each
/// requested row, including duplicates and families with zero counts.
pub async fn fusion_ambiguity(
    conn: &mut PgConnection,
    families: &[(String, String)],
) -> Result<Vec<FusionAmbiguity>> {
    let (names, fused_types): (Vec<String>, Vec<String>) = families.iter().cloned().unzip();
    Ok(sqlx::query_file_as!(
        FusionAmbiguity,
        "src/diagnostics/fusion_counts.sql",
        &names,
        &fused_types,
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// A retained located content and one current recorded path, if it has any.
/// Paths are observations, not evidence that the external bytes still exist.
pub struct LocatedFilePath {
    pub content: String,
    pub root: Option<String>,
    pub native_root: Option<String>,
    pub path: Option<String>,
    pub native_path: Option<String>,
}

/// Original listing facts for the on-demand located-file diagnostic.
/// Acquisition order keeps replayed old listings from superseding newer paths.
pub async fn located_file_paths(conn: &mut PgConnection) -> Result<Vec<LocatedFilePath>> {
    Ok(
        sqlx::query_file_as!(LocatedFilePath, "src/diagnostics/located_files.sql")
            .fetch_all(conn)
            .await?,
    )
}

/// Per-producer refusal totals and the latest public diagnosis. Native scope
/// keys and payload values stay out of general daemon status.
#[derive(Debug, serde::Serialize)]
pub struct DerivationRefusal {
    pub derivation: String,
    pub failed: i64,
    /// Refusals recorded in the last 24 hours: new failures, as opposed to
    /// long-standing ones status lists without treating them as news.
    pub failed_24h: i64,
    pub latest_reason: String,
}

pub async fn derivation_refusals(conn: &mut PgConnection) -> Result<Vec<DerivationRefusal>> {
    Ok(sqlx::query_as!(DerivationRefusal,
        r#"SELECT n.derivation AS "derivation!",n.failed AS "failed!",n.failed_24h AS "failed_24h!",latest.reason AS "latest_reason!" FROM
           (SELECT derivation,count(*) AS failed,
                   count(*) FILTER (WHERE refused_at > now() - interval '24 hours') AS failed_24h
            FROM derivation.refusals GROUP BY derivation) n
           CROSS JOIN LATERAL (SELECT reason FROM derivation.refusals r WHERE r.derivation=n.derivation ORDER BY refused_at DESC,input LIMIT 1) latest
           ORDER BY n.derivation"#
    ).fetch_all(conn).await?)
}

#[cfg(test)]
mod tests;
