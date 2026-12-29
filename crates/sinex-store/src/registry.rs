//! The catalogs of sources and derivations as rows, written from the Rust
//! catalogs when the daemon starts, so queries can list what is configured.
//! Event types are written with the schema, which the model declares.
use crate::Result;
use sqlx::PgConnection;
use std::collections::BTreeMap;

/// A source as the registry records it: its declaration, so queries and
/// status can list what is declared and what each source is expected to do.
#[derive(Clone, Debug, PartialEq)]
pub struct Source {
    pub name: String,
    /// Input shapes of the declarations that read it; empty when its records
    /// are written only on request.
    pub shapes: Vec<String>,
    pub version: i32,
    pub event_types: Vec<String>,
    pub purpose: String,
    pub expect: sinex_model::Expectation,
    pub expires_after: Option<std::time::Duration>,
}

/// Whole seconds, as the registry stores intervals.
fn seconds(duration: Option<std::time::Duration>) -> Option<i64> {
    duration.map(|duration| i64::try_from(duration.as_secs()).unwrap_or(i64::MAX))
}

/// Make `registry.sources` hold exactly `catalog`.
pub async fn write_sources(conn: &mut PgConnection, catalog: &[Source]) -> Result<()> {
    let names: Vec<String> = catalog.iter().map(|s| s.name.clone()).collect();
    sqlx::query!(
        "DELETE FROM registry.sources WHERE NOT (name = ANY($1))",
        &names
    )
    .execute(&mut *conn)
    .await?;
    for s in catalog {
        sqlx::query!(
            r#"INSERT INTO registry.sources (name, shapes, version, event_types, purpose,
                 expectation, silent_after, every, expires_after)
               VALUES ($1, $2, $3, $4, $5, $6, $7::bigint * interval '1 second',
                 $8::bigint * interval '1 second', $9::bigint * interval '1 second')
               ON CONFLICT (name) DO UPDATE SET shapes = EXCLUDED.shapes, version = EXCLUDED.version,
                 event_types = EXCLUDED.event_types, purpose = EXCLUDED.purpose,
                 expectation = EXCLUDED.expectation, silent_after = EXCLUDED.silent_after,
                 every = EXCLUDED.every, expires_after = EXCLUDED.expires_after
               WHERE (registry.sources.shapes, registry.sources.version,
                   registry.sources.event_types, registry.sources.purpose,
                   registry.sources.expectation, registry.sources.silent_after,
                   registry.sources.every, registry.sources.expires_after)
                 IS DISTINCT FROM (EXCLUDED.shapes, EXCLUDED.version, EXCLUDED.event_types,
                   EXCLUDED.purpose, EXCLUDED.expectation, EXCLUDED.silent_after,
                   EXCLUDED.every, EXCLUDED.expires_after)"#,
            s.name,
            &s.shapes,
            s.version,
            &s.event_types,
            s.purpose,
            s.expect.name(),
            seconds(s.expect.silent_after()),
            seconds(s.expect.every()),
            seconds(s.expires_after),
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Store each configured exclusion reason and clear sources no longer excluded.
pub async fn write_exclusions(
    conn: &mut PgConnection,
    exclusions: &BTreeMap<String, String>,
) -> Result<()> {
    let names: Vec<String> = exclusions.keys().cloned().collect();
    let reasons: Vec<String> = exclusions.values().cloned().collect();
    sqlx::query!(
        "WITH wanted AS (
          SELECT s.name, (SELECT x.reason FROM unnest($1::text[], $2::text[]) x(name, reason)
            WHERE x.name = s.name) AS reason
          FROM registry.sources s)
         UPDATE registry.sources s SET exclusion = w.reason FROM wanted w
         WHERE w.name = s.name AND s.exclusion IS DISTINCT FROM w.reason",
        &names,
        &reasons,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// A derivation as the registry records it.
#[derive(Clone, Debug, PartialEq)]
pub struct Derivation {
    pub name: String,
    /// `per_event` or `keyed`.
    pub kind: &'static str,
    pub version: i64,
    pub inputs: Vec<String>,
    pub outputs: Vec<String>,
}

/// Register the initial selection without changing an existing version or its progress.
pub async fn register_derivation(conn: &mut PgConnection, derivation: &Derivation) -> Result<()> {
    sqlx::query!(
        "INSERT INTO registry.derivations (name, kind, version, inputs, outputs)
         VALUES ($1,$2,$3,$4,$5) ON CONFLICT (name) DO NOTHING",
        derivation.name,
        derivation.kind,
        derivation.version,
        &derivation.inputs,
        &derivation.outputs,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// The selected version of a derivation; none for one never registered. The
/// selection is the version alone: builds that declare the same version run
/// the same selection, and each run's manifest names its build.
pub async fn selected(conn: &mut PgConnection, name: &str) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar!(
        "SELECT version FROM registry.derivations WHERE name=$1",
        name
    )
    .fetch_optional(conn)
    .await?)
}

/// The selected version of every registered derivation.
pub async fn selected_derivations(conn: &mut PgConnection) -> Result<Vec<(String, i64)>> {
    Ok(
        sqlx::query!("SELECT name,version FROM registry.derivations ORDER BY name")
            .fetch_all(conn)
            .await?
            .into_iter()
            .map(|row| (row.name, row.version))
            .collect(),
    )
}

/// The latest comparison this build made of each installed declaration.
pub async fn latest_comparisons(
    conn: &mut PgConnection,
    names: &[String],
    versions: &[i64],
    build: &str,
) -> Result<Vec<(String, i64, time::OffsetDateTime, i64, i64, bool)>> {
    Ok(sqlx::query!(
        r#"SELECT p.name AS "name!",c.id AS "id!",c.made_at AS "made_at!",c.keys AS "keys!",c.changed AS "changed!",
             (c.range_from IS NULL AND c.range_until IS NULL) AS "complete!"
           FROM unnest($1::text[],$2::bigint[]) p(name,version)
           JOIN LATERAL (SELECT id,made_at,keys,changed,range_from,range_until FROM derivation.comparisons
             WHERE derivation=p.name AND version=p.version AND context->>'build'=$3 ORDER BY id DESC LIMIT 1) c ON true"#,
        names,versions,build).fetch_all(conn).await?.into_iter()
        .map(|row| (row.name,row.id,row.made_at,row.keys,row.changed,row.complete)).collect())
}

#[cfg(test)]
mod tests;

/// Registered derivations that are not among `known`: producers a build
/// removed, whose outputs are archived once and whose registration then ends.
pub async fn removed_derivations(conn: &mut PgConnection, known: &[String]) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar!(
        "SELECT name FROM registry.derivations WHERE name <> ALL($1::text[]) ORDER BY name",
        known,
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// End a removed derivation's registration once its outputs are archived, so
/// a later start, or an undo of that archive, finds nothing to archive.
/// Nothing computes its keys or inputs any more, so its progress, pending and
/// waiting keys, diagnoses, comparisons, stored inputs and reads go with it.
/// Runs in the
/// writer's transaction ([`sinex_model::batch::DerivedScope::Forget`]).
pub(crate) async fn forget_derivation(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query!("DELETE FROM registry.derivations WHERE name = $1", name)
        .execute(&mut *conn)
        .await?;
    sqlx::query!("DELETE FROM derivation.dirty WHERE derivation = $1", name)
        .execute(&mut *conn)
        .await?;
    sqlx::query!("DELETE FROM derivation.waiting WHERE derivation = $1", name)
        .execute(&mut *conn)
        .await?;
    sqlx::query!(
        "DELETE FROM derivation.refusals WHERE derivation = $1",
        name
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM derivation.erased_keys WHERE derivation = $1",
        name
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!("DELETE FROM derivation.inputs WHERE derivation = $1", name)
        .execute(&mut *conn)
        .await?;
    sqlx::query!(
        "DELETE FROM derivation.comparisons WHERE derivation = $1",
        name
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM core.consumer_positions WHERE consumer = $1",
        crate::derivations::consumer(name)
    )
    .execute(&mut *conn)
    .await?;
    crate::reads::forget(conn, name).await
}
