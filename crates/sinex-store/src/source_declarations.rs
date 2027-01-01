//! Immutable installed versions of built-in sources.
use crate::{Error, Result};
use futures::TryStreamExt;
use sinex_model::{KindDeclaration, SourceDeclaration, SourceRef};
use sqlx::{Connection, PgConnection};

#[cfg(test)]
mod tests;

pub async fn register(conn: &mut PgConnection, declarations: &[SourceDeclaration]) -> Result<()> {
    install(conn, declarations).await.map(drop)
}

/// Frame attestations must use the exact installed declarations even when
/// today's configuration only updates their schema comments.
pub async fn register_configured(
    conn: &mut PgConnection,
    declarations: &mut [SourceDeclaration],
) -> Result<()> {
    for (index, saved) in install(conn, declarations).await? {
        declarations[index] = saved;
    }
    Ok(())
}

async fn install(
    conn: &mut PgConnection,
    declarations: &[SourceDeclaration],
) -> Result<Vec<(usize, SourceDeclaration)>> {
    let mut tx = conn.begin().await?;
    sqlx::query("LOCK TABLE registry.source_declarations IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    let mut expected = std::collections::BTreeMap::new();
    for kind in declarations.iter().flat_map(|source| &source.kinds) {
        if let Some(known) = expected.insert(kind.kind.clone(), kind)
            && !known.same_contract(kind)
        {
            return Err(Error::Invalid(
                "installed source catalogs disagree on one kind version".into(),
            ));
        }
    }
    let refs = expected.keys().cloned().collect::<Vec<_>>();
    let registered = sinex_schema::kinds::load(&mut tx, &refs).await?;
    if registered.iter().any(|(kind, definition)| {
        expected
            .get(kind)
            .is_none_or(|known| !known.same_contract(definition))
    }) {
        return Err(Error::Invalid(
            "installed source catalog conflicts with a registered kind version".into(),
        ));
    }
    let names = refs
        .iter()
        .map(|kind| kind.name.clone())
        .collect::<Vec<_>>();
    {
        // Saved declarations share kind definitions too; PostgreSQL returns
        // each distinct saved definition once.
        let mut rows = sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT k::text FROM registry.source_declarations d
             CROSS JOIN LATERAL jsonb_array_elements(d.definition->'kinds') k
             WHERE k->'kind'->>'name'=ANY($1)",
        )
        .bind(names)
        .fetch(&mut *tx);
        while let Some(value) = rows.try_next().await? {
            let saved: KindDeclaration = serde_json::from_str(&value).map_err(|error| {
                Error::Invalid(format!("invalid installed source declaration: {error}"))
            })?;
            if expected
                .get(&saved.kind)
                .is_some_and(|known| !known.same_contract(&saved))
            {
                return Err(Error::Invalid(
                    "installed source catalogs disagree on one kind version".into(),
                ));
            }
        }
    }
    // RETURNING sees the new rows and the statement snapshot sees the old
    // ones. Compare every input, including duplicates skipped by ON CONFLICT.
    let fingerprints: Vec<_> = declarations
        .iter()
        .map(SourceDeclaration::fingerprint)
        .collect();
    let definitions: Vec<_> = declarations.iter().map(sqlx::types::Json).collect();
    let differences = sqlx::query_as::<_, (i64, String, String, sqlx::types::Json<SourceDeclaration>)>(
        r#"WITH proposed AS (
              SELECT definition->'source'->>'name' AS name,
                     (definition->'source'->>'version')::bigint AS version,
                     definition->>'family' AS family, fingerprint, definition, i
              FROM unnest($1::text[], $2::jsonb[]) WITH ORDINALITY AS d(fingerprint, definition, i)
           ), inserted AS (
              INSERT INTO registry.source_declarations(name,version,family,fingerprint,definition)
              SELECT name,version,family,fingerprint,definition FROM proposed
              ON CONFLICT (name,version) DO NOTHING
              RETURNING name,version,family,fingerprint,definition
           )
           SELECT p.i-1,saved.family,saved.fingerprint,saved.definition FROM proposed p
           LEFT JOIN (
              SELECT name,version,family,fingerprint,definition FROM registry.source_declarations
              UNION ALL SELECT name,version,family,fingerprint,definition FROM inserted
           ) saved USING (name,version)
           WHERE (p.family,p.fingerprint,p.definition) IS DISTINCT FROM (saved.family,saved.fingerprint,saved.definition)"#,
    )
    .bind(fingerprints)
    .bind(definitions)
    .fetch_all(&mut *tx)
    .await?;
    let mut originals = Vec::with_capacity(differences.len());
    for (i, family, fingerprint, sqlx::types::Json(saved)) in differences {
        let index = usize::try_from(i).expect("input ordinality fits usize");
        let proposed = &declarations[index];
        if saved.source != proposed.source
            || family != saved.family
            || saved.family != proposed.family
            || saved.fingerprint() != fingerprint
            || saved.kinds.len() != proposed.kinds.len()
            || !saved
                .kinds
                .iter()
                .zip(&proposed.kinds)
                .all(|(a, b)| a.same_contract(b))
        {
            return Err(Error::Invalid(format!(
                "source {} version {} has a conflicting immutable declaration",
                proposed.source.name, proposed.source.version
            )));
        }
        originals.push((index, saved));
    }
    tx.commit().await?;
    Ok(originals)
}

pub async fn load(
    conn: &mut PgConnection,
    source: &SourceRef,
) -> Result<Option<SourceDeclaration>> {
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT fingerprint,definition::text FROM registry.source_declarations
         WHERE name=$1 AND version=$2",
    )
    .bind(&source.name)
    .bind(i64::from(source.version))
    .fetch_optional(conn)
    .await?;
    row.map(|(fingerprint, value)| {
        let declaration: SourceDeclaration = serde_json::from_str(&value).map_err(|error| {
            Error::Invalid(format!("invalid installed source declaration: {error}"))
        })?;
        if &declaration.source != source || declaration.fingerprint() != fingerprint {
            return Err(Error::Invalid(
                "installed source declaration fingerprint differs".into(),
            ));
        }
        Ok(declaration)
    })
    .transpose()
}
