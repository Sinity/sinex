//! Checked storage reads for authenticated producer orchestration.
use crate::Result;
use sinex_model::InputRef;
use sqlx::PgConnection;
use uuid::Uuid;

pub async fn family_unknown(
    conn: &mut PgConnection,
    producer: &str,
    ids: &[Uuid],
    family: &str,
) -> Result<bool> {
    Ok(sqlx::query_scalar!(r#"SELECT EXISTS(SELECT 1 FROM core.ingress_frames WHERE producer=$1 AND material_id=ANY($2) AND family IS DISTINCT FROM $3) AS "unknown!""#,producer,ids,family).fetch_one(conn).await?)
}
pub struct ReplayCustody {
    pub id: Uuid,
    pub blob: String,
    pub length: i64,
    pub status: String,
    pub available: bool,
}

/// Check custody of every extent for the exact replay materials, independent
/// of the segment layout. Retain the material and its lifecycle disposition.
pub async fn replay_custody(conn: &mut PgConnection, ids: &[Uuid]) -> Result<Vec<ReplayCustody>> {
    Ok(sqlx::query_as!(
        ReplayCustody,
        r#"SELECT m.id AS "id!", m.blob AS "blob!", m.length AS "length!",
                  m.status AS "status!", (core.blob_descriptors(m.blob) IS NOT NULL) AS "available!"
           FROM raw.material_state m WHERE m.id=ANY($1)"#,
        ids
    )
    .fetch_all(conn)
    .await?)
}
/// One positive receipt describes a material admission. Its family and source
/// are coordinates of the same acceptance, including when another producer
/// legitimately holds a separate receipt for the material.
pub struct MaterialReceipt {
    pub material: Uuid,
    pub producer: String,
    pub family: Option<String>,
    pub write_kind_prefixes: Option<Vec<String>>,
    pub source_name: Option<String>,
    pub source_version: Option<i64>,
}

impl MaterialReceipt {
    pub fn matches_source(
        &self,
        family: &str,
        source: &sinex_model::SourceRef,
        replay: bool,
    ) -> bool {
        self.family.as_deref() == Some(family)
            && self.source_name.as_deref() == Some(source.name.as_str())
            && (replay || self.source_version == Some(i64::from(source.version)))
    }
}

/// A material page uses its original positive receipt for both authority and
/// source metadata. Later receipts cannot supply either field for this read.
pub async fn material_origin(conn: &mut PgConnection, id: Uuid) -> Result<Option<MaterialReceipt>> {
    Ok(receipts(conn, &[id], Some(1)).await?.into_iter().next())
}

pub async fn material_receipts(
    conn: &mut PgConnection,
    ids: &[Uuid],
) -> Result<Vec<MaterialReceipt>> {
    receipts(conn, ids, None).await
}

async fn receipts(
    conn: &mut PgConnection,
    ids: &[Uuid],
    per_material: Option<i64>,
) -> Result<Vec<MaterialReceipt>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as!(
        MaterialReceipt,
        r#"SELECT requested.id AS "material!", f.producer, f.family, f.write_kind_prefixes,
                  f.source_name, f.source_version
           FROM unnest($1::uuid[]) requested(id)
           CROSS JOIN LATERAL (
               SELECT producer, family, write_kind_prefixes, source_name, source_version
               FROM core.ingress_frames
               WHERE material_id=requested.id AND refusal IS NULL
               ORDER BY number LIMIT $2
           ) f"#,
        ids,
        per_material
    )
    .fetch_all(conn)
    .await?)
}

pub struct MaterialOutput {
    pub kind: String,
    pub class: String,
}
/// The kind and stored class of each of `ids` that is still stored.
pub async fn event_outputs(
    conn: &mut PgConnection,
    ids: &[Uuid],
) -> Result<std::collections::HashMap<Uuid, MaterialOutput>> {
    if ids.is_empty() {
        return Ok(Default::default());
    }
    let rows = sqlx::query!(
        r#"SELECT e.id AS "id!",e.event_type AS "kind!",e.class AS "class!"
        FROM unnest($1::uuid[]) selected(id) CROSS JOIN LATERAL (
          SELECT e.id,e.event_type,e.class FROM core.events e WHERE e.id=selected.id OFFSET 0) e"#,
        ids
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.id,
                MaterialOutput {
                    kind: row.kind,
                    class: row.class,
                },
            )
        })
        .collect())
}
pub async fn material_classes(conn: &mut PgConnection, id: Uuid) -> Result<Vec<MaterialOutput>> {
    Ok(sqlx::query_as!(
        MaterialOutput,
        "SELECT DISTINCT e.event_type AS kind,e.class FROM core.events e WHERE e.material_id=$1",
        id
    )
    .fetch_all(conn)
    .await?)
}
pub async fn material_input(conn: &mut PgConnection, id: Uuid) -> Result<Option<InputRef>> {
    Ok(sqlx::query_as!(InputRef, "SELECT i.kind,i.locator,i.host FROM raw.materials m JOIN raw.inputs i ON i.id=m.input_id WHERE m.id=$1",id).fetch_optional(conn).await?)
}
/// Where held bytes are read from: one descriptor per extent, in order.
pub async fn descriptors(conn: &mut PgConnection, hash: &str) -> Result<Option<Vec<Vec<u8>>>> {
    Ok(
        sqlx::query_scalar!("SELECT core.blob_descriptors($1) AS descriptors", hash)
            .fetch_one(conn)
            .await?,
    )
}

pub async fn event_source(
    conn: &mut PgConnection,
    id: Uuid,
) -> Result<
    Option<(
        String,
        Option<i64>,
        Option<String>,
        Option<String>,
        Option<String>,
    )>,
> {
    Ok(sqlx::query_as("SELECT source,source_version,source_fingerprint,producer_family,producer_identity FROM core.events WHERE id=$1").bind(id).fetch_optional(conn).await?)
}

#[cfg(test)]
mod tests;
