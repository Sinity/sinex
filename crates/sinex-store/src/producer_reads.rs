//! Checked storage reads for authenticated producer orchestration.
use crate::Result;
use sinex_model::InputRef;
use sqlx::PgConnection;
use uuid::Uuid;

pub async fn material_families(
    conn: &mut PgConnection,
    ids: &[Uuid],
) -> Result<Vec<(Option<Uuid>, Option<String>)>> {
    Ok(sqlx::query!("SELECT material_id,family FROM core.ingress_frames WHERE material_id=ANY($1) AND refusal IS NULL",ids).fetch_all(conn).await?.into_iter().map(|row|(row.material_id,row.family)).collect())
}
pub async fn family_unknown(
    conn: &mut PgConnection,
    producer: &str,
    ids: &[Uuid],
    family: &str,
) -> Result<bool> {
    Ok(sqlx::query_scalar!(r#"SELECT EXISTS(SELECT 1 FROM core.ingress_frames WHERE producer=$1 AND material_id=ANY($2) AND family IS DISTINCT FROM $3) AS "unknown!""#,producer,ids,family).fetch_one(conn).await?)
}
pub struct ReplayExtent {
    pub id: Uuid,
    pub blob: String,
    pub length: i64,
    pub status: String,
    pub descriptors: Option<Vec<Vec<u8>>>,
}

/// Read custody for the exact materials to be replayed. A missing descriptor
/// leaves the material and its lifecycle disposition visible to the caller.
pub async fn replay_extents(conn: &mut PgConnection, ids: &[Uuid]) -> Result<Vec<ReplayExtent>> {
    Ok(sqlx::query_as!(
        ReplayExtent,
        r#"SELECT m.id AS "id!", m.blob AS "blob!", m.length AS "length!",
                  m.status AS "status!", core.blob_descriptors(m.blob) AS "descriptors?"
           FROM raw.material_state m WHERE m.id=ANY($1)"#,
        ids
    )
    .fetch_all(conn)
    .await?)
}
pub struct MaterialOrigin {
    pub family: Option<String>,
    pub write_kind_prefixes: Option<Vec<String>>,
    pub source_name: Option<String>,
    pub source_version: Option<i64>,
}

/// A material page uses one original positive receipt for its authority
/// and its source metadata. Later frames cannot supply either field.
pub async fn material_origin(conn: &mut PgConnection, id: Uuid) -> Result<Option<MaterialOrigin>> {
    Ok(sqlx::query_as!(
        MaterialOrigin,
        "SELECT family,write_kind_prefixes,source_name,source_version FROM core.ingress_frames
         WHERE material_id=$1 AND refusal IS NULL ORDER BY number LIMIT 1",
        id,
    )
    .fetch_optional(conn)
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

/// The source recorded with the material's original frame, never inferred
/// from a current parser or a producer-controlled input label.
pub async fn material_sources(
    conn: &mut PgConnection,
    ids: &[uuid::Uuid],
) -> crate::Result<Vec<(uuid::Uuid, Option<String>, Option<i64>)>> {
    Ok(sqlx::query_as("SELECT material_id,source_name,source_version FROM core.ingress_frames WHERE material_id=ANY($1)")
        .bind(ids).fetch_all(conn).await?)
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
