//! Checked storage reads for authenticated producer orchestration.
use crate::Result;
use sinex_model::{InputRef, lifecycle::MaterialStatus};
use sqlx::PgConnection;
use std::collections::BTreeMap;
use uuid::Uuid;

pub enum ReplayCustody {
    Held { blob: String, length: u64 },
    Missing,
    Archived,
    Tombstoned,
    UnknownFamily,
}

/// Check custody of every extent for the exact replay materials, independent
/// of the segment layout. Retain the material and its lifecycle disposition.
pub async fn replay_custody(
    conn: &mut PgConnection,
    ids: &[Uuid],
    producer: &str,
    family: &str,
) -> Result<BTreeMap<Uuid, ReplayCustody>> {
    let rows = sqlx::query!(
        r#"SELECT m.id AS "id!", m.blob AS "blob!", m.length AS "length!",
                  m.status AS "status!",
                  EXISTS (SELECT FROM core.ingress_frames f
                          WHERE f.producer=$2 AND f.material_id=m.id
                            AND f.family IS DISTINCT FROM $3) AS "unknown_family!"
           FROM raw.material_state m WHERE m.id=ANY($1)"#,
        ids,
        producer,
        family,
    )
    .fetch_all(&mut *conn)
    .await?;
    let names = rows.iter().map(|row| row.blob.clone()).collect::<Vec<_>>();
    let lengths = crate::blobs::committed_lengths(conn, &names).await?;
    rows.into_iter()
        .zip(lengths)
        .map(|(row, length)| {
            let disposition = match crate::event_row::stored(&row.status, "material status")? {
                MaterialStatus::Tombstoned => ReplayCustody::Tombstoned,
                MaterialStatus::Archived => ReplayCustody::Archived,
                MaterialStatus::Live if row.unknown_family => ReplayCustody::UnknownFamily,
                MaterialStatus::Live => match length {
                    Some(length) if u64::try_from(row.length) == Ok(length) => {
                        ReplayCustody::Held {
                            blob: row.blob,
                            length,
                        }
                    }
                    _ => ReplayCustody::Missing,
                },
            };
            Ok((row.id, disposition))
        })
        .collect()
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

/// A material page uses its original positive receipt for both authority and
/// source metadata. Later receipts cannot supply either field for this read.
pub async fn material_origin(conn: &mut PgConnection, id: Uuid) -> Result<Option<MaterialReceipt>> {
    Ok(sqlx::query_as!(
        MaterialReceipt,
        r#"SELECT material_id AS "material!", producer, family, write_kind_prefixes,
                  source_name, source_version
           FROM core.ingress_frames
           WHERE material_id=$1 AND refusal IS NULL ORDER BY number LIMIT 1"#,
        id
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
