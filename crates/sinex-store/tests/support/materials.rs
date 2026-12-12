//! Synthetic catalog inputs for tests of readings. Each acquisition keeps
//! its own identity, sharing the same block of bytes. A fixture that already
//! staged its material keeps that registration and its real byte bounds.
use sinex_model::Event;
use sqlx::PgConnection;
use uuid::Uuid;

pub(crate) async fn register<'a>(
    conn: &mut PgConnection,
    events: impl IntoIterator<Item = &'a Event>,
) -> Result<(), sqlx::Error> {
    let ids: Vec<_> = events
        .into_iter()
        .filter_map(|event| event.location().map(|(location, _)| location.material.0))
        .collect();
    materials(conn, &ids).await
}

pub(crate) async fn materials(conn: &mut PgConnection, ids: &[Uuid]) -> Result<(), sqlx::Error> {
    if ids.is_empty() {
        return Ok(());
    }
    const BYTES: &[u8] = &[b'x'; 65536];
    let hash = format!("blake3:{}", blake3::hash(BYTES).to_hex());
    sqlx::query!(
        r#"WITH bytes AS (
               INSERT INTO core.blobs (hash, size, status) VALUES ($1, $2, 'present')
               ON CONFLICT DO NOTHING
           ) INSERT INTO raw.materials (id, blob, length, manifest, parser, parser_version)
             SELECT id, $1, $2, '{}', 'synthetic', 1 FROM unnest($3::uuid[]) ids(id)
             ON CONFLICT DO NOTHING"#,
        hash,
        BYTES.len() as i64,
        ids,
    )
    .execute(conn)
    .await?;
    Ok(())
}
