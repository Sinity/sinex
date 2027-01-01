//! Bindings as stored: each binding's source, input and the settings it is
//! read with, so a replay reads its materials exactly as the
//! capture did. The store keeps them as data; the source framework gives them
//! meaning.
use crate::Result;
use serde_json::Value;
use sinex_model::KindRef;
use sqlx::PgConnection;

/// One stored binding.
#[derive(Clone, Debug, PartialEq)]
pub struct Stored {
    pub binding: String,
    pub source: String,
    pub input: String,
    /// The input that identifies a discovered binding, with `part`. None for
    /// a binding Sinex names itself (a request, a coverage observation), and
    /// for one stored before keys were, until it is recorded again.
    pub key_input: Option<String>,
    pub part: Option<String>,
    pub settings: Value,
}

/// Identify the format stored at this binding's committed record offset.
/// A same-named source may have both a local spool and an imported file format.
pub async fn material_parser(
    conn: &mut PgConnection,
    binding: &str,
    material: sinex_model::MaterialId,
) -> Result<Option<String>> {
    Ok(sqlx::query_scalar!(
        "SELECT m.parser FROM raw.materials m JOIN raw.inputs i ON i.id=m.input_id
         WHERE m.id=$1 AND i.binding=$2",
        material.0,
        binding,
    )
    .fetch_optional(conn)
    .await?
    .flatten())
}

/// Identity of a producer's last material for one native endpoint. Check
/// the exact frame, then exclude a competing or later part through the
/// input/part index, including parts that were subsequently withdrawn.
pub async fn producer_head(
    conn: &mut PgConnection,
    material: sinex_model::MaterialId,
    frame: &str,
    input: &sinex_model::InputRef,
    parser: (&str, u32),
    binding: &str,
    part: u32,
) -> Result<Option<(String, String, u64)>> {
    let (parser, version) = parser;
    let (Ok(part), Ok(version)) = (i32::try_from(part), i32::try_from(version)) else {
        return Ok(None);
    };
    let row = sqlx::query!(
        r#"SELECT f.producer,i.binding,m.manifest->'spool_segment' AS segment
           FROM raw.materials m JOIN raw.inputs i ON i.id=m.input_id
           JOIN core.ingress_frames f ON f.material_id=m.id
           WHERE m.id=$1 AND f.frame=$2 AND i.kind=$3 AND i.locator=$4 AND i.host=$5
             AND m.parser=$6 AND m.parser_version=$7 AND m.part_index=$8
             AND NOT EXISTS (SELECT FROM raw.materials other WHERE other.input_id=m.input_id
                 AND other.part_index>=m.part_index AND other.id<>m.id)
             AND NOT EXISTS (SELECT FROM raw.inputs target JOIN raw.materials later ON later.input_id=target.id
                 WHERE target.binding=$9 AND target.locator=i.locator AND target.host=i.host
                 AND later.part_index>=m.part_index)"#,
        material.0,
        frame,
        input.kind,
        input.locator,
        input.host,
        parser,
        version,
        part,
        binding
    )
    .fetch_optional(conn)
    .await?;
    Ok(row.and_then(|row| Some((row.producer, row.binding, row.segment?.as_u64()?))))
}

/// Stored live observations of one kind version, for the reader's own state.
/// Client output grants do not mask the state needed to resume a binding.
pub async fn observations(conn: &mut PgConnection, kind: &KindRef) -> Result<Vec<Value>> {
    let version = kind.database_version().map_err(crate::Error::Invalid)?;
    Ok(sqlx::query_scalar!(
        "SELECT e.payload FROM core.events e
         WHERE e.event_type=$1 AND e.kind_version=$2
           AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
         ORDER BY e.commit_seq,e.id",
        kind.name,
        version,
    )
    .fetch_all(conn)
    .await?)
}

/// Record `b` (or update it when its settings changed).
pub async fn save(conn: &mut PgConnection, b: &Stored) -> Result<()> {
    sqlx::query!(
        "INSERT INTO raw.bindings (binding, source, input, key_input, part, settings)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (binding) DO UPDATE
           SET source = EXCLUDED.source, input = EXCLUDED.input,
               key_input = EXCLUDED.key_input, part = EXCLUDED.part,
               settings = EXCLUDED.settings, updated_at = now()
         WHERE (raw.bindings.source, raw.bindings.input, raw.bindings.key_input,
                raw.bindings.part, raw.bindings.settings)
               IS DISTINCT FROM (EXCLUDED.source, EXCLUDED.input, EXCLUDED.key_input,
                                 EXCLUDED.part, EXCLUDED.settings)",
        b.binding,
        b.source,
        b.input,
        b.key_input,
        b.part,
        b.settings
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The binding named `binding`, if one was recorded.
pub async fn load(conn: &mut PgConnection, binding: &str) -> Result<Option<Stored>> {
    Ok(sqlx::query_as!(
        Stored,
        "SELECT binding, source, input, key_input, part, settings FROM raw.bindings WHERE binding = $1",
        binding
    )
    .fetch_optional(&mut *conn)
    .await?)
}

/// The requested bindings at one database snapshot. Missing names have no
/// recorded settings, as for some producer materials.
pub async fn named(conn: &mut PgConnection, names: &[String]) -> Result<Vec<Stored>> {
    Ok(sqlx::query_as!(
        Stored,
        "SELECT binding, source, input, key_input, part, settings FROM raw.bindings WHERE binding = ANY($1)",
        names,
    )
    .fetch_all(conn)
    .await?)
}

/// Saved names and settings. This reads only the small binding table, not materials.
pub async fn all(conn: &mut PgConnection) -> Result<Vec<Stored>> {
    Ok(sqlx::query_as!(
        Stored,
        "SELECT binding, source, input, key_input, part, settings FROM raw.bindings"
    )
    .fetch_all(conn)
    .await?)
}

/// Every stored binding of a source.
pub async fn for_source(conn: &mut PgConnection, source: &str) -> Result<Vec<Stored>> {
    Ok(sqlx::query_as!(
        Stored,
        "SELECT binding, source, input, key_input, part, settings FROM raw.bindings WHERE source = $1",
        source
    )
    .fetch_all(&mut *conn)
    .await?)
}
