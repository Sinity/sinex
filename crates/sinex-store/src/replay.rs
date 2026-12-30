//! Replay checkpoints and comparisons. A checkpoint names the next record
//! of an unfinished sequence. Its final transaction replaces the checkpoint
//! with a sequence receipt. Comparisons roll back the same replacements.
use crate::Result;
use serde_json::Value;
use sinex_model::{MaterialId, OperationId, RecordLocation};
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

/// Accept the immutable replay scope once before applying any ranges.
/// A producer may retry acceptance after a refused replacement.
pub async fn begin(
    conn: &mut PgConnection,
    operation: OperationId,
    actor: &str,
    scope: &Value,
) -> Result<()> {
    sqlx::query!(
        "INSERT INTO core.operations (id, kind, actor, scope) VALUES ($1, 'replay', $2, $3) ON CONFLICT (id) DO NOTHING",
        operation.0,
        actor,
        scope,
    )
    .execute(&mut *conn)
    .await?;
    let saved = sqlx::query!(
        "SELECT kind,actor,scope FROM core.operations WHERE id=$1",
        operation.0
    )
    .fetch_one(&mut *conn)
    .await?;
    if saved.kind != "replay" || saved.actor != actor || saved.scope != *scope {
        return Err(crate::Error::Invalid(
            "replay_build_changed: operation scope differs".into(),
        ));
    }
    Ok(())
}

/// A changed parser can move the same key between records. Find both ends
/// before choosing writer transactions. Include archived readings because
/// a restore can make them live between turns. Stream only coordinates and keys,
/// never payloads, and keep this scan off the admission connection.
pub async fn visit_keys(
    conn: &mut PgConnection,
    materials: &[Uuid],
    mut visit: impl FnMut(RecordLocation, &str, &str, &str),
) -> Result<()> {
    use futures::TryStreamExt;
    let mut rows = sqlx::query!(
        r#"SELECT e.material_id AS "material!", e.record_offset AS "offset!",
                  e.source, e.event_type, e.equivalence_key AS "key!"
           FROM core.events e
           WHERE e.material_id = ANY($1) AND e.equivalence_key IS NOT NULL"#,
        materials,
    )
    .fetch(conn);
    while let Some(row) = rows.try_next().await? {
        let location = RecordLocation {
            material: MaterialId(row.material),
            record_offset: u64::try_from(row.offset).map_err(|error| {
                crate::Error::Invalid(format!("negative replay record offset: {error}"))
            })?,
        };
        visit(location, &row.source, &row.event_type, &row.key);
    }
    Ok(())
}

pub async fn next_record(
    conn: &mut PgConnection,
    operation: OperationId,
    root: Uuid,
) -> Result<Option<RecordLocation>> {
    let saved = sqlx::query_scalar!(
        r#"SELECT progress -> $2::text AS "next?" FROM core.operations WHERE id=$1"#,
        operation.0,
        root.to_string(),
    )
    .fetch_optional(conn)
    .await?
    .flatten();
    saved.map(serde_json::from_value).transpose().map_err(|e| {
        crate::Error::Invalid(format!(
            "stored replay position for sequence {root}: {:?}",
            e.classify()
        ))
    })
}

/// Check the expected start inside the sole writer, even for the first
/// range: two continuations may have read the same incomplete position.
pub async fn advance(
    conn: &mut PgConnection,
    operation: OperationId,
    actor: &str,
    root: Uuid,
    range: std::ops::Range<Option<RecordLocation>>,
) -> Result<bool> {
    let key = root.to_string();
    let start = range.start.map(|location| serde_json::json!(location));
    let end = range.end.map(|location| serde_json::json!(location));
    let moved = sqlx::query!(
        "UPDATE core.operations SET progress = CASE WHEN $4::jsonb IS NULL
           THEN progress - $2::text ELSE jsonb_set(progress, ARRAY[$2::text], $4) END
         WHERE id=$1 AND kind='replay' AND actor=$6 AND (progress -> $2::text) IS NOT DISTINCT FROM $3::jsonb
           AND NOT EXISTS (SELECT FROM core.replayed_sequences WHERE operation_id=$1 AND first_part=$5)",
        operation.0, key, start, end, root, actor,
    ).execute(&mut *conn).await?.rows_affected();
    if moved == 0 {
        // Only a concurrent continuation of this same operation can be
        // stale. An absent operation or a different actor is a refusal.
        let accepted = sqlx::query_scalar!(
            r#"SELECT EXISTS(SELECT FROM core.operations WHERE id=$1 AND kind='replay' AND actor=$2) AS "accepted!""#,
            operation.0, actor,
        ).fetch_one(&mut *conn).await?;
        if !accepted {
            return Err(crate::Error::Invalid(
                "replay operation or actor differs".into(),
            ));
        }
        return Ok(false);
    }
    if range.end.is_none() {
        return claim_sequence(conn, operation, root).await;
    }
    Ok(true)
}

/// Claim a sequence for this operation, in the transaction that replaces its
/// readings: `false` when an earlier run already replayed it, and that run's
/// readings stand. The claim commits or rolls back with the replacement, so
/// two runs resuming one operation replace each sequence once.
pub async fn claim_sequence(
    conn: &mut PgConnection,
    operation: OperationId,
    root: Uuid,
) -> Result<bool> {
    Ok(sqlx::query!(
        "INSERT INTO core.replayed_sequences (operation_id, first_part) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        operation.0,
        root,
    )
    .execute(&mut *conn)
    .await?
    .rows_affected()
        == 1)
}

/// The last archive change so far, taken inside a sequence's transaction
/// before it archives anything: [`diff`] compares only what comes after.
pub async fn last_archive_change(conn: &mut PgConnection) -> Result<i64> {
    Ok(sqlx::query_scalar!(
        r#"SELECT coalesce(max(change_seq), 0) AS "seq!" FROM audit.archive_changes"#
    )
    .fetch_one(&mut *conn)
    .await?)
}

/// Sequences an earlier run of this operation already replayed.
pub async fn sequences_done(conn: &mut PgConnection, operation: OperationId) -> Result<Vec<Uuid>> {
    Ok(sqlx::query_scalar!(
        "SELECT first_part FROM core.replayed_sequences WHERE operation_id = $1",
        operation.0
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// The scope an operation was started with, for resuming it.
pub async fn scope_of(conn: &mut PgConnection, operation: OperationId) -> Result<Option<Value>> {
    Ok(sqlx::query_scalar!(
        "SELECT scope FROM core.operations WHERE id = $1 AND kind = 'replay'",
        operation.0
    )
    .fetch_optional(&mut *conn)
    .await?)
}

/// One record whose live reading a replay would change.
#[derive(Clone, Debug, PartialEq)]
pub struct Change {
    pub archived_id: Option<Uuid>,
    pub event_type: String,
    pub admitted_id: Option<Uuid>,
    /// Proposed readings disappear on rollback. Only the visibility view
    /// on the caller's grants may supply their payload.
    pub preview: Option<Value>,
}

/// What a replay changes in the live set.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Diff {
    pub unchanged: usize,
    /// Records whose payload differs, records only the new reading has, and
    /// records the new reading no longer produces.
    pub changed: Vec<Change>,
    pub added: Vec<Change>,
    pub removed: Vec<Change>,
}

/// Compare the readings `operation` archived after archive change `after`
/// (this sequence's) with the new readings `admitted` that are live now. Run
/// inside the replay's transaction, before commit or rollback. Earlier
/// sequences of the operation archived their own readings and are not this
/// sequence's removals.
pub async fn diff(
    conn: &mut PgConnection,
    operation: OperationId,
    after: i64,
    admitted: &[Uuid],
    preview_grants: Option<&str>,
) -> Result<Diff> {
    if let Some(grants) = preview_grants {
        // The writer is shared. Rollback ends this caller's grants with
        // the proposed readings, even if comparison fails.
        sqlx::query_scalar!("SELECT set_config('sinex.grants', $1, true)", grants)
            .fetch_one(&mut *conn)
            .await?;
    }
    let rows = sqlx::query!(
        r#"WITH old AS (
             SELECT e.id, e.source, e.event_type,
               coalesce(e.equivalence_key, e.material_id::text || ':' || e.record_offset || ':' || e.output_index) AS record,
               e.payload
             FROM audit.archived a JOIN core.events e ON e.id = a.event_id
             WHERE a.operation_id = $1 AND a.reason = 'replay' AND a.change_seq > $3),
           new AS (
             SELECT e.id, e.source, e.event_type,
               coalesce(e.equivalence_key, e.material_id::text || ':' || e.record_offset || ':' || e.output_index) AS record,
               e.payload
             FROM core.events e
             WHERE e.id = ANY($2)
               AND (EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = e.id)
                 OR EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = e.id)))
           SELECT o.id AS "archived_id?", coalesce(o.event_type, n.event_type) AS "event_type!",
                  n.id AS "admitted_id?", (o.payload IS NOT DISTINCT FROM n.payload) AS "unchanged!",
                  CASE WHEN $4 AND o.payload IS DISTINCT FROM n.payload THEN
                    (SELECT v.payload FROM core.visible_events v WHERE v.id=n.id)
                  END AS "preview?"
           FROM old o FULL JOIN new n
             ON o.source = n.source AND o.event_type = n.event_type AND o.record = n.record
           ORDER BY 2, coalesce(o.record, n.record)"#,
        operation.0,
        admitted,
        after,
        preview_grants.is_some(),
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut diff = Diff::default();
    for row in rows {
        if row.unchanged {
            diff.unchanged += 1;
            continue;
        }
        let change = Change {
            archived_id: row.archived_id,
            admitted_id: row.admitted_id,
            event_type: row.event_type,
            preview: row.preview,
        };
        match (change.archived_id, change.admitted_id) {
            (Some(_), Some(_)) => diff.changed.push(change),
            (None, Some(_)) => diff.added.push(change),
            (Some(_), None) => diff.removed.push(change),
            (None, None) => unreachable!("a joined record has at least one side"),
        }
    }
    Ok(diff)
}

/// A stored material, as replay re-reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub id: Uuid,
    pub input: Option<Uuid>,
    pub previous: Option<Uuid>,
    pub part_index: i32,
    pub blob: String,
    pub length: i64,
    /// `None` for a material stored with no parser, which replay cannot read.
    pub parser: Option<String>,
    pub parser_version: Option<i32>,
    /// Only the role, predecessor cut and facts needed to detect a trailing
    /// SQLite full pass. The last range alone establishes the end of records.
    pub overview: sinex_model::Manifest,
    pub manifest_hash: Vec<u8>,
    pub binding: Option<String>,
    pub host: Option<String>,
    /// The outside producer that sent the material through the ingress, and
    /// the source its frame named, if one did.
    pub sent: Option<Sent>,
    /// `live`, `archived` or `tombstoned`. A tombstoned part's bytes may be
    /// gone, so its sequence restarts after it.
    pub status: String,
}

/// Who sent a material through the ingress, and as which source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sent {
    /// Absent on receipts predating recorded write grants.
    pub kind_prefixes: Option<Vec<String>>,
    pub producer: String,
    pub source: String,
}

impl Stored {
    pub fn prefixes(&self) -> Option<&[String]> {
        self.sent.as_ref()?.kind_prefixes.as_deref()
    }

    /// The parser the material was read with and its version.
    pub fn parsed_with(&self) -> std::result::Result<(&str, i32), String> {
        match (&self.parser, self.parser_version) {
            (Some(parser), Some(version)) => Ok((parser, version)),
            _ => Err(format!(
                "material {} is stored without a parser; no parser has been assigned to read it",
                self.id
            )),
        }
    }
}

/// Materials in scope: the named ones, a binding's live ones, or (when
/// neither is given) the live ones with readings of the given types in the
/// given window. A named material that is not live is the caller's refusal.
pub async fn select(
    conn: &mut PgConnection,
    materials: &[Uuid],
    binding: Option<&str>,
    event_types: Option<&[String]>,
    from: Option<time::OffsetDateTime>,
    until: Option<time::OffsetDateTime>,
) -> Result<Vec<Uuid>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT m.id AS "id!" FROM raw.material_state m LEFT JOIN raw.inputs i ON i.id = m.input_id
           WHERE m.id = ANY($1)
              OR ($2::text IS NOT NULL AND i.binding = $2 AND m.status = 'live')
              OR (cardinality($1) = 0 AND m.status = 'live' AND $2::text IS NULL AND EXISTS (
                    SELECT 1 FROM core.events e WHERE e.material_id = m.id
                      AND ($3::text[] IS NULL OR e.event_type = ANY($3))
                      AND ($4::timestamptz IS NULL OR e.ts_orig >= $4)
                      AND ($5::timestamptz IS NULL OR e.ts_orig < $5)))
           ORDER BY m.id"#,
        materials,
        binding,
        event_types,
        from,
        until,
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// Every material of the given inputs, plus the given input-less materials,
/// so the caller can walk each sequence from its first part.
pub async fn materials_of(
    conn: &mut PgConnection,
    inputs: &[Uuid],
    loose: &[Uuid],
) -> Result<Vec<Stored>> {
    sqlx::query!(
        r#"SELECT m.id AS "id!", m.input_id, m.previous_part_id, m.part_index AS "part_index!", m.blob AS "blob!",
                  m.length AS "length!", m.parser, m.parser_version,
                  sha256(convert_to(m.manifest::text, 'UTF8')) AS "manifest_hash!",
                  jsonb_strip_nulls(jsonb_build_object(
                    'role', m.manifest->'role',
                    'previous_through', m.manifest->'previous_through',
                    'database_generation', m.manifest->'database_generation',
                    'records', CASE WHEN m.manifest ? 'database_generation' AND m.manifest ? 'records'
                       THEN CASE WHEN m.manifest->'records' = '[]'::jsonb THEN '[]'::jsonb
                            ELSE jsonb_build_array(m.manifest->'records'-> -1) END END
                  )) AS "overview!",
                  i.binding AS "binding?", i.host AS "host?", m.status AS "status!",
                  f.producer AS "producer?", f.source_name AS "producer_source?", f.write_kind_prefixes AS "prefixes?"
           FROM raw.material_state m LEFT JOIN raw.inputs i ON i.id = m.input_id
           LEFT JOIN LATERAL (
             SELECT producer, source_name, write_kind_prefixes FROM core.ingress_frames
             WHERE material_id = m.id AND refusal IS NULL ORDER BY number LIMIT 1
           ) f ON true
           WHERE m.input_id = ANY($1) OR m.id = ANY($2)
           ORDER BY m.input_id, m.part_index, m.id"#,
        inputs,
        loose,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|r| {
        Ok(Stored {
        id: r.id,
        input: r.input_id,
        previous: r.previous_part_id,
        part_index: r.part_index,
        blob: r.blob,
        length: r.length,
        parser: r.parser,
        parser_version: r.parser_version,
        manifest_hash: r.manifest_hash,
        overview: serde_json::from_value(r.overview)
            .map_err(|e| crate::Error::Invalid(format!("material {}: manifest: {:?}", r.id, e.classify())))?,
        binding: r.binding,
        host: r.host,
        sent: r.producer.map(|producer| Sent {
            kind_prefixes: r.prefixes,
            producer,
            source: r.producer_source.unwrap_or_default(),
        }),
        status: r.status,
        })
    })
    .collect()
}

/// Load record ranges and capture times only when the parser needs this
/// part. Never mix the planning metadata with a changed manifest.
pub async fn manifest(
    conn: &mut PgConnection,
    id: Uuid,
    expected: &[u8],
) -> Result<sinex_model::Manifest> {
    let row = sqlx::query!(
        r#"SELECT manifest AS "manifest!: sqlx::types::Json<sinex_model::Manifest>"
           FROM raw.material_state WHERE id=$1 AND status <> 'tombstoned'
             AND sha256(convert_to(manifest::text, 'UTF8'))=$2"#,
        id,
        expected,
    )
    .fetch_optional(conn)
    .await?
    .ok_or_else(|| {
        crate::Error::Invalid(format!("replay material {id} changed or is unavailable"))
    })?;
    Ok(row.manifest.0)
}

/// The inputs of the given materials.
pub async fn inputs_of(conn: &mut PgConnection, materials: &[Uuid]) -> Result<Vec<Uuid>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT DISTINCT input_id AS "input!" FROM raw.materials WHERE id = ANY($1) AND input_id IS NOT NULL"#,
        materials
    )
    .fetch_all(&mut *conn)
    .await?)
}

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProducerLineageError {
    #[error("material {0} is not registered by this producer")]
    Unregistered(Uuid),
    #[error("part sequence includes a predecessor without this producer's registration")]
    UnownedPredecessor,
    #[error("material part sequence contains a cycle")]
    Cycle,
}

pub struct ProducerPartGroup {
    pub root: Uuid,
    pub parts: Vec<Uuid>,
    pub issue: Option<ProducerLineageError>,
}

/// Select complete groups from the producer's retained registration links.
/// No byte or live-reading qualification belongs to this population scan.
pub async fn producer_part_groups(
    conn: &mut PgConnection,
    producer: &str,
    selected: &[Uuid],
    after: Option<Uuid>,
    limit: usize,
) -> Result<Vec<ProducerPartGroup>> {
    let rows = sqlx::query!(
        "SELECT m.id, m.previous_part_id, m.part_index FROM raw.materials m
         WHERE EXISTS (SELECT FROM core.ingress_frames f
             WHERE f.material_id=m.id AND f.producer=$1 AND f.refusal IS NULL)
         ORDER BY m.id",
        producer
    )
    .fetch_all(conn)
    .await?;
    let links: HashMap<_, _> = rows
        .iter()
        .map(|row| (row.id, row.previous_part_id))
        .collect();
    let mut roots = HashMap::with_capacity(links.len());
    for row in &rows {
        part_root(row.id, &links, &mut roots);
    }
    let candidates = if selected.is_empty() {
        roots
            .values()
            .map(|part| (part.root, part.issue))
            .collect::<BTreeMap<_, _>>()
    } else {
        selected
            .iter()
            .map(|id| match roots.get(id) {
                Some(part) => (part.root, part.issue),
                None => (*id, Some(ProducerLineageError::Unregistered(*id))),
            })
            .collect()
    };
    let mut groups = candidates
        .into_iter()
        .filter(|(root, _)| after.is_none_or(|after| *root > after))
        .take(limit)
        .map(|(root, issue)| (root, (issue, Vec::new())))
        .collect::<BTreeMap<_, _>>();
    for row in rows {
        let part = roots[&row.id];
        if let Some((None, parts)) = groups.get_mut(&part.root) {
            parts.push((part.depth, row.part_index, row.id));
        }
    }
    Ok(groups
        .into_iter()
        .map(|(root, (issue, mut parts))| {
            // A producer can choose its own UUIDs. Every predecessor must be
            // offered before its successors, regardless of registration order.
            parts.sort_unstable();
            ProducerPartGroup {
                root,
                issue,
                parts: parts.into_iter().map(|(_, _, id)| id).collect(),
            }
        })
        .collect())
}

#[derive(Clone, Copy)]
struct PartRoot {
    root: Uuid,
    depth: usize,
    issue: Option<ProducerLineageError>,
}

fn part_root(id: Uuid, links: &HashMap<Uuid, Option<Uuid>>, roots: &mut HashMap<Uuid, PartRoot>) {
    let mut path = Vec::new();
    let mut positions = HashMap::new();
    let mut current = id;
    let (root, mut depth, issue) = loop {
        if let Some(root) = roots.get(&current) {
            break (root.root, root.depth + 1, root.issue);
        }
        if let Some(start) = positions.insert(current, path.len()) {
            let first = *path[start..].iter().min().expect("nonempty cycle");
            break (first, 0, Some(ProducerLineageError::Cycle));
        }
        path.push(current);
        match links[&current] {
            None => break (current, 0, None),
            Some(previous) if !links.contains_key(&previous) => {
                break (current, 0, Some(ProducerLineageError::UnownedPredecessor));
            }
            Some(previous) => current = previous,
        }
    };
    for id in path.into_iter().rev() {
        roots.insert(id, PartRoot { root, depth, issue });
        depth += 1;
    }
}

/// The live readings in the producer's replay scope, sorted by ID.
pub async fn producer_live_hash(
    conn: &mut PgConnection,
    producer: &str,
    scope: &sinex_model::ReplayScope,
) -> Result<(u64, String)> {
    let ids: Vec<_> = scope.materials.iter().map(|m| m.0).collect();
    let rows = sqlx::query!(
        "SELECT e.id,e.record_hash FROM core.events e WHERE e.producer_family=$1 AND e.material_id=ANY($2)
      AND ($3::text[] IS NULL OR e.event_type=ANY($3))
      AND ($4::timestamptz IS NULL OR e.ts_orig >= $4)
      AND ($5::timestamptz IS NULL OR e.ts_orig < $5)
      AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id) ORDER BY e.id",
        producer,
        &ids,
        scope.event_types.as_deref(),
        scope.from.map(|t| t.0),
        scope.until.map(|t| t.0)
    )
    .fetch_all(conn)
    .await?;
    let mut hash = blake3::Hasher::new();
    for row in &rows {
        hash.update(row.id.as_bytes());
        hash.update(&row.record_hash);
    }
    Ok((rows.len() as u64, hash.finalize().to_hex().to_string()))
}

/// Verify the committed replacement has no readings outside its fixed scope.
pub async fn producer_outputs_in_scope(
    conn: &mut PgConnection,
    producer: &str,
    ids: &[Uuid],
    scope: &sinex_model::ReplayScope,
) -> Result<bool> {
    let materials: Vec<_> = scope.materials.iter().map(|m| m.0).collect();
    let outside = sqlx::query_scalar!(
        r#"SELECT EXISTS(SELECT 1 FROM core.events e WHERE e.id=ANY($1)
      AND (e.producer_family IS DISTINCT FROM $2 OR e.material_id IS NULL OR NOT e.material_id=ANY($3)
        OR ($4::text[] IS NOT NULL AND NOT e.event_type=ANY($4))
        OR ($5::timestamptz IS NOT NULL AND (e.ts_orig IS NULL OR e.ts_orig<$5))
        OR ($6::timestamptz IS NOT NULL AND (e.ts_orig IS NULL OR e.ts_orig>=$6)))) AS "outside!""#,
        ids,
        producer,
        &materials,
        scope.event_types.as_deref(),
        scope.from.map(|t| t.0),
        scope.until.map(|t| t.0)
    )
    .fetch_one(conn)
    .await?;
    Ok(!outside)
}

/// Refusals are stored even when no sequence can be parsed.
pub async fn record_refusals(
    conn: &mut PgConnection,
    operation: OperationId,
    refusals: &[Value],
) -> Result<()> {
    for refusal in refusals {
        let material: Uuid =
            serde_json::from_value(refusal["material"].clone()).map_err(|error| {
                crate::Error::Invalid(format!(
                    "replay refusal has no material ({:?})",
                    error.classify()
                ))
            })?;
        sqlx::query!("INSERT INTO core.replay_refusals (operation_id,material_id,refusal) VALUES ($1,$2,$3) ON CONFLICT (operation_id,material_id) DO UPDATE SET refusal=EXCLUDED.refusal",operation.0,material,refusal).execute(&mut *conn).await?;
    }
    Ok(())
}
