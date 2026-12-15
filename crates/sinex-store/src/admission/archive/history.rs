//! Archive history, the live count of each source, the live
//! intervals and the ranges live outputs cover are written together.
use crate::Result;
use crate::admission::derived::DirtyInputs;
use crate::admission::{DirtyKeys, KeyInput};
use crate::live_intervals;
use sinex_model::{ArchiveReason, DbCheck};
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

/// A non-event change receives a writer position, not an Event.
pub(crate) async fn position(conn: &mut PgConnection) -> Result<i64> {
    crate::commit_log::allocate_position(conn).await
}

pub(crate) async fn archive_at(
    conn: &mut PgConnection,
    ids: &[Uuid],
    position: i64,
    reason: ArchiveReason,
    replacements: Option<&[Uuid]>,
    operation: Option<Uuid>,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    if replacements.is_some_and(|replacements| replacements.len() != ids.len()) {
        return Err(crate::Error::Invalid(
            "replacement IDs do not cover archived events".into(),
        ));
    }
    let first = ids.iter().min();
    let last = ids.iter().max();
    let changes = sqlx::query!(r#"WITH selected AS (
        SELECT DISTINCT ON (event_id) event_id, replaced_by, ordinal
        FROM unnest($1::uuid[],$2::uuid[]) WITH ORDINALITY AS r(event_id,replaced_by,ordinal)
        ORDER BY event_id, ordinal),
      added AS (
        INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason,replaced_by,operation_id)
        SELECT r.event_id,$3,true,$4,r.replaced_by,$5 FROM selected r
        WHERE NOT coalesce((SELECT c.archived FROM audit.archive_changes c
                            WHERE c.event_id=r.event_id ORDER BY c.commit_seq DESC LIMIT 1),false)
        ORDER BY r.ordinal
        RETURNING event_id,replaced_by),
      resolved AS (
        SELECT added.event_id, live.* FROM added
        -- A replaced reading's live row already names its replacement, a
        -- reading of the same record and so of the same source.
        LEFT JOIN LATERAL (
          SELECT source, event_type, equivalence_key, reading_order FROM core.live_equivalence
          WHERE event_id = coalesce(added.replaced_by, added.event_id) OFFSET 0
        ) live ON true),
      sources AS (
        SELECT event_id, source, event_type, reading_order,
               CASE WHEN $2::uuid[] IS NULL THEN core.decode_equivalence_key(equivalence_key) END AS key,
               NULL::uuid AS material_id, NULL::bigint AS record_offset, NULL::bigint AS output_index
        FROM resolved WHERE source IS NOT NULL
        UNION ALL
        SELECT e.id, e.source, l.event_type, l.reading_order, NULL,
               l.material_id, l.record_offset, l.output_index
        FROM core.events e JOIN resolved r ON r.event_id = e.id
        LEFT JOIN LATERAL (
          SELECT event_type, reading_order, material_id, record_offset, output_index
          FROM core.live_locations WHERE $2::uuid[] IS NULL AND event_id = r.event_id OFFSET 0
        ) l ON true
        WHERE r.source IS NULL AND e.id = ANY($1) AND e.id >= $6 AND e.id <= $7),
      counted AS (
        UPDATE core.source_counts c SET events = c.events - left_live.n
        FROM (SELECT source, count(*) AS n FROM sources GROUP BY source) left_live
        WHERE c.source = left_live.source)
      SELECT event_id AS "event_id!", source AS "source!", event_type AS "event_type?",
             reading_order AS "reading_order?", key, material_id, record_offset, output_index
      FROM sources"#,
      ids,replacements,position,reason.as_db(),operation,first,last)
      .fetch_all(&mut *conn).await?;
    // A replacement already holds at least the old order. Otherwise this
    // head (including any confirmation) is about to disappear.
    let mut applied = Vec::with_capacity(changes.len());
    let mut floors = BTreeMap::new();
    for row in changes {
        applied.push(row.event_id);
        if replacements.is_none() {
            let location = row
                .material_id
                .zip(row.record_offset)
                .zip(row.output_index)
                .map(|((m, o), i)| (m, o, i));
            let hash = sinex_schema::producer_order_hash(row.key.as_deref(), location);
            let (Some(kind), Some(hash), Some(order)) = (row.event_type, hash, row.reading_order)
            else {
                return Err(crate::Error::Invalid(
                    "archived reading has no live order".into(),
                ));
            };
            floors.insert((row.source, kind, hash), order);
        }
    }
    crate::admission::orders::retain(conn, floors).await?;
    crate::live_intervals::archived(conn, ids).await?;
    crate::output_ranges::archived(conn, ids).await?;
    crate::status_readings::visibility_changed(conn, &applied, false).await?;
    // The input is no longer eligible for derivation. Its original reading
    // remains archived; the current-work diagnosis has no remaining owner.
    let inputs: Vec<String> = ids.iter().map(Uuid::to_string).collect();
    sqlx::query!(
        "DELETE FROM derivation.refusals WHERE input ? 'input' AND input->>'input'=ANY($1)",
        &inputs
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Bound the materialized event columns and returned payloads to about
/// one compressed batch. A whole chain can span many such reads.
const RESTORE_GROUP: usize = 1024;

/// Assign change ordinals before grouping by ID. Only history's RETURNING
/// rows became live: a request can repeat an ID or include a live or
/// tombstoned reading. The plan supplies their immutable types.
pub(crate) async fn restore_at(
    conn: &mut PgConnection,
    selected: &[(Uuid, &str)],
    position: i64,
    operation: Uuid,
    keys: &dyn DirtyKeys,
) -> Result<BTreeMap<String, u64>> {
    let events: Vec<_> = selected.iter().map(|(id, _)| *id).collect();
    let mut restored = sqlx::query_scalar!(
        "INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason,operation_id)
         SELECT event_id,$2,false,'restore',$3 FROM audit.archived WHERE event_id = ANY($1)
         RETURNING event_id",
        &events,
        position,
        operation
    )
    .fetch_all(&mut *conn)
    .await?;
    if restored.is_empty() {
        return Ok(BTreeMap::new());
    }
    restored.sort_unstable();
    let mut counts = BTreeMap::new();
    let types: HashMap<_, _> = selected.iter().copied().collect();
    let intervals = live_intervals::declared();
    let mut dirty = DirtyInputs::default();
    for group in restored.chunks(RESTORE_GROUP) {
        let mut kinds = Vec::new();
        for id in group {
            let kind = types[id];
            *counts.entry(kind).or_insert(0) += 1;
            kinds.push(kind);
        }
        kinds.sort_unstable();
        kinds.dedup();
        let kinds: Vec<_> = kinds.into_iter().map(str::to_owned).collect();
        let consumed: Vec<_> = kinds
            .iter()
            .filter(|kind| keys.reads_type(kind))
            .cloned()
            .collect();
        let rows = live_intervals::insert!(
            intervals,
            r#"WITH readings AS MATERIALIZED (
                 SELECT id, source, event_type, equivalence_key, material_id, record_offset,
                        output_index, reading_order, record_hash, ts_orig,
                        CASE WHEN event_type = ANY($10) OR (ts_orig IS NOT NULL AND event_type = ANY($1))
                             THEN payload END AS payload
                 FROM core.events
                 WHERE id = ANY($6) AND id >= $7 AND id <= $8 AND event_type = ANY($9)
               ), counted AS (
                 UPDATE core.source_counts c SET events = c.events + back.n
                 FROM (SELECT source, count(*) AS n FROM readings GROUP BY source) back
                 WHERE c.source = back.source
               ), keyed AS (
                 INSERT INTO core.live_equivalence
                   (source,event_type,equivalence_key,event_id,reading_order,record_hash)
                 SELECT source,event_type,core.encode_equivalence_key(equivalence_key),id,reading_order,record_hash
                 FROM readings WHERE equivalence_key IS NOT NULL
               ), located AS (
                 INSERT INTO core.live_locations
                   (material_id,record_offset,event_type,output_index,event_id,reading_order,record_hash)
                 SELECT material_id,record_offset,event_type,output_index,id,reading_order,record_hash
                 FROM readings WHERE equivalence_key IS NULL
               ), intervals AS ("#,
            r#")
               SELECT id AS "id!", event_type AS "event_type!", ts_orig, payload AS "payload!"
               FROM readings WHERE event_type = ANY($10)"#,
            group,
            group[0],
            group[group.len() - 1],
            &kinds,
            &consumed,
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in rows {
            dirty.add(
                &KeyInput {
                    id: row.id,
                    event_type: &row.event_type,
                    ts_orig: row.ts_orig,
                    payload: &row.payload,
                },
                keys,
            );
        }
    }
    live_intervals::followed(conn, &restored).await?;
    crate::status_readings::visibility_changed(conn, &restored, true).await?;
    dirty.mark(conn, position, keys).await?;
    Ok(counts
        .into_iter()
        .map(|(kind, n)| (kind.to_owned(), n))
        .collect())
}
