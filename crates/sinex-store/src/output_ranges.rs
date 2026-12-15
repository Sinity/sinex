//! A key selects exact output readings. A membership also stores the time
//! a visible output covers, from the derivation's declared payload fields.
//! Two indexes find overlapping and open outputs without reading payloads.
use crate::Result;
use crate::admission::DirtyKeys;
use serde_json::Value;
use sinex_model::derivation::{AffectedRange, OutputRange};
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashSet};
use time::OffsetDateTime;
use uuid::Uuid;

/// Add key memberships and any coverage in one write. An incoming reading
/// supplies its declared range. An already live reading joining another key
/// can reuse the coverage recorded with another membership. Keys that join
/// outputs without a readable start still retain their membership.
pub(crate) async fn join_outputs(
    conn: &mut PgConnection,
    derivation: &str,
    declared: &dyn DirtyKeys,
    keys: &[Value],
    outputs: &[Uuid],
) -> Result<()> {
    if outputs.is_empty() {
        return Ok(());
    }
    let declared = declared.output_ranges(derivation);
    let text = |field: fn(&OutputRange) -> &'static str| -> Vec<String> {
        declared
            .iter()
            .map(|range| field(range).to_owned())
            .collect()
    };
    let optional = |field: fn(&OutputRange) -> Option<&'static str>| -> Vec<Option<String>> {
        declared
            .iter()
            .map(|range| field(range).map(str::to_owned))
            .collect()
    };
    sqlx::query!(
        r#"INSERT INTO derivation.outputs AS membership
              (derivation, key, event_id, selected, coverage_type, coverage_start, coverage_end)
           SELECT DISTINCT $1, f.key, f.event_id, true,
                  coalesce(incoming.event_type, previous.coverage_type),
                  coalesce(incoming.started_at, previous.coverage_start),
                  CASE WHEN incoming.started_at IS NOT NULL THEN incoming.ended_at
                       ELSE previous.coverage_end END
           FROM unnest($2::jsonb[], $3::uuid[]) AS f(key, event_id)
           LEFT JOIN LATERAL (
             SELECT s.event_type, times.started_at, times.ended_at
             FROM admission_stage s
             JOIN unnest($4::text[], $5::text[], $6::text[], $7::text[], $8::text[])
               AS d(output_type, start_field, end_field, open_field, fence_field)
               ON d.output_type = s.event_type
             CROSS JOIN LATERAL (
               SELECT core.payload_time(s.payload->>d.start_field) AS started_at,
                      CASE WHEN s.payload->d.open_field = 'true'::jsonb THEN NULL
                           ELSE coalesce(core.payload_time(s.payload->>d.end_field),
                                         core.payload_time(s.payload->>d.fence_field)) END AS ended_at
             ) times
             WHERE s.id = f.event_id AND times.started_at IS NOT NULL
           ) incoming ON true
           LEFT JOIN LATERAL (
             SELECT o.coverage_type, o.coverage_start, o.coverage_end FROM derivation.outputs o
             WHERE o.event_id = f.event_id AND o.derivation = $1
               AND o.selected IS NOT FALSE AND o.coverage_start IS NOT NULL
             ORDER BY o.key LIMIT 1
           ) previous ON incoming.started_at IS NULL AND cardinality($4::text[]) > 0
           ON CONFLICT (derivation, key, event_id) DO UPDATE
             SET selected = true,
                 coverage_type = EXCLUDED.coverage_type,
                 coverage_start = EXCLUDED.coverage_start,
                 coverage_end = EXCLUDED.coverage_end
             WHERE membership.selected IS DISTINCT FROM true"#,
        derivation,
        keys,
        outputs,
        &text(|range| range.output_type),
        &text(|range| range.start_field),
        &text(|range| range.end_field),
        &optional(|range| range.open_field) as &[Option<String>],
        &optional(|range| range.fence_field) as &[Option<String>],
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Withdraw the previous selections the new membership set does not keep.
/// Returns live readings that would have no owner after the offered joins.
/// An existing bounded replacement may narrow the withdrawal to one group.
pub(crate) async fn leave_outputs(
    conn: &mut PgConnection,
    derivation: &str,
    replacing: &[Value],
    offered: (&[Value], &[Uuid]),
    only: Option<&[Uuid]>,
) -> Result<Vec<Uuid>> {
    if replacing.is_empty() {
        return Ok(Vec::new());
    }
    let (out_keys, out_ids) = offered;
    Ok(sqlx::query_scalar!(
        r#"WITH withdrawn AS (
             UPDATE derivation.outputs o
             SET selected = false, coverage_type = NULL, coverage_start = NULL, coverage_end = NULL
             WHERE o.derivation = $1 AND o.key = ANY($2) AND o.selected IS NOT FALSE
               AND ($5::uuid[] IS NULL OR o.event_id = ANY($5))
               AND NOT EXISTS (
                 SELECT 1 FROM unnest($3::jsonb[], $4::uuid[]) pair(key, event_id)
                 WHERE pair.key = o.key AND pair.event_id = o.event_id)
               AND (o.selected OR EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = o.event_id)
                 OR EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = o.event_id))
             RETURNING o.event_id
           )
           SELECT DISTINCT w.event_id AS "event_id!" FROM withdrawn w
           WHERE NOT (w.event_id = ANY($4))
             AND (EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = w.event_id)
               OR EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = w.event_id))
             AND NOT EXISTS (
               SELECT 1 FROM derivation.outputs other WHERE other.event_id = w.event_id
                 AND other.selected IS NOT FALSE
                 AND NOT (other.derivation = $1 AND other.key = ANY($2)))
           ORDER BY 1"#,
        derivation,
        replacing,
        out_keys,
        out_ids,
        only,
    )
    .fetch_all(conn)
    .await?)
}

/// Forget the ranges of outputs that just left the live set.
pub(crate) async fn archived(conn: &mut PgConnection, events: &[Uuid]) -> Result<()> {
    sqlx::query!(
        "UPDATE derivation.outputs SET coverage_type = NULL, coverage_start = NULL, coverage_end = NULL
         WHERE event_id = ANY($1) AND coverage_start IS NOT NULL",
        events
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// While the runner computed, admission checked changes against the old
/// membership. Only this batch can have acquired new coverage, and only
/// changes between its input snapshot and the writer lock need checking.
/// Direct and neighbour marks already survive by sequence.
pub(crate) async fn mark_concurrent_changes(
    conn: &mut PgConnection,
    keys: &dyn DirtyKeys,
    derivation: &str,
    output_keys: &[Value],
    position: i64,
    head: i64,
) -> Result<usize> {
    use futures::TryStreamExt;
    let types: Vec<String> = keys
        .input_types(derivation)
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    if types.is_empty() {
        return Ok(0);
    }
    let computed: HashSet<_> = output_keys.iter().collect();
    // A busy writer should not have to buffer a long import to finish one
    // segment. Keep just the offered output keys dirty on overflow, or if
    // an input archived since the snapshot has already lost its payload.
    // Its skeleton retains its type but cannot supply the range predicate.
    let mut ranges = Vec::new();
    let mut bytes = 0;
    let mut changes = sqlx::query!(
        r#"SELECT id AS "id!", event_type AS "event_type!", ts_orig, payload AS "payload?"
           FROM core.events
           WHERE commit_seq > $1 AND commit_seq <= $2 AND event_type = ANY($3)
           UNION ALL
           SELECT e.id, e.event_type, e.ts_orig, e.payload
           FROM audit.archive_changes c
           CROSS JOIN LATERAL (
               SELECT id, event_type, ts_orig, payload FROM core.events
               WHERE id = c.event_id AND event_type = ANY($3) OFFSET 0
           ) e
           WHERE c.commit_seq > $1 AND c.commit_seq <= $2
           UNION ALL
           SELECT t.event_id, t.event_type, t.ts_orig, NULL::jsonb
           FROM core.event_tombstones t
           WHERE t.commit_seq > $1 AND t.commit_seq <= $2 AND t.event_type = ANY($3)
             AND t.original_commit_seq <= $1
             AND EXISTS (SELECT FROM audit.archive_changes c
                         WHERE c.event_id = t.event_id AND c.archived AND c.commit_seq > $1)
           LIMIT $4"#,
        position,
        head,
        &types,
        i64::try_from(crate::admission::KEY_INPUTS_PER_READ + 1).unwrap(),
    )
    .fetch(&mut *conn);
    let mut count = 0;
    while let Some(row) = changes.try_next().await? {
        let Some(payload) = row
            .payload
            .filter(|_| count < crate::admission::KEY_INPUTS_PER_READ && bytes < crate::PAGE_BYTES)
        else {
            drop(changes);
            let dirty = computed
                .into_iter()
                .map(|key| (derivation.to_owned(), key.clone()))
                .collect();
            return crate::admission::mark_dirty(conn, dirty, head).await;
        };
        count += 1;
        bytes += crate::payload_bytes(&payload);
        let input = crate::KeyInput {
            id: row.id,
            event_type: &row.event_type,
            ts_orig: row.ts_orig,
            payload: &payload,
        };
        ranges.extend(
            keys.affected_ranges(&input)
                .into_iter()
                .filter(|(name, _)| *name == derivation),
        );
    }
    drop(changes);
    let affected = affected_keys(conn, ranges).await?;
    let dirty = affected
        .into_iter()
        .filter(|(_, key)| computed.contains(key))
        .collect();
    crate::admission::mark_dirty(conn, dirty, head).await
}

/// The keys with a live output that covers part of one of `ranges`: an output
/// that starts no later than the range ends and ends no earlier than it
/// starts, both bounds inclusive, or starts no later than the range ends and
/// is open.
pub(crate) async fn affected_keys(
    conn: &mut PgConnection,
    ranges: Vec<(&'static str, AffectedRange)>,
) -> Result<HashSet<(String, Value)>> {
    let mut affected = HashSet::new();
    if ranges.is_empty() {
        return Ok(affected);
    }
    // One admission offers a range per input, most of them the same or
    // touching. Outputs are looked up once per distinct stretch of time.
    // Merge spans only within a single key constraint. A later request
    // for one state must not extend another state's covered time.
    type Target<'a> = (&'a str, &'a str, Option<(&'a str, &'a str)>);
    let mut asked: BTreeMap<Target<'_>, Vec<_>> = BTreeMap::new();
    for (derivation, range) in ranges {
        asked
            .entry((derivation, range.output_type, range.key_field))
            .or_default()
            .push((range.start.0, range.end.0));
    }
    let constraint =
        |field: Option<(&str, &str)>| field.map(|(name, value)| serde_json::json!({(name): value}));
    let mut constraints = Vec::new();
    let (mut derivations, mut output_types, mut starts, mut ends) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (&(derivation, output_type, field), spans) in &mut asked {
        for (start, end) in joined(spans) {
            derivations.push(derivation.to_owned());
            output_types.push(output_type.to_owned());
            constraints.push(constraint(field));
            starts.push(start);
            ends.push(end);
        }
    }
    for row in sqlx::query_file!(
        "src/output_ranges/affected_keys.sql",
        &derivations,
        &output_types,
        &starts,
        &ends,
        &constraints as &[Option<Value>],
    )
    .fetch_all(&mut *conn)
    .await?
    {
        affected.insert((row.derivation, row.key));
    }
    // An open output is affected by any range that ends at or after its
    // start: the latest end asked decides for the key's earliest open output.
    for ((derivation, output_type, field), spans) in &asked {
        let Some(latest) = spans.iter().map(|(_, end)| *end).max() else {
            continue;
        };
        for key in sqlx::query_file_scalar!(
            "src/output_ranges/open_keys.sql",
            derivation,
            output_type,
            latest,
            constraint(*field),
        )
        .fetch_all(&mut *conn)
        .await?
        {
            affected.insert(((*derivation).to_owned(), key));
        }
    }
    Ok(affected)
}

/// `spans` with those that overlap or touch joined: an output covers part of
/// the joined stretch exactly when it covers part of one of its members. A
/// span that ends before it starts is asked as it stands.
fn joined(
    spans: &mut Vec<(OffsetDateTime, OffsetDateTime)>,
) -> Vec<(OffsetDateTime, OffsetDateTime)> {
    spans.sort_unstable();
    spans.dedup();
    let mut out: Vec<(OffsetDateTime, OffsetDateTime)> = Vec::new();
    let mut last_forward: Option<usize> = None;
    for &(start, end) in spans.iter() {
        if end < start {
            out.push((start, end));
            continue;
        }
        match last_forward {
            Some(at) if start <= out[at].1 => out[at].1 = out[at].1.max(end),
            _ => {
                last_forward = Some(out.len());
                out.push((start, end));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests;
