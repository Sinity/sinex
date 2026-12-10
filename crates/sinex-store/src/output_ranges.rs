//! Key membership also stores the time a live output covers. A derivation
//! declares the payload fields for each output type. Admission records them
//! when it adds the membership and clears them on archive. Two indexes find
//! overlapping outputs and keys with an open output without reading payloads.
use crate::Result;
use crate::admission::{AffectedRange, DirtyKeys};
use serde_json::Value;
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashSet};
use time::OffsetDateTime;
use uuid::Uuid;

/// Add key memberships and any coverage in one write. A staged reading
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
    let declared: Vec<_> = declared
        .output_ranges()
        .into_iter()
        .filter(|range| range.derivation == derivation)
        .collect();
    let text = |field: fn(&crate::OutputRange) -> &'static str| -> Vec<String> {
        declared
            .iter()
            .map(|range| field(range).to_owned())
            .collect()
    };
    let optional = |field: fn(&crate::OutputRange) -> Option<&'static str>| -> Vec<Option<String>> {
        declared
            .iter()
            .map(|range| field(range).map(str::to_owned))
            .collect()
    };
    sqlx::query!(
        r#"INSERT INTO derivation.outputs
              (derivation, key, event_id, coverage_type, coverage_start, coverage_end)
           SELECT $1, f.key, f.event_id,
                  coalesce(staged.event_type, previous.coverage_type),
                  coalesce(staged.started_at, previous.coverage_start),
                  CASE WHEN staged.started_at IS NOT NULL THEN staged.ended_at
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
           ) staged ON true
           LEFT JOIN LATERAL (
             SELECT o.coverage_type, o.coverage_start, o.coverage_end FROM derivation.outputs o
             WHERE o.event_id = f.event_id AND o.derivation = $1 AND o.coverage_start IS NOT NULL
             ORDER BY o.key LIMIT 1
           ) previous ON staged.started_at IS NULL AND cardinality($4::text[]) > 0
           ON CONFLICT DO NOTHING"#,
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

/// The keys with a live output that covers part of one of `ranges`: an output
/// that starts no later than the range ends and ends no earlier than it
/// starts, both bounds inclusive, or starts no later than the range ends and
/// is open.
pub(crate) async fn affected_keys(
    conn: &mut PgConnection,
    ranges: Vec<AffectedRange>,
) -> Result<HashSet<(String, Value)>> {
    let mut affected = HashSet::new();
    if ranges.is_empty() {
        return Ok(affected);
    }
    // One admission offers a range per input, most of them the same or
    // touching. Outputs are looked up once per distinct stretch of time.
    let mut asked: BTreeMap<(&str, &str), Vec<(OffsetDateTime, OffsetDateTime)>> = BTreeMap::new();
    for range in &ranges {
        asked
            .entry((range.derivation, range.output_type))
            .or_default()
            .push((range.start, range.end));
    }
    let (mut derivations, mut output_types, mut starts, mut ends) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (&(derivation, output_type), spans) in &mut asked {
        for (start, end) in joined(spans) {
            derivations.push(derivation.to_owned());
            output_types.push(output_type.to_owned());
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
    )
    .fetch_all(&mut *conn)
    .await?
    {
        affected.insert((row.derivation, row.key));
    }
    // An open output is affected by any range that ends at or after its
    // start: the latest end asked decides for the key's earliest open output.
    for ((derivation, output_type), spans) in &asked {
        let Some(latest) = spans.iter().map(|(_, end)| *end).max() else {
            continue;
        };
        for key in sqlx::query_file_scalar!(
            "src/output_ranges/open_keys.sql",
            derivation,
            output_type,
            latest,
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
