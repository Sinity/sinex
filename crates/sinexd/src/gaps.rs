//! Gaps: where a source could not have recorded, read from its admitted
//! coverage observations. A core read over source coverage, independent of
//! any analysis.
use crate::Result;
use sinex_model::coverage::{self, Coverage};
use sinex_model::span::{Span, SpanSet};
use sinex_model::time_settings::TimeSettings;
use sinex_protocol::reads::Gap;
use sqlx::PgConnection;

/// A recorded capture gap's span within `range`, with each unknown bound
/// left open to the range, its reason and its known bounds. `None` when the
/// gap lies outside the range, or when its payload is withheld from the
/// caller, for whom that stretch stays unknown.
fn recorded(
    payload: Option<serde_json::Value>,
    range: Span,
) -> Option<(Span, String, Option<i64>, Option<i64>)> {
    let micros = |t: sinex_model::Timestamp| {
        i64::try_from(t.unix_ns() / 1000).expect("timestamps fit microseconds")
    };
    let gap = serde_json::from_value::<sinex_model::event_types::capture::Gap>(payload?).ok()?;
    let (start, end) = (gap.start.map(micros), gap.end.map(micros));
    let span = Span::new(start.unwrap_or(range.start), end.unwrap_or(range.end));
    let inside = range.intersect(&span)?;
    Some((inside, gap.reason, start, end))
}

/// Where each of `sources` (every source with events when `None`) could not
/// have recorded between the days `from` and `to`, at the current commit
/// position: its recorded capture gaps, with their reasons and the bounds
/// their streams knew, and the stretches its coverage does not reach.
pub(crate) async fn gaps(
    conn: &mut PgConnection,
    settings: &TimeSettings,
    sources: Option<&[String]>,
    from: jiff::civil::Date,
    to: jiff::civil::Date,
) -> Result<Vec<Gap>> {
    let range = settings.day_span(from, to)?;

    let names: Vec<String> = match sources {
        Some(s) => s.to_vec(),
        None => sinex_store::coverage::sources(conn).await?,
    };
    let captured = sinex_store::live::capture_gaps(conn, &names).await?;
    let observations = observed(conn).await?;
    let mut out = Vec::new();
    for name in &names {
        let mut rows = Vec::new();
        let mut held = Vec::new();
        for (_, payload) in captured.iter().filter(|(source, _)| source == name) {
            let Some((span, reason, start, end)) = recorded(payload.clone(), range) else {
                continue;
            };
            held.push(span);
            rows.push(Gap {
                source: name.clone(),
                from: start.map(rfc3339),
                to: end.map(rfc3339),
                state: "gap".into(),
                reason: Some(reason),
            });
        }
        // Only an observation with known bounds shows where the source could
        // record; a read that succeeded without them leaves the span unknown.
        let bounded: Vec<Span> = observations
            .iter()
            .filter(|c| &c.source == name)
            .filter(|c| c.completeness != coverage::Completeness::Unknown)
            .map(|c| c.span)
            .collect();
        let (uncovered, state) = if bounded.is_empty() {
            (SpanSet::from_spans([range]), "unknown")
        } else {
            (
                SpanSet::from_spans([range]).subtract(&SpanSet::from_spans(bounded)),
                "gap",
            )
        };
        // A recorded gap is reported once, with its reason.
        let uncovered = uncovered.subtract(&SpanSet::from_spans(held));
        rows.extend(uncovered.spans().iter().map(|s| Gap {
            source: name.clone(),
            from: Some(rfc3339(s.start)),
            to: Some(rfc3339(s.end)),
            state: state.into(),
            reason: None,
        }));
        rows.sort_by(|a, b| a.from.cmp(&b.from));
        out.extend(rows);
    }
    Ok(out)
}

/// The coverage of every live source observation the caller may read.
async fn observed(conn: &mut PgConnection) -> Result<Vec<Coverage>> {
    let events = sinex_store::live::of_types(conn, &["source.coverage".into()]).await?;
    Ok(events
        .into_iter()
        .filter_map(|event| event.payload)
        .filter_map(|payload| {
            serde_json::from_value::<sinex_model::event_types::coverage::SourceCoverage>(payload)
                .ok()
        })
        .filter_map(|row| coverage::from_observation(&row))
        .collect())
}

pub(crate) fn rfc3339(us: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(us) * 1000)
        .ok()
        .and_then(|t| {
            t.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_default()
}
