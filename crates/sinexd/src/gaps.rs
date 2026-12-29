//! Gaps: where a source could not have recorded, read from its admitted
//! coverage observations. A core read over source coverage, independent of
//! any analysis.
use crate::Result;
use sinex_model::coverage::{self, Coverage};
use sinex_model::span::{Span, SpanSet};
use sinex_model::time_settings::TimeSettings;
use sinex_protocol::reads::{CoverageReply, Gap};
use sqlx::PgConnection;

/// Compare source observations to the requested days. The hourly facet
/// reports deliveries and liveness, which are independent of the intervals
/// a source has explicitly reported reading. Both use the same recorded gaps.
pub(crate) async fn gaps(
    conn: &mut PgConnection,
    settings: &TimeSettings,
    sources: Option<&[String]>,
    from: jiff::civil::Date,
    to: jiff::civil::Date,
    now: jiff::Timestamp,
) -> Result<CoverageReply> {
    let range = settings.day_span(from, to)?;

    let scope = sinex_query::CoverageScope {
        from: jiff::Timestamp::from_microsecond(range.start)?,
        to: jiff::Timestamp::from_microsecond(range.end)?,
        kinds: None,
        sources: Some(match sources {
            Some(names) => names.iter().cloned().collect(),
            None => sinex_store::coverage::recorded_sources(conn).await?,
        }),
    };
    let seq = sinex_store::query::current_seq(conn).await?;
    let coverage = sinex_store::coverage::facet(conn, &scope, seq, seq, now).await?;
    let observations = observed(conn).await?;
    let mut out = Vec::new();
    for source in &coverage.sources {
        let name = &source.source;
        let mut rows = Vec::new();
        let mut held = Vec::new();
        for gap in &source.gaps {
            // Keep the stream's actual bounds in the reply. Only the overlap
            // with the requested days displaces inferred stretches.
            let bound = |s: &str| s.parse::<jiff::Timestamp>().map(|t| t.as_microsecond());
            let start = gap
                .from
                .as_deref()
                .map(bound)
                .transpose()?
                .unwrap_or(range.start);
            let end = gap
                .to
                .as_deref()
                .map(bound)
                .transpose()?
                .unwrap_or(range.end);
            held.push(Span::new(start.max(range.start), end.min(range.end)));
            rows.push(Gap {
                source: name.clone(),
                from: gap.from.clone(),
                to: gap.to.clone(),
                state: "gap".into(),
                reason: Some(gap.reason.clone()),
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
    let differences = match sources {
        Some([left, right]) if left != right => {
            Some(sinex_store::coverage::compare_hours(conn, &scope, left, right).await?)
        }
        _ => None,
    };
    Ok(CoverageReply {
        coverage,
        differences,
        day_setting: settings.label(),
        gaps: out,
    })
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
