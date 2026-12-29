//! Analysis recipes run outside the daemon. The application reads the daily
//! metric figures and the source coverage of one bounded question through the
//! public client, all at one commit position, and runs the recipes of
//! `sinex-analysis` over them. What the caller's token may not see is absent
//! from the rows, so the answer never depends on more than its reader can
//! open. Nothing here knows the store.
//!
//! The metric declarations are the ones the daemon derives figures from: a
//! metric is a core derivation with provenance, and what an application adds
//! is the question asked of it.
use command_surface::{Failure, FailureKind};
use sinex_analysis::panel::{CitedFigure, assemble, coverage_overlaps, coverage_rows};
use sinex_analysis::recipes::{self, Recipe};
use sinex_analysis::{Eligibility, PanelCell};
use sinex_client::{Client, any_of};
use sinex_model::event_types::MetricFigure;
use sinex_model::event_types::coverage::SourceCoverage;
use sinex_model::query_reply::ResolvedRead;
use sinex_model::time_settings::TimeSettings;
use sinex_model::{EventPayload, Timestamp};
use std::collections::BTreeSet;

/// One recipe over the logical days `from` to `to`, both included.
#[derive(Clone, Copy, Debug)]
pub struct Question {
    pub recipe: Recipe,
    pub from: jiff::civil::Date,
    pub to: jiff::civil::Date,
    pub min_observed_fraction: Option<f64>,
    /// The commit position to read at; the current one when absent.
    pub at: Option<i64>,
}

/// The recipe's result and everything it was computed from.
#[derive(Clone, Debug, serde::Serialize)]
pub struct Answer {
    pub recipe: &'static str,
    /// The commit position every input was read at.
    pub as_of: i64,
    pub day_setting: String,
    pub tables: serde_json::Value,
    pub findings: Vec<sinex_analysis::finding::Finding>,
    pub cells: Vec<PanelCell>,
    /// The citations of the figures and coverage observations read.
    pub inputs: Vec<String>,
}

/// Ask `question` through `client`.
pub async fn ask(client: &Client, question: Question) -> Result<Answer, Failure> {
    if question.from > question.to {
        return Err(Failure::new(
            FailureKind::BadRequest,
            "the last day precedes the first",
        ));
    }
    let metrics = recipes::tracked();
    // The day setting is the daemon's, so the first answer has to come back
    // before the days have bounds. The smallest read carries it and settles
    // the position.
    let probe = format!(
        "events where event_type = {} | limit 1",
        MetricFigure::EVENT_TYPE
    );
    let resolved = client
        .events::<serde_json::Value>(&probe, question.at)
        .await?
        .resolved;
    let time_settings = day_setting(&resolved)?;
    let position = resolved.commit_seq;
    let bound = |e: sinex_model::time_settings::TimeSettingsError| {
        Failure::new(FailureKind::BadValue, e.to_string())
    };
    let start = time_settings.day_start(question.from).map_err(bound)?;
    let end = time_settings.day_end(question.to).map_err(bound)?;

    let named = any_of("payload.metric", metrics.iter().map(|m| m.name));
    let (first, last) = (question.from, question.to);
    let one_day = jiff::Span::new().days(1);
    // A figure of another day setting starts at most a day away; reading it
    // is what tells an incomparable day from an unobserved one.
    let read = client
        .events::<MetricFigure>(
            &format!(
                "events where event_type = {} AND payload.grain = day AND {named} \
                 AND when >= \"{}\" AND when < \"{}\"",
                MetricFigure::EVENT_TYPE,
                text(
                    time_settings
                        .day_start(first.saturating_sub(one_day))
                        .map_err(bound)?
                ),
                text(
                    time_settings
                        .day_end(last.saturating_add(one_day))
                        .map_err(bound)?
                ),
            ),
            Some(position),
        )
        .await?;
    let days: BTreeSet<String> = std::iter::successors(Some(first), |day| day.tomorrow().ok())
        .take_while(|day| *day <= last)
        .map(|day| day.to_string())
        .collect();
    let figures: Vec<CitedFigure> = read
        .rows
        .into_iter()
        .filter(|(_, figure)| days.contains(&figure.day))
        .map(|(citation, figure)| CitedFigure { citation, figure })
        .collect();

    let sources: BTreeSet<&str> = metrics
        .iter()
        .flat_map(|m| m.sources.iter().copied())
        .collect();
    let read = client
        .events::<SourceCoverage>(
            &format!(
                "events where event_type = {} AND {} \
                 AND payload.started_at < \"{}\" AND payload.ended_at > \"{}\"",
                SourceCoverage::EVENT_TYPE,
                any_of("payload.observed_source", sources),
                text(end),
                text(start),
            ),
            Some(position),
        )
        .await?;
    let observations: Vec<(String, SourceCoverage)> = read
        .rows
        .into_iter()
        .filter(|(_, row)| coverage_overlaps(row, start, end))
        .collect();

    let coverage = coverage_rows(observations.iter().map(|(_, row)| row));
    let (_, cells) =
        assemble(&time_settings, first, last, &metrics, &figures, &coverage).map_err(bound)?;
    let mut result = recipes::evaluate(
        &cells,
        question.recipe,
        Eligibility {
            min_observed_fraction: question.min_observed_fraction,
            admit_recorded: false,
        },
    )
    .map_err(|e| Failure::new(FailureKind::BadValue, e.to_string()))?;
    let inputs: Vec<String> = figures
        .into_iter()
        .map(|f| f.citation)
        .chain(observations.into_iter().map(|(citation, _)| citation))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    for finding in &mut result.findings {
        if finding.evidence.is_empty() {
            finding.evidence.clone_from(&inputs);
        }
    }
    Ok(Answer {
        recipe: question.recipe.id(),
        as_of: position,
        day_setting: time_settings.label(),
        tables: result.tables,
        findings: result.findings,
        cells,
        inputs,
    })
}

/// A time as a query literal.
fn text(time: Timestamp) -> String {
    match serde_json::to_value(time) {
        Ok(serde_json::Value::String(text)) => text,
        other => unreachable!("a timestamp serializes as text: {other:?}"),
    }
}

fn day_setting(resolved: &ResolvedRead) -> Result<TimeSettings, Failure> {
    let unread = |e: jiff::Error| sinex_client::protocol_mismatch("rows", e);
    TimeSettings::from_parts(
        jiff::tz::TimeZone::get(&resolved.zone).map_err(unread)?,
        resolved.day_start.parse().map_err(unread)?,
    )
    .map_err(|e| sinex_client::protocol_mismatch("rows", e))
}
