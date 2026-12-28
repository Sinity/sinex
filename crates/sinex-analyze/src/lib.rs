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
use command_surface::{Failure, FailureKind, Outcome, RunnableRequest};
use sinex_analysis::panel::{CitedFigure, assemble, coverage_overlaps, coverage_rows};
use sinex_analysis::recipes::{self, Recipe};
use sinex_analysis::{Eligibility, PanelCell};
use sinex_client::Client;
use sinex_model::event_types::MetricFigure;
use sinex_model::event_types::coverage::SourceCoverage;
use sinex_model::query_reply::ResolvedRead;
use sinex_model::time_settings::TimeSettings;
use sinex_model::{EventPayload, OperationId, Timestamp};
use sinex_protocol::rows::{Rows, RowsReply};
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
    let (resolved, _) = read(client, &at(&probe, question.at)).await?;
    let time_settings = day_setting(&resolved)?;
    let position = resolved.commit_seq;
    let bound = |e: sinex_model::time_settings::TimeSettingsError| {
        Failure::new(FailureKind::BadValue, e.to_string())
    };
    let start = time_settings.day_start(question.from).map_err(bound)?;
    let end = time_settings.day_end(question.to).map_err(bound)?;

    let named = any("payload.metric", metrics.iter().map(|m| m.name));
    let (first, last) = (question.from, question.to);
    let one_day = jiff::Span::new().days(1);
    // A figure of another day setting starts at most a day away; reading it
    // is what tells an incomparable day from an unobserved one.
    let (_, rows) = read(
        client,
        &at(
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
        ),
    )
    .await?;
    let days: BTreeSet<String> = std::iter::successors(Some(first), |day| day.tomorrow().ok())
        .take_while(|day| *day <= last)
        .map(|day| day.to_string())
        .collect();
    let figures: Vec<CitedFigure> = typed::<MetricFigure>(rows)?
        .into_iter()
        .filter(|(_, figure)| days.contains(&figure.day))
        .map(|(citation, figure)| CitedFigure { citation, figure })
        .collect();

    let sources: BTreeSet<&str> = metrics
        .iter()
        .flat_map(|m| m.sources.iter().copied())
        .collect();
    let (_, rows) = read(
        client,
        &at(
            &format!(
                "events where event_type = {} AND {} \
                 AND payload.started_at < \"{}\" AND payload.ended_at > \"{}\"",
                SourceCoverage::EVENT_TYPE,
                any("payload.observed_source", sources),
                text(end),
                text(start),
            ),
            Some(position),
        ),
    )
    .await?;
    let observations: Vec<(String, SourceCoverage)> = typed::<SourceCoverage>(rows)?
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

fn at(query: &str, position: Option<i64>) -> String {
    position.map_or_else(
        || query.to_owned(),
        |position| format!("{query} | as of seq {position}"),
    )
}

/// `field` equals one of `values`.
fn any<'a>(field: &str, values: impl IntoIterator<Item = &'a str>) -> String {
    let alternatives: Vec<_> = values
        .into_iter()
        .map(|value| format!("{field} = \"{value}\""))
        .collect();
    format!("({})", alternatives.join(" OR "))
}

fn day_setting(resolved: &ResolvedRead) -> Result<TimeSettings, Failure> {
    let unread = |e: jiff::Error| sinex_client::protocol_mismatch("rows", e);
    Ok(TimeSettings::from_parts(
        jiff::tz::TimeZone::get(&resolved.zone).map_err(unread)?,
        resolved.day_start.parse().map_err(unread)?,
    ))
}

/// Every row of `query`, page by page. A page's continuation keeps the
/// position and the grants of the first, or the daemon refuses it.
async fn read(
    client: &Client,
    query: &str,
) -> Result<(ResolvedRead, Vec<serde_json::Value>), Failure> {
    let mut request = RunnableRequest::new(
        "rows",
        serde_json::to_value(Rows {
            selection: Some(query.to_owned()),
            ..Default::default()
        })
        .expect("a rows request serializes"),
        OperationId::new().to_string(),
    );
    request.deadline = client.deadline;
    let mut rows = Vec::new();
    loop {
        let answer = client
            .surface::<RowsReply>(&request)
            .await
            .map_err(|error| error.failure("rows"))?;
        let reply = match answer.outcome {
            Outcome::Ok(reply) | Outcome::Empty(reply) => reply,
            // An answer over part of the evidence would look like fewer
            // observed days.
            Outcome::Degraded { missing, .. } => {
                return Err(Failure::new(
                    FailureKind::NotRunning,
                    format!("the read was incomplete: {}", missing.join("; ")),
                ));
            }
            Outcome::Error(failure) | Outcome::ErrorAfter { error: failure, .. } => {
                return Err(failure);
            }
        };
        let page = reply
            .population
            .ok_or_else(|| sinex_client::protocol_mismatch("rows", "no population"))?;
        rows.extend(page.rows);
        match page.page.cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => return Ok((page.resolved, rows)),
        }
    }
}

/// The rows' payloads with their citations.
fn typed<P: serde::de::DeserializeOwned>(
    rows: Vec<serde_json::Value>,
) -> Result<Vec<(String, P)>, Failure> {
    #[derive(serde::Deserialize)]
    struct Row<P> {
        id: String,
        payload: P,
    }
    rows.into_iter()
        .map(|row| {
            serde_json::from_value::<Row<P>>(row)
                .map(|row| (format!("sinex:ev/{}", row.id), row.payload))
                .map_err(|e| sinex_client::protocol_mismatch("rows", e))
        })
        .collect()
}
