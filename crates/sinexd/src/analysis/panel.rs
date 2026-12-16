//! Panels: the daily figures of some metrics, read through the query language
//! with the caller's grants, the coverage of their sources at the same commit
//! position, and the cells built from the two.
use super::{Settings, rfc3339};
use crate::{Error, Result};
use serde_json::Value;
use sinex_analysis::coverage::{self, Coverage};
use sinex_analysis::finding::number;
use sinex_analysis::methods::Point;
use sinex_analysis::panel::{PanelCell, Unit};
use sinex_analysis::{Cell, Span};
use sinex_derivations::figures::Metric;
use sqlx::PgConnection;

/// Coverage reads use the admitted source observations that can parent products.
async fn coverage(conn: &mut PgConnection, sources: &[&str], _as_of: i64) -> Result<Vec<Coverage>> {
    let events = sinex_store::live::of_types(conn, &["source.coverage".into()]).await?;
    let mut out = Vec::new();
    for event in events {
        let Some(payload) = event.payload else {
            continue;
        };
        let Ok(row) =
            serde_json::from_value::<sinex_model::event_types::coverage::SourceCoverage>(payload)
        else {
            continue;
        };
        if sources.contains(&row.observed_source.as_str())
            && let Some(coverage) = coverage::from_observation(&row)
        {
            out.push(coverage);
        }
    }
    Ok(out)
}

/// A computed panel: its days, its cells, the coverage behind them and the
/// commit position everything was read at.
pub(crate) struct Panel {
    pub citation: Option<String>,
    pub producer_versions: Option<Value>,
    pub coverage_observations: Vec<Value>,
    pub units: Vec<Unit>,
    pub cells: Vec<PanelCell>,
    pub coverage: Vec<Coverage>,
    pub as_of: i64,
}

impl Panel {
    /// The total series of one metric, in day order.
    pub(crate) fn series(&self, metric: &str) -> Vec<Point> {
        self.cells
            .iter()
            .filter(|c| c.metric == metric && c.dimension.is_empty())
            .map(|c| Point {
                unit: c.unit.label.clone(),
                cell: c.cell.clone(),
            })
            .collect()
    }
}

/// The stored cells for an admitted analysis request.
pub(crate) async fn panel(conn: &mut PgConnection, request: &str) -> Result<Panel> {
    let payload = super::access::find(conn, "analysis.panel", request)
        .await?
        .ok_or_else(|| {
            Error::not_built("analysis panel is not materialized; submit its request first")
        })?;
    from_payload(&payload)
}

pub(super) fn from_payload(payload: &Value) -> Result<Panel> {
    let decode = |field: &str| {
        payload
            .get(field)
            .cloned()
            .ok_or_else(|| Error::internal(format!("stored panel has no {field}")))
    };
    let units: Vec<Unit> = serde_json::from_value(decode("units")?)?;
    let coverage: Vec<Coverage> = serde_json::from_value(decode("coverage")?)?;
    let mut cells = Vec::new();
    for row in payload["cells"]
        .as_array()
        .ok_or_else(|| Error::internal("stored panel cells are not an array"))?
    {
        let metric = row["metric"]
            .as_str()
            .and_then(sinex_derivations::figures::metric)
            .ok_or_else(|| Error::internal("stored panel has an unknown metric"))?;
        cells.push(PanelCell {
            metric: metric.name,
            unit: serde_json::from_value(row["unit"].clone())?,
            dimension: row["dimension"]
                .as_str()
                .ok_or_else(|| Error::internal("stored panel dimension is absent"))?
                .into(),
            dimension_value: row["dimension_value"]
                .as_str()
                .ok_or_else(|| Error::internal("stored panel dimension value is absent"))?
                .into(),
            cell: serde_json::from_value(row["cell"].clone())?,
            numerator: row["numerator"].as_f64(),
            denominator: row["denominator"].as_f64(),
            rows: row["rows"]
                .as_u64()
                .ok_or_else(|| Error::internal("stored panel row count is absent"))?,
            observed_seconds: row["observed_seconds"]
                .as_f64()
                .ok_or_else(|| Error::internal("stored panel observed seconds are absent"))?,
            reference: row["reference"].as_str().map(str::to_owned),
        });
    }
    Ok(Panel {
        citation: payload["_citation"].as_str().map(str::to_owned),
        producer_versions: payload.get("producer_versions").cloned(),
        coverage_observations: payload["coverage_evidence"]
            .as_array()
            .cloned()
            .unwrap_or_default(),
        units,
        coverage,
        cells,
        as_of: payload["read_as"]
            .as_i64()
            .ok_or_else(|| Error::internal("stored panel has no selected read context"))?,
    })
}

fn cell_text(c: &Cell<f64>) -> String {
    match c {
        Cell::Observed { value } => number(*value),
        Cell::Partial {
            value,
            observed_fraction,
        } => format!(
            "{}~{}",
            number(*value),
            coverage::percent_label(*observed_fraction)
        ),
        Cell::Recorded { value } => format!(">={}", number(*value)),
        Cell::Missing { reason } => format!(
            "({})",
            serde_json::to_value(reason)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default()
        ),
    }
}

/// A panel as a table: one row per day, one column per metric, or one line
/// per breakdown value.
pub(crate) fn table(p: &Panel, metrics: &[&Metric], by: Option<&str>) -> String {
    let mut out = p.citation.as_ref().map_or_else(String::new, |citation| {
        format!("Panel {citation}, as of commit {}.\n", p.as_of)
    });
    match by {
        None => {
            out.push_str(&format!("{:<12}", "day"));
            for m in metrics {
                out.push_str(&format!(" {:>24}", m.name));
            }
            out.push('\n');
            for u in &p.units {
                out.push_str(&format!("{:<12}", u.label));
                for m in metrics {
                    let c = p
                        .cells
                        .iter()
                        .find(|c| c.metric == m.name && c.dimension.is_empty() && c.unit == *u);
                    out.push_str(&format!(
                        " {:>24}",
                        c.map(|c| cell_text(&c.cell)).unwrap_or_default()
                    ));
                }
                out.push('\n');
            }
        }
        Some(dim) => {
            for c in p.cells.iter().filter(|c| c.dimension == dim) {
                out.push_str(&format!(
                    "{:<12} {:<24} {:<40} {}\n",
                    c.unit.label,
                    c.metric,
                    c.dimension_value,
                    cell_text(&c.cell)
                ));
            }
        }
    }
    out
}

/// The span of a coverage row, as text.
pub(super) fn span_text(span: Span) -> (String, String) {
    (rfc3339(span.start), rfc3339(span.end))
}

/// One stretch a source could not have recorded in.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub(crate) struct Gap {
    pub source: String,
    /// `None`: a recorded gap whose bound its stream did not know, or whose
    /// payload the caller may not read.
    pub from: Option<String>,
    pub to: Option<String>,
    /// `gap`: a recorded capture gap, or outside every stretch the source
    /// covered; `unknown`: Sinex holds nothing that bounds the source's
    /// coverage there.
    pub state: &'static str,
    /// The stream's reason for a recorded capture gap.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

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
    settings: &Settings,
    sources: Option<&[String]>,
    from: jiff::civil::Date,
    to: jiff::civil::Date,
) -> Result<Vec<Gap>> {
    let range = settings.day_span(from, to)?;
    let as_of = sinex_store::query::current_seq(conn).await?;
    let names: Vec<String> = match sources {
        Some(s) => s.to_vec(),
        None => sinex_store::coverage::sources(conn).await?,
    };
    let captured = sinex_store::live::capture_gaps(conn, &names).await?;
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
                state: "gap",
                reason: Some(reason),
            });
        }
        // Only an observation with known bounds shows where the source could
        // record; a read that succeeded without them leaves the span unknown.
        let bounded: Vec<Span> = coverage(conn, &[name.as_str()], as_of)
            .await?
            .into_iter()
            .filter(|c| c.completeness != coverage::Completeness::Unknown)
            .map(|c| c.span)
            .collect();
        let (uncovered, state) = if bounded.is_empty() {
            (sinex_analysis::SpanSet::from_spans([range]), "unknown")
        } else {
            (
                sinex_analysis::SpanSet::from_spans([range])
                    .subtract(&sinex_analysis::SpanSet::from_spans(bounded)),
                "gap",
            )
        };
        // A recorded gap is reported once, with its reason.
        let uncovered = uncovered.subtract(&sinex_analysis::SpanSet::from_spans(held));
        rows.extend(uncovered.spans().iter().map(|s| Gap {
            source: name.clone(),
            from: Some(rfc3339(s.start)),
            to: Some(rfc3339(s.end)),
            state,
            reason: None,
        }));
        rows.sort_by(|a, b| a.from.cmp(&b.from));
        out.extend(rows);
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
