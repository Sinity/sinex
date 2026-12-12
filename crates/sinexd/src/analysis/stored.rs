//! Questions are admitted once; this keyed derivation maintains their complete
//! answer set as figures and source observations change.
use super::{
    Settings,
    panel::Panel,
    recipes::{self, Recipe},
};
use crate::{Error, Result};
use serde_json::json;
use sinex_analysis::Eligibility;
use sinex_analysis::coverage::Coverage;
use sinex_analysis::panel::{self, DayFigure};
use sinex_derivations::derived_event::derived;
use sinex_derivations::figures::{METRICS, Metric};
use sinex_derivations::{Computed, Env, KeyView, Keyed};
use sinex_model::derivation::{AffectedRange, InputQuery, Kind, OutputRange};
use sinex_model::event_types::analysis::*;
use sinex_model::event_types::coverage::SourceCoverage;
use sinex_model::event_types::work::ContextPack;
use sinex_model::time_settings::TimeSettings;
use sinex_model::{Event, Timestamp};

pub(crate) struct StoredProducts;
impl Keyed for StoredProducts {
    type Key = AnalysisRequest;
    const NAME: &'static str = "analysis.products";
    const VERSION: u32 = 2;
    const INPUTS: &'static [&'static str] =
        &["analysis.request", "metric.figure", "source.coverage"];
    const OUTPUTS: &'static [&'static str] = &[
        "analysis.panel",
        "recipe.answer",
        "analysis.finding",
        "context.pack",
    ];
    const OUTPUT_RANGES: &'static [OutputRange] = &[OutputRange {
        output_type: "analysis.panel",
        start_field: "started_at",
        end_field: "ended_at",
        open_field: None,
        fence_field: None,
    }];
    fn version(&self) -> u32 {
        let mut hash = blake3::Hasher::new();
        hash.update(&Self::VERSION.to_le_bytes());
        for (name, version, _) in sinex_analysis::methods::catalog() {
            hash.update(name.as_bytes());
            hash.update(&version.to_le_bytes());
        }
        for recipe in Recipe::ALL {
            hash.update(recipe.id().as_bytes());
            hash.update(&recipe.version().to_le_bytes());
        }
        1 + (u32::from_le_bytes(
            hash.finalize().as_bytes()[..4]
                .try_into()
                .expect("four bytes"),
        ) >> 2)
    }
    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        if input.event_type == "analysis.request" && input.payload["operation"] != "recall" {
            serde_json::from_value(input.payload.clone())
                .ok()
                .into_iter()
                .collect()
        } else {
            vec![]
        }
    }
    fn inputs(&self, key: &Self::Key, _: &Env) -> Option<InputQuery> {
        let request = key;
        let metrics = metrics(request);
        let mut kinds = vec![Kind {
            event_type: "analysis.request".into(),
            equal: vec![("request".into(), json!(request.request))],
        }];
        let from = super::parse_day(&request.from).ok()?;
        let to = super::parse_day(&request.to).ok()?;
        let settings = settings(request).ok()?;
        let days = panel::days(&settings.time_settings, from, to).ok()?;
        for metric in &metrics {
            for day in &days {
                kinds.push(Kind {
                    event_type: "metric.figure".into(),
                    equal: vec![
                        ("grain".into(), json!("day")),
                        ("metric".into(), json!(metric.name)),
                        ("day".into(), json!(day.label)),
                    ],
                });
            }
        }
        let mut sources: Vec<_> = metrics
            .iter()
            .flat_map(|m| m.sources.iter().copied())
            .collect();
        sources.sort_unstable();
        sources.dedup();
        for source in sources {
            kinds.push(Kind {
                event_type: "source.coverage".into(),
                equal: vec![("observed_source".into(), json!(source))],
            });
        }
        // Reader observations can arrive long after the historical records
        // they describe. Their acquisition time cannot clip a record window.
        Some(InputQuery::all(kinds))
    }
    fn affected_ranges(&self, input: &KeyView<'_>, _: &Env) -> Vec<AffectedRange> {
        let range = match input.event_type {
            "source.coverage" => serde_json::from_value(input.payload.clone())
                .ok()
                .and_then(|row| coverage_dependency(&row)),
            "metric.figure" if input.payload["grain"] == "day" => input.ts_orig.map(|start| {
                let end =
                    serde_json::from_value(input.payload["period_end"].clone()).unwrap_or(start);
                panel_dependency(start, end)
            }),
            _ => None,
        };
        range.into_iter().collect()
    }
    fn compute(&self, key: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        match compute(key, inputs, env) {
            Ok(computed) => computed,
            Err(Error::Build(error)) => Computed {
                error: Some(error),
                ..Default::default()
            },
            Err(error) => Computed {
                error: Some(sinex_model::BuildError::Payload(
                    "analysis.request".into(),
                    error.to_string(),
                )),
                ..Default::default()
            },
        }
    }
}

fn panel_dependency(start: Timestamp, end: Timestamp) -> AffectedRange {
    AffectedRange {
        key_field: None,
        output_type: "analysis.panel",
        start,
        end,
    }
}

fn coverage_dependency(row: &SourceCoverage) -> Option<AffectedRange> {
    let start = row.started_at.unix_ns();
    let end = row.ended_at.unix_ns();
    if start >= end {
        return None;
    }
    // The index compares inclusive bounds at PostgreSQL's microsecond
    // precision. Move to the first instant after start and the last before
    // end so a panel that merely touches the observation stays clean.
    let start = Timestamp::from_unix_ns((start.div_euclid(1_000) + 1) * 1_000).ok()?;
    let end = Timestamp::from_unix_ns((end - 1).div_euclid(1_000) * 1_000).ok()?;
    Some(panel_dependency(start, end))
}

fn coverage_overlaps(row: &SourceCoverage, start: Timestamp, end: Timestamp) -> bool {
    coverage_dependency(row).is_some_and(|range| start <= range.end && end >= range.start)
}

fn metrics(request: &AnalysisRequest) -> Vec<&'static Metric> {
    METRICS
        .iter()
        .filter(|m| request.metrics.is_empty() || request.metrics.iter().any(|name| name == m.name))
        .collect()
}
fn visible(event: &Event, request: &AnalysisRequest) -> bool {
    match event.class {
        sinex_model::Class::Open => true,
        sinex_model::Class::Guarded => request.grants.iter().any(|g| g == "guarded"),
        sinex_model::Class::Sealed => false,
    }
}
fn settings(request: &AnalysisRequest) -> Result<Settings> {
    let start = request
        .day_start
        .parse()
        .map_err(|e| Error::from(e).within("day start"))?;
    let zone = jiff::tz::TimeZone::get(&request.zone)?;
    let time_settings = TimeSettings::from_parts(zone, start);
    Ok(Settings { time_settings })
}
fn coverage(observations: &[(&Event, SourceCoverage)]) -> Vec<Coverage> {
    let mut rows: Vec<_> = observations
        .iter()
        .filter_map(|(_, row)| sinex_analysis::coverage::from_observation(row))
        .collect();
    rows.sort_by(|a, b| {
        (
            &a.source,
            a.span.start,
            a.span.end,
            a.completeness,
            &a.bounded_by,
        )
            .cmp(&(
                &b.source,
                b.span.start,
                b.span.end,
                b.completeness,
                &b.bounded_by,
            ))
    });
    rows.dedup();
    rows
}

fn panel(
    request: &AnalysisRequest,
    settings: &Settings,
    inputs: &[&Event],
    observations: &[(&Event, SourceCoverage)],
    from: jiff::civil::Date,
    to: jiff::civil::Date,
) -> Result<Panel> {
    let units = panel::days(&settings.time_settings, from, to)?;
    let bounds: std::collections::BTreeMap<_, _> = units
        .iter()
        .map(|unit| {
            let day = super::parse_day(&unit.label)?;
            Ok((
                unit.label.clone(),
                (
                    settings.time_settings.day_start(day)?,
                    settings.time_settings.day_end(day)?,
                ),
            ))
        })
        .collect::<Result<_>>()?;
    let figures: Vec<_> = inputs
        .iter()
        .filter(|e| e.event_type == "metric.figure" && e.payload["grain"] == "day")
        .filter(|event| {
            event.payload["day"]
                .as_str()
                .and_then(|day| bounds.get(day))
                .is_some_and(|(start, end)| {
                    event.ts_orig.at == Some(*start)
                        && event.payload.get("period_end").and_then(|value| {
                            serde_json::from_value::<sinex_model::Timestamp>(value.clone()).ok()
                        }) == Some(*end)
                })
        })
        .filter_map(|event| {
            Some(DayFigure {
                metric: event.payload["metric"].as_str()?.into(),
                day: event.payload["day"].as_str()?.into(),
                dimension: event.payload["dimension"].as_str()?.into(),
                dimension_value: event.payload["dimension_value"].as_str()?.into(),
                value: event.payload["value"].as_f64(),
                numerator: event.payload["numerator"].as_f64(),
                denominator: event.payload["denominator"].as_f64(),
                rows: event.payload["rows"].as_u64()?,
                reference: format!("sinex:ev/{}", event.id),
            })
        })
        .collect();
    let coverage = coverage(observations);
    let mut cells: Vec<_> = metrics(request)
        .into_iter()
        .flat_map(|m| panel::cells(m, &units, &figures, &coverage))
        .collect();
    let compatible: std::collections::HashSet<_> = figures
        .iter()
        .map(|figure| figure.reference.as_str())
        .collect();
    let incompatible: std::collections::BTreeSet<_> = inputs
        .iter()
        .filter(|event| {
            event.event_type == "metric.figure"
                && event.payload["grain"] == "day"
                && !compatible.contains(format!("sinex:ev/{}", event.id).as_str())
        })
        .filter_map(|event| {
            Some((
                event.payload["metric"].as_str()?,
                event.payload["day"].as_str()?,
            ))
        })
        .collect();
    for cell in &mut cells {
        if cell.reference.is_none()
            && incompatible.contains(&(cell.metric, cell.unit.label.as_str()))
        {
            cell.cell = sinex_analysis::Cell::Missing {
                reason: sinex_analysis::cell::Missing::IncomparablePeriod,
            };
        }
    }
    let mut coverage_observations: Vec<_> = observations
        .iter()
        .map(
            |(event, _)| json!({"citation":format!("sinex:ev/{}",event.id),"observation":event.payload}),
        )
        .collect();
    coverage_observations.sort_by(|a, b| a["citation"].as_str().cmp(&b["citation"].as_str()));
    Ok(Panel {
        citation: None,
        producer_versions: None,
        coverage_observations,
        units,
        cells,
        coverage,
        as_of: 0,
    })
}
fn compute(request: &AnalysisRequest, inputs: &[Event], env: &Env) -> Result<Computed> {
    let Some(request_event) = inputs
        .iter()
        .find(|e| e.event_type == "analysis.request" && e.payload["request"] == request.request)
    else {
        return Ok(Computed::default());
    };
    let settings = settings(request)?;
    let from = super::parse_day(&request.from)?;
    let to = super::parse_day(&request.to)?;
    let mut parents = Vec::new();
    let mut observations = Vec::new();
    for event in inputs.iter().filter(|event| visible(event, request)) {
        if event.event_type == "source.coverage" {
            let Some(row) = event.payload_as::<SourceCoverage>() else {
                continue;
            };
            if !coverage_overlaps(&row, request.started_at, request.ended_at) {
                continue;
            }
            observations.push((event, row));
        }
        parents.push(event);
    }
    if !parents.iter().any(|e| e.id == request_event.id) {
        parents.push(request_event);
    }
    let p = panel(request, &settings, &parents, &observations, from, to)?;
    let coverage_evidence = p.coverage_observations.clone();
    let parent_citations: Vec<String> = parents
        .iter()
        .map(|event| format!("sinex:ev/{}", event.id))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut outputs = vec![derived(
        &AnalysisPanel {
            producer_versions: None,
            coverage_evidence: json!(coverage_evidence),
            read_as: None,
            request: request.request.clone(),
            started_at: request.started_at,
            ended_at: request.ended_at,
            day_setting: settings.label(),
            units: json!(p.units),
            cells: json!(p.cells),
            coverage: json!(p.coverage),
        },
        StoredProducts::NAME,
        parents.iter().copied(),
    )?];
    if let Some(recipe) = &request.recipe {
        let definition = Recipe::parse(recipe)?;
        let mut result = recipes::evaluate(
            &p,
            definition,
            Eligibility {
                min_observed_fraction: request.min_observed_fraction,
                admit_recorded: false,
            },
        )?;
        for finding in &mut result.findings {
            if finding.evidence.is_empty() {
                finding.evidence = parent_citations.clone();
            }
        }
        outputs.push(derived(
            &RecipeAnswer {
                recipe_version: definition.version(),
                method_versions: json!(sinex_analysis::methods::catalog().into_iter().filter(|(name, _, _)| definition.methods().contains(name)).map(|(name, version, _)| (name, version)).collect::<std::collections::BTreeMap<_, _>>()),
                parameters: json!({"from":request.from,"to":request.to,"metrics":request.metrics,"min_observed_fraction":request.min_observed_fraction,"admit_recorded":false}),
                day_setting: settings.label(),
                coverage_hash: blake3::hash(serde_json::to_string(&coverage_evidence).expect("coverage serializes").as_bytes()).to_hex().to_string(),
                producer_versions: None,
                coverage_evidence: json!(coverage_evidence),
                read_as: None,
                request: request.request.clone(),
                started_at: request.started_at,
                ended_at: request.ended_at,
                recipe: recipe.clone(),
                tables: result.tables,
                findings: json!(result.findings),
                coverage: json!(p.coverage),
            },
            StoredProducts::NAME,
            parents.iter().copied(),
        )?);
        for (index, finding) in result.findings.into_iter().enumerate() {
            outputs.push(derived(
                &Finding {
                    producer_versions: None,
                    read_as: None,
                    request: request.request.clone(),
                    index: index as u64,
                    started_at: request.started_at,
                    finding: json!(finding),
                },
                StoredProducts::NAME,
                parents.iter().copied(),
            )?);
        }
    }
    let mut wait = None;
    if request.operation == "brief" {
        let day_start = settings.time_settings.day_start(to)?;
        let day_end = settings.time_settings.day_end(to)?;
        observations.retain(|(_, row)| coverage_overlaps(row, day_start, day_end));
        let today = panel(request, &settings, &parents, &observations, to, to)?;
        if env.now < day_end {
            let mut pending = sinex_derivations::Wait::on(request);
            pending.schedule(day_end);
            wait = Some(pending);
        }
        let mut sections = super::brief::sections(&today, &p, &settings, to, wait.is_some())?;
        for finding in sections
            .iter_mut()
            .flat_map(|section| &mut section.findings)
        {
            if finding.evidence.is_empty() {
                finding.evidence = parent_citations.clone();
            }
        }
        for (index, finding) in sections
            .iter()
            .flat_map(|section| &section.findings)
            .enumerate()
        {
            outputs.push(derived(
                &Finding {
                    producer_versions: None,
                    read_as: None,
                    request: request.request.clone(),
                    index: index as u64,
                    started_at: request.started_at,
                    finding: json!(finding),
                },
                StoredProducts::NAME,
                parents.iter().copied(),
            )?);
        }
        outputs.push(derived(&ContextPack { evaluated_at: Some(env.now), day_setting: Some(settings.label()), producer_versions: None, read_as: None,
            analysis: Some(json!({"request": request.request, "day": request.to, "sections": sections, "panel": {"cells": today.cells, "coverage": today.coverage}, "coverage_evidence": coverage_evidence})),
            pack: format!("query:{}", request.request), episode: String::new(), at: request.started_at,
            stated_goal: None, trail: vec![], last_edit: None, last_edit_path: None, open_failures: vec![],
            coverage: parents.iter().filter(|e| e.event_type == "source.coverage").map(|e| format!("sinex:ev/{}", e.id)).collect::<std::collections::BTreeSet<_>>().into_iter().collect(), profile: "analysis/v1".into(),
        }, StoredProducts::NAME, parents.iter().copied())?);
    }
    Ok(Computed {
        outputs,
        wait,
        error: None,
    })
}

#[cfg(test)]
mod tests;
