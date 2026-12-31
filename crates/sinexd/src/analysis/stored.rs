//! Questions are admitted once; this keyed derivation maintains their complete
//! answer set as figures and source observations change.
use super::{Settings, panel::Panel};
use crate::{Error, Result};
use serde_json::json;
use sinex_analysis::Eligibility;
use sinex_analysis::panel::{self, CitedFigure, coverage_overlaps};
use sinex_analysis::recipes::{self, Recipe};
use sinex_derivations::derived_event::derived;
use sinex_derivations::figures::{METRICS, Metric};
use sinex_derivations::{Computed, Env, KeyView, Keyed};
use sinex_model::Event;
use sinex_model::derivation::{InputQuery, Kind};
use sinex_model::event_types::MetricFigure;
use sinex_model::event_types::analysis::*;
use sinex_model::event_types::coverage::SourceCoverage;
use sinex_model::event_types::work::ContextPack;
use sinex_model::time_settings::TimeSettings;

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
            nested: Vec::new(),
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
                    nested: Vec::new(),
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
                nested: Vec::new(),
                event_type: "source.coverage".into(),
                equal: vec![("observed_source".into(), json!(source))],
            });
        }
        // Reader observations can arrive long after the historical records
        // they describe. Their acquisition time cannot clip a record window.
        Some(InputQuery::all(kinds))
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
    let time_settings = TimeSettings::from_parts(zone, start)?;
    Ok(Settings { time_settings })
}

fn panel(
    request: &AnalysisRequest,
    settings: &Settings,
    inputs: &[&Event],
    observations: &[(&Event, SourceCoverage)],
    from: jiff::civil::Date,
    to: jiff::civil::Date,
) -> Result<Panel> {
    let figures: Vec<_> = inputs
        .iter()
        .filter_map(|event| {
            Some(CitedFigure {
                figure: event.payload_as::<MetricFigure>()?,
                citation: format!("sinex:ev/{}", event.id),
            })
        })
        .collect();
    let coverage = panel::coverage_rows(observations.iter().map(|(_, row)| row));
    let (units, cells) = panel::assemble(
        &settings.time_settings,
        from,
        to,
        &metrics(request),
        &figures,
        &coverage,
    )?;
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
        let definition: Recipe = recipe.parse()?;
        let mut result = recipes::evaluate(
            &p.cells,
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
            let mut pending = sinex_derivations::Wait::default();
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
