//! The shipped recipes over a panel's cells:
//!
//! - `correlations`: the declared family over the tracked metrics, with
//!   Benjamini-Hochberg q-values;
//! - `trends`: Mann-Kendall trend and change points per tracked metric;
//! - `deviations`: each day against its own prior-only robust baseline.
//!
//! The daemon's stored answers and applications outside it run this one
//! computation, so the same figures and coverage give the same answer.
use crate::finding::{self, Caveat, Finding, Template};
use crate::methods::correlation::family;
use crate::methods::fdr::bh_qvalues;
use crate::methods::{self, MethodError, MethodInput, Point};
use crate::{Eligibility, PanelCell};
use serde_json::{Value, json};
use sinex_derivations::figures::{METRICS, Metric};

/// A shipped recipe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recipe {
    Correlations,
    Trends,
    Deviations,
}

#[derive(Debug, thiserror::Error)]
#[error("no recipe {0}; recipes: correlations, trends, deviations")]
pub struct UnknownRecipe(String);

impl std::str::FromStr for Recipe {
    type Err = UnknownRecipe;

    fn from_str(name: &str) -> Result<Self, UnknownRecipe> {
        Self::ALL
            .into_iter()
            .find(|r| r.id() == name)
            .ok_or_else(|| UnknownRecipe(name.to_owned()))
    }
}

impl Recipe {
    pub const ALL: [Recipe; 3] = [Recipe::Correlations, Recipe::Trends, Recipe::Deviations];

    pub fn version(self) -> u32 {
        1
    }

    pub fn methods(self) -> &'static [&'static str] {
        match self {
            Recipe::Correlations => &["lagged_correlation"],
            Recipe::Trends => &["trend", "change_points"],
            Recipe::Deviations => &["anomaly"],
        }
    }

    pub fn id(self) -> &'static str {
        match self {
            Recipe::Correlations => "correlations",
            Recipe::Trends => "trends",
            Recipe::Deviations => "deviations",
        }
    }
}

/// What each method estimated or why it refused, and the findings worth
/// reading.
#[derive(Clone, Debug)]
pub struct Evaluation {
    pub tables: Value,
    pub findings: Vec<Finding>,
}

/// The metrics the recipes read.
pub fn tracked() -> Vec<&'static Metric> {
    METRICS.iter().filter(|m| m.tracked).collect()
}

/// The tracked metrics' total series, in day order.
pub fn input(cells: &[PanelCell], eligibility: Eligibility) -> MethodInput {
    let mut input = MethodInput {
        eligibility,
        ..Default::default()
    };
    for m in tracked() {
        let series = cells
            .iter()
            .filter(|c| c.metric == m.name && c.dimension.is_empty())
            .map(|c| Point {
                unit: c.unit.label.clone(),
                cell: c.cell.clone(),
            })
            .collect();
        input.series.insert(m.name.to_owned(), series);
    }
    input
}

/// Run `recipe` over a panel's cells.
pub fn evaluate(
    cells: &[PanelCell],
    recipe: Recipe,
    eligibility: Eligibility,
) -> Result<Evaluation, MethodError> {
    let input = input(cells, eligibility);
    let names: Vec<&str> = tracked().iter().map(|m| m.name).collect();
    let (tables, findings) = match recipe {
        Recipe::Correlations => correlations(&input, &family(&names))?,
        Recipe::Trends => trends(&input, &names)?,
        Recipe::Deviations => deviations(&input, &names)?,
    };
    Ok(Evaluation { tables, findings })
}

type Outputs = Result<(Value, Vec<Finding>), MethodError>;

fn method_row(r: &Result<methods::MethodResult, methods::NotEstimable>) -> Value {
    match r {
        Ok(m) => {
            json!({"status": "estimated", "method": m.method, "version": m.version, "output": m.output, "n": m.n,
                        "n_excluded": m.n_excluded, "diagnostics": m.diagnostics, "estimand": m.estimand})
        }
        Err(e) => {
            json!({"status": "not_estimable", "reason": e.reason, "n": e.n, "n_excluded": e.n_excluded})
        }
    }
}

fn run_method(
    id: &str,
    params: Value,
    input: &MethodInput,
) -> Result<Result<methods::MethodResult, methods::NotEstimable>, MethodError> {
    methods::run(id, &params, input)
}

pub fn correlations(input: &MethodInput, family: &[(&str, &str, i32)]) -> Outputs {
    let results: Vec<_> = family
        .iter()
        .map(|(x, y, lag)| {
            run_method(
                "lagged_correlation",
                json!({"x": x, "y": y, "lag": lag}),
                input,
            )
        })
        .collect::<Result<_, _>>()?;
    let p: Vec<Option<f64>> = results
        .iter()
        .map(|r| r.as_ref().ok().and_then(|m| m.output["p"].as_f64()))
        .collect();
    let q = bh_qvalues(&p);
    let mut findings = Vec::new();
    let mut rows = Vec::new();
    for ((cell, r), q) in family.iter().zip(&results).zip(&q) {
        let mut row = method_row(r);
        row["cell"] = json!(cell);
        row["q"] = json!(q);
        rows.push(row);
        if let (Ok(m), Some(q)) = (r, q)
            && *q <= 0.1
            && let Some(f) = finding::from_correlation(m, Some(*q), family.len())
        {
            findings.push(f);
        }
    }
    Ok((
        json!({"family_size": family.len(), "cells": rows}),
        findings,
    ))
}

fn trends(input: &MethodInput, metrics: &[&str]) -> Outputs {
    let mut rows = Vec::new();
    let mut findings = Vec::new();
    for m in metrics {
        let t = run_method("trend", json!({"metric": m}), input)?;
        let c = run_method("change_points", json!({"metric": m}), input)?;
        if let Ok(r) = &t
            && let (Some(slope), Some(p)) = (
                r.output["sen_slope_per_unit"].as_f64(),
                r.output["p"].as_f64(),
            )
            && p < 0.05
        {
            findings.push(statistic(Template::Trend {
                metric: (*m).to_owned(),
                slope_per_unit: slope,
                p,
                from: r.output["first_unit"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                to: r.output["last_unit"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                units: r.n,
            }));
        }
        if let Ok(r) = &c {
            for cp in r.output["change_points"].as_array().into_iter().flatten() {
                findings.push(statistic(Template::LevelShift {
                    metric: (*m).to_owned(),
                    boundary: cp["unit"].as_str().unwrap_or_default().to_owned(),
                    before: cp["before_mean"].as_f64().unwrap_or(f64::NAN),
                    after: cp["after_mean"].as_f64().unwrap_or(f64::NAN),
                    method: "binary segmentation, BIC".into(),
                }));
            }
        }
        rows.push(json!({"metric": m, "trend": method_row(&t), "change_points": method_row(&c)}));
    }
    Ok((json!({"metrics": rows}), findings))
}

pub fn deviations(input: &MethodInput, metrics: &[&str]) -> Outputs {
    let mut rows = Vec::new();
    let mut findings = Vec::new();
    for m in metrics {
        let r = run_method("anomaly", json!({"metric": m}), input)?;
        if let Ok(res) = &r {
            for u in res.output["units"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|u| u["flagged"] == true)
            {
                findings.push(statistic(Template::Deviation {
                    metric: (*m).to_owned(),
                    unit: u["unit"].as_str().unwrap_or_default().to_owned(),
                    value: u["value"].as_f64().unwrap_or(f64::NAN),
                    median: u["median"].as_f64().unwrap_or(f64::NAN),
                    distance: u["distance"].as_f64().unwrap_or(f64::NAN),
                }));
            }
        }
        rows.push(json!({"metric": m, "anomaly": method_row(&r)}));
    }
    Ok((json!({"metrics": rows}), findings))
}

fn statistic(template: Template) -> Finding {
    Finding {
        template,
        caveats: vec![Caveat::Exploratory],
        evidence: Vec::new(),
    }
}
