//! The analysis commands.
use super::*;
use crate::{Error, Result};

use crate::analysis;
use sinex_analysis::Recipe;
use sinex_derivations::figures::{Calculation, METRICS};

impl Api {
    pub(super) fn analysis_catalog(&self) -> Value {
        let metrics: Vec<Value> = METRICS
                .iter()
                .map(|m| {
                    let counts: Vec<Value> = m
                        .kinds()
                        .iter()
                        .map(|k| {
                            let only: serde_json::Map<String, Value> = k
                                .equal
                                .iter()
                                .map(|(f, v)| ((*f).to_owned(), v.clone()))
                                .collect();
                            json!({"event_type": k.event_type, "only": only})
                        })
                        .collect();
                    let calculation = match m.calculation {
                        Calculation::Count => "count",
                        Calculation::Seconds { .. } => "seconds",
                        Calculation::Ratio { .. } => "ratio",
                    };
                    json!({"id": m.name, "description": m.description, "counts": counts,
                           "calculation": calculation, "sources": m.sources, "dimensions": m.dimensions,
                           "tracked": m.tracked})
                })
                .collect();
        let methods: Vec<Value> = sinex_analysis::methods::catalog()
            .into_iter()
            .map(|(id, version, summary)| json!({"id": id, "version": version, "summary": summary}))
            .collect();
        let recipes: Vec<&str> = Recipe::ALL.iter().map(|r| r.id()).collect();

        json!({"metrics": metrics, "methods": methods, "recipes": recipes})
    }

    fn analysis_settings(&self) -> (Context, analysis::Settings) {
        let ctx = self.context();
        let time_settings =
            sinex_model::time_settings::TimeSettings::from_parts(ctx.zone.clone(), ctx.day_start);

        (ctx, analysis::Settings { time_settings })
    }

    pub(super) async fn analysis_run(
        &self,
        caller: &Caller,
        domain::AnalysisRun {
            recipe,
            first,
            last,
            partial,
        }: domain::AnalysisRun,
    ) -> Result<Value> {
        let (ctx, settings) = self.analysis_settings();
        let mut conn = self.acquire(caller).await?;
        let recipe = recipe.parse::<Recipe>()?;
        let min_observed_fraction = partial
            .map(|p| {
                Some(p).filter(|f| (0.0..=1.0).contains(f)).ok_or_else(|| {
                    Error::bad_request(format!("partial {p} is not a fraction from 0 to 1"))
                })
            })
            .transpose()?;
        let eligibility = sinex_analysis::Eligibility {
            min_observed_fraction,
            admit_recorded: false,
        };
        let question = analysis::question(
            &mut conn,
            &ctx,
            &settings,
            "recipe",
            Some(recipe.id()),
            &sinex_analysis::recipes::tracked(),
            analysis::parse_day(&first)?,
            analysis::parse_day(&last)?,
            eligibility,
        )
        .await?;
        let request = analysis::materialize(
            &mut conn,
            self.writer.as_ref().ok_or_else(Error::no_writer)?,
            &self.blobs,
            question,
            caller.actor,
            &self.host,
        )
        .await?;
        let run = analysis::answer(&mut conn, &request).await?;
        Ok(json!({
            "recipe": recipe.id(), "as_of": run.as_of, "day_setting": settings.label(),
            "tables": run.tables, "definition": run.definition, "producer_versions": run.producer_versions, "citation": run.citation,
            "findings": run.findings.iter().map(|f| json!({"text": f.markdown(), "finding": f})).collect::<Vec<_>>(),
        }))
    }

    pub(super) async fn analysis_panel(
        &self,
        caller: &Caller,
        domain::AnalysisPanel {
            first,
            last,
            metric,
            by,
        }: domain::AnalysisPanel,
    ) -> Result<Value> {
        let (ctx, settings) = self.analysis_settings();
        let mut conn = self.acquire(caller).await?;
        let metrics = metrics(&metric.unwrap_or_default())?;
        let question = analysis::question(
            &mut conn,
            &ctx,
            &settings,
            "panel",
            None,
            &metrics,
            analysis::parse_day(&first)?,
            analysis::parse_day(&last)?,
            Default::default(),
        )
        .await?;
        let request = analysis::materialize(
            &mut conn,
            self.writer.as_ref().ok_or_else(Error::no_writer)?,
            &self.blobs,
            question,
            caller.actor,
            &self.host,
        )
        .await?;
        let p = analysis::panel(&mut conn, &request).await?;
        Ok(json!({
            "text": analysis::table(&p, &metrics, by.as_deref()),
            "as_of": p.as_of, "day_setting": settings.label(),
            "coverage": p.coverage, "coverage_evidence": p.coverage_observations, "cells": p.cells, "producer_versions": p.producer_versions, "citation": p.citation,
        }))
    }

    pub(super) async fn analysis_why(
        &self,
        caller: &Caller,
        domain::AnalysisWhy { metric, day }: domain::AnalysisWhy,
    ) -> Result<Value> {
        let (ctx, settings) = self.analysis_settings();
        let mut conn = self.acquire(caller).await?;
        let metric = metrics(&[metric])?[0];
        let day = analysis::parse_day(&day)?;
        let question = analysis::question(
            &mut conn,
            &ctx,
            &settings,
            "panel",
            None,
            &[metric],
            day,
            day,
            Default::default(),
        )
        .await?;
        let request = analysis::materialize(
            &mut conn,
            self.writer.as_ref().ok_or_else(Error::no_writer)?,
            &self.blobs,
            question,
            caller.actor,
            &self.host,
        )
        .await?;
        let text = analysis::why_not(&mut conn, &request, &settings, metric, day).await?;
        Ok(json!({ "text": text }))
    }

    pub(super) async fn brief(
        &self,
        caller: &Caller,
        domain::Brief { day, bytes }: domain::Brief,
    ) -> Result<Value> {
        let (ctx, settings) = self.analysis_settings();
        let mut conn = self.acquire(caller).await?;
        let budget = bytes.map_or(4000, |b| usize::try_from(b).unwrap_or(usize::MAX));
        if let Some(reference) = day
            .as_deref()
            .filter(|value| value.starts_with("sinex:ev/") || value.starts_with("query:"))
        {
            let (p, citation) = analysis::render_pack(&mut conn, reference, budget).await?;
            return Ok(json!({"text": p.markdown, "context_pack": citation, "presentation": p}));
        }
        let day = match day {
            Some(d) => analysis::parse_day(&d)?,
            None => ctx.logical_date(ctx.now),
        };
        let from = analysis::history_start(day)?;
        let all_metrics: Vec<_> = METRICS.iter().collect();
        let question = analysis::question(
            &mut conn,
            &ctx,
            &settings,
            "brief",
            None,
            &all_metrics,
            from,
            day,
            Default::default(),
        )
        .await?;
        let pack_request = analysis::materialize(
            &mut conn,
            self.writer.as_ref().ok_or_else(Error::no_writer)?,
            &self.blobs,
            question,
            caller.actor,
            &self.host,
        )
        .await?;
        let (p, citation) =
            analysis::render_pack(&mut conn, &format!("query:{pack_request}"), budget).await?;
        Ok(json!({"text": p.markdown, "context_pack": citation, "presentation": p}))
    }
}

/// The metrics named by `names`, or every metric when none is named.
fn metrics(names: &[String]) -> Result<Vec<&'static sinex_derivations::figures::Metric>> {
    use sinex_derivations::figures::{METRICS, metric};
    if names.is_empty() {
        return Ok(METRICS.iter().collect());
    }
    names
        .iter()
        .map(|name| {
            metric(name).ok_or_else(|| {
                let known: Vec<String> = METRICS.iter().map(|m| m.name.to_owned()).collect();
                command_surface::Failure::new(
                    command_surface::FailureKind::BadValue,
                    format!("no metric {name}"),
                )
                .with_candidates(known)
                .into()
            })
        })
        .collect()
}
