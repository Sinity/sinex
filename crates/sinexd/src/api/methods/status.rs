//! Status reads source states and the recent progress of every consumer.
use super::*;
use command_surface::Verdict;
use sinex_model::event_types::telemetry::SinexTelemetry;
use sinex_store::telemetry::{
    DIRTY_KEYS, REFUSED_WORK, Sample, WAITING_INPUTS, WAITING_INPUTS_AT_LEAST, WAITING_KEYS,
};
use std::collections::BTreeMap;
use std::time::Duration;

// Fifteen minutes smooths a consumer's rate over several regular samples.
pub(crate) const HISTORY_WINDOW: Duration = Duration::from_secs(15 * 60);
// Five minutes of unchanged samples distinguishes a stall from one slow pass.
const STALL_WINDOW: Duration = Duration::from_secs(5 * 60);

pub(crate) fn status_fields(
    samples: &[Sample],
    sources: &[Value],
    context: &Context,
) -> Result<Value> {
    let mut groups: BTreeMap<(&str, &str), Vec<&Sample>> = BTreeMap::new();
    for sample in samples {
        if matches!(
            sample.component.as_str(),
            "publisher" | "search index" | "derivation"
        ) {
            let name = if sample.component == "publisher" {
                ""
            } else {
                &sample.name
            };
            groups
                .entry((&sample.component, name))
                .or_default()
                .push(sample);
        }
    }
    let mut consumers = Vec::new();
    let mut reasons = Vec::new();
    let mut measured_progress = false;
    for ((component, name), mut samples) in groups {
        let name = if name.is_empty() {
            component.to_owned()
        } else {
            format!("{component} {name}")
        };
        samples.sort_by_key(|sample| sample.sampled_at);
        let latest = *samples.last().expect("nonempty group");
        let backlog_measure = if component == "derivation" {
            WAITING_INPUTS
        } else {
            "behind"
        };
        let has_position = |sample: &&Sample| {
            sample.measures.contains_key("position")
                && sample.measures.contains_key(backlog_measure)
        };
        // A new publisher stream or a paused derivation breaks the
        // series. An unscoped publisher has no confirmed checkpoint.
        if component == "search index" {
            samples.retain(has_position);
        } else if let Some(end) = samples.iter().rposition(|sample| {
            !has_position(sample)
                || (component == "publisher"
                    && (latest.name.is_empty() || sample.name != latest.name))
        }) {
            samples.drain(..=end);
        }
        measured_progress |= !samples.is_empty();
        let mut consumer = progress(&name, &samples, backlog_measure, context, &mut reasons)?;
        if component == "derivation" {
            // Never fill in a missing reading from a previous run.
            consumer["sampled_at"] = json!(latest.sampled_at);
            for measure in [DIRTY_KEYS, WAITING_KEYS, REFUSED_WORK] {
                consumer[measure] = json!(latest.measures.get(measure).map(|value| *value as i64));
            }
            // A paused or keyed derivation has no commit cursor in its
            // sample. With no dirty key it owes nothing it could be measured
            // on: idle, not an unknown that would hold the verdict.
            if consumer["state"] == "unknown"
                && !latest.measures.contains_key("position")
                && latest.measures.get(DIRTY_KEYS) == Some(&0.0)
            {
                consumer["state"] = json!("idle");
            }
        }
        consumers.push(consumer);
    }
    let mut source_states: BTreeMap<&str, usize> = BTreeMap::new();
    for source in sources {
        if let Some(state) = source["state"].as_str() {
            *source_states.entry(state).or_default() += 1;
            if state == "stalled" {
                reasons.push(format!(
                    "{}: {}",
                    source["binding"].as_str().unwrap_or("source"),
                    source["reason"].as_str().unwrap_or("stalled")
                ));
            }
        }
    }
    // Unmeasured progress is not evidence of health: the verdict names
    // the consumers whose state could not be established.
    let unmeasured: Vec<&str> = consumers
        .iter()
        .filter(|consumer| consumer["state"] == "unknown")
        .filter_map(|consumer| consumer["name"].as_str())
        .collect();
    let unmeasured_reason = (!unmeasured.is_empty()).then(|| {
        format!(
            "{} of {} consumers have unmeasured progress: {}",
            unmeasured.len(),
            consumers.len(),
            unmeasured.join(", ")
        )
    });
    let verdict = if let Some(reason) = reasons.first() {
        Verdict::Degraded {
            reason: reason.clone(),
        }
    } else if let Some(reason) = &unmeasured_reason {
        Verdict::Unknown {
            reason: reason.clone(),
        }
    } else if !measured_progress {
        Verdict::Unknown {
            reason: "no consumer position samples in the last 15 minutes".to_owned(),
        }
    } else {
        Verdict::Healthy
    };
    reasons.extend(unmeasured_reason);
    Ok(
        json!({ "verdict": verdict, "reasons": reasons, "consumers": consumers,
        "sources": sources, "source_states": source_states }),
    )
}

fn progress(
    name: &str,
    samples: &[&Sample],
    backlog_measure: &str,
    context: &Context,
    reasons: &mut Vec<String>,
) -> Result<Value> {
    if samples.is_empty() {
        return Ok(
            json!({ "name": name, "position": null, "behind": null, "behind_at_least": false,
            "rate": null, "estimate_seconds": null, "last_advanced": null, "state": "unknown" }),
        );
    }
    let first = samples[0];
    let last = samples[samples.len() - 1];
    let position = last.measures["position"] as i64;
    let behind = last.measures[backlog_measure] as i64;
    let elapsed = (last.sampled_at.unix_ns() - first.sampled_at.unix_ns()) as f64 / 1e9;
    let rate =
        (elapsed > 0.0).then(|| (last.measures["position"] - first.measures["position"]) / elapsed);
    // A capped count is a lower bound: the newest says only that at least
    // that much remains, and the difference between two bounds is no
    // measured gain.
    let lower_bound = |sample: &Sample| sample.measures.contains_key(WAITING_INPUTS_AT_LEAST);
    let behind_at_least = lower_bound(last);
    let first_bounded = lower_bound(first);
    let gain = first.measures[backlog_measure] - last.measures[backlog_measure];
    let estimate_seconds = if behind == 0 {
        Some(0.0)
    } else if first_bounded || behind_at_least {
        None
    } else if elapsed > 0.0 && gain > 0.0 {
        Some(behind as f64 * elapsed / gain)
    } else {
        None
    };
    let last_advanced = samples
        .windows(2)
        .rev()
        .find(|pair| pair[1].measures["position"] > pair[0].measures["position"])
        .map(|pair| pair[1].sampled_at);
    let cutoff = context.now.as_nanosecond() - STALL_WINDOW.as_nanos() as i128;
    let stalled_since = samples
        .iter()
        .enumerate()
        .rev()
        .take_while(|(_, sample)| {
            sample.measures["position"] == last.measures["position"]
                && sample.measures[backlog_measure] > 0.0
        })
        .last()
        .filter(|(index, sample)| {
            samples.len() - *index >= 3 && sample.sampled_at.unix_ns() <= cutoff
        })
        .map(|(_, sample)| sample.sampled_at);
    // An idle consumer is measured by one sample: nothing remains.
    let state = if behind == 0 {
        "current"
    } else if samples.len() < 2 {
        "unknown"
    } else if stalled_since.is_some() {
        "stalled"
    } else {
        let advanced = position > first.measures["position"] as i64;
        match (first_bounded, behind_at_least) {
            // At least the cap remained, now provably fewer.
            (true, false) => "catching_up",
            // Fewer than the cap remained, now at least the cap.
            (false, true) if advanced => "falling_behind",
            // Both bounds: advancing is all that can be shown.
            (true, true) if advanced => "progressing",
            (false, false) if gain > 0.0 => "catching_up",
            (false, false) if advanced => "falling_behind",
            _ => "unknown",
        }
    };
    let behind_text = if behind_at_least {
        format!("at least {}", grouped_number(behind))
    } else {
        grouped_number(behind)
    };
    if let Some(since) = stalled_since.filter(|_| state == "stalled") {
        reasons.push(format!(
            "{name}: {behind_text} behind, not advanced since {}",
            json!(since).as_str().unwrap_or_default()
        ));
    } else if state == "falling_behind" {
        reasons.push(format!(
            "{name}: {behind_text} behind, falling behind while advancing"
        ));
    }
    Ok(
        json!({ "name": name, "position": position, "behind": behind,
        "behind_at_least": behind_at_least, "rate": rate, "estimate_seconds": estimate_seconds, "last_advanced": last_advanced, "state": state }),
    )
}

/// The existing bytes of newly found inputs that wait for acceptance,
/// largest first: whether each binding follows what is written from now on,
/// and if not, why.
pub(crate) async fn waiting_histories(conn: &mut sqlx::PgConnection) -> Result<Vec<Value>> {
    Ok(sinex_store::waiting_histories::all(conn)
        .await?
        .into_iter()
        .map(|waiting| {
            json!({
                "binding": waiting.binding,
                "source": waiting.source,
                "input": waiting.input,
                "existing_bytes": waiting.existing_bytes,
                "following": waiting.follow_from.is_some(),
                "reason": waiting.reason,
                "found_at": waiting.found_at,
            })
        })
        .collect())
}

fn grouped_number(number: i64) -> String {
    let text = number.to_string();
    let digits = text.trim_start_matches('-');
    let mut out = if number < 0 {
        "-".to_owned()
    } else {
        String::new()
    };
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

impl Api {
    pub(super) async fn status(&self, caller: &Caller) -> Result<Value> {
        let context = self.context();
        let mut conn = self.acquire(caller).await?;
        let row = sinex_store::diagnostics::positions(&mut conn).await?;
        let open_backup_holds = sinex_store::backup::open_summary(&mut conn).await?;
        let telemetry =
            sinex_store::telemetry::recent(&mut conn, SinexTelemetry::EVENT_TYPE, HISTORY_WINDOW)
                .await?;
        let refusals = sinex_store::diagnostics::ingress_refusals(&mut conn).await?;
        let producer_errors = sinex_store::diagnostics::producer_errors(&mut conn).await?;
        let derivation_refusals = sinex_store::diagnostics::derivation_refusals(&mut conn).await?;
        let selected = sinex_store::registry::selected_derivations(&mut conn).await?;
        let time_settings =
            sinex_model::time_settings::TimeSettings::from_parts(self.zone.clone(), self.day_start);
        let mut available: Vec<(String, u32, sinex_model::DerivationHistory)> = self
            .derivations
            .keyed
            .iter()
            .map(|d| {
                (
                    d.name().to_owned(),
                    d.version_for(&time_settings),
                    d.history_policy(),
                )
            })
            .collect();
        available.extend(
            self.derivations
                .per_event
                .iter()
                .map(|d| (d.name().to_owned(), d.version(), d.history_policy())),
        );
        let build = crate::build_identity::current()?;
        let names: Vec<_> = available.iter().map(|(name, _, _)| name.clone()).collect();
        let versions: Vec<_> = available
            .iter()
            .map(|(_, version, _)| i64::from(*version))
            .collect();
        let comparisons =
            sinex_store::registry::latest_comparisons(&mut conn, &names, &versions, build).await?;
        let producer_versions: Vec<_> = available.into_iter().map(|(name, version, history)| {
            let current = selected
                .iter()
                .find(|(selected_name, _)| selected_name == &name)
                .map(|(_, version)| *version);
            let compared = comparisons.iter().find(|(producer,..)| producer == &name);
            // The selection is the version: a build that declares the
            // selected version runs it, whichever build selected it.
            let state = match current {
                Some(selected) if selected == i64::from(version) => "selected",
                Some(_) => "pending_history_switch",
                None => "never_run",
            };
            json!({"name": name, "selected_version": current, "available_version": version, "state": state,
                "history": history, "build": build, "last_comparison": compared.map(|(_,id,made_at,keys,changed,complete)| json!({"id":id,"made_at":made_at,"keys":keys,"changed":changed,"complete":complete}))})
        }).collect();
        let rule_rows = sinex_store::signals::rule_rows(
            &mut conn,
            sinex_model::event_types::signal::RuleWritten::EVENT_TYPE,
            row.commit_seq,
        )
        .await?;
        // Ambiguity per fusion family: pairs awaiting a decision, decided
        // pairs, and fused records chosen among several candidates.
        let fusion_families: Vec<(String, String)> = sinex_derivations::fusion::families()
            .iter()
            .map(|f| (f.name.to_owned(), f.output.to_owned()))
            .collect();
        let fusion =
            sinex_store::diagnostics::fusion_ambiguity(&mut conn, &fusion_families).await?;
        let watches = json!({"configured":self.source_config.signals.is_some(),"rules":rule_rows.into_iter().map(|(id,payload)|json!({"citation":format!("sinex:ev/{id}"),"rule":payload})).collect::<Vec<_>>()});
        let sources = sinex_store::query::source_rows(&mut conn, &context).await?;
        let waiting_histories = waiting_histories(&mut conn).await?;
        drop(conn);
        let mut result = status_fields(&telemetry, &sources, &context)?;
        let failures = self.source_status.lock().unwrap().failures.clone();
        let read_failures: Vec<_> = failures
            .iter()
            .map(|(binding, failure)| {
                json!({"binding": binding, "error": failure.error, "since": failure.since})
            })
            .collect();
        let details = json!({
           "commit_seq": row.commit_seq,
           "schema_version": row.schema_version,
           "failures_24h": row.failures_24h,
           // Inputs that cannot be read admit no records, so no record failure
           // counts them; each binding failing now is listed here instead.
           "read_failures": read_failures,
           "ingress_refusals_24h": refusals,
           "producer_errors": producer_errors,
           "derivation_refusals": derivation_refusals,
           "writer": self.writer.is_some(),
           "backup_holds": { "open":open_backup_holds.0,"oldest":open_backup_holds.1 },
           "zone": self.context().zone_name(),
           "day_start": self.day_start.to_string(),
           "producer_versions": producer_versions,
           "watches":watches,
           "fusion":fusion,
           "waiting_histories": waiting_histories,
        });
        result
            .as_object_mut()
            .expect("status object")
            .extend(details.as_object().expect("status details").clone());
        Ok(result)
    }
}
