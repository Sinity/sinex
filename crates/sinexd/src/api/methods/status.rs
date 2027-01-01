//! Status reads source states and the recent progress of every consumer.
use super::*;
use command_surface::Verdict;
use sinex_model::event_types::telemetry::SinexTelemetry;
use sinex_model::{DbCheck, SourceState};
use sinex_store::telemetry::{
    DIRTY_KEYS, OLDEST_DIRTY, PENDING_RECOMPUTES, REFUSED_WORK, Sample, WAITING_INPUTS,
    WAITING_INPUTS_AT_LEAST, WAITING_KEYS,
};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

// Twenty minutes smooths a consumer's rate over several regular samples and
// holds a writer sample older than the keyed stall age.
pub(crate) const HISTORY_WINDOW: Duration = Duration::from_secs(20 * 60);
// A dirty mark older than this, while its derivation runs, is a stall.
const KEYED_STALL_AGE: Duration = Duration::from_secs(15 * 60);
// Five minutes of unchanged samples distinguishes a stall from one slow pass.
const STALL_WINDOW: Duration = Duration::from_secs(5 * 60);

// Falling behind is backlog growth that throughput does not cover: growth
// across at least `RISING_SAMPLES` consecutive samples, and net growth over the
// window above this share of how far the cursor advanced. The floor ignores
// growth of a few entries between commit bursts.
const RISING_SAMPLES: usize = 3;
const FALLING_SHARE: f64 = 0.1;
const FALLING_FLOOR: f64 = 10.0;

/// One current problem. Problems that `degrades` decide the verdict; the
/// others are listed in `reasons` without making the system unhealthy.
pub(crate) struct Problem {
    pub reason: String,
    pub degrades: bool,
}

impl Problem {
    fn degraded(reason: String) -> Self {
        Self {
            reason,
            degrades: true,
        }
    }
    fn noted(reason: String) -> Self {
        Self {
            reason,
            degrades: false,
        }
    }
}

pub(crate) fn status_fields(
    samples: &[Sample],
    sources: &[Value],
    context: &Context,
    turned_off: &BTreeSet<String>,
    problems: Vec<Problem>,
) -> Result<Value> {
    let mut groups: BTreeMap<(&str, &str), Vec<&Sample>> = BTreeMap::new();
    let mut writer: Vec<&Sample> = samples
        .iter()
        .filter(|sample| sample.component == "writer")
        .collect();
    writer.sort_by_key(|sample| sample.sampled_at);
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
    let mut degrading = Vec::new();
    let mut measured_progress = false;
    for ((component, short_name), mut samples) in groups {
        let name = if short_name.is_empty() {
            component.to_owned()
        } else {
            format!("{component} {short_name}")
        };
        samples.sort_by_key(|sample| sample.sampled_at);
        let latest = *samples.last().expect("nonempty group");
        if component == "derivation" && turned_off.contains(short_name) {
            // A derivation the configuration turns off holds its keys until
            // it runs again. That is the configured state, not a problem.
            let count = |measure| latest.measures.get(measure).map(|value| *value as i64);
            consumers.push(json!({
                "name": name, "position": null, "behind": null, "rate": null,
                "advance_rate": null, "estimate_seconds": null, "last_advanced": null,
                "state": "off", "sampled_at": latest.sampled_at,
                "dirty_keys": count(DIRTY_KEYS), "waiting_keys": count(WAITING_KEYS),
                "refused_work": count(REFUSED_WORK),
                "held_keys": count(DIRTY_KEYS).unwrap_or(0) + count(WAITING_KEYS).unwrap_or(0),
            }));
            continue;
        }
        let history = samples.clone();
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
        let mut consumer = progress(&name, &samples, backlog_measure, context, &mut degrading)?;
        if component == "derivation" {
            // Never fill in a missing reading from a previous run.
            consumer["sampled_at"] = json!(latest.sampled_at);
            for measure in [DIRTY_KEYS, WAITING_KEYS, REFUSED_WORK, PENDING_RECOMPUTES] {
                consumer[measure] = json!(latest.measures.get(measure).map(|value| *value as i64));
            }
            if consumer["state"] == "unknown" && !latest.measures.contains_key("position") {
                // A keyed or paused derivation has no commit cursor: its
                // progress is the history of its dirty keys.
                if let Some(state) =
                    keyed_progress(&name, &history, &writer, context, &mut degrading)
                {
                    measured_progress = true;
                    consumer["state"] = json!(state.state);
                    consumer["estimate_seconds"] = json!(state.estimate_seconds);
                }
            }
        }
        consumers.push(consumer);
    }
    let mut source_states: BTreeMap<&str, usize> = BTreeMap::new();
    // Neither state degrades the verdict, but it must not read as healthy
    // without saying what is not being captured. A source this host has no
    // input for is only counted in `source_states`.
    let mut idle: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for source in sources {
        if let Some(state) = source["state"].as_str() {
            *source_states.entry(state).or_default() += 1;
            if let Some(SourceState::Unavailable | SourceState::Waiting) =
                SourceState::from_db(state)
                && source["reason"] != "not_present"
            {
                idle.entry(state)
                    .or_default()
                    .push(source["binding"].as_str().unwrap_or("source"));
            }
            if SourceState::from_db(state) == Some(SourceState::Stalled) {
                degrading.push(format!(
                    "{}: {}",
                    source["binding"].as_str().unwrap_or("source"),
                    source["reason"].as_str().unwrap_or("stalled")
                ));
            }
        }
    }
    let mut noted: Vec<String> = idle
        .into_iter()
        .map(|(state, names)| format!("sources {state}: {}", names.join(", ")))
        .collect();
    for problem in problems {
        if problem.degrades {
            degrading.push(problem.reason);
        } else {
            noted.push(problem.reason);
        }
    }
    // Unmeasured progress is not evidence of health: the verdict names
    // the consumers whose state could not be established.
    let unmeasured: Vec<&str> = consumers
        .iter()
        .filter(|consumer| consumer["state"] == "unknown")
        .filter_map(|consumer| consumer["name"].as_str())
        .collect();
    let measured = consumers
        .iter()
        .filter(|consumer| consumer["state"] != "off")
        .count();
    let unmeasured_reason = (!unmeasured.is_empty()).then(|| {
        format!(
            "{} of {} consumers have unmeasured progress: {}",
            unmeasured.len(),
            measured,
            unmeasured.join(", ")
        )
    });
    let verdict = if let Some(reason) = degrading.first() {
        Verdict::Degraded {
            reason: reason.clone(),
        }
    } else if let Some(reason) = &unmeasured_reason {
        Verdict::Unknown {
            reason: reason.clone(),
        }
    } else if !measured_progress {
        Verdict::Unknown {
            reason: "no consumer position samples in the last 20 minutes".to_owned(),
        }
    } else {
        Verdict::Healthy
    };
    let mut reasons = degrading;
    reasons.extend(unmeasured_reason);
    reasons.extend(noted);
    Ok(
        json!({ "verdict": verdict, "reasons": reasons, "consumers": consumers,
        "sources": sources, "source_states": source_states }),
    )
}

struct KeyedState {
    state: &'static str,
    estimate_seconds: Option<f64>,
}

/// A keyed derivation's state. A dirty count cannot tell keys replaced on
/// every pass from keys never computed, so a stall is dated by the oldest
/// dirty mark: one already committed when a writer sample older than
/// [`KEYED_STALL_AGE`] was taken has waited at least that long. Otherwise the
/// count's trend says whether it is catching up, growing or keeping up.
/// Waiting keys wait for an input that has not arrived, which is not
/// computing lag.
fn keyed_progress(
    name: &str,
    samples: &[&Sample],
    writer: &[&Sample],
    context: &Context,
    reasons: &mut Vec<String>,
) -> Option<KeyedState> {
    let series: Vec<(&Sample, f64)> = samples
        .iter()
        .filter_map(|sample| Some((*sample, *sample.measures.get(DIRTY_KEYS)?)))
        .collect();
    let (first, last) = (series.first()?, series.last()?);
    // A whole-history recompute it still owes has keys it has not marked yet.
    if last.1 == 0.0
        && last
            .0
            .measures
            .get(PENDING_RECOMPUTES)
            .is_some_and(|pending| *pending > 0.0)
    {
        return Some(KeyedState {
            state: "unsettled",
            estimate_seconds: None,
        });
    }
    if last.1 == 0.0 {
        return Some(KeyedState {
            state: "idle",
            estimate_seconds: None,
        });
    }
    let oldest = *last.0.measures.get(OLDEST_DIRTY)?;
    let cutoff = context.now.as_nanosecond() - KEYED_STALL_AGE.as_nanos() as i128;
    let marked_before = writer
        .iter()
        .filter(|sample| sample.sampled_at.unix_ns() <= cutoff)
        .find(|sample| {
            sample
                .measures
                .get("commit_seq")
                .is_some_and(|commit| *commit >= oldest)
        })
        .map(|sample| sample.sampled_at);
    if let Some(before) = marked_before {
        reasons.push(format!(
            "{name}: {} dirty keys, the oldest marked before {}",
            grouped_number(last.1 as i64),
            json!(before).as_str().unwrap_or_default()
        ));
        return Some(KeyedState {
            state: "stalled",
            estimate_seconds: None,
        });
    }
    let gain = first.1 - last.1;
    let elapsed = (last.0.sampled_at.unix_ns() - first.0.sampled_at.unix_ns()) as f64 / 1e9;
    if series.len() < 2 || elapsed <= 0.0 {
        return None;
    }
    Some(if gain > 0.0 {
        KeyedState {
            state: "catching_up",
            estimate_seconds: Some(last.1 * elapsed / gain),
        }
    } else if gain < 0.0 {
        KeyedState {
            state: "growing",
            estimate_seconds: None,
        }
    } else {
        KeyedState {
            state: "keeping_up",
            estimate_seconds: None,
        }
    })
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
            json!({ "name": name, "position": null, "behind": null, "rate": null,
            "behind_at_least": false, "advance_rate": null, "estimate_seconds": null,
            "last_advanced": null, "state": "unknown" }),
        );
    }
    let first = samples[0];
    let last = samples[samples.len() - 1];
    let position = last.measures["position"] as i64;
    let behind = last.measures[backlog_measure] as i64;
    let elapsed = (last.sampled_at.unix_ns() - first.sampled_at.unix_ns()) as f64 / 1e9;
    // `behind` counts commit positions for the publisher and search index
    // but input events for a derivation, so the rate is in the same unit as
    // `behind`: how much of it is worked off per second, net of new work.
    // The cursor's own speed is `advance_rate`, in commit positions.
    // A capped count is a lower bound: the newest says only that at least
    // that much remains, and the difference between two bounds is no
    // measured gain.
    let lower_bound = |sample: &Sample| sample.measures.contains_key(WAITING_INPUTS_AT_LEAST);
    let behind_at_least = lower_bound(last);
    let first_bounded = lower_bound(first);
    let bounded = behind_at_least || first_bounded;
    let gain = first.measures[backlog_measure] - last.measures[backlog_measure];
    let rate = (elapsed > 0.0 && !bounded).then(|| gain / elapsed);
    let advance_rate =
        (elapsed > 0.0).then(|| (last.measures["position"] - first.measures["position"]) / elapsed);
    let estimate_seconds = if behind == 0 {
        Some(0.0)
    } else if bounded {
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
    let advanced = last.measures["position"] - first.measures["position"];
    let rising = samples.len() >= RISING_SAMPLES
        && samples[samples.len() - RISING_SAMPLES..]
            .windows(2)
            .all(|pair| pair[1].measures[backlog_measure] > pair[0].measures[backlog_measure]);
    let falling_behind = rising && -gain > (advanced * FALLING_SHARE).max(FALLING_FLOOR);
    // An idle consumer is measured by one sample: nothing remains.
    let state = if behind == 0 {
        "current"
    } else if samples.len() < 2 {
        "unknown"
    } else if stalled_since.is_some() {
        "stalled"
    } else {
        match (first_bounded, behind_at_least) {
            (false, false) if gain > 0.0 => "catching_up",
            (false, false) if advanced > 0.0 && falling_behind => "falling_behind",
            (false, false) if advanced > 0.0 => "keeping_up",
            // At least the cap remained, now provably fewer.
            (true, false) => "catching_up",
            // Fewer than the cap remained, now at least the cap.
            (false, true) if advanced > 0.0 => "falling_behind",
            // Both bounds: advancing is all that can be shown.
            (true, true) if advanced > 0.0 => "progressing",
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
        "behind_at_least": behind_at_least, "rate": rate, "advance_rate": advance_rate,
        "estimate_seconds": estimate_seconds, "last_advanced": last_advanced, "state": state }),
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

/// The parts of status still being read, reported as the request's progress
/// so a timeout names what it was waiting for.
struct Parts<'a> {
    pending: std::sync::Mutex<Vec<&'static str>>,
    total: u64,
    report: &'a (dyn Fn(String, u64) + Sync),
}

impl<'a> Parts<'a> {
    fn new(parts: &[&'static str], report: &'a (dyn Fn(String, u64) + Sync)) -> Self {
        let parts = Self {
            pending: std::sync::Mutex::new(parts.to_vec()),
            total: parts.len() as u64,
            report,
        };
        parts.report();
        parts
    }
    fn report(&self) {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let done = self.total - pending.len() as u64;
        (self.report)(
            format!(
                "status reads ({done} of {} parts read; waiting for {})",
                self.total,
                pending.join(", ")
            ),
            done,
        );
    }
    fn done(&self, part: &str) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|pending| *pending != part);
        self.report();
    }
}

/// How old the newest committed sample may be before status says the
/// samples no longer describe the present: three missed sampling turns.
const STALE_SAMPLES: Duration = Duration::from_secs(3 * crate::telemetry::EVERY.as_secs());

impl Api {
    /// Every part reads on its own pooled connection at once, so status
    /// costs its slowest part rather than the sum of all of them. A `brief`
    /// report leaves out the parts that neither the verdict nor its reasons
    /// use, and equals the same fields of the full one.
    pub(super) async fn status(
        &self,
        caller: &Caller,
        brief: bool,
        report: &(dyn Fn(String, u64) + Sync),
    ) -> Result<Value> {
        let context = self.context();
        let sampler = self.sampler.get();
        let mut names = vec![
            "positions",
            "telemetry",
            "problems",
            "sources",
            "live reading",
        ];
        if !brief {
            names.extend(["producer versions", "fusion"]);
        }
        let parts = Parts::new(&names, report);
        let positions = async {
            let mut conn = self.acquire(caller).await?;
            let holds = sinex_store::backup::open_summary(&mut conn).await?;
            if brief {
                parts.done("positions");
                return Ok::<_, Error>((None, holds, Vec::new(), Vec::new()));
            }
            let row = sinex_store::diagnostics::positions(&mut conn).await?;
            // A switch holds every key of its derivation until it ends;
            // `sinexd admin abandon-switch` closes one that cannot.
            let switches: Vec<Value> =
                sinex_store::derivations::selection::unfinished_switches(&mut conn)
                    .await?
                    .into_iter()
                    .map(|switch| {
                        json!({"derivation": switch.derivation, "operation": switch.operation,
                            "selected_at": switch.selected_at})
                    })
                    .collect();
            let rules = sinex_store::signals::rule_rows(
                &mut conn,
                sinex_model::event_types::signal::RuleWritten::EVENT_TYPE,
                row.commit_seq,
            )
            .await?;
            parts.done("positions");
            Ok::<_, Error>((Some(row), holds, rules, switches))
        };
        let telemetry = async {
            let mut conn = self.acquire(caller).await?;
            let samples = sinex_store::telemetry::recent(
                &mut conn,
                SinexTelemetry::EVENT_TYPE,
                HISTORY_WINDOW,
            )
            .await?;
            parts.done("telemetry");
            Ok::<_, Error>(samples)
        };
        let problems = async {
            let mut conn = self.acquire(caller).await?;
            let refusals = sinex_store::diagnostics::ingress_refusals(&mut conn).await?;
            let producer_errors = sinex_store::diagnostics::producer_errors(&mut conn).await?;
            let derivation_refusals =
                sinex_store::diagnostics::derivation_refusals(&mut conn).await?;
            parts.done("problems");
            Ok::<_, Error>((refusals, producer_errors, derivation_refusals))
        };
        let producer_versions = async {
            if brief {
                return Ok(Vec::new());
            }
            let mut conn = self.acquire(caller).await?;
            let versions = self.producer_versions(&mut conn).await?;
            parts.done("producer versions");
            Ok::<_, Error>(versions)
        };
        let fusion = async {
            if brief {
                return Ok(Vec::new());
            }
            let mut conn = self.acquire(caller).await?;
            // Ambiguity per fusion family: pairs awaiting a decision, decided
            // pairs, and fused records chosen among several candidates.
            let families: Vec<(String, String)> = sinex_derivations::fusion::families()
                .iter()
                .map(|f| (f.name.to_owned(), f.output.to_owned()))
                .collect();
            let fusion = sinex_store::diagnostics::fusion_ambiguity(&mut conn, &families).await?;
            parts.done("fusion");
            Ok::<_, Error>(fusion)
        };
        let sources = async {
            let mut conn = self.acquire(caller).await?;
            let sources = sinex_store::query::source_rows(&mut conn, &context, brief).await?;
            let waiting = if brief {
                Vec::new()
            } else {
                waiting_histories(&mut conn).await?
            };
            parts.done("sources");
            Ok::<_, Error>((sources, waiting))
        };
        // The present, read directly rather than through the telemetry
        // pipeline status is checking. A failed live reading is reported, not
        // fatal: the committed samples still describe the recent past.
        let live = async {
            if !sampler.running {
                parts.done("live reading");
                return Ok::<_, Error>(None);
            }
            let mut conn = self.acquire(caller).await?;
            let reading =
                sinex_store::telemetry::read(&mut conn, sampler.publisher.as_deref(), &[]).await;
            parts.done("live reading");
            Ok(Some(
                reading.map(|readings| (sinex_model::Timestamp::now(), readings)),
            ))
        };
        let (
            (row, open_backup_holds, rule_rows, unfinished_switches),
            mut telemetry,
            (refusals, producer_errors, derivation_refusals),
            producer_versions,
            fusion,
            (sources, waiting_histories),
            live,
        ) = tokio::try_join!(
            positions,
            telemetry,
            problems,
            producer_versions,
            fusion,
            sources,
            live
        )?;

        let mut problems = Vec::new();
        let newest_sample = telemetry.iter().map(|sample| sample.sampled_at).max();
        let newest_age =
            newest_sample.map(|at| (context.now.as_nanosecond() - at.unix_ns()) as f64 / 1e9);
        let live_error = match live {
            Some(Ok((at, readings))) => {
                telemetry.extend(self.live_samples(at, readings, sampler.publisher.as_deref()));
                None
            }
            Some(Err(error)) => {
                let error = Error::from(error).category();
                problems.push(Problem::noted(format!("telemetry live reading: {error}")));
                Some(error)
            }
            None => None,
        };
        // The first committed sample needs a sampling turn and the
        // pipeline after a start; until then its absence is expected.
        let starting = sampler.started_at.is_some_and(|at| {
            context.now.as_nanosecond() - at.unix_ns() < STALE_SAMPLES.as_nanos() as i128
        });
        if sampler.running && !starting {
            match newest_age {
                Some(age) if age > STALE_SAMPLES.as_secs_f64() => {
                    problems.push(Problem::degraded(format!(
                        "telemetry: the newest committed sample is {}s old",
                        age.round() as i64
                    )))
                }
                None => problems.push(Problem::degraded(
                    "telemetry: no committed sample in the last 20 minutes".to_owned(),
                )),
                _ => {}
            }
            if let Some(error) = sampler.last_error.as_ref().filter(|_| {
                sampler.last_error_at.map(|at| at.unix_ns())
                    > sampler.last_sampled_at.map(|at| at.unix_ns())
            }) {
                problems.push(Problem::degraded(format!("telemetry sampler: {error}")));
            }
        }
        let unavailable = self.capture_failures();
        for failure in &unavailable {
            problems.push(Problem::degraded(format!(
                "{}: {} ({}): {}",
                failure.producer, failure.source, failure.stream, failure.reason
            )));
        }
        let failures = self.source_status.lock().unwrap().failures.clone();
        let read_failures: Vec<_> = failures
            .iter()
            .map(|(binding, failure)| {
                problems.push(Problem::degraded(format!(
                    "{binding}: cannot be read: {}",
                    failure.error
                )));
                json!({"binding": binding, "error": failure.error, "since": failure.since})
            })
            .collect();
        // A refusal stays until its input changes; only one recorded in the
        // last day is a new failure. Older ones remain listed.
        for refusal in &derivation_refusals {
            let reason = format!(
                "derivation {}: {} refused inputs ({} in 24h), latest: {}",
                refusal.derivation,
                grouped_number(refusal.failed),
                grouped_number(refusal.failed_24h),
                refusal.latest_reason
            );
            problems.push(if refusal.failed_24h > 0 {
                Problem::degraded(reason)
            } else {
                Problem::noted(reason)
            });
        }
        for error in &producer_errors {
            problems.push(Problem::noted(format!(
                "producer {}: latest malformed frame at receipt {}",
                error.producer, error.number
            )));
        }
        let refused_frames: i64 = refusals.iter().map(|refusal| refusal.frames).sum();
        if refused_frames > 0 {
            let producers: BTreeSet<&str> = refusals
                .iter()
                .map(|refusal| refusal.producer.as_str())
                .collect();
            problems.push(Problem::noted(format!(
                "ingress: {} frames refused in 24h from {}",
                grouped_number(refused_frames),
                producers.into_iter().collect::<Vec<_>>().join(", ")
            )));
        }
        if open_backup_holds.0 > 0 {
            // A backup holds its position while it copies; a hold older than
            // a day was abandoned and keeps blobs from being collected.
            let oldest = open_backup_holds.1;
            let abandoned = oldest.is_some_and(|at| {
                context.now.as_nanosecond() - at.unix_ns()
                    > Duration::from_secs(24 * 60 * 60).as_nanos() as i128
            });
            let reason = format!(
                "backup: {} open holds, oldest since {}",
                open_backup_holds.0,
                json!(oldest).as_str().unwrap_or("an unknown time")
            );
            problems.push(if abandoned {
                Problem::degraded(reason)
            } else {
                Problem::noted(reason)
            });
        }

        let storage: Vec<_> = sampler
            .storage
            .iter()
            .map(|volume| volume.current(context.now.as_nanosecond()))
            .collect();
        for volume in &storage {
            match volume.warning() {
                Some("interrupt") => problems.push(Problem::degraded(volume.runway())),
                Some(_) => problems.push(Problem::noted(volume.runway())),
                None => {}
            }
        }

        let mut result =
            status_fields(&telemetry, &sources, &context, &self.turned_off(), problems)?;
        let Some(row) = row else {
            let sources: Vec<_> = sources
                .iter()
                .map(|source| {
                    json!({"binding": source["binding"], "state": source["state"],
                        "last_event": source["last_event"]})
                })
                .collect();
            return Ok(
                json!({"verdict": result["verdict"], "reasons": result["reasons"],
                "source_states": result["source_states"], "sources": sources}),
            );
        };
        // Ephemeral publication evidence is distinct from historical coverage.
        // On expiry the producer can no longer vouch for any previous counts.
        let mut publication = Vec::new();
        for (producer, report) in &self.source_status.lock().unwrap().capture {
            let fresh = report.fresh();
            for &(source, class, ref counts) in &report.unpublished {
                if (class != sinex_model::Class::Open && !caller.holds(class.as_db()))
                    || self
                        .source_config
                        .exclude
                        .get(source)
                        .is_some_and(Option::is_some)
                {
                    continue;
                }
                let mut row = json!({"producer":producer,"source":source});
                if fresh {
                    row["unpublished"] = json!(counts);
                    row["state"] = json!(if counts.bytes > 0 || counts.frames > 0 {
                        "held"
                    } else {
                        "reported"
                    });
                } else {
                    row["state"] = json!("contact_lost");
                }
                publication.push(row);
            }
        }
        let storage: Vec<_> = storage.iter().map(|volume| volume.report()).collect();
        let watches = json!({"configured":self.source_config.signals.is_some(),"rules":rule_rows.into_iter().map(|(id,payload)|json!({"citation":format!("sinex:ev/{id}"),"rule":payload})).collect::<Vec<_>>()});
        let details = json!({
           "storage": {"filesystems":storage,"reason":storage.is_empty().then_some("no filesystem observation")},
           "commit_seq": row.commit_seq,
           "unfinished_switches": unfinished_switches,
           "schema_version": row.schema_version,
           "failures_24h": row.failures_24h,
           // Inputs that cannot be read admit no records, so no record failure
           // counts them; each binding failing now is listed here instead.
           "capture_unavailable": unavailable,
           "capture_publication": publication,
           "read_failures": read_failures,
           "request_budgets":crate::request_deadline::measure::snapshot(),
           "ingress_refusals_24h": refusals,
           "producer_errors": producer_errors,
           "derivation_refusals": derivation_refusals,
           "writer": self.writer.is_some(),
           "backup_holds": { "open":open_backup_holds.0,"oldest":open_backup_holds.1 },
           "telemetry": {
               "sampler_running": sampler.running,
               "last_sampled_at": sampler.last_sampled_at,
               "last_error": sampler.last_error,
               "last_error_at": sampler.last_error_at,
               "newest_sample_at": newest_sample,
               "newest_sample_age_seconds": newest_age,
               "live_reading_error": live_error,
           },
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

    /// The derivations the configuration turns off.
    fn turned_off(&self) -> BTreeSet<String> {
        self.source_config
            .derivations
            .iter()
            .filter(|(_, runs)| !**runs)
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// The live reading as samples at `at`. A per-event derivation's backlog
    /// counts its input events, which the live reading leaves to the sampler,
    /// and a publisher reading needs the checkpoint the sampler last named.
    fn live_samples(
        &self,
        at: sinex_model::Timestamp,
        readings: Vec<sinex_store::telemetry::Reading>,
        publisher: Option<&str>,
    ) -> impl Iterator<Item = Sample> + '_ {
        let has_publisher = publisher.is_some();
        readings
            .into_iter()
            .filter(move |reading| match reading.component {
                "publisher" => has_publisher,
                "search index" => true,
                "derivation" => !self
                    .derivations
                    .per_event
                    .iter()
                    .any(|d| d.name() == reading.name),
                _ => false,
            })
            .map(move |reading| Sample {
                component: reading.component.to_owned(),
                name: reading.name,
                sampled_at: at,
                measures: reading.measures,
            })
    }

    async fn producer_versions(&self, conn: &mut sqlx::PgConnection) -> Result<Vec<Value>> {
        let selected = sinex_store::registry::selected_derivations(&mut *conn).await?;
        let time_settings = sinex_model::time_settings::TimeSettings::from_parts(
            self.zone.clone(),
            self.day_start,
        )?;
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
            sinex_store::registry::latest_comparisons(&mut *conn, &names, &versions, build).await?;
        let turned_off = self.turned_off();
        Ok(available.into_iter().map(|(name, version, history)| {
            let current = selected
                .iter()
                .find(|(selected_name, _)| selected_name == &name)
                .map(|(_, version)| *version);
            let compared = comparisons.iter().find(|(producer,..)| producer == &name);
            // The selection is the version: a build that declares the
            // selected version runs it, whichever build selected it. A
            // derivation turned off runs no version, whatever is selected.
            let state = match current {
                _ if turned_off.contains(&name) => "turned_off",
                Some(selected) if selected == i64::from(version) => "selected",
                Some(_) => "pending_history_switch",
                None => "never_run",
            };
            json!({"name": name, "selected_version": current, "available_version": version, "state": state,
                "history": history, "build": build, "last_comparison": compared.map(|(_,id,made_at,keys,changed,complete)| json!({"id":id,"made_at":made_at,"keys":keys,"changed":changed,"complete":complete}))})
        }).collect())
    }
}
