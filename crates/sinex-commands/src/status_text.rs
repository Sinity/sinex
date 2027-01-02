//! One status presentation for the declared operation and the CLI, including
//! partial offline reports. Only the daemon decides the verdict and reasons.
use command_surface::Verdict;
use serde::Deserialize;
use serde_json::Value;
use sinex_model::{DbCheck, SourceState};
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

fn space(bytes: u64) -> String {
    for (unit, size) in [
        ("TiB", 1_u64 << 40),
        ("GiB", 1 << 30),
        ("MiB", 1 << 20),
        ("KiB", 1 << 10),
    ] {
        if bytes >= size {
            return format!("{:.1} {unit}", bytes as f64 / size as f64);
        }
    }
    if bytes == 1 {
        "1 byte".into()
    } else {
        format!("{bytes} bytes")
    }
}

const TOP: usize = 3;
// Keep room for other reported problems after the first few failed reads.
const MAX_REASONS: usize = 6;

fn rows<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value[key].as_array().map_or(&[], Vec::as_slice)
}

// Wrap at spaces first. Paths may be wider than a whole terminal. Keep both
// ends of a very long field so a leading location cannot hide the error.
fn wrap(text: &str, width: usize, details: bool) -> String {
    let width = width.clamp(24, 120);
    let mut out = String::new();
    for line in text.lines() {
        let clean = line.replace(char::is_control, " ");
        let mut line = clean.as_str();
        let short;
        if !details && line.width() > 3 * width {
            let prefix = line.graphemes(true).take(width / 2).collect::<String>();
            let suffix = line.graphemes(true).rev().take(width).collect::<Vec<_>>();
            short = format!(
                "{prefix} … {}",
                suffix.into_iter().rev().collect::<String>()
            );
            line = &short;
        }
        let mut remaining = width;
        loop {
            let mut used = 0;
            let mut space = None;
            let mut split = line.len();
            for (at, cluster) in line.grapheme_indices(true) {
                used += cluster.width();
                if used > remaining && at > 0 {
                    split = space.unwrap_or(at);
                    break;
                }
                if cluster == " " && used > remaining / 2 {
                    space = Some(at);
                }
            }
            if split == line.len() {
                break;
            }
            let (left, right) = line.split_at(split);
            out.push_str(left);
            out.push_str("\n  ");
            remaining = width - 2;
            line = right.trim_start();
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

fn issues(out: &mut String, reasons: &[&str], details: bool, limit: usize) {
    let shown = if details {
        reasons.len()
    } else {
        reasons.len().min(limit)
    };
    for reason in &reasons[..shown] {
        writeln!(out, "  - {}", reason.replace(char::is_control, " ")).unwrap();
    }
    match reasons.len() - shown {
        0 => {}
        1 => out.push_str("  + 1 more reason\n"),
        n => writeln!(out, "  + {n} more reasons").unwrap(),
    }
}

/// The shared text footer adds "note: " before the first line. Keep all
/// words of the data notice even when the status itself is abbreviated.
pub fn note(text: &str) -> String {
    wrap(text, 80 - "note: ".len(), true)
        .trim_end_matches('\n')
        .to_owned()
}

/// Render the requested fields. A brief request remains brief in JSON.
pub fn render(status: &Value, details: bool, width: usize) -> String {
    let mut out = String::new();
    if let Some(unavailable) = status["daemon"]["unavailable"].as_str() {
        writeln!(
            out,
            "daemon: unavailable\n  {unavailable}\nCheck the endpoint and daemon."
        )
        .unwrap();
    }
    if let Some(timeout) = status["daemon"]["timed_out"].as_str() {
        writeln!(
            out,
            "status: timed out\n  {timeout}\nRetry with a longer --deadline."
        )
        .unwrap();
    }
    let verdict = Verdict::deserialize(&status["verdict"]).ok();
    let (state, reason) = match &verdict {
        Some(Verdict::Healthy) => (Some("healthy"), None),
        Some(Verdict::Degraded { reason }) => (Some("degraded"), Some(reason.as_str())),
        Some(Verdict::Unknown { reason }) => (Some("unknown"), Some(reason.as_str())),
        None => (
            status["verdict"]["state"].as_str(),
            status["verdict"]["reason"].as_str(),
        ),
    };
    if let Some(state) = state {
        writeln!(out, "verdict: {state}").unwrap();
    }
    let mut seen = HashSet::new();
    let reasons: Vec<_> = reason
        .into_iter()
        .chain(rows(status, "reasons").iter().filter_map(Value::as_str))
        .filter(|reason| seen.insert(*reason))
        .collect();
    if !reasons.is_empty() {
        issues(&mut out, &reasons, details, MAX_REASONS);
        if matches!(&verdict, Some(Verdict::Unknown { .. })) {
            out.push_str("Check telemetry and consumer progress before relying on this status.\n");
        }
    }
    if !rows(status, "read_failures").is_empty() {
        out.push_str(
            "See read_failures in sinexctl status --json for each error and start time.\n",
        );
    }
    if let Some(states) = status["source_states"]
        .as_object()
        .filter(|s| !s.is_empty())
    {
        let mut ordered: Vec<_> = states.iter().collect();
        ordered.sort_by_key(|(name, _)| SourceState::from_db(name));
        let counts: Vec<_> = ordered
            .into_iter()
            .map(|(state, count)| format!("{count} {state}"))
            .collect();
        writeln!(out, "sources: {}", counts.join(", ")).expect("writing to a String");
    }
    let mut facts = Vec::new();
    if let Some(seq) = status["commit_seq"].as_i64() {
        facts.push(format!("commit position {seq}"));
    }
    if let Some(version) = status["schema_version"].as_i64() {
        facts.push(format!("schema {version}"));
    }
    if let Some(writer) = status["writer"].as_bool() {
        facts.push(format!("writer {}", if writer { "running" } else { "off" }));
    }
    if let Some(failures) = status["failures_24h"].as_i64() {
        facts.push(format!("{failures} failures in 24h"));
    }
    if let Some(read) = status["read_failures"].as_array().filter(|r| !r.is_empty()) {
        facts.push(format!("{} inputs failing to read", read.len()));
    }
    if !facts.is_empty() {
        writeln!(out, "{}", facts.join(", ")).expect("writing to a String");
    }
    if let Some(age) = status["telemetry"]["newest_sample_age_seconds"].as_f64() {
        writeln!(out, "newest telemetry sample {}s old", age.round() as i64)
            .expect("writing to a String");
    }
    if let Some(waiting) = status["waiting_histories"]
        .as_array()
        .filter(|w| !w.is_empty())
    {
        writeln!(out, "{} histories wait for acceptance", waiting.len())
            .expect("writing to a String");
    }
    if details {
        inventory(&mut out, status);
    } else {
        summary(&mut out, status);
    }
    let local = &status["local_capture"];
    local_capture(&mut out, local, details);
    if !details
        && (!reasons.is_empty()
            || ["consumers", "producer_versions", "sources"]
                .iter()
                .any(|key| !rows(status, key).is_empty())
            || !rows(local, "spools").is_empty()
            || !rows(local, "unable_to_run").is_empty())
    {
        out.push_str("Run sinexctl status --details to list all reasons and source states.\n");
    }
    wrap(&out, width, details)
}

fn summary(out: &mut String, status: &Value) {
    let consumers = rows(status, "consumers");
    if !consumers.is_empty() {
        let mut counts = BTreeMap::<_, usize>::new();
        for row in consumers {
            *counts
                .entry(row["state"].as_str().unwrap_or("unknown"))
                .or_default() += 1;
        }
        let counts = counts
            .iter()
            .map(|(state, n)| format!("{n} {state}"))
            .collect::<Vec<_>>();
        writeln!(out, "consumers: {}", counts.join(", ")).unwrap();
        let mut behind = consumers
            .iter()
            .filter(|row| row["behind"].as_i64().is_some_and(|n| n > 0))
            .collect::<Vec<_>>();
        behind.sort_by_key(|row| std::cmp::Reverse(row["behind"].as_i64()));
        for row in behind.iter().take(TOP) {
            let bound = if row["behind_at_least"] == true {
                "at least "
            } else {
                ""
            };
            writeln!(
                out,
                "  {}: {bound}{} behind",
                row["name"].as_str().unwrap_or("?"),
                row["behind"]
            )
            .unwrap();
        }
    }
    let versions = rows(status, "producer_versions");
    let pending = versions
        .iter()
        .filter(|row| row["state"] == "pending_history_switch")
        .collect::<Vec<_>>();
    let off = versions
        .iter()
        .filter(|row| row["state"] == "turned_off")
        .count();
    if !pending.is_empty() {
        let names = pending
            .iter()
            .take(TOP)
            .filter_map(|row| row["name"].as_str())
            .collect::<Vec<_>>();
        writeln!(
            out,
            "derivations awaiting a version switch: {} ({})",
            names.join(", "),
            pending.len()
        )
        .unwrap();
    }
    if off > 0 {
        writeln!(out, "derivations turned off: {off}").unwrap();
    }
    if let Some(reason) = status["storage"]["reason"].as_str() {
        writeln!(out, "storage: unknown ({reason})").unwrap();
    }
}

fn inventory(out: &mut String, status: &Value) {
    if !rows(status, "sources").is_empty() {
        out.push_str("sources by binding:\n");
    }
    for source in rows(status, "sources") {
        writeln!(
            out,
            "  {}: {}, last event {}",
            source["binding"].as_str().unwrap_or("?"),
            source["state"].as_str().unwrap_or("unknown"),
            source["last_event"].as_str().unwrap_or("unknown")
        )
        .unwrap();
    }
    if let Some(reason) = status["storage"]["reason"].as_str() {
        out.push_str(&format!("storage: unknown ({reason})\n"));
    }
    for disk in status["storage"]["filesystems"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let components = disk["components"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        let free = disk["available_bytes"].as_u64().map_or_else(
            || "space unknown".into(),
            |bytes| format!("{} available", space(bytes)),
        );
        let estimate = disk["seconds_left"].as_u64().map_or_else(
            || {
                format!(
                    "time to full unknown ({})",
                    disk["reason"].as_str().unwrap_or("no measurement")
                )
            },
            |seconds| format!("{:.2} days to full", seconds as f64 / 86400.),
        );
        let low = disk["lowest_available_bytes"]
            .as_u64()
            .map_or_else(String::new, |bytes| {
                format!(", history low {}", space(bytes))
            });
        let growth = match (
            disk["net_growth_bytes"].as_u64(),
            disk["window_seconds"].as_u64(),
        ) {
            (Some(bytes), Some(seconds)) => format!(
                ", net growth {} in {:.1} h",
                space(bytes),
                seconds as f64 / 3600.
            ),
            _ => String::new(),
        };
        writeln!(
            out,
            "storage ({components}): {free}{low}{growth}, {estimate}"
        )
        .expect("writing to a String");
    }
    if let Some(consumers) = status["consumers"].as_array().filter(|c| !c.is_empty()) {
        out.push_str("consumers:\n");
        for consumer in consumers {
            let mut line = format!(
                "  {}: {}",
                consumer["name"].as_str().unwrap_or("?"),
                consumer["state"].as_str().unwrap_or("unknown")
            );
            if let Some(behind) = consumer["behind"].as_i64() {
                let bound = if consumer["behind_at_least"] == true {
                    "at least "
                } else {
                    ""
                };
                write!(line, ", {bound}{behind} behind").expect("writing to a String");
            }
            if let Some(held) = consumer["held_keys"].as_i64() {
                write!(line, ", holding {held} keys").expect("writing to a String");
            }
            // The rate is in the unit of `behind`: worked off per second,
            // net of new work.
            if let Some(rate) = consumer["rate"].as_f64() {
                if rate >= 0.0 {
                    write!(line, ", reducing {rate:.1}/s").expect("writing to a String");
                } else {
                    write!(line, ", growing {:.1}/s", -rate).expect("writing to a String");
                }
            }
            if let Some(seconds) = consumer["estimate_seconds"].as_f64().filter(|s| *s > 0.0) {
                write!(line, ", about {}s to catch up", seconds.round() as i64)
                    .expect("writing to a String");
            }
            if let Some(at) = consumer["last_advanced"].as_str() {
                write!(line, ", last advanced {at}").expect("writing to a String");
            }
            writeln!(out, "{line}").expect("writing to a String");
        }
    }
    if let Some(versions) = status["producer_versions"].as_array() {
        let pending: Vec<_> = versions
            .iter()
            .filter(|v| v["state"] == "pending_history_switch")
            .filter_map(|v| v["name"].as_str())
            .collect();
        if !pending.is_empty() {
            writeln!(
                out,
                "derivations awaiting a version switch: {}",
                pending.join(", ")
            )
            .expect("writing to a String");
        }
        let off: Vec<_> = versions
            .iter()
            .filter(|v| v["state"] == "turned_off")
            .filter_map(|v| v["name"].as_str())
            .collect();
        if !off.is_empty() {
            writeln!(out, "derivations turned off: {}", off.join(", "))
                .expect("writing to a String");
        }
    }
}

fn local_capture(out: &mut String, report: &Value, details: bool) {
    if report.is_null() {
        return;
    }
    if let Some(reason) = report["unavailable"].as_str() {
        writeln!(out, "local capture report: unavailable: {reason}\nCheck --capture-state and the local capture service.").unwrap();
        return;
    }
    let spools = report["spools"].as_array().map_or(&[][..], Vec::as_slice);
    let total = |field: &str| {
        spools
            .iter()
            .filter_map(|s| s["unpublished"][field].as_u64())
            .fold(0u64, u64::saturating_add)
    };
    let frames = total("frames");
    let bytes = total("bytes");
    out.push_str("local capture");
    if let Some(at) = report["observed_at"].as_str() {
        write!(out, " at {at}").expect("writing to a String");
    }
    out.push_str(": ");
    if bytes > 0 {
        write!(out, "{} and ", space(bytes)).expect("writing to a String");
    }
    writeln!(out, "{frames} frames not yet published").expect("writing to a String");
    let mut problems = Vec::new();
    for spool in spools {
        let name = spool["binding"].as_str().unwrap_or("?");
        if let Some(reason) = spool["error"].as_str() {
            problems.push(format!("{name}: {reason}"));
        }
        if let Some(count) = spool["capture_failures"].as_u64().filter(|n| *n > 0) {
            let reason = spool["last_capture_failure"].as_str().unwrap_or("unknown");
            problems.push(format!(
                "{name}: {count} capture failures, latest: {reason}"
            ));
        }
        if details {
            writeln!(
                out,
                "  {name}: {} unpublished",
                space(spool["unpublished"]["bytes"].as_u64().unwrap_or_default())
            )
            .unwrap();
        }
    }
    for stream in rows(report, "unable_to_run") {
        if let (Some(path), Some(reason)) = (stream["spool"].as_str(), stream["reason"].as_str()) {
            problems.push(format!("{path}: unable to run: {reason}"));
        }
    }
    if !problems.is_empty() {
        let reasons = problems.iter().map(String::as_str).collect::<Vec<_>>();
        issues(out, &reasons, details, TOP);
        out.push_str("Check the local capture service and its spool.\n");
    }
}

#[cfg(test)]
mod tests;
