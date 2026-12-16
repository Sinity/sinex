//! The readable status summary printed unless `--json` asks for the whole
//! report. It reads only fields the report may omit (offline status and an
//! unreachable daemon carry fewer), so every line is optional.
use serde_json::Value;
use std::fmt::Write;

pub(crate) fn render(status: &Value) -> String {
    let mut out = String::new();
    if let Some(unavailable) = status["daemon"]["unavailable"].as_str() {
        let _ = writeln!(out, "daemon: unavailable: {unavailable}");
    }
    if let Some(timeout) = status["daemon"]["timed_out"].as_str() {
        let _ = writeln!(out, "status: timed out: {timeout}");
    }
    if let Some(state) = status["verdict"]["state"].as_str() {
        match status["verdict"]["reason"].as_str() {
            Some(reason) => {
                let _ = writeln!(out, "verdict: {state}: {reason}");
            }
            None => {
                let _ = writeln!(out, "verdict: {state}");
            }
        }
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
            |bytes| format!("{bytes} bytes available"),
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
        out.push_str(&format!("storage ({components}): {free}, {estimate}\n"));
    }
    let reasons: Vec<_> = status["reasons"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    // A single reason already printed as the verdict's is not repeated.
    if reasons.len() > 1
        || reasons
            .first()
            .is_some_and(|r| Some(*r) != status["verdict"]["reason"].as_str())
    {
        out.push_str("reasons:\n");
        for reason in reasons {
            let _ = writeln!(out, "  {reason}");
        }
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
                let _ = write!(line, ", {bound}{behind} behind");
            }
            if let Some(held) = consumer["held_keys"].as_i64() {
                let _ = write!(line, ", holding {held} keys");
            }
            // The rate is in the unit of `behind`: worked off per second,
            // net of new work.
            if let Some(rate) = consumer["rate"].as_f64() {
                if rate >= 0.0 {
                    let _ = write!(line, ", reducing {rate:.1}/s");
                } else {
                    let _ = write!(line, ", growing {:.1}/s", -rate);
                }
            }
            if let Some(seconds) = consumer["estimate_seconds"].as_f64().filter(|s| *s > 0.0) {
                let _ = write!(line, ", about {}s to catch up", seconds.round() as i64);
            }
            if let Some(at) = consumer["last_advanced"].as_str() {
                let _ = write!(line, ", last advanced {at}");
            }
            let _ = writeln!(out, "{line}");
        }
    }
    if let Some(states) = status["source_states"]
        .as_object()
        .filter(|s| !s.is_empty())
    {
        let counts: Vec<_> = states
            .iter()
            .map(|(state, count)| format!("{count} {state}"))
            .collect();
        let _ = writeln!(out, "sources: {}", counts.join(", "));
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
        let _ = writeln!(out, "{}", facts.join(", "));
    }
    if let Some(versions) = status["producer_versions"].as_array() {
        let pending: Vec<_> = versions
            .iter()
            .filter(|v| v["state"] == "pending_history_switch")
            .filter_map(|v| v["name"].as_str())
            .collect();
        if !pending.is_empty() {
            let _ = writeln!(
                out,
                "derivations awaiting a version switch: {}",
                pending.join(", ")
            );
        }
        let off: Vec<_> = versions
            .iter()
            .filter(|v| v["state"] == "turned_off")
            .filter_map(|v| v["name"].as_str())
            .collect();
        if !off.is_empty() {
            let _ = writeln!(out, "derivations turned off: {}", off.join(", "));
        }
    }
    if let Some(age) = status["telemetry"]["newest_sample_age_seconds"].as_f64() {
        let _ = writeln!(out, "newest telemetry sample {}s old", age.round() as i64);
    }
    if let Some(waiting) = status["waiting_histories"]
        .as_array()
        .filter(|w| !w.is_empty())
    {
        let _ = writeln!(out, "{} histories wait for acceptance", waiting.len());
    }
    match &status["local_capture"] {
        Value::Null => {}
        report => match report["unavailable"].as_str() {
            Some(reason) => {
                let _ = writeln!(out, "local capture report: unavailable: {reason}");
            }
            None => {
                let unpublished: i64 = report["spools"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|spool| spool["unpublished"]["frames"].as_i64())
                    .sum();
                let _ = writeln!(out, "local capture: {unpublished} frames not yet published");
            }
        },
    }
    out.push_str("(--json prints the complete report)\n");
    out
}

#[cfg(test)]
mod tests;
