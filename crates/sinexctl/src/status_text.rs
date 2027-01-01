//! The readable status summary printed unless `--json` asks for the whole
//! report. It reads only fields the report may omit (offline status and an
//! unreachable daemon carry fewer), so every line is optional.
use serde_json::Value;
use sinex_model::{DbCheck, SourceState};
use std::fmt::Write;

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

pub(crate) fn render(status: &Value) -> String {
    let mut out = String::new();
    if let Some(unavailable) = status["daemon"]["unavailable"].as_str() {
        writeln!(out, "daemon: unavailable: {unavailable}").expect("writing to a String");
    }
    if let Some(timeout) = status["daemon"]["timed_out"].as_str() {
        writeln!(out, "status: timed out: {timeout}").expect("writing to a String");
    }
    if let Some(state) = status["verdict"]["state"].as_str() {
        match status["verdict"]["reason"].as_str() {
            Some(reason) => {
                writeln!(out, "verdict: {state}: {reason}").expect("writing to a String");
            }
            None => {
                writeln!(out, "verdict: {state}").expect("writing to a String");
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
            writeln!(out, "  {reason}").expect("writing to a String");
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
    local_capture(&mut out, &status["local_capture"]);
    out.push_str("(--json prints the complete report)\n");
    out
}

fn local_capture(out: &mut String, report: &Value) {
    if report.is_null() {
        return;
    }
    if let Some(reason) = report["unavailable"].as_str() {
        writeln!(out, "local capture report: unavailable: {reason}").expect("writing to a String");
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
    for spool in spools {
        if let (Some(name), Some(reason)) = (spool["binding"].as_str(), spool["error"].as_str()) {
            writeln!(out, "  {name}: {reason}").expect("writing to a String");
        }
    }
    // Streams without a running writer have no binding counter.
    for stream in report["unable_to_run"].as_array().into_iter().flatten() {
        if let (Some(path), Some(reason)) = (stream["spool"].as_str(), stream["reason"].as_str()) {
            writeln!(out, "  {path}: unable to run: {reason}").expect("writing to a String");
        }
    }
}

#[cfg(test)]
mod tests;
