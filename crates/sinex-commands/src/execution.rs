//! Projection of the command and terminal observations for one execution.
use serde_json::{Value, json};
use uuid::Uuid;

pub const SOURCE: &str = "session.integrations";
pub const KINDS: [&str; 2] = ["command.reported", "terminal.reported"];
pub const MAX_OBSERVATIONS: u32 = 32;

pub fn project(
    id: Uuid,
    position: i64,
    rows: &[Value],
    has_more: bool,
    source_state: Option<&str>,
    contents: bool,
) -> Value {
    let id = id.to_string();
    let mut context = json!({
        "execution": id,
        "read_position": position,
        "source_state": source_state,
        "command": {"state": if source_state == Some("excluded") {"excluded"} else {"unobserved"}},
        "output": {"state": if source_state == Some("excluded") {"excluded"} else {"unobserved"}},
    });
    // An incomplete result cannot establish that the visible observations
    // agree. Keep its exact position and disclose no execution contents.
    if has_more {
        context["command"]["state"] = "incomplete".into();
        context["output"]["state"] = "incomplete".into();
        return context;
    }
    let mut observations = rows.iter().filter(|row| row["payload"]["execution"] == id);
    let commands: Vec<_> = observations
        .clone()
        .filter(|row| row["event_type"] == "command.reported")
        .collect();
    let Some(command) = commands.first() else {
        return context;
    };
    let report = &command["payload"];
    if commands.iter().any(|row| row["payload"] != *report) {
        context["command"]["state"] = "conflict".into();
        context["output"]["state"] = "conflict".into();
        return context;
    }

    let origin = match report["extra"]["execution_origin"].as_str() {
        Some(origin @ ("automation" | "assisted")) => origin,
        _ => "unknown",
    };
    context["command"] = json!({
        "state": "reported", "reference": reference(command),
        "origin": origin, "exit_code": report["exit_code"],
        "duration_ns": report["duration_ns"], "started_at": report["started_at"],
    });
    if contents {
        context["command"]["text"] = report["command"].clone();
        context["command"]["cwd"] = report["cwd"].clone();
    }

    let Some(expected) = report["extra"].get("terminal_identity") else {
        return context;
    };
    if expected.is_null() {
        context["output"]["state"] = "unavailable".into();
        return context;
    }
    if expected["adapter"] != "kitty"
        || !report["host"].is_string()
        || expected["host"] != report["host"]
        || !expected["process_id"].is_u64()
        || !expected["window_id"].is_string()
    {
        return context;
    }
    let output_matches = |row: &&Value| {
        let payload = &row["payload"];
        let actual = &payload["extra"]["terminal_identity"];
        row["event_type"] == "terminal.reported"
            && payload["event"] == "cmd_end"
            && payload["terminal"] == "kitty"
            && ["adapter", "host", "boot_id", "process_id", "window_id"]
                .iter()
                .all(|key| actual[*key] == expected[*key])
            && matches!(
                payload["extra"]["output_coverage"].as_str(),
                Some("complete" | "partial" | "unavailable")
            )
    };
    let Some(output) = observations.find(output_matches) else {
        return context;
    };
    let terminal = &output["payload"];
    if observations.filter(output_matches).any(|row| {
        row["payload"]["output"] != terminal["output"]
            || row["payload"]["extra"]["output_coverage"] != terminal["extra"]["output_coverage"]
    }) {
        context["output"]["state"] = "conflict".into();
        return context;
    }
    let text = terminal["output"].as_str();
    let state = match (terminal["extra"]["output_coverage"].as_str(), text) {
        (Some("complete"), Some("")) => "empty",
        (Some("complete"), Some(_)) => "complete",
        (Some("partial"), _) => "partial",
        _ => "unavailable",
    };
    context["output"] = json!({"state": state, "reference": reference(output)});
    if contents
        && state != "unavailable"
        && let Some(text) = text
    {
        let end = text.floor_char_boundary(text.len().min(8192));
        context["output"]["text"] = text[..end].into();
        context["output"]["excerpt_truncated"] = (end < text.len()).into();
    }
    context
}

fn reference(row: &Value) -> Option<String> {
    row["id"].as_str().map(|id| format!("sinex:ev/{id}"))
}
