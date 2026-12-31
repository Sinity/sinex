//! Text for plain record reads on the CLI and MCP. The daemon has already
//! applied the caller's visibility rules. Never fetch more to fill a summary.
use sinex_protocol::rows::{RowsReply, StepOutcome, StepReply, StepReport};
use std::fmt::Write;

pub fn records_text(rows: &RowsReply) -> Option<String> {
    let [
        StepReport {
            outcome:
                StepOutcome::Done {
                    reply: StepReply::Records(records),
                },
            ..
        },
    ] = rows.steps.as_slice()
    else {
        return None;
    };
    if records.is_empty() {
        return Some("0 records\n".into());
    }
    let mut text = String::new();
    for (index, record) in records.iter().enumerate() {
        if index != 0 {
            text.push('\n');
        }
        let fields = record.as_object()?;
        if let Some(reference) = rows.references.get(index) {
            writeln!(text, "{}", reference.escape_debug()).expect("write to string");
        }
        if let Some(reason) = record["payload"]["withheld"].as_str() {
            for name in ["event_type", "when", "source", "state", "citation"] {
                if let Some(value) = record[name].as_str() {
                    writeln!(text, "{name}: {}", value.escape_debug()).expect("write to string");
                }
            }
            writeln!(text, "payload withheld: {}", reason.escape_debug()).expect("write to string");
        } else {
            for (name, value) in fields {
                writeln!(text, "{}: {value}", name.escape_debug()).expect("write to string");
            }
        }
    }
    Some(text)
}
