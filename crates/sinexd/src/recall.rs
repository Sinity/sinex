//! Recall answers are read at one commit position and presented from the rows
//! of that read; an interactive recall stores nothing.
use serde_json::Value;
use sinex_model::json::JsonExt;
use sinex_model::presentation::{Recorded, Section};

fn description(row: &Value) -> String {
    let payload = row.get("payload").unwrap_or(row);
    let text = |name| payload.str(name);
    let mut fields = Vec::new();
    match row["event_type"].as_str() {
        Some("work.episode") => {
            if let Some(label) = text("label") {
                fields.push(label.to_owned());
            }
            if let Some(reference) = payload
                .pointer("/objective/reference")
                .and_then(Value::as_str)
            {
                fields.push(format!("objective {reference}"));
            }
            if let Some(repository) = payload
                .pointer("/objective/repository")
                .and_then(Value::as_str)
            {
                fields.push(format!("repository {repository}"));
            }
            if let Some(state) = text("state") {
                fields.push(format!("state {state}"));
            }
        }
        Some("work.act") => {
            if let Some(action) = text("action") {
                fields.push(action.to_owned());
            }
            if let Some(label) = text("label") {
                fields.push(label.to_owned());
            }
            if let Some(path) = text("path") {
                fields.push(path.to_owned());
            }
            if let Some(check) = text("check_name") {
                let result = match payload.bool("check_passed") {
                    Some(true) => "passed",
                    Some(false) => "failed",
                    None => "result not recorded",
                };
                fields.push(format!("check {check}: {result}"));
            }
            if let Some(revision) = text("revision") {
                fields.push(format!("revision {revision}"));
            }
            if payload["failed"] == true && payload.bool("check_passed").is_none() {
                fields.push("recorded failure".into());
            }
        }
        Some("source.coverage") => {
            if let Some(source) = text("observed_source") {
                fields.push(source.to_owned());
            }
            if let Some(state) = text("state") {
                fields.push(format!("state {state}"));
            }
            if let Some(reason) = text("reason") {
                fields.push(reason.to_owned());
            }
        }
        Some("shell.session") => {
            if let Some(host) = text("host") {
                fields.push(format!("host {host}"));
            }
            if let Some(session) = text("session") {
                fields.push(format!("terminal session {session}"));
            }
            if let Some(commands) = payload.u64("commands") {
                fields.push(format!("{commands} recorded commands"));
            }
            if let Some(ended_at) = text("ended_at") {
                fields.push(format!("observed through {ended_at}"));
            }
            if let Some(cwds) = payload.array("cwds") {
                fields.push(format!(
                    "directories {}",
                    cwds.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
        }
        _ => {}
    }
    if !fields.is_empty() {
        return fields.join("; ");
    }
    for name in [
        "command",
        "text",
        "title",
        "path",
        "message",
        "subject",
        "description",
    ] {
        if let Some(text) = row
            .get(name)
            .or_else(|| row.get("payload").and_then(|payload| payload.get(name)))
            .and_then(Value::as_str)
        {
            return text.into();
        }
    }
    row.to_string()
}
pub(crate) struct Sections {
    pub all: Vec<Section<Recorded>>,
    // The compiler ranks findings within each section and preserves section slots.
    pub machine: Option<usize>,
}

pub(crate) fn sections(answer: &Value) -> Sections {
    let mut records = Vec::new();
    let mut machine = Vec::new();
    let zone = answer["resolved"]["zone"]
        .as_str()
        .and_then(|name| jiff::tz::TimeZone::get(name).ok());
    let entries = answer["recall"]["classes"].as_array();
    let observations: Vec<_> = match entries {
        Some(entries) => entries
            .iter()
            .enumerate()
            .flat_map(|(index, entry)| {
                entry["sample"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(move |row| (Some(index + 1), row))
            })
            .collect(),
        None => answer["rows"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| (None, row))
            .collect(),
    };
    let mut sections = Vec::new();
    let mut quality = Vec::new();
    if let Some(absences) = answer["coverage"]["sources"].as_array() {
        for row in absences {
            let source = row["source"].as_str().unwrap_or_default();
            let Some(reason) = row["absence"]["reason"].as_str() else {
                continue;
            };
            quality.push(Recorded::NotFound {
                what: format!("records from {source}"),
                scope: format!("the selected context; {reason}"),
            });
        }
    } else {
        quality.extend(
            answer["recall"]["no_data"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(|source| Recorded::NotFound {
                    what: format!("records from {source}"),
                    scope: "the selected context; coverage is unknown".into(),
                }),
        );
    }
    sections.push(Section {
        title: "Data quality".into(),
        findings: quality,
        absent: None,
    });
    if let Some(entries) = entries {
        for entry in entries {
            let class = entry["recall_class"]
                .as_str()
                .unwrap_or("unknown recall class");
            let source = entry["source"].as_str().unwrap_or_default();
            sections.push(Section {
                title: format!("{class} · {source} · {} readings", entry["events"]),
                findings: Vec::new(),
                absent: None,
            });
        }
    }
    let topic = answer["table"] == "events";
    let mut read = Vec::new();
    let mut did = Vec::new();
    let mut noted = Vec::new();
    for (index, row) in observations {
        let event_type = row["event_type"].as_str().unwrap_or("query.result");
        let finding = Recorded::Observation {
            event: row["id"].as_str().and_then(|id| id.parse().ok()),
            event_type: event_type.into(),
            source: row["source"].as_str().unwrap_or("selected query").into(),
            when: row["when"]
                .as_str()
                .map(|text| match (&zone, text.parse::<jiff::Timestamp>()) {
                    (Some(zone), Ok(at)) => at.to_zoned(zone.clone()).to_string(),
                    _ => text.to_owned(),
                }),
            description: description(row),
        };
        if topic {
            use sinex_model::EventPayload;
            use sinex_model::event_types::{
                account::NoteObserved, browser::BrowserVisit, media::NoteDocument, query::Mark,
                session::PageFetched,
            };
            match event_type {
                Mark::EVENT_TYPE | NoteDocument::EVENT_TYPE | NoteObserved::EVENT_TYPE => {
                    noted.push(finding)
                }
                BrowserVisit::EVENT_TYPE => read.push(finding),
                // A background crawl is neither an observed visit nor a user action.
                PageFetched::EVENT_TYPE => records.push(finding),
                _ if row["recall_class"] == "act" => did.push(finding),
                _ => records.push(finding),
            }
            continue;
        }
        if let Some(index) = index {
            sections[index].findings.push(finding.clone());
        }
        if event_type.starts_with("command.")
            || event_type.starts_with("shell.")
            || event_type.starts_with("machine.")
            || event_type.starts_with("code.")
            || event_type.starts_with("file.")
            || event_type.starts_with("work.")
            || event_type == "source.coverage"
        {
            machine.push(finding);
        } else {
            records.push(finding);
        }
    }
    if topic {
        sections.extend(
            [("Read", read), ("Did", did), ("Noted", noted)]
                .into_iter()
                .map(|(title, findings)| Section {
                    title: title.into(),
                    findings,
                    absent: None,
                }),
        );
        if !records.is_empty() {
            sections.push(Section {
                title: "Other matches".into(),
                findings: records,
                absent: None,
            });
        }
        return Sections {
            all: sections,
            machine: None,
        };
    }
    let absent = if records.is_empty() && machine.is_empty() {
        Some(
            answer["recall"]["reason"]
                .as_str()
                .unwrap_or("no recorded events in the selected context")
                .into(),
        )
    } else {
        None
    };
    if entries.is_none_or(Vec::is_empty) {
        sections.push(Section {
            title: "Recorded activity".into(),
            findings: records,
            absent,
        });
    }
    let machine_slot = sections.len();
    sections.push(Section {
        title: "Machine".into(),
        findings: machine,
        absent: None,
    });
    Sections {
        all: sections,
        machine: Some(machine_slot),
    }
}

#[cfg(test)]
mod tests;
