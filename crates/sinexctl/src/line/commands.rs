//! Direct commands can name local resources. Ready requests carry wire
//! arguments and must never read a local identity file or launch a player.
use super::{Line, failure, print_answer};
use crate::{Client, client::protocol_mismatch, output};
use command_surface::{Answer, Failure, FailureKind, Outcome};
use serde_json::Value;
use std::process::ExitCode;

fn local_arguments(operation: &str, arguments: &mut Value) -> Result<(), Failure> {
    match operation {
        "unlock" => {
            if let Some(path) = arguments["identity"].as_str() {
                let identity = std::fs::read_to_string(path).map_err(|error| {
                    let kind = match error.kind() {
                        std::io::ErrorKind::NotFound => FailureKind::NotFound,
                        std::io::ErrorKind::PermissionDenied => FailureKind::Refused,
                        _ => FailureKind::Io,
                    };
                    Failure::new(kind, format!("{path}: {error}"))
                })?;
                arguments["identity"] = identity.into();
            }
        }
        "stage" => {
            if let Some(paths) = arguments.get_mut("path").and_then(Value::as_array_mut) {
                for path in paths {
                    if let Some(text) = path.as_str() {
                        let absolute = std::path::absolute(text).map_err(|error| {
                            Failure::new(FailureKind::BadValue, format!("{text}: {error}"))
                        })?;
                        *path = absolute.display().to_string().into();
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) async fn run(client: &Client, mut line: Line) -> ExitCode {
    let json = line.options.json;
    let operation = &line.request.operation;
    if line.options.direct {
        let arguments = &mut line.request.arguments;
        if line.options.all
            && arguments
                .get("action")
                .is_some_and(|action| action != "list")
        {
            return failure(&super::bad("--all only follows list pages"), json);
        }
        if let Err(error) = local_arguments(operation, arguments) {
            return failure(&error, json);
        }
        if operation == "library_open"
            && !json
            && let Some(item) = arguments["item"].as_str()
        {
            return crate::open_and_record(client, item, arguments["rendition"].as_str()).await;
        }
        if operation == "backup" && arguments["action"] == "prepare" {
            return crate::backup_prepare(client, arguments, json).await;
        }
    }
    let answer = match request(client, &line).await {
        Ok(answer) => answer,
        Err(error) => return failure(&error, json),
    };
    let exit = match &answer.outcome {
        Outcome::Ok(value)
            if line.options.direct
                && value["page"].is_object()
                && value["page"]["cursor"].is_null()
                && value["rows"].as_array().is_some_and(Vec::is_empty) =>
        {
            crate::EMPTY
        }
        _ => answer.exit_code(),
    };
    if json || !line.options.direct {
        return print_answer(&line, &answer, exit, None);
    }
    if let Some(value) = answer.value() {
        if answer.failure().is_some() && operation != "stage" {
            crate::print_json(value);
        } else if let Err(error) = display(operation, value) {
            return failure(&error, false);
        }
    }
    if let Outcome::Degraded { missing, .. } = &answer.outcome {
        eprintln!("incomplete answer: {}", missing.join(", "));
    }
    for note in &answer.envelope.notes {
        eprintln!("{note}");
    }
    super::print_next(&line, &answer);
    if let Some(error) = answer.failure() {
        return failure(error, false);
    }
    ExitCode::from(exit)
}

/// Only follow the next page of the original request. A suggested action
/// in the same envelope is never authorization to perform it.
async fn request(client: &Client, line: &Line) -> Result<Answer<Value>, Failure> {
    let request = &line.request;
    let mut answer = client.surface::<Value>(request).await.map_err(|error| {
        sinex_commands::request_failure(request, error.failure(&request.operation))
    })?;
    let Some(field) =
        sinex_protocol::domain::page_field(&request.operation).filter(|_| line.options.all)
    else {
        return Ok(answer);
    };
    let mut collected = Vec::new();
    let mut previous = request.cursor.clone();
    loop {
        let Some(value) = answer.value().filter(|_| !answer.is_error()) else {
            return Ok(answer);
        };
        let items = value[field]
            .as_array()
            .ok_or_else(|| protocol_mismatch(&request.operation, format!("page has no {field}")))?;
        collected.extend(items.iter().cloned());
        if let Some(cursor) = value["page"]["cursor"].as_str() {
            let next = answer
                .envelope
                .next
                .iter()
                .find(|next| {
                    next.request.operation == request.operation
                        && next.request.arguments == request.arguments
                        && next.request.cursor.as_deref() == Some(cursor)
                        && previous.as_deref() != Some(cursor)
                })
                .ok_or_else(|| {
                    protocol_mismatch(&request.operation, "no matching page continuation")
                })?;
            previous = next.request.cursor.clone();
            answer = client
                .surface::<Value>(&next.request)
                .await
                .map_err(|error| error.failure(&request.operation))?;
            continue;
        }
        let count = collected.len();
        let mut answer = answer.map(|mut value| {
            value[field] = Value::Array(collected);
            if value.get("total").is_some() {
                value["total"] = count.into();
            }
            value
        });
        answer.outcome = match answer.outcome {
            Outcome::Empty(value) if count > 0 => Outcome::Ok(value),
            other => other,
        };
        return Ok(answer);
    }
}

fn display(operation: &str, value: &Value) -> Result<(), Failure> {
    use sinex_protocol::stage_report::{Reports, render};
    match operation {
        "stage" | "stage_show" => {
            let report = serde_json::from_value(value.clone())
                .map_err(|error| protocol_mismatch(operation, error))?;
            output::emit(&render(&report));
        }
        "stage_list" => {
            let reports: Reports = serde_json::from_value(value.clone())
                .map_err(|error| protocol_mismatch(operation, error))?;
            for report in &reports.stages {
                output::emit(&render(report));
            }
        }
        _ if value["page"].is_object() && value["rows"].is_array() => {
            let local = output::Local::new(value["resolved"]["zone"].as_str());
            output::emit(&output::answer(value, &local));
        }
        _ => match value["text"].as_str() {
            Some(text) => {
                output::emit(text);
                if !text.ends_with('\n') {
                    output::emit("\n");
                }
            }
            None => crate::print_json(value),
        },
    }
    Ok(())
}
