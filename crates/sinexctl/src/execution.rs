//! Exact shell execution context through the existing granted Rows interface.
use crate::client::Client;
use clap::{Arg, ArgAction, ArgMatches, Command};
use command_surface::{Failure, FailureKind, Outcome, RunnableRequest};
use serde_json::{Value, json};
use sinex_model::query_reply::QueryPage;
use sinex_protocol::rows::RowsReply;
use uuid::Uuid;

pub(crate) fn command() -> Command {
    Command::new("execution")
        .about("Read the observations for one exact shell execution as JSON")
        .arg(
            Arg::new("execution")
                .required(true)
                .value_parser(clap::value_parser!(Uuid)),
        )
        .arg(
            Arg::new("as-of")
                .long("as-of")
                .value_parser(clap::value_parser!(i64).range(0..)),
        )
        .arg(
            Arg::new("include-contents")
                .long("include-contents")
                .action(ArgAction::SetTrue)
                .help("include the visible command and a bounded terminal text excerpt"),
        )
}

async fn rows(client: &Client, selection: String) -> Result<QueryPage, Failure> {
    let mut request = RunnableRequest::new(
        "rows",
        json!({"selection": selection, "page_size": 32}),
        sinex_model::OperationId::new().to_string(),
    );
    request.deadline = client.deadline;
    let answer = client
        .surface::<RowsReply>(&request)
        .await
        .map_err(|error| error.failure("rows"))?;
    let reply = match answer.outcome {
        Outcome::Ok(value) | Outcome::Empty(value) | Outcome::Degraded { value, .. } => value,
        Outcome::Error(failure) | Outcome::ErrorAfter { error: failure, .. } => {
            return Err(failure);
        }
    };
    reply
        .population
        .ok_or_else(|| crate::client::protocol_mismatch("rows", "missing population"))
}

pub(crate) async fn read(client: &Client, args: &ArgMatches) -> Result<Value, Failure> {
    let id = *args.get_one::<Uuid>("execution").expect("required");
    if id.get_version_num() != 7 {
        return Err(Failure::new(
            FailureKind::BadValue,
            "execution must be a UUIDv7",
        ));
    }
    let cut = args.get_one::<i64>("as-of");
    let mut selection = format!(
        "events where source = session.integrations AND
         (event_type = command.reported OR event_type = terminal.reported) AND payload.execution = \"{id}\"
         | fields id,event_type,commit_seq,payload | sort by commit_seq"
    );
    if let Some(seq) = cut {
        selection.push_str(&format!(" | as of seq {seq}"));
    }
    let page = rows(client, selection).await?;
    let source_state = if cut.is_none() && page.rows.is_empty() {
        let status = rows(
            client,
            "sources where source = session.integrations | fields state".into(),
        )
        .await?;
        status
            .rows
            .into_iter()
            .next()
            .and_then(|row| row["state"].as_str().map(str::to_owned))
    } else {
        None
    };
    Ok(project(
        id,
        page,
        source_state.as_deref(),
        args.get_flag("include-contents"),
    ))
}

fn project(id: Uuid, page: QueryPage, source_state: Option<&str>, contents: bool) -> Value {
    let id = id.to_string();
    let mut context = json!({
        "execution": id,
        "read_position": page.resolved.commit_seq,
        "source_state": source_state,
        "command": {"state": if source_state == Some("excluded") {"excluded"} else {"unobserved"}},
        "output": {"state": if source_state == Some("excluded") {"excluded"} else {"unobserved"}},
    });
    // An incomplete result cannot establish that the visible observations
    // agree. Keep its exact position and disclose no execution contents.
    if page.page.cursor.is_some() {
        context["command"]["state"] = "incomplete".into();
        context["output"]["state"] = "incomplete".into();
        return context;
    }
    let mut observations = page
        .rows
        .iter()
        .filter(|row| row["payload"]["execution"] == id);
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

    let output_matches = |row: &&Value| {
        let payload = &row["payload"];
        row["event_type"] == "terminal.reported"
            && payload["event"] == "cmd_end"
            && report["host"].is_string()
            && payload["extra"]["terminal_identity"]["host"] == report["host"]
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
            || row["payload"]["extra"]["terminal_identity"]
                != terminal["extra"]["terminal_identity"]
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

#[cfg(test)]
mod tests {
    use super::*;

    fn page(rows: Vec<Value>) -> QueryPage {
        serde_json::from_value(json!({
            "table":"events","query":"events","read_as":"current",
            "resolved":{"now":"2026-12-12T00:00:00Z","zone":"UTC","day_start":"04:00","commit_seq":77},
            "columns":[],"total": rows.len(), "rows":rows,"page":{"size":32,"cursor":null}
        })).unwrap()
    }

    #[test]
    fn exact_scope_empty_partial_wrong_host_and_default_disclosure() {
        let id = Uuid::now_v7();
        let other = Uuid::now_v7();
        let command = json!({
            "id": Uuid::now_v7(), "event_type":"command.reported",
            "payload":{"execution":id, "host":"fixture", "command":"private command",
                       "exit_code":130, "extra":{"execution_origin":"automation"}}
        });
        let terminal = |execution, host, coverage, output: &str| {
            json!({
                "id": Uuid::now_v7(), "event_type":"terminal.reported",
                "payload":{"execution":execution,"event":"cmd_end","output":output,
                           "extra":{"terminal_identity":{"host":host},"output_coverage":coverage}}
            })
        };
        let unrelated = terminal(other, "fixture", "complete", "other private output");
        let wrong_host = terminal(id, "other host", "complete", "wrong host output");
        let evidence = vec![command.clone(), unrelated.clone(), wrong_host.clone()];
        let reply = project(id, page(evidence), None, true);
        assert_eq!(reply["read_position"], 77);
        assert_eq!(reply["command"]["exit_code"], 130);
        assert_eq!(reply["command"]["origin"], "automation");
        assert_eq!(reply["output"]["state"], "unobserved");
        assert_eq!(
            project(other, page(vec![command.clone(), unrelated]), None, true)["command"]["state"],
            "unobserved"
        );
        assert_eq!(
            project(id, page(vec![]), Some("excluded"), true)["output"]["state"],
            "excluded"
        );
        let empty = terminal(id, "fixture", "complete", "");
        let reply = project(id, page(vec![command.clone(), empty]), None, false);
        assert_eq!(reply["output"]["state"], "empty");
        assert!(reply["command"].get("text").is_none());
        assert!(reply["output"].get("text").is_none());
        let large = "λ".repeat(5000);
        let partial = terminal(id, "fixture", "partial", &large);
        let reply = project(
            id,
            page(vec![command.clone(), partial.clone(), partial]),
            None,
            true,
        );
        assert_eq!(reply["output"]["state"], "partial");
        assert_eq!(reply["output"]["excerpt_truncated"], true);
        assert_eq!(reply["output"]["text"].as_str().unwrap().len(), 8192);
        let conflicting = page(vec![
            command,
            terminal(id, "fixture", "complete", "one"),
            terminal(id, "fixture", "complete", "two"),
        ]);
        let reply = project(id, conflicting, None, true);
        assert_eq!(reply["output"]["state"], "conflict");
        assert!(reply["output"].get("text").is_none());
    }
}
