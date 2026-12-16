//! Exact shell execution lookup through either authenticated transport.
use crate::client::Client;
use clap::{Arg, ArgAction, ArgMatches, Command};
use command_surface::{Failure, FailureKind, Outcome, RunnableRequest};
use serde_json::Value;
use uuid::Uuid;

pub(crate) fn command() -> Command {
    crate::execution_feed::nats_arguments(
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
            ),
        false,
    )
}

pub(crate) fn request(args: &ArgMatches) -> Result<sinex_protocol::nats::ExecutionLookup, Failure> {
    let execution = *args.get_one::<Uuid>("execution").expect("required");
    if execution.get_version_num() != 7 {
        return Err(Failure::new(
            FailureKind::BadValue,
            "execution must be a UUIDv7",
        ));
    }
    Ok(sinex_protocol::nats::ExecutionLookup {
        execution,
        as_of: args.get_one::<i64>("as-of").copied(),
        include_contents: args.get_flag("include-contents"),
    })
}

pub(crate) async fn read(
    client: &Client,
    request: sinex_protocol::nats::ExecutionLookup,
) -> Result<Value, Failure> {
    let mut request = operation(request);
    request.deadline = client.deadline;
    let answer = client
        .surface::<Value>(&request)
        .await
        .map_err(|error| error.failure("execution"))?;
    result(answer)
}

pub(crate) fn operation(request: sinex_protocol::nats::ExecutionLookup) -> RunnableRequest {
    RunnableRequest::new(
        "execution",
        serde_json::to_value(request).expect("execution request serializes"),
        sinex_model::OperationId::new().to_string(),
    )
}

pub(crate) fn result(answer: command_surface::Answer<Value>) -> Result<Value, Failure> {
    match answer.outcome {
        Outcome::Ok(value) | Outcome::Empty(value) | Outcome::Degraded { value, .. } => Ok(value),
        Outcome::Error(error) | Outcome::ErrorAfter { error, .. } => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn project(id: Uuid, rows: Vec<Value>, source_state: Option<&str>, contents: bool) -> Value {
        sinex_commands::execution::project(id, 77, &rows, false, source_state, contents)
    }

    #[test]
    fn exact_scope_empty_partial_wrong_terminal_and_default_disclosure() {
        let id = Uuid::now_v7();
        let other = Uuid::now_v7();
        let identity = json!({"host":"fixture", "adapter":"kitty", "boot_id":"boot",
                              "process_id":12, "window_id":"7"});
        let command = json!({
            "id": Uuid::now_v7(), "event_type":"command.reported",
            "payload":{"execution":id, "host":"fixture", "command":"private command",
                       "exit_code":130, "extra":{"execution_origin":"automation",
                                                "terminal_identity":identity}}
        });
        let terminal = |execution, coverage, output: &str| {
            let mut identity = identity.clone();
            identity["parent_process_id"] = 3.into();
            json!({
                "id": Uuid::now_v7(), "event_type":"terminal.reported",
                "payload":{"execution":execution,"terminal":"kitty","event":"cmd_end","output":output,
                           "extra":{"terminal_identity":identity,"output_coverage":coverage}}
            })
        };
        let unrelated = terminal(other, "complete", "other private output");
        let mut evidence = vec![command.clone(), unrelated.clone()];
        for (field, wrong_value) in [
            ("host", json!("other host")),
            ("window_id", json!("8")),
            ("process_id", json!(13)),
            ("boot_id", json!("other boot")),
        ] {
            let mut wrong_terminal = terminal(id, "complete", "wrong terminal output");
            wrong_terminal["payload"]["extra"]["terminal_identity"][field] = wrong_value;
            evidence.push(wrong_terminal);
        }
        let reply = project(id, evidence, None, true);
        assert_eq!(reply["read_position"], 77);
        assert_eq!(reply["command"]["exit_code"], 130);
        assert_eq!(reply["command"]["origin"], "automation");
        assert_eq!(reply["output"]["state"], "unobserved");
        assert_eq!(
            project(other, vec![command.clone(), unrelated], None, true)["command"]["state"],
            "unobserved"
        );
        assert_eq!(
            project(id, vec![], Some("excluded"), true)["output"]["state"],
            "excluded"
        );
        let empty = terminal(id, "complete", "");
        let mut legacy = command.clone();
        legacy["payload"]["extra"]
            .as_object_mut()
            .unwrap()
            .remove("terminal_identity");
        let reply = project(id, vec![legacy.clone(), empty.clone()], None, true);
        assert_eq!(reply["output"]["state"], "unobserved");
        legacy["payload"]["extra"]["terminal_identity"] = Value::Null;
        let reply = project(id, vec![legacy, empty.clone()], None, true);
        assert_eq!(reply["output"]["state"], "unavailable");
        assert!(reply["output"].get("reference").is_none());
        let reply = project(id, vec![command.clone(), empty], None, false);
        assert_eq!(reply["output"]["state"], "empty");
        assert!(reply["command"].get("text").is_none());
        assert!(reply["output"].get("text").is_none());
        let large = "λ".repeat(5000);
        let partial = terminal(id, "partial", &large);
        let reply = project(
            id,
            vec![command.clone(), partial.clone(), partial],
            None,
            true,
        );
        assert_eq!(reply["output"]["state"], "partial");
        assert_eq!(reply["output"]["excerpt_truncated"], true);
        assert_eq!(reply["output"]["text"].as_str().unwrap().len(), 8192);
        let conflicting = vec![
            command,
            terminal(id, "complete", "one"),
            terminal(id, "complete", "two"),
        ];
        let reply = project(id, conflicting, None, true);
        assert_eq!(reply["output"]["state"], "conflict");
        assert!(reply["output"].get("text").is_none());
    }
}
