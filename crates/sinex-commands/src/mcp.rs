//! MCP discovery shows required fields. The local help read uses the same
//! declarations to show optional fields, step syntax and examples.
use super::{Operations, Surface, domain, steps};
use command_surface::{
    Access, DeclarationsBuilder, Failure, FailureKind, OperationDeclarations, OperationSpec,
    RunnableRequest,
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::LazyLock;

pub(super) const READ_EXAMPLES: &str = r#"{"operation":"status","arguments":{"brief":true}}
{"arguments":{"selection":"events where event_type = command.imported AND when in last 7d"}}
{"arguments":{"selection":"rate limit"}}
{"arguments":{"selection":"yesterday","steps":[{"verb":"recall"}]}}
{"arguments":{"selection":"sinex:ev/ID","steps":[{"verb":"read"}]}}
{"operation":"fields","arguments":{"kind":"command.imported"}}"#;

pub(super) const WRITE_EXAMPLES: &str = r#"{"operation":"library_curate","arguments":{"writes":[{"act":"tag","target":{"item":"item-id"},"tag":"sky"}]}}
{"arguments":{"selection":"events","steps":[{"verb":"save","name":"recent"}]}}
{"arguments":{"selection":"sinex:ev/ID","steps":[{"verb":"archive"}]}}
{"arguments":{"selection":"op:ID","steps":[{"verb":"undo"}]}}"#;

pub fn declarations() -> &'static OperationDeclarations {
    static MCP: LazyLock<Operations> = LazyLock::new(|| Operations::new(Surface::Mcp));
    &MCP.table
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Help {
    /// An operation name. Omit for the full guide.
    operation: Option<String>,
}

pub(super) fn declare_help(table: &mut DeclarationsBuilder) {
    let spec = OperationSpec::request(
        "help",
        &[],
        "read",
        "Show operation arguments, steps and examples",
        "The MCP client can explain its own tools without connecting to a daemon",
    );
    table
        .declare::<Help, String>(spec, |text, _| text.clone())
        .expect("MCP help is a local read");
}

fn required(name: &str, schema: &Value) -> String {
    let fields = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    format!("{name}({})", fields.join(","))
}

/// Retain the shared envelope and closed operation and step choices. The
/// union of every operation's fields cannot express what any one needs.
pub fn tools() -> Vec<Value> {
    let table = declarations();
    let mut tools = table.mcp_tools();
    for tool in &mut tools {
        let family = table
            .tools()
            .iter()
            .find(|f| tool["name"] == format!("sinex_{}", f.name))
            .expect("tool has a declared family");
        let operations = table
            .descriptions()
            .iter()
            .filter(|row| row.spec.tool() == Some(family.name.as_str()))
            .map(|row| required(&row.spec.name, &row.input_schema))
            .collect::<Vec<_>>();
        let verbs = steps()
            .verbs()
            .iter()
            .filter(|step| step.offered_to_agents() && step.access() == family.access)
            .map(|step| required(step.verb(), step.input_schema()))
            .collect::<Vec<_>>();
        let opening = match family.access {
            Access::Read => format!(
                "Read evidence. Default rows. Signatures show required arguments. For options call sinex_read {{\"operation\":\"help\",\"arguments\":{{\"operation\":\"rows\"}}}}.\n{READ_EXAMPLES}"
            ),
            Access::Write => format!(
                "Write or run any read. {}\n{WRITE_EXAMPLES}",
                domain::CURATE
            ),
            Access::Permanent => {
                "All sinex_write calls plus moment notes with operator credentials.".to_owned()
            }
        };
        tool["description"] = format!(
            "{opening}\n{}\nSteps: {}",
            operations.join(" "),
            verbs.join(" ")
        )
        .into();
        tool["inputSchema"]["properties"]["arguments"]["properties"]
            .as_object_mut()
            .expect("merged arguments")
            .retain(|field, _| field == "steps");
    }
    tools
}

pub fn help(request: &RunnableRequest) -> Result<String, Failure> {
    let table = declarations();
    let topic = Help::deserialize(&request.arguments)
        .map_err(|error| Failure::new(FailureKind::BadRequest, error.to_string()))?;
    if request.cursor.is_some() {
        return Err(Failure::new(
            FailureKind::BadRequest,
            "help takes no cursor",
        ));
    }
    let mut guide = String::from("A trailing ? marks an optional argument.\n");
    let mut family = None;
    if let Some(name) = topic.operation {
        let row = table
            .descriptions()
            .iter()
            .find(|row| row.spec.name == name && row.spec.tool().is_some())
            .ok_or_else(|| Failure::new(FailureKind::NotFound, "unknown MCP operation"))?;
        // The write guide already includes the full curation summary.
        if name != "library_curate" {
            guide.push_str(&row.spec.summary);
            guide.push('\n');
        }
        for (field, property) in row.input_schema["properties"]
            .as_object()
            .into_iter()
            .flatten()
        {
            let help = property["description"]
                .as_str()
                .or_else(|| row.spec.argument(field).map(|arg| arg.help.as_str()))
                .unwrap_or_default();
            let kind = property.get("type").or_else(|| property.get("$ref"));
            if let Some(kind) = kind {
                guide.push_str(&format!("{field} {kind} {help}\n"));
            } else if !help.is_empty() {
                guide.push_str(&format!("{field} {help}\n"));
            }
        }
        // Each tier describes the steps it adds to rows.
        if name != "rows" {
            family = row.spec.tool();
        }
    }
    for tool in table
        .tools()
        .iter()
        .filter(|tool| family.is_none_or(|name| tool.name == name))
    {
        guide.push_str(&format!("\nsinex_{}\n{}\n", tool.name, tool.description));
    }
    Ok(guide)
}

pub fn suggest_help(error: &mut Failure, operation: Option<&str>) {
    // Infrastructure failures already carry recovery or retry instructions.
    if !matches!(
        error.kind,
        FailureKind::BadRequest
            | FailureKind::BadValue
            | FailureKind::Refused
            | FailureKind::InvalidQuery
            | FailureKind::NotAQuery
            | FailureKind::UnknownField
            | FailureKind::NotFound
            | FailureKind::Ambiguous
    ) {
        return;
    }
    if error.kind == FailureKind::UnknownField {
        let hint = error.hint.get_or_insert_default();
        if !hint.is_empty() {
            hint.push(' ');
        }
        hint.push_str(
            r#"For declared fields call sinex_read {"operation":"fields","arguments":{}}"#,
        );
        return;
    }
    let topic = operation.filter(|name| {
        *name != "help"
            && declarations()
                .spec_named(name)
                .is_some_and(|spec| spec.tool().is_some())
    });
    let arguments = topic.map_or_else(|| json!({}), |name| json!({"operation": name}));
    let call = json!({"operation": "help", "arguments": arguments});
    let hint = error.hint.get_or_insert_default();
    if !hint.is_empty() {
        hint.push(' ');
    }
    hint.push_str(&format!(
        "For arguments and examples call sinex_read {call}"
    ));
}
