use super::*;
use serde_json::json;

#[test]
fn published_tool_examples_parse_with_their_own_access() {
    let table = sinex_commands::declarations();
    let mut selections = Vec::new();
    let mut curation = None;
    for tool in tools() {
        let description = tool.description.as_deref().unwrap();
        for line in description.lines().filter(|line| line.starts_with('{')) {
            let call = serde_json::from_str(line).unwrap();
            let request = table.parse_mcp_call(&tool.name, call).unwrap();
            if let Some(selection) = request.arguments["selection"].as_str() {
                selections.push(selection.to_owned());
            }
            if request.operation == "library_curate" {
                assert_eq!(tool.name, "sinex_write");
                curation = Some(
                    serde_json::from_value::<sinex_protocol::domain::LibraryCurate>(
                        request.arguments,
                    )
                    .unwrap(),
                );
            }
        }
    }
    assert_eq!(curation.unwrap().writes.len(), 1);
    for &(example, _) in sinex_commands::QUERY_EXAMPLES {
        assert!(selections.iter().any(|s| s == example), "{example}");
    }
}

#[devkit::test]
fn only_the_three_shared_tools_offer_commands() {
    let tools = tools();
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
    assert_eq!(names, ["sinex_read", "sinex_write", "sinex_act"]);
    let card = instructions();
    assert!(
        card.len() <= 800 && names.iter().all(|name| card.contains(*name)),
        "{card}"
    );
    let offered = |tool: &str, operation: &str| {
        tools.iter().find(|t| t.name == tool).unwrap().input_schema["properties"]["operation"]["enum"]
            .as_array().unwrap().iter().any(|name| name == operation)
    };
    for name in [
        "rows",
        "status",
        "sql",
        "kinds",
        "fields",
        "saved",
        "complete",
        "coverage",
        "discover",
        "stage_list",
        "stage_show",
        "analysis_catalog",
        "forecast_report",
        "library_collection",
    ] {
        assert!(offered("sinex_read", name), "{name}");
    }
    for name in [
        "stage",
        "same",
        "distinct",
        "resume",
        "privacy_rules",
        "privacy_rule",
        "forecast_issue",
        "library_curate",
    ] {
        assert!(!offered("sinex_read", name), "{name}");
        assert!(offered("sinex_write", name), "{name}");
    }
    for name in [
        "tombstone",
        "backup",
        "lock",
        "unlock",
        "replay",
        "library_open",
        "library_add",
    ] {
        assert!(!offered("sinex_act", name), "{name}");
    }
    let table = sinex_commands::declarations();
    assert!(
        table
            .parse_mcp_call("sinex_stage", json!({"path":["/synthetic"]}))
            .is_err()
    );
    assert!(
        table
            .parse_mcp_call(
                "sinex_read",
                json!({"operation":"stage","arguments":{"path":["/synthetic"]}})
            )
            .is_err()
    );
    let stage = table
        .parse_mcp_call(
            "sinex_write",
            json!({"operation":"stage","arguments":{"path":["/synthetic"],"parser":["takeout"]}}),
        )
        .unwrap();
    assert_eq!(
        stage.arguments,
        json!({"path":["/synthetic"],"parser":["takeout"]})
    );
    let request = sinex_commands::declarations().parse_mcp_call("sinex_read", json!({
        "arguments":{"selection":"events", "page_size":3}, "cursor":"saved", "deadline":null,
    })).unwrap();
    assert_eq!(request.operation, "rows");
    assert_eq!(
        request.arguments,
        json!({"selection":"events", "page_size":3})
    );
    assert_eq!(request.cursor.as_deref(), Some("saved"));
    assert_eq!(request.deadline, command_surface::Deadline::None);
    let request = sinex_commands::declarations()
        .parse_mcp_call(
            "sinex_read",
            json!({"arguments":{"selection":"latest","steps":[{"verb":"recall","cwd":"/src/tide (notes)"}]}}),
        )
        .unwrap();
    assert_eq!(request.operation, "rows");
    assert_eq!(
        request.arguments["steps"],
        json!([{"verb":"recall","cwd":"/src/tide (notes)"}])
    );
}

#[devkit::test]
fn declaration_discovery_exposes_the_same_paginated_requests() {
    for name in ["kinds", "fields"] {
        let request = sinex_commands::declarations()
            .parse_mcp_call(
                "sinex_read",
                json!({"operation":name,"arguments":{"kind":"example.reading","page_size":3},"cursor":"saved"}),
            )
            .unwrap();
        assert_eq!(request.operation, name);
        assert_eq!(
            request.arguments,
            json!({"kind":"example.reading","page_size":3})
        );
        assert_eq!(request.cursor.as_deref(), Some("saved"));
    }
}

#[devkit::test]
fn tool_effects_match_backend_command_access() {
    for tool in tools() {
        assert_eq!(
            tool.annotations.as_ref().and_then(|a| a.read_only_hint),
            Some(tool.name == "sinex_read"),
            "{}",
            tool.name
        );
    }
}

#[devkit::test]
fn domain_results_are_text_with_the_data_notice() {
    let table = sinex_commands::declarations();
    let request = table
        .parse_mcp_call(
            "sinex_read",
            json!({"operation":"analysis_catalog","arguments":{}}),
        )
        .unwrap();
    let answer = command_surface::Answer::ok(json!({"metrics":["synthetic"]}))
        .with_note(sinex_protocol::DATA_NOTICE);
    let result = transport(table.mcp_result(Some(&request), answer));
    assert!(result.structured_content.is_none());
    let result = serde_json::to_value(result).unwrap();
    assert_eq!(result["isError"], false);
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains(sinex_protocol::DATA_NOTICE) && text.contains("synthetic"),
        "{text}"
    );
}

#[test]
fn read_write_and_act_cards_expose_their_actual_step_access() {
    let tools = tools();
    let read = tools.iter().find(|tool| tool.name == "sinex_read").unwrap();
    let write = tools
        .iter()
        .find(|tool| tool.name == "sinex_write")
        .unwrap();
    assert_eq!(
        read.input_schema["properties"]["arguments"]["properties"]["steps"]["items"]["properties"]
            ["verb"]["enum"],
        json!(["read", "recall"])
    );
    assert_eq!(
        write.input_schema["properties"]["arguments"]["properties"]["steps"]["items"]["properties"]
            ["verb"]["enum"],
        json!(["archive", "restore", "undo", "read", "recall", "save"])
    );
    let act = tools.iter().find(|tool| tool.name == "sinex_act").unwrap();
    assert_eq!(
        act.input_schema["properties"]["arguments"]["properties"]["steps"]["items"]["properties"]["verb"]
            ["enum"],
        json!([
            "archive", "restore", "undo", "read", "recall", "save", "note"
        ])
    );
}

#[test]
fn act_card_and_note_declaration_expose_the_supported_arguments() {
    let tools = tools();
    let act = tools.iter().find(|tool| tool.name == "sinex_act").unwrap();
    let step = &act.input_schema["properties"]["arguments"]["properties"]["steps"]["items"];
    assert!(
        step["properties"]["verb"]["enum"]
            .as_array()
            .unwrap()
            .contains(&json!("note"))
    );
    let note = sinex_commands::steps()
        .verbs()
        .iter()
        .find(|step| step.verb() == "note")
        .unwrap()
        .input_schema();
    for field in [
        "text",
        "at",
        "cwd",
        "command",
        "app",
        "title",
        "command_record",
        "focus_record",
    ] {
        assert!(note["properties"].get(field).is_some(), "{field}: {note}");
    }
    assert_eq!(note["required"], json!(["text"]));
}

#[test]
fn tool_refuses_step_above_its_access() {
    let declarations = sinex_commands::declarations();
    let save = json!({"arguments": {"selection": "events", "steps": [{"verb": "save", "name": "synthetic"}]}});
    let refused = declarations
        .parse_mcp_call("sinex_read", save.clone())
        .unwrap_err();
    assert_eq!(refused.kind, command_surface::FailureKind::Refused);
    assert_eq!(
        refused.message,
        "rows with these arguments needs sinex_write"
    );
    assert!(declarations.parse_mcp_call("sinex_write", save).is_ok());
    let archive = json!({"arguments": {"selection": "events", "steps": [{"verb": "archive"}]}});
    let refused = declarations
        .parse_mcp_call("sinex_read", archive.clone())
        .unwrap_err();
    assert_eq!(refused.kind, command_surface::FailureKind::Refused);
    assert_eq!(
        refused.message,
        "rows with these arguments needs sinex_write"
    );
    assert_eq!(
        refused.hint.as_deref(),
        Some("call sinex_write with the same request")
    );
    assert!(declarations.parse_mcp_call("sinex_write", archive).is_ok());
    let note = json!({"arguments": {"steps": [{"verb": "note", "text": "synthetic"}]}});
    assert_eq!(
        declarations
            .parse_mcp_call("sinex_write", note.clone())
            .unwrap_err()
            .message,
        "rows with these arguments needs sinex_act"
    );
    assert!(declarations.parse_mcp_call("sinex_act", note).is_ok());
}

#[devkit::test]
fn raw_view_refused_over_mcp() {
    let table = sinex_commands::declarations();
    let id = sinex_model::MaterialId::new();
    for request in [
        json!({"arguments":{"selection":format!("sinex:material/{id}"),"steps":[{"verb":"read","view":"raw"}]}}),
        json!({"operation":"material_bytes","arguments":sinex_protocol::FetchMaterial::new(id)}),
    ] {
        for tool in ["sinex_read", "sinex_write", "sinex_act"] {
            assert!(
                table.parse_mcp_call(tool, request.clone()).is_err(),
                "{tool}: {request}"
            );
        }
    }
}
