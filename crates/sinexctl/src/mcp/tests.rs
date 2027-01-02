use super::*;
use serde_json::json;

#[test]
fn published_tool_examples_parse_with_their_own_access() {
    let table = declarations();
    let mut selections = Vec::new();
    let mut curation = None;
    let request = table
        .parse_mcp_call("sinex_read", json!({"operation":"help","arguments":{}}))
        .unwrap();
    let guide = help(&request).unwrap();
    for family in table.tools() {
        assert!(guide.contains(&family.description));
        let tool = format!("sinex_{}", family.name);
        for line in family
            .description
            .lines()
            .filter(|line| line.starts_with('{'))
        {
            let call = serde_json::from_str(line).unwrap();
            let request = table.parse_mcp_call(&tool, call).unwrap();
            if let Some(selection) = request.arguments["selection"].as_str() {
                selections.push(selection.to_owned());
            }
            if request.operation == "library_curate" {
                assert_eq!(tool, "sinex_write");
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

#[test]
fn required_arguments_and_action_help_are_available_from_discovery() {
    let offered = tools();
    let read = offered[0].description.as_deref().unwrap();
    let write = offered[1].description.as_deref().unwrap();
    let act = offered[2].description.as_deref().unwrap();
    assert!(read.contains("coverage(first,last)"), "{read}");
    assert!(read.contains("library_collection()"), "{read}");
    assert!(
        write.contains("forecast_issue(target,probability,criteria,horizon,cutoff)"),
        "{write}"
    );
    assert!(act.contains("note(text)"), "{act}");
    for tool in &offered {
        for line in tool
            .description
            .as_deref()
            .unwrap()
            .lines()
            .filter(|line| line.starts_with('{'))
        {
            let call = serde_json::from_str(line).unwrap();
            let request = declarations().parse_mcp_call(&tool.name, call).unwrap();
            if request.operation == "rows" {
                serde_json::from_value::<sinex_protocol::rows::Rows>(request.arguments)
                    .unwrap()
                    .validate()
                    .unwrap();
            }
        }
    }

    let mut error =
        Failure::new(FailureKind::BadRequest, "missing argument").with_hint("keep this");
    suggest_help(&mut error, Some("library_collection"));
    let hint = error.hint.unwrap();
    assert!(hint.starts_with("keep this "));
    let request = serde_json::from_str(hint.split_once("sinex_read ").unwrap().1).unwrap();
    let call = declarations()
        .parse_mcp_call("sinex_read", request)
        .unwrap();
    assert!(
        help(&call)
            .unwrap()
            .contains("library_collection(collection?)")
    );
}

#[test]
fn local_help_rejects_misspelled_and_private_operations() {
    for arguments in [
        json!({"operatoin":"status"}),
        json!({"operation":"backup"}),
        json!({"operation":"unknown"}),
    ] {
        let request = declarations()
            .parse_mcp_call(
                "sinex_read",
                json!({"operation":"help", "arguments":arguments}),
            )
            .unwrap();
        assert!(help(&request).is_err());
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
        "help",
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
    let table = declarations();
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
    let table = declarations();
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
    let table = declarations();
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

#[devkit::test]
fn status_matches_plain_text_and_keeps_all_requested_fields_in_json() {
    let table = declarations();
    let mut request = table
        .parse_mcp_call(
            "sinex_read",
            json!({"operation":"status","arguments":{"brief":true}}),
        )
        .unwrap();
    let report = json!({"verdict":{"state":"degraded","reason":"sample unavailable"},
        "reasons":["sample unavailable", "poll failed", "HTTP 5xx", "waiting for history",
            "refused input", "disk warning"],
        "sources":[{"binding":"private.example","state":"waiting","last_event":null}],
        "source_states":{"waiting":1}});
    let answer =
        || command_surface::Answer::ok(report.clone()).with_note(sinex_protocol::DATA_NOTICE);
    let text = super::present(&request, answer());
    let shown = text["content"][0]["text"].as_str().unwrap();
    let body = sinex_commands::status_text::render(&report, false, 80);
    assert!(shown.contains(body.trim()), "{shown}");
    assert_eq!(shown.matches("sample unavailable").count(), 1);
    assert!(!shown.contains("private.example"));
    assert!(shown.contains("disk warning"));
    assert_eq!(shown.matches("--details").count(), 1);
    assert!(!shown.contains("read permissions"));
    assert!(shown.lines().all(|line| line.len() <= 80), "{shown}");
    assert!(
        shown
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains(sinex_protocol::DATA_NOTICE)
    );
    request.format = command_surface::Format::Json;
    let machine = super::present(&request, answer());
    assert_eq!(machine["structuredContent"]["value"], report);
    assert_eq!(
        machine["structuredContent"]["notes"][0],
        sinex_protocol::DATA_NOTICE
    );
}
