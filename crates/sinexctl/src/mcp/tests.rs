use super::*;

#[devkit::test]
fn tool_examples_follow_the_table() {
    let tools = tools();
    eprintln!(
        "MCP tool-schema bytes: {}",
        serde_json::to_vec(&tools).unwrap().len()
    );
    for command in COMMANDS.iter().filter(|command| command.mcp) {
        let tool = tools
            .iter()
            .find(|tool| tool.name == format!("sinex_{}", command.name))
            .unwrap();
        let description = tool.description.as_deref().unwrap();
        for example in command.examples {
            assert!(description.contains(example), "{example}: {description}");
        }
    }
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
    assert!(names.contains(&"sinex_read"));
    assert!(names.contains(&"sinex_write"));
    for name in ["sinex_same", "sinex_distinct"] {
        assert!(names.contains(&name), "agents decide duplicates: {name}");
    }
    for name in ["sinex_stage", "sinex_stage-list", "sinex_stage-show"] {
        assert!(
            names.contains(&name),
            "agents stage and read stages: {name}"
        );
    }
    let stage = tools.iter().find(|t| t.name == "sinex_stage").unwrap();
    assert_eq!(stage.input_schema["required"], json!(["path"]));
    assert_eq!(stage.input_schema["properties"]["path"]["type"], "array");
    assert_eq!(stage.input_schema["properties"]["parser"]["type"], "array");
    assert!(names.contains(&"sinex_act"));

    assert_eq!(
        sinex_protocol::command("tombstone").unwrap().access,
        sinex_protocol::Access::Operator
    );
    assert!(names.contains(&"sinex_resume"));
    let read = tools.iter().find(|t| t.name == "sinex_read").unwrap();
    assert_eq!(
        read.input_schema["properties"]["operation"]["enum"],
        json!([
            "rows", "status", "sql", "kinds", "fields", "saved", "complete", "coverage", "discover"
        ])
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
    let tools = tools();
    for (name, read_only) in [
        ("sinex_read", true),
        ("sinex_write", false),
        ("sinex_forecast-issue", false),
        ("sinex_library-curate", false),
        // Listing needs the agent's access but changes nothing.
        ("sinex_privacy-rules", true),
        ("sinex_privacy-rule", false),
    ] {
        let tool = tools.iter().find(|tool| tool.name == name).unwrap();
        assert_eq!(
            tool.annotations.as_ref().and_then(|a| a.read_only_hint),
            Some(read_only),
            "{name}",
        );
    }
    for spec in COMMANDS.iter().filter(|spec| spec.mcp) {
        let tool = tools
            .iter()
            .find(|tool| tool.name == format!("sinex_{}", spec.name))
            .unwrap();
        assert_eq!(
            tool.annotations.as_ref().unwrap().read_only_hint,
            Some(spec.read_only()),
            "{}",
            spec.name
        );
    }
}

#[devkit::test]
fn domain_results_are_text_with_the_data_notice() {
    for data in [
        json!({"commit_seq": 42, "verdict":{"state":"healthy"}}),
        json!([{ "n": 2 }]),
    ] {
        let reply = success_result(data.clone());
        assert!(reply.structured_content.is_none());
        let encoded = serde_json::to_value(reply).unwrap();
        assert_eq!(encoded["isError"], false);
        let text = encoded["content"][0]["text"].as_str().unwrap();
        assert_eq!(
            text.strip_prefix(DATA_NOTICE).unwrap().trim(),
            serde_json::to_string_pretty(&data).unwrap()
        );
    }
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
