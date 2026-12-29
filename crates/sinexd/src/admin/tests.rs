use super::*;
use serde_json::json;

#[devkit::test]
fn local_stage_records_absolute_paths_and_waits_in_both_forms() {
    let table = sinex_commands::admin_declarations();
    let envelope = json!({
        "operation": "stage",
        "arguments": {"path":["input"], "parser":["zsh"], "follow":false},
        "deadline": null,
        "request_id": "stage-1"
    })
    .to_string();
    for args in [
        vec![
            "stage",
            "--sources",
            "sources.json",
            "--database",
            "fixture",
            "input",
            "--parser",
            "zsh",
            "--deadline",
            "none",
            "--store",
            "store",
        ],
        vec![
            "request",
            "--sources",
            "sources.json",
            "--store",
            "store",
            "--request",
            &envelope,
            "--database",
            "fixture",
        ],
    ] {
        let parsed = table
            .parse_cli(
                &args.into_iter().map(str::to_owned).collect::<Vec<_>>(),
                "stage-1",
            )
            .unwrap();
        assert_eq!(parsed.calling_process["database"], "fixture");
        assert_eq!(parsed.calling_process["store"], "store");
        assert_eq!(parsed.calling_process["sources"], "sources.json");
        let request = local_request(parsed.request, "stage-1").unwrap();
        assert_eq!(request.operation, "stage");
        assert_eq!(request.deadline, command_surface::Deadline::None);
        assert_eq!(request.arguments["parser"], json!(["zsh"]));
        assert_eq!(
            request.arguments["path"],
            json!([std::env::current_dir().unwrap().join("input")])
        );
        assert_eq!(request.arguments["follow"], true);
        assert!(request.arguments.get("database").is_none());
        assert!(request.arguments.get("store").is_none());
        assert!(request.arguments.get("sources").is_none());
    }
}

#[devkit::test]
fn a_complete_request_cannot_have_a_second_deadline() {
    let mut outer = command_surface::RunnableRequest::new(
        "request",
        json!({
            "operation":"status", "arguments":{}, "deadline":100, "request_id":"read-1"
        }),
        "outer",
    );
    outer.deadline = command_surface::Deadline::None;
    assert!(
        local_request(outer, "outer")
            .unwrap_err()
            .to_string()
            .contains("inside")
    );
}
