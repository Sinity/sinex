use super::*;

#[devkit::test]
async fn status_lists_exclusions_and_reasons_without_source_runs(db: devkit::pg::TestDatabase) {
    let config = serde_json::from_value(json!({"exclude": {
        "desktop.clipboard": {"reason":"synthetic operator choice"},
        "session.media": {"reason":"synthetic media choice"},
        "desktop.hyprland": null
    }}))
    .unwrap();
    let world = world_with_api(db, config, PgPoolOptions::new(), |api| {
        let mut discovery =
            sinex_sources::discovery::status(&api.source_config.context(&api.host)).unwrap();
        discovery
            .iter_mut()
            .find(|input| input.source == "desktop.hyprland")
            .unwrap()
            .reason = Some("synthetic cached marker".into());
        api.source_status.lock().unwrap().discovery = Some(discovery.into());
    })
    .await;
    let (status, body) = surface::status_call(&world, Some(READ), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let result = &body["value"];
    // Each exclusion appears once, as its source row's state and reason.
    assert!(result.get("exclusions").is_none());
    let excluded: Vec<_> = result["sources"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["state"] == "excluded")
        .map(|row| (row["binding"].as_str().unwrap(), row["reason"].clone()))
        .collect();
    assert!(
        excluded.contains(&("desktop.clipboard", json!("synthetic operator choice"))),
        "{excluded:?}"
    );
    assert!(result["sources"].is_array());
    assert!(result["read_failures"].is_array());
    let (_, next) = surface::status_call(&world, Some(READ), json!({})).await;
    let counts = next["value"]["request_budgets"]["status"]["returned"]["wall_us"]
        .as_array()
        .unwrap();
    assert!(counts.iter().any(|count| count.as_u64().unwrap() > 0));
    assert!(result.get("discovery").is_none());

    let (status, body) = operation(&world, READ, "discover", json!({"last_plan":true}), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let inputs = body["value"]["inputs"].as_array().unwrap();
    let notes = inputs
        .iter()
        .find(|input| input["format"] == "notes")
        .unwrap();
    assert_eq!(
        notes["availability"],
        json!({"unavailable":"undeclared_root"})
    );
    assert!(notes["reason"].as_str().unwrap().contains("notes"));
    assert_eq!(notes["bindings"], json!([]));
    assert!(inputs.iter().any(|input| {
        input["source"] == "desktop.hyprland"
            && input["availability"] == "producer_reported"
            && input["reason"] == "synthetic cached marker"
    }));
    assert!(
        inputs
            .iter()
            .any(|source| source["source"] == "desktop.clipboard"
                && source["availability"] == "excluded"
                && source["reason"] == "synthetic operator choice")
    );
}

#[devkit::test]
async fn sources_discover_dry_run_lists_states_reasons_and_the_census(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let config = serde_json::from_value(json!({
        "exclude": {"desktop.clipboard": {"reason":"synthetic operator choice"}},
        "discovery": {"inputRoots": {"notes": [root.path().join("missing")]}}
    }))
    .unwrap();
    let world = world_with_config(db, config).await;
    let (status, body) = operation(&world, READ, "discover", json!({"last_plan":true}), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["value"].get("inputs"), Some(&Value::Null));

    let (status, body) = operation(&world, READ, "discover", json!({}), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let inputs = body["value"]["inputs"].as_array().unwrap();
    assert!(
        inputs
            .iter()
            .any(|input| input["source"] == "desktop.clipboard"
                && input["availability"] == "excluded"
                && input["reason"] == "synthetic operator choice")
    );
    assert!(
        inputs
            .iter()
            .any(|input| input["source"] == "forecast.request"
                && input["availability"] == "on_demand")
    );
    let notes = inputs
        .iter()
        .find(|input| input["format"] == "notes")
        .unwrap();
    assert_eq!(notes["availability"], json!({"unavailable":"not_present"}));
    assert_eq!(notes["bindings"], json!([]));
    assert!(body["value"]["unimplemented"].is_array());
}
