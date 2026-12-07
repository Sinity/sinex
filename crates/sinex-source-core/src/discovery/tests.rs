use super::*;

#[devkit::test]
fn capture_accepts_daemon_sections_without_executing_them() {
    let config: Configuration = serde_json::from_value(
        serde_json::json!({"sources":{},"signals":{"interrupt_budget_per_hour":3}}),
    )
    .unwrap();
    assert_eq!(config.signals["interrupt_budget_per_hour"], 3);
    assert!(
        serde_json::from_value::<Configuration>(
            serde_json::json!({"unknown_capture_setting":true})
        )
        .is_err()
    );
}

#[devkit::test]
fn empty_xdg_roots_fall_back_to_home() {
    let environment = BTreeMap::from([
        ("HOME".to_owned(), "/home/fixture".to_owned()),
        ("XDG_DATA_HOME".to_owned(), String::new()),
        ("XDG_CONFIG_HOME".to_owned(), String::new()),
        ("XDG_RUNTIME_DIR".to_owned(), String::new()),
    ]);
    let context = DiscoveryContext::from_environment("fixture", "/spool".into(), environment);
    assert_eq!(
        context.data_home.as_deref(),
        Some(std::path::Path::new("/home/fixture/.local/share"))
    );
    assert_eq!(
        context.config_home.as_deref(),
        Some(std::path::Path::new("/home/fixture/.config"))
    );
    assert_eq!(context.runtime_dir, None);
}
