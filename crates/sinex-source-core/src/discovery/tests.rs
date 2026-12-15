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

#[devkit::test]
fn configured_roots_and_environment_win_over_the_process() {
    let configuration: Configuration = serde_json::from_value(serde_json::json!({
        "discovery": {
            "home": "/home/configured",
            "runtimeDir": "/run/user/1000",
            "inputRoots": {"notes": ["/srv/notes"]},
            "inputs": {"zsh": ["/home/configured/.zsh_history"]},
            "environment": {"HISTFILE": "/home/configured/.histfile"},
            "watch": ["/home/configured/watched"]
        },
        "exclude": {"media.spotify-history": {"reason": "fixture"}}
    }))
    .unwrap();
    let process = BTreeMap::from([
        ("HOME".to_owned(), "/root".to_owned()),
        ("XDG_DATA_HOME".to_owned(), "/root/.local/share".to_owned()),
        ("XDG_RUNTIME_DIR".to_owned(), "/run/user/0".to_owned()),
        ("HISTFILE".to_owned(), "/root/.histfile".to_owned()),
        (
            "DBUS_SESSION_BUS_ADDRESS".to_owned(),
            "unix:path=/bus".to_owned(),
        ),
    ]);
    let context = configuration.resolve("node", "/spool".into(), process.clone(), &[]);
    assert_eq!(context.host, "node");
    assert_eq!(context.spool, std::path::Path::new("/spool"));
    assert_eq!(
        context.home.as_deref(),
        Some(std::path::Path::new("/home/configured"))
    );
    assert_eq!(
        context.data_home.as_deref(),
        Some(std::path::Path::new("/home/configured/.local/share"))
    );
    assert_eq!(
        context.config_home.as_deref(),
        Some(std::path::Path::new("/home/configured/.config"))
    );
    assert_eq!(
        context.runtime_dir.as_deref(),
        Some(std::path::Path::new("/run/user/1000"))
    );
    assert_eq!(context.input_roots["notes"], [PathBuf::from("/srv/notes")]);
    assert_eq!(
        context.inputs["zsh"],
        [PathBuf::from("/home/configured/.zsh_history")]
    );
    assert_eq!(
        context.environment["HISTFILE"],
        "/home/configured/.histfile"
    );
    // Process facts the deployment says nothing about remain.
    assert_eq!(
        context.environment["DBUS_SESSION_BUS_ADDRESS"],
        "unix:path=/bus"
    );
    assert!(context.exclude.contains_key("media.spotify-history"));
    assert_eq!(context.watch, [PathBuf::from("/home/configured/watched")]);

    // An explicit command-line watch replaces the configured roots.
    let context = configuration.resolve(
        "node",
        "/spool".into(),
        process.clone(),
        &[PathBuf::from("/cli/watched")],
    );
    assert_eq!(context.watch, [PathBuf::from("/cli/watched")]);

    // Without configured paths, the process's own fill them.
    let context = Configuration::default().resolve("node", "/spool".into(), process, &[]);
    assert_eq!(context.home.as_deref(), Some(std::path::Path::new("/root")));
    assert_eq!(
        context.data_home.as_deref(),
        Some(std::path::Path::new("/root/.local/share"))
    );
    assert_eq!(
        context.runtime_dir.as_deref(),
        Some(std::path::Path::new("/run/user/0"))
    );
}
