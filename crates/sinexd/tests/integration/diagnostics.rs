use std::process::Command;

#[test]
fn doctor_reports_unavailable_database_and_store_without_the_daemon() {
    let directory = crate::support::scenario_dir();
    let output = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .args([
            "admin",
            "diagnostics",
            "doctor",
            "--database",
            "unsupported://synthetic",
            "--store",
        ])
        .arg(directory.path().join("missing"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ok"], false);
    let checks = report["checks"].as_array().unwrap();
    assert!(
        checks
            .iter()
            .any(|check| check["check"] == "database" && check["ok"] == false)
    );
    assert!(
        checks
            .iter()
            .any(|check| check["check"] == "content store" && check["ok"] == false)
    );
}

#[test]
fn status_refuses_an_unavailable_database() {
    let output = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .args([
            "admin",
            "diagnostics",
            "status",
            "--database",
            "unsupported://synthetic",
        ])
        .output()
        .unwrap();
    // A database that cannot be reached is not running (exit 6); the failure
    // is on standard output for `sinexctl`, the message on standard error.
    assert_eq!(output.status.code(), Some(6), "{output:?}");
    let reported: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reported["error"]["kind"], "not_running", "{reported}");
    assert_eq!(
        reported["error"]["code"], "database_unavailable",
        "{reported}"
    );
    assert!(!output.stderr.is_empty());
}

#[test]
fn daemon_requires_a_named_zone_before_connecting_to_its_database() {
    let directory = crate::support::scenario_dir();
    let run = |zone: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_sinexd"));
        command
            .env("TZ", "XXX0")
            .args(["run", "--database", "unsupported://synthetic", "--store"]);
        command.arg(directory.path().join("store"));
        command.args(["--nats", "unsupported://synthetic", "--tokens"]);
        command.arg(directory.path().join("tokens"));
        if let Some(zone) = zone {
            command.args(["--zone", zone]);
        }
        command.output().unwrap()
    };
    let unresolved = run(None);
    assert!(!unresolved.status.success());
    assert_eq!(
        String::from_utf8_lossy(&unresolved.stderr).trim(),
        "sinexd: system time zone has no IANA name; pass --zone"
    );
    assert!(!directory.path().join("store").exists());
    assert!(!directory.path().join("tokens").exists());

    let named = run(Some("Etc/UTC"));
    assert!(!named.status.success());
    let error = String::from_utf8_lossy(&named.stderr);
    assert!(error.contains("NATS at unsupported://synthetic"), "{error}");
    assert!(!error.contains("IANA"), "{error}");
    assert!(directory.path().join("store").exists());
}

#[test]
fn commands_without_day_settings_do_not_require_a_named_system_zone() {
    let help = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .env("TZ", "XXX0")
        .args(["run", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("--zone"));

    let status = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .env("TZ", "XXX0")
        .args([
            "admin",
            "diagnostics",
            "status",
            "--database",
            "unsupported://synthetic",
        ])
        .output()
        .unwrap();
    assert!(!status.status.success());
    let error = String::from_utf8_lossy(&status.stderr);
    assert!(error.contains("database"), "{error}");
    assert!(!error.contains("IANA"), "{error}");
}

#[devkit::test]
async fn doctor_keeps_search_lag_and_past_failures_informational(db: devkit::pg::TestDatabase) {
    let directory = crate::support::scenario_dir();
    let store = directory.path().join("store");
    let history = directory.path().join("history.zsh");
    std::fs::write(
        &history,
        ": 1600000000:0;synthetic command\n: invalid:0;synthetic malformed command\n",
    )
    .unwrap();
    let database = db.url(None);
    let staged = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .args(["admin", "stage", "--database", &database, "--store"])
        .arg(&store)
        .args(["--zone", "UTC", "--parser", "zsh", "--deadline", "none"])
        .arg(&history)
        .output()
        .unwrap();
    assert!(staged.status.success(), "{staged:?}");
    let report = Command::new(env!("CARGO_BIN_EXE_sinexd"))
        .args([
            "admin",
            "diagnostics",
            "doctor",
            "--database",
            &database,
            "--store",
        ])
        .arg(&store)
        .output()
        .unwrap();
    assert!(report.status.success(), "{report:?}");
    let body: serde_json::Value = serde_json::from_slice(&report.stdout).unwrap();
    let checks = body["checks"].as_array().unwrap();
    let search = checks
        .iter()
        .find(|check| check["check"] == "search index")
        .unwrap();
    assert_eq!(search["ok"], true, "{body}");
    assert!(
        search["detail"].as_str().unwrap().contains("behind"),
        "{body}"
    );
    let failures = checks
        .iter()
        .find(|check| check["check"] == "failures")
        .unwrap();
    assert_eq!(failures["ok"], true, "{body}");
    assert_eq!(
        failures["detail"],
        "1 records failed in the last 24 hours; `sinexctl 'failures where since:24h'` lists them"
    );
    let sources = checks
        .iter()
        .find(|check| check["check"] == "sources")
        .unwrap();
    assert_eq!(sources["ok"], true, "{body}");
    assert_eq!(body["ok"], true, "{body}");
}
