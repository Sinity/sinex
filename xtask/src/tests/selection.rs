use super::*;
use std::{fs, path::Path};

fn package(root: &Path, directory: &str, name: &str, manifest: &str, source: &str, bin: bool) {
    let path = root.join(directory);
    fs::create_dir_all(path.join("src")).unwrap();
    fs::write(
        path.join("Cargo.toml"),
        format!("[package]\nname='{name}'\nversion='0.1.0'\nedition='2024'\n{manifest}"),
    )
    .unwrap();
    fs::write(
        path.join(if bin { "src/main.rs" } else { "src/lib.rs" }),
        source,
    )
    .unwrap();
}

#[devkit::test]
fn focused_tests_run_without_the_unselected_schema_tool() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers=['parser','schema']\nresolver='3'\n",
    )
    .unwrap();
    package(
        root,
        "parser",
        "parser",
        "",
        "#[test] fn selected() {}\n#[test] fn other() { panic!() }\n",
        false,
    );
    package(
        root,
        "schema",
        "sinex-schema",
        "",
        "compile_error!(\"unrelated schema tool\");\n",
        true,
    );
    let (mut run, selected) = fixture_run(root, &["-p", "parser", "--lib", "-E", "test(selected)"]);
    run_tests(&mut run, &selected, false).unwrap();
    let mut outcomes: Vec<_> = run
        .tests
        .iter()
        .map(|t| (t.name.as_str(), t.status))
        .collect();
    outcomes.sort_by_key(|(name, _)| *name);
    assert_eq!(
        outcomes,
        [
            ("other", devkit::TestStatus::Filtered),
            ("selected", devkit::TestStatus::Passed)
        ]
    );
}

#[devkit::test]
fn package_and_target_flags_build_only_selected_tests() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers=['model','store','sources','daemon','unrelated']\nresolver='3'\n",
    )
    .unwrap();
    package(
        root,
        "model",
        "sinex-model",
        "",
        "pub const VALUE:usize=42;\n#[cfg(test)] mod query { #[test] fn selected_model() {} }\n",
        false,
    );
    package(
        root,
        "sources",
        "sinex-sources",
        "[features]\ndefault=[]\nfull=[]\n",
        "pub fn value()->usize { if cfg!(feature=\"full\") {42} else {0} }\n#[cfg(test)] mod sources { mod analysis { #[test] fn selected_source() { assert_eq!(crate::value(),42); } } }\n",
        false,
    );
    package(
        root,
        "store",
        "sinex-store",
        "[dependencies]\nsinex-model={path='../model'}\nsinex-sources={path='../sources'}\n",
        "#[cfg(test)] mod query { #[test] fn selected_store() { assert_eq!(sinex_sources::value(),sinex_model::VALUE); } }\n",
        false,
    );
    package(
        root,
        "daemon",
        "sinexd",
        "[dependencies]\nsinex-sources={path='../sources',features=['full']}\n",
        "#[cfg(not(test))] compile_error!(\"the normal daemon executable is not needed\");\nfn main() {}\n#[cfg(test)] mod analysis { mod recall { #[test] fn selected_request() { assert_eq!(sinex_sources::value(),42); } } }\n",
        true,
    );
    package(
        root,
        "unrelated",
        "unrelated",
        "",
        "compile_error!(\"an unrelated package must not compile\");\n",
        false,
    );
    for (path, message) in [
        (
            "daemon/tests/unselected.rs",
            "an unselected integration target must not compile",
        ),
        (
            "daemon/src/bin/helper.rs",
            "an unselected helper binary must not compile",
        ),
        (
            "daemon/examples/unselected.rs",
            "an unselected example must not compile",
        ),
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            path,
            format!("compile_error!({message:?});\nfn main() {{}}\n"),
        )
        .unwrap();
    }
    let (mut run, selected) = fixture_run(
        root,
        &[
            "-p",
            "sinex-model",
            "-p",
            "sinex-store",
            "-p",
            "sinex-sources",
            "-p",
            "sinexd",
            "--lib",
            "--bin",
            "sinexd",
            "-E",
            "test(query::) | test(sources::analysis::) | test(analysis::recall::)",
        ],
    );
    let result = run.nextest("selected", &selected);
    assert!(result.is_ok(), "{result:?}\n{:?}", run.failure);
    let mut names: Vec<_> = run.tests.iter().map(|test| test.name.as_str()).collect();
    names.sort();
    assert_eq!(
        names,
        [
            "analysis::recall::selected_request",
            "query::selected_model",
            "query::selected_store",
            "sources::analysis::selected_source",
        ],
    );
    assert!(
        run.tests
            .iter()
            .all(|test| test.status == devkit::TestStatus::Passed)
    );
}

fn lock_fixture(root: &Path) {
    let lock = devkit::cargo_command()
        .args(["generate-lockfile", "--offline"])
        .current_dir(root)
        .output()
        .unwrap();
    assert!(
        lock.status.success(),
        "{}",
        String::from_utf8_lossy(&lock.stderr)
    );
}

fn fixture_run(root: &Path, args: &[&str]) -> (Run, Nextest) {
    lock_fixture(root);
    let mut selected = options(args);
    // The nested fixture owns its build output and does not need durability scratch.
    selected.tmpfs = false;
    selected.env.extend(fixture_build(root));
    let mut run = Run::unrecorded("test-selection", "test", &[]);
    run.root = root.to_owned();
    (run, selected)
}

#[devkit::test]
fn fixture_requirements_follow_the_cargo_graph_including_indirect_users() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let needs = |args: &[&str]| test_selection::test_services(root, &options(args).args);
    assert_eq!(
        needs(&["-p", "sinex-query", "--lib", "--no-fail-fast"]),
        Services::default()
    );
    assert_eq!(
        needs(&[
            "-p",
            "sinex-derivations",
            "--lib",
            "-E",
            "test(suspend_closes_open_focus_interval)",
            "--build-jobs",
            "2",
            "--test-threads",
            "2",
        ]),
        Services::default()
    );
    assert_eq!(needs(&["-p", "sinex-schema", "--lib"]), Services::DATABASE);
    assert_eq!(needs(&["-p", "sinex-library"]), Services::DATABASE);
    assert_eq!(
        needs(&["-p", "sinex-transport"]),
        Services {
            database: false,
            nats: true
        }
    );
    assert_eq!(
        needs(&[
            "-p",
            "sinex-transport",
            "-p",
            "sinex-store",
            "-E",
            "package(sinex-transport)",
            "--build-jobs",
            "2",
            "--test-threads",
            "2",
        ]),
        Services::ALL
    );
    assert_eq!(needs(&["-p", "missing-package"]), Services::ALL);
}

#[devkit::test]
fn fixture_requirements_follow_features_in_focused_and_affected_builds() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers=['app','full','db','broker']\nresolver='2'\n",
    )
    .unwrap();
    package(root, "db", "sqlx", "", "", false);
    package(root, "broker", "async-nats", "", "", false);
    package(
        root,
        "app",
        "app",
        "[features]\njetstream=['dep:broker']\n\
         [dev-dependencies]\ndb={package='sqlx',path='../db'}\n\
         [build-dependencies]\nbroker={package='async-nats',path='../broker',optional=true}\n",
        "",
        false,
    );
    fs::write(root.join("app/build.rs"), "fn main() {}\n").unwrap();
    package(
        root,
        "full",
        "full",
        "[features]\ndefault=['app/jetstream']\n[dependencies]\napp={path='../app'}\n",
        "",
        false,
    );
    fs::create_dir(root.join("app/tests")).unwrap();
    let test_source = root.join("app/tests/sample.rs");
    fs::write(&test_source, "#[test] fn sample() {}\n").unwrap();
    lock_fixture(root);

    let focused = |features: &[&str]| {
        let mut args = vec!["-p", "app", "--lib", "--build-jobs", "2"];
        args.extend_from_slice(features);
        test_selection::test_services(root, &options(&args).args)
    };
    assert_eq!(focused(&[]), Services::DATABASE);
    assert_eq!(focused(&["-F", "app/jetstream"]), Services::ALL);
    assert_eq!(focused(&["--all-features"]), Services::ALL);
    assert_eq!(focused(&["-p", "full"]), Services::ALL);
    assert_eq!(
        focused(&["-p", "full", "--no-default-features"]),
        Services::DATABASE
    );

    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
            ])
            .args(args)
            .current_dir(root)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-q"]);
    git(&["add", "."]);
    git(&["commit", "--no-gpg-sign", "-qm", "fixture"]);
    let plan = || {
        let mut run = Run::unrecorded("fixture", "test", &[]);
        run.root = root.into();
        run.tree = devkit::Tree::observe(root);
        run.select_tests("test", options(&["--base", "HEAD"]))
            .unwrap()
    };
    assert!(plan().comparison().unwrap().plan.selection.is_empty());
    fs::write(&test_source, "#[test] fn sample_changed() {}\n").unwrap();
    let affected = test_selection::affected_arguments(root, &plan().comparison().unwrap().plan);
    assert_eq!(affected.services, Services::ALL);
    assert_eq!(affected.args, ["-p", "app", "--features", "app/jetstream",]);
}

#[devkit::test]
fn daemon_integration_launches_current_clients_without_running_their_tests() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers=['sinexd','sinexctl','sinex-capture','unrelated']\nresolver='3'\n",
    )
    .unwrap();
    package(
        root,
        "unrelated",
        "unrelated",
        "",
        "compile_error!(\"unselected\");",
        true,
    );
    package(root, "sinexd", "sinexd", "", "fn main() {}", true);
    for name in ["sinexctl", "sinex-capture"] {
        package(
            root,
            name,
            name,
            "",
            "#[cfg(test)] compile_error!(\"client tests not selected\"); fn main() { print!(\"candidate\"); }",
            true,
        );
    }
    fs::create_dir(root.join("sinexd/tests")).unwrap();
    fs::write(
        root.join("sinexd/tests/integration.rs"),
        r#"
        #[test]
        fn launches_both() {
            for name in ["sinexctl", "sinex-capture"] {
                let path = std::path::Path::new(env!("CARGO_BIN_EXE_sinexd")).with_file_name(name);
                let out = std::process::Command::new(path).output().unwrap();
                assert!(out.status.success());
                assert_eq!(out.stdout, b"candidate");
            }
        }
    "#,
    )
    .unwrap();
    let (mut run, options) = fixture_run(
        root,
        &["-p", "sinexd", "--test", "integration", "--no-fail-fast"],
    );
    // The existing executable must not satisfy this run. Cargo should replace
    // it with the current client even though only the daemon is selected.
    let debug = root.join("build/debug");
    fs::create_dir_all(&debug).unwrap();
    fs::write(debug.join("sinex-capture"), b"stale").unwrap();
    run_tests(&mut run, &options, false).unwrap();
    assert!(
        run.tests
            .iter()
            .any(|test| test.name == "launches_both" && test.status == devkit::TestStatus::Passed)
    );
}

#[test]
fn integration_binaries_follow_package_and_target_selection() {
    let missing = |args: &[&str]| test_selection::missing_binaries(&options(args).args);
    for flag in [
        "--no-fail-fast",
        "--fail-fast",
        "--retries=2",
        "--max-fail=3",
    ] {
        assert_eq!(
            missing(&["-p", "sinexd", flag]),
            ["sinexctl", "sinex-capture"]
        );
    }
    assert_eq!(
        missing(&["--workspace", "--exclude", "sinex-capture"]),
        ["sinex-capture"]
    );
    for unknown in ["--unknown", "--future-option=3"] {
        assert_eq!(
            missing(&["-p", "sinexd", unknown]),
            ["sinexd", "sinexctl", "sinex-capture"]
        );
    }
    assert_eq!(missing(&["-p", "sinexd"]), ["sinexctl", "sinex-capture"]);
    assert_eq!(
        missing(&["-p", "sinexd", "-p", "sinexctl", "--tests"]),
        ["sinex-capture"]
    );
    assert_eq!(
        missing(&["-p", "sinexctl", "-E", "test(offline)"]),
        ["sinexd"]
    );
    for args in [
        &["-p", "sinexd", "--bin", "sinexd"][..],
        &["-p", "sinexctl", "--lib"],
        &["-p", "sinexd", "-p", "sinexctl", "-p", "sinex-capture"],
        &["--workspace"],
        &[
            "--profile",
            "fuzz",
            "--cargo-profile",
            "release",
            "-p",
            "sinex-fuzz",
        ],
        &["-p", "sinex-store", "--base", "HEAD"],
        &["-p", "sinex-store"],
    ] {
        assert!(missing(args).is_empty(), "{args:?}");
    }
}

#[devkit::test]
fn landing_builds_ordinary_tests_but_executes_only_safety_cases() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers=['schema','sealing','daemon']\nresolver='3'\n",
    )
    .unwrap();
    for (directory, name) in [("schema", "sinex-schema"), ("sealing", "sinex-sealing")] {
        package(
            root,
            directory,
            name,
            "",
            "#[test] fn invariant() {}",
            false,
        );
    }
    package(
        root,
        "daemon",
        "sinexd",
        "",
        r#"
        #[test] fn ordinary() { panic!() }
        mod catalog { #[test] fn committed_catalog_is_current() {} }
        #[test] fn crash_preserves_data() {}
    "#,
        false,
    );
    let (mut run, selected) = fixture_run(root, &["--workspace", "-E", SAFETY]);
    run.nextest("test", &selected).unwrap();
    let passed = run
        .tests
        .iter()
        .filter(|case| case.status == devkit::TestStatus::Passed)
        .count();
    assert_eq!(passed, 4);
    assert!(
        run.tests
            .iter()
            .any(|case| case.name == "ordinary" && case.status == devkit::TestStatus::Filtered)
    );
}

#[test]
fn sibling_programs_share_the_tests_cargo_output_directory() {
    let args = options(&[
        "-p",
        "sinexd",
        "--profile",
        "ci",
        "--cargo-profile=release",
        "--target-dir",
        "out",
        "--",
        "--target=unused",
    ]);
    assert_eq!(
        test_selection::binary_build_options(&args.args).unwrap(),
        ["--profile", "release", "--target-dir", "out"]
    );
}
