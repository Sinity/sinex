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
    run_tests(&mut run, &selected, None).unwrap();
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

fn fixture_run(root: &Path, args: &[&str]) -> (Run, Nextest) {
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

    let mut selected = options(args);
    // The nested fixture owns its build output and does not need durability scratch.
    selected.tmpfs = false;
    selected.env.push((
        "CARGO_TARGET_DIR".into(),
        root.join("build").display().to_string(),
    ));
    let mut run = Run::unrecorded("test-selection", "test", &[]);
    run.root = root.to_owned();
    (run, selected)
}

#[devkit::test]
fn fixture_requirements_follow_the_cargo_graph_including_indirect_users() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let needs = |args: &[&str]| test_selection::test_services(root, &options(args).args);
    assert_eq!(needs(&["-p", "sinex-query", "--lib"]), Services::default());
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
            "package(sinex-transport)"
        ]),
        Services::ALL
    );
    assert_eq!(needs(&["-p", "missing-package"]), Services::ALL);
}
