//! Cargo selects the build graph. Nextest filters narrow execution within it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use devkit::select::Workspace;

use crate::Result;

#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub(crate) struct Services {
    pub database: bool,
    pub nats: bool,
}

impl Services {
    pub const ALL: Self = Self {
        database: true,
        nats: true,
    };
    pub const DATABASE: Self = Self {
        database: true,
        nats: false,
    };
}

/// A focused test command and its already resolved fixture requirements.
pub(crate) struct Affected {
    pub args: Vec<String>,
    pub services: Services,
}

/// Unknown flags or packages keep both services. Never infer that a build
/// is database-free from a nextest filter or from a failed Cargo invocation.
pub(crate) fn test_services(root: &Path, args: &[String]) -> Services {
    let Some(scope) = crate::arguments::test_scope(args) else {
        return Services::ALL;
    };
    let mut args = scope.package_arguments();
    args.extend(scope.feature_arguments());
    let Ok(graph) = test_graph(root, &args) else {
        return Services::ALL;
    };
    if scope
        .packages()
        .iter()
        .all(|name| graph.features.contains_key(name))
    {
        graph.services
    } else {
        Services::ALL
    }
}

/// Integration tests launch these workspace binaries beside their own.
/// Cargo supplies the selected packages' binaries, but has no dependency
/// edge for a sibling executable launched at runtime.
pub(crate) fn missing_binaries(args: &[String]) -> Vec<&'static str> {
    let all = || vec!["sinexd", "sinexctl", "sinex-capture"];
    let Some(scope) = crate::arguments::test_selection(args) else {
        return all();
    };
    if !scope.runs_integration() {
        return Vec::new();
    }
    match (
        scope.selects("sinexd"),
        scope.selects("sinexctl"),
        scope.selects("sinex-capture"),
    ) {
        (Some(true), Some(cli), Some(capture)) => {
            let mut missing = Vec::new();
            if !cli {
                missing.push("sinexctl");
            }
            if !capture {
                missing.push("sinex-capture");
            }
            missing
        }
        (Some(false), Some(true), _) => vec!["sinexd"],
        (Some(false), Some(false), _) => Vec::new(),
        _ => all(),
    }
}

/// A separately built executable must land beside the selected tests.
/// Nextest's --profile configures the runner, --cargo-profile configures Cargo.
pub(crate) fn binary_build_options(args: &[String]) -> Result<Vec<&str>> {
    let mut flags = args
        .iter()
        .map(String::as_str)
        .take_while(|arg| *arg != "--");
    let mut build = Vec::new();
    while let Some(arg) = flags.next() {
        let (key, inline) = arg
            .split_once('=')
            .map_or((arg, None), |(key, value)| (key, Some(value)));
        match key {
            "-r" | "--release" => build.push("--release"),
            "--cargo-profile" | "--target-dir" | "--target" | "--config" | "--manifest-path" => {
                let value = inline
                    .or_else(|| flags.next())
                    .ok_or_else(|| format!("{key} needs a value"))?;
                build.extend([
                    if key == "--cargo-profile" {
                        "--profile"
                    } else {
                        key
                    },
                    value,
                ]);
            }
            _ => {}
        }
    }
    Ok(build)
}

pub(crate) fn plain_affected_base(args: &[String]) -> Option<&str> {
    match args {
        [flag] if flag == "--changed" => Some("origin/master"),
        [flag] => flag.strip_prefix("--base="),
        [flag, base] if flag == "--base" && !base.starts_with('-') => Some(base),
        _ => None,
    }
}

pub(crate) fn affected_arguments(root: &Path, base: &str) -> Result<Option<Affected>> {
    let root = root.canonicalize().map_err(|error| error.to_string())?;
    let workspace = Workspace::read(&root)?;
    let selection = workspace.changed(base)?;
    if selection.is_empty() {
        return Ok(None);
    }
    let mut args = vec!["--locked".into()];
    let mut services = Services::ALL;
    if let Some(packages) = workspace.packages_to_build(&selection) {
        let scoped: Vec<String> = packages
            .into_iter()
            .flat_map(|name| ["-p".to_owned(), name])
            .collect();
        if let Ok((scoped, needs)) = preserve_features(&root, scoped) {
            args.extend(scoped);
            services = needs;
        }
    }
    if args.len() == 1 {
        // Keep devkit from narrowing a workspace fallback back to the
        // packages whose feature resolution we just rejected.
        args.push("--workspace".into());
    }
    Ok(Some(Affected { args, services }))
}

/// Retain the full test run's local features. Cargo can reject a qualified
/// feature outside the selected member's direct dependencies. In that case,
/// or if it resolves a different set, the caller still builds the workspace.
fn preserve_features(root: &Path, mut scoped: Vec<String>) -> Result<(Vec<String>, Services)> {
    let full = test_graph(root, &["--workspace".into()])?.features;
    let narrow = test_graph(root, &scoped)?;
    let missing: Vec<_> = narrow
        .features
        .iter()
        .flat_map(|(name, features)| {
            full.get(name)
                .into_iter()
                .flat_map(move |expected| expected.difference(features))
                .map(move |feature| format!("{name}/{feature}"))
        })
        .collect();
    let narrow = if missing.is_empty() {
        narrow
    } else {
        scoped.extend(["--features".into(), missing.join(",")]);
        test_graph(root, &scoped)?
    };
    if narrow
        .features
        .iter()
        .any(|(name, features)| full.get(name) != Some(features))
    {
        return Err("scoped test build changes local features".into());
    }
    Ok((scoped, narrow.services))
}

type Features = BTreeMap<String, BTreeSet<String>>;

#[derive(Default)]
struct TestGraph {
    features: Features,
    services: Services,
}

/// Read test dependencies and local features together, under the selected
/// packages' feature resolution. This includes build and development edges.
fn test_graph(root: &Path, scope: &[String]) -> Result<TestGraph> {
    let root = root.canonicalize().map_err(|error| error.to_string())?;
    let tree = |prune: &[&str]| {
        devkit::cargo_command()
            .args([
                "tree",
                "--locked",
                "--prefix",
                "none",
                "--format",
                "{p}|{f}",
                "-e",
                "normal,build,dev",
            ])
            .args(prune)
            .args(scope)
            .current_dir(&root)
            .output()
            .map_err(|error| error.to_string())
    };
    // The feature plan names packages, SQLx among them, that a test build
    // does not use because of it. Cargo refuses to prune a package that the
    // selection does not contain.
    let mut output = tree(&["--prune", crate::boundaries::FEATURE_PLAN])?;
    if !output.status.success() {
        output = tree(&[])?;
    }
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into());
    }
    let tree = std::str::from_utf8(&output.stdout).map_err(|error| error.to_string())?;
    let mut graph = TestGraph::default();
    for line in tree.lines().filter(|line| !line.is_empty()) {
        let (package, enabled) = line.split_once('|').ok_or("unexpected cargo tree output")?;
        let (name, location) = package
            .split_once(' ')
            .ok_or("missing cargo tree package")?;
        // The schema tool has no checked queries, but its tests clone the
        // real template. Transport tests share one run-owned JetStream server.
        graph.services.database |=
            crate::boundaries::database_dependency(name) || name == "sinex-schema";
        graph.services.nats |= matches!(name, "async-nats" | "sinex-transport");
        let Some((_, location)) = location.rsplit_once(" (") else {
            continue;
        };
        let Some(location) = location.strip_suffix(')') else {
            continue;
        };
        if Path::new(location).starts_with(&root) {
            graph.features.entry(name.into()).or_default().extend(
                enabled
                    .trim_end_matches(" (*)")
                    .split(',')
                    .filter(|feature| !feature.is_empty())
                    .map(str::to_owned),
            );
        }
    }
    if graph.features.is_empty() {
        return Err("cargo tree returned no workspace packages".into());
    }
    Ok(graph)
}
