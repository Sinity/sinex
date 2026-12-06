//! Restrict plain changed runs to the workspace packages that own their tests.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use devkit::select::Workspace;

use crate::Result;

pub(crate) fn plain_affected_base(args: &[String]) -> Option<&str> {
    match args {
        [flag] if flag == "--changed" => Some("origin/master"),
        [flag] => flag.strip_prefix("--base="),
        [flag, base] if flag == "--base" && !base.starts_with('-') => Some(base),
        _ => None,
    }
}

pub(crate) fn affected_arguments(root: &Path, base: &str) -> Result<Option<Vec<String>>> {
    let root = root.canonicalize().map_err(|error| error.to_string())?;
    let workspace = Workspace::read(&root)?;
    let selection = workspace.changed(base)?;
    if selection.is_empty() {
        return Ok(None);
    }
    let mut args = vec!["--locked".into()];
    if let Some(packages) = workspace.packages_to_build(&selection) {
        let scoped: Vec<String> = packages
            .into_iter()
            .flat_map(|name| ["-p".to_owned(), name])
            .collect();
        if let Ok(scoped) = preserve_features(&root, scoped) {
            args.extend(scoped);
        }
    }
    if let Some(filter) = selection.filterset() {
        args.extend(["-E".into(), filter]);
    }
    Ok(Some(args))
}

/// Retain the full test run's local features. Cargo can reject a qualified
/// feature outside the selected member's direct dependencies. In that case,
/// or if it resolves a different set, the caller still builds the workspace.
fn preserve_features(root: &Path, mut scoped: Vec<String>) -> Result<Vec<String>> {
    let full = local_features(root, &["--workspace".into()])?;
    let narrow = local_features(root, &scoped)?;
    let missing: Vec<_> = narrow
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
        local_features(root, &scoped)?
    };
    if narrow
        .iter()
        .any(|(name, features)| full.get(name) != Some(features))
    {
        return Err("scoped test build changes local features".into());
    }
    Ok(scoped)
}

type Features = BTreeMap<String, BTreeSet<String>>;

fn local_features(root: &Path, scope: &[String]) -> Result<Features> {
    let output = devkit::cargo_command()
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
        .args(scope)
        .current_dir(root)
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into());
    }
    let tree = std::str::from_utf8(&output.stdout).map_err(|error| error.to_string())?;
    let mut features = Features::new();
    for line in tree.lines() {
        let Some((package, enabled)) = line.split_once('|') else {
            continue;
        };
        let Some((name, location)) = package.split_once(' ') else {
            continue;
        };
        let Some((_, location)) = location.rsplit_once(" (") else {
            continue;
        };
        let Some(location) = location.strip_suffix(')') else {
            continue;
        };
        if Path::new(location).starts_with(root) {
            features.entry(name.into()).or_default().extend(
                enabled
                    .trim_end_matches(" (*)")
                    .split(',')
                    .filter(|feature| !feature.is_empty())
                    .map(str::to_owned),
            );
        }
    }
    Ok(features)
}
