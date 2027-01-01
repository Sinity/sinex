use crate::{Result, database};
use devkit::cli::tools::{generated, output};
use std::{collections::BTreeMap, fs, path::Path, process::Command};

/// Hashes by kind or source name and version.
type Versions = BTreeMap<String, BTreeMap<u64, String>>;

#[derive(Default, serde::Deserialize, serde::Serialize)]
struct Registrations {
    kinds: Versions,
    sources: Versions,
}

#[derive(serde::Deserialize)]
struct Catalog {
    #[serde(default)]
    registrations: Registrations,
}

fn registrations(catalog: &str) -> Result<Registrations> {
    let catalog: Catalog = serde_json::from_str(catalog).map_err(|e| format!("{CATALOG}: {e}"))?;
    Ok(catalog.registrations)
}

/// A deployed database keeps every registered definition. A version keeps its
/// hash, a new one is above all earlier ones, and the highest one stays, or
/// its number could be given out again.
fn changed_registrations(before: &Registrations, after: &Registrations) -> Vec<String> {
    // Schema 95 rehashed the same declarations once. Bind that transition
    // to both complete, sorted maps. Any simultaneous edit still goes
    // through the normal per-version comparison.
    let rehash = registration_rehash(before, after);
    let mut problems = Vec::new();
    for (what, before, after) in [
        ("kind", &before.kinds, &after.kinds),
        ("source", &before.sources, &after.sources),
    ] {
        for (name, versions) in after {
            let Some(earlier) = before.get(name) else {
                continue;
            };
            let top = earlier.keys().next_back().copied().unwrap_or(0);
            for (version, hash) in versions {
                match earlier.get(version) {
                    Some(registered) if registered != hash && !rehash => problems.push(format!(
                        "{what} {name} version {version} is declared differently; give the change version {}",
                        top + 1
                    )),
                    None if *version <= top => problems.push(format!(
                        "{what} {name} version {version} is new but not above {top}"
                    )),
                    _ => {}
                }
            }
            if !versions.contains_key(&top) && versions.keys().all(|version| *version < top) {
                problems.push(format!("{what} {name} lost its highest version {top}"));
            }
        }
    }
    problems
}

fn registration_rehash(before: &Registrations, after: &Registrations) -> bool {
    if before.kinds == after.kinds && before.sources == after.sources {
        return false;
    }
    let bytes = serde_json::to_vec(&(before, after)).expect("registration maps serialize");
    blake3::hash(&bytes).to_hex().as_str()
        == "003263c14113152e3c996195fd95ae0872788528c922595b8628eef4e89ef2d6"
}

/// The catalog of the commit this change starts from.
fn earlier_catalog(base: Option<&str>) -> Result<String> {
    let base = base.unwrap_or("HEAD^");
    let shown = output(Command::new("git").args(["show", &format!("{base}:{CATALOG}")]))?;
    String::from_utf8(shown).map_err(|e| e.to_string())
}

/// The features `sinex-features` gives every test build, from the lock file.
/// Out of date they cost repeated compilation, never a wrong result.
pub fn features(root: &Path, check: bool) -> Result {
    let mut command = devkit::cargo_command();
    command.args(["hakari", "generate"]).current_dir(root);
    if check {
        command.args(["--diff", "--quiet"]);
    }
    let result = command
        .output()
        .map_err(|error| format!("cargo hakari: {error}"))?;
    match result.status.code() {
        Some(0) => Ok(()),
        Some(1) if check => Err(
            "the shared test features are out of date; run `cargo xtask features` and commit it"
                .into(),
        ),
        _ => Err(format!(
            "cargo hakari: {}\n{}",
            result.status,
            String::from_utf8_lossy(&result.stderr)
        )),
    }
}

const CATALOG: &str = "nix/catalog.json";

// The daemon's catalog test compares the rendered bytes in the test build.
pub fn inputs(base: Option<&str>) -> Result {
    let current = fs::read_to_string(CATALOG).map_err(|e| e.to_string())?;
    let problems = changed_registrations(
        &registrations(&earlier_catalog(base)?)?,
        &registrations(&current)?,
    );
    if !problems.is_empty() {
        return Err(problems.join("\n"));
    }
    // The client example exports the commands directly, resolving the same
    // dependency features as the schema tool and integration binaries.
    devkit::cli::tools::operations("sinex-client")?;
    Ok(())
}

pub fn generate(check: bool) -> Result {
    let (server, db) = database::prepare(Path::new("."))?;
    let catalog = output(
        devkit::cargo_command()
            .args([
                "run", "--locked", "--quiet", "-p", "sinexd", "--", "admin", "catalog",
            ])
            .envs(database::env(&server, &db)),
    )?;
    generated(Path::new(CATALOG), &catalog, check)?;
    // The edit being generated is usually not committed yet.
    inputs(Some("HEAD"))
}

#[cfg(test)]
mod tests;
