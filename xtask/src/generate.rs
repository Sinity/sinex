use crate::{Result, database};
use devkit::cli::tools::{generated, output};
use std::{collections::BTreeMap, fs, path::Path, process::Command};

fn registrations(prior: &str, live: &str) -> Result<String> {
    if live.trim().is_empty() {
        return Err("deployed registry returned no rows".into());
    }
    let mut records = BTreeMap::new();
    for line in prior.lines().chain(live.lines()) {
        let [kind, name, version, hash] = line.split(' ').collect::<Vec<_>>()[..] else {
            return Err("invalid registration".into());
        };
        let version = version.parse::<u64>().map_err(|e| e.to_string())?;
        if !matches!(kind, "kind" | "source") || name.is_empty() || hash.is_empty() {
            return Err("invalid registration".into());
        }
        if records
            .insert((kind, name, version), hash)
            .is_some_and(|old| old != hash)
        {
            return Err(format!(
                "conflicting deployed definition for {kind} {name} {version}"
            ));
        }
    }
    Ok(records
        .into_iter()
        .map(|((kind, name, version), hash)| format!("{kind} {name} {version} {hash}\n"))
        .collect())
}

fn deployed_registry() -> Result<String> {
    let sql = "SELECT 'kind '||name||' '||version||' '||definition_hash
             FROM registry.event_types WHERE declaring_producer = 'sinex'
             UNION ALL SELECT 'source '||name||' '||version||' '||fingerprint
             FROM registry.source_declarations";
    let live = output(Command::new("sudo").args([
        "-n",
        "-u",
        "sinex",
        "psql",
        "-XAt",
        "-v",
        "ON_ERROR_STOP=1",
        "sinex",
        "-c",
        sql,
    ]))?;
    String::from_utf8(live).map_err(|e| e.to_string())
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

const HISTORY: &str = "crates/sinexd/src/catalog/registered.txt";

// The daemon's catalog test compares the rendered bytes in the test build.
pub fn inputs(check: bool) -> Result {
    let path = Path::new(HISTORY);
    let prior = fs::read_to_string(path).map_err(|e| e.to_string())?;
    let rows = if check {
        registrations("", &prior)?
    } else {
        registrations(&prior, &deployed_registry()?)?
    };
    devkit::cli::tools::operations("sinex-commands")?;
    generated(path, rows.as_bytes(), check)
}

pub fn generate(check: bool) -> Result {
    inputs(check)?;
    let (server, db) = database::prepare(Path::new("."))?;
    let catalog = output(
        devkit::cargo_command()
            .args([
                "run", "--locked", "--quiet", "-p", "sinexd", "--", "admin", "catalog",
            ])
            .envs(database::env(&server, &db)),
    )?;
    generated(Path::new("nix/catalog.json"), &catalog, check)
}
