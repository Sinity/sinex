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

pub fn generate(check: bool) -> Result {
    let path = Path::new("crates/sinexd/src/catalog/registered.txt");
    let prior = fs::read_to_string(path).map_err(|e| e.to_string())?;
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
    let rows = registrations(
        &prior,
        std::str::from_utf8(&live).map_err(|e| e.to_string())?,
    )?;
    let (server, db) = database::prepare(Path::new("."))?;
    let catalog = output(
        devkit::cargo_command()
            .args([
                "run", "--locked", "--quiet", "-p", "sinexd", "--", "admin", "catalog",
            ])
            .envs(database::env(&server, &db)),
    )?;
    let operations = output(devkit::cargo_command().args([
        "run",
        "--locked",
        "--quiet",
        "-p",
        "sinex-commands",
        "--example",
        "operations",
    ]))?;
    generated(path, rows.as_bytes(), check)?;
    generated(Path::new("nix/catalog.json"), &catalog, check)?;
    generated(Path::new("dev/operations.json"), &operations, check)
}
#[cfg(test)]
mod tests;
