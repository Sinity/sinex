//! Sinex's schema on devkit's PostgreSQL: the roles, the schema bootstrap
//! (the query-free `sinex-schema apply`), and the environment compile-time
//! checks and tests read.
use crate::Result;
use devkit::pg::{ClusterOptions, Schema, SchemaDatabases, Server};
use std::path::{Path, PathBuf};
use std::process::Command;

/// `sinex_inspector` is the tests' read-only inspection login; each test database
/// grants it SELECT.
pub const ROLES: &[&str] = &["sinex_writer", "sinex_reader", "sinex_inspector"];

/// TimescaleDB settings for a throwaway server; the per-user service is
/// configured the same way by Sinnix.
pub fn cluster_options() -> ClusterOptions {
    ClusterOptions {
        required_extensions: vec!["timescaledb".into(), "vector".into()],
        preload: vec!["timescaledb".into()],
        settings: vec![
            ("timescaledb.telemetry_level".into(), "off".into()),
            ("timescaledb.enable_chunk_skipping".into(), "on".into()),
        ],
    }
}

/// The schema is declared in `crates/sinex-schema`, with its CHECK lists and
/// typed views generated from `crates/sinex-model`; the server version is part
/// of its identity because it decides the catalog.
fn schema_hash(root: &Path, tool: &Path) -> Result<String> {
    let version = Command::new("postgres")
        .arg("--version")
        .output()
        .map_err(|e| format!("postgres --version: {e}"))?;
    if !version.status.success() {
        return Err(format!("postgres --version failed: {}", version.status));
    }
    let version = String::from_utf8(version.stdout).map_err(|e| e.to_string())?;
    let output = run_schema_tool(root, tool, &["hash"])?;
    let declarations = String::from_utf8(output.stdout).map_err(|e| e.to_string())?;
    devkit::pg::schema_hash(&[], &[version.trim(), declarations.trim()])
}

/// Build the query-free schema tool with the dependency features the tests
/// use, so the test build that follows reuses its units. Cargo applies
/// development dependencies, and with them `sinex-features`, to a build that
/// names an example.
fn build_schema_tool(root: &Path) -> Result<PathBuf> {
    let build = devkit::cargo_command()
        .args([
            "build",
            "--locked",
            "--quiet",
            "-p",
            "sinex-schema",
            "--bin",
            "sinex-schema",
            "--example",
            "shared_features",
        ])
        .current_dir(root)
        .output()
        .map_err(|e| format!("sinex-schema build: {e}"))?;
    if !build.status.success() {
        return Err(format!(
            "sinex-schema build failed: {}\n{}",
            build.status,
            String::from_utf8_lossy(&build.stderr)
        ));
    }
    Ok(root.join(crate::target_dir()).join("debug/sinex-schema"))
}

fn run_schema_tool(root: &Path, tool: &Path, args: &[&str]) -> Result<std::process::Output> {
    let output = Command::new(tool)
        .args(args)
        .current_dir(root)
        .output()
        .map_err(|e| format!("{}: {e}", tool.display()))?;
    if !output.status.success() {
        return Err(format!(
            "sinex-schema failed: {}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(output)
}

pub fn schema(root: &Path) -> Result<(String, impl Fn(&Server, &str) -> devkit::pg::Result)> {
    let root = root.canonicalize().map_err(|e| e.to_string())?;
    let tool = build_schema_tool(&root)?;
    let hash = schema_hash(&root, &tool)?;
    Ok((hash, move |server: &Server, database: &str| {
        server.ensure_roles(ROLES)?;
        run_schema_tool(&root, &tool, &["apply", &server.url(database, None)])?;
        Ok(())
    }))
}

/// The server and this schema version's databases, built if needed.
pub fn prepare(root: &Path) -> Result<(Server, SchemaDatabases)> {
    let server = Server::service_or_start(&cluster_options())?;
    server.ensure_roles(ROLES)?;
    let databases = ensure(&server, root)?;
    Ok((server, databases))
}

/// The databases of the schema that `root` declares now.
pub fn ensure(server: &Server, root: &Path) -> Result<SchemaDatabases> {
    let (hash, apply) = schema(root)?;
    server.ensure_schema(&Schema {
        project: "sinex",
        hash,
        bootstrap: &apply,
    })
}

/// Checked staging queries resolve the declared template at compile time;
/// the writer shadows it with its private relation at runtime.
pub fn checked_url(url: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}options=-csearch_path%3Dcore%2Cpublic")
}

/// `DATABASE_URL` for compile-time checks against the schema database, and
/// what tests need to clone the template (`devkit::pg::test_database`).
pub fn env(server: &Server, databases: &SchemaDatabases) -> Vec<(String, String)> {
    let mut env = vec![
        (
            "DATABASE_URL".into(),
            checked_url(&server.url(&databases.schema, None)),
        ),
        ("SINEX_SCHEMA_IDENTITY".into(), databases.schema.clone()),
    ];
    env.extend(server.test_env(&databases.template));
    env.extend(server.pg_env());
    env
}

pub fn exec(root: &Path, command: &[String]) -> Result {
    let (program, args) = command.split_first().ok_or("exec needs a command")?;
    let (server, databases) = prepare(root)?;
    let status = Command::new(program)
        .args(args)
        .envs(env(&server, &databases))
        .status()
        .map_err(|error| format!("{program}: {error}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("{program} exited with {status}"))
    }
}

#[cfg(test)]
mod tests;
