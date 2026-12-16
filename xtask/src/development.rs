//! Checkout-only daemon and explicitly selected session capture.
use crate::{Result, database, target_dir};
use devkit::{
    Run,
    pg::{Schema, Server},
    process::{Process, development_lock, source_hash_excluding},
};
use std::{
    collections::BTreeSet,
    fs,
    io::{Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const SESSION_PRODUCER: &str = "development-session";

#[derive(Debug, clap::Args)]
pub struct Development {
    #[arg(long)]
    pub watch: bool,
    /// Private directory for content, tokens, and development output.
    #[arg(long)]
    pub output: PathBuf,
    /// Explicit daemon source bindings; no bindings when omitted.
    #[arg(long)]
    pub sources: Option<PathBuf>,
    /// Explicit session captures. Nothing is captured when omitted.
    #[arg(long, value_parser = ["hyprland", "notifications", "players", "clipboard", "integrations", "file-watch"])]
    pub session_source: Vec<String>,
    /// Stop after a bounded observation, useful for smoke runs.
    #[arg(long)]
    pub seconds: Option<u64>,
}

pub(crate) fn ready(socket: &std::path::Path) -> bool {
    let Ok(mut stream) = UnixStream::connect(socket) else {
        return false;
    };
    let timeout = Some(Duration::from_millis(200));
    if stream.set_read_timeout(timeout).is_err() || stream.set_write_timeout(timeout).is_err() {
        return false;
    }
    if stream
        .write_all(b"GET /v1/commands HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .is_err()
    {
        return false;
    }
    let mut response = String::new();
    stream.read_to_string(&mut response).is_ok() && response.starts_with("HTTP/1.1 200")
}

pub fn execute(run: &mut Run, options: &Development) -> Result {
    if options.seconds == Some(0) {
        return Err("seconds must be positive".into());
    }
    let _development_lock = development_lock(&run.root)?;
    fs::create_dir(&options.output).map_err(|e| format!("development output must be new: {e}"))?;
    fs::set_permissions(&options.output, fs::Permissions::from_mode(0o700))
        .map_err(|e| e.to_string())?;
    let output = fs::canonicalize(&options.output).map_err(|e| e.to_string())?;
    let daemon_sources = output.join("daemon-sources.json");
    let session_sources = output.join("session-sources.json");
    let producer_grants = output.join("producer-grants.json");
    let mut prepared = None;
    run.step("services", |run| {
        // Always start an owned cluster. A configured host service is never selected.
        let server = Server::start(&database::cluster_options())?;
        server.ensure_roles(database::ROLES)?;
        let (hash, apply) = database::schema(&run.root)?;
        let databases = server.ensure_schema(&Schema {
            project: "sinex",
            hash,
            bootstrap: &apply,
        })?;
        server.clone_database(&databases.template, "development")?;
        let nats = devkit::nats::Server::start()?;
        prepared = Some((server, databases, nats));
        Ok(())
    })?;
    let (server, databases, nats) = prepared.ok_or("services not started")?;
    let env = database::env(&server, &databases);
    let tokens = output.join("tokens");
    fs::create_dir(&tokens).map_err(|e| e.to_string())?;
    let mut random_source = fs::File::open("/dev/urandom").map_err(|e| e.to_string())?;
    for name in ["read", "agent", "operator"] {
        let mut random = [0u8; 32];
        random_source
            .read_exact(&mut random)
            .map_err(|e| e.to_string())?;
        let token = random
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let path = tokens.join(format!("{name}.token"));
        fs::write(&path, token).map_err(|e| e.to_string())?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).map_err(|e| e.to_string())?;
    }
    // The owned cluster's short socket directory avoids Unix path length limits.
    let socket = server.socket().join("sinexd.sock");
    let store = output.join("store");
    let build = |run: &mut Run| -> Result {
        let mut args = vec!["build", "--locked", "-p", "sinexd"];
        if !options.session_source.is_empty() {
            args.extend(["-p", "sinex-session"]);
        }
        run.cargo_with("build", &args, &env)?;
        Ok(())
    };
    let configure = |run: &Run| -> Result {
        let catalog = read_json(&run.root.join("nix/catalog.json"))?;
        let mut configuration = match &options.sources {
            Some(path) => read_json(path)?,
            None => serde_json::json!({}),
        };
        if options.sources.is_some() {
            fill_derivation_defaults(&mut configuration, &catalog)?;
            write_json(&daemon_sources, &configuration)?;
        }
        let grants = session_configuration(&mut configuration, &catalog, &options.session_source)?;
        write_json(&session_sources, &configuration)?;
        write_json(&producer_grants, &grants)
    };
    let start = |run: &mut Run| -> Result<Vec<Process>> {
        let mut command = Command::new(target_dir().join("debug/sinexd"));
        daemon_arguments(
            &mut command,
            &server.url("development", Some("sinex_writer")),
            &store,
            nats.url(),
            &tokens,
            &socket,
            options.sources.as_ref().map(|_| daemon_sources.as_path()),
        );
        command.arg("--producer-grants").arg(&producer_grants);
        let mut children = vec![Process::start(&mut command)?];
        run.step("readiness", |_| {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if let Some(status) = children[0].poll()? {
                    return Err(format!("daemon exited before readiness: {status}").into());
                }
                if ready(&socket) {
                    println!("development API ready: {}", socket.display());
                    break;
                }
                if Instant::now() >= deadline {
                    return Err("daemon API readiness timed out".into());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Ok(())
        })?;
        if !options.session_source.is_empty() {
            let mut command = Command::new(target_dir().join("debug/sinex-session"));
            session_arguments(
                &mut command,
                nats.url(),
                &store,
                &output.join("session"),
                &session_sources,
            );
            command.env("SINEX_SESSION_SOCKET", server.socket().join("session.sock"));
            children.push(Process::start(&mut command)?);
        }
        fs::write(output.join("runtime.json"),serde_json::to_vec_pretty(&serde_json::json!({"socket":socket,"postgres_socket":server.socket(),"session_socket":server.socket().join("session.sock"),"nats":nats.url(),"processes":children.iter().map(Process::id).collect::<Vec<_>>()})).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
        Ok(children)
    };
    let root = run.root.clone();
    let changes = || -> Result<blake3::Hash> {
        let mut hash = blake3::Hasher::new();
        hash.update(source_hash_excluding(&root, std::slice::from_ref(&output))?.as_bytes());
        if let Some(sources) = &options.sources {
            hash.update(
                &fs::read(sources)
                    .map_err(|e| format!("source bindings {}: {e}", sources.display()))?,
            );
        }
        Ok(hash.finalize())
    };
    let mut observed = changes()?;
    configure(run)?;
    build(run)?;
    let mut children = start(run)?;
    let started = Instant::now();
    loop {
        for child in &mut children {
            if let Some(status) = child.poll()? {
                return Err(format!("development child exited: {status}"));
            }
        }
        if options
            .seconds
            .is_some_and(|s| started.elapsed() >= Duration::from_secs(s))
        {
            return Ok(());
        }
        if options.watch {
            let changed = changes()?;
            if changed != observed {
                let edited = Instant::now();
                std::thread::sleep(Duration::from_millis(200));
                observed = changes()?;
                match configure(run).and_then(|()| build(run)) {
                    Ok(()) => {
                        for child in &mut children {
                            child.stop()?;
                        }
                        children.clear();
                        children = start(run)?;
                        println!(
                            "change detected to ready: {:.3}s",
                            edited.elapsed().as_secs_f64()
                        );
                    }
                    Err(error) => {
                        eprintln!("rebuild failed; running process has previous build: {error}");
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

pub(crate) fn daemon_arguments(
    command: &mut Command,
    database: &str,
    store: &std::path::Path,
    nats: &str,
    tokens: &std::path::Path,
    socket: &std::path::Path,
    sources: Option<&std::path::Path>,
) {
    command
        .args(["run", "--database", database])
        .arg("--store")
        .arg(store)
        .args(["--nats", nats])
        .arg("--tokens")
        .arg(tokens)
        .arg("--socket")
        .arg(socket)
        .args(["--host", "development"]);
    if let Some(sources) = sources {
        command.arg("--sources").arg(sources);
    }
}

fn session_arguments(
    command: &mut Command,
    nats: &str,
    store: &std::path::Path,
    state: &std::path::Path,
    sources: &std::path::Path,
) {
    command
        .args([
            "run",
            "--nats",
            nats,
            "--producer",
            SESSION_PRODUCER,
            "--host",
            "development",
        ])
        .arg("--store")
        .arg(store)
        .arg("--state")
        .arg(state);
    command.arg("--sources").arg(sources);
}

fn read_json(path: &Path) -> Result<serde_json::Value> {
    let bytes = fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|error| format!("{}: {error}", path.display()))
}

fn write_json(path: &Path, value: &serde_json::Value) -> Result {
    let bytes = serde_json::to_vec_pretty(value).map_err(|error| error.to_string())?;
    fs::write(path, bytes).map_err(|error| format!("{}: {error}", path.display()))
}

/// The deployment enables catalog derivations by default. Keep explicit overrides.
fn fill_derivation_defaults(
    configuration: &mut serde_json::Value,
    catalog: &serde_json::Value,
) -> Result {
    let derivations = configuration
        .as_object_mut()
        .ok_or("sources configuration must be an object")?
        .entry("derivations")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or("derivations must be an object")?;
    for derivation in catalog["derivations"]
        .as_array()
        .ok_or("catalog derivations are missing")?
    {
        let name = derivation["name"]
            .as_str()
            .ok_or("derivation has no name")?;
        derivations
            .entry(name)
            .or_insert(serde_json::Value::Bool(true));
    }
    Ok(())
}

/// Use the same selected catalog sources for capture and ingress permissions.
fn session_configuration(
    configuration: &mut serde_json::Value,
    catalog: &serde_json::Value,
    selected: &[String],
) -> Result<serde_json::Value> {
    let root = configuration
        .as_object_mut()
        .ok_or("sources configuration must be an object")?;
    root.remove("staging_roots");
    let configured = root.get("sources").cloned().unwrap_or_default();
    let exclusions = root
        .entry("exclude")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or("source exclusions must be an object")?;
    let mut sources = Vec::new();
    let mut kinds = BTreeSet::new();
    let mut classes = BTreeSet::new();
    for source in catalog["sources"]
        .as_array()
        .ok_or("catalog sources are missing")?
    {
        let discovery = source["discovery"]
            .as_array()
            .ok_or("catalog discovery is missing")?;
        let captures: Vec<_> = discovery
            .iter()
            .filter(|d| d["capture"] == true && d["description"]["captured_by"] == "session")
            .collect();
        if captures.is_empty() {
            continue;
        }
        let allowed = captures.iter().any(|d| {
            selected.iter().any(|name| {
                let format = if name == "integrations" {
                    "integration-socket"
                } else {
                    name.as_str()
                };
                d["format"] == format
            })
        });
        let name = source["name"]
            .as_str()
            .ok_or("catalog source name is missing")?;
        if !allowed {
            exclusions.insert(
                name.into(),
                serde_json::json!({"reason": "not selected for this development session"}),
            );
        } else if exclusions.get(name).is_none_or(serde_json::Value::is_null) {
            sources.push(name);
            let class = source["class"].as_str().ok_or("catalog class is missing")?;
            classes.insert(class);
            if let Some(class) = configured[name]["class"].as_str() {
                classes.insert(class);
            }
            for kind in source["eventTypes"]
                .as_array()
                .ok_or("catalog event types are missing")?
            {
                kinds.insert(kind.as_str().ok_or("catalog event type must be text")?);
            }
        }
    }
    if sources.is_empty() {
        return Ok(serde_json::json!({}));
    }
    Ok(serde_json::json!({
        (SESSION_PRODUCER): {
            "kind_prefixes": [], "classes": [],
            "write": {
                "family": "sinex", "host": "development", "source_prefixes": sources,
                "kind_prefixes": kinds, "classes": classes
            }
        }
    }))
}

#[cfg(test)]
mod tests;
