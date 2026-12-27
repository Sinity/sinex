//! Checkout-only daemon and explicitly selected session capture.
use crate::{Result, database, target_dir};
use devkit::{
    Run,
    pg::{SchemaDatabases, Server},
    process::{Process, development_lock},
    serve::{Replaced, SourceWatch, Stack},
};
use std::{
    collections::BTreeSet,
    fs,
    io::{Read, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        net::UnixStream,
    },
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

/// What the daemon and the session producer are built from.
const INPUTS: &[&str] = &[
    ".cargo",
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    "crates",
    "nix/catalog.json",
];
/// The daemon's database in the output directory's cluster.
const DATABASE: &str = "development";
const SESSION_PRODUCER: &str = "development-session";

#[derive(Debug, clap::Args)]
pub struct Development {
    /// Rebuild and restart after source edits. A build that fails, or does not
    /// start, leaves the previous one serving.
    #[arg(long)]
    pub watch: bool,
    /// Private directory for the stack's data and tokens. A later run with the
    /// same directory continues with them.
    #[arg(long)]
    pub output: PathBuf,
    /// Explicit daemon source bindings; no bindings when omitted.
    #[arg(long)]
    pub sources: Option<PathBuf>,
    /// Explicit session captures. Nothing is captured when omitted.
    #[arg(long, value_parser = ["hyprland", "dbus", "clipboard", "integrations", "file-watch"])]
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

/// Creates the output directory, or accepts one an earlier run left. The
/// database decides: without it the other files belong to data that is gone.
fn open_output(path: &Path) -> Result<PathBuf> {
    let error = |error: std::io::Error| format!("{}: {error}", path.display());
    match fs::create_dir(path) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(error(e)),
        _ => {}
    }
    let holds = |name: &str| path.join(name).exists();
    let empty = fs::read_dir(path).map_err(error)?.next().is_none();
    if !empty && !holds("postgres") && !holds("postgres.partial") {
        return Err(format!(
            "{} holds no development stack; name a new directory",
            path.display()
        ));
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(error)?;
    fs::canonicalize(path).map_err(error)
}

/// One token file per access class, kept between runs so clients stay valid.
fn ensure_tokens(tokens: &Path) -> Result {
    fs::create_dir_all(tokens).map_err(|e| e.to_string())?;
    let mut random_source = fs::File::open("/dev/urandom").map_err(|e| e.to_string())?;
    for name in ["read", "agent", "operator"] {
        let path = tokens.join(format!("{name}.token"));
        if path.exists() {
            continue;
        }
        let mut random = [0u8; 32];
        random_source
            .read_exact(&mut random)
            .map_err(|e| e.to_string())?;
        let token = random
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let partial = tokens.join(format!("{name}.partial"));
        fs::write(&partial, token).map_err(|e| e.to_string())?;
        fs::set_permissions(&partial, fs::Permissions::from_mode(0o600))
            .map_err(|e| e.to_string())?;
        fs::rename(&partial, &path).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// The daemon's own services. The host's are never selected.
struct Services {
    postgres: Server,
    nats: devkit::nats::Server,
}

impl Services {
    fn start(output: &Path) -> Result<Self> {
        let options = database::cluster_options();
        // PostgreSQL does not run as root, and the account it would run as
        // cannot reach this private directory.
        let root = fs::metadata(output).map_err(|e| e.to_string())?.uid() == 0;
        let (postgres, nats) = if root {
            eprintln!("running as root: this stack's data ends with the run");
            (Server::start(&options)?, devkit::nats::Server::start()?)
        } else {
            (
                Server::open(&options, &output.join("postgres"))?,
                devkit::nats::Server::open(&output.join("nats"))?,
            )
        };
        postgres.ensure_roles(database::ROLES)?;
        let found = postgres.sql(
            "postgres",
            &format!("SELECT 1 FROM pg_database WHERE datname = '{DATABASE}'"),
        )?;
        if found.trim().is_empty() {
            postgres.sql("postgres", &format!("CREATE DATABASE {DATABASE}"))?;
        }
        Ok(Self { postgres, nats })
    }
}

/// A run's directories and the commands that make up its stack.
struct Layout<'a> {
    options: &'a Development,
    root: PathBuf,
    output: PathBuf,
    services: Services,
}

impl Layout<'_> {
    fn daemon_sources(&self) -> PathBuf {
        self.output.join("daemon-sources.json")
    }

    fn session_sources(&self) -> PathBuf {
        self.output.join("session-sources.json")
    }

    fn producer_grants(&self) -> PathBuf {
        self.output.join("producer-grants.json")
    }

    /// The cluster's short socket directory avoids Unix path length limits.
    fn socket(&self) -> PathBuf {
        self.services.postgres.socket().join("sinexd.sock")
    }

    fn session_socket(&self) -> PathBuf {
        self.services.postgres.socket().join("session.sock")
    }

    fn capturing(&self) -> bool {
        !self.options.session_source.is_empty()
    }

    fn configure(&self) -> Result {
        let catalog = read_json(&self.root.join("nix/catalog.json"))?;
        let mut configuration = match &self.options.sources {
            Some(path) => read_json(path)?,
            None => serde_json::json!({}),
        };
        if self.options.sources.is_some() {
            fill_derivation_defaults(&mut configuration, &catalog)?;
            write_json(&self.daemon_sources(), &configuration)?;
        }
        let grants =
            session_configuration(&mut configuration, &catalog, &self.options.session_source)?;
        write_json(&self.session_sources(), &configuration)?;
        write_json(&self.producer_grants(), &grants)
    }

    fn build(&self, run: &mut Run, env: &[(String, String)]) -> Result {
        let mut args = vec!["build", "--locked", "-p", "sinexd"];
        if self.capturing() {
            args.extend(["-p", "sinex-session"]);
        }
        run.cargo_with("build", &args, env)?;
        Ok(())
    }

    fn programs(&self) -> Vec<PathBuf> {
        let built = self.root.join(target_dir()).join("debug");
        let mut programs = vec![built.join("sinexd")];
        if self.capturing() {
            programs.push(built.join("sinex-session"));
        }
        programs
    }

    /// Everything a running stack was started from. Cargo leaves a program it
    /// did not relink as it was.
    fn identity(&self) -> Result<blake3::Hash> {
        let mut hash = blake3::Hasher::new();
        for program in self.programs() {
            let found =
                fs::metadata(&program).map_err(|e| format!("{}: {e}", program.display()))?;
            for value in [
                found.ino(),
                found.len(),
                found.mtime().cast_unsigned(),
                found.mtime_nsec().cast_unsigned(),
            ] {
                hash.update(&value.to_le_bytes());
            }
        }
        let mut configuration = vec![self.session_sources(), self.producer_grants()];
        if self.options.sources.is_some() {
            configuration.push(self.daemon_sources());
        }
        for path in configuration {
            let bytes = fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            hash.update(&(bytes.len() as u64).to_le_bytes());
            hash.update(&bytes);
        }
        Ok(hash.finalize())
    }

    /// Starts the kept programs in `programs`. The daemon first brings the
    /// database to its own schema version.
    fn start(&self, programs: &Path) -> Result<Vec<Process>> {
        let postgres = &self.services.postgres;
        let nats = self.services.nats.url();
        let store = self.output.join("store");
        let daemon = programs.join("sinexd");
        let schema = Command::new(&daemon)
            .args(["admin", "upgrade", "--database"])
            .arg(postgres.url(DATABASE, None))
            .output()
            .map_err(|e| format!("{}: {e}", daemon.display()))?;
        if !schema.status.success() {
            return Err(format!(
                "the build does not accept this stack's database; edit back, add a numbered upgrade or name a new directory: {}",
                String::from_utf8_lossy(&schema.stderr).trim()
            ));
        }
        let socket = self.socket();
        let sources = self.options.sources.as_ref().map(|_| self.daemon_sources());
        let mut command = Command::new(&daemon);
        daemon_arguments(
            &mut command,
            &postgres.url(DATABASE, Some("sinex_writer")),
            &store,
            nats,
            &self.output.join("tokens"),
            &socket,
            sources.as_deref(),
        );
        command.arg("--producer-grants").arg(self.producer_grants());
        let mut children = vec![Process::start(&mut command)?];
        let deadline = Instant::now() + Duration::from_secs(30);
        while !ready(&socket) {
            if let Some(status) = children[0].poll()? {
                return Err(format!("daemon exited before readiness: {status}"));
            }
            if Instant::now() >= deadline {
                return Err("daemon API readiness timed out".into());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        if self.capturing() {
            let mut command = Command::new(programs.join("sinex-session"));
            session_arguments(
                &mut command,
                nats,
                &store,
                &self.output.join("session"),
                &self.session_sources(),
            );
            command.env("SINEX_SESSION_SOCKET", self.session_socket());
            children.push(Process::start(&mut command)?);
        }
        Ok(children)
    }

    /// Says what serves now. `stale` is why that is not the current source.
    fn report(&self, children: Option<&mut Vec<Process>>, stale: Option<&str>) -> Result {
        let processes: Vec<_> = children
            .map(|children| children.iter().map(Process::id).collect())
            .unwrap_or_default();
        let partial = self.output.join("runtime.partial");
        write_json(
            &partial,
            &serde_json::json!({
                "socket": self.socket(),
                "postgres_socket": self.services.postgres.socket(),
                "session_socket": self.session_socket(),
                "nats": self.services.nats.url(),
                "processes": processes,
                "stale": stale,
            }),
        )?;
        fs::rename(&partial, self.output.join("runtime.json")).map_err(|e| e.to_string())
    }
}

/// The server and databases the build's checked queries compile against, the
/// ones tests use. The daemon's data is elsewhere.
type Checks = (Server, SchemaDatabases);

fn build(run: &mut Run, layout: &Layout, checks: &mut Checks) -> Result {
    layout.configure()?;
    run.step("database", |run| {
        checks.1 = database::ensure(&checks.0, &run.root)?;
        Ok(())
    })?;
    layout.build(run, &database::env(&checks.0, &checks.1))
}

pub fn execute(run: &mut Run, options: &Development) -> Result {
    if options.seconds == Some(0) {
        return Err("seconds must be positive".into());
    }
    let _development_lock = development_lock(&run.root)?;
    let output = open_output(&options.output)?;
    let mut prepared = None;
    run.step("services", |run| {
        let checks = database::prepare(&run.root)?;
        prepared = Some((checks, Services::start(&output)?));
        Ok(())
    })?;
    let (mut checks, services) = prepared.ok_or("services not started")?;
    ensure_tokens(&output.join("tokens"))?;
    let layout = Layout {
        options,
        root: run.root.clone(),
        output,
        services,
    };
    let mut watch = None;
    if options.watch {
        let mut inputs: Vec<PathBuf> = INPUTS.iter().map(PathBuf::from).collect();
        if let Some(sources) = &options.sources {
            inputs.push(std::path::absolute(sources).map_err(|e| e.to_string())?);
        }
        let mut sources = SourceWatch::new(&layout.root, &inputs, &layout.output)?;
        let observed = sources.fingerprint()?;
        watch = Some((sources, observed));
    }
    build(run, &layout, &mut checks)?;
    let mut served = layout.identity()?;
    let mut stack = None;
    run.step("readiness", |_| {
        stack = Some(Stack::start(
            &layout.root,
            &layout.programs(),
            |programs| layout.start(programs),
        )?);
        Ok(())
    })?;
    let mut stack = stack.ok_or("stack not started")?;
    layout.report(stack.running(), None)?;
    println!("development API ready: {}", layout.socket().display());
    let started = Instant::now();
    loop {
        let mut exited = None;
        for child in stack.running().into_iter().flatten() {
            exited = exited.or(child.poll()?);
        }
        if let Some(status) = exited {
            let reason = format!("development child exited: {status}");
            if watch.is_none() {
                return Err(reason);
            }
            eprintln!("{reason}; waiting for an edit");
            stack.stop();
            layout.report(None, Some(&reason))?;
        }
        if options
            .seconds
            .is_some_and(|s| started.elapsed() >= Duration::from_secs(s))
        {
            return Ok(());
        }
        let Some((sources, observed)) = &mut watch else {
            std::thread::sleep(Duration::from_millis(100));
            continue;
        };
        if !sources.changed(Duration::from_millis(100))? {
            continue;
        }
        let edited = Instant::now();
        // One save can be several notices.
        std::thread::sleep(Duration::from_millis(200));
        sources.take_pending();
        let current = sources.fingerprint()?;
        if current == *observed {
            continue;
        }
        *observed = current;
        if let Err(error) = build(run, &layout, &mut checks) {
            eprintln!("rebuild failed; the previous build stays: {error}");
            layout.report(stack.running(), Some(&error))?;
            continue;
        }
        let built = layout.identity()?;
        if built == served && stack.running().is_some() {
            println!("nothing the stack runs changed");
            layout.report(stack.running(), None)?;
            continue;
        }
        let mut replaced = Replaced::New;
        run.step("restart", |_| {
            replaced = stack.replace(&layout.programs(), |programs| layout.start(programs))?;
            Ok(())
        })?;
        let stale = match replaced {
            Replaced::New => {
                served = built;
                println!(
                    "change detected to ready: {:.3}s",
                    edited.elapsed().as_secs_f64()
                );
                None
            }
            Replaced::Previous(reason) => {
                eprintln!("the new build did not start; the previous one serves: {reason}");
                Some(reason)
            }
            Replaced::Neither { new, previous } => {
                let reason = format!(
                    "nothing serves: the new build did not start ({new}), nor did the previous one ({previous})"
                );
                eprintln!("{reason}");
                Some(reason)
            }
        };
        layout.report(stack.running(), stale.as_deref())?;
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
