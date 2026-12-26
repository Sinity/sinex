use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A child process that is killed and reaped when dropped.
pub(crate) struct Process {
    child: Child,
    log: PathBuf,
}

impl Process {
    pub(crate) fn start(command: &mut Command, log: PathBuf) -> Self {
        let child = command
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        Self { child, log }
    }

    /// Specialized tests own their database and command line. Wait for the
    /// same service readiness as the full fixture before returning control.
    pub(crate) async fn start_daemon(command: &mut Command, log: PathBuf) -> Self {
        let mut startup = Started::new(command, log);
        startup.wait_for(None).await.unwrap();
        startup.process
    }

    pub(crate) fn id(&self) -> u32 {
        self.child.id()
    }

    pub(crate) fn running(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "process stopped: {}",
            self.log()
        );
    }

    pub(crate) fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    async fn exited(&mut self) -> std::process::ExitStatus {
        // Subscribe before checking the child. A signal can refer to another
        // child or several at once, so only try_wait proves this one's exit.
        use tokio::signal::unix::{SignalKind, signal};
        let mut changed = signal(SignalKind::child()).unwrap();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            changed.recv().await.expect("child signal listener");
        }
    }

    /// SIGTERM, then the daemon's own ten-second stop bound for a clean exit.
    pub(crate) async fn stop(mut self) {
        let started = Instant::now();
        rustix::process::kill_process(
            rustix::process::Pid::from_child(&self.child),
            rustix::process::Signal::TERM,
        )
        .unwrap();
        let status = tokio::time::timeout(Duration::from_secs(10), self.exited())
            .await
            .unwrap_or_else(|_| panic!("process did not stop: {}", self.log()));
        eprintln!("SIGTERM to exit: {:?}", started.elapsed());
        assert!(
            status.success(),
            "process stopped unsuccessfully: {}",
            self.log()
        );
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            self.child.kill().unwrap();
            self.child.wait().unwrap();
        }
    }
}

/// Launch the selected build's client, never an installed one from PATH.
#[track_caller]
pub(crate) fn client_binary(name: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_BIN_EXE_sinexd")).with_file_name(name);
    assert!(
        path.is_file(),
        "missing {}: select -p sinexd -p {name}",
        path.display()
    );
    path
}

pub(crate) fn run(database: &str, store: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_sinexd"));
    command.args(args.get(..2).unwrap_or(args));
    if args.first() == Some(&"admin")
        && !args.contains(&"--deadline")
        && args
            .get(1)
            .is_some_and(|name| sinex_protocol::command(name).is_some())
    {
        command.args(["--deadline", "none"]);
    }
    command
        .args(args.get(2..).unwrap_or_default())
        .args(["--database", database, "--store"])
        .arg(store);
    command
}

pub(crate) fn finish(command: &mut Command) -> String {
    let out = command.output().unwrap();
    assert!(
        out.status.success(),
        "command failed: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// A complete typed request without a deadline, as `--request` takes it.
pub(crate) fn typed(operation: &str, arguments: Value) -> String {
    serde_json::json!({
        "operation": operation,
        "request_id": sinex_model::OperationId::new().to_string(),
        "deadline": null,
        "arguments": arguments,
    })
    .to_string()
}

/// The answer of one typed request run locally by `sinexd admin request`.
pub(crate) fn request(database: &str, store: &Path, operation: &str, arguments: Value) -> Value {
    serde_json::from_str(&finish(
        run(database, store, &["admin", "request"])
            .arg("--request")
            .arg(typed(operation, arguments)),
    ))
    .unwrap()
}

/// The population a typed rows read of `text` selects, in pages of 1000.
pub(crate) fn query(database: &str, store: &Path, text: &str) -> Value {
    request(
        database,
        store,
        "rows",
        serde_json::json!({"selection": text, "page_size": 1000}),
    )["value"]["population"]
        .clone()
}

/// One POST of `body` to `route` on the daemon's API socket, as the bearer
/// of `token` when given: the status code and response body.
fn exchange(socket: &Path, token: Option<&str>, route: &str, body: &[u8]) -> (u16, Value) {
    use std::io::{Read, Write};
    let mut stream = std::os::unix::net::UnixStream::connect(socket).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    write!(stream, "POST {route} HTTP/1.1\r\nHost: localhost\r\n{authorization}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
    stream.write_all(body).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let split = response
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .unwrap();
    let headers = std::str::from_utf8(&response[..split]).unwrap();
    let status = headers
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("{headers}"));
    let body = &response[split + 4..];
    let answer = serde_json::from_slice(body).unwrap_or_else(|e| {
        panic!(
            "POST {route} HTTP {status}: invalid reply: {e}: {}",
            String::from_utf8_lossy(body)
        )
    });
    (status, answer)
}

fn derivations() -> serde_json::Map<String, Value> {
    let catalog: Value =
        serde_json::from_str(include_str!("../../../../../nix/catalog.json")).unwrap();
    catalog["derivations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|derivation| {
            let name = derivation["name"].as_str().unwrap();
            (name.to_owned(), serde_json::json!(name != "tag.applier"))
        })
        .collect()
}

pub(crate) fn source_config(allowed: &[&str]) -> Value {
    let excluded: serde_json::Map<String, Value> = sinex_sources::sources::specs()
        .iter()
        .map(|spec| {
            let exclusion = if allowed.contains(&spec.name) {
                Value::Null
            } else {
                serde_json::json!({"reason": "fixture selects synthetic inputs only"})
            };
            (spec.name.to_owned(), exclusion)
        })
        .collect();
    serde_json::json!({"exclude": excluded, "derivations": derivations()})
}

/// Keep the confirmed stream limited to the scenario's own inputs.
pub(crate) fn disable_derivations(config: &mut Value) {
    for enabled in config["derivations"].as_object_mut().unwrap().values_mut() {
        *enabled = false.into();
    }
}

pub(crate) fn sources(path: &Path, allowed: &[&str]) {
    std::fs::write(path, serde_json::to_vec(&source_config(allowed)).unwrap()).unwrap();
}

pub(crate) const READ: &str = "fixture-read-token";
pub(crate) const AGENT: &str = "fixture-agent-token";
pub(crate) const OPERATOR: &str = "fixture-operator-token";

/// How far a started daemon got: its last announced startup phase, and
/// whether it announced readiness.
#[derive(Clone, Debug, Default)]
pub(crate) struct Progress {
    pub(crate) phase: Option<String>,
    pub(crate) ready: bool,
}

/// Why a daemon did not become ready.
#[derive(Debug)]
pub(crate) struct NotReady {
    pub(crate) phase: Option<String>,
    pub(crate) status: Option<std::process::ExitStatus>,
    pub(crate) log: String,
}

struct Started {
    process: Process,
    progress: Progress,
    notifications: tokio::net::UnixDatagram,
}

impl Started {
    fn new(command: &mut Command, log: PathBuf) -> Self {
        let notify = log.with_extension("notify");
        if notify.exists() {
            std::fs::remove_file(&notify).unwrap();
        }
        let notifications = tokio::net::UnixDatagram::bind(&notify).unwrap();
        Self {
            process: Process::start(command.env("NOTIFY_SOCKET", notify), log),
            progress: Progress::default(),
            notifications,
        }
    }

    /// Wait on the daemon's service notifications and its exit together.
    /// A stalled start reports the last STATUS it sent before the timeout.
    pub(crate) async fn wait_for(&mut self, phase: Option<&str>) -> Result<&Progress, NotReady> {
        let mut buffer = [0; 4096];
        let outcome = {
            let exited = self.process.exited();
            tokio::pin!(exited);
            let wait = async {
                loop {
                    tokio::select! {
                        biased;
                        received = self.notifications.recv(&mut buffer) => {
                            for line in std::str::from_utf8(&buffer[..received.unwrap()]).unwrap().lines() {
                                match line.split_once('=') {
                                    Some(("STATUS", name)) => self.progress.phase = Some(name.to_owned()),
                                    Some(("READY", "1")) => self.progress.ready = true,
                                    _ => {}
                                }
                            }
                            if self.progress.ready || (phase.is_some() && self.progress.phase.as_deref() == phase) {
                                return true;
                            }
                        }
                        _ = &mut exited => return false,
                    }
                }
            };
            tokio::time::timeout(HANG, wait).await
        };
        if matches!(outcome, Ok(true)) {
            return Ok(&self.progress);
        }
        Err(NotReady {
            phase: self.progress.phase.clone(),
            status: self.process.child.try_wait().unwrap(),
            log: self.process.log(),
        })
    }
}

/// One real `sinexd run` with a cloned schema database, a NATS subject root
/// of its own, its tokens, sources configuration and store, all reaped with
/// the fixture. Integration tests use the daemon's public surfaces: the API socket
/// with scoped tokens, producer subjects, the confirmed stream, and a
/// read-only inspection connection where a fact has no public query.
pub(crate) struct Daemon {
    database: devkit::pg::TestDatabase,
    pub(crate) nats: devkit::nats::TestNats,
    dir: tempfile::TempDir,
    /// The sources configuration written before each start.
    pub(crate) config: Value,
    /// Producer grants, written before each start when present.
    pub(crate) grants: Option<Value>,
    /// Further `sinexd run` arguments.
    pub(crate) args: Vec<std::ffi::OsString>,
    /// A broker other than the fixture's own.
    pub(crate) nats_url: Option<String>,
    started: Option<Started>,
}

/// Startup does not take this long unless it stalled; the report names the
/// phase it stalled in.
const HANG: Duration = Duration::from_secs(60);

impl Daemon {
    /// A daemon configuration reading only the `allowed` sources, with the
    /// deployment's derivation defaults.
    pub(crate) fn new(allowed: &[&str]) -> Self {
        Self::with_database(allowed, devkit::pg::test_database().unwrap())
    }

    /// The same clone can be prepared and queried with offline admin commands.
    pub(crate) fn with_database(allowed: &[&str], database: devkit::pg::TestDatabase) -> Self {
        let nats = devkit::nats::test_nats().unwrap();
        // Short: the API and notification socket paths must fit `sun_path`.
        let dir = tempfile::Builder::new().prefix("sxd").tempdir().unwrap();
        let tokens = dir.path().join("tokens");
        std::fs::create_dir(&tokens).unwrap();
        for (file, token) in [
            ("read.token", READ),
            ("agent.token", AGENT),
            ("operator.token", OPERATOR),
        ] {
            std::fs::write(tokens.join(file), token).unwrap();
        }
        let config = source_config(allowed);
        Self {
            database,
            nats,
            dir,
            config,
            grants: None,
            args: Vec::new(),
            nats_url: None,
            started: None,
        }
    }

    pub(crate) fn root(&self) -> &Path {
        self.dir.path()
    }

    pub(crate) fn store(&self) -> PathBuf {
        self.root().join("store")
    }

    pub(crate) fn socket(&self) -> PathBuf {
        self.root().join("api.sock")
    }

    /// Inspect the clone's lifetime without handing out its owner's credentials.
    pub(crate) async fn database_identity(
        &self,
    ) -> (sqlx::PgConnection, sqlx::postgres::types::Oid) {
        use sqlx::Connection;
        let options = self
            .database
            .url(Some("sinex_inspector"))
            .parse::<sqlx::postgres::PgConnectOptions>()
            .unwrap()
            .database("postgres");
        let mut server = sqlx::PgConnection::connect_with(&options).await.unwrap();
        let oid = sqlx::query_scalar("SELECT oid FROM pg_database WHERE datname = $1")
            .bind(&self.database.name)
            .fetch_one(&mut server)
            .await
            .unwrap();
        (server, oid)
    }

    pub(crate) fn staging_root(&mut self) -> PathBuf {
        let path = std::fs::canonicalize(self.root()).unwrap().join("inputs");
        std::fs::create_dir(&path).unwrap();
        self.config["staging_roots"] = serde_json::json!([path]);
        path
    }

    /// Start the daemon and wait until it announces readiness.
    pub(crate) async fn start(&mut self) {
        self.spawn();
        if let Err(not_ready) = self.wait_for(None).await {
            panic!("daemon did not become ready: {not_ready:?}");
        }
    }

    /// Start the daemon without waiting for it.
    pub(crate) fn spawn(&mut self) {
        assert!(self.started.is_none(), "the daemon is already running");
        let root = self.root().to_owned();
        std::fs::write(
            root.join("sources.json"),
            serde_json::to_vec(&self.config).unwrap(),
        )
        .unwrap();
        let mut command = run(
            &self.database.url(None),
            &self.store(),
            &[
                "run",
                "--nats",
                self.nats_url.as_deref().unwrap_or(self.nats.url()),
                "--subject-root",
                self.nats.prefix(),
                "--host",
                "fixture",
                "--zone",
                "UTC",
            ],
        );
        command
            .args(&self.args)
            .env("XDG_CACHE_HOME", root.join("cache"))
            .arg("--tokens")
            .arg(root.join("tokens"))
            .arg("--sources")
            .arg(root.join("sources.json"))
            .arg("--socket")
            .arg(self.socket());
        if let Some(grants) = &self.grants {
            std::fs::write(
                root.join("grants.json"),
                serde_json::to_vec(grants).unwrap(),
            )
            .unwrap();
            command
                .arg("--producer-grants")
                .arg(root.join("grants.json"));
        }
        self.started = Some(Started::new(&mut command, root.join("daemon.log")));
    }

    pub(crate) async fn wait_for(&mut self, phase: Option<&str>) -> Result<&Progress, NotReady> {
        self.started
            .as_mut()
            .expect("the daemon is running")
            .wait_for(phase)
            .await
    }

    fn started(&self) -> &Started {
        self.started.as_ref().expect("the daemon is running")
    }

    pub(crate) fn log(&self) -> String {
        self.started().process.log()
    }

    pub(crate) fn assert_running(&mut self) {
        self.started
            .as_mut()
            .expect("the daemon is running")
            .process
            .running();
    }

    /// Kill and reap without a graceful shutdown, retaining state for restart.
    pub(crate) fn crash(&mut self) {
        self.assert_running();
        drop(self.started.take());
    }

    /// Stop the daemon with SIGTERM within its stop bound; it can be started
    /// again over the same database, store and subjects.
    pub(crate) async fn stop(&mut self) {
        let started = self.started.take().expect("the daemon is running");
        started.process.stop().await;
    }

    /// One request to the daemon's API socket as the bearer of `token`: its
    /// result, or a panic naming the failure.
    #[track_caller]
    pub(crate) fn call(&self, token: &str, request: Value) -> Value {
        let (status, body) = self.reply(Some(token), request);
        assert_eq!(status, 200, "{body}");
        let reply: sinex_protocol::Reply = serde_json::from_value(body).unwrap();
        match reply {
            sinex_protocol::Reply::Ok { result } => result,
            sinex_protocol::Reply::Failed { failure }
            | sinex_protocol::Reply::StoppedEarly { failure, .. } => {
                panic!("{failure:?}")
            }
        }
    }

    /// The HTTP status and reply of one request, refusals included.
    pub(crate) fn reply(&self, token: Option<&str>, mut request: Value) -> (u16, Value) {
        // These scenarios assert delivered facts unless they set an explicit budget.
        request
            .as_object_mut()
            .unwrap()
            .entry("deadline")
            .or_insert(Value::Null);
        exchange(
            &self.socket(),
            token,
            "/v1",
            &serde_json::to_vec(&request).unwrap(),
        )
    }

    /// A typed rows read as the bearer of `token`.
    pub(crate) fn rows(&self, token: &str, selection: &str) -> Value {
        self.rows_page(token, selection, 1000)
    }

    /// The population a typed rows read of `selection` selects through the
    /// daemon's API socket, in pages of `page_size`.
    pub(crate) fn rows_page(&self, token: &str, selection: &str, page_size: u64) -> Value {
        let request = typed(
            "rows",
            serde_json::json!({"selection": selection, "page_size": page_size}),
        );
        let (status, answer) =
            exchange(&self.socket(), Some(token), "/v1/rows", request.as_bytes());
        assert_eq!(status, 200, "{selection}: {answer}");
        assert!(
            matches!(answer["outcome"].as_str(), Some("ok" | "empty")),
            "{selection}: {answer}"
        );
        answer["value"]["population"].clone()
    }

    /// A selection line, including its continuation and any refusal.
    pub(crate) fn line(&self, token: &str, request: Value) -> Value {
        let (_, answer) = exchange(
            &self.socket(),
            Some(token),
            "/v1/rows",
            &serde_json::to_vec(&request).unwrap(),
        );
        answer
    }

    /// Committed changes on the confirmed stream, from its first message.
    pub(crate) async fn confirmed(&self) -> Confirmed {
        let client = async_nats::connect(self.nats.url()).await.unwrap();
        let subjects = sinex_protocol::Subjects::new(self.nats.prefix().to_owned());
        let stream = async_nats::jetstream::new(client)
            .get_stream(subjects.confirmed_stream())
            .await
            .unwrap();
        let consumer = stream
            .create_consumer(async_nats::jetstream::consumer::pull::Config {
                ack_policy: async_nats::jetstream::consumer::AckPolicy::None,
                ..Default::default()
            })
            .await
            .unwrap();
        Confirmed {
            messages: consumer.messages().await.unwrap(),
        }
    }

    /// For injecting locks, triggers or policy changes into the disposable clone.
    /// Use inspect for observations.
    pub(crate) async fn fault_connection(&self) -> sqlx::PgConnection {
        use sqlx::Connection;
        sqlx::PgConnection::connect(&self.database.url(None))
            .await
            .unwrap()
    }

    /// Only the relations needed for inspection in this disposable clone.
    pub(crate) async fn inspect(&self) -> sqlx::PgConnection {
        self.database
            .sql(
                "GRANT USAGE ON SCHEMA core, raw, derivation, audit TO sinex_inspector;
                 GRANT SELECT ON core.events, core.counters, raw.positions, raw.materials,
                    derivation.dirty, audit.archived, core.signal_checkpoints,
                    core.runs, core.manifests, core.event_parent_block, core.parent_block,
                    raw.bindings, core.blob_segments, core.blob_extents, core.blob_chunks TO sinex_inspector;",
            )
            .unwrap();
        use sqlx::Connection;
        sqlx::PgConnection::connect(&self.database.url(Some("sinex_inspector")))
            .await
            .unwrap()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(started) = self.started.take() {
            drop(started.process);
        }
        // The broker outlives the test; the streams under this subject root
        // are the fixture's.
        let (url, prefix) = (self.nats.url().to_owned(), self.nats.prefix().to_owned());
        let cleanup = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(delete_streams(&url, &prefix))
        })
        .join()
        .unwrap();
        if let Err(error) = cleanup {
            if std::thread::panicking() {
                eprintln!("fixture cleanup: {error}");
            } else {
                panic!("fixture cleanup: {error}");
            }
        }
    }
}

/// Delete every stream named under `prefix`.
async fn delete_streams(url: &str, prefix: &str) -> Result<(), String> {
    use futures::TryStreamExt;
    let client = async_nats::connect(url).await.map_err(|e| e.to_string())?;
    let js = async_nats::jetstream::new(client);
    let named = format!("{}_", prefix.to_ascii_uppercase());
    // Collect before deleting so pagination cannot skip a stream.
    let names: Vec<String> = js
        .stream_names()
        .try_collect()
        .await
        .map_err(|e| e.to_string())?;
    for name in names.into_iter().filter(|name| name.starts_with(&named)) {
        js.delete_stream(&name).await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// The confirmed stream as a consumer reads it.
pub(crate) struct Confirmed {
    messages: async_nats::jetstream::consumer::pull::Stream,
}

impl Confirmed {
    /// The next committed change, after waiting for its publication.
    pub(crate) async fn next(&mut self) -> sinex_protocol::Confirmed {
        use futures::StreamExt;
        let message = tokio::time::timeout(HANG, self.messages.next())
            .await
            .expect("a committed change is published")
            .unwrap()
            .unwrap();
        serde_json::from_slice(&message.payload).unwrap()
    }

    /// The first committed event of `event_type` not yet read.
    pub(crate) async fn event(&mut self, event_type: &str) -> sinex_protocol::EventReference {
        loop {
            if let sinex_protocol::Confirmed::Event(event) = self.next().await
                && event.event_type == event_type
            {
                return event;
            }
        }
    }

    /// Read until every change through `position` has been delivered.
    pub(crate) async fn through(&mut self, position: i64) {
        loop {
            if let sinex_protocol::Confirmed::PositionComplete { commit_seq } = self.next().await
                && commit_seq >= position
            {
                return;
            }
        }
    }
}
