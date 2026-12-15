use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A child process whose exit is observed through its pidfd, never by
/// polling, and which is killed and reaped when dropped.
pub(crate) struct Process {
    child: Child,
    exit: std::os::fd::OwnedFd,
    log: PathBuf,
}

impl Process {
    pub(crate) fn start(command: &mut Command, log: PathBuf) -> Self {
        let child = command
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let exit = rustix::process::pidfd_open(
            rustix::process::Pid::from_child(&child),
            rustix::process::PidfdFlags::empty(),
        )
        .unwrap();
        Self { child, exit, log }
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

    /// Resolves when the process has exited, leaving it to be reaped.
    pub(crate) async fn exited(&self) {
        let exit = tokio::io::unix::AsyncFd::with_interest(
            self.exit.try_clone().unwrap(),
            tokio::io::Interest::READABLE,
        )
        .unwrap();
        let _ = exit.readable().await.unwrap();
    }

    /// The exit status, once [`Self::exited`] has resolved.
    pub(crate) fn status(&mut self) -> std::process::ExitStatus {
        self.child.wait().unwrap()
    }

    /// SIGTERM, then the daemon's own ten-second stop bound for a clean exit.
    pub(crate) async fn stop(mut self) {
        let started = Instant::now();
        self.terminate();
        let exited = tokio::time::timeout(Duration::from_secs(10), self.exited()).await;
        assert!(exited.is_ok(), "process did not stop: {}", self.log());
        eprintln!("SIGTERM to exit: {:?}", started.elapsed());
        let status = self.status();
        assert!(
            status.success(),
            "process stopped unsuccessfully: {}",
            self.log()
        );
    }

    pub(crate) fn terminate(&self) {
        rustix::process::pidfd_send_signal(&self.exit, rustix::process::Signal::TERM).unwrap();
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

pub(crate) fn run(binary: &Path, database: &str, store: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(binary);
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
pub(crate) fn request(
    binary: &Path,
    database: &str,
    store: &Path,
    operation: &str,
    arguments: Value,
) -> Value {
    serde_json::from_str(&finish(
        run(binary, database, store, &["admin", "request"])
            .arg("--request")
            .arg(typed(operation, arguments)),
    ))
    .unwrap()
}

/// The population a typed rows read of `text` selects, in pages of 1000.
pub(crate) fn query(binary: &Path, database: &str, store: &Path, text: &str) -> Value {
    request(
        binary,
        database,
        store,
        "rows",
        serde_json::json!({"selection": text, "page_size": 1000}),
    )["value"]["population"]
        .clone()
}

/// One POST of `body` to `route` on the daemon's API socket, as the bearer
/// of `token` when given: the status code and response body.
pub(crate) fn exchange(
    socket: &Path,
    token: Option<&str>,
    route: &str,
    body: &[u8],
) -> (u16, Vec<u8>) {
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
    (status, response.split_off(split + 4))
}

/// One POST of `body` to `route` as the bearer of `token`: the response body,
/// after checking it answered 200.
fn post(socket: &Path, token: &str, route: &str, body: &[u8]) -> Vec<u8> {
    let (status, body) = exchange(socket, Some(token), route, body);
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    body
}

/// The population a typed rows read of `selection` selects through the
/// daemon's API socket, in pages of `page_size`.
pub(crate) fn rows(socket: &Path, token: &str, selection: &str, page_size: u64) -> Value {
    let request = typed(
        "rows",
        serde_json::json!({"selection": selection, "page_size": page_size}),
    );
    let answer: Value =
        serde_json::from_slice(&post(socket, token, "/v1/rows", request.as_bytes())).unwrap();
    assert!(
        matches!(answer["outcome"].as_str(), Some("ok" | "empty")),
        "{selection}: {answer}"
    );
    answer["value"]["population"].clone()
}

/// One request to the daemon's API socket as the bearer of `token`: its
/// result, or a panic naming the failure.
pub(crate) fn call(socket: &Path, token: &str, mut request: Value) -> Value {
    // These fixtures assert delivered facts, not the operation's latency.
    request
        .as_object_mut()
        .unwrap()
        .entry("deadline")
        .or_insert(Value::Null);
    let body = serde_json::to_vec(&request).unwrap();
    let reply: sinex_protocol::Reply =
        serde_json::from_slice(&post(socket, token, "/v1", &body)).unwrap();
    match reply {
        sinex_protocol::Reply::Ok { result } => result,
        sinex_protocol::Reply::Failed { failure }
        | sinex_protocol::Reply::StoppedEarly { failure, .. } => panic!("{request}: {failure:?}"),
    }
}

pub(crate) fn derivations() -> serde_json::Map<String, Value> {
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

pub(crate) fn sources(path: &Path, allowed: &[&str]) {
    let excluded: serde_json::Map<String, Value> = sinex_sources::sources::specs()
        .iter()
        .filter(|spec| !allowed.contains(&spec.name))
        .map(|spec| {
            (
                spec.name.to_owned(),
                serde_json::json!({"reason": "fixture selects synthetic inputs only"}),
            )
        })
        .collect();
    std::fs::write(
        path,
        serde_json::to_vec(&serde_json::json!({"exclude": excluded, "derivations": derivations()}))
            .unwrap(),
    )
    .unwrap();
}

pub(crate) fn daemon(
    binary: &Path,
    database: &str,
    store: &Path,
    root: &Path,
    nats: &devkit::nats::TestNats,
) -> Process {
    let tokens = root.join("tokens");
    std::fs::create_dir_all(&tokens).unwrap();
    let config = root.join("sources.json");
    sources(&config, &["sinex.telemetry"]);
    Process::start(
        run(
            binary,
            database,
            store,
            &[
                "run",
                "--nats",
                nats.url(),
                "--subject-root",
                nats.prefix(),
                "--host",
                "fixture",
            ],
        )
        .arg("--tokens")
        .arg(tokens)
        .arg("--sources")
        .arg(config)
        .arg("--socket")
        .arg(root.join("api.sock")),
        root.join("daemon.log"),
    )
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
    progress: tokio::sync::watch::Receiver<Progress>,
    listener: tokio::task::JoinHandle<()>,
}

/// One real `sinexd run` with a cloned schema database, a NATS subject root
/// of its own, its tokens, sources configuration and store, all reaped with
/// the fixture. Scenarios use the daemon's public surfaces: the API socket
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
const HANG: Duration = Duration::from_secs(120);

impl Daemon {
    /// A daemon configuration reading only the `allowed` sources, with the
    /// deployment's derivation defaults.
    pub(crate) fn new(allowed: &[&str]) -> Self {
        let database = devkit::pg::test_database().unwrap();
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
        let config = dir.path().join("sources.json");
        sources(&config, allowed);
        let config = serde_json::from_slice(&std::fs::read(&config).unwrap()).unwrap();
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

    /// The daemon's own database URL, for tests whose subject is the
    /// database itself (a held lock, a second writer claim). Scenarios read
    /// through [`Self::inspect`].
    pub(crate) fn privileged_url(&self) -> String {
        self.database.url(None)
    }

    /// Start the daemon and wait until it announces readiness.
    pub(crate) async fn start(&mut self) -> &mut Self {
        self.spawn();
        if let Err(not_ready) = self.ready().await {
            panic!("daemon did not become ready: {not_ready:?}");
        }
        self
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
        let notify = root.join("notify.sock");
        let _ = std::fs::remove_file(&notify);
        let socket = tokio::net::UnixDatagram::bind(&notify).unwrap();
        let (progress, observed) = tokio::sync::watch::channel(Progress::default());
        let listener = tokio::spawn(async move {
            let mut buffer = vec![0; 4096];
            while let Ok(length) = socket.recv(&mut buffer).await {
                let message = String::from_utf8_lossy(&buffer[..length]).into_owned();
                progress.send_modify(|progress| {
                    for line in message.lines() {
                        match line.split_once('=') {
                            Some(("STATUS", phase)) => progress.phase = Some(phase.to_owned()),
                            Some(("READY", "1")) => progress.ready = true,
                            _ => {}
                        }
                    }
                });
            }
        });
        let mut command = run(
            Path::new(env!("CARGO_BIN_EXE_sinexd")),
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
            .arg(self.socket())
            .env("NOTIFY_SOCKET", &notify);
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
        let log = root.join(format!(
            "daemon-{}.log",
            std::fs::read_dir(&root).unwrap().count()
        ));
        self.started = Some(Started {
            process: Process::start(&mut command, log),
            progress: observed,
            listener,
        });
    }

    /// The last phase the running daemon announced.
    pub(crate) fn progress(&self) -> Progress {
        self.started().progress.borrow().clone()
    }

    /// Wait until the daemon announces `phase` (or a later one).
    pub(crate) async fn reached(&mut self, phase: &str) {
        let started = self.started.as_mut().expect("the daemon is running");
        let reached = tokio::time::timeout(
            HANG,
            started
                .progress
                .wait_for(|progress| progress.ready || progress.phase.as_deref() == Some(phase)),
        )
        .await;
        assert!(
            matches!(reached, Ok(Ok(_))),
            "daemon did not reach {phase}: {:?}\n{}",
            started.progress.borrow(),
            started.process.log()
        );
    }

    /// Readiness, or why the daemon stopped (or stalled) first.
    pub(crate) async fn ready(&mut self) -> Result<(), NotReady> {
        let started = self.started.as_mut().expect("the daemon is running");
        let outcome = tokio::time::timeout(HANG, async {
            tokio::select! {
                ready = started.progress.wait_for(|progress| progress.ready) => ready.is_ok(),
                () = started.process.exited() => false,
            }
        })
        .await;
        if outcome == Ok(true) {
            return Ok(());
        }
        let phase = started.progress.borrow().phase.clone();
        let status = outcome.is_ok().then(|| started.process.status());
        Err(NotReady {
            phase,
            status,
            log: started.process.log(),
        })
    }

    fn started(&self) -> &Started {
        self.started.as_ref().expect("the daemon is running")
    }

    pub(crate) fn log(&self) -> String {
        self.started().process.log()
    }

    /// Stop the daemon with SIGTERM within its stop bound; it can be started
    /// again over the same database, store and subjects.
    pub(crate) async fn stop(&mut self) {
        let started = self.started.take().expect("the daemon is running");
        started.listener.abort();
        started.process.stop().await;
    }

    /// The answer to a typed request as the bearer of `token`, or a panic
    /// naming its failure.
    pub(crate) fn call(&self, token: &str, request: Value) -> Value {
        call(&self.socket(), token, request)
    }

    /// The HTTP status and reply of one request, refusals included.
    pub(crate) fn reply(&self, token: Option<&str>, mut request: Value) -> (u16, Value) {
        request
            .as_object_mut()
            .unwrap()
            .entry("deadline")
            .or_insert(Value::Null);
        let (status, body) = exchange(
            &self.socket(),
            token,
            "/v1",
            &serde_json::to_vec(&request).unwrap(),
        );
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    /// A typed rows read as the bearer of `token`.
    pub(crate) fn rows(&self, token: &str, selection: &str) -> Value {
        rows(&self.socket(), token, selection, 1000)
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
            seen: Vec::new(),
        }
    }

    /// A connection as the inspection role: it reads every product table and
    /// can change none of them.
    pub(crate) async fn inspect(&self) -> sqlx::PgConnection {
        self.database
            .sql(
                "DO $$ DECLARE s text; BEGIN
                   FOR s IN SELECT nspname FROM pg_namespace
                     WHERE nspname NOT LIKE 'pg\\_%' AND nspname <> 'information_schema' LOOP
                     EXECUTE format('GRANT USAGE ON SCHEMA %I TO sinex_inspector', s);
                     EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO sinex_inspector', s);
                   END LOOP; END $$",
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
            started.listener.abort();
            drop(started.process);
        }
        // The broker outlives the test; the streams under this subject root
        // are the fixture's.
        let (url, prefix) = (self.nats.url().to_owned(), self.nats.prefix().to_owned());
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(delete_streams(&url, &prefix))
        })
        .join()
        .unwrap();
    }
}

/// Delete every stream named under `prefix`.
pub(crate) async fn delete_streams(url: &str, prefix: &str) {
    use futures::StreamExt;
    let Ok(client) = async_nats::connect(url).await else {
        return;
    };
    let js = async_nats::jetstream::new(client);
    let named = format!("{}_", prefix.to_ascii_uppercase());
    let names: Vec<String> = js
        .stream_names()
        .filter_map(|name| async move { name.ok() })
        .collect()
        .await;
    for name in names.into_iter().filter(|name| name.starts_with(&named)) {
        let _ = js.delete_stream(&name).await;
    }
}

/// The confirmed stream as a consumer reads it.
pub(crate) struct Confirmed {
    messages: async_nats::jetstream::consumer::pull::Stream,
    pub(crate) seen: Vec<sinex_protocol::Confirmed>,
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
        let change: sinex_protocol::Confirmed = serde_json::from_slice(&message.payload).unwrap();
        self.seen.push(change.clone());
        change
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
