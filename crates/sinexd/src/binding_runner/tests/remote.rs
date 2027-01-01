//! Local capture beside a provider that does not answer.
use super::*;
use crate::binding_reader::coverage::Coverage;
use sinex_model::ObservationFacts;
use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter};
use sinex_source_core::drivers::{Acquired, DriverError};
use sinex_source_core::{Reader, Reading};
use sinex_sources::sources::{github, zsh};
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

/// A gate the test opens once; whoever waits passes from then on.
#[derive(Clone, Default)]
struct Gate(Arc<(Mutex<bool>, std::sync::Condvar)>);

impl Gate {
    fn open(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }

    fn wait(&self) {
        let opened = self.0.0.lock().unwrap();
        drop(self.0.1.wait_while(opened, |open| !*open).unwrap());
    }
}

/// How the scripted provider treats its second page of pull requests.
enum Second {
    /// Holds the answer until the gate opens, then refuses with a 502.
    Refuse(Gate),
    Answer,
}

struct Provider {
    url: String,
    requests: Arc<AtomicUsize>,
    /// The most requests it was ever answering at once.
    at_once: Arc<AtomicUsize>,
    /// Told when the second page is asked for.
    second_asked: mpsc::Receiver<()>,
}

/// A local GitHub with two pages of pull requests and one workflow run.
fn provider(second: Second) -> Provider {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let at_once = Arc::new(AtomicUsize::new(0));
    let (asked, second_asked) = mpsc::channel();
    let second = Arc::new(second);
    let open = Arc::new(AtomicUsize::new(0));
    let (seen, most) = (requests.clone(), at_once.clone());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let (seen, most, open) = (seen.clone(), most.clone(), open.clone());
            let (asked, second) = (asked.clone(), second.clone());
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                let path = first.split_whitespace().nth(1).unwrap_or("").to_owned();
                let mut length = 0;
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).unwrap();
                    if header.trim_end().is_empty() {
                        break;
                    }
                    if let Some((name, value)) = header.trim_end().split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                seen.fetch_add(1, Ordering::SeqCst);
                most.fetch_max(open.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                let page = |next: Value| {
                    json!({"data": {"repository": {"pullRequests": {
                        "pageInfo": next, "nodes": []}}}})
                };
                let (status, body) = if path == "/graphql" {
                    if String::from_utf8(body)
                        .unwrap()
                        .contains("synthetic-page-2")
                    {
                        asked.send(()).ok();
                        match &*second {
                            Second::Refuse(gate) => {
                                gate.wait();
                                (502, json!({"message": "synthetic bad gateway"}))
                            }
                            Second::Answer => {
                                (200, page(json!({"hasNextPage": false, "endCursor": null})))
                            }
                        }
                    } else {
                        (
                            200,
                            page(json!({"hasNextPage": true, "endCursor": "synthetic-page-2"})),
                        )
                    }
                } else if path.starts_with("/repos/o/r/actions/runs") {
                    (
                        200,
                        json!({"workflow_runs": [{"id": 1, "run_attempt": 1, "name": "check",
                            "event": "push", "status": "completed", "conclusion": "success",
                            "head_sha": "a".repeat(40), "head_branch": "main", "run_number": 1,
                            "workflow_id": 1, "path": ".github/workflows/check.yml",
                            "html_url": "https://github.com/o/r/actions/runs/1",
                            "created_at": "2026-01-01T00:00:00Z",
                            "run_started_at": "2026-01-01T00:00:00Z",
                            "updated_at": "2026-01-01T00:01:00Z"}]}),
                    )
                } else {
                    (200, json!([]))
                };
                open.fetch_sub(1, Ordering::SeqCst);
                let body = body.to_string();
                // A reader that was stopped no longer listens.
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 {status} Answer\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .ok();
            });
        }
    });
    Provider {
        url,
        requests,
        at_once,
        second_asked,
    }
}

/// A host with a shell history, a browser and the daemon's telemetry spool,
/// all read to their end, and one GitHub repository.
struct Host {
    root: tempfile::TempDir,
    config: Config,
    github: String,
}

impl Host {
    async fn new(conn: &mut PgConnection, provider: &Provider) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let (profile, repository) = (path.join("Default"), path.join("repository"));
        for directory in [&profile, &repository, &path.join("telemetry")] {
            std::fs::create_dir(directory).unwrap();
        }
        std::fs::write(path.join("history"), "").unwrap();
        std::fs::write(path.join("token"), "synthetic-token\n").unwrap();
        rusqlite::Connection::open(profile.join("History"))
            .unwrap()
            .execute_batch(
                "CREATE TABLE urls (id INTEGER PRIMARY KEY, url TEXT, title TEXT,
                     visit_count INTEGER, typed_count INTEGER, last_visit_time INTEGER,
                     hidden INTEGER);
                 CREATE TABLE visits (id INTEGER PRIMARY KEY, url INTEGER, visit_time INTEGER,
                     from_visit INTEGER, transition INTEGER, visit_duration INTEGER);
                 INSERT INTO urls VALUES (1,'https://example.org','Page',0,0,0,0);",
            )
            .unwrap();
        let mut host = Self {
            config: config(json!({})),
            github: String::new(),
            root,
        };
        host.ask(provider);
        // Recorded bindings read what their inputs hold from the start.
        for (_, binding) in plan(&host.config, "h").unwrap() {
            if binding.source == github::SPEC.name {
                host.github.clone_from(&binding.name);
            }
            sinex_store::bindings::save(
                conn,
                &sinex_store::bindings::Stored {
                    binding: binding.name.clone(),
                    source: binding.source.clone(),
                    input: binding.input.display().to_string(),
                    key_input: Some(binding.key_input.display().to_string()),
                    part: binding.part.clone(),
                    settings: serde_json::to_value(&binding.settings).unwrap(),
                },
            )
            .await
            .unwrap();
        }
        assert!(!host.github.is_empty());
        host
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().canonicalize().unwrap().join(name)
    }

    /// Point the GitHub binding at `provider`.
    fn ask(&mut self, provider: &Provider) {
        self.config = config(json!({
            "discovery": {
                "inputs": {
                    "zsh": [self.path("history")],
                    "chromium": [self.path("Default/History")],
                    "github": [self.path("repository")],
                    "sinex-telemetry": [self.path("telemetry")],
                },
            },
            "sources": {"code.github": {"options": {
                "token_file": self.path("token"), "repository": "o/r",
                "api": provider.url, "interval_seconds": 3600}}},
        }));
    }

    /// One new command, browser visit and telemetry sample.
    fn activity(&self) {
        std::fs::OpenOptions::new()
            .append(true)
            .open(self.path("history"))
            .unwrap()
            .write_all(b": 1700000002:0;echo synthetic-new\n")
            .unwrap();
        rusqlite::Connection::open(self.path("Default/History"))
            .unwrap()
            .execute_batch("INSERT INTO visits VALUES (1,1,13370000000000000,0,1,0);")
            .unwrap();
        SpoolWriter::open(
            sinex_model::Timestamp::now,
            self.path("telemetry"),
            Rotation::default(),
        )
        .unwrap()
        .append(
            sinex_model::Timestamp::now(),
            br#"{"component":"synthetic","measures":{"value":1.0}}"#,
        )
        .unwrap();
    }

    fn start(
        &self,
        context: &crate::reader_context::ReaderContext,
        conn: PgConnection,
        url: &str,
        status: &SourceStatus,
    ) -> (watch::Sender<bool>, tokio::task::JoinHandle<Result<()>>) {
        let (stop, stopped) = watch::channel(false);
        let running = tokio::spawn(run(
            (conn, url.to_owned()),
            context.blobs.clone(),
            context.writer.clone(),
            "h".into(),
            self.config.clone(),
            Duration::from_millis(10),
            status.clone(),
            stopped,
        ));
        (stop, running)
    }
}

async fn count(conn: &mut PgConnection, event_type: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type = $1")
        .bind(event_type)
        .fetch_one(conn)
        .await
        .unwrap()
}

/// Wait until `event_type` has `expected` events.
async fn admitted(conn: &mut PgConnection, event_type: &str, expected: i64) {
    let found = tokio::time::timeout(Duration::from_secs(60), async {
        while count(conn, event_type).await < expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(found.is_ok(), "no {event_type} while the provider waits");
    assert_eq!(count(conn, event_type).await, expected, "{event_type}");
}

/// The live coverage state and reason of `binding`.
async fn outcome(conn: &mut PgConnection, binding: &str) -> Option<(String, Option<String>)> {
    sqlx::query_as(
        "SELECT e.payload->>'state', e.payload->>'reason' FROM core.events e
         WHERE e.event_type='source.coverage' AND e.payload->>'binding' = $1
           AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)",
    )
    .bind(binding)
    .fetch_optional(conn)
    .await
    .unwrap()
}

async fn unended_runs(conn: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM core.runs WHERE ended_at IS NULL")
        .fetch_one(conn)
        .await
        .unwrap()
}

/// Wait on a blocking worker, so the runner goes on.
async fn second_page_asked(provider: Provider) -> Provider {
    tokio::task::spawn_blocking(move || {
        provider
            .second_asked
            .recv_timeout(Duration::from_secs(60))
            .expect("the provider was asked for its second page");
        provider
    })
    .await
    .unwrap()
}

#[devkit::test(multi_thread)]
async fn local_inputs_are_read_while_a_provider_holds_its_second_page(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let gate = Gate::default();
    let provider = provider(Second::Refuse(gate.clone()));
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let mut host = Host::new(&mut conn, &provider).await;
    let store = host.path("store");
    let mut context = open_context(&url, &store).await;
    let status = SourceStatus::default();
    let (stop, running) = host.start(&context, conn, &url, &status);
    let provider = second_page_asked(provider).await;

    host.activity();
    let conn = &mut context.read_conn;
    admitted(conn, "command.imported", 1).await;
    admitted(conn, "browser.visit", 1).await;
    admitted(conn, "sinex.telemetry", 1).await;
    // The provider still holds its answer, and nothing of it is recorded.
    assert_eq!(provider.requests.load(Ordering::SeqCst), 2);
    let position = sinex_store::positions::load(conn, &host.github).await;
    assert!(position.unwrap().is_none());
    assert_eq!(outcome(conn, &host.github).await, None);

    // Its late refusal is the binding's outcome. The hold after it asks
    // nothing, while local reading goes on.
    gate.open();
    tokio::time::timeout(Duration::from_secs(60), async {
        while outcome(conn, &host.github).await.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let (state, reason) = outcome(conn, &host.github).await.unwrap();
    assert_eq!(state, "missing");
    assert!(reason.as_ref().unwrap().contains("502"), "{reason:?}");
    assert_eq!(
        status.lock().unwrap().failures[&host.github].error,
        "GitHub pull request listing failed (HTTP 5xx)"
    );
    host.activity_again();
    admitted(conn, "command.imported", 2).await;
    assert_eq!(provider.requests.load(Ordering::SeqCst), 2);
    assert_eq!(
        status.lock().unwrap().failures[&host.github].error,
        "GitHub pull request listing failed (HTTP 5xx)"
    );
    assert_eq!(provider.at_once.load(Ordering::SeqCst), 1);
    let position = sinex_store::positions::load(conn, &host.github).await;
    assert!(position.unwrap().is_none());
    stop.send(true).unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(unended_runs(conn).await, 0);

    // After a restart the provider answers: its run is stored once, and
    // another restart asks nothing within the interval.
    let answering = super::remote::provider(Second::Answer);
    host.ask(&answering);
    for restart in 0..2 {
        let conn = PgConnection::connect(&url).await.unwrap();
        let (stop, running) = host.start(&context, conn, &url, &status);
        admitted(&mut context.read_conn, "github.workflow_run", 1).await;
        if restart == 1 {
            host.activity_again();
            admitted(&mut context.read_conn, "command.imported", 3).await;
        }
        stop.send(true).unwrap();
        running.await.unwrap().unwrap();
    }
    let conn = &mut context.read_conn;
    assert_eq!(count(conn, "github.workflow_run").await, 1);
    assert_eq!(count(conn, "browser.visit").await, 1);
    let position = sinex_store::positions::load(conn, &host.github).await;
    assert!(position.unwrap().is_some());
    assert_ne!(outcome(conn, &host.github).await.unwrap().0, "missing");
    assert_eq!(answering.at_once.load(Ordering::SeqCst), 1);
    context.close().await.unwrap();
}

impl Host {
    fn activity_again(&self) {
        std::fs::OpenOptions::new()
            .append(true)
            .open(self.path("history"))
            .unwrap()
            .write_all(b": 1700000003:0;echo synthetic-later\n")
            .unwrap();
    }
}

#[devkit::test(multi_thread)]
async fn a_stop_does_not_wait_for_the_provider(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let gate = Gate::default();
    let provider = provider(Second::Refuse(gate.clone()));
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let host = Host::new(&mut conn, &provider).await;
    let mut context = open_context(&url, &host.path("store")).await;
    let (stop, running) = host.start(&context, conn, &url, &SourceStatus::default());
    let provider = second_page_asked(provider).await;
    stop.send(true).unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(60), running).await;
    // The provider answers only now, so the runner ended without it.
    gate.open();
    ended.unwrap().unwrap().unwrap();
    let conn = &mut context.read_conn;
    let position = sinex_store::positions::load(conn, &host.github).await;
    assert!(position.unwrap().is_none());
    // Being stopped is no finding about the provider.
    assert_eq!(outcome(conn, &host.github).await, None);
    assert_eq!(provider.requests.load(Ordering::SeqCst), 2);
    assert_eq!(unended_runs(conn).await, 0);
    context.close().await.unwrap();
}

/// A reader that waits at a gate or panics where the round's own task calls it.
struct Scripted {
    remote: bool,
    panics: bool,
    gate: Gate,
    polls: Arc<AtomicUsize>,
}

impl Reader for Scripted {
    fn remote(&self) -> bool {
        self.remote
    }

    fn append_file_facts(&self) -> Option<ObservationFacts> {
        assert!(!self.panics, "synthetic round panic");
        None
    }

    fn poll(
        &mut self,
        _clock: sinex_source_core::Clock,
        _: &Value,
    ) -> Result<Acquired, DriverError> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        self.gate.wait();
        Err(DriverError::Read("synthetic poll finished".into()))
    }
}

/// `binding` as an earlier build read it: with `parser`, by `reader`.
fn earlier(binding: &Binding, parser: &str, reader: Scripted) -> BindingReader {
    let format = sources::format_of_source(&binding.source, &binding.parser).unwrap();
    let mut read =
        BindingReader::with_reading(format, binding.clone(), Reading::Polled(Box::new(reader)))
            .unwrap();
    read.binding.parser = parser.into();
    read
}

struct Planned {
    context: crate::reader_context::ReaderContext,
    url: String,
    host: Host,
    bindings: Bindings,
    coverage: Coverage,
    reads: Reads,
    remote: RemoteReads,
    stop: watch::Sender<bool>,
}

impl Planned {
    async fn new(url: String) -> Self {
        let mut conn = PgConnection::connect(&url).await.unwrap();
        let host = Host::new(&mut conn, &provider(Second::Answer)).await;
        let context = open_context(&url, &host.path("store")).await;
        let bindings = Bindings::default();
        let (stop, stopped) = watch::channel(false);
        Self {
            reads: Reads {
                blobs: context.blobs.clone(),
                writer: context.writer.clone(),
                said: bindings.said.clone(),
                status: bindings.status.clone(),
                stop: stopped,
            },
            remote: RemoteReads::new(url.clone()),
            coverage: Coverage::default(),
            stop,
            context,
            url,
            host,
            bindings,
        }
    }

    fn planned(&self, source: &str) -> Binding {
        plan(&self.host.config, "h")
            .unwrap()
            .into_iter()
            .find(|(_, binding)| binding.source == source)
            .unwrap()
            .1
    }

    async fn plan(&mut self) {
        let conn = &mut self.context.read_conn;
        let saved = saved(conn, &self.url, "h").await.unwrap();
        let first = FirstSight::load(conn, "h").await.unwrap();
        let unseen =
            self.bindings
                .extend(&self.host.config, "h", &saved, &first, &mut self.coverage);
        assert!(unseen.is_empty());
    }

    fn start(&mut self) -> usize {
        self.remote
            .start(&self.reads, &mut self.bindings, &mut self.coverage)
    }

    async fn wait_back(&mut self) {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !self
                .remote
                .take_back(
                    &mut self.context.read_conn,
                    "h",
                    &mut self.bindings,
                    &mut self.coverage,
                )
                .await
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    /// The remoteness of every reader of `name` no remote round holds.
    fn readers(&self, name: &str) -> Vec<bool> {
        self.bindings
            .readers
            .iter()
            .filter(|reader| reader.binding.name == name)
            .map(BindingReader::remote)
            .collect()
    }

    fn away(&self, name: &str) -> usize {
        let away = self.bindings.away.iter();
        away.filter(|binding| binding.name == name).count()
    }
}

#[devkit::test(multi_thread)]
async fn a_binding_that_becomes_local_or_remote_is_read_by_exactly_one_round(
    db: devkit::pg::TestDatabase,
) {
    let mut runner = Planned::new(db.url(None)).await;
    let gate = Gate::default();
    let polls = Arc::new(AtomicUsize::new(0));
    let scripted = |remote| Scripted {
        remote,
        panics: false,
        gate: gate.clone(),
        polls: polls.clone(),
    };

    // The shell history was remote, and its poll is still running when the
    // plan makes it local.
    let shell = runner.planned(zsh::SPEC.name);
    runner
        .bindings
        .readers
        .push(earlier(&shell, "synthetic-remote", scripted(true)));
    assert_eq!(runner.start(), 0);
    runner.plan().await;
    assert_eq!(runner.readers(&shell.name), [] as [bool; 0]);
    assert_eq!(runner.away(&shell.name), 1);
    // The remote inputs planned meanwhile wait for the running round, and
    // the local round leaves them out.
    let local = runner.start();
    assert_eq!(runner.readers(&runner.host.github), [true]);
    assert!(
        runner.bindings.readers[..local]
            .iter()
            .all(|reader| !reader.remote())
    );
    gate.open();
    runner.wait_back().await;
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    runner.plan().await;
    assert_eq!(runner.away(&shell.name), 0);
    assert_eq!(runner.readers(&shell.name), [false]);

    // GitHub was local before the plan makes it remote.
    let github = runner.planned(github::SPEC.name);
    runner
        .bindings
        .readers
        .retain(|r| r.binding.name != github.name);
    runner
        .bindings
        .readers
        .push(earlier(&github, "synthetic-local", scripted(false)));
    runner.plan().await;
    assert_eq!(runner.readers(&github.name), [true]);
    let local = runner.start();
    assert_eq!(local, runner.bindings.readers.len());
    assert_eq!(runner.readers(&github.name), [] as [bool; 0]);
    assert_eq!(runner.away(&github.name), 1);
    runner.wait_back().await;
    assert_eq!(runner.readers(&github.name), [true]);
    let Planned {
        context,
        remote,
        reads,
        ..
    } = runner;
    remote.end().await.unwrap();
    drop(reads);
    context.close().await.unwrap();
}

#[devkit::test(multi_thread)]
async fn a_panicked_remote_round_is_reported_and_leaves_local_reading_alone(
    db: devkit::pg::TestDatabase,
) {
    let mut runner = Planned::new(db.url(None)).await;
    runner.plan().await;
    let github = runner.planned(github::SPEC.name);
    runner
        .bindings
        .readers
        .retain(|r| r.binding.name != github.name);
    runner.bindings.readers.push(earlier(
        &github,
        &github.parser,
        Scripted {
            remote: true,
            panics: true,
            gate: Gate::default(),
            polls: Arc::default(),
        },
    ));
    let local = runner.start();
    runner.host.activity();
    let mut rounds = Rounds::default();
    runner
        .reads
        .round(
            &mut runner.context.read_conn,
            &mut rounds,
            &mut runner.bindings.readers[..local],
        )
        .await;
    admitted(&mut runner.context.read_conn, "command.imported", 1).await;
    runner.wait_back().await;
    let mut errors = Vec::new();
    runner
        .coverage
        .flush(
            &mut runner.context.read_conn,
            &runner.context.blobs,
            &runner.context.writer,
            crate::material_access::Access::default(),
            &mut errors,
        )
        .await;
    assert!(errors.is_empty());
    let (state, reason) = outcome(&mut runner.context.read_conn, &github.name)
        .await
        .unwrap();
    assert_eq!(state, "missing");
    assert!(reason.unwrap().contains("stopped"));
    // The next plan reads the binding again.
    runner.plan().await;
    assert_eq!(runner.readers(&github.name), [true]);
    let Planned {
        mut context,
        coverage,
        reads,
        remote,
        ..
    } = runner;
    remote.end().await.unwrap();
    rounds.end(&mut context.read_conn).await.unwrap();
    coverage.end(&mut context.read_conn).await.unwrap();
    drop(reads);
    context.close().await.unwrap();
}

#[devkit::test]
async fn current_local_readers_get_another_turn_during_a_long_history_walk(
    db: devkit::pg::TestDatabase,
) {
    struct Record {
        number: usize,
        seen: Arc<Mutex<Vec<usize>>>,
        stop: watch::Sender<bool>,
    }
    impl Reader for Record {
        fn append_file_facts(&self) -> Option<ObservationFacts> {
            Some(ObservationFacts {
                mtime_ns: Some(self.number as i128),
                ..Default::default()
            })
        }
        fn poll(
            &mut self,
            _clock: sinex_source_core::Clock,
            _: &Value,
        ) -> Result<Acquired, DriverError> {
            let mut seen = self.seen.lock().unwrap();
            seen.push(self.number);
            if seen.len() == 6 {
                self.stop.send_replace(true);
            }
            Err(DriverError::Read("synthetic end of poll".into()))
        }
    }

    let mut runner = Planned::new(db.url(None)).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let file = runner.planned(zsh::SPEC.name);
    let stream = runner.planned("sinex.telemetry");
    let mut readers = Vec::new();
    for number in 0..=2001 {
        let mut binding = if number == 2001 {
            stream.clone()
        } else {
            file.clone()
        };
        if number < 2000 {
            binding.name = format!("history-{number}");
            binding.input = runner.host.path(&binding.name);
            binding.key_input = binding.input.clone();
        }
        let format = sources::format_of_source(&binding.source, &binding.parser).unwrap();
        let driver = Record {
            number,
            seen: seen.clone(),
            stop: runner.stop.clone(),
        };
        readers.push(
            BindingReader::with_reading(format, binding, Reading::Polled(Box::new(driver)))
                .unwrap(),
        );
    }
    let current = local::order(&mut readers);
    let mut rounds = Rounds::default();
    runner
        .reads
        .local_round(
            &mut runner.context.read_conn,
            &mut rounds,
            &mut readers,
            current,
            Duration::ZERO,
        )
        .await;
    assert_eq!(*seen.lock().unwrap(), [2000, 2001, 0, 2000, 2001, 1]);
    let Planned {
        mut context,
        coverage,
        reads,
        remote,
        ..
    } = runner;
    remote.end().await.unwrap();
    rounds.end(&mut context.read_conn).await.unwrap();
    coverage.end(&mut context.read_conn).await.unwrap();
    drop(reads);
    context.close().await.unwrap();
}
