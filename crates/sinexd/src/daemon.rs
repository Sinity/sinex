//! The running daemon: tasks under one supervisor in one tokio runtime, built
//! once here from one configuration. Every task gets the connections and
//! handles it needs from this function; none opens its own configuration. A
//! task that ends with an error stops the daemon, so the service manager
//! restarts it whole.
//!
//! Built: the writer, the derivation runner for keyed and per-event
//! derivations, the commit-log reader for read models, the confirmed-stream
//! publisher, the NATS ingress with its have responder, and the telemetry
//! sampler, whose spool the binding runner reads with the configured sources. Every commit wakes
//! the reader; the runner, the publisher and signals wake at most once a second. The API serves reads from its
//! own pool and writes through the writer. The source tasks and signals are
//! added here by their lanes.
//!
//! The API socket is bound only after NATS acknowledges every producer request
//! subscription on the connection, so a client's first producer request after
//! the socket appears is served; subscription failures stop the daemon.
use crate::api::{self, Api};
use crate::commit_reader;
use crate::dirty_keys::Registered;
use crate::{Error, Result};
use crate::{binding_runner, derivation_runner, ingress, publisher, telemetry, writer};
use sinex_protocol::Subjects;
use sinex_store::Blobs;
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::task::{AbortHandle, Id, JoinSet};

/// How often the derivation runner looks for work when no commit woke it:
/// keys whose outputs wait on readings outside their window are decided as time passes.
const RUNNER_IDLE: Duration = Duration::from_secs(30);

/// How often the binding runner reads every configured binding again.
const BINDINGS_EVERY: Duration = Duration::from_secs(5);

// Leave time within the ten-second stop bound for cancelled task joins,
// runtime teardown and the service manager to reap the process.
const STOP_GRACE: Duration = Duration::from_secs(7);
const ABORT_GRACE: Duration = Duration::from_secs(1);
pub(crate) const RUNTIME_STOP_GRACE: Duration = Duration::from_secs(1);

/// Losing the supervisor also ends the service, even without a final true.
pub(crate) async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    stop.wait_for(|stopped| *stopped).await.ok();
}

#[derive(Default, serde::Serialize)]
struct ShutdownSummary {
    requested: usize,
    joined: usize,
    failed: usize,
    cancelled: usize,
    panicked: usize,
    abort_requested: usize,
    writer_joined: bool,
    tasks: Vec<StoppedTask>,
}

#[derive(serde::Serialize)]
struct StoppedTask {
    name: &'static str,
    outcome: StopOutcome,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum StopOutcome {
    Complete,
    PublicationDeferred,
    Failed,
    Cancelled,
    Panicked,
    JoinError,
    StillRunning,
}

#[derive(Default)]
struct Tasks {
    running: JoinSet<Result<StopOutcome>>,
    names: HashMap<Id, &'static str>,
    shutdown: ShutdownSummary,
    /// The first task that failed or panicked once shutdown began; the
    /// process reports it rather than a clean stop.
    failure: Option<Error>,
}

impl Tasks {
    fn spawn<F>(&mut self, name: &'static str, task: F) -> AbortHandle
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        self.spawn_with_outcome(
            name,
            async move { task.await.map(|()| StopOutcome::Complete) },
        )
    }

    fn spawn_with_outcome<F>(&mut self, name: &'static str, task: F) -> AbortHandle
    where
        F: Future<Output = Result<StopOutcome>> + Send + 'static,
    {
        let task = self.running.spawn(task);
        self.names.insert(task.id(), name);
        self.shutdown.requested += 1;
        task
    }

    async fn join_next(&mut self) -> Option<Result<&'static str>> {
        let (id, outcome, error) = match self.running.join_next_with_id().await? {
            Ok((id, Ok(outcome))) => (id, outcome, None),
            // The task's own error, typed, so a refusal keeps its exit status.
            Ok((id, Err(error))) => {
                self.shutdown.failed += 1;
                (id, StopOutcome::Failed, Some(error))
            }
            Err(error) => {
                let outcome = if error.is_cancelled() {
                    self.shutdown.cancelled += 1;
                    StopOutcome::Cancelled
                } else if error.is_panic() {
                    self.shutdown.panicked += 1;
                    StopOutcome::Panicked
                } else {
                    self.shutdown.failed += 1;
                    StopOutcome::JoinError
                };
                (
                    error.id(),
                    outcome,
                    Some(Error::internal(error.to_string())),
                )
            }
        };
        let name = self.names.remove(&id).expect("supervised task has a name");
        self.shutdown.joined += 1;
        self.shutdown.writer_joined |= name == "writer" && matches!(outcome, StopOutcome::Complete);
        self.shutdown.tasks.push(StoppedTask { name, outcome });
        Some(match error {
            Some(error) => Err(error.within(name)),
            None => Ok(name),
        })
    }

    async fn join_until(&mut self, grace: Duration) {
        // finish_reporting counts and aborts the tasks left when grace expires.
        tokio::time::timeout(grace, async {
            while let Some(joined) = self.join_next().await {
                if let Err(error) = joined
                    && self.failure.is_none()
                    && !self
                        .shutdown
                        .tasks
                        .last()
                        .is_some_and(|task| matches!(task.outcome, StopOutcome::Cancelled))
                {
                    self.failure = Some(error);
                }
            }
        })
        .await
        .ok();
    }

    #[cfg(test)]
    async fn finish(self, grace: Duration) -> ShutdownSummary {
        self.finish_reporting(grace).await.0
    }

    /// Stop every task, returning the summary and the first task failure
    /// (an error or a panic; not a cancellation) met while stopping.
    async fn finish_reporting(mut self, grace: Duration) -> (ShutdownSummary, Option<Error>) {
        self.join_until(grace).await;
        self.shutdown.abort_requested = self.running.len();
        self.running.abort_all();
        self.join_until(ABORT_GRACE).await;
        let mut remaining: Vec<_> = self.names.into_values().collect();
        remaining.sort_unstable();
        self.shutdown
            .tasks
            .extend(remaining.into_iter().map(|name| StoppedTask {
                name,
                outcome: StopOutcome::StillRunning,
            }));
        (self.shutdown, self.failure)
    }
}

pub(crate) struct Options {
    pub class_recipient: Option<Arc<sinex_sealing::Recipient>>,
    pub library_cache: PathBuf,
    pub database: String,
    pub store: PathBuf,
    pub segment_bytes: Option<std::num::NonZeroU64>,
    pub broker: crate::BrokerOptions,
    pub producer_grants: ingress::fetch::ProducerGrants,
    pub host: String,
    pub api: ApiOptions,
    /// The sources configuration (`sources.json`) the binding runner reads.
    pub sources: Option<PathBuf>,
    /// Where the daemon spools its telemetry samples.
    pub telemetry_spool: PathBuf,
    /// The service manager's notification socket: readiness once the API
    /// accepts requests, and the startup phase before that.
    pub notify: Option<crate::notify::Notify>,
    /// Print writer, read-model and publisher timings on standard error.
    pub report_timings: bool,
}

pub(crate) struct ApiOptions {
    pub socket: PathBuf,
    pub listen: Option<std::net::SocketAddr>,
    /// Directory holding `read.token`, `agent.token` and `operator.token`,
    /// and optionally `agent.grants` (classes the agent token may read).
    pub tokens: PathBuf,
    pub zone: jiff::tz::TimeZone,
    pub day_start: jiff::civil::Time,
}

pub(crate) async fn connect(url: &str, task: &str) -> Result<PgConnection> {
    open_connection(url.parse::<PgConnectOptions>()?.application_name(task)).await
}

async fn open_connection(options: PgConnectOptions) -> Result<PgConnection> {
    PgConnection::connect_with(&options)
        .await
        .map_err(|e| Error::from(e).within("database"))
}

/// Connect a task that follows the commit log and saves its position with
/// what it wrote. A power loss takes both back together and the task reads
/// the same commits again, so its own commits need no disk flush each.
async fn connect_follower(url: &str, task: &str) -> Result<PgConnection> {
    let options = url.parse::<PgConnectOptions>()?.application_name(task);
    open_connection(options.options([("synchronous_commit", "off")])).await
}

/// Commits as the derivation runner, the publisher and signals see them. The first after a pause
/// wakes them at once, those of the next second together, so what these tasks
/// write grows with the time that passes and not with the number of commits.
fn gathered(mut commits: watch::Receiver<u64>) -> watch::Receiver<u64> {
    let (sender, gathered) = watch::channel(*commits.borrow());
    tokio::spawn(async move {
        while commits.changed().await.is_ok() {
            sender.send_replace(*commits.borrow_and_update());
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    gathered
}

pub(crate) async fn run(o: Options) -> Result<()> {
    let blobs = Blobs::open_with_segment_bytes(
        &o.store,
        o.segment_bytes.unwrap_or(std::num::NonZeroU64::MAX),
    )?;
    let (stop_tx, stop) = watch::channel(false);
    let mut tasks = Tasks::default();
    // Supervise startup too: it can already own a writer transaction before
    // the API and the complete task set are ready.
    let outcome = tokio::select! {
        biased;
        _ = shutdown_signal() => Ok(()),
        result = serve(o, blobs, stop, &mut tasks) => result,
    };
    stop_tx.send_replace(true);
    let (shutdown, failure) = tasks.finish_reporting(STOP_GRACE).await;
    eprintln!(
        "sinexd: shutdown {}",
        serde_json::to_string(&shutdown).expect("shutdown result serializes")
    );
    // A clean signal does not hide a task (the writer finishing an accepted
    // job) that failed while stopping.
    match (outcome, failure) {
        (Ok(()), Some(failure)) => Err(failure),
        (outcome, _) => outcome,
    }
}

async fn serve(
    mut o: Options,
    blobs: Blobs,
    stop: watch::Receiver<bool>,
    tasks: &mut Tasks,
) -> Result<()> {
    crate::notify::phase(o.notify.as_ref(), "connecting to the broker");
    let tokens = api::Tokens::load(&o.api.tokens).map_err(|e| Error::file(&o.api.tokens, e))?;
    let client = o.broker.connect().await?;
    let confirmed_bytes = o.broker.confirmed_bytes();
    let subjects = Subjects::new(o.broker.subject_root);
    let js = publisher::context(client.clone());

    let (commits_tx, commits) = watch::channel(0u64);
    let (read_models_tx, read_models) = watch::channel(());
    let followed = gathered(commits.clone());
    let (mut handle, queues) = writer::channels();
    handle.class_recipient = o.class_recipient.clone();
    crate::notify::phase(o.notify.as_ref(), "claiming and recovering the writer");
    let writer_conn = connect(&o.database, "sinex.writer").await?;
    let mut writer_conn = writer::claim(writer_conn).await?;
    crate::backup::policy::recover(&mut writer_conn).await?;
    blobs.recover(&mut writer_conn).await?;
    crate::catalog::install_built_in_sources(&mut writer_conn).await?;
    for grant in o
        .producer_grants
        .values_mut()
        .filter_map(|grant| grant.write.as_mut())
    {
        sinex_store::source_declarations::register_configured(
            &mut writer_conn,
            &mut grant.source_declarations,
        )
        .await
        .map_err(|error| {
            Error::internal(format!("registering configured source catalog: {error}"))
        })?;
    }
    let producer_grants = Arc::new(o.producer_grants);
    handle.producer_grants = producer_grants.clone();
    // The configured derivations run in the runner, keyed and per-event
    // (screen text included).
    // Fusion runs only the families with a written definition; an invalid
    // declaration refuses to start, naming the family and the reason.
    sinex_derivations::fusion::declaration::check().map_err(Error::bad_value)?;
    let (mut sources, catalog) =
        derivation_runner::Catalog::load(o.sources.as_deref(), derivation_runner::Catalog::new)?;
    let daemon_derivations = catalog.names();
    let built_names = catalog.built_names();
    sinex_sources::discovery::apply_exclusions(&mut sources.exclude);
    let exclusions = sources
        .exclude
        .iter()
        .filter_map(|(name, exclusion)| {
            exclusion
                .as_ref()
                .map(|exclusion| (name.clone(), exclusion.reason.clone()))
        })
        .collect();
    sinex_store::registry::write_exclusions(&mut writer_conn, &exclusions).await?;
    let capture_telemetry = sources
        .exclude
        .get(sinex_sources::sources::telemetry::SPEC.name)
        .is_none_or(Option::is_none);
    if capture_telemetry {
        // Discovery needs the spool before its first planning turn.
        std::fs::create_dir_all(&o.telemetry_spool)
            .map_err(|error| Error::from(error).within("telemetry spool"))?;
        sources
            .discovery
            .inputs
            .entry(sinex_sources::sources::telemetry::FORMAT.name.to_owned())
            .or_default()
            .push(o.telemetry_spool.clone());
    }
    let (readers_stop, mut s) = (catalog.readers_stop.clone(), stop.clone());
    tasks.spawn("reader stop", async move {
        crate::daemon::wait_for_stop(&mut s).await;
        readers_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    });
    let active_derivations = catalog.select(|name| sources.runs(name) == Some(true));
    let sampled_derivations = capture_telemetry.then(|| {
        active_derivations
            .per_event
            .iter()
            .map(|d| (d.name(), d.inputs_types()))
            .collect()
    });
    for (name, _) in sources.derivations.iter().filter(|(_, runs)| !**runs) {
        eprintln!("sinexd: derivation {name} is turned off by the configuration");
    }
    let time_settings =
        sinex_model::time_settings::TimeSettings::from_parts(o.api.zone.clone(), o.api.day_start)?;
    // Admission marks the keys of every keyed derivation the build has,
    // running or not. A derivation turned off is paused: its marks wait, and
    // it computes them when it runs again.
    let selected = sinex_store::registry::selected_derivations(&mut writer_conn).await?;
    let dirty_keys = Arc::new(
        Registered::new(&catalog.keyed, time_settings.clone())
            .defer_unselected(&active_derivations.keyed, &selected),
    );
    let url = o.database.clone();
    let writer_store = blobs.clone();
    tasks.spawn("writer", async move {
        writer::run_notifying(
            url,
            writer_conn,
            queues.reporting_timings(o.report_timings),
            dirty_keys,
            Some(writer_store),
            commits_tx,
        )
        .await
    });

    let runner = derivation_runner::DerivationRunner::start(
        connect(&o.database, "sinex.derivations").await?,
        handle.clone(),
        active_derivations,
        &built_names,
        &o.host,
        time_settings,
        crate::build_identity::current()?,
    )
    .await?
    .with_blobs(blobs.clone());
    let derivation_counts = runner.counts_feed();
    let wake = Arc::new(Notify::new());
    let (w, mut c, s) = (wake.clone(), followed.clone(), stop.clone());
    tasks.spawn("derivation runner", async move {
        tokio::select! {
            result = runner.run(w.clone(), RUNNER_IDLE, s) => result,
            () = async move {
                while c.changed().await.is_ok() {
                    w.notify_one();
                }
            } => Ok(()),
        }
    });

    let reader_conn = connect_follower(&o.database, "sinex.read_models").await?;
    let reader = commit_reader::Reader::open(reader_conn, commit_reader::read_models())
        .await
        .map_err(|error| error.within("opening read models"))?
        .reporting_timings(o.report_timings);
    // Not gathered: a search right after a write should find it, and a page
    // of a read model asks for no disk flush.
    let (c, s) = (commits.clone(), stop.clone());
    tasks.spawn("commit-log reader", reader.run(c, read_models_tx, s));

    let telemetry_js = js.clone();
    let confirmed = subjects.confirmed_stream();
    let publisher_conn = connect_follower(&o.database, "sinex.publisher").await?;
    let (c, s, sj) = (followed.clone(), stop.clone(), subjects.clone());
    let report_timings = o.report_timings;
    tasks.spawn_with_outcome("publisher", async move {
        let in_flight = publisher::run(
            publisher_conn,
            js,
            sj,
            confirmed_bytes,
            c,
            s,
            report_timings,
        )
        .await?;
        Ok(if in_flight {
            StopOutcome::PublicationDeferred
        } else {
            StopOutcome::Complete
        })
    });

    // Readers never use the writer's connection.
    let reads = sinex_store::query::read_pool()
        .max_connections(16)
        .connect_with(
            o.database
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .application_name("sinex.api"),
        )
        .await
        .map_err(|e| Error::from(e).within("read pool"))?;
    let source_status = crate::binding_runner::SourceStatus::default();
    let mut storage_paths = sources.storage_paths.clone();
    storage_paths.insert("store".into(), o.store.clone());
    let sampler = telemetry::SamplerStatus::new(storage_paths);
    let reader_api = Api {
        changes: Some((commits.clone(), read_models.clone())),
        backup_copy: Default::default(),
        backup_producers: Some((
            client.clone(),
            subjects.clone(),
            producer_grants
                .iter()
                .filter(|(_, grant)| grant.write.is_some())
                .map(|(name, _)| name.clone())
                .collect(),
        )),
        source_config: Arc::new(sources.clone()),
        source_status: source_status.clone(),
        sampler: sampler.clone(),
        running_stages: Default::default(),
        sql_cursors: Default::default(),
        stop: stop.clone(),
        reads: reads.clone(),
        writer: Some(handle.clone()),
        blobs: blobs.clone(),
        zone: o.api.zone.clone(),
        day_start: o.api.day_start,
        derivations: catalog,
        agent_grants: api::agent_grants(&o.api.tokens)
            .map_err(|e| Error::file(&o.api.tokens, e))?,
        unlock: Default::default(),
        host: o.host.clone(),
        library_cache: o.library_cache.clone(),
        library_roots: if sources
            .exclude
            .get("library.scan")
            .is_some_and(Option::is_some)
        {
            Vec::new()
        } else {
            sources
                .discovery
                .input_roots
                .get("library")
                .into_iter()
                .chain(
                    sources
                        .discovery
                        .inputs
                        .get(sinex_sources::sources::library::FORMAT.name),
                )
                .flatten()
                .cloned()
                .collect()
        },
    };
    let operations = Arc::new(api::operation_table(reader_api.clone()));
    if let Some(settings_identity) = reader_api.public_context()?.settings_identity {
        let (signals_api, c, s) = (reader_api.clone(), followed, stop.clone());
        tasks.spawn(
            "signals",
            crate::signals::run(signals_api, settings_identity, c, read_models.clone(), s),
        );
    }
    crate::notify::phase(
        o.notify.as_ref(),
        "waiting for producer request subscriptions",
    );
    let config = api::Config {
        socket: o.api.socket.clone(),
        listen: o.api.listen,
        tokens,
        notify: o.notify.clone(),
    };
    let (c, mut s) = (commits.clone(), stop.clone());
    let (producer_requests_ready, ready) = tokio::sync::oneshot::channel();
    let reader_operations = operations.clone();
    tasks.spawn("API", async move {
        match ready.await {
            Ok(()) => {
                eprintln!("sinexd: API on {}", config.socket.display());
                api::serve(
                    config,
                    reader_api,
                    reader_operations,
                    c,
                    read_models,
                    async move {
                        crate::daemon::wait_for_stop(&mut s).await;
                    },
                )
                .await
            }
            Err(_) => Err(Error::internal(
                "producer request subscriptions did not become ready",
            )),
        }
    });

    if let Some(sampled_derivations) = sampled_derivations {
        let conn = connect(&o.database, "sinex.telemetry").await?;
        tasks.spawn(
            "telemetry",
            telemetry::run(
                (conn, o.database.clone()),
                o.host.clone(),
                o.telemetry_spool,
                telemetry_js,
                confirmed,
                sampled_derivations,
                telemetry::DerivationWork::new(derivation_counts),
                sampler,
                stop.clone(),
            ),
        );
    }

    // The configured sources and the telemetry spool, read continuously by
    // the binding runner. A configuration naming an unknown source or format
    // stops the daemon here; the runner plans it again as files appear.
    binding_runner::plan(&sources, &o.host)?;
    let (read_conn, database, b, w, host, s) = (
        connect(&o.database, "sinex.bindings").await?,
        o.database.clone(),
        blobs.clone(),
        handle.clone(),
        o.host.clone(),
        stop.clone(),
    );
    tasks.spawn(
        "binding runner",
        binding_runner::run(
            (read_conn, database),
            b,
            w,
            host,
            sources,
            BINDINGS_EVERY,
            source_status.clone(),
            s,
        ),
    );

    let requests = ingress::Requests {
        source_status,
        operations,
        client: client.clone(),
        consumer_admin: std::sync::Arc::new(tokio::sync::Mutex::new(())),
        read_grants: producer_grants.clone(),
        subjects: subjects.clone(),
        reads,
        blobs: blobs.clone(),
    };
    let mut ingest = ingress::Ingest::new(
        subjects,
        handle.clone(),
        connect(&o.database, "sinex.ingress").await?,
        blobs.clone(),
        o.host.clone(),
        producer_grants,
    )?;
    ingest.daemon_derivations = daemon_derivations;
    let s = stop.clone();
    tasks.spawn(
        "ingress",
        ingress::run(client, ingest, requests, s, producer_requests_ready),
    );
    // The writer stops when every handle is gone; the tasks above hold theirs.
    drop(handle);

    match tasks.join_next().await {
        Some(Ok(name)) => Err(Error::internal(format!("{name} stopped"))),
        Some(Err(error)) => Err(error),
        None => Err(Error::internal("daemon has no running tasks")),
    }
}

async fn shutdown_signal() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}

#[cfg(test)]
mod tests;
