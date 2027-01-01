//! The daemon samples its own state every minute (how far the publisher, the
//! search index and each derivation are behind, how many keys wait, what each
//! derivation computed since the previous sample, each source's counts) and
//! spools one line per part. The `sinex.telemetry`
//! binding reads the spool like any live capture. Samples share event
//! admission, visibility, replay and the commit log.
pub(crate) mod storage;
use crate::derivation_runner::Counts;
use crate::{Result, publisher};
use async_nats::jetstream;
use sinex_model::Timestamp;
use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter};
use sinex_sources::sources::telemetry::Sample;
use sqlx::{Connection, PgConnection};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::watch;

/// How often the daemon samples itself.
pub(crate) const EVERY: Duration = Duration::from_secs(60);

/// The spool the daemon writes its samples to when none is configured: one
/// beside the content store's own directories.
pub(crate) fn spool(store: &Path) -> PathBuf {
    store.join("telemetry")
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("telemetry read: {0}")]
    Read(#[from] sinex_store::Error),
    #[error("telemetry spool: {0}")]
    Spool(#[from] std::io::Error),
}

/// What the running sampler last did, shared with status so status does not
/// learn about a failing sampler only through the samples it failed to write.
#[derive(Clone, Default)]
pub(crate) struct SamplerStatus {
    state: std::sync::Arc<std::sync::Mutex<SamplerState>>,
    paths: std::sync::Arc<BTreeMap<String, PathBuf>>,
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub(crate) struct SamplerState {
    /// Whether this daemon samples itself at all.
    pub running: bool,
    pub started_at: Option<Timestamp>,
    /// The publisher consumer the last sample measured.
    pub publisher: Option<String>,
    pub last_sampled_at: Option<Timestamp>,
    pub last_error: Option<String>,
    pub last_error_at: Option<Timestamp>,
    pub storage: Vec<storage::Volume>,
    #[serde(skip)]
    // Status readers clone only a handle to the sampler's multi-day history.
    history: std::sync::Arc<storage::History>,
}

impl SamplerState {
    pub(crate) fn resume_storage(
        &mut self,
        stored: impl IntoIterator<Item = (u64, Timestamp, u64)>,
    ) {
        std::sync::Arc::make_mut(&mut self.history).resume(stored);
    }

    pub(crate) fn observe_storage(
        &mut self,
        at: Timestamp,
        observed: impl IntoIterator<Item = (String, std::result::Result<(u64, u64), String>)>,
    ) {
        self.storage = std::sync::Arc::make_mut(&mut self.history).observe(at, observed);
    }
}

impl SamplerStatus {
    pub(crate) fn new(paths: BTreeMap<String, PathBuf>) -> Self {
        Self {
            paths: paths.into(),
            ..Self::default()
        }
    }
    pub(crate) fn get(&self) -> SamplerState {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub(crate) fn update(&self, change: impl FnOnce(&mut SamplerState)) {
        change(&mut self.state.lock().unwrap_or_else(|e| e.into_inner()));
    }
}

/// What each derivation did since the previous sample, from the runner's own
/// counts: keys computed, inputs read, outputs written and the seconds spent
/// reading, computing and writing.
pub(crate) struct DerivationWork {
    feed: watch::Receiver<BTreeMap<String, Counts>>,
    previous: BTreeMap<String, Counts>,
}

impl DerivationWork {
    pub(crate) fn new(feed: watch::Receiver<BTreeMap<String, Counts>>) -> Self {
        Self {
            feed,
            previous: BTreeMap::new(),
        }
    }

    /// The figures since the last call for every derivation the runner
    /// schedules: zero for one without work, and none at all once the runner
    /// has stopped, so an unavailable count is never read as idle.
    fn since_last(&mut self) -> BTreeMap<String, Vec<(&'static str, f64)>> {
        if self.feed.has_changed().is_err() {
            self.previous.clear();
            return BTreeMap::new();
        }
        let now = self.feed.borrow_and_update().clone();
        let mut out = BTreeMap::new();
        for (name, c) in &now {
            let before = self.previous.get(name).cloned().unwrap_or_default();
            // Counts only grow within one runner.
            let count = |now: usize, before: usize| now.saturating_sub(before) as f64;
            let seconds =
                |now: Duration, before: Duration| now.saturating_sub(before).as_secs_f64();
            out.insert(
                name.clone(),
                vec![
                    ("keys_computed", count(c.keys, before.keys)),
                    ("inputs_read", count(c.inputs, before.inputs)),
                    ("outputs_written", count(c.admitted, before.admitted)),
                    ("read_s", seconds(c.read, before.read)),
                    ("compute_s", seconds(c.compute, before.compute)),
                    ("write_s", seconds(c.write, before.write)),
                ],
            );
        }
        self.previous = now;
        out
    }
}

/// Write one sample of every part to `writer`.
pub(crate) async fn sample(
    conn: &mut PgConnection,
    writer: &mut SpoolWriter,
    broker: (&jetstream::Context, &str),
    per_event: &[(&str, &[&str])],
    work: &mut DerivationWork,
    status: &SamplerStatus,
) -> Result<usize, Error> {
    let publisher = match publisher::current_consumer(conn, broker.0, broker.1).await {
        Ok(consumer) => Some(consumer),
        Err(error) => {
            eprintln!("sinexd: publisher telemetry: {error}");
            None
        }
    };
    let mut readings = sinex_store::telemetry::read(conn, publisher.as_deref(), per_event).await?;
    let mut done = work.since_last();
    for r in &mut readings {
        if r.component == "derivation"
            && let Some(figures) = done.remove(&r.name)
        {
            r.measures
                .extend(figures.into_iter().map(|(k, v)| (k.to_owned(), v)));
        }
    }
    let at = Timestamp::now();
    let paths = status.paths.clone();
    let observed = tokio::task::spawn_blocking(move || {
        paths
            .iter()
            .map(|(name, path)| (name.clone(), storage::capacity(path)))
            .collect::<Vec<_>>()
    })
    .await
    .map_err(std::io::Error::other)?;
    status.update(|state| {
        state.publisher = publisher;
        state.observe_storage(at, observed);
        readings.extend(state.storage.iter().filter_map(storage::Volume::reading));
    });
    for r in &readings {
        writer.append_json(
            at,
            &Sample {
                component: r.component.to_owned(),
                name: r.name.clone(),
                measures: r.measures.clone(),
            },
        )?;
    }
    // A sample is rare and small; sync it now rather than leaving up to a
    // segment's age of samples in the page cache, off the async workers.
    if let Some(data) = writer.sync_later()? {
        tokio::task::spawn_blocking(move || data.sync_data())
            .await
            .map_err(std::io::Error::other)??;
    }
    Ok(readings.len())
}

/// A failed read has written no spool lines. Replace a dead connection before
/// retrying so a database restart does not disable all later samples.
async fn sample_reconnecting(
    conn: &mut PgConnection,
    database: &str,
    writer: &mut SpoolWriter,
    broker: (&jetstream::Context, &str),
    per_event: &[(&str, &[&str])],
    work: &mut DerivationWork,
    status: &SamplerStatus,
) -> Result<usize, Error> {
    match sample(conn, writer, broker, per_event, work, status).await {
        Err(Error::Read(error)) => {
            eprintln!("sinexd: telemetry read: {error}; reconnecting");
            *conn = PgConnection::connect(database)
                .await
                .map_err(sinex_store::Error::from)?;
            sample(conn, writer, broker, per_event, work, status).await
        }
        result => result,
    }
}

/// Sample every [`EVERY`] until `stop` is set. A failed sample is reported
/// and the next one tried; telemetry never stops the daemon.
#[expect(
    clippy::too_many_arguments,
    reason = "This task owns the sampler connection and stop channel separately from the streams it observes"
)]
pub(crate) async fn run(
    connection: (PgConnection, String),
    host: String,
    spool: PathBuf,
    js: jetstream::Context,
    confirmed: String,
    per_event: Vec<(&'static str, &'static [&'static str])>,
    mut work: DerivationWork,
    status: SamplerStatus,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let (mut conn, database) = connection;
    status.update(|state| {
        state.running = true;
        state.started_at = Some(Timestamp::now());
    });
    match sinex_store::telemetry::free_space(&mut conn, &host, storage::WINDOW).await {
        Ok(stored) => status.update(|state| state.resume_storage(stored)),
        // Without them the estimate waits for enough new samples.
        Err(error) => eprintln!("sinexd: stored free-space samples: {error}"),
    }
    let mut writer =
        SpoolWriter::open_unwatched(sinex_model::Timestamp::now, &spool, Rotation::default())
            .map_err(|e| crate::Error::file(&spool, e))?;
    // Nothing samples while the daemon is down. Returning ends the watch.
    writer
        .watching()
        .map_err(|e| crate::Error::file(&spool, e))?;
    loop {
        match sample_reconnecting(
            &mut conn,
            &database,
            &mut writer,
            (&js, &confirmed),
            &per_event,
            &mut work,
            &status,
        )
        .await
        {
            Ok(_) => status.update(|state| state.last_sampled_at = Some(Timestamp::now())),
            Err(error) => {
                eprintln!("sinexd: telemetry: {error}");
                status.update(|state| {
                    state.last_error = Some(match &error {
                        Error::Read(_) => "telemetry read failed".to_owned(),
                        Error::Spool(io) => format!("telemetry spool: {}", io.kind()),
                    });
                    state.last_error_at = Some(Timestamp::now());
                });
            }
        }
        tokio::select! {
            () = tokio::time::sleep(EVERY) => {}
            _ = stop.wait_for(|stopped| *stopped) => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
