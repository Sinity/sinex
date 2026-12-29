//! Live sources run by an outside producer (`sinex-session`, a satellite's
//! `sinex-capture`): each source's capture writes its spool on its own
//! thread, and one loop produces what the spools hold to `sinexd` over the
//! NATS ingress. Both programs build their sources from the registry's formats
//! and share this loop.
use crate::discovery::CapturePlan;
use crate::sources;
use serde_json::Value;
use sinex_protocol::ProducerHello;
use sinex_source_core::binding::{Binding, InputFormat, Reader, Settings};
use sinex_source_core::capture::CaptureStop;
use sinex_source_core::drivers::producer::{Error, Position, Producer, Store};
use sinex_source_core::drivers::spool_health::Counter;
use sinex_source_core::{Source, discovery::DiscoveryContext};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Connection settings, kept until capture has started so an unavailable bus
/// cannot prevent spooling.
pub struct Connection {
    pub url: String,
    pub password_file: Option<std::path::PathBuf>,
    pub subjects: sinex_protocol::Subjects,
    pub producer: String,
    pub upload: bool,
    /// How long to wait for each frame's acknowledgment
    /// ([`sinex_source_core::drivers::producer::ACK_WAIT`] in production).
    pub ack_wait: std::time::Duration,
    /// How long publishing waits after a failure before trying again
    /// ([`Backoff::PUBLISHING`] in production).
    pub retry: Backoff,
}

/// A doubling retry delay between `first` and `ceiling`.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    pub first: Duration,
    pub ceiling: Duration,
}

impl Backoff {
    /// Publishing retries from one second, doubling to thirty.
    pub const PUBLISHING: Backoff = Backoff {
        first: Duration::from_secs(1),
        ceiling: Duration::from_secs(30),
    };
}

impl Connection {
    async fn connect(&self, hello: &ProducerHello, store: &Store) -> Result<Producer, Error> {
        let producer = Producer::connect(
            &self.url,
            self.password_file.as_deref(),
            self.subjects.clone(),
            &self.producer,
            hello,
        )
        .await?
        .with_ack_wait(self.ack_wait);
        Ok(if self.upload {
            producer.upload_bytes(store.clone())
        } else {
            producer
        })
    }
}

struct Retry {
    backoff: Backoff,
    failure: Option<&'static str>,
    delay: Duration,
    after: Option<Instant>,
}

impl Retry {
    fn new(backoff: Backoff) -> Self {
        Self {
            backoff,
            failure: None,
            delay: Duration::ZERO,
            after: None,
        }
    }

    fn failed(&mut self, name: &str, state: &'static str, error: &dyn std::fmt::Display) {
        if self.failure != Some(state) {
            eprintln!("{name}: publishing {state}: {error}; capture continues");
        }
        self.failure = Some(state);
        self.delay = (self.delay * 2)
            .max(self.backoff.first)
            .min(self.backoff.ceiling);
        self.after = Some(Instant::now() + self.delay);
    }

    fn ready(&self) -> bool {
        self.after.is_none_or(|after| Instant::now() >= after)
    }

    fn recovered(&mut self, name: &str) {
        if self.failure.take().is_some() {
            eprintln!("{name}: publishing recovered");
        }
        self.delay = Duration::ZERO;
        self.after = None;
    }
}

/// One live source being captured and produced.
struct Live {
    source: Box<dyn Source>,
    binding: Binding,
    reader: Box<dyn Reader>,
    capture: CaptureTask,
    retry: Retry,
    health: Counter,
}

type WriterFailures = tokio::sync::mpsc::UnboundedSender<(Counter, String)>;

struct CaptureTask {
    stop: Arc<CaptureStop>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl CaptureTask {
    fn stop(&mut self) {
        self.stop.stop();
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            eprintln!("live capture thread panicked during shutdown");
        }
    }
}

impl Drop for CaptureTask {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The binding of the live format `format` on `spool`.
pub fn binding(
    format: &str,
    spool: &Path,
    host: &str,
    options: Value,
) -> Result<(&'static InputFormat, Binding), String> {
    let k = sources::format(format)
        .filter(|k| k.capture.is_some())
        .ok_or_else(|| format!("{format}: not a live source"))?;
    let settings = Settings {
        options,
        ..Settings::new(host)
    };
    let plan = k
        .plan
        .ok_or_else(|| format!("{format}: no spool binding"))?;
    let binding = plan(spool, &settings)?
        .into_iter()
        .next()
        .ok_or_else(|| format!("{format}: no binding"))?;
    Ok((k, binding))
}

fn check_spool(path: &Path) -> std::io::Result<()> {
    use std::io::Write;
    let mut probe = tempfile::tempfile_in(path)?;
    probe.write_all(b"spool write check")?;
    probe.sync_data()
}

pub enum CaptureMode {
    Standalone,
    Supervised,
}

/// Both standalone capture and supervised producers must leave an interruption
/// in the spool. The next capture closes its gap. A stop is an interruption
/// too, unless the format `catches_up` on it.
pub fn capture_once(
    mode: CaptureMode,
    catches_up: bool,
    capture: sinex_source_core::discovery::Capture,
    binding: &Binding,
    context: &DiscoveryContext,
    stop: &CaptureStop,
) -> Result<u64, String> {
    use sinex_source_core::drivers::live_stream;
    let result = capture(binding, context, stop);
    let stopped = stop.stopped_at();
    if stopped.is_some() && catches_up
        || stopped.is_none() && result.is_ok() && matches!(mode, CaptureMode::Standalone)
    {
        return result;
    }
    // A competing writer or a drain owns the mark now if it still holds
    // the directory, even when our capture returned an error.
    let _owner = match std::fs::create_dir_all(&binding.input)
        .and_then(|()| live_stream::lock_spool(&binding.input))
    {
        Ok(lock) => lock,
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return result,
        Err(error) => {
            return Err(format!(
                "{}: cannot lock the watch mark: {error}",
                binding.name
            ));
        }
    };
    if let Some(at) = stopped {
        live_stream::mark_stopped(&binding.input, at)
            .map_err(|error| format!("{}: cannot record its stop: {error}", binding.name))?;
        return result;
    }
    let (outage, reason) = match &result {
        Ok(_) => (live_stream::Outage::Disconnected, "source ended"),
        Err(reason) => (live_stream::Outage::CaptureFailed, reason.as_str()),
    };
    live_stream::mark_unable(
        &binding.input,
        sinex_model::Timestamp::now(),
        outage,
        reason,
    )
    .map_err(|error| {
        format!(
            "{}: {reason}; cannot record capture interruption: {error}",
            binding.name
        )
    })?;
    result
}

/// Start capture independently of publishing, retrying source failures.
fn start(
    k: &'static InputFormat,
    binding: Binding,
    positions: &Path,
    failed: WriterFailures,
    context: &DiscoveryContext,
    backoff: Backoff,
) -> Result<Live, String> {
    let capture = k.capture.expect("live formats capture");
    // An unwritable spool is a local fault; reconnecting cannot repair it.
    std::fs::create_dir_all(&binding.input).map_err(|error| {
        format!(
            "{} spool directory {}: {error}",
            binding.name,
            binding.input.display()
        )
    })?;
    check_spool(&binding.input).map_err(|e| format!("{} spool: {e}", binding.name))?;
    // Construct fallible readers before starting a capture that must be joined.
    let reader = (k
        .reader
        .ok_or_else(|| format!("{}: no spool reader", k.name))?)(&binding)?
    .into_polled()?;
    let source = sources::source_in_format(k, &binding)?;
    let spool = reader
        .spool()
        .ok_or_else(|| format!("{}: no spool reader", binding.name))?;
    let health = health::initialize(positions, &binding, spool)?;
    let stop = Arc::new(CaptureStop::new(None));
    let b = binding.clone();
    let thread_stop = stop.clone();
    let thread_health = health.clone();
    let context = context.clone();
    let thread = std::thread::Builder::new()
        .spawn(move || {
            let mut last_failure = None;
            let mut delay = Duration::from_secs(1);
            while !thread_stop.stopped() {
                let started = Instant::now();
                let error = match capture_once(
                    CaptureMode::Supervised,
                    k.catches_up,
                    capture,
                    &b,
                    &context,
                    &thread_stop,
                ) {
                    result if thread_stop.stopped() => {
                        if let Err(error) = result {
                            eprintln!("{} capture while stopping: {error}", b.name);
                        }
                        return;
                    }
                    Ok(_) => "source ended".to_owned(),
                    Err(error) => error,
                };
                // An unwritable spool is unrecoverable here. Source socket
                // and child failures can instead be retried within capture.
                if let Err(error) = check_spool(&b.input) {
                    let reason = format!("{} spool {}: {error}", b.name, b.input.display());
                    thread_health.lock().unwrap().error = Some(reason.clone());
                    if let Err(tokio::sync::mpsc::error::SendError((_, reason))) =
                        failed.send((thread_health, reason))
                    {
                        eprintln!("{reason}");
                    }
                    return;
                }
                if last_failure.as_ref() != Some(&error) {
                    eprintln!("{} capture: {error}; retrying", b.name);
                }
                last_failure = Some(error);
                if started.elapsed() >= Duration::from_secs(30) {
                    delay = Duration::from_secs(1);
                }
                if thread_stop.wait(delay) {
                    return;
                }
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        })
        .map_err(|e| e.to_string())?;
    Ok(Live {
        source,
        health,
        binding,
        reader,
        retry: Retry::new(backoff),
        capture: CaptureTask {
            stop,
            thread: Some(thread),
        },
    })
}

/// Produce captured spools while rechecking discovery without restarting unchanged captures.
#[expect(
    clippy::too_many_arguments,
    reason = "The caller chooses discovery and its cadence separately from the connection and the lifetime of capture"
)]
pub async fn run<F>(
    connection: Connection,
    store: &Store,
    positions: &Path,
    context: &DiscoveryContext,
    desktop_notifications: bool,
    mut select: F,
    every: Duration,
    until: Option<Instant>,
) -> Result<(), String>
where
    F: FnMut() -> Result<CapturePlan, String>,
{
    // Register before any capture thread or child can start.
    let shutdown = sinex_source_core::capture::shutdown_signal().map_err(|e| e.to_string())?;
    let (failed, mut failures) = tokio::sync::mpsc::unbounded_channel();
    let state_positions = positions.to_owned();
    let plan = select()?;
    // A stream this producer owns and cannot run is said so here: the
    // daemon learns of it only from the stream's silence.
    let mut unavailable = Default::default();
    note_unavailable(&plan, &mut unavailable);
    let mut select = move || {
        let plan = select()?;
        note_unavailable(&plan, &mut unavailable);
        Ok(plan)
    };
    let first_failed = failed.clone();
    let first_context = context.clone();
    let backoff = connection.retry;
    let mut captures = tokio::task::spawn_blocking(move || {
        let mut captures = Captures::default();
        extend(
            &mut captures,
            plan,
            &state_positions,
            &first_failed,
            &first_context,
            backoff,
        )?;
        Ok::<_, String>(captures)
    })
    .await
    .map_err(|e| e.to_string())??;
    let (health_bindings, health_changes) = tokio::sync::watch::channel(captures.monitored());
    let current = health_changes.clone();
    let writer_failures = async {
        while let Some((writer, error)) = failures.recv().await {
            // Preserve a dedicated producer's failure. In a shared session
            // another publisher can be paused while its writer is still live.
            if let [(_, health)] = current.borrow().as_slice()
                && Arc::ptr_eq(health, &writer)
            {
                return Err(error);
            }
            eprintln!("{error}");
        }
        Ok(())
    };
    let deadline = async {
        match until {
            Some(until) => {
                tokio::time::sleep(until.saturating_duration_since(Instant::now())).await
            }
            None => std::future::pending::<()>().await,
        }
    };
    let result = tokio::select! {
        result = produce_spools(connection, store, positions, &mut captures, every, &mut select, failed, health_bindings, context, desktop_notifications) => result,
        result = health::report(positions, health_changes) => result,
        result = writer_failures => result,
        _ = shutdown => Ok(()),
        _ = deadline => Ok(()),
    };
    for live in &captures.lives {
        live.capture.stop.stop();
    }
    for live in &mut captures.lives {
        live.capture.stop();
    }
    result
}

/// Log what changed in the streams this producer cannot run since the plan
/// that left `previous`, and keep the health report's list of them: a
/// stream the plan leaves out is marked unable to run from the first plan
/// that found it so. Its mark is taken when its capture delivers a record
/// (as a gap, for a capture that records one), or here when the stream is
/// no longer planned at all.
fn note_unavailable(
    plan: &CapturePlan,
    previous: &mut std::collections::BTreeMap<String, crate::discovery::UnavailableStream>,
) {
    use sinex_source_core::drivers::live_stream;
    for line in plan.changes(previous) {
        eprintln!("{line}");
    }
    let now = sinex_model::Timestamp::now();
    for stream in plan.unavailable.values() {
        if let Err(e) = live_stream::mark_unable(
            &stream.spool,
            now,
            live_stream::Outage::CaptureFailed,
            &stream.reason,
        ) {
            eprintln!(
                "{}: cannot record that it is unable to run: {e}",
                stream.spool.display()
            );
        }
    }
    for (name, before) in previous.iter() {
        if plan.unavailable.contains_key(name) {
            continue;
        }
        if plan
            .bindings
            .iter()
            .any(|(_, binding)| binding.input == before.spool)
        {
            let reason = format!(
                "{}; its capture has started and delivered no record yet",
                before.reason
            );
            if let Err(e) = live_stream::mark_unable(
                &before.spool,
                now,
                live_stream::Outage::CaptureFailed,
                &reason,
            ) {
                eprintln!(
                    "{}: cannot record that it is unable to run: {e}",
                    before.spool.display()
                );
            }
        } else if let Err(e) = live_stream::clear_unable(&before.spool) {
            eprintln!(
                "{}: cannot clear its unable-to-run mark: {e}",
                before.spool.display()
            );
        }
    }
    previous.clone_from(&plan.unavailable);
}

// A binding that failed to start still belongs in health reports and backups.
// Discovery retries it without reopening any of its healthy peers.
#[derive(Default)]
struct Captures {
    lives: Vec<Live>,
    inactive: Vec<(Binding, Counter)>,
}

impl Captures {
    fn monitored(&self) -> Vec<(Binding, Counter)> {
        self.lives
            .iter()
            .map(|live| (live.binding.clone(), live.health.clone()))
            .chain(self.inactive.iter().cloned())
            .collect()
    }
}

fn extend(
    captures: &mut Captures,
    plan: CapturePlan,
    positions: &Path,
    failed: &WriterFailures,
    context: &DiscoveryContext,
    backoff: Backoff,
) -> Result<bool, String> {
    let Captures { lives, inactive } = captures;
    let before = lives.len() + inactive.len();
    lives.retain(|live| !plan.exclude.contains(&live.binding.source));
    inactive.retain(|(binding, _)| !plan.exclude.contains(&binding.source));
    let mut changed = before != lives.len() + inactive.len();
    for (format, binding) in plan.bindings {
        if let Some(index) = lives
            .iter()
            .position(|live| live.binding.name == binding.name)
        {
            let existing = &lives[index];
            if existing
                .capture
                .thread
                .as_ref()
                .is_some_and(|thread| !thread.is_finished())
                && existing.binding == binding
            {
                continue;
            }
            lives.remove(index);
            changed = true;
        }
        let previous = inactive.iter().position(|(b, _)| b.name == binding.name);
        match start(
            format,
            binding.clone(),
            positions,
            failed.clone(),
            context,
            backoff,
        ) {
            Ok(live) => {
                if let Some(index) = previous {
                    inactive.remove(index);
                }
                lives.push(live);
            }
            Err(error) => {
                let reason = format!(
                    "{} spool {}: {error}",
                    binding.name,
                    binding.input.display()
                );
                if let Some(index) = previous {
                    let (old, health) = &inactive[index];
                    if *old == binding {
                        let mut health = health.lock().unwrap();
                        if health.error.as_ref() != Some(&reason) {
                            eprintln!("{reason}");
                            health.error = Some(reason);
                        }
                        continue;
                    }
                    inactive.remove(index);
                }
                eprintln!("{reason}");
                let counter = Counter::default();
                counter.lock().unwrap().error = Some(reason);
                inactive.push((binding, counter));
            }
        }
        changed = true;
    }
    if lives.is_empty()
        && let Some((_, health)) = inactive.first()
    {
        return Err(health
            .lock()
            .unwrap()
            .error
            .clone()
            .expect("failed startup"));
    }
    Ok(changed)
}

fn declaration<'a>(
    sources: impl IntoIterator<Item = &'a dyn Source>,
    context: &DiscoveryContext,
) -> Result<ProducerHello, String> {
    let mut declaration = ProducerHello::default();
    let mut kinds = std::collections::BTreeMap::new();
    for source in sources {
        declaration.class = declaration.class.max(source.spec().class);
        for name in source.publication_kinds(context).iter() {
            let entry = sinex_model::event_types::find(name)
                .ok_or_else(|| format!("no bundled declaration for {name}"))?;
            kinds.insert((entry.declaration)().kind.clone(), entry.recall_class);
        }
    }
    declaration.event_types = kinds
        .into_iter()
        .map(|(kind, recall_class)| sinex_protocol::HelloKind { kind, recall_class })
        .collect();
    Ok(declaration)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The spool loop borrows the capture set and selector while the shutdown owner retains the failure and health receivers"
)]
async fn produce_spools<F>(
    connection: Connection,
    store: &Store,
    positions: &Path,
    captures: &mut Captures,
    every: Duration,
    select: &mut F,
    failed: WriterFailures,
    health_bindings: tokio::sync::watch::Sender<Vec<(Binding, Counter)>>,
    context: &DiscoveryContext,
    desktop_notifications: bool,
) -> Result<(), String>
where
    F: FnMut() -> Result<CapturePlan, String>,
{
    let mut selected_at = Instant::now();
    let mut producer: Option<Producer> = None;
    let mut _backup_responder = None;
    let mut retry = Retry::new(connection.retry);
    let mut configuration_error = None;
    loop {
        if selected_at.elapsed() >= Duration::from_secs(60) {
            let _publication: Option<tokio::sync::OwnedRwLockReadGuard<()>> =
                match producer.as_ref() {
                    Some(producer) => Some(producer.publication().enter().await),
                    None => None,
                };
            match select() {
                Ok(plan) => {
                    if extend(
                        captures,
                        plan,
                        positions,
                        &failed,
                        context,
                        connection.retry,
                    )? {
                        health_bindings.send_replace(captures.monitored());
                        _backup_responder = None;
                        producer = None;
                        if let Some(reason) = configuration_error.take() {
                            for live in &captures.lives {
                                let mut health = live.health.lock().unwrap();
                                if health.error.as_ref() == Some(&reason) {
                                    health.error = None;
                                }
                            }
                        }
                    }
                }
                Err(error) => eprintln!("source discovery: {error}"),
            }
            selected_at = Instant::now();
        }
        let lives = &mut captures.lives;
        if configuration_error.is_some() || !retry.ready() {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        if producer.is_none() {
            let hello = declaration(lives.iter().map(|live| live.source.as_ref()), context)?;
            match connection.connect(&hello, store).await {
                Ok(connected) => {
                    let state = positions.to_owned();
                    let bindings = health_bindings.subscribe();
                    _backup_responder = Some(
                        connected
                            .backup_responder(Arc::new(move |cancel| {
                                let planned = bindings
                                    .borrow()
                                    .iter()
                                    .map(|(binding, _)| binding.clone())
                                    .collect::<Vec<_>>();
                                backup::capture(Some(&state), &planned, &cancel)
                            }))
                            .await?,
                    );
                    producer = Some(connected);
                    retry.recovered(&connection.producer);
                }
                Err(Error::Configuration(reason)) => {
                    for live in lives.iter() {
                        live.health
                            .lock()
                            .unwrap()
                            .error
                            .get_or_insert_with(|| reason.clone());
                    }
                    notifier::raise(&connection.producer, &reason, desktop_notifications).await;
                    configuration_error = Some(reason);
                    continue;
                }
                Err(error) => {
                    retry.failed(&connection.producer, "connecting", &error);
                    continue;
                }
            }
        }
        let connected = producer.as_mut().expect("connected above");
        for live in lives.iter() {
            connected.monitor(&live.binding.name, live.health.clone());
        }
        let mut next_offer = None;
        let mut reconnect = false;
        for live in lives
            .iter_mut()
            .filter(|live| live.retry.ready() && live.health.lock().unwrap().error.is_none())
        {
            // A saved batch must finish before its reader advances.
            // Restarted attempts keep their material and record identities.
            match produce_spool(connected, store, positions, live).await {
                Ok(next) => {
                    next_offer = next_offer.into_iter().chain(next).min();
                    live.health.lock().unwrap().publisher_error = None;
                    live.retry.recovered(&live.binding.name);
                }
                Err(
                    error @ Error::Refused {
                        kind: sinex_model::FrameRefusal::Configuration,
                        ..
                    },
                ) => {
                    retry.failed(&connection.producer, "checking configuration", &error);
                    reconnect = true;
                    break;
                }
                Err(
                    Error::Refused {
                        reason,
                        kind: sinex_model::FrameRefusal::Malformed,
                        ..
                    }
                    | Error::Refused {
                        reason,
                        kind: sinex_model::FrameRefusal::Content,
                        recorded: true,
                        ..
                    }
                    | Error::Configuration(reason),
                ) => {
                    live.health.lock().unwrap().error = Some(reason.clone());
                    notifier::raise(&live.binding.name, &reason, desktop_notifications).await;
                }
                Err(error @ (Error::Nats(_) | Error::NoAck(_) | Error::Refused { .. })) => {
                    let state = match error {
                        Error::NoAck(_) => "awaiting acknowledgment",
                        Error::Refused { .. } => "retrying bytes",
                        _ => "unavailable",
                    };
                    live.retry.failed(&live.binding.name, state, &error);
                }
                // Retry from the saved position. Keep the notice visible
                // until publication succeeds, without repeating it on every attempt.
                Err(error @ (Error::Driver(_) | Error::State(..) | Error::Local(_))) => {
                    let reason = format!("spool {}: {error}", live.binding.input.display());
                    live.retry
                        .failed(&live.binding.name, "retrying spool", &reason);
                    let first = live
                        .health
                        .lock()
                        .unwrap()
                        .publisher_error
                        .replace(reason.clone())
                        .is_none();
                    if first {
                        notifier::raise(&live.binding.name, &reason, desktop_notifications).await;
                    }
                }
            }
        }
        if reconnect {
            _backup_responder = None;
            producer = None;
            continue;
        }
        let now = Instant::now();
        if next_offer.is_some_and(|at| at <= now) {
            // A backlog gets another turn without waiting for the next poll.
            tokio::task::yield_now().await;
        } else {
            let next_retry = lives
                .iter()
                .filter(|live| live.health.lock().unwrap().error.is_none())
                .filter_map(|live| live.retry.after)
                .chain(next_offer)
                .min();
            let wait = next_retry.map_or(every, |after| {
                every.min(after.saturating_duration_since(now))
            });
            tokio::time::sleep(wait.max(Duration::from_millis(100))).await;
        }
    }
}

async fn produce_spool(
    producer: &mut Producer,
    store: &Store,
    positions: &Path,
    live: &mut Live,
) -> Result<Option<Instant>, Error> {
    let publication = producer.publication();
    let _publication: tokio::sync::OwnedRwLockReadGuard<()> = publication.enter().await;
    let (position, recovering) = producer
        .position(&live.binding.name, positions, store)
        .await?;
    if recovering {
        remove_passed(live.reader.as_mut(), &live.health, &position)?;
        return Ok(Some(Instant::now()));
    }
    let acquired = match live.reader.poll_live(&position.cursor, Instant::now())? {
        std::ops::ControlFlow::Break(until) => return Ok(Some(until)),
        std::ops::ControlFlow::Continue(acquired) => acquired,
    };
    let had_material = acquired.material.is_some();
    let committed = producer
        .produce(
            live.source.as_ref(),
            &live.binding,
            position,
            acquired,
            store,
            positions,
        )
        .await?;
    remove_passed(live.reader.as_mut(), &live.health, &committed)?;
    Ok(had_material.then(Instant::now))
}

fn remove_passed(
    reader: &mut dyn Reader,
    counter: &Counter,
    position: &Position,
) -> Result<(), Error> {
    {
        let mut health = counter.lock().unwrap();
        health.capture_failures = position.capture_failures.len();
        health.last_capture_failure = position
            .capture_failures
            .last()
            .map(|failure| failure.reason.clone());
    }
    let mut cursor = position.cursor.clone();
    if !position.capture_failures.is_empty() {
        cursor["keep_files"] = serde_json::to_value(
            position
                .capture_failures
                .iter()
                .flat_map(|failure| {
                    failure
                        .ranges
                        .iter()
                        .map(|range| range.path.as_os_str().as_bytes().to_vec())
                })
                .collect::<Vec<_>>(),
        )
        .expect("paths serialize");
    }
    reader.committed(&cursor)?;
    Ok(())
}

/// Drain finished spools without starting capture. The caller stops the producer first.
pub async fn drain(
    connection: &Connection,
    store: &Store,
    positions: &Path,
    context: &DiscoveryContext,
    bindings: Vec<(&'static InputFormat, Binding)>,
) -> Result<(), String> {
    use sinex_source_core::drivers::{live_stream, media, spool_health::Spool};
    let sources = bindings
        .iter()
        .map(|(format, binding)| sources::source_in_format(format, binding))
        .collect::<Result<Vec<_>, _>>()?;
    let hello = declaration(sources.iter().map(Box::as_ref), context)?;
    let mut producer = connection
        .connect(&hello, store)
        .await
        .map_err(|e| e.to_string())?;
    let publication = producer.publication();
    let _publication: tokio::sync::OwnedRwLockReadGuard<()> = publication.enter().await;
    for ((format, binding), source) in bindings.into_iter().zip(sources) {
        let (mut position, _) = producer
            .position(&binding.name, positions, store)
            .await
            .map_err(|e| e.to_string())?;
        match std::fs::metadata(&binding.input) {
            Ok(_) => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && position.cursor.is_null()
                    && position.carry.is_null()
                    && position.capture_failures.is_empty() =>
            {
                continue;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(format!(
                    "spool {} is absent after saved progress; restore it before draining",
                    binding.input.display()
                ));
            }
            Err(error) => return Err(format!("{}: {error}", binding.input.display())),
        }
        let mut reader =
            (format
                .reader
                .ok_or_else(|| format!("{}: no spool reader", format.name))?)(&binding)?
            .into_polled()?;
        let spool = reader
            .spool()
            .ok_or_else(|| format!("{}: no spool reader", binding.name))?;
        let fault = |e: std::io::Error| format!("{}: {e}", binding.input.display());
        let _drain = if spool == Spool::Lines {
            // Close even an interrupted final frame. The empty successor
            // also gives an old writer a number beyond the committed cursor.
            Some(live_stream::close_for_drain(&binding.input).map_err(fault)?)
        } else {
            None
        };
        let counter = health::initialize(positions, &binding, spool)?;
        producer.monitor(&binding.name, counter.clone());
        loop {
            let acquired = reader.poll(&position.cursor).map_err(|e| e.to_string())?;
            if let Some(reason) = &acquired.observation.unavailable {
                return Err(format!("{}: {reason}", binding.name));
            }
            let had_material = acquired.material.is_some();
            let previous = position.cursor.clone();
            let mut committed = producer
                .produce(
                    source.as_ref(),
                    &binding,
                    position,
                    acquired,
                    store,
                    positions,
                )
                .await
                .map_err(|e| e.to_string())?;
            remove_passed(reader.as_mut(), &counter, &committed).map_err(|e| e.to_string())?;
            if had_material || committed.cursor != previous {
                position = committed;
                continue;
            }
            if !committed.capture_failures.is_empty() {
                return Err(format!(
                    "{}: unresolved capture failures prevent rollback",
                    binding.name
                ));
            }
            match spool {
                Spool::Lines => live_stream::prepare_rollback(&binding.input, &committed.cursor)
                    .map_err(fault)?,
                Spool::Segments => {
                    media::prepare_rollback(&binding.input, &mut committed.cursor)
                        .map_err(fault)?;
                    if committed.cursor != previous {
                        committed
                            .save(positions, &binding.name)
                            .map_err(|e| e.to_string())?;
                    }
                }
                Spool::Pcapng => {}
            }
            break;
        }
    }
    Ok(())
}

mod backup;
mod health;
mod notifier;

/// `key=value` pairs as source options: numbers and booleans keep their types, a repeated key
/// collects a list, and directory lists (`roots`, `skip`, `excluded_roots`) are lists even with
/// one entry.
pub fn options(pairs: &[String]) -> Result<Value, String> {
    let mut map = serde_json::Map::new();
    for pair in pairs {
        let (k, v) = pair
            .split_once('=')
            .ok_or_else(|| format!("option {pair}: expected key=value"))?;
        let value = match v {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => v
                .parse::<u64>()
                .map(Value::from)
                .unwrap_or_else(|_| Value::from(v)),
        };
        match map.get_mut(k) {
            Some(Value::Array(list)) => list.push(value),
            Some(first) => *first = Value::Array(vec![first.take(), value]),
            None if matches!(k, "roots" | "skip" | "excluded_roots") => {
                map.insert(k.to_owned(), Value::Array(vec![value]));
            }
            None => {
                map.insert(k.to_owned(), value);
            }
        }
    }
    Ok(if map.is_empty() {
        Value::Null
    } else {
        Value::Object(map)
    })
}

#[cfg(test)]
mod tests;

/// Copy the source spools while the daemon's publication is paused.
/// Its checkpoint belongs to the exported core snapshot, rather than a producer file.
pub fn capture_backup(
    bindings: &[Binding],
    cancelled: &std::sync::atomic::AtomicBool,
) -> Result<sinex_transport::backup::Captured, String> {
    backup::capture(None, bindings, cancelled)
}
