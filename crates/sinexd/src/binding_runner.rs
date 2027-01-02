//! Discover source inputs every minute, reuse persisted bindings and read them
//! continuously through the writer. An unavailable input is retried independently;
//! each input is read independently.
//!
//! Inputs whose reads wait for a service on the network are read in rounds of
//! their own ([`remote`]), so local capture never waits for a provider.
//!
//! The local round starts with continuous inputs and returns to them between
//! file polls when their interval elapses. Each driver poll completes,
//! every admission reply and the driver acknowledgment included, before the next
//! binding. Live-stream inputs submit on the live lane, other polls and all
//! staging and replay on the bulk lane. Startup copies configured exclusions
//! to `registry.sources.exclusion` and clears those no longer excluded.
use crate::binding_reader::{self, BindingReader, Rounds, coverage::Coverage};
use crate::material_access::Sink;
use crate::writer::WriterHandle;
use crate::{Error, Result};
use sinex_source_core::discovery::DiscoveredInput;
use sinex_source_core::{Binding, InputFormat, Settings};
use sinex_sources::sources;
use sinex_store::Blobs;
use sinex_store::waiting_histories::FirstSight;
use sqlx::{Connection, PgConnection};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

pub(crate) use sinex_sources::discovery::SourceConfig;

/// A binding's current read failure: the error of its latest attempt and when
/// its failing run of attempts began.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ReadFailure {
    pub error: String,
    pub since: String,
}

/// A short-lived producer observation; never a persisted source run.
#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct CaptureFailure {
    #[serde(skip)]
    pub host: Option<String>,
    pub producer: String,
    pub source: &'static str,
    pub stream: &'static str,
    pub reason: String,
}

#[derive(Clone)]
pub(crate) struct CaptureReport {
    pub received: std::time::Instant,
    pub failures: Vec<CaptureFailure>,
    pub unpublished: Vec<(
        &'static str,
        sinex_model::Class,
        sinex_protocol::nats::Unpublished,
    )>,
}

impl CaptureReport {
    pub(crate) fn fresh(&self) -> bool {
        // Discovery runs every minute. Allow a missed refresh and some jitter.
        self.received.elapsed() < std::time::Duration::from_secs(150)
    }
}

/// The plan actually used by the binding runner and the failures that cannot
/// appear in admitted records because the binding could not read them.
#[derive(Clone, Default)]
pub(crate) struct SourceObservation {
    pub capture: BTreeMap<String, CaptureReport>,
    pub discovery: Option<Arc<[DiscoveredInput]>>,
    pub failures: BTreeMap<String, ReadFailure>,
}

pub(crate) type SourceStatus = Arc<Mutex<SourceObservation>>;

/// Remember the first failure time, and report a changed cause only once.
/// The live status entry is also the log suppression key for both rounds.
fn note(status: &SourceStatus, binding: &str, error: Option<&str>) -> bool {
    let mut status = status.lock().unwrap();
    let Some(error) = error else {
        return status.failures.remove(binding).is_some();
    };
    if let Some(failure) = status.failures.get_mut(binding) {
        if failure.error == error {
            return false;
        }
        error.clone_into(&mut failure.error);
    } else {
        status.failures.insert(
            binding.to_owned(),
            ReadFailure {
                error: error.to_owned(),
                since: jiff::Timestamp::now().to_string(),
            },
        );
    }
    true
}

fn outcome(status: &SourceStatus, binding: &str, error: Option<&Error>) {
    let category = error.map(Error::category);
    if note(status, binding, category.as_deref())
        && let Some(error) = category
    {
        eprintln!("sinexd: binding {binding}: {error}");
    }
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub sources: BTreeMap<String, SourceConfig>,
    pub exclude: BTreeMap<String, Option<sinex_sources::discovery::Exclusion>>,
    pub discovery: sinex_sources::discovery::DiscoveryContext,
    pub derivations: BTreeMap<String, bool>,
    pub tags: Vec<sinex_derivations::tags::TagRule>,
    pub activity: sinex_derivations::activity::ActivityProfile,
    #[serde(default)]
    pub project_attribution: sinex_derivations::attribution::AttributionProfile,
    pub rhythm: sinex_derivations::portfolio::rhythm::RhythmProfile,
    pub screen_text: sinex_derivations::ScreenTextProfile,
    pub signals: Option<crate::signals::Config>,
    /// Local service directories sharing capacity with the content store.
    pub storage_paths: BTreeMap<String, std::path::PathBuf>,
    /// Directories the operator lets agents stage from, besides the declared
    /// source locations.
    pub staging_roots: Vec<std::path::PathBuf>,
}
impl Config {
    pub(crate) fn load(path: &std::path::Path) -> Result<Self> {
        let bytes = std::fs::read(path).map_err(|error| Error::file(path, error))?;
        let config: Self = serde_json::from_slice(&bytes)
            .map_err(|error| Error::from(error).within(path.display()))?;
        if let Some(signals) = &config.signals {
            signals.validate()?;
        }
        Ok(config)
    }
    pub(crate) fn validate_derivations(&self, built_names: &[String]) -> Result<()> {
        let missing: Vec<_> = built_names
            .iter()
            .map(String::as_str)
            .filter(|name| !self.derivations.contains_key(*name))
            .collect();
        if !missing.is_empty() {
            return Err(Error::bad_value(format!(
                "derivations must name every built derivation; missing: {}",
                missing.join(", ")
            )));
        }
        if let Some(name) = self
            .derivations
            .keys()
            .find(|name| !built_names.contains(name))
        {
            return Err(Error::not_found(format!(
                "derivation {name}: no such derivation"
            )));
        }
        Ok(())
    }
    pub(crate) fn runs(&self, name: &str) -> Option<bool> {
        self.derivations.get(name).copied()
    }
    pub(crate) fn context(&self, host: &str) -> sinex_sources::discovery::DiscoveryContext {
        let mut context = self.discovery.clone();
        context
            .local_zone
            .get_or_insert_with(jiff::tz::TimeZone::system);
        context.host = host.into();
        context.sources.clone_from(&self.sources);
        context.exclude.clone_from(&self.exclude);
        context
    }
    /// Where an agent may stage from on `host`: the declared source
    /// locations and the operator's staging roots.
    pub(crate) fn agent_stage_roots(&self, host: &str) -> Result<Vec<std::path::PathBuf>> {
        let mut roots =
            discovery::declared_locations(&self.context(host)).map_err(Error::bad_value)?;
        roots.extend(self.staging_roots.iter().cloned());
        Ok(roots)
    }

    pub(crate) fn derivation_configuration(&self) -> sinex_derivations::Configuration {
        sinex_derivations::Configuration {
            tags: if self.runs(sinex_derivations::tags::TagApplier::NAME) == Some(true) {
                self.tags.clone()
            } else {
                vec![]
            },
            activity: self.activity.clone(),
            project_attribution: self.project_attribution.clone(),
            rhythm: self.rhythm.clone(),
            screen_text: self.screen_text.clone(),
        }
    }
}
use sinex_sources::discovery::{self, Availability, Cause, SavedBinding};

/// One discovery pass for the daemon and a stopped spool. Keep the typed
/// observations for coverage and the conflicts for the requested binding.
pub(crate) fn plan_with_saved(
    config: &Config,
    host: &str,
    saved: &[SavedBinding],
) -> Result<(Arc<[DiscoveredInput]>, discovery::BindingPlan)> {
    let inputs: Arc<[DiscoveredInput]> = discovery::status(&config.context(host))
        .map_err(Error::bad_value)?
        .into();
    let proposed = inputs
        .iter()
        .filter(|input| input.capture.is_none())
        .flat_map(|input| {
            let format = sources::format(&input.format).expect("discovered format");
            input
                .bindings
                .iter()
                .cloned()
                .map(move |binding| (format, binding))
        });
    let planned = discovery::reconcile(proposed, saved);
    Ok((inputs, planned))
}

/// Configured inputs for callers without a database checkpoint.
pub(crate) fn plan(config: &Config, host: &str) -> Result<Vec<(&'static InputFormat, Binding)>> {
    let (_, planned) = plan_with_saved(config, host, &[])?;
    Ok(planned.bindings)
}

/// The bindings whose spools a backup must copy: spools still pending at the
/// exported snapshot position, plus configured spools whose acquired bytes
/// have not yet produced a database checkpoint.
///
/// A saved binding that is no longer configured still has a spool to copy only when
/// its input lies under the daemon's spool root (`spool`): the daemon's own
/// capture writes and removes spool files only there. Any other saved binding
/// of a spool-writing source was staged, and staging stored its bytes whole as materials, so
/// nothing in that input is pending.
pub(crate) async fn backup_bindings(
    conn: &mut PgConnection,
    mut bindings: Vec<Binding>,
    grants: &crate::ingress::fetch::ProducerGrants,
    host: &str,
    spool: &std::path::Path,
) -> Result<Vec<Binding>> {
    use sinex_source_core::drivers::spool_health::Spool;

    fn spool_reader(binding: &Binding) -> Result<Option<(Spool, Option<sinex_model::InputRef>)>> {
        let format =
            sources::format_of_source(&binding.source, &binding.parser).ok_or_else(|| {
                Error::internal(format!(
                    "saved binding {} has unknown parser {}",
                    binding.name, binding.parser
                ))
            })?;
        // Spool discovery includes daemon-owned capture without a launcher
        // callback, such as telemetry. The bound reader owns the layout.
        if format.discovery.streams.is_empty() {
            return Ok(None);
        }
        let (reader, layout) = format
            .spool_reader(sinex_model::Timestamp::now, binding)
            .map_err(Error::internal)?;
        Ok(Some((layout, reader.line_input())))
    }

    let mut configured_spools = BTreeMap::new();
    for binding in &bindings {
        if let Some(layout) = spool_reader(binding)? {
            configured_spools.insert(binding.name.clone(), layout);
        }
    }
    bindings.retain(|binding| configured_spools.contains_key(&binding.name));
    for row in sinex_store::bindings::all(conn).await? {
        let settings: Settings = serde_json::from_value(row.settings.clone())
            .map_err(|e| Error::internal(format!("saved binding {}: {e}", row.binding)))?;
        if settings.host != host {
            continue;
        }
        let configured = bindings.iter().find(|binding| binding.name == row.binding);
        if configured.is_none() && !std::path::Path::new(&row.input).starts_with(spool) {
            continue;
        }
        let formats = sources::formats();
        if !formats.iter().any(|format| format.reads(&row.source)) {
            return Err(Error::internal(format!(
                "saved binding {} has unknown source {}",
                row.binding, row.source
            )));
        }
        if !formats
            .iter()
            .any(|format| !format.discovery.streams.is_empty() && format.reads(&row.source))
        {
            continue;
        }
        let cursor = sinex_store::positions::load(conn, &row.binding)
            .await?
            .map(|(cursor, _)| cursor);
        let material = cursor.as_ref().and_then(|cursor| {
            sinex_source_core::drivers::cursor_material(cursor)
                .map(|(material, _)| material)
                .or_else(|| {
                    serde_json::from_value::<sinex_source_core::drivers::live_stream::Cursor>(
                        cursor.clone(),
                    )
                    .ok()
                    .and_then(|cursor| cursor.last_material)
                })
        });
        let parser = if let Some(material) = material {
            if let Some(parser) =
                sinex_store::bindings::material_parser(conn, &row.binding, material).await?
            {
                parser
            } else {
                let Some((binding, input)) = configured.and_then(|binding| {
                    Some((binding, configured_spools[&binding.name].1.as_ref()?))
                }) else {
                    return Err(Error::internal(format!(
                        "saved binding {} has no recorded parser at material {material}",
                        row.binding
                    )));
                };
                crate::ingress::recorded::verify_spool_head(
                    conn,
                    grants,
                    binding,
                    input,
                    cursor.as_ref().unwrap(),
                    material,
                    &row,
                )
                .await?;
                binding.parser.clone()
            }
        } else if let Some(configured) = configured {
            // An unchanged first poll still commits a position, even though
            // no material exists yet. Only the driver's empty forms qualify;
            // a malformed saved cursor cannot borrow the current parser.
            let layout = configured_spools[&configured.name].0;
            let empty = cursor
                .as_ref()
                .is_none_or(|cursor| layout.empty_cursor(cursor));
            if !empty {
                return Err(Error::internal(format!(
                    "saved binding {} has no material that identifies its input format",
                    row.binding
                )));
            }
            configured.parser.clone()
        } else {
            return Err(Error::internal(format!(
                "saved binding {} has no material that identifies its input format",
                row.binding
            )));
        };
        if configured.is_some_and(|binding| binding.parser != parser) {
            return Err(Error::internal(format!(
                "saved binding {} disagrees with its configured parser",
                row.binding
            )));
        }
        configured_spools.remove(&row.binding);
        let saved = Binding {
            name: row.binding,
            source: row.source,
            key_input: sinex_source_core::binding::stored_key_input(
                &row.input,
                row.key_input.as_deref(),
            ),
            part: row.part,
            input: row.input.into(),
            parser,
            settings,
        };
        if spool_reader(&saved)?.is_some() {
            bindings.push(saved);
        }
    }
    // A configured spool can be unrecorded before its first poll. A
    // transferred position without its corresponding binding is different.
    for (name, (layout, input)) in configured_spools {
        if input.is_some()
            && let Some((cursor, _)) = sinex_store::positions::load(conn, &name).await?
            && !layout.empty_cursor(&cursor)
        {
            return Err(Error::internal(format!(
                "{name}: missing saved line spool binding"
            )));
        }
    }
    bindings.sort_by(|a, b| a.name.cmp(&b.name));
    bindings.dedup_by(|a, b| a.name == b.name);
    Ok(bindings)
}

/// A saved name belongs to the source and input, independent of which current
/// parser discovers it. Reconciliation compares only the proposed parser.
pub(crate) async fn saved(
    conn: &mut PgConnection,
    database: &str,
    host: &str,
) -> Result<Vec<SavedBinding>> {
    let rows = match sinex_store::bindings::all(conn).await {
        Ok(rows) => rows,
        Err(_) => {
            *conn = PgConnection::connect(database).await?;
            sinex_store::bindings::all(conn).await?
        }
    };
    let mut out = Vec::new();
    for row in rows {
        let settings: Settings = match serde_json::from_value(row.settings) {
            Ok(settings) => settings,
            Err(error) => {
                eprintln!("sinexd: binding {}: unavailable: {error}", row.binding);
                continue;
            }
        };
        if settings.host != host {
            continue;
        }
        let key = sinex_source_core::BindingKey {
            source: row.source,
            host: settings.host,
            input: sinex_source_core::binding::stored_key_input(
                &row.input,
                row.key_input.as_deref(),
            ),
            part: row.part,
        };
        out.push(SavedBinding {
            name: row.binding,
            input: row.input.into(),
            key,
        });
    }
    Ok(out)
}

/// The coverage key of a discovered input's availability.
fn input_key(input: &DiscoveredInput) -> String {
    format!(
        "input {} {} {} {}",
        input.source,
        input.format,
        if input.capture.is_some() {
            "capture"
        } else {
            "read"
        },
        input
            .input
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_default()
    )
}

/// The bindings being read, and what was last said about each path and
/// binding, so a path that stays empty or a binding that cannot start is
/// reported once, not every round.
#[derive(Default)]
struct Bindings {
    /// The readers no remote round holds.
    readers: Vec<BindingReader>,
    /// The bindings a remote round is reading. It owns their readers, so a
    /// plan leaves them alone until they are back.
    away: Vec<Binding>,
    said: BTreeMap<String, String>,
    status: SourceStatus,
}

impl Bindings {
    /// Plan `config` again and start the bindings not read yet: files a source
    /// writes later (a new day's file, a new recording) are read without a
    /// restart. An input that cannot be read is observed as missing coverage;
    /// one that is not present yet (an export never staged) is waiting, not
    /// failing, and is observed only to replace a missing reading it had.
    ///
    /// A recorded binding resumes its accepted scope, and one whose history
    /// waits starts after that history or not at all. Returns the bindings
    /// seen for the first time, which [`Bindings::first_seen`] decides.
    fn extend(
        &mut self,
        config: &Config,
        host: &str,
        saved: &[SavedBinding],
        first: &FirstSight,
        coverage: &mut Coverage,
    ) -> Vec<(&'static InputFormat, Binding)> {
        let (inputs, planned) = match plan_with_saved(config, host, saved) {
            Ok(plan) => plan,
            Err(error) => {
                self.say("plan", format!("sinexd: sources: {error}"));
                return Vec::new();
            }
        };
        for input in inputs.iter() {
            let key = input_key(input);
            // An input that exists but cannot be read is missing coverage; one
            // that is absent or inapplicable on this host is not.
            let unavailable = matches!(
                input.availability,
                Availability::Unavailable(cause)
                    if !matches!(cause, Cause::NotPresent | Cause::UndeclaredRoot | Cause::NotApplicable)
            );
            if unavailable || coverage.has_reading(&key, host) {
                use sinex_model::event_types::coverage::{
                    CoverageCompleteness, CoverageState, SourceCoverage,
                };
                let at = sinex_model::Timestamp::now();
                coverage.observe(
                    SourceCoverage {
                        observed_run: None,
                        observed_class: input.settings.class,
                        observed_source: input.source.clone(),
                        binding: key.clone(),
                        host: host.into(),
                        started_at: at,
                        ended_at: at,
                        state: if unavailable {
                            CoverageState::Missing
                        } else {
                            CoverageState::RecordedUnknownCoverage
                        },
                        reason: Some(input.reason.clone().unwrap_or_else(|| {
                            if unavailable {
                                "no input"
                            } else {
                                "input is readable"
                            }
                            .into()
                        })),
                        completeness: CoverageCompleteness::Unknown,
                        bounded_by: sinex_model::event_types::coverage::DISCOVERY_ONLY.into(),
                        events: 0,
                        failures: 0,
                    },
                    None,
                );
            }
            if matches!(input.availability, Availability::Unavailable(_)) {
                self.say(
                    &key,
                    format!(
                        "sinexd: {}: {:?}: {}",
                        input.source,
                        input.availability,
                        input.reason.as_deref().unwrap_or("no input")
                    ),
                );
            } else {
                self.said.remove(&key);
            }
        }
        // A binding the plan no longer names (its input was moved or removed)
        // is not read again, and its missing coverage is no current failure.
        let keys: Vec<String> = inputs.iter().map(input_key).collect();
        let named: BTreeSet<&str> = keys
            .iter()
            .map(String::as_str)
            .chain(planned.bindings.iter().map(|(_, b)| b.name.as_str()))
            .chain(planned.unavailable.iter().map(|(b, _)| b.name.as_str()))
            .chain(self.away.iter().map(|b| b.name.as_str()))
            .collect();
        let sources: BTreeSet<&str> = inputs.iter().map(|input| input.source.as_str()).collect();
        coverage.retire_unplanned(host, &sources, &named);
        // Current failures belong only to this runner. Some, such as a saved
        // alias conflict, never got a reader or a stored coverage observation.
        // A remote round still owns its names until the plan on return.
        {
            let mut status = self.status.lock().unwrap();
            status
                .failures
                .retain(|name, _| named.contains(name.as_str()));
            status.discovery = Some(inputs);
        }
        self.install(planned, first, coverage)
    }

    fn install(
        &mut self,
        planned: discovery::BindingPlan,
        first: &FirstSight,
        coverage: &mut Coverage,
    ) -> Vec<(&'static InputFormat, Binding)> {
        let away: BTreeSet<&str> = self.away.iter().map(|b| b.name.as_str()).collect();
        for (binding, error) in planned.unavailable {
            if away.contains(binding.name.as_str()) {
                continue;
            }
            if note(&self.status, &binding.name, Some(&error)) {
                eprintln!("sinexd: {}: unavailable: {error}", binding.input.display());
            }
        }
        // Name and parser locate a running reader, but the path it opens
        // belongs to the whole binding. A saved alias may now point elsewhere.
        let mut remaining: BTreeMap<_, _> = planned
            .bindings
            .iter()
            .enumerate()
            .map(|(index, (_, b))| ((b.name.as_str(), b.parser.as_str()), index))
            .collect();
        let mut readers = std::mem::take(&mut self.readers);
        readers.retain_mut(|old| {
            let key = (old.binding.name.as_str(), old.binding.parser.as_str());
            let Some(&index) = remaining.get(&key) else {
                return false;
            };
            let (format, binding) = &planned.bindings[index];
            let unchanged = old.binding == *binding;
            if !unchanged && old.binding.key() != binding.key() {
                // A reader not yet recorded may have no saved name to protect
                // its start boundary. Decide the new input from first sight.
                return false;
            }
            remaining.remove(&(binding.name.as_str(), binding.parser.as_str()));
            if unchanged {
                return true;
            }
            // Never keep polling a superseded input if opening its replacement
            // fails. The next plan can retry from the persisted position.
            let Some(mut reader) = self.reader(format, binding, coverage) else {
                return false;
            };
            reader.pending_provider = old.pending_provider;
            reader.start_from(old.start().cloned());
            *old = reader;
            true
        });
        self.readers = readers;
        let mut unseen = Vec::new();
        // Preserve proposal order for inputs seen for the first time.
        for (format, binding) in &planned.bindings {
            if remaining.is_empty() {
                break;
            }
            if remaining
                .remove(&(binding.name.as_str(), binding.parser.as_str()))
                .is_none()
                || away.contains(binding.name.as_str())
            {
                continue;
            }
            let start = match first.waiting.get(&binding.name) {
                Some(waiting) => match &waiting.follow_from {
                    Some(cursor) => Some(cursor.clone()),
                    // Nothing of it is read until its history is accepted.
                    None => continue,
                },
                None if first.recorded.contains(&binding.name) => None,
                None => {
                    unseen.push((*format, binding.clone()));
                    continue;
                }
            };
            if let Some(mut reader) = self.reader(format, binding, coverage) {
                reader.start_from(start);
                self.readers.push(reader);
            }
        }
        unseen
    }

    /// A reader for `binding`, or the reason it has none: its category in
    /// status, the whole of it in the binding's coverage, which has a class.
    fn reader(
        &self,
        format: &InputFormat,
        binding: &Binding,
        coverage: &mut Coverage,
    ) -> Option<BindingReader> {
        let name = &binding.name;
        match BindingReader::new(format, binding.clone()) {
            Ok(reader) => {
                note(&self.status, name, None);
                Some(reader)
            }
            Err(error) => {
                self.unreadable(binding, error, coverage);
                None
            }
        }
    }

    fn unreadable(&self, binding: &Binding, error: Error, coverage: &mut Coverage) {
        outcome(&self.status, &binding.name, Some(&error));
        let at = sinex_model::Timestamp::now();
        coverage.observe(
            binding_reader::coverage::outcome(binding, at, &Err(error)),
            None,
        );
    }

    /// Decide how each binding seen for the first time starts. A spool Sinex
    /// writes, an input that holds nothing yet, or one whose file was created
    /// after Sinex began following its source on this host, is new activity
    /// and is read whole. A mailbox can predate its local configuration,
    /// so the remote round takes its position from the provider.
    /// Any other input's existing bytes wait for acceptance: the binding is
    /// recorded with them, and follows from their end when its format can
    /// make that cut, or reads nothing until they are accepted.
    async fn first_seen(
        &mut self,
        conn: &mut PgConnection,
        first: &FirstSight,
        unseen: Vec<(&'static InputFormat, Binding)>,
        coverage: &mut Coverage,
    ) {
        for (format, binding) in unseen {
            let input = binding.input.clone();
            let (existing_bytes, created) =
                match tokio::task::spawn_blocking(move || existing(&input)).await {
                    Ok(found) => found,
                    Err(error) => {
                        self.say(
                            &format!("binding {}", binding.name),
                            format!("sinexd: binding {}: {error}", binding.name),
                        );
                        continue;
                    }
                };
            let new_input = existing_bytes == 0
                || created
                    .zip(first.followed_since.get(&binding.source))
                    .is_some_and(|(created, since)| created >= *since);
            let name = binding.name.clone();
            self.said.remove(&format!("binding {name}"));
            let Some(mut reader) = self.reader(format, &binding, coverage) else {
                continue;
            };
            if reader.provider_history() {
                reader.pending_provider = Some(existing_bytes);
                self.readers.push(reader);
                continue;
            }
            if reader.reads_spool() || new_input {
                self.readers.push(reader);
                continue;
            }
            let stored = match waiting_binding(&binding) {
                Ok(stored) => stored,
                Err(error) => {
                    self.unreadable(&binding, error, coverage);
                    continue;
                }
            };
            let follow_from = match reader.follow_from().await {
                Ok(Some(cursor)) => Ok(cursor),
                Ok(None) => Err(format!(
                    "its {} input has no reliable boundary between existing and new records, \
                     so nothing is read until its history is accepted",
                    reader
                        .source
                        .spec()
                        .intake
                        .shape()
                        .map_or("source's", |shape| shape.name())
                )),
                Err(error) => {
                    self.unreadable(&binding, error, coverage);
                    continue;
                }
            };
            if let Err(error) = sinex_store::waiting_histories::hold(
                conn,
                &stored,
                existing_bytes,
                follow_from.clone(),
            )
            .await
            {
                self.say(
                    &format!("binding {name}"),
                    format!("sinexd: binding {name}: recording its waiting history: {error}"),
                );
                continue;
            }
            eprintln!(
                "sinexd: binding {name}: {existing_bytes} existing bytes wait for acceptance{}",
                if follow_from.is_ok() {
                    "; following what is written from now on"
                } else {
                    ""
                }
            );
            if let Ok(cursor) = follow_from {
                reader.start_from(Some(cursor));
                self.readers.push(reader);
            }
        }
    }

    fn say(&mut self, key: &str, message: String) {
        if self.said.get(key) != Some(&message) {
            eprintln!("{message}");
            self.said.insert(key.to_owned(), message);
        }
    }
}

/// The bytes `input` holds (a file, or every file under a directory without
/// following links inside it) and when it was created, where the file system
/// records that. An input that cannot be looked at holds nothing yet.
fn existing(input: &std::path::Path) -> (u64, Option<sinex_model::Timestamp>) {
    let Ok(metadata) = std::fs::metadata(input) else {
        return (0, None);
    };
    let created = metadata
        .created()
        .ok()
        .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
        .and_then(|at| sinex_model::Timestamp::from_unix_ns(at.as_nanos() as i128).ok());
    if !metadata.is_dir() {
        return (metadata.len(), created);
    }
    let mut bytes = 0u64;
    let mut directories = vec![input.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(&directory)
            .into_iter()
            .flatten()
            .flatten()
        {
            match entry.metadata() {
                Ok(metadata) if metadata.is_dir() => directories.push(entry.path()),
                Ok(metadata) if metadata.is_file() => bytes += metadata.len(),
                _ => {}
            }
        }
    }
    (bytes, created)
}

/// How often the sources are planned again for new files.
const PLAN_EVERY: Duration = Duration::from_secs(60);

/// What every read of the runner needs, local or remote.
#[derive(Clone)]
struct Reads {
    blobs: Blobs,
    writer: WriterHandle,
    status: SourceStatus,
    stop: watch::Receiver<bool>,
}

impl Reads {
    /// One round over `readers`, noting each binding's outcome as it is known.
    async fn round(
        &self,
        conn: &mut PgConnection,
        rounds: &mut Rounds,
        readers: &mut [BindingReader],
    ) {
        binding_reader::read(
            conn,
            &self.blobs,
            &self.writer,
            &Sink(self.blobs.clone()),
            readers,
            rounds,
            self.stop.clone(),
            crate::material_access::Access {
                recipient: self.writer.class_recipient.as_deref(),
                unlock: None,
            },
            crate::stage::ReadMode::normal(),
            &mut |binding, result| {
                if binding_reader::established(result) {
                    outcome(&self.status, binding, result.as_ref().err());
                }
            },
        )
        .await;
    }
}

/// Read the bindings `config` enables, in rounds every `interval`, until
/// `stop`, sharing the most recent plan and read outcomes in `status`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    connection: (PgConnection, String),
    blobs: Blobs,
    writer: WriterHandle,
    host: String,
    config: Config,
    interval: Duration,
    status: SourceStatus,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let (mut read_conn, database) = connection;
    discovery::validate(&config.context("")).map_err(Error::bad_value)?;
    let mut rounds = Rounds::resume(&mut read_conn, &host).await?;
    let mut bindings = Bindings {
        status: status.clone(),
        ..Bindings::default()
    };
    let reads = Reads {
        blobs,
        writer,
        status,
        stop: stop.clone(),
    };
    let mut remote = RemoteReads::new(database.clone());
    let mut planned_at: Option<std::time::Instant> = None;
    // The bindings a remote round held during a plan are planned when back.
    let mut missed_plan = false;
    let mut current = 0;
    loop {
        let back = remote
            .take_back(&mut read_conn, &host, &mut bindings, &mut rounds.coverage)
            .await;
        if back && std::mem::take(&mut missed_plan) {
            planned_at = None;
        }
        let replan = planned_at.is_none_or(|at| at.elapsed() >= PLAN_EVERY);
        if replan {
            let before = bindings.readers.len();
            let known = match saved(&mut read_conn, &database, &host).await {
                Ok(saved) => FirstSight::load(&mut read_conn, &host)
                    .await
                    .map(|first| (saved, first))
                    .map_err(Error::from),
                Err(error) => Err(error),
            };
            match known {
                Ok((saved, first)) => {
                    bindings.said.remove("saved");
                    let unseen =
                        bindings.extend(&config, &host, &saved, &first, &mut rounds.coverage);
                    bindings
                        .first_seen(&mut read_conn, &first, unseen, &mut rounds.coverage)
                        .await;
                }
                Err(error) => bindings.say(
                    "saved",
                    format!("sinexd: saved bindings unavailable: {error}"),
                ),
            }
            if bindings.readers.len() != before {
                eprintln!(
                    "sinexd: reading {} bindings",
                    bindings.readers.len() + bindings.away.len()
                );
            }
            planned_at = Some(std::time::Instant::now());
            missed_plan = !bindings.away.is_empty();
        }
        let local = remote.start(&reads, &mut bindings, &mut rounds.coverage);
        let readers = &mut bindings.readers[..local];
        if replan {
            current = local::order(readers);
        }
        reads
            .local_round(&mut read_conn, &mut rounds, readers, current, interval)
            .await;
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = stop.wait_for(|s| *s) => break,
        }
    }
    // A remote round can still be waiting for its provider: the local runs
    // end first.
    let local = rounds.end(&mut read_conn).await;
    remote.end().await.and(local)
}

mod local;

mod remote;
use remote::RemoteReads;

#[cfg(test)]
mod tests;

fn waiting_binding(binding: &Binding) -> Result<sinex_store::bindings::Stored> {
    Ok(sinex_store::bindings::Stored {
        binding: binding.name.clone(),
        source: binding.source.clone(),
        input: binding.input.display().to_string(),
        key_input: Some(binding.key_input.display().to_string()),
        part: binding.part.clone(),
        settings: serde_json::to_value(&binding.settings).map_err(Error::bad_value)?,
    })
}
