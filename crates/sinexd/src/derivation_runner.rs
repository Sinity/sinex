//! The derivation runner. It runs outside the writer task: it reads with its
//! own connection, computes, and hands the writer one `Derived` batch per key
//! (or per run of committed events), which admission stores under the same
//! privacy, schema and identity rules as captured events.
//!
//! - **Keyed derivations:** admission marks keys dirty; the runner takes dirty
//!   keys oldest first, reads each key's current inputs, computes, and submits
//!   the outputs as the key's complete output set. The dirty mark clears in
//!   the same transaction unless the key was dirtied again meanwhile. Keys whose
//!   outputs wait on records outside their window are recomputed whenever
//!   their derivation runs again.
//! - **Per-event derivations:** read committed events after their position, in
//!   commit order, and commit the new position with their outputs. One that
//!   reads stored bytes (screen text from a screen still) gets the bytes of
//!   the material its input cites; an input that fails is counted and passed.
//!
//! Derivations run in the order their inputs and outputs give: a derivation
//! whose inputs another one produces runs after it, so a day's figures are
//! computed once the commands they count have been fused, not again for every
//! intermediate state. Every pass visits every rank in ascending order, so a
//! downstream derivation reads what its upstream wrote earlier in the same
//! pass and a busy upstream cannot keep it from running.
//!
//! The runner wakes on `wake`, which the daemon signals after every commit, and
//! also looks for work every so often, for keys that become final with time.
//!
//! Reads: paged readers choose event identities and apply their row budget
//! before fetching payloads, then read selected rows in small groups bounded
//! by inclusive ID range, kinds and time, so compressed batches outside them
//! are skipped; the byte budget is measured on payloads already read. A commit
//! page ends at the last position it read a row for and is read in one
//! repeatable-read snapshot planned after the snapshot is taken. Each read
//! snapshot ends before outputs go to the writer: a snapshot held across a
//! writer wait keeps chunk locks, and a queued exclusive chunk lock
//! (compression) would then block the writer's own, a cycle PostgreSQL cannot
//! see. Each snapshot has its own read mark; keys still to compute are read in
//! the next one.
//!
//! Computation runs off the runtime's worker threads, which would otherwise
//! hold the writer's or a read model's next task. A per-event pass submits
//! each batch with its last input's cursor, so large outputs hold one batch in
//! memory. A batch of keys archives a bounded number of previous outputs; past
//! that, admission refuses it naming them, and the runner archives them in
//! transactions sized like other bulk work (the first a fixed count) before
//! resubmitting. Marking keys that read an archived event reads its payload
//! only when some derivation reads its type, once each, in ID-bounded groups.
//! A pass that finds no input up to its head starts the next pass there;
//! chunks wholly before a pass's start are skipped by commit-position range.
//! Each per-event producer's saved order is read on the worker before its
//! first pass, so capture and serving start while it runs; an absent producer
//! starts at zero, and the schema upgrade seeded old maxima once.
use crate::writer::{Priority, WriteError, WriterHandle};
use crate::{Error, Result};
use serde_json::Value;
use sinex_derivations::{
    AnyKeyed, AnyPerEvent, ComputationError, Env, Input, KeyView, Reads, Wait,
};
use sinex_model::batch::{
    ComputedKey, DerivedScope, ReadMark, RefusedInput, RefusedWork, Selection,
};
use sinex_model::derivation::{InputQuery, InputRange};
use sinex_model::time_settings::TimeSettings;
use sinex_model::{Batch, BatchKind, Event, ReadingOrder, RecordOutcome, RunId, Timestamp};
use sinex_store::blobs::Blobs;
use sinex_store::derivations;
use sinex_store::registry::{self, Derivation};
use sinex_store::{material_bytes, runs};
use sqlx::{Connection, PgConnection};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Dirty keys taken per pass.
const DIRTY_PER_PASS: i64 = 512;
/// Committed events a per-event derivation reads per pass.
const EVENTS_PER_PASS: i64 = 2_000;
/// Keys computed per writer batch: one transaction for many keys, so a
/// derivation's write cost is per batch, not per key.
const KEYS_PER_BATCH: usize = 256;
/// Target outputs per writer batch. One indivisible key can exceed it.
const OUTPUTS_PER_BATCH: usize = 20_000;
/// Outputs in the first transaction of an archive that takes several; later
/// transactions follow how long the last one held the writer.
const FIRST_ARCHIVED: usize = 256;
/// Payload bytes per writer batch: outputs are held in memory until their
/// batch is admitted, so large outputs (document text) end a batch early.
const OUTPUT_BYTES_PER_BATCH: usize = 32 << 20;
/// Input rows read per query: keys are computed as their rows complete, so
/// memory holds a page and the keys still open, not every key's inputs.
const ROWS_PER_PAGE: i64 = 10_000;
/// A key and the dirty mark it was computed for (0 when only refreshed).
type KeyWork = (Value, i64);

#[derive(Debug)]
pub(crate) struct RecomputedKeys {
    pub keys_marked: usize,
    pub inputs_read: usize,
}

/// Zero counts for every derivation the runner schedules.
fn idle_counts(ranks: &BTreeMap<String, u32>) -> BTreeMap<String, Counts> {
    ranks
        .keys()
        .map(|name| (name.clone(), Counts::default()))
        .collect()
}

/// Keys marked dirty per recompute request.
const KEYS_PER_REQUEST: usize = 5_000;

/// The configured derivations, including their initialized readers. Admission,
/// execution, comparisons and status share these objects.
#[derive(Clone)]
pub(crate) struct Catalog {
    pub keyed: Vec<Arc<dyn AnyKeyed>>,
    pub per_event: Vec<Arc<dyn AnyPerEvent>>,
    /// Set at shutdown: a running local reader is stopped and its input
    /// fails, so the pass ends and the runner reaches its shutdown check.
    pub readers_stop: Arc<std::sync::atomic::AtomicBool>,
}

impl Catalog {
    pub(crate) fn new(configuration: &sinex_derivations::Configuration) -> Result<Self> {
        let pdf_reader = crate::document_text::pdf_reader()
            .inspect_err(|reason| eprintln!("sinexd: document text reads no PDFs: {reason}"))
            .ok();
        let engine = crate::screen_text::engine()
            .inspect_err(|reason| eprintln!("sinexd: screen OCR off: {reason}"))
            .ok();
        Self::with_readers(configuration, false, pdf_reader, engine)
    }

    /// Catalog generation includes unconfigured rules and never probes local tools.
    pub(crate) fn declared(configuration: &sinex_derivations::Configuration) -> Result<Self> {
        Self::with_readers(configuration, true, None, None)
    }

    /// The daemon, offline operations and catalog generation all consume the
    /// same profiles. Only an explicitly supplied file must name every switch.
    pub(crate) fn load(
        path: Option<&std::path::Path>,
        build: fn(&sinex_derivations::Configuration) -> Result<Self>,
    ) -> Result<(crate::binding_runner::Config, Self)> {
        let config = path
            .map(crate::binding_runner::Config::load)
            .transpose()?
            .unwrap_or_default();
        let catalog = build(&config.derivation_configuration())?;
        if path.is_some() {
            config.validate_derivations(&catalog.built_names())?;
        }
        Ok((config, catalog))
    }

    fn with_readers(
        configuration: &sinex_derivations::Configuration,
        include_empty_tags: bool,
        pdf_reader: Option<String>,
        engine: Option<String>,
    ) -> Result<Self> {
        let mut per_event =
            sinex_derivations::per_event_with(configuration).map_err(Error::bad_value)?;
        if include_empty_tags && configuration.tags.is_empty() {
            per_event.push(Box::new(
                sinex_derivations::tags::TagApplier::new(vec![]).expect("empty rules are valid"),
            ));
        }
        per_event.push(Box::new(crate::document_text::DocumentText { pdf_reader }));
        let readers_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        per_event.push(Box::new(crate::screen_text::ScreenText {
            engine,
            languages: configuration
                .screen_text
                .engine_languages()
                .map_err(Error::bad_value)?,
            stop: readers_stop.clone(),
        }));
        Ok(Self {
            keyed: crate::analysis::keyed_with(configuration)
                .into_iter()
                .map(Arc::from)
                .collect(),
            per_event: per_event.into_iter().map(Arc::from).collect(),
            readers_stop,
        })
    }

    fn available_names(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.keyed
            .iter()
            .map(|d| d.name())
            .chain(self.per_event.iter().map(|d| d.name()))
    }

    /// The names reserved for the daemon, including paused derivations.
    pub(crate) fn names(&self) -> std::collections::BTreeSet<String> {
        self.available_names().map(str::to_owned).collect()
    }

    /// The tag applier is still built when rules leave it unconfigured.
    pub(crate) fn built_names(&self) -> Vec<String> {
        let tag = sinex_derivations::tags::TagApplier::NAME;
        let mut names: Vec<_> = self.available_names().map(str::to_owned).collect();
        if !self.per_event.iter().any(|d| d.name() == tag) {
            names.push(tag.to_owned());
        }
        names
    }

    pub(crate) fn select(&self, include: impl Fn(&str) -> bool) -> Self {
        Self {
            keyed: self
                .keyed
                .iter()
                .filter(|d| include(d.name()))
                .cloned()
                .collect(),
            per_event: self
                .per_event
                .iter()
                .filter(|d| include(d.name()))
                .cloned()
                .collect(),
            readers_stop: self.readers_stop.clone(),
        }
    }
}

pub(crate) struct DerivationRunner {
    first_selections: Vec<Derivation>,
    keyed: Vec<Arc<dyn AnyKeyed>>,
    per_event: Vec<Arc<dyn AnyPerEvent>>,
    /// The content store, for per-event derivations that read stored bytes.
    bytes: EventBytes,
    /// Rank of each keyed and per-event derivation, by name: 0 for those
    /// reading only captured events, one more than the highest rank of any
    /// derivation producing an input.
    ranks: BTreeMap<String, u32>,
    /// The time derivations see; the current time unless a test sets it.
    pub(crate) clock: Option<Timestamp>,
    time_settings: TimeSettings,
    read: PgConnection,
    writer: WriterHandle,
    runs: BTreeMap<String, RunId>,
    /// The source revision of the code this runner computes with. Its runs'
    /// manifests and its comparisons record it; a selection does not.
    build: &'static str,
    /// Largest stored reading order before this runner writes per-event outputs.
    previous_orders: Option<BTreeMap<String, i64>>,
    /// Where each per-event derivation's last pass that found no input ended.
    empty_passes: BTreeMap<String, EmptyPass>,
    pub counts: BTreeMap<String, Counts>,
    /// The counts as of the last finished pass, for the telemetry sampler.
    published: tokio::sync::watch::Sender<BTreeMap<String, Counts>>,
}

/// One material's manifest and resolved bytes, held for one pass.
struct MemberMaterial {
    reference: sinex_model::MaterialRef,
    located: sinex_store::blobs::Located,
}

/// A per-event pass that found no event of its kinds after `stored` up to the
/// snapshot's `head`. The next pass reads from `head` while the stored
/// position and the kinds are the ones it started from; a version switch that
/// resets the position, or new kinds, make it start from the stored position
/// again.
struct EmptyPass {
    kinds: Vec<String>,
    stored: derivations::Cursor,
    head: i64,
}

impl DerivationRunner {
    /// Register available producers and start runs, as `build`, without
    /// changing selected versions or progress.
    pub(crate) async fn start(
        mut read: PgConnection,
        writer: WriterHandle,
        active: Catalog,
        built_names: &[String],
        host: &str,
        time_settings: TimeSettings,
        build: &'static str,
    ) -> Result<Self> {
        let Catalog {
            keyed, per_event, ..
        } = active;
        let catalog: Vec<Derivation> = keyed
            .iter()
            .map(|d| Derivation {
                name: d.name().to_owned(),
                kind: "keyed",
                version: i64::from(d.version_for(&time_settings)),
                inputs: d.inputs_types().iter().map(|s| (*s).to_owned()).collect(),
                outputs: d.output_types().iter().map(|s| (*s).to_owned()).collect(),
            })
            .chain(per_event.iter().map(|d| Derivation {
                name: d.name().to_owned(),
                kind: "per_event",
                version: i64::from(d.version()),
                inputs: d.inputs_types().iter().map(|s| (*s).to_owned()).collect(),
                outputs: d.output_types().iter().map(|s| (*s).to_owned()).collect(),
            }))
            .collect();
        let mut runs = BTreeMap::new();
        for d in &catalog {
            let name = d.name.clone();
            let version = d.version.to_string();
            let emits: Vec<&str> = d.outputs.iter().map(String::as_str).collect();
            let manifest = runs::Manifest {
                name: &name,
                kind: "derivation",
                version: &version,
                build,
                emits: &emits,
            };
            let run = runs::start(&mut read, &manifest, host).await?;
            runs.insert(name.clone(), run);
        }
        let ranks = ranks(&catalog);
        let published = tokio::sync::watch::Sender::new(idle_counts(&ranks));
        let mut runner = Self {
            keyed,
            per_event,
            first_selections: Vec::new(),
            bytes: EventBytes::default(),
            ranks,
            clock: None,
            time_settings,
            read,
            writer,
            runs,
            build,
            previous_orders: None,
            empty_passes: BTreeMap::new(),

            counts: BTreeMap::new(),
            published,
        };
        for d in catalog {
            if runner.needs_history(&d.name).await? {
                runner.first_selections.push(d);
            } else {
                registry::register_derivation(&mut runner.read, &d).await?;
            }
        }
        runner
            .archive_removed_derivation_outputs(built_names)
            .await?;
        runner.finish_switches(None).await?;
        Ok(runner)
    }

    async fn needs_history(&mut self, name: &str) -> Result<bool> {
        Ok(self
            .keyed
            .iter()
            .any(|k| k.name() == name && k.stores_all_inputs())
            && registry::selected(&mut self.read, name).await?.is_none())
    }

    /// The active writer already collects new memberships. Fill older ones
    /// while serving, before the first pass. Interrupted fills leave no
    /// selection so a restart repeats the idempotent inserts.
    pub(crate) async fn select_first_inputs(&mut self) -> Result<()> {
        while let Some(d) = self.first_selections.pop() {
            let name = d.name.clone();
            self.find_keys(&name, None).await?;
            registry::register_derivation(&mut self.read, &d).await?;
        }
        Ok(())
    }

    /// Archive, through the lifecycle, the outputs of every registered
    /// derivation the build no longer has, such as the undefined fusion
    /// families, then end its registration. One archive operation per removed
    /// producer, once: a later start finds no registration, so an undo of the
    /// archive stands. A refused or interrupted archive keeps the registration
    /// and is resumed at the next start.
    async fn archive_removed_derivation_outputs(&mut self, built_names: &[String]) -> Result<()> {
        let removed = registry::removed_derivations(&mut self.read, built_names).await?;
        for producer in removed {
            match crate::lifecycle::archive_removed_source(
                &mut self.read,
                &self.writer,
                producer.clone(),
            )
            .await?
            {
                crate::lifecycle::Answer::Done(_) => {
                    // The writer owns the transaction; the producer has no
                    // run of this build to attribute it to.
                    self.writer
                        .submit(
                            Priority::Derived,
                            Batch {
                                run: RunId::new(),
                                kind: BatchKind::Derived {
                                    derivation: producer.clone(),
                                    scope: DerivedScope::Forget,
                                },
                                records: vec![],
                                archive: vec![],
                            },
                        )
                        .await?;
                }
                // A refusal names what blocked it and leaves the operation
                // resumable; the daemon still starts.
                crate::lifecycle::Answer::Refused(reason)
                | crate::lifecycle::Answer::StoppedEarly(reason, _) => {
                    eprintln!("sinexd: archiving a removed derivation's outputs stopped: {reason}");
                }
            }
        }
        Ok(())
    }

    fn env(&self) -> Env {
        Env::at(
            self.clock.unwrap_or_else(Timestamp::now),
            self.time_settings.clone(),
        )
    }

    /// Every key the inputs of `name` touch, optionally only for inputs whose
    /// `ts_orig` is in `range`. Without a range, also every key the
    /// derivation has outputs under: a version that keys differently
    /// computes an old key to nothing, so its outputs are archived and no
    /// input stays counted under both versions.
    async fn find_keys(
        &mut self,
        name: &str,
        range: Option<derivations::InputTimes>,
    ) -> Result<(Vec<Value>, usize)> {
        let env = self.env();
        let d = self
            .keyed
            .iter()
            .find(|d| d.name() == name)
            .ok_or_else(|| Error::internal(format!("no keyed derivation {name}")))?;
        let types: Vec<String> = d.inputs_types().iter().map(|s| (*s).to_owned()).collect();
        let d = d.clone();
        let mut keys: Vec<Value> = Vec::new();
        let mut seen = HashSet::new();
        // Fill missing list entries for inputs this request reads. Only a
        // whole-history operation can seed lists across the entire store.
        let mut stored: Vec<(Value, uuid::Uuid)> = Vec::new();
        let mut after = derivations::Cursor::default();
        let mut after_time = None;
        let mut inputs_read = 0;
        loop {
            let mut snapshot = self.read.begin().await?;
            sinex_store::query::read_one_snapshot(&mut snapshot).await?;
            let page = if let Some(range) = range {
                derivations::inputs_in_time_range(
                    &mut snapshot,
                    &types,
                    range,
                    after_time,
                    ROWS_PER_PAGE,
                    sinex_store::PAGE_BYTES,
                )
                .await?
            } else {
                derivations::InputStream::Admissions
                    .page(
                        &mut snapshot,
                        &types,
                        after,
                        ROWS_PER_PAGE,
                        sinex_store::PAGE_BYTES,
                    )
                    .await?
            };
            if range.is_some() && d.context().is_some() {
                let mut context = derivations::context_keys(&mut snapshot, name, &page).await?;
                context.sort_by_cached_key(key_identity);
                for key in context {
                    if seen.insert(key_identity(&key)) {
                        keys.push(key);
                    }
                }
            }
            snapshot.commit().await?;
            let Some(last) = page.last() else { break };
            after = derivations::Cursor::past(last);
            after_time = last.event.ts_orig.at.map(|at| (at, last.commit_seq));
            inputs_read += page.len();
            for c in &page {
                let view = KeyView {
                    event_type: &c.event.event_type,
                    ts_orig: c.event.ts_orig.at,
                    payload: &c.event.payload,
                };
                for k in d.keys_for(&view, &env) {
                    if d.stores_inputs(&k) {
                        stored.push((k.clone(), c.event.id.0));
                    }
                    if seen.insert(key_identity(&k)) {
                        keys.push(k);
                    }
                }
            }
            if stored.len() >= KEYS_PER_REQUEST {
                self.store_inputs(name, std::mem::take(&mut stored)).await?;
            }
        }
        self.store_inputs(name, stored).await?;
        if range.is_none() {
            for k in derivations::output_keys(&mut self.read, name).await? {
                if seen.insert(key_identity(&k)) {
                    keys.push(k);
                }
            }
        }
        Ok((keys, inputs_read))
    }

    /// Add to the stored inputs of keys, through the writer.
    async fn store_inputs(&mut self, name: &str, inputs: Vec<(Value, uuid::Uuid)>) -> Result<()> {
        if inputs.is_empty() {
            return Ok(());
        }
        let batch = Batch {
            run: self.run_of(name)?,
            kind: BatchKind::Derived {
                derivation: name.to_owned(),
                scope: DerivedScope::Inputs { inputs },
            },
            records: vec![],
            archive: vec![],
        };
        self.writer.submit(Priority::Derived, batch).await?;
        Ok(())
    }

    /// A runner for one operation on one keyed derivation: a recompute or a
    /// comparison asked for through the command table. It registers nothing
    /// and starts one run, for that derivation.
    pub(crate) async fn for_one(
        mut read: crate::request_deadline::ReadConnection,
        writer: WriterHandle,
        name: &str,
        host: &str,
        catalog: &Catalog,
        time_settings: TimeSettings,
        build: &'static str,
    ) -> Result<Self> {
        let Catalog {
            keyed, per_event, ..
        } = catalog.select(|candidate| candidate == name);
        let (version, emits) = if let Some(d) = keyed.first() {
            (d.version_for(&time_settings), d.output_types())
        } else if let Some(d) = per_event.first() {
            (d.version(), d.output_types())
        } else {
            return Err(Error::internal(format!("no derivation {name}")));
        };
        let version = version.to_string();
        let manifest = runs::Manifest {
            name,
            kind: "derivation",
            version: &version,
            build,
            emits,
        };
        crate::request_deadline::finish_read(&mut read).await?;
        let mut read = read.into_detached();
        let run = runs::start(&mut read, &manifest, host).await?;
        let runs = BTreeMap::from([(name.to_owned(), run)]);
        Ok(Self {
            keyed,
            per_event,
            first_selections: Vec::new(),
            bytes: EventBytes::default(),
            ranks: BTreeMap::new(),
            clock: None,
            time_settings,
            read,
            writer,
            runs,
            build,
            previous_orders: Some(BTreeMap::new()),
            empty_passes: BTreeMap::new(),

            counts: BTreeMap::new(),
            published: tokio::sync::watch::Sender::new(BTreeMap::new()),
        })
    }

    /// The content store per-event derivations read stored bytes from.
    #[must_use]
    pub(crate) fn with_blobs(mut self, blobs: Blobs) -> Self {
        self.bytes.blobs = Some(blobs);
        self
    }

    /// Mark every key of `name` dirty, through the writer. While another
    /// version is selected its history is recomputed only by the switch, so
    /// the request is refused. Which build runs the selected version makes
    /// no difference.
    pub(crate) async fn recompute_all(
        &mut self,
        name: &str,
        range: Option<derivations::InputTimes>,
    ) -> Result<RecomputedKeys> {
        self.recompute(name, range, None).await
    }

    /// Mark every key of a derivation, over a range or its whole history;
    /// a whole-history recompute can settle a pending operation with its
    /// last batch.
    async fn recompute(
        &mut self,
        name: &str,
        range: Option<derivations::InputTimes>,
        settles: Option<uuid::Uuid>,
    ) -> Result<RecomputedKeys> {
        let _lock: tokio::sync::OwnedMutexGuard<()> = self.writer.lock_derivations().await;
        let d = self
            .keyed
            .iter()
            .find(|d| d.name() == name)
            .ok_or_else(|| Error::internal(format!("no keyed derivation {name}")))?;
        let version = i64::from(d.version_for(&self.time_settings));
        if let Some(selected) = registry::selected(&mut self.read, name).await?
            && selected != version
        {
            return Err(Error::conflict(format!(
                "{name}: version {selected} is selected and this build runs version {version}; compare it and switch using its comparison ID"
            )));
        }
        let (keys, inputs_read) = self.find_keys(name, range).await?;
        let run = self.run_of(name)?;
        let chunks: Vec<&[Value]> = if keys.is_empty() {
            vec![&[]]
        } else {
            keys.chunks(KEYS_PER_REQUEST).collect()
        };
        let last = chunks.len() - 1;
        for (index, chunk) in chunks.into_iter().enumerate() {
            let batch = Batch {
                run,
                kind: BatchKind::Derived {
                    derivation: name.to_owned(),
                    scope: DerivedScope::Recompute {
                        keys: chunk.to_vec(),
                        settles: settles.filter(|_| index == last),
                    },
                },
                records: vec![],
                archive: vec![],
            };
            self.writer.submit(Priority::Derived, batch).await?;
        }
        Ok(RecomputedKeys {
            keys_marked: keys.len(),
            inputs_read,
        })
    }

    fn run_of(&self, name: &str) -> Result<RunId> {
        self.runs
            .get(name)
            .copied()
            .ok_or_else(|| Error::internal(format!("no run for derivation {name}")))
    }

    /// Compare both sides of a key in one snapshot, including its dirty mark.
    async fn compare_key(
        &mut self,
        d: &dyn AnyKeyed,
        key: &Value,
        env: &Env,
        cmp: &mut Comparison,
    ) -> Result<()> {
        let mut snapshot = self.read.begin().await?;
        sinex_store::query::read_one_snapshot(&mut snapshot).await?;
        let name = d.name();
        let t = Instant::now();
        let env = &*input_environment(&mut snapshot, d, env).await?;
        let inputs = if d.stores_inputs(key) {
            stored_inputs(&mut snapshot, d, &[key], env)
                .await?
                .pop()
                .map(|read| read.events)
        } else if let Some(q) = d.inputs(key, env) {
            let read = derivations::read_window(&mut snapshot, &q).await?;
            Some(
                window_inputs(&mut snapshot, d, key, env, read)
                    .await?
                    .events,
            )
        } else {
            None
        };
        let invalid = match inputs {
            None => invalid_key(&mut snapshot, d, key, env).await?,
            Some(_) => None,
        };
        let dirty = sinex_store::query::key_dirty(&mut snapshot, name, key).await?;
        let counts = self.counts.entry(name.to_owned()).or_default();
        counts.read += t.elapsed();
        counts.inputs += inputs.as_ref().map_or(0, Vec::len);
        let t = Instant::now();
        let result = match invalid {
            Some(reason) => Computation::Refused(reason),
            None => compute_key(d, key, inputs, env),
        };
        counts.compute += t.elapsed();
        if let Some((mut outputs, _)) = cmp.account(dirty, result) {
            let t = Instant::now();
            let stored = derivations::key_output_values(&mut snapshot, name, key).await?;
            counts.read += t.elapsed();
            if provenance::stamps(name) && !outputs.is_empty() {
                let t = Instant::now();
                let position = derivations::head(&mut snapshot).await?;
                provenance::stamp(&mut snapshot, &stored, position, &mut outputs).await?;
                counts.compute += t.elapsed();
            }
            cmp.outputs(
                key,
                stored.iter().map(|e| comparison::Output {
                    kind: e.event_type.as_str(),
                    identity: e.equivalence_key.as_deref(),
                    event: e.id.0,
                    class: e.class,
                    payload: &e.payload,
                }),
                &outputs,
            );
        }
        snapshot.commit().await?;
        Ok(())
    }

    /// Recompute keys through the shared batched computation engine.
    async fn compute_keys(&mut self, index: usize, work: Vec<KeyWork>, env: &Env) -> Result<()> {
        let name = self.keyed[index].name();
        let run = self.run_of(name)?;
        KeyComputation {
            read: &mut self.read,
            writer: &self.writer,
            derivation: self.keyed[index].as_ref(),
            time_settings: self.time_settings.clone(),
            run,
            counts: self.counts.entry(name.to_owned()).or_default(),
        }
        .compute(work, env)
        .await
    }

    /// One pass over every rank in ascending order: each rank's dirty keys,
    /// then the waiting keys of its derivations, then its per-event
    /// derivations. Returns how much work it did.
    pub(crate) async fn pass(&mut self) -> Result<usize> {
        self.seed_reading_orders().await?;
        let env = self.env();
        let mut levels: Vec<u32> = self.ranks.values().copied().collect();
        levels.sort_unstable();
        levels.dedup();
        let mut work = 0;
        for level in levels {
            work += self.rank_pass(level, &env).await?;
        }
        if work > 0 {
            let mut counts = idle_counts(&self.ranks);
            counts.extend(self.counts.iter().map(|(n, c)| (n.clone(), c.clone())));
            self.published.send_replace(counts);
        }
        Ok(work)
    }

    /// The runner's cumulative counts for every derivation it runs, zero
    /// until a derivation does work, updated after every pass that did work.
    /// The feed closes when the runner stops.
    pub(crate) fn counts_feed(&self) -> tokio::sync::watch::Receiver<BTreeMap<String, Counts>> {
        self.published.subscribe()
    }

    async fn seed_reading_orders(&mut self) -> Result<()> {
        if self.previous_orders.is_none() {
            let producers = self
                .per_event
                .iter()
                .map(|derivation| derivation.name().to_owned())
                .collect::<Vec<_>>();
            self.previous_orders =
                Some(derivations::reading_orders(&mut self.read, &producers).await?);
        }
        Ok(())
    }

    fn rank_of(&self, name: &str) -> u32 {
        self.ranks.get(name).copied().unwrap_or(0)
    }

    async fn rank_pass(&mut self, level: u32, env: &Env) -> Result<usize> {
        let names: Vec<String> = self
            .keyed
            .iter()
            .filter(|d| self.rank_of(d.name()) == level)
            .map(|d| d.name().to_owned())
            .collect();
        let mut work = 0;
        if !names.is_empty() {
            let dirty = derivations::dirty(
                &mut self.read,
                &names,
                self.writer.held_keys(),
                DIRTY_PER_PASS,
            )
            .await?;
            let mut touched: BTreeMap<usize, (HashSet<String>, Vec<KeyWork>)> = BTreeMap::new();
            for k in dirty {
                let Some(index) = self.keyed.iter().position(|d| d.name() == k.derivation) else {
                    continue;
                };
                let entry = touched.entry(index).or_default();
                entry.0.insert(k.key.to_string());
                entry.1.push((k.key, k.last_dirty_seq));
                work += 1;
            }
            let indices: Vec<_> = (0..self.keyed.len())
                .filter(|index| {
                    self.rank_of(self.keyed[*index].name()) == level
                        && names.iter().any(|name| name == self.keyed[*index].name())
                })
                .collect();
            let mut waiting_by_name: HashMap<String, Vec<derivations::Waiting>> = HashMap::new();
            for waiting in
                derivations::waiting(&mut self.read, &names, self.writer.held_keys(), env.now.0)
                    .await?
            {
                waiting_by_name
                    .entry(waiting.derivation.clone())
                    .or_default()
                    .push(waiting);
            }
            for index in indices {
                let name = self.keyed[index].name();
                let (done, mut keys) = touched.remove(&index).unwrap_or_default();
                for waiting in waiting_by_name.remove(name).unwrap_or_default() {
                    if done.contains(&waiting.key.to_string()) {
                        continue;
                    }
                    keys.push((waiting.key, 0));
                    work += 1;
                }
                if !keys.is_empty() {
                    self.compute_keys(index, keys, env).await?;
                }
            }
        }
        for index in 0..self.per_event.len() {
            if self.rank_of(self.per_event[index].name()) == level {
                let done = self.per_event_pass(index, env).await;
                // Held bytes belong to one pass; a removed material's
                // location must not outlive it while the runner idles.
                self.bytes.member_material = None;
                work += done?;
            }
        }
        Ok(work)
    }

    async fn per_event_pass(&mut self, index: usize, env: &Env) -> Result<usize> {
        let _lock: tokio::sync::OwnedMutexGuard<()> = self.writer.lock_derivations().await;
        let d = self.per_event[index].clone();
        let name = d.name();
        let version = d.version();
        let types: Vec<String> = d.inputs_types().iter().map(|s| (*s).to_owned()).collect();
        let t = Instant::now();
        let mut snapshot = self.read.begin().await?;
        sinex_store::query::read_one_snapshot(&mut snapshot).await?;
        let stored = derivations::cursor(&mut snapshot, name).await?;
        let head = derivations::head(&mut snapshot).await?;
        let position = match self.empty_passes.get(name) {
            Some(empty) if empty.stored == stored && empty.kinds == types && empty.head <= head => {
                derivations::Cursor::through(empty.head)
            }
            _ => stored,
        };
        // A restore can still have unread events at the head itself.
        // Only a whole-commit boundary proves an empty page without a scan.
        if position == derivations::Cursor::through(head) {
            snapshot.commit().await?;
            return Ok(0);
        }
        let events = derivations::InputStream::Changes
            .page(
                &mut snapshot,
                &types,
                position,
                EVENTS_PER_PASS,
                sinex_store::PAGE_BYTES,
            )
            .await?;
        let Some(last) = events.last().map(|c| c.commit_seq) else {
            snapshot.commit().await?;
            // Nothing of these kinds up to the head this snapshot saw: without
            // this, every pass would read the same history again.
            self.empty_passes.insert(
                name.to_owned(),
                EmptyPass {
                    kinds: types,
                    stored,
                    head: head.max(position.seq),
                },
            );
            return Ok(0);
        };
        // A read mark protects the inputs we actually send to the writer.
        // It must share their snapshot, but empty passes need neither it nor refusals.
        let read = sinex_store::admission::read_mark(&mut snapshot).await?;
        let ids: Vec<_> = events.iter().map(|c| c.event.id.0).collect();
        let refused = derivations::refused_inputs(&mut snapshot, name, &ids).await?;
        snapshot.commit().await?;
        let mut read_time = t.elapsed();
        let mut compute_time = Duration::ZERO;
        self.empty_passes.remove(name);
        let reading_order = self
            .previous_orders
            .as_ref()
            .expect("the pass seeded reading orders")
            .get(name)
            .copied()
            .unwrap_or(0)
            .checked_add(head)
            .ok_or_else(|| Error::internal("derived reading order exhausted"))?;
        // Outputs go to the writer in batches of about one writer batch, each
        // advancing the position to its last input: a pass over large outputs
        // (document text) holds one batch in memory, never the whole pass.
        let mut batch = PositionBatch::default();
        let mut failed = 0;
        for (i, c) in events.iter().enumerate() {
            let outputs = if refused.contains(&c.event.id.0) {
                None
            } else {
                let t = Instant::now();
                let bytes = self
                    .bytes
                    .load(&mut self.read, d.reads(&c.event), &c.event)
                    .await;
                read_time += t.elapsed();
                let t = Instant::now();
                let result = compute_event(d.as_ref(), &c.event, env, bytes)?;
                compute_time += t.elapsed();
                match result {
                    Computation::Outputs(derived) => {
                        let start = batch.outputs.len();
                        for mut event in derived {
                            hash_version(&mut event, name, version);
                            event.reading_order = ReadingOrder(reading_order);
                            batch.bytes += payload_bytes(&event.payload);
                            batch.outputs.push(event);
                        }
                        Some(start..batch.outputs.len())
                    }
                    Computation::Refused(reason) => {
                        failed += 1;
                        batch.refused.push(RefusedWork {
                            input: RefusedInput::Input(c.event.id.0),
                            input_seq: c.commit_seq,
                            reason,
                        });
                        None
                    }
                }
            };
            batch.items.push(PositionInput {
                id: c.event.id.0,
                position: c.commit_seq,
                outputs,
            });
            // Each batch covers exactly its inputs: a later input at the same
            // position stays after the saved cursor until its batch commits.
            if batch.full() || i + 1 == events.len() {
                let batch = std::mem::take(&mut batch);
                self.submit_position(index, batch, derivations::Cursor::past(c), read)
                    .await?;
            }
        }
        debug_assert_eq!(events.last().map(|c| c.commit_seq), Some(last));
        let c = self.counts.entry(name.to_owned()).or_default();
        c.read += read_time;
        c.compute += compute_time;
        c.inputs += events.len();
        c.failed += failed;
        Ok(events.len())
    }

    /// Admit one batch of a per-event pass, its cursor just past the last
    /// input it covers.
    async fn submit_position(
        &mut self,
        index: usize,
        batch: PositionBatch,
        position: derivations::Cursor,
        read: ReadMark,
    ) -> Result<()> {
        let name = self.per_event[index].name();
        let run = self.run_of(name)?;
        let PositionBatch {
            items,
            outputs,
            refused,
            ..
        } = batch;
        let n = outputs.len();
        let t = Instant::now();
        // Diagnose failed inputs before their position can cover them. If a
        // later output write is interrupted, its retry recognizes these IDs.
        if !refused.is_empty() {
            admit_refusals(&self.writer, name, run, refused, None, read).await?;
        }
        let position_batch = |inputs, position: derivations::Cursor, events| Batch {
            run,
            kind: BatchKind::Derived {
                derivation: name.to_owned(),
                scope: DerivedScope::Position {
                    inputs,
                    position: position.seq,
                    after: position.after,
                    read,
                },
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events,
            }],
            archive: vec![],
        };
        let inputs = items
            .iter()
            .filter(|item| item.outputs.is_some())
            .map(|item| item.id)
            .collect();
        let batch = Arc::new(position_batch(inputs, position, outputs));
        let mut failed = 0;
        let out = match self.writer.submit(Priority::Derived, batch.clone()).await {
            Ok(out) => out,
            Err(initial) if initial.content_refusal().is_some() => {
                // No part of the failed batch committed. Retain source order:
                // a later input cannot move progress over an unhandled write.
                let RecordOutcome::Events { events, .. } = &batch.records[0] else {
                    unreachable!()
                };
                let mut out = sinex_store::Outcome::default();
                let single = items.len() == 1;
                for item in items {
                    let cursor = item.cursor();
                    let mut refusals = Vec::new();
                    if let Some(range) = item.outputs {
                        let reason = if single {
                            initial.content_refusal()
                        } else {
                            let unit =
                                position_batch(vec![item.id], cursor, events[range].to_vec());
                            match self.writer.submit(Priority::Derived, unit).await {
                                Ok(admitted) => {
                                    out += &admitted;
                                    continue;
                                }
                                Err(error) if error.content_refusal().is_some() => {
                                    error.content_refusal()
                                }
                                Err(error) => return Err(Error::from(error).within(name)),
                            }
                        };
                        failed += 1;
                        refusals.push(RefusedWork {
                            input: RefusedInput::Input(item.id),
                            input_seq: item.position,
                            reason: reason.expect("data refusal has a diagnosis"),
                        });
                    }
                    // Previously diagnosed inputs only need the position write.
                    admit_refusals(&self.writer, name, run, refusals, Some(cursor), read).await?;
                }
                out
            }
            Err(error) => return Err(Error::from(error).within(name)),
        };
        self.counts
            .entry(name.to_owned())
            .or_default()
            .written(n, failed, &out, t.elapsed());
        Ok(())
    }

    /// Run passes until one does no work.
    pub(crate) async fn catch_up(&mut self) -> Result<()> {
        self.select_first_inputs().await?;
        self.settle_recomputes().await?;
        while self.pass().await? > 0 {}
        Ok(())
    }

    /// Finish the current pass on shutdown, then release the writer handle. Already submitted batches keep their acknowledgments.
    pub(crate) async fn run(
        mut self,
        wake: Arc<Notify>,
        idle: Duration,
        mut stop: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        // A read-only seed can be abandoned on shutdown. Once a pass can
        // submit writes, finish that pass and keep its acknowledgments.
        tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return Ok(()),
            result = self.seed_reading_orders() => result?,
        }
        // Settled here rather than at start: finding every key reads whole
        // histories, and the daemon serves and admits meanwhile.
        self.select_first_inputs().await?;
        self.settle_recomputes().await?;
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                break;
            }
            let work = self.pass().await?;
            if *stop.borrow() || stop.has_changed().is_err() {
                break;
            }
            if work == 0 {
                tokio::select! {
                    () = wake.notified() => {}
                    () = tokio::time::sleep(idle) => {}
                    _ = stop.wait_for(|stopped| *stopped) => {}
                }
            }
        }
        self.end_runs().await
    }

    pub(crate) async fn end_runs(&mut self) -> Result<()> {
        for run in self.runs.values() {
            runs::end(&mut self.read, *run).await?;
        }
        Ok(())
    }

    /// Store a trial only once every key or input has a result. Capture
    /// continues throughout, so record both ends of the observed history.
    pub(crate) async fn compare(
        &mut self,
        name: &str,
        range: Option<derivations::InputTimes>,
        examples: usize,
    ) -> Result<Comparison> {
        // The command catalog includes paused producers. A ranged comparison
        // still reads the complete list for each key in the range.
        if self.needs_history(name).await? {
            self.writer.begin_storing_inputs(name).await?;
            if range.is_some() {
                self.find_keys(name, None).await?;
            }
        }
        let mut cmp = Comparison {
            limit: examples,
            ..Comparison::default()
        };
        let env = self.env();
        let from = derivations::head(&mut self.read).await?;
        let (spec, kind, version) =
            if let Some(d) = self.keyed.iter().find(|d| d.name() == name).cloned() {
                let (keys, _) = self.find_keys(name, range).await?;
                for key in keys {
                    self.compare_key(d.as_ref(), &key, &env, &mut cmp).await?;
                }
                (d.spec(), "keyed", d.version_for(&self.time_settings))
            } else {
                if range.is_some() {
                    return Err(Error::internal(
                        "per-event comparisons cover the full producer history",
                    ));
                }
                let index = self
                    .per_event
                    .iter()
                    .position(|d| d.name() == name)
                    .ok_or_else(|| Error::internal(format!("no derivation {name}")))?;
                let compared = self
                    .compare_per_event(index, &env, &mut cmp, sinex_store::PAGE_BYTES as usize)
                    .await;
                self.bytes.member_material = None;
                compared?;
                let d = &self.per_event[index];
                (d.spec(), "per_event", d.version())
            };
        let through = derivations::head(&mut self.read).await?;
        let trial = derivations::StoredComparison {
            id: 0,
            derivation: name.to_owned(),
            version: i64::from(version),
            range,
            made_at: Timestamp::now(),
            keys: i64::try_from(cmp.keys)?,
            unchanged: i64::try_from(cmp.same)?,
            added: i64::try_from(cmp.added)?,
            changed: i64::try_from(cmp.changed)?,
            removed: i64::try_from(cmp.removed)?,
            context: serde_json::json!({
                "build": self.build, "positions": {"from": from, "through": through},
                "behind": cmp.behind, "refused": cmp.refused, "refusal_reasons": cmp.refusal_reasons,
                "input_types": spec.inputs, "output_types": spec.outputs,
                "kind": kind, "history": spec.history, "now": env.now, "settings": self.time_settings.label(),
            }),
            examples: cmp.stored_examples(),
        };
        cmp.id = Some(derivations::store_comparison(&mut self.read, &trial).await?);
        Ok(cmp)
    }

    /// Select the compared version of `name` and, when it recomputes
    /// history, archive the previous outputs. Returns how many keys the
    /// selection scheduled.
    pub(crate) async fn switch(
        &mut self,
        name: &str,
        comparison: i64,
        actor: &str,
    ) -> Result<usize> {
        let scheduled = self.select(name, comparison, actor).await?;
        // The version is selected. Other keyed work need not wait for the
        // archive of the previous outputs, which holds this switch's keys.
        self.finish_switches(Some(name)).await?;
        Ok(scheduled)
    }

    /// The selection of a switch, in one transaction through the writer. For
    /// a `recompute` keyed derivation every key its inputs or outputs name is
    /// marked dirty with the selection, and admission marks the keys of
    /// whatever is committed from then on, so the selected version computes
    /// the whole history as it stands, including inputs newer than the
    /// comparison.
    async fn select(&mut self, name: &str, comparison: i64, actor: &str) -> Result<usize> {
        let _lock: tokio::sync::OwnedMutexGuard<()> = self.writer.lock_derivations().await;
        let (version, inputs, outputs, kind, history) =
            if let Some(d) = self.keyed.iter().find(|d| d.name() == name) {
                (
                    d.version_for(&self.time_settings),
                    d.inputs_types(),
                    d.output_types(),
                    "keyed",
                    d.history_policy(),
                )
            } else if let Some(d) = self.per_event.iter().find(|d| d.name() == name) {
                (
                    d.version(),
                    d.inputs_types(),
                    d.output_types(),
                    "per_event",
                    d.history_policy(),
                )
            } else {
                return Err(Error::internal(format!("no derivation {name}")));
            };
        let selection = Selection {
            comparison,
            operation: uuid::Uuid::now_v7(),
            actor: actor.to_owned(),
            history,
            version: i64::from(version),
            build: self.build.to_owned(),
            settings: self.time_settings.label(),
            inputs: inputs.iter().map(|kind| (*kind).to_owned()).collect(),
            outputs: outputs.iter().map(|kind| (*kind).to_owned()).collect(),
            kind: kind.into(),
        };
        // A comparison can predate a restart. Establish the writer boundary
        // again before discovering the history this selection will use.
        let seed = self.needs_history(name).await?;
        if seed {
            self.writer.begin_storing_inputs(name).await?;
        }
        let keys = if kind == "keyed" && history == sinex_model::DerivationHistory::Recompute {
            self.find_keys(name, None).await?.0
        } else {
            if seed {
                self.find_keys(name, None).await?;
            }
            vec![]
        };
        let total = keys.len();
        self.writer
            .submit(
                Priority::Derived,
                Batch {
                    run: self.run_of(name)?,
                    kind: BatchKind::Derived {
                        derivation: name.to_owned(),
                        scope: DerivedScope::Select { selection, keys },
                    },
                    records: vec![],
                    archive: vec![],
                },
            )
            .await?;
        Ok(total)
    }

    /// Archive the previous outputs of every switch of this runner's
    /// derivations that selected its version and has not ended, then end it:
    /// the switch just made (`only`), or those a stopped daemon left. The
    /// outputs go in transactions of their own, so live batches are admitted
    /// between them; until the switch ends the derivation's keys wait and a
    /// per-event derivation keeps its position.
    /// Mark every key of each derivation that owes a whole-history
    /// recompute, before the first pass; once settled it finds none. A derivation this runner does not
    /// run, or whose selected version this build does not run, keeps its
    /// recompute pending: the runner that runs it, or the switch that
    /// recomputes its history, settles it.
    async fn settle_recomputes(&mut self) -> Result<()> {
        for pending in derivations::pending_recomputes(&mut self.read).await? {
            let name = pending.derivation.as_str();
            let Some(d) = self.keyed.iter().find(|d| d.name() == name) else {
                continue;
            };
            let version = i64::from(d.version_for(&self.time_settings));
            if registry::selected(&mut self.read, name)
                .await?
                .is_some_and(|selected| selected != version)
            {
                continue;
            }
            self.recompute(name, None, Some(pending.operation)).await?;
        }
        Ok(())
    }

    async fn finish_switches(&mut self, only: Option<&str>) -> Result<()> {
        for switch in derivations::selection::unfinished_switches(&mut self.read).await? {
            let name = switch.derivation.as_str();
            if only.is_some_and(|only| only != name) || !self.runs.contains_key(name) {
                continue;
            }
            let run = self.run_of(name)?;
            let outputs = derivations::selection::live_outputs_through(
                &mut self.read,
                name,
                switch.selected_at,
            )
            .await?;
            archive_outputs(
                &self.writer,
                run,
                name,
                &outputs,
                &[],
                Some(switch.operation),
                usize::MAX,
            )
            .await?;
            // A per-event pass holds this lock from reading its position
            // until its last batch commits. Ending the switch under it means
            // no batch computed from the old position commits after the
            // position is reset and moves it past the history again.
            let _lock: tokio::sync::OwnedMutexGuard<()> = self.writer.lock_derivations().await;
            let ended = !derivations::selection::unfinished_switches(&mut self.read)
                .await?
                .iter()
                .any(|unfinished| unfinished.operation == switch.operation);
            if ended {
                // Another runner of this daemon finished it meanwhile.
                continue;
            }
            self.writer
                .submit(
                    Priority::Derived,
                    Batch {
                        run,
                        kind: BatchKind::Derived {
                            derivation: name.to_owned(),
                            scope: DerivedScope::Switched {
                                operation: switch.operation,
                            },
                        },
                        records: vec![],
                        archive: vec![],
                    },
                )
                .await?;
        }
        Ok(())
    }

    async fn compare_per_event(
        &mut self,
        index: usize,
        env: &Env,
        cmp: &mut Comparison,
        pair_bytes: usize,
    ) -> Result<()> {
        let d = &self.per_event[index];
        let name = d.name();
        let inputs: Vec<String> = d.inputs_types().iter().map(|s| (*s).to_owned()).collect();
        let mut after = derivations::Cursor::default();
        loop {
            let mut snapshot = self.read.begin().await?;
            sinex_store::query::read_one_snapshot(&mut snapshot).await?;
            let derived_to = derivations::cursor(&mut snapshot, name).await?;
            let page = derivations::InputStream::Admissions
                .page(
                    &mut snapshot,
                    &inputs,
                    after,
                    EVENTS_PER_PASS,
                    sinex_store::PAGE_BYTES,
                )
                .await?;
            let behind = derivations::behind(&mut snapshot, derived_to, &page).await?;
            self.bytes.member_material = None;
            let mut pairs = Vec::new();
            let mut size = 0;
            for row in page {
                let old = derivations::children_outputs(&mut snapshot, name, row.event.id).await?;
                let bytes = self
                    .bytes
                    .load(&mut snapshot, d.reads(&row.event), &row.event)
                    .await;
                // The input page bounds event payloads only. Charge stored
                // children and external bytes too, admitting one large pair.
                size += old.iter().map(|e| payload_bytes(&e.payload)).sum::<usize>();
                if let Ok(Some(data)) = &bytes {
                    size += data.len();
                }
                after = derivations::Cursor::past(&row);
                pairs.push((row.event, bytes, old));
                if size >= pair_bytes {
                    break;
                }
            }
            snapshot.commit().await?;
            if pairs.is_empty() {
                return Ok(());
            }
            for (event, bytes, old) in pairs {
                let result = compute_event(d.as_ref(), &event, env, bytes)?;
                if let Some(outputs) = cmp.account(behind.contains(&event.id.0), result) {
                    cmp.outputs(
                        &serde_json::json!({"input": event.id}),
                        old.iter().map(comparison::event_value),
                        &outputs,
                    );
                }
            }
        }
    }
}

/// Classify reader failures identically in production and trials.
fn compute_event(
    d: &dyn AnyPerEvent,
    event: &Event,
    env: &Env,
    bytes: Result<Option<Vec<u8>>>,
) -> Result<Computation<Vec<Event>>> {
    let result = bytes.map_err(ComputationError::from).and_then(|bytes| {
        let input = Input {
            event,
            bytes: bytes.as_deref(),
        };
        off_worker(|| d.derive(input, env))
    });
    match result {
        Ok(outputs) => Ok(Computation::Outputs(outputs)),
        Err(error @ ComputationError::Unavailable(_)) => {
            let safe = ComputationError::Unavailable(error.failure_reason());
            Err(Error::from(safe).within(d.name()))
        }
        Err(error) => Ok(Computation::Refused(error.failure_reason())),
    }
}

#[derive(Default)]
struct EventBytes {
    blobs: Option<Blobs>,
    /// The material whose members the current pass is reading. Consecutive
    /// inputs usually cite members of one material; reloading its manifest
    /// and chunk list per member made a material's pass quadratic.
    member_material: Option<MemberMaterial>,
    /// How many material manifests member reads have loaded.
    material_loads: usize,
}

impl EventBytes {
    /// The stored bytes selected by the derivation for this event.
    async fn load(
        &mut self,
        read: &mut PgConnection,
        reads: Reads,
        event: &Event,
    ) -> Result<Option<Vec<u8>>> {
        match reads {
            Reads::Nothing => Ok(None),
            Reads::Material => self.material_of(read, event).await.map(Some),
            Reads::Member => self.member_of(read, event).await.map(Some),
            Reads::Blob(field) => {
                let Some(blob) = event.payload.get(field).and_then(Value::as_str) else {
                    return Ok(None);
                };
                let blobs = self.blobs.as_ref().ok_or_else(|| {
                    Error::not_configured("no content store was given to the runner")
                })?;
                if !material_bytes::blob_stored(read, blob).await? {
                    return Ok(None);
                }
                let located = blobs.locate(read, blob).await?;
                off_worker(|| blobs.read(&located))
                    .map(Some)
                    .map_err(Error::from)
            }
        }
    }

    /// The stored bytes of the material `event` cites.
    async fn material_of(&mut self, read: &mut PgConnection, event: &Event) -> Result<Vec<u8>> {
        let sinex_model::Origin::Record { location, .. } = &event.origin else {
            return Err(Error::internal("a derived event cites no material"));
        };
        let blobs = self
            .blobs
            .as_ref()
            .ok_or_else(|| Error::not_configured("no content store was given to the runner"))?;
        let blob = material_bytes::material_blob(read, location.material)
            .await?
            .ok_or_else(|| Error::not_found("its material is not stored"))?;
        let located = blobs.locate(read, &blob).await?;
        off_worker(|| blobs.read(&located)).map_err(Error::from)
    }

    /// The bytes of the material member `event`'s record starts.
    async fn member_of(&mut self, read: &mut PgConnection, event: &Event) -> Result<Vec<u8>> {
        let sinex_model::Origin::Record { location, .. } = &event.origin else {
            return Err(Error::internal("a derived event cites no material"));
        };
        let blobs = self
            .blobs
            .as_ref()
            .ok_or_else(|| Error::not_configured("no content store was given to the runner"))?;
        if self
            .member_material
            .as_ref()
            .is_none_or(|held| held.reference.id != location.material)
        {
            self.member_material = None;
            let reference = material_bytes::reference(read, location.material)
                .await?
                .ok_or_else(|| Error::not_found("its material is not stored"))?;
            let located = blobs.locate(read, &reference.blob).await?;
            self.material_loads += 1;
            self.member_material = Some(MemberMaterial { reference, located });
        }
        let held = self.member_material.as_ref().expect("loaded above");
        let start = usize::try_from(location.record_offset).map_err(Error::bad_value)?;
        let member = held
            .reference
            .manifest
            .member_at(start)
            .filter(|member| member.stream_offset == location.record_offset)
            .ok_or_else(|| Error::not_found("its record starts no member of its material"))?;
        off_worker(|| {
            use sinex_source_core::drivers::{
                dir_snapshot::Sparse, export_archive::group::MAX_INDEXED_DOCUMENT_BYTES,
            };
            use std::io::Read;
            let Some(sparse) = Sparse::at(&held.reference.manifest, start, member.length)
                .map_err(Error::bad_value)?
            else {
                return Ok(blobs.read_range(&held.located, member.stream_offset, member.length)?);
            };
            // Apply the whole-document limit before expanding holes. Read
            // packed extents directly into the one logical document buffer.
            let size = sparse.logical_size();
            if size > MAX_INDEXED_DOCUMENT_BYTES {
                return Err(Error::bad_value(format!(
                    "sparse document exceeds the {MAX_INDEXED_DOCUMENT_BYTES}-byte decoded limit"
                )));
            }
            let reader = blobs.range_reader(&held.located, member.stream_offset, member.length)?;
            let mut bytes = vec![0; usize::try_from(size).map_err(Error::bad_value)?];
            sparse.reader(reader).read_exact(&mut bytes)?;
            Ok(bytes)
        })
    }
}

/// A deterministic refusal has a publishable diagnosis and no output diff.
/// Retryable failures leave the enclosing operation through `Result`.
enum Computation<T> {
    Outputs(T),
    Refused(String),
}

/// A key the derivation cannot decode reads as having no inputs. Under a
/// key only earlier versions wrote, that retires an obsolete key shape and
/// archives its outputs. Under a key this version wrote, it is a defect: the
/// key is refused and keeps its accepted outputs.
async fn invalid_key(
    conn: &mut PgConnection,
    derivation: &dyn AnyKeyed,
    key: &Value,
    env: &Env,
) -> Result<Option<String>> {
    let Some(reason) = derivation.key_error(key) else {
        return Ok(None);
    };
    let version = derivation.version_for(&env.time_settings);
    Ok(
        derivations::key_has_live_output_of_version(conn, derivation.name(), key, version)
            .await?
            .then_some(reason),
    )
}

fn compute_key(
    derivation: &dyn AnyKeyed,
    key: &Value,
    inputs: Option<Vec<Event>>,
    env: &Env,
) -> Computation<(Vec<Event>, Option<Wait>)> {
    // No query means the key has a known empty output set.
    let computed = match inputs {
        Some(inputs) => off_worker(|| derivation.compute(key, &inputs, env)),
        None => sinex_derivations::Computed::default(),
    };
    match computed.error {
        Some(error) => Computation::Refused(error.failure_reason()),
        None => Computation::Outputs((computed.outputs, computed.wait)),
    }
}

// Equal results from different versions must keep their producer attribution.
fn hash_version(event: &mut Event, name: &str, version: u32) {
    let mut hash = blake3::Hasher::new();
    hash.update(b"sinex.derivation\0");
    hash.update(name.as_bytes());
    hash.update(&[0]);
    hash.update(&version.to_le_bytes());
    hash.update(&event.record_hash);
    event.record_hash = *hash.finalize().as_bytes();
}

/// Each derivation's rank: 0 when no derivation produces any of its inputs,
/// otherwise one more than the highest rank among those that do. A cycle
/// (which no catalog should have) stops at the catalog's size.
fn ranks(catalog: &[Derivation]) -> BTreeMap<String, u32> {
    let limit = u32::try_from(catalog.len()).unwrap_or(u32::MAX);
    let mut rank: BTreeMap<&str, u32> = catalog.iter().map(|d| (d.name.as_str(), 0)).collect();
    for _ in 0..catalog.len() {
        let mut changed = false;
        for d in catalog {
            let upstream = catalog
                .iter()
                .filter(|u| u.name != d.name && u.outputs.iter().any(|o| d.inputs.contains(o)))
                .map(|u| rank[u.name.as_str()] + 1)
                .max()
                .unwrap_or(0)
                .min(limit);
            if upstream > rank[d.name.as_str()] {
                rank.insert(d.name.as_str(), upstream);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    rank.into_iter()
        .map(|(name, r)| (name.to_owned(), r))
        .collect()
}

mod comparison;
mod counts;

mod provenance;
#[cfg(test)]
use comparison::Change;
pub(crate) use comparison::Comparison;
pub(crate) use counts::Counts;

#[cfg(test)]
mod tests;

/// Key computations serialize before reading, so a command and the
/// background runner cannot overwrite newer outputs with older inputs.
struct KeyComputation<'a> {
    read: &'a mut PgConnection,
    writer: &'a WriterHandle,
    derivation: &'a dyn AnyKeyed,
    time_settings: TimeSettings,
    run: RunId,
    counts: &'a mut Counts,
}

/// Keys computed in one input snapshot, submitted once that snapshot has
/// ended.
struct Segment {
    /// Indices into the work of the keys computed.
    computed: Vec<usize>,
    scopes: Vec<ComputedKey>,
    refused: Vec<RefusedWork>,
    records: Vec<RecordOutcome>,
    outputs: usize,
    /// Payload bytes of the outputs.
    bytes: usize,
    read: ReadMark,
    /// The commit head the snapshot saw.
    position: i64,
}

impl Segment {
    fn full(&self) -> bool {
        self.computed.len() >= KEYS_PER_BATCH
            || self.outputs >= OUTPUTS_PER_BATCH
            || self.bytes >= OUTPUT_BYTES_PER_BATCH
    }
}

/// Outputs of a per-event pass not yet submitted, and the inputs computed for
/// them.
#[derive(Default)]
struct PositionBatch {
    items: Vec<PositionInput>,
    refused: Vec<RefusedWork>,
    outputs: Vec<Event>,
    bytes: usize,
}

/// Keep true input boundaries for deterministic refusal isolation. Payloads
/// stay in one flat vector; normal batches never clone them for a retry.
struct PositionInput {
    id: uuid::Uuid,
    position: i64,
    /// None for a diagnosed refusal. An empty range is a successful input.
    outputs: Option<std::ops::Range<usize>>,
}

impl PositionInput {
    fn cursor(&self) -> derivations::Cursor {
        derivations::Cursor {
            seq: self.position,
            after: Some(self.id),
        }
    }
}

impl PositionBatch {
    fn full(&self) -> bool {
        self.outputs.len() >= OUTPUTS_PER_BATCH || self.bytes >= OUTPUT_BYTES_PER_BATCH
    }
}

/// About how many bytes `payload` takes stored: its strings, keys and a word
/// per scalar. Counted without serializing.
fn payload_bytes(payload: &Value) -> usize {
    match payload {
        Value::String(s) => s.len() + 2,
        Value::Array(items) => 2 + items.iter().map(payload_bytes).sum::<usize>(),
        Value::Object(fields) => {
            2 + fields
                .iter()
                .map(|(k, v)| k.len() + 3 + payload_bytes(v))
                .sum::<usize>()
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => 8,
    }
}

/// Run a derivation's computation or a blocking blob read off the runtime's
/// worker threads. One computation can take minutes; on a worker it would also hold the task that
/// worker runs next (the writer's, the read models'), which no other worker
/// takes over, so admission would wait for the computation.
fn off_worker<T>(compute: impl FnOnce() -> T) -> T {
    if tokio::runtime::Handle::current().runtime_flavor()
        == tokio::runtime::RuntimeFlavor::MultiThread
    {
        tokio::task::block_in_place(compute)
    } else {
        compute()
    }
}

/// Store terminal input failures through the same writer as outputs. A failed
/// write of this state cannot move its position or masquerade as success.
async fn admit_refusals(
    writer: &WriterHandle,
    name: &str,
    run: RunId,
    inputs: Vec<RefusedWork>,
    position: Option<derivations::Cursor>,
    read: ReadMark,
) -> Result<()> {
    writer
        .submit(
            Priority::Derived,
            Batch {
                run,
                kind: BatchKind::Derived {
                    derivation: name.to_owned(),
                    scope: DerivedScope::Refused {
                        inputs,
                        position: position.map(|cursor| cursor.seq),
                        after: position.and_then(|cursor| cursor.after),
                        read,
                    },
                },
                records: vec![],
                archive: vec![],
            },
        )
        .await?;
    Ok(())
}

impl KeyComputation<'_> {
    /// Compute `work` in segments of about one writer batch, each read in its
    /// own snapshot that ends before the batch goes to the writer. A snapshot
    /// held across a wait on the writer keeps its locks on event chunks; a
    /// request for an exclusive chunk lock (compression) queues behind them,
    /// and the writer's own chunk locks then queue behind that request, a
    /// wait cycle PostgreSQL cannot see because one edge is inside the daemon.
    async fn compute(&mut self, mut work: Vec<KeyWork>, env: &Env) -> Result<()> {
        let _lock: tokio::sync::OwnedMutexGuard<()> = self.writer.lock_derivations().await;
        // A command or background pass may have selected work before waiting
        // here. Another computation can diagnose it while this one is queued.
        let keys: Vec<_> = work.iter().map(|(key, _)| key.clone()).collect();
        let refused = derivations::refused_keys(self.read, self.derivation.name(), &keys).await?;
        let blocked: HashSet<_> = refused.iter().map(|row| key_identity(&row.key)).collect();
        self.counts.failed += blocked.len();
        work.retain(|(key, _)| !blocked.contains(&key_identity(key)));
        if work.is_empty() {
            return Ok(());
        }
        let mut remaining: Vec<usize> = (0..work.len()).collect();
        while !remaining.is_empty() {
            let mut snapshot = self.read.begin().await?;
            sinex_store::query::read_one_snapshot(&mut snapshot).await?;
            let segment = compute_segment(
                &mut snapshot,
                self.derivation,
                self.counts,
                &work,
                &remaining,
                env,
            )
            .await;
            let segment = match segment {
                Ok(segment) => {
                    snapshot.commit().await?;
                    segment
                }
                Err(error) => {
                    return match snapshot.rollback().await {
                        Ok(()) => Err(error),
                        Err(rollback) => Err(Error::internal(format!(
                            "{error}; rolling back the input snapshot: {rollback}"
                        ))),
                    };
                }
            };
            if segment.computed.is_empty() {
                return Err(Error::internal(format!(
                    "{}: a snapshot computed none of {} keys",
                    self.derivation.name(),
                    remaining.len()
                )));
            }
            let computed: HashSet<usize> = segment.computed.iter().copied().collect();
            remaining.retain(|index| !computed.contains(index));
            self.submit(segment, OUTPUTS_PER_BATCH, OUTPUT_BYTES_PER_BATCH)
                .await?;
        }
        Ok(())
    }

    async fn submit(
        &mut self,
        mut segment: Segment,
        max_outputs: usize,
        max_bytes: usize,
    ) -> Result<()> {
        // The snapshot stops after the first key that reaches a limit. Only its
        // final key can overflow a preceding group. Keep that key's whole output
        // set and original snapshot when it goes to a separate transaction.
        let tail = if segment.scopes.len() > 1
            && (segment.outputs > max_outputs || segment.bytes > max_bytes)
        {
            let last = segment.scopes.len() - 1;
            Some((
                segment.scopes.split_off(last),
                segment.records.split_off(last),
            ))
        } else {
            None
        };
        let Segment {
            scopes,
            refused,
            records,
            read,
            position,
            ..
        } = segment;
        if !refused.is_empty() {
            let failed = refused.len();
            let started = Instant::now();
            admit_refusals(
                self.writer,
                self.derivation.name(),
                self.run,
                refused,
                None,
                read,
            )
            .await?;
            self.counts.write += started.elapsed();
            self.counts.keys += failed;
            self.counts.failed += failed;
        }
        for (keys, records) in std::iter::once((scopes, records)).chain(tail) {
            if !keys.is_empty() {
                self.submit_keys(
                    keys,
                    records,
                    read,
                    position,
                    max_outputs.min(sinex_store::ARCHIVED_PER_TRANSACTION),
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn submit_keys(
        &mut self,
        scopes: Vec<ComputedKey>,
        mut records: Vec<RecordOutcome>,
        read: ReadMark,
        position: i64,
        replaces_at_most: usize,
    ) -> Result<()> {
        let name = self.derivation.name();
        let mut n = 0;
        for record in &mut records {
            if let RecordOutcome::Events { events, .. } = record {
                n += events.len();
                for e in events {
                    hash_version(e, name, self.derivation.version_for(&self.time_settings));
                    e.reading_order = ReadingOrder(position);
                }
            }
        }
        let keys = scopes.len();
        let t = Instant::now();
        let scope = DerivedScope::Keys {
            position,
            keys: scopes,
            read,
            replaces_at_most: Some(replaces_at_most),
        };
        let batch = Arc::new(Batch {
            run: self.run,
            kind: BatchKind::Derived {
                derivation: name.to_owned(),
                scope,
            },
            records,
            archive: vec![],
        });
        let mut failed = 0;
        let out = match self.replace(batch.clone()).await {
            Ok(out) => out,
            Err(initial) if initial.content_refusal().is_some() => {
                // The full transaction rolled back. Diagnose complete keys,
                // never individual outputs of a key. Ordinary batches retain
                // one write and do not clone their payloads for this path.
                let BatchKind::Derived {
                    scope: DerivedScope::Keys { keys, .. },
                    ..
                } = &batch.kind
                else {
                    unreachable!()
                };
                let mut out = sinex_store::Outcome::default();
                for (key, record) in keys.iter().zip(&batch.records) {
                    if keys.len() == 1 {
                        admit_refusals(
                            self.writer,
                            name,
                            self.run,
                            vec![RefusedWork {
                                input: RefusedInput::Key(key.key.clone()),
                                input_seq: position,
                                reason: initial
                                    .content_refusal()
                                    .expect("data refusal has a diagnosis"),
                            }],
                            None,
                            read,
                        )
                        .await?;
                        failed += 1;
                        break;
                    }
                    let unit = Batch {
                        run: self.run,
                        kind: BatchKind::Derived {
                            derivation: name.to_owned(),
                            scope: DerivedScope::Keys {
                                position,
                                keys: vec![key.clone()],
                                read,
                                replaces_at_most: Some(replaces_at_most),
                            },
                        },
                        records: vec![record.clone()],
                        archive: vec![],
                    };
                    match self.replace(Arc::new(unit)).await {
                        Ok(admitted) => out += &admitted,
                        Err(error) if error.content_refusal().is_some() => {
                            admit_refusals(
                                self.writer,
                                name,
                                self.run,
                                vec![RefusedWork {
                                    input: RefusedInput::Key(key.key.clone()),
                                    input_seq: position,
                                    reason: error
                                        .content_refusal()
                                        .expect("data refusal has a diagnosis"),
                                }],
                                None,
                                read,
                            )
                            .await?;
                            failed += 1;
                        }
                        Err(error) => return Err(Error::from(error).within(name)),
                    }
                }
                out
            }
            Err(error) => return Err(Error::from(error).within(name)),
        };
        self.counts.keys += keys;
        self.counts.written(n, failed, &out, t.elapsed());
        Ok(())
    }

    /// Admit a batch of complete keys. A batch that would archive more
    /// previous outputs than one transaction may is refused with their
    /// identities; they are archived in transactions of their own, with live
    /// batches admitted between them, and the batch is submitted again. Its
    /// keys stay dirty until it commits, so an interruption computes them
    /// again.
    async fn replace(&self, batch: Arc<Batch>) -> Result<sinex_store::Outcome, WriteError> {
        loop {
            let outputs = match self.writer.submit(Priority::Derived, batch.clone()).await {
                Err(WriteError::ArchiveFirst(outputs)) => outputs,
                answer => return answer,
            };
            let BatchKind::Derived {
                derivation,
                scope:
                    DerivedScope::Keys {
                        keys,
                        replaces_at_most,
                        ..
                    },
            } = &batch.kind
            else {
                unreachable!("only a batch of keys is told to archive first")
            };
            let replacing: Vec<_> = keys
                .iter()
                .map(|key| (key.key.clone(), key.dirty_seq))
                .collect();
            archive_outputs(
                self.writer,
                batch.run,
                derivation,
                &outputs,
                &replacing,
                None,
                replaces_at_most.unwrap_or(usize::MAX),
            )
            .await?;
        }
    }
}

/// Archive `outputs` of `derivation` in transactions of their own, at most
/// `most` in each. The first takes [`FIRST_ARCHIVED`]; each later one is
/// sized by how long the last held the writer, so a live batch waits behind
/// one bounded transaction however many outputs there are.
async fn archive_outputs(
    writer: &WriterHandle,
    run: RunId,
    derivation: &str,
    outputs: &[uuid::Uuid],
    replacing: &[(Value, i64)],
    switch: Option<uuid::Uuid>,
    most: usize,
) -> Result<(), WriteError> {
    let most = most.max(1);
    let mut size = FIRST_ARCHIVED.min(most);
    let mut rest = outputs;
    while !rest.is_empty() {
        let (part, later) = rest.split_at(size.min(rest.len()));
        rest = later;
        let archived = writer
            .submit(
                Priority::Derived,
                Batch {
                    run,
                    kind: BatchKind::Derived {
                        derivation: derivation.to_owned(),
                        scope: DerivedScope::Archive {
                            outputs: part.to_vec(),
                            replacing: replacing.to_vec(),
                            switch,
                        },
                    },
                    records: vec![],
                    archive: vec![],
                },
            )
            .await?;
        if let Some(held) = archived.timings.get("service") {
            size = crate::writer::next_bulk_size(size, *held).min(most);
        }
    }
    Ok(())
}

/// Read and compute the `remaining` keys of `work` in the snapshot `conn` is
/// in, until about one writer batch is ready. Keys whose rows are complete are
/// computed as their pages arrive; reading stops after the key that fills the
/// batch, and keys not computed are read again in the next snapshot.
/// What one key read: its inputs, the spans the reads covered, and when a
/// read the clock cut short next returns more.
#[derive(Default)]
struct KeyInputs {
    events: Vec<Event>,
    reads: Vec<sinex_model::derivation::Read>,
    refresh_at: Option<Timestamp>,
}

impl From<derivations::Resolved> for KeyInputs {
    fn from(read: derivations::Resolved) -> Self {
        Self {
            events: read.inputs.into_iter().map(|c| c.event).collect(),
            reads: read.reads,
            refresh_at: read.refresh_at,
        }
    }
}

/// Keep the same event order and identity as one broad read, including
/// when a supporting event is also returned as context.
async fn window_inputs(
    conn: &mut PgConnection,
    derivation: &dyn AnyKeyed,
    key: &Value,
    env: &Env,
    read: derivations::Resolved,
) -> Result<KeyInputs> {
    let Some(context) = derivation.context() else {
        return Ok(read.into());
    };
    let order: Vec<_> = read.inputs.iter().map(|row| row.commit_seq).collect();
    let mut inputs = KeyInputs::from(read);
    let queries = context(key, &inputs.events, env);
    if queries.is_empty() {
        return Ok(inputs);
    }
    let mut rows: Vec<_> = inputs.events.into_iter().zip(order).collect();
    for query in queries {
        let extra = derivations::read_window(conn, &query).await?;
        inputs.reads.extend(extra.reads);
        inputs.refresh_at = inputs.refresh_at.into_iter().chain(extra.refresh_at).min();
        rows.extend(
            extra
                .inputs
                .into_iter()
                .map(|row| (row.event, row.commit_seq)),
        );
    }
    rows.sort_unstable_by_key(|(event, seq)| (event.ts_orig.at, *seq));
    rows.dedup_by_key(|(event, _)| event.id);
    inputs.events = rows.into_iter().map(|(event, _)| event).collect();
    Ok(inputs)
}

async fn input_environment<'a>(
    conn: &mut PgConnection,
    derivation: &dyn AnyKeyed,
    env: &'a Env,
) -> Result<std::borrow::Cow<'a, Env>> {
    let names = derivation.inputs_types();
    if names
        .iter()
        .all(|name| sinex_model::event_types::find(name).is_some())
    {
        return Ok(std::borrow::Cow::Borrowed(env));
    }
    let mut resolved = env.clone();
    resolved.outside_classes = sinex_schema::kinds::outside_classes(conn, names).await?;
    Ok(std::borrow::Cow::Owned(resolved))
}

async fn compute_segment(
    conn: &mut PgConnection,
    derivation: &dyn AnyKeyed,
    counts: &mut Counts,
    work: &[KeyWork],
    remaining: &[usize],
    env: &Env,
) -> Result<Segment> {
    let env = &*input_environment(conn, derivation, env).await?;
    let mut segment = Segment {
        computed: Vec::new(),
        scopes: Vec::new(),
        refused: Vec::new(),
        records: Vec::new(),
        outputs: 0,
        bytes: 0,
        read: sinex_store::admission::read_mark(&mut *conn).await?,
        position: derivations::head(&mut *conn).await?,
    };
    // Keys with exact inputs or no query first; the rest are read page by
    // page.
    let mut windows = Vec::new();
    let mut window_keys: Vec<usize> = Vec::new();
    let mut stored: Vec<usize> = Vec::new();
    for &index in remaining {
        let key = &work[index].0;
        if derivation.stores_inputs(key) {
            stored.push(index);
            continue;
        }
        if let Some(q) = derivation.inputs(key, env) {
            windows.push(q);
            window_keys.push(index);
            continue;
        }
        compute_one(
            conn,
            derivation,
            counts,
            &mut segment,
            work,
            index,
            None,
            env,
        )
        .await?;
        if segment.full() {
            return Ok(segment);
        }
    }
    // Keys read by their stored inputs: one list read and one event read
    // for each group of keys.
    for group in stored.chunks(KEYS_PER_BATCH) {
        let keys: Vec<&Value> = group.iter().map(|&index| &work[index].0).collect();
        let t = Instant::now();
        let inputs = stored_inputs(&mut *conn, derivation, &keys, env).await?;
        counts.read += t.elapsed();
        for (&index, inputs) in group.iter().zip(inputs) {
            compute_one(
                conn,
                derivation,
                counts,
                &mut segment,
                work,
                index,
                Some(inputs),
                env,
            )
            .await?;
            if segment.full() {
                return Ok(segment);
            }
        }
    }
    let mut reader = derivations::Windows::new(windows, ROWS_PER_PAGE, sinex_store::PAGE_BYTES);
    loop {
        let t = Instant::now();
        let next = reader.next(&mut *conn).await?;
        counts.read += t.elapsed();
        let Some(done) = next else { break };
        for (window, read) in done {
            let t = Instant::now();
            let inputs =
                window_inputs(conn, derivation, &work[window_keys[window]].0, env, read).await?;
            counts.read += t.elapsed();
            compute_one(
                conn,
                derivation,
                counts,
                &mut segment,
                work,
                window_keys[window],
                Some(inputs),
                env,
            )
            .await?;
            if segment.full() {
                return Ok(segment);
            }
        }
    }
    Ok(segment)
}

/// Compute one key from its inputs (`None` when it has no query) and add it
/// to the segment.
#[allow(clippy::too_many_arguments)]
async fn compute_one(
    conn: &mut PgConnection,
    derivation: &dyn AnyKeyed,
    counts: &mut Counts,
    segment: &mut Segment,
    work: &[KeyWork],
    index: usize,
    inputs: Option<KeyInputs>,
    env: &Env,
) -> Result<()> {
    let (key, dirty_seq) = &work[index];
    let (inputs, reads, refresh_at) = match inputs {
        Some(read) => (Some(read.events), read.reads, read.refresh_at),
        None => (None, Vec::new(), None),
    };
    let invalid = match inputs {
        None => invalid_key(conn, derivation, key, env).await?,
        Some(_) => None,
    };
    counts.inputs += inputs.as_ref().map_or(0, Vec::len);
    let t = Instant::now();
    let mut result = match invalid {
        Some(reason) => Computation::Refused(reason),
        None => compute_key(derivation, key, inputs, env),
    };
    if let Computation::Outputs((events, _)) = &mut result
        && provenance::stamps(derivation.name())
        && !events.is_empty()
    {
        let prior = derivations::key_output_values(conn, derivation.name(), key).await?;
        provenance::stamp(conn, &prior, segment.position, events).await?;
    }
    counts.compute += t.elapsed();
    segment.computed.push(index);
    match result {
        Computation::Refused(reason) => segment.refused.push(RefusedWork {
            input: RefusedInput::Key(key.clone()),
            input_seq: segment.position,
            reason,
        }),
        Computation::Outputs((events, mut wait)) => {
            // A read the clock cut short changes once the clock passes a
            // stored event: the key stays pending until then.
            if let Some(at) = refresh_at {
                wait.get_or_insert_with(Default::default).schedule(at);
            }
            segment.outputs += events.len();
            segment.bytes += events
                .iter()
                .map(|e| payload_bytes(&e.payload))
                .sum::<usize>();
            segment.scopes.push(ComputedKey {
                key: key.clone(),
                dirty_seq: *dirty_seq,
                wait,
                reads,
            });
            segment.records.push(RecordOutcome::Events {
                location: None,
                events,
            });
        }
    }
    Ok(())
}

/// Compute requested keys with the background runner's batching and ordering.
/// Commands wait for their outputs before returning reads.
pub(crate) async fn compute_now(
    conn: &mut PgConnection,
    writer: &WriterHandle,
    derivation: &dyn AnyKeyed,
    mut keys: Vec<Value>,
    host: &str,
    time_settings: TimeSettings,
) -> Result<Counts> {
    let available = Derivation {
        name: derivation.name().to_owned(),
        kind: "keyed",
        version: i64::from(derivation.version_for(&time_settings)),
        inputs: derivation
            .inputs_types()
            .iter()
            .map(|kind| (*kind).to_owned())
            .collect(),
        outputs: derivation
            .output_types()
            .iter()
            .map(|kind| (*kind).to_owned())
            .collect(),
    };
    crate::request_deadline::finish_read(conn).await?;
    registry::register_derivation(conn, &available).await?;
    // While another version is selected, this one computes only the keys
    // that are already dirty; the switch recomputes the rest.
    if registry::selected(conn, derivation.name()).await? != Some(available.version) {
        let mut dirty = Vec::new();
        for key in keys {
            if sinex_store::query::key_dirty(conn, derivation.name(), &key).await? {
                dirty.push(key);
            }
        }
        if dirty.is_empty() {
            return Err(Error::conflict(
                "producer history changed; compare and switch before recomputing unchanged keys",
            ));
        }
        keys = dirty;
    }
    let refused = derivations::refused_keys(conn, derivation.name(), &keys).await?;
    let blocked: HashSet<_> = refused.iter().map(|row| key_identity(&row.key)).collect();
    keys.retain(|key| !blocked.contains(&key_identity(key)));
    if keys.is_empty() && !refused.is_empty() {
        return Err(Error::refused(format!(
            "{}: {}; change its inputs or request an explicit recompute",
            derivation.name(),
            refused[0].reason
        )));
    }
    let version = available.version.to_string();
    let manifest = runs::Manifest {
        name: derivation.name(),
        kind: "derivation",
        version: &version,
        build: crate::build_identity::current()?,
        emits: derivation.output_types(),
    };
    let run = runs::start(conn, &manifest, host).await?;
    let result: Result<Counts> = async {
        let env = Env::at(Timestamp::now(), time_settings);
        let mut counts = Counts::default();
        let head = derivations::head(conn).await?;
        let work = keys.into_iter().map(|key| (key, head)).collect();
        KeyComputation {
            read: conn,
            writer,
            derivation,
            time_settings: env.time_settings.clone(),
            run,
            counts: &mut counts,
        }
        .compute(work, &env)
        .await?;
        Ok(counts)
    }
    .await;
    let ended = runs::end(conn, run).await.map_err(Error::from);
    let counts = result?;
    ended?;
    if counts.failed > 0 || !refused.is_empty() {
        return Err(Error::refused(format!(
            "{}: {} selected keys refused; other keys completed; see status",
            derivation.name(),
            counts.failed + refused.len()
        )));
    }
    Ok(counts)
}

/// The inputs of keys read by their stored lists, in the order of `keys`:
/// each key's live stored events and what its query adds, by `ts_orig` then
/// commit order.
// PostgreSQL jsonb can reorder fields in a key the derivation serialized.
fn key_identity(key: &Value) -> Vec<u8> {
    canonical_json::canonical_json(key).expect("JSON key serializes")
}

async fn stored_inputs(
    conn: &mut PgConnection,
    derivation: &dyn AnyKeyed,
    keys: &[&Value],
    env: &Env,
) -> Result<Vec<KeyInputs>> {
    let owned: Vec<Value> = keys.iter().map(|key| (*key).clone()).collect();
    let listed = derivations::stored_inputs(conn, derivation.name(), &owned).await?;
    let mut ids_of: std::collections::HashMap<Vec<u8>, Vec<uuid::Uuid>> =
        std::collections::HashMap::new();
    for (key, event) in &listed {
        ids_of.entry(key_identity(key)).or_default().push(*event);
    }
    let ids = listed
        .iter()
        .map(|(_, event)| sinex_model::EventId(*event))
        .collect();
    let mut live = std::collections::HashMap::new();
    let mut reader = derivations::ListedInputs::new(ids, ROWS_PER_PAGE, sinex_store::PAGE_BYTES)?;
    while let Some(page) = reader.next(conn).await? {
        for row in page {
            live.insert(row.event.id.0, row);
        }
    }
    let mut inputs = Vec::with_capacity(keys.len());
    // Keys of one group often add the same query (the boot records of one
    // host): it is read once.
    let mut added: std::collections::HashMap<InputQuery, derivations::Resolved> =
        std::collections::HashMap::new();
    for key in keys {
        let mut rows: Vec<derivations::Committed> = ids_of
            .get(&key_identity(key))
            .into_iter()
            .flatten()
            .filter_map(|id| live.get(id).cloned())
            .collect();
        let mut read = KeyInputs::default();
        // A stored range spans the key's own stored inputs; with none, the
        // key has nothing for its query to add to.
        let query = derivation.inputs(key, env).and_then(|mut query| {
            if query.range == InputRange::Stored {
                let times = rows.iter().filter_map(|row| row.event.ts_orig.at);
                let (start, last) = (times.clone().min()?, times.max()?);
                query.range = InputRange::Window {
                    start,
                    end: Timestamp::from_unix_ns(last.unix_ns() + 1).unwrap_or(last),
                };
            }
            Some(query)
        });
        if let Some(query) = query {
            let resolved = match added.entry(query) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let resolved = derivations::read_window(conn, entry.key()).await?;
                    entry.insert(resolved)
                }
            };
            let listed: HashSet<_> = rows.iter().map(|row| row.event.id).collect();
            rows.extend(
                resolved
                    .inputs
                    .iter()
                    .filter(|row| !listed.contains(&row.event.id))
                    .cloned(),
            );
            read.reads = resolved.reads.clone();
            read.refresh_at = resolved.refresh_at;
        }
        rows.sort_by_key(|row| (row.event.ts_orig.at, row.commit_seq));
        read.events = rows.into_iter().map(|row| row.event).collect();
        inputs.push(read);
    }
    Ok(inputs)
}
