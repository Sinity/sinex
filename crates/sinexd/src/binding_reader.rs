//! A binding owns its parser and cursor; bindings of the same stored file share one pass over it.
use crate::material_access::Sink;
use crate::stage::{self, Totals};
use crate::writer::WriterHandle;
use crate::{Error, Result};
use serde_json::Value;
use sinex_model::{Class, RunId};
use sinex_source_core::registry::{Intake, Shape};
use sinex_source_core::shared_pass::SharedReadStart;
use sinex_source_core::{Binding, InputFormat, Reader, Source, drivers};
use sinex_store::{Blobs, positions};
use sqlx::PgConnection;
use std::sync::Arc;
use tokio::sync::watch;

pub(crate) mod polled;
use polled::PolledReader;
enum Reading {
    Polled(PolledReader),
    Shared(Box<dyn sinex_source_core::shared_pass::SharedPass>),
}
pub(crate) struct BindingReader {
    pub binding: Binding,
    pub source: Arc<dyn Source>,
    reading: Reading,
    remembered: bool,
    /// Configuration bytes at first sight. The remote round must save a
    /// provider position before polling this newly found binding.
    pub(crate) pending_provider: Option<u64>,
    history_minimum_class: Class,
    /// An append-only file's facts when a poll last read it to its end: while
    /// they hold, nothing was appended and the poll is skipped.
    facts_at_end: Option<sinex_model::ObservationFacts>,
    /// For a binding a stage reads: the stage and what the binding's
    /// committed batches have accounted for so far.
    pub committed: Option<stage::Committed>,
    /// Readings per admission batch, when a stage asked for its own size.
    pub batch_events: Option<u64>,
}
impl BindingReader {
    pub(crate) fn new(kind: &InputFormat, binding: Binding) -> Result<Self> {
        Self::reading_from(kind, binding, None, None)
    }

    pub(crate) fn reading_from(
        kind: &InputFormat,
        mut binding: Binding,
        stage: Option<sinex_source_core::input::InputAccess>,
        export: Option<Arc<drivers::sqlite_rows::DatabaseExport>>,
    ) -> Result<Self> {
        if let Some(inputs) = &stage {
            binding.settings.inputs = inputs.clone();
        }
        let reader = kind
            .reader
            .ok_or_else(|| Error::internal(format!("{} is not read by a driver", kind.name)))?;
        let mut reading =
            reader(sinex_model::Timestamp::now, &binding).map_err(Error::bad_value)?;
        if let Some(inputs) = stage
            && let sinex_source_core::Reading::Polled(reader) = &mut reading
        {
            reader.stage_from(inputs).map_err(Error::bad_request)?;
            if let Some(export) = export {
                reader.stage_database(export).map_err(Error::bad_request)?;
            }
        }
        Self::with_reading(kind, binding, reading)
    }

    pub(crate) fn with_reading(
        _kind: &InputFormat,
        binding: Binding,
        reading: sinex_source_core::Reading,
    ) -> Result<Self> {
        Ok(Self {
            source: sinex_sources::sources::source_for(&binding)
                .map_err(Error::bad_value)?
                .into(),
            reading: match reading {
                sinex_source_core::Reading::Polled(reader) => {
                    Reading::Polled(PolledReader::new(reader))
                }
                sinex_source_core::Reading::Shared(pass) => Reading::Shared(pass),
            },
            binding,
            remembered: false,
            pending_provider: None,
            history_minimum_class: Class::Open,
            facts_at_end: None,
            committed: None,
            batch_events: None,
        })
    }
}

impl BindingReader {
    /// The cursor after the bytes this binding's input holds now, from which
    /// only later records are read; `None` when its format cannot make that
    /// cut, including every binding read in a shared pass.
    pub(crate) async fn follow_from(&self) -> Result<Option<Value>> {
        match &self.reading {
            Reading::Polled(reader) => reader.follow_from().await,
            Reading::Shared(_) => Ok(None),
        }
    }

    pub(crate) fn provider_history(&self) -> bool {
        matches!(&self.reading, Reading::Polled(reader) if reader.provider_history)
    }

    pub(crate) fn reads_spool(&self) -> bool {
        matches!(&self.reading, Reading::Polled(reader) if reader.spool().is_some())
    }

    pub(crate) fn shared(&self) -> bool {
        matches!(self.reading, Reading::Shared(_))
    }

    /// A scheduling hint only. The actual poll must still take fresh facts.
    pub(crate) fn append_mtime(&self) -> Option<i128> {
        match &self.reading {
            Reading::Polled(reader) => reader.append_file_facts()?.mtime_ns,
            Reading::Shared(_) => None,
        }
    }

    /// Whether reading this binding waits for a service on the network.
    pub(crate) fn remote(&self) -> bool {
        matches!(&self.reading, Reading::Polled(reader) if reader.remote)
    }

    /// Where this binding starts while it has no committed position.
    pub(crate) fn start(&self) -> Option<&Value> {
        match &self.reading {
            Reading::Polled(reader) => reader.start.as_ref(),
            Reading::Shared(_) => None,
        }
    }

    /// Start after the history the input held when first seen.
    pub(crate) fn start_from(&mut self, cursor: Option<Value>) {
        if let Reading::Polled(reader) = &mut self.reading {
            reader.start = cursor;
        }
    }
}

/// Drain explicitly requested bindings, with one run per source/version/host.
pub(crate) async fn once(
    conn: &mut PgConnection,
    blobs: &Blobs,
    writer: &WriterHandle,
    mut readers: Vec<BindingReader>,
) -> Result<Totals> {
    let (_stop, stop) = watch::channel(false);
    let mut rounds = Rounds::default();
    let results = read(
        conn,
        blobs,
        writer,
        &Sink(blobs.clone()),
        &mut readers,
        &mut rounds,
        stop,
        Access {
            recipient: writer.class_recipient.as_deref(),
            unlock: None,
        },
        stage::ReadMode::ToEnd,
        &mut |_, _| {},
    )
    .await;
    rounds.end(conn).await?;
    let mut totals = Totals::default();
    for (_, result) in results {
        totals.add(result?);
    }
    Ok(totals)
}

use crate::material_access::Access;

pub(crate) mod coverage;
mod shared;
use shared::{SharedFileRead, read_shared};

/// A source run's identity: source, parser version and host.
type RunKey = (String, u32, String);

/// What reading keeps from one round to the next: one open run per source,
/// parser version and host for as long as its bindings are read, and the
/// coverage admitted so far.
#[derive(Default)]
pub(crate) struct Rounds {
    runs: std::collections::BTreeMap<RunKey, RunId>,
    pub(crate) coverage: coverage::Coverage,
}

impl Rounds {
    /// Rounds that continue from the coverage stored for `host`.
    pub(crate) async fn resume(conn: &mut PgConnection, host: &str) -> Result<Self> {
        Ok(Self {
            runs: std::collections::BTreeMap::new(),
            coverage: coverage::Coverage::stored(conn, host).await?,
        })
    }

    /// End every run these rounds started.
    pub(crate) async fn end(self, conn: &mut PgConnection) -> Result<()> {
        for ((source, _, host), run) in self.runs {
            sinex_store::runs::end(conn, run).await.map_err(|error| {
                Error::internal(format!("ending the {source} run on {host}: {error}"))
            })?;
        }
        self.coverage.end(conn).await
    }
}

/// Whether a read says anything about its input. One that held off or was
/// stopped for a shutdown does not: the outcome on record, a failure
/// included, is still the latest one.
pub(crate) fn established(result: &Result<Totals>) -> bool {
    match result {
        Ok(totals) => !totals.held,
        Err(error) => !error.cancelled(),
    }
}

/// Each binding's outcome as it is read: its source and result, kept for the
/// caller, and handed at once to `report` with the binding's name.
struct Results<'a> {
    coverage: &'a mut coverage::Coverage,
    started_at: sinex_model::Timestamp,
    list: Vec<(String, Result<Totals>)>,
    report: &'a mut (dyn FnMut(&str, &Result<Totals>) + Send),
}

impl Results<'_> {
    fn add(&mut self, reader: &BindingReader, run: Option<RunId>, result: Result<Totals>) {
        let binding = &reader.binding;
        (self.report)(&binding.name, &result);
        if established(&result) {
            let mut observation = coverage::outcome(binding, self.started_at, &result);
            observation.observed_run = run;
            // An unchanged provider read proves contact. An empty spool
            // only proves the reader can reach the spool, not its producer.
            let spec = reader.source.spec();
            use sinex_source_core::registry::Shape;
            let refresh = match spec.intake.shape() {
                Some(Shape::LiveStream | Shape::Media) => spec.expect.every(),
                _ => spec.expect.every().or_else(|| spec.expect.silent_after()),
            };
            self.coverage.observe(observation, refresh);
        }
        self.list.push((binding.source.clone(), result));
    }

    async fn flush(
        &mut self,
        conn: &mut PgConnection,
        blobs: &Blobs,
        writer: &WriterHandle,
        access: Access<'_>,
    ) {
        self.coverage
            .flush(conn, blobs, writer, access, &mut self.list)
            .await;
    }
}

/// Read independent bindings, reporting each error without preventing other
/// bindings. `report` sees each binding's outcome as soon as it is known, so a
/// round that takes hours does not hide its failures until it ends. Runs and
/// coverage carry over in `rounds`; ending them is the caller's.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read(
    conn: &mut PgConnection,
    blobs: &Blobs,
    writer: &WriterHandle,
    sink: &Sink,
    readers: &mut [BindingReader],
    rounds: &mut Rounds,
    stop: watch::Receiver<bool>,
    access: Access<'_>,
    mode: stage::ReadMode,
    report: &mut (dyn FnMut(&str, &Result<Totals>) + Send),
) -> Vec<(String, Result<Totals>)> {
    let Rounds {
        runs: source_runs,
        coverage,
    } = rounds;
    let mut results = Results {
        coverage,
        started_at: sinex_model::Timestamp::now(),
        list: Vec::new(),
        report,
    };
    let mut binding_runs = Vec::new();
    for binding in readers.iter() {
        let spec = binding.source.spec();
        let key = (
            spec.name.to_owned(),
            spec.parser_version,
            binding.binding.settings.host.clone(),
        );
        let run = if let Some(run) = source_runs.get(&key) {
            Ok(*run)
        } else {
            let version = spec.parser_version.to_string();
            match crate::build_identity::current() {
                Ok(build) => {
                    let mut emits = spec.event_types.to_vec();
                    emits.extend(
                        sinex_sources::sources::specs()
                            .into_iter()
                            .filter(|other| {
                                other.name == spec.name
                                    && other.parser_version == spec.parser_version
                            })
                            .flat_map(|other| other.event_types.iter().copied()),
                    );
                    if spec.intake == Intake::Input(Shape::AppendFile) {
                        // The reader's own, when another file takes the path.
                        emits.push("capture.gap");
                    }
                    emits.sort_unstable();
                    emits.dedup();
                    sinex_store::runs::start(
                        conn,
                        &sinex_store::runs::Manifest {
                            name: spec.name,
                            kind: "source",
                            version: &version,
                            build,
                            emits: &emits,
                        },
                        &binding.binding.settings.host,
                    )
                    .await
                    .map_err(Error::from)
                }
                Err(error) => Err(error),
            }
        };
        if let Ok(run) = run {
            source_runs.insert(key, run);
        }
        binding_runs.push(run.map_err(Error::failure));
    }
    let mut passes: Vec<SharedFileRead> = Vec::new();
    for (index, b) in readers.iter_mut().enumerate() {
        results.flush(conn, blobs, writer, access).await;
        results.started_at = sinex_model::Timestamp::now();
        let run = match &binding_runs[index] {
            Ok(run) => *run,
            Err(error) => {
                results.add(
                    b,
                    None,
                    Err(Error::from(error.clone()).within("source run")),
                );
                continue;
            }
        };
        let init = async {
            if !b.remembered {
                // Check an inherited head before recording today's settings:
                // the previous binding is part of the proof.
                if let Reading::Polled(reader) = &b.reading
                    && let Some(input) = reader.line_input()
                    && let Some((cursor, _)) = positions::load(conn, &b.binding.name).await?
                    && !cursor.is_null()
                {
                    // A decoding diagnostic can contain private cursor values.
                    let Ok(state) =
                        serde_json::from_value::<drivers::live_stream::Cursor>(cursor.clone())
                    else {
                        return Err(Error::internal("invalid line spool position"));
                    };
                    if let Some(material) = state.last_material
                        && sinex_store::bindings::material_parser(conn, &b.binding.name, material)
                            .await?
                            .is_none()
                    {
                        let row = sinex_store::bindings::load(conn, &b.binding.name)
                            .await?
                            .ok_or_else(|| Error::internal("missing saved line spool binding"))?;
                        crate::ingress::recorded::verify_spool_head(
                            conn,
                            &writer.producer_grants,
                            &b.binding,
                            &input,
                            &cursor,
                            material,
                            &row,
                        )
                        .await?;
                    }
                }
                stage::record(conn, &b.binding).await?;
                restore(conn, blobs, b, access, &stop).await?;
                b.remembered = true;
            }
            Ok::<_, Error>(())
        }
        .await;
        if let Err(e) = init {
            results.add(b, Some(run), Err(e));
            continue;
        }
        if let Reading::Shared(pass) = &mut b.reading {
            let choice = async {
                pass.refresh()?;
                // A converted pass reads its private output. The original
                // acquisition is always opened under the binding's own roots.
                let inputs = if pass.acquisition().is_some() {
                    sinex_source_core::input::InputAccess::within(vec![pass.path().to_owned()])
                } else {
                    b.binding.settings.inputs.clone()
                };
                let facts = inputs.facts(sinex_model::Timestamp::now, pass.path())?;
                let cursor = positions::load(conn, &b.binding.name)
                    .await?
                    .map(|(cursor, _)| cursor)
                    .unwrap_or(Value::Null);
                let minimum_class =
                    sinex_store::privacy::load(conn, std::iter::once(b.source.spec().name))
                        .await?
                        .minimum_classes
                        .get(b.source.spec().name)
                        .copied()
                        .unwrap_or_default();
                let class = b.source.spec().class.max(minimum_class);
                let resume = pass.resume(&cursor, &facts, class)?;
                let export_order = b
                    .binding
                    .settings
                    .export_order()
                    .map_err(Error::bad_value)?;
                Ok::<_, Error>((resume, facts, class, export_order, inputs))
            }
            .await;
            match choice {
                Ok((SharedReadStart::Read(stored), facts, class, export_order, inputs)) => {
                    // Host and effective class are the acquisition/privacy context. File
                    // identity facts permit aliases without conflating configured input identities.
                    let compatible = passes.iter_mut().find(|g| {
                        g.inputs == inputs
                            && g.class == class
                            && class != Class::Sealed
                            && drivers::same_file(&g.facts, &facts)
                            && g.host == b.binding.settings.host
                            && g.export_order == export_order
                    });
                    if let Some(group) = compatible {
                        group.indices.push(index);
                        group.stored = group.stored.take().or(stored);
                    } else {
                        passes.push(SharedFileRead {
                            inputs,
                            indices: vec![index],
                            stored,
                            facts,
                            class,
                            host: b.binding.settings.host.clone(),
                            export_order,
                        });
                    }
                }
                Ok((SharedReadStart::Finished, ..)) => {
                    results.add(b, Some(run), Ok(Totals::default()))
                }
                Err(e) => results.add(
                    b,
                    Some(run),
                    Err(Error::internal(format!("{}: {e}", b.binding.name))),
                ),
            }
        } else if let Reading::Polled(reader) = &mut b.reading {
            // Taken before the poll, so bytes appended during it change them.
            let facts = reader.append_file_facts();
            if let (Some(now), Some(then)) = (&facts, &b.facts_at_end)
                && drivers::same_file(now, then)
            {
                results.add(b, Some(run), Ok(Totals::default()));
                continue;
            }
            let result = stage::drive(
                conn,
                writer,
                run,
                b.source.clone(),
                &b.binding.name,
                &b.binding.settings.host,
                sink,
                access,
                b.history_minimum_class,
                reader,
                stop.clone(),
                b.committed.clone(),
                b.batch_events,
                mode,
            )
            .await;
            let mut exhausted = false;
            let result = match result {
                Ok((totals, ended)) => {
                    exhausted = ended;
                    // A backup keeps its saved cursor and stored spools
                    // together until the local copy is complete.
                    let publication = writer.source_publication();
                    let _publication: tokio::sync::OwnedRwLockReadGuard<()> =
                        publication.enter().await;
                    match positions::load(conn, &b.binding.name).await {
                        Ok(Some((cursor, _))) => reader
                            .committed(&cursor)
                            .map(|_| totals)
                            .map_err(Error::from),
                        Ok(None) => Ok(totals),
                        Err(e) => Err(e.into()),
                    }
                }
                Err(e) => Err(e),
            };
            b.facts_at_end = if result.is_ok() && exhausted {
                facts
            } else {
                None
            };
            results.add(b, Some(run), result);
        }
    }
    results.flush(conn, blobs, writer, access).await;
    for pass in passes {
        results.flush(conn, blobs, writer, access).await;
        results.started_at = sinex_model::Timestamp::now();
        let outcome = read_shared(
            conn,
            blobs,
            writer,
            &binding_runs,
            readers,
            &pass,
            stop.clone(),
            access,
        )
        .await;
        match outcome {
            Ok(per_route) => {
                for (&i, r) in pass.indices.iter().zip(per_route) {
                    results.add(
                        &readers[i],
                        binding_runs[i].as_ref().ok().copied(),
                        r.map_err(Error::from),
                    );
                }
            }
            Err(e) => {
                for &i in &pass.indices {
                    let failed = Err(Error::internal(format!("{}: {e}", readers[i].binding.name)));
                    results.add(&readers[i], binding_runs[i].as_ref().ok().copied(), failed);
                }
            }
        }
    }
    results.flush(conn, blobs, writer, access).await;
    results.list
}
/// Offer a polled reader the stored history it rebuilds its memory from. A
/// sealed part raises the binding's class to sealed. A binding read in a
/// shared pass resumes from its cursor alone.
async fn restore(
    conn: &mut PgConnection,
    blobs: &Blobs,
    b: &mut BindingReader,
    access: Access<'_>,
    stop: &watch::Receiver<bool>,
) -> Result<()> {
    let Reading::Polled(reader) = &mut b.reading else {
        return Ok(());
    };
    let minimum_class = restore_reader(
        conn,
        blobs,
        reader.as_mut(),
        &b.binding.name,
        access.unlock,
        stop,
    )
    .await?;
    b.history_minimum_class = b.history_minimum_class.max(minimum_class);
    Ok(())
}

/// How many parts one query of a restart's history reads.
const PARTS_PER_QUERY: i32 = 256;

/// Offer `reader` the committed cursor's material and the parts before it,
/// newest first, until it has what it needs or the walk reaches the part its
/// saved memory was written at; then the saved memory. Pages end at that part
/// before loading older manifests. A reader needing older original locations
/// continues from the part before it. Returns
/// the minimum privacy class of the restored history.
pub(crate) async fn restore_reader(
    conn: &mut PgConnection,
    blobs: &Blobs,
    reader: &mut dyn Reader,
    binding: &str,
    unlock: Option<&crate::material_access::sealing::Unlock>,
    stop: &watch::Receiver<bool>,
) -> Result<Class> {
    let cursor = positions::load(conn, binding)
        .await?
        .map(|(cursor, _)| cursor)
        .unwrap_or(Value::Null);
    let Some(last) = reader.history_from(&cursor) else {
        return Ok(Class::default());
    };
    let saved = positions::reader_memory(conn, binding).await?;
    let mut admitted = drivers::cursor_material(&cursor).and_then(|(_, through)| through);
    let mut reached_saved = false;
    let mut minimum_class = Class::default();
    let mut newest_revision = None;
    let mut next = Some(last);
    'parts: while let Some(newest) = next {
        let page = sinex_store::material_bytes::parts_from(
            conn,
            newest,
            PARTS_PER_QUERY,
            saved.as_ref().map(|memory| memory.material),
        )
        .await?;
        if page.is_empty() {
            return Err(Error::not_found(format!("stored part {newest} is missing")));
        }
        if newest == last {
            newest_revision = page[0].1;
        }
        next = page
            .last()
            .and_then(|(reference, _)| reference.previous_part);
        for (reference, revision) in page {
            let through = admitted.take();
            admitted = reference.manifest.previous_through;
            if *stop.borrow() {
                return Err(Error::new(
                    command_surface::FailureKind::Cancelled,
                    "restoring the reader's memory was cancelled",
                ));
            }
            if saved.as_ref().is_some_and(|m| m.material == reference.id) {
                reached_saved = true;
                let memory = saved.as_ref().expect("matched saved memory");
                if !reader.restore_memory(&memory.bytes, Some(&reference), through)? {
                    break 'parts;
                }
            }
            let bytes = crate::material_access::MaterialOnDemand::new(
                conn,
                blobs,
                reference.clone(),
                unlock,
            )
            .await?;
            minimum_class = minimum_class.max(bytes.minimum_class());
            let more = reader.restore(
                &cursor,
                sinex_source_core::StoredMaterial {
                    admitted: through,
                    reference,
                    bytes: Arc::new(bytes),
                    same_revision: revision == newest_revision,
                },
            )?;
            if !more {
                break 'parts;
            }
        }
    }
    if reached_saved {
        // The saved memory may stand for parts whose bytes were never opened.
        if sinex_store::positions::has_sealed_material(conn, binding).await? {
            minimum_class = Class::Sealed;
        }
    }
    reader.restored()?;
    Ok(minimum_class)
}

#[cfg(test)]
mod tests;
