//! Staging: Sinex is handed a file, a directory or a database to read once.
//! A stage is an operation: it plans every path ([`sinex_sources::stage`]),
//! records the inventory before any record is parsed, reads each planned file
//! through the same bindings, drivers, drain and admission the daemon uses,
//! stores what no parser reads as material with no parser, and ends with the
//! inventory and each product's accounting. The daemon runs it for
//! `sinexctl stage`, and `sinexd admin stage` runs the same command with its
//! own writer while the daemon is stopped.
//!
//! A staged input is read to its end and then finished: staging the same
//! unchanged path again reads nothing new, and a newer export is a new path.
//! An interrupted stage is read again from its recorded plan (`resume`): the
//! files it finished keep their accounting, files it stored are not stored
//! again, and every binding continues from its committed cursor with the
//! accounting committed with it ([`Committed`]), so the stage's accounting
//! covers everything read before and after the interruption.
use crate::material_access::{Access, Sink};
use crate::writer::{self, StageWrite, WriterHandle};
use crate::{Error, Result};
use serde_json::{Value, json};
use sinex_model::lifecycle::OperationResult;
use sinex_model::stage::{
    Counts, File, FileReading, Inventory, Product, ProductState, Report, SavedProgress,
    SourceTotals,
};
use sinex_model::{
    Accounting, Class, InputRef, Manifest, MaterialId, ObservationFacts, OperationId, RunId,
};
use sinex_source_core::drivers::sqlite_rows::{DatabaseExport, DatabaseInput};
use sinex_source_core::input::InputAccess;
use sinex_source_core::registry::{Expectation, Shape};
use sinex_source_core::{Binding, Settings, Source, drivers};
use sinex_sources::sources;
use sinex_sources::stage::{Item, StagePlan};
use sinex_store::{Blobs, bindings, positions};
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File as InputFile;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// What `stage` was asked to do: its scope, kept with the operation so a
/// resumed stage plans exactly the same.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Request {
    pub items: Vec<Item>,
    /// The account an export belongs to, recorded with every binding as the
    /// `account` option.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    /// When the export was taken, as the operator states it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_date: Option<String>,
    pub host: String,
    /// The zone sources with local times were written in, recorded with each
    /// binding; the system zone when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    /// Readings per admission batch; the drain's default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_events: Option<u64>,
}

/// The staged items for `paths` read with `parsers`: none (each file is
/// recognised by detection), one for every path, or one per path in order.
pub(crate) fn items(paths: &[String], parsers: &[String]) -> Result<Vec<Item>> {
    if !parsers.is_empty() && parsers.len() != 1 && parsers.len() != paths.len() {
        return Err(Error::bad_request(format!(
            "{} parsers for {} paths: name one parser for every path, or one per path",
            parsers.len(),
            paths.len()
        )));
    }
    Ok(paths
        .iter()
        .enumerate()
        .map(|(index, path)| Item {
            path: PathBuf::from(path),
            parser: match parsers.len() {
                0 => None,
                1 => Some(parsers[0].clone()),
                _ => Some(parsers[index].clone()),
            },
        })
        .collect())
}

/// The operations and source bindings currently being staged.
#[derive(Default)]
pub(crate) struct ActiveStages {
    operations: BTreeSet<OperationId>,
    bindings: BTreeSet<String>,
}

pub(crate) type Running = std::sync::Arc<std::sync::Mutex<ActiveStages>>;

/// A stage's hold on its operation and bindings, released when it ends.
pub(crate) struct Claim {
    running: Running,
    operation: OperationId,
    bindings: Vec<String>,
}

impl Claim {
    /// Hold the operation and all bindings. Even a plan with no bindings
    /// has one reader advancing its inventory.
    pub(crate) fn take(
        running: &Running,
        operation: OperationId,
        plan: &StagePlan,
    ) -> Result<Self> {
        let bindings: Vec<String> = plan.bindings().map(|(_, b)| b.name.clone()).collect();
        let mut held = running
            .lock()
            .expect("the running stages are never poisoned");
        if held.operations.contains(&operation) {
            return Err(Error::conflict(format!(
                "stage {operation} is already running"
            )));
        }
        if let Some(busy) = bindings.iter().find(|name| held.bindings.contains(*name)) {
            return Err(Error::bad_request(format!(
                "{busy} is being read by another stage now"
            )));
        }
        held.operations.insert(operation);
        held.bindings.extend(bindings.iter().cloned());
        Ok(Self {
            running: running.clone(),
            operation,
            bindings,
        })
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mut held = self
            .running
            .lock()
            .expect("the running stages are never poisoned");
        held.operations.remove(&self.operation);
        for name in &self.bindings {
            held.bindings.remove(name);
        }
    }
}

/// An agent stages only paths under `roots` (the declared source locations
/// and the operator's staging roots); any other path needs the operator.
/// The refusal names the roots.
///
/// The daemon can read files the agent cannot, so a path counts as under a
/// root only when nothing on the way is a symbolic link: not the root's own
/// path, and not any component after it. The root is opened with
/// `RESOLVE_NO_SYMLINKS` and must be a directory for anything to be under it;
/// the rest is opened from it with `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`,
/// so the kernel checks every component, the last one included, in one
/// lookup. A root the operator declared through a link is therefore not
/// usable by an agent.
pub(crate) fn within_roots<'a>(
    paths: impl IntoIterator<Item = &'a Path>,
    roots: &[PathBuf],
) -> Result<()> {
    let access = InputAccess::within(roots.to_vec());
    for path in paths {
        access
            .metadata(path)
            .map_err(|cause| outside(path, roots, cause))?;
    }
    Ok(())
}

fn outside(path: &Path, roots: &[PathBuf], cause: std::io::Error) -> Error {
    let listed: Vec<_> = roots.iter().map(|r| r.display().to_string()).collect();
    Error::bad_request(format!(
        "{} is outside the places an agent may stage from, or reaches them through a symbolic link ({cause}). Staging it needs the operator. An agent may stage under: {}",
        path.display(),
        if listed.is_empty() {
            "nothing on this host".to_owned()
        } else {
            listed.join(", ")
        }
    ))
}

pub(crate) fn open_within(path: &Path, roots: &[PathBuf]) -> Result<InputFile> {
    InputAccess::within(roots.to_vec())
        .open(path)
        .map_err(|cause| outside(path, roots, cause))
}

/// Every path an agent's planned stage reads: each staged file and each
/// binding's input, so files found by walking a directory are checked as
/// well as the directory named.
pub(crate) fn planned_paths(plan: &StagePlan) -> impl Iterator<Item = &Path> {
    plan.files
        .iter()
        .map(|file| file.path.as_path())
        .chain(plan.bindings().map(|(_, binding)| binding.input.as_path()))
}

/// Refuse a plan any of whose bindings the daemon reads continuously, by
/// source and resolved input: that input is staged already, and a second
/// reader would race its cursor.
pub(crate) fn not_continuous(
    plan: &StagePlan,
    continuous: &[(&'static sinex_source_core::InputFormat, Binding)],
) -> Result<()> {
    let resolved = |b: &Binding| {
        (
            b.source.clone(),
            std::fs::canonicalize(&b.input).unwrap_or_else(|_| b.input.clone()),
        )
    };
    let read: BTreeSet<_> = continuous.iter().map(|(_, b)| resolved(b)).collect();
    for (_, binding) in plan.bindings() {
        if read.contains(&resolved(binding)) {
            return Err(Error::bad_request(format!(
                "{} is read continuously by {} from its canonical location; it needs no stage",
                binding.input.display(),
                binding.source
            )));
        }
    }
    Ok(())
}

impl Request {
    pub(crate) fn scope(&self) -> Value {
        serde_json::to_value(self).expect("stage requests serialize")
    }

    pub(crate) fn from_scope(scope: &Value) -> Result<Self> {
        serde_json::from_value(scope.clone())
            .map_err(|e| Error::from(e).within("stored stage scope"))
    }

    fn settings(&self) -> Settings {
        let mut settings = Settings::new(self.host.clone());
        settings.zone.clone_from(&self.zone);
        if let Some(account) = &self.account {
            settings.options = json!({ "account": account });
        }
        settings.export_date.clone_from(&self.export_date);
        settings
    }

    /// The operator may have moved a completed export. Do not inspect
    /// its bytes again to recover a binding we will never run. Directory
    /// plans with pending members still need their original parser scope.
    pub(crate) fn retain_unfinished(&mut self, inventory: &Inventory) {
        if inventory.files.iter().all(File::finished) {
            self.items.clear();
            return;
        }
        let mut finished = BTreeMap::new();
        for file in &inventory.files {
            *finished.entry(&file.path).or_insert(true) &= file.finished();
        }
        self.items
            .retain(|item| finished.get(&item.path) != Some(&true));
    }

    /// Planning can inspect a database or convert an archive, so callers
    /// run it off the async workers.
    pub(crate) fn plan(&self) -> Result<StagePlan> {
        for item in &self.items {
            if !item.path.is_absolute() {
                return Err(Error::bad_request(format!(
                    "{}: a staged path is absolute, so the daemon and the record agree on it",
                    item.path.display()
                )));
            }
        }
        sinex_sources::stage::plan(
            sinex_model::Timestamp::now,
            sources::formats(),
            &self.items,
            &self.settings(),
            &InputAccess::Local,
        )
        .map_err(Error::bad_request)
    }

    /// The plan an agent may run: every named path, and every path the plan
    /// walks to, is checked under `roots` before any of its bytes are read,
    /// and every planned file and binding input after. A refusal or a plan
    /// failure names only the staged items, never what was found under them.
    pub(crate) fn plan_within(&self, roots: &[PathBuf]) -> Result<StagePlan> {
        let items: Vec<String> = self
            .items
            .iter()
            .map(|item| item.path.display().to_string())
            .collect();
        let refused = || {
            Error::bad_request(format!(
                "{} cannot be staged by an agent: it is not under the places an agent may stage from, or what it reads is not (a symbolic link, a file the format includes from elsewhere, or a file that cannot be planned); staging it needs the operator",
                items.join(", ")
            ))
        };
        within_roots(self.items.iter().map(|i| i.path.as_path()), roots)?;
        for item in &self.items {
            if !item.path.is_absolute() {
                return Err(refused());
            }
        }
        // A planner error can name a private path reached through an input.
        let plan = sinex_sources::stage::plan(
            sinex_model::Timestamp::now,
            sources::formats(),
            &self.items,
            &self.settings(),
            &InputAccess::within(roots.to_vec()),
        )
        .map_err(|reason| {
            // Only the operator may see names discovered during planning.
            eprintln!("sinexd: refused agent stage during planning: {reason}");
            refused()
        })?;
        within_roots(planned_paths(&plan), roots).map_err(|error| {
            eprintln!("sinexd: refused planned input for agent stage: {error}");
            refused()
        })?;
        Ok(plan)
    }
}

/// The inventory owns file facts and accounting. Only unfinished inputs
/// need executable bindings, indexed by their position in that inventory.
struct Progress {
    inventory: Inventory,
    pending: Vec<PendingFile>,
    checkpoints: BTreeMap<String, Accounting>,
}

struct PendingFile {
    index: usize,
    bindings: Vec<(&'static sinex_source_core::binding::InputFormat, Binding)>,
}

impl Progress {
    fn new(plan: StagePlan) -> Self {
        let mut progress = Self {
            inventory: Inventory { files: Vec::new() },
            pending: Vec::new(),
            checkpoints: BTreeMap::new(),
        };
        for file in plan.files {
            progress.schedule(file, BTreeMap::new(), None);
        }
        progress
    }

    fn schedule(
        &mut self,
        mut file: sinex_sources::stage::StagedFile,
        mut products: BTreeMap<String, Product>,
        material: Option<MaterialId>,
    ) {
        products.retain(|_, product| product.state == ProductState::Read);
        file.bindings
            .retain(|(_, binding)| !products.contains_key(&binding.source));
        for (_, binding) in &file.bindings {
            let product = products.entry(binding.source.clone()).or_default();
            if let Some(committed) = self.checkpoints.get(&binding.name) {
                product.accounting.add(committed);
            }
        }
        self.pending.push(PendingFile {
            index: self.inventory.files.len(),
            bindings: file.bindings,
        });
        self.inventory.files.push(File {
            path: file.path,
            container: file.container,
            size: file.size,
            reading: file.reading,
            members: file.members,
            products,
            material,
        });
    }

    /// Keep the accepted order and membership even when the directory changes.
    /// A later listing can supply bindings, never relabel a committed reading.
    fn resumed(
        plan: StagePlan,
        saved: SavedProgress,
        prior_bindings: &[bindings::Stored],
    ) -> Result<Self> {
        let mut progress = Self {
            inventory: Inventory { files: Vec::new() },
            pending: Vec::new(),
            checkpoints: saved
                .checkpoints
                .into_iter()
                .map(|(binding, checkpoint)| (binding, checkpoint.accounting))
                .collect(),
        };
        let mut available = BTreeMap::<_, VecDeque<_>>::new();
        for file in plan.files {
            available
                .entry(file.path.clone())
                .or_default()
                .push_back(file);
        }
        for mut before in saved.inventory.files {
            let current = available
                .get_mut(&before.path)
                .and_then(VecDeque::pop_front);
            if before.finished() {
                progress.inventory.files.push(before);
                continue;
            }
            let file = current.ok_or_else(|| {
                Error::conflict("an unfinished staged input is no longer available")
            })?;
            let committed = before.material.is_some()
                || before
                    .products
                    .values()
                    .any(|product| product.state == ProductState::Read)
                || file
                    .bindings
                    .iter()
                    .any(|(_, b)| progress.checkpoints.contains_key(&b.name));
            if prior_bindings
                .iter()
                .any(|b| Path::new(&b.input) == before.path)
            {
                return Err(Error::conflict(
                    "a committed binding is missing from the new stage plan",
                ));
            }
            if committed {
                // A failed attempt can change a member's outcome, never the
                // original member list or the sources assigned to it.
                use sinex_model::stage::Outcome;
                for member in &mut before.members {
                    if let Outcome::Failed { sources, .. } = &member.outcome {
                        member.outcome = Outcome::Read {
                            sources: sources.clone(),
                        };
                    }
                }
                let sources: BTreeSet<_> = file
                    .bindings
                    .iter()
                    .map(|(_, binding)| &binding.source)
                    .collect();
                if before.size != file.size
                    || before.container != file.container
                    || before.reading != file.reading
                    || before.members != file.members
                    || !sources.into_iter().eq(before.products.keys())
                {
                    return Err(Error::conflict(
                        "a partially read input no longer matches the accepted inventory",
                    ));
                }
            }
            progress.schedule(file, before.products, before.material);
        }
        Ok(progress)
    }

    fn counts(&self) -> Counts {
        let mut accounting = Accounting::default();
        for file in &self.inventory.files {
            for product in file.products.values() {
                accounting.add(&product.accounting);
            }
        }
        Counts {
            files: self.inventory.files.len(),
            stored_without_parser: self
                .inventory
                .files
                .iter()
                .filter(|file| {
                    matches!(file.reading, FileReading::Unparsed { .. }) && file.material.is_some()
                })
                .count(),
            accounting,
        }
    }
}

/// What a stage reads and writes through.
pub(crate) struct Staging<'a> {
    /// For an agent's stage, the roots every file must still be under when
    /// it is read; `None` for the operator.
    pub confine: Option<Vec<PathBuf>>,
    pub read_conn: &'a mut PgConnection,
    pub blobs: &'a Blobs,
    pub writer: &'a WriterHandle,
    pub access: Access<'a>,
    /// The daemon's shutdown: the bindings stop reading, the stage ends
    /// `stopped_early`, and `resume` reads it again later.
    pub stop: watch::Receiver<bool>,
}

impl Staging<'_> {
    /// Record a new stage with its inventory, then read it. `begun` is told
    /// the operation and its inventory once the stage is recorded, before
    /// anything is read.
    pub(crate) async fn run(
        &mut self,
        operation: OperationId,
        actor: &str,
        request: &Request,
        plan: StagePlan,
        begun: tokio::sync::oneshot::Sender<Report>,
    ) -> Result<Report> {
        let progress = Progress::new(plan);
        self.writer
            .stage(StageWrite::Begin {
                operation,
                actor: actor.to_owned(),
                scope: request.scope(),
                inventory: progress.inventory.clone(),
            })
            .await?;
        self.read(operation, request, progress, begun).await
    }

    /// Read again a stage that did not end, from its recorded plan, its saved
    /// progress and its bindings' committed cursors.
    pub(crate) async fn resume(
        &mut self,
        operation: OperationId,
        request: &Request,
        plan: StagePlan,
        begun: tokio::sync::oneshot::Sender<Report>,
    ) -> Result<Report> {
        // Read progress under the stage's claim, after any previous attempt
        // has released it. Initial request lookup may predate those commits.
        let stored = sinex_store::stages::show(self.read_conn, operation)
            .await?
            .ok_or_else(|| Error::not_found(format!("no stage operation {operation}")))?;
        let planned: BTreeSet<_> = plan.bindings().map(|(_, b)| &b.name).collect();
        let missing: Vec<_> = stored
            .inventory
            .checkpoints
            .keys()
            .filter(|name| !planned.contains(name))
            .cloned()
            .collect();
        let prior_bindings =
            if missing.is_empty() || stored.inventory.inventory.files.iter().all(File::finished) {
                Vec::new()
            } else {
                bindings::named(self.read_conn, &missing).await?
            };
        let progress = Progress::resumed(plan, stored.inventory, &prior_bindings)?;
        self.writer.stage(StageWrite::Reopen { operation }).await?;
        self.read(operation, request, progress, begun).await
    }

    async fn read(
        &mut self,
        operation: OperationId,
        request: &Request,
        mut progress: Progress,
        begun: tokio::sync::oneshot::Sender<Report>,
    ) -> Result<Report> {
        // The caller may have stopped waiting; the stage reads on.
        begun
            .send(Report {
                operation,
                result: None,
                inventory: progress.inventory.clone(),
                counts: None,
                sources: BTreeMap::new(),
                failures: Vec::new(),
            })
            .ok();
        let mut failures = Vec::new();
        let mut per_source: Vec<(String, Totals)> = Vec::new();
        // One run per source, parser version and host for the whole stage.
        let mut rounds = crate::binding_reader::Rounds::default();
        for PendingFile {
            index,
            bindings: planned,
        } in std::mem::take(&mut progress.pending)
        {
            let path = progress.inventory.files[index].path.clone();
            let preparations = Arc::new(self.blobs.preparations());
            let check = capture_check(self.stop.clone(), self.access.unlock.cloned());
            if let Err(error) = check() {
                failures.push(error.to_string());
                break;
            }
            let unparsed = if planned.is_empty() {
                match self
                    .prepare_unparsed(
                        request,
                        &progress.inventory.files[index],
                        preparations.clone(),
                    )
                    .await
                {
                    Ok(unparsed) => {
                        progress.inventory.files[index].material = Some(unparsed.id);
                        Some(Box::new(unparsed))
                    }
                    Err(error) => {
                        failures.push(format!("{}: {error}", path.display()));
                        continue;
                    }
                }
            } else {
                // Checked again just before reading: a path changed into a
                // link since the plan is refused here.
                if let Some(roots) = &self.confine
                    && let Err(error) = within_roots(
                        std::iter::once(path.as_path())
                            .chain(planned.iter().map(|(_, b)| b.input.as_path())),
                        roots,
                    )
                {
                    failures.push(format!("{}: {error}", path.display()));
                    continue;
                }
                let inputs = self.confine.as_ref().map_or(InputAccess::Local, |roots| {
                    InputAccess::within(roots.clone())
                });
                let export = if planned.iter().all(|(_, binding)| {
                    binding.input == path
                        && sources::spec(&binding.source).is_some_and(|spec| {
                            spec.intake.shape() == Some(Shape::SqliteRows)
                                && spec.expect == Expectation::Export
                        })
                }) {
                    let file = &progress.inventory.files[index];
                    let (export, original) = match self
                        .database_export(request, file, inputs.clone(), &planned, &preparations)
                        .await
                    {
                        Ok(result) => result,
                        Err(error) => {
                            for (_, binding) in &planned {
                                fail(
                                    &mut progress,
                                    index,
                                    &binding.source,
                                    (&error.category(), &error.to_string()),
                                    &mut failures,
                                );
                            }
                            continue;
                        }
                    };
                    if let Some(original) = original {
                        // A committed rows part must never point to a missing image.
                        progress.inventory.files[index].material = Some(original.id);
                        self.writer
                            .stage(StageWrite::Progress {
                                check: check.clone(),
                                operation,
                                inventory: progress.inventory.clone(),
                                unparsed: Some(Box::new(original)),
                            })
                            .await?;
                    }
                    Some(Arc::new(export))
                } else {
                    None
                };
                let mut readers = Vec::new();
                for (format, binding) in planned {
                    match crate::binding_reader::BindingReader::reading_from(
                        format,
                        binding.clone(),
                        Some(inputs.clone()),
                        export.clone(),
                    ) {
                        Ok(mut reader) => {
                            reader.batch_events = request.batch_events;
                            reader.committed = Some(Committed {
                                operation,
                                accounting: progress
                                    .checkpoints
                                    .get(&binding.name)
                                    .cloned()
                                    .unwrap_or_default(),
                            });
                            readers.push(reader);
                        }
                        Err(error) => {
                            fail(
                                &mut progress,
                                index,
                                &binding.source,
                                (&error.category(), &error.to_string()),
                                &mut failures,
                            );
                        }
                    }
                }
                let results = crate::binding_reader::read(
                    &mut *self.read_conn,
                    self.blobs,
                    self.writer,
                    &Sink(self.blobs.clone()),
                    &mut readers,
                    &mut rounds,
                    self.stop.clone(),
                    self.access,
                    ReadMode::ToEnd,
                    &mut |_, _| {},
                )
                .await;
                for (source, result) in results {
                    match result {
                        Ok(totals) => {
                            let product = progress.inventory.files[index]
                                .products
                                .entry(source.clone())
                                .or_default();
                            // Another binding of the same source may have failed.
                            if product.state != ProductState::Failed {
                                product.state = ProductState::Read;
                            }
                            product.accounting.add(&totals.accounting);
                            if let Err(imbalance) = product.accounting.balanced() {
                                let error = format!("accounting does not balance: {imbalance}");
                                fail(
                                    &mut progress,
                                    index,
                                    &source,
                                    ("unbalanced accounting", &error),
                                    &mut failures,
                                );
                            }
                            match per_source.iter_mut().find(|(s, _)| *s == source) {
                                Some((_, t)) => t.add(totals),
                                None => per_source.push((source, totals)),
                            }
                        }
                        Err(error) => fail(
                            &mut progress,
                            index,
                            &source,
                            (&error.category(), &error.to_string()),
                            &mut failures,
                        ),
                    }
                }
                None
            };
            let material = unparsed.as_ref().map(|unparsed| unparsed.id);
            if let Err(error) = self
                .writer
                .stage(StageWrite::Progress {
                    check,
                    operation,
                    inventory: progress.inventory.clone(),
                    unparsed,
                })
                .await
            {
                if let Some(material) = material {
                    // A failed response can follow a commit. Finish using the
                    // material named by durable progress, or leave it for resume
                    // when the store cannot answer.
                    let Ok(Some(saved)) =
                        sinex_store::stages::show(self.read_conn, operation).await
                    else {
                        return Err(error.into());
                    };
                    progress.inventory.files[index].material = saved
                        .inventory
                        .inventory
                        .files
                        .iter()
                        .any(|file| file.material == Some(material))
                        .then_some(material);
                }
                failures.push(error.to_string());
                break;
            }
        }
        if let Err(error) = rounds.end(&mut *self.read_conn).await {
            failures.push(error.to_string());
        }
        let mut result = if failures.is_empty() {
            OperationResult::Ok
        } else {
            OperationResult::StoppedEarly
        };
        let counts = progress.counts();
        let inventory = progress.inventory;
        if let Err(error) = self
            .writer
            .stage(StageWrite::End {
                operation,
                result,
                counts: counts.clone(),
                inventory: inventory.clone(),
                refusals: failures.clone(),
            })
            .await
        {
            // The writer can lose the acknowledgement after committing.
            // Only a still-open stage needs a fallback terminal write.
            let Some(saved) = sinex_store::stages::show(self.read_conn, operation).await? else {
                return Err(error.into());
            };
            if saved.result.is_none() && result == OperationResult::Ok {
                failures.push(error.to_string());
                result = OperationResult::StoppedEarly;
                self.writer
                    .stage(StageWrite::End {
                        operation,
                        result,
                        counts: counts.clone(),
                        inventory: inventory.clone(),
                        refusals: failures.clone(),
                    })
                    .await?;
            } else if saved.result != Some(result) {
                return Err(error.into());
            }
        }
        let sources: BTreeMap<String, SourceTotals> = per_source
            .iter()
            .map(|(s, t)| (s.clone(), t.report()))
            .collect();
        Ok(Report {
            operation,
            result: Some(result),
            inventory,
            counts: Some(counts),
            sources,
            failures,
        })
    }

    /// A declared export is one standalone image. A retry must reacquire
    /// exactly the same bytes under the current grant before resuming.
    async fn database_export(
        &mut self,
        request: &Request,
        file: &File,
        inputs: InputAccess,
        bindings: &[(&sinex_source_core::InputFormat, Binding)],
        preparations: &sinex_store::blobs::Preparations,
    ) -> Result<(DatabaseExport, Option<sinex_store::stages::Unparsed>)> {
        let policy = sinex_store::privacy::load(
            self.read_conn,
            bindings.iter().map(|(_, b)| b.source.as_str()),
        )
        .await?;
        for (_, binding) in bindings {
            if binding.settings.class == Some(Class::Sealed)
                || sources::spec(&binding.source).is_some_and(|s| s.class == Class::Sealed)
                || policy.minimum_classes.get(binding.source.as_str()) == Some(&Class::Sealed)
                || positions::has_sealed_material(self.read_conn, &binding.name).await?
            {
                return Err(Error::bad_request(
                    "cannot retain a sealed SQLite export as a plain original",
                ));
            }
        }
        let path = file.path.clone();
        let blobs = self.blobs.clone();
        let (image, observation, prepared) = tokio::task::spawn_blocking(move || -> Result<_> {
            let observation = inputs
                .facts(sinex_model::Timestamp::now, &path)
                .map_err(|e| Error::file(&path, e))?;
            let image = DatabaseInput::export(&path, &inputs).map_err(|e| Error::file(&path, e))?;
            let after = inputs.revision(&path).map_err(|e| Error::file(&path, e))?;
            if !drivers::same_file(&observation, &after) {
                return Err(Error::conflict("SQLite export changed during capture"));
            }
            let input = InputFile::open(&image.path).map_err(|e| Error::file(&path, e))?;
            let prepared = blobs.prepare_seekable(std::io::BufReader::new(input))?;
            Ok((image, observation, prepared))
        })
        .await??;
        if let Some(material) = file.material {
            let held = sinex_store::material_bytes::material_blob(self.read_conn, material).await?;
            if held.as_deref() != Some(prepared.hash().to_string().as_str()) {
                return Err(Error::conflict(
                    "SQLite export differs from its retained image",
                ));
            }
            return Ok((
                DatabaseExport {
                    material,
                    image,
                    observation,
                },
                None,
            ));
        }
        let length = prepared.decoded_len();
        let blob = preparations.put_prepared(prepared)?;
        let original = Self::original(request, file, blob, length, observation.clone());
        Ok((
            DatabaseExport {
                material: original.id,
                image,
                observation,
            },
            Some(original),
        ))
    }

    /// Prepare the exact bytes of an unparsed file for this stage. A file
    /// a sealed source would read needs its parser named when staged.
    async fn prepare_unparsed(
        &mut self,
        request: &Request,
        file: &File,
        preparations: Arc<sinex_store::blobs::Preparations>,
    ) -> Result<sinex_store::stages::Unparsed> {
        let candidates = match &file.reading {
            FileReading::Unparsed { candidates } => candidates.clone(),
            FileReading::Parsed { .. } => vec![],
        };
        if let Some(sealed) = candidates.iter().find(|name| {
            sources::format(name).is_some_and(|format| {
                (format.specs)()
                    .iter()
                    .any(|spec| spec.class == Class::Sealed)
            })
        }) {
            return Err(Error::not_found(format!(
                "{sealed} reads sealed records, so the file is not stored unsealed without a parser; stage it with --parser"
            )));
        }
        let path = file.path.clone();
        let confine = self.confine.clone();
        let (blob, length, observation) = tokio::task::spawn_blocking(move || {
            let input = match &confine {
                Some(roots) => open_within(&path, roots)?,
                None => InputFile::open(&path).map_err(|error| Error::file(&path, error))?,
            };
            prepare_unparsed_file(&preparations, &path, &input)
        })
        .await??;
        Ok(Self::original(request, file, blob, length, observation))
    }

    fn original(
        request: &Request,
        file: &File,
        blob: String,
        length: u64,
        observation: ObservationFacts,
    ) -> sinex_store::stages::Unparsed {
        let locator = file.path.display().to_string();
        let mut details = serde_json::Map::new();
        details.insert("host".into(), json!(request.host));
        let media_type = match &file.reading {
            FileReading::Unparsed { candidates } => {
                details.insert("candidates".into(), json!(candidates));
                None
            }
            FileReading::Parsed { .. } => Some("application/vnd.sqlite3".into()),
        };
        if let Some(account) = &request.account {
            details.insert("account".into(), json!(account));
        }
        if let Some(date) = &request.export_date {
            details.insert("export_date".into(), json!(date));
        }
        let manifest = Manifest {
            media_type,
            path: Some(locator.clone()),
            container: file
                .container
                .map(|c| serde_json::to_value(c).expect("containers serialize"))
                .and_then(|c| c.as_str().map(str::to_owned)),
            details,
            ..Manifest::default()
        };
        sinex_store::stages::Unparsed {
            id: MaterialId::new(),
            binding: format!("stage:{locator}@{}", request.host),
            input: InputRef {
                kind: "file".into(),
                locator,
                host: request.host.clone(),
            },
            length,
            observation,
            blob,
            manifest,
        }
    }
}

fn prepare_unparsed_file(
    blobs: &sinex_store::blobs::Preparations,
    path: &Path,
    input: &InputFile,
) -> Result<(String, u64, ObservationFacts)> {
    let metadata = input.metadata().map_err(|error| Error::file(path, error))?;
    if !metadata.is_file() {
        return Err(Error::bad_request(
            "unparsed staging requires a regular file",
        ));
    }
    let observation = drivers::file_facts_of(sinex_model::Timestamp::now, input)
        .map_err(|error| Error::file(path, error))?;
    let prepared = blobs
        .store
        .prepare_seekable(std::io::BufReader::new(input))?;
    let length = prepared.decoded_len();
    let after = drivers::file_revision_of(input).map_err(|error| Error::file(path, error))?;
    let current = drivers::file_revision(path).map_err(|error| Error::file(path, error))?;
    if length != metadata.len()
        || !drivers::same_file(&observation, &after)
        || !drivers::same_file(&observation, &current)
    {
        return Err(Error::conflict(
            "file changed during capture; retry from an unchanged revision",
        ));
    }
    Ok((blobs.put_prepared(prepared)?, length, observation))
}

/// `source`'s binding of file `index` failed: the category of the error and
/// its text.
fn fail(
    progress: &mut Progress,
    index: usize,
    source: &str,
    (category, error): (&str, &str),
    failures: &mut Vec<String>,
) {
    let file = &mut progress.inventory.files[index];
    sinex_sources::stage::mark_failed(&mut file.members, source, error);
    let product = file.products.entry(source.to_owned()).or_default();
    product.state = ProductState::Failed;
    product.error = Some(error.to_owned());
    product.category = Some(category.to_owned());
    failures.push(format!("{} ({source}): {error}", file.path.display()));
}

/// Totals for one binding or source while it is read: the accounting plus
/// what the pipeline spent.
#[derive(Default)]
pub(crate) struct Totals {
    pub(crate) accounting: Accounting,
    polls: usize,
    materials: usize,
    material_bytes: usize,
    batches: usize,
    dirty_keys: usize,
    admit_time: Duration,
    poll_time: Duration,
    parse_time: Duration,
    queue_time: Duration,
    service_time: Duration,
    wall: Duration,
    files_stored: u64,
    pass_decoded_bytes: u64,
    pass_record_bytes: u64,
    /// The reader held off and did not look at its input in this read.
    pub(crate) held: bool,
    /// A staged binding's accounting as it is committed, with its cursor.
    pub(crate) committed: Option<Committed>,
}

impl Totals {
    pub(crate) fn committed(committed: Option<Committed>) -> Self {
        Self {
            committed,
            ..Self::default()
        }
    }
}

/// What a staged binding's committed batches account for in the stage, saved
/// with each batch's cursor in the same transaction ([`writer::StageCheckpoint`]).
/// A resumed stage starts each binding from it, so the accounting covers what
/// was read before the interruption as well as after.
///
/// A material being read counts its committed records as framed: a resumed
/// driver frames only the records after the committed cursor. Once all of a
/// material is committed, the driver's own count replaces them in the
/// binding's later checkpoints. The stage's reported accounting comes from
/// the driver's counts of what each run read, so its identity compares the
/// driver with the drain; only the part of a material committed before an
/// interruption is counted by its committed records.
#[derive(Clone, Debug)]
pub(crate) struct Committed {
    pub(crate) operation: OperationId,
    pub(crate) accounting: Accounting,
}

/// What admission decided for a batch's readings. Admission counts a reading
/// that replaced the live one among those it admitted, and offers a removed
/// reading for each live reading of a record the source dropped.
pub(crate) fn decided(a: &mut Accounting, out: &sinex_store::Outcome) {
    a.readings += out.removed_at_source as u64;
    a.new += out.admitted.saturating_sub(out.replaced) as u64;
    a.revised += out.replaced as u64;
    a.same += out.repeats as u64;
    a.older += out.older as u64;
    a.superseded += out.superseded as u64;
}

/// Store `b`'s source, input and settings under its name.
pub(crate) async fn record(read_conn: &mut PgConnection, b: &Binding) -> Result<()> {
    bindings::save(read_conn, &stored_binding(b)?)
        .await
        .map_err(Error::from)
}

pub(crate) fn stored_binding(b: &Binding) -> Result<bindings::Stored> {
    Ok(bindings::Stored {
        binding: b.name.clone(),
        source: b.source.clone(),
        input: b.input.display().to_string(),
        key_input: Some(b.key_input.display().to_string()),
        part: b.part.clone(),
        settings: serde_json::to_value(&b.settings)?,
    })
}

/// Normal reading shares turns; an explicit staging operation drains its input.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ReadMode {
    Turn {
        limits: sinex_source_core::Limits,
        duration: Duration,
    },
    ToEnd,
}
impl ReadMode {
    pub(crate) fn normal() -> Self {
        Self::Turn {
            limits: sinex_source_core::Limits::default(),
            duration: Duration::from_secs(1),
        }
    }

    fn priority(self, reader: &dyn sinex_source_core::Reader) -> writer::Priority {
        if matches!(self, Self::Turn { .. })
            && reader.spool() == Some(sinex_source_core::drivers::spool_health::Spool::Lines)
        {
            writer::Priority::Live
        } else {
            writer::Priority::Bulk
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn drive(
    read_conn: &mut PgConnection,
    handle: &writer::WriterHandle,
    run: RunId,
    source: std::sync::Arc<dyn Source>,
    binding: &str,
    host: &str,
    sink: &Sink,
    access: crate::material_access::Access<'_>,
    minimum_class: sinex_model::Class,
    reader: &mut crate::binding_reader::polled::PolledReader,
    stop: tokio::sync::watch::Receiver<bool>,
    committed: Option<Committed>,
    batch_events: Option<u64>,
    mode: ReadMode,
) -> Result<(Totals, bool)> {
    let mut totals = Totals::committed(committed);
    let priority = mode.priority(reader);
    let started = Instant::now();
    // The source's class: its declaration, raised by the operator's minimum class.
    // A sealed source seals each material and its events as they are read.
    let operator_minimum =
        sinex_store::privacy::load(read_conn, std::iter::once(source.spec().name))
            .await?
            .minimum_classes
            .get(source.spec().name)
            .copied()
            .unwrap_or_default();
    let effective_class = source.spec().class.max(operator_minimum).max(minimum_class);
    let material =
        crate::material_access::MaterialAccess::new(sink.0.clone(), effective_class, access)
            .map_err(|e| Error::bad_request(format!("{}: {e}", source.spec().name)))?;
    let check = capture_check(stop.clone(), None);
    let mut looked_before = false;
    let exhausted = loop {
        if *stop.borrow() {
            return Err(Error::new(
                command_surface::FailureKind::Cancelled,
                "capture cancelled",
            ));
        }
        let (cursor, carry) = positions::load(read_conn, binding)
            .await?
            .unwrap_or((serde_json::Value::Null, serde_json::Value::Null));
        let poll_started = Instant::now();
        let polled = reader.acquire(cursor.clone(), priority);
        let result = if reader.remote {
            // A provider can keep a poll waiting for minutes. Nothing of it is
            // stored yet, so a stop leaves the answer unread.
            tokio::select! {
                polled = polled => polled?,
                () = stopped(stop.clone()) => return Err(Error::new(
                    command_surface::FailureKind::Cancelled,
                    "capture cancelled",
                )),
            }
        } else {
            polled.await?
        };
        totals.poll_time += poll_started.elapsed();
        let Some((mut acquired, more)) = result else {
            // The reader held off and asked nothing: nothing was observed,
            // so nothing is stored. When no poll of this read looked, the
            // outcome on record stands.
            totals.held = !looked_before;
            break true;
        };
        looked_before = true;
        drivers::note_previous_through(&cursor, &mut acquired);
        let carry = material.carry(read_conn, binding, carry, &acquired).await?;
        if let Some(reason) = &acquired.observation.unavailable {
            return Err(Error::bad_request(format!("{binding}: {reason}")));
        }
        let had_material = acquired.material.is_some();
        check()?;
        let registered = material
            .reopen(read_conn, source.as_ref(), &mut acquired)
            .await?;
        crate::submit::Submitter {
            host: Some(host),
            writer: handle,
            source: source.clone(),
            binding,
            run,
            material: material.clone(),
            check: check.clone(),
            priority,
            atomic: false,
            batch_events,
            registered,
        }
        .submit(acquired, carry, &mut totals)
        .await?;
        if !had_material {
            break true;
        }
        if let ReadMode::Turn { limits, duration } = mode
            && (!more
                || totals.material_bytes >= limits.max_bytes
                || totals.accounting.framed >= limits.max_events as u64
                || started.elapsed() >= duration)
        {
            break false;
        }
    };
    totals.wall = started.elapsed();
    Ok((totals, exhausted))
}

fn capture_check(
    stop: watch::Receiver<bool>,
    unlock: Option<crate::material_access::sealing::Unlock>,
) -> writer::AdmissionCheck {
    Arc::new(move || {
        if *stop.borrow() {
            return Err(Error::new(
                command_surface::FailureKind::Cancelled,
                "capture cancelled",
            ));
        }
        unlock.as_ref().map_or(Ok(()), |key| key.check())
    })
}

/// Returns once `stop` is requested, and never when nobody can request it.
async fn stopped(mut stop: tokio::sync::watch::Receiver<bool>) {
    if stop.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

impl Totals {
    pub(crate) fn poll(&mut self, length: Option<usize>) {
        self.polls += 1;
        if let Some(length) = length {
            self.materials += 1;
            self.material_bytes += length;
        }
    }

    pub(crate) fn parse(&mut self, elapsed: Duration) {
        self.parse_time += elapsed;
    }
    pub(crate) fn writer(&mut self, queue: Duration, service: Duration) {
        self.queue_time += queue;
        self.service_time += service;
    }
    pub(crate) fn batch(&mut self, readings: usize, elapsed: Duration) {
        self.batches += 1;
        self.accounting.readings += readings as u64;
        self.admit_time += elapsed;
    }

    /// The records a material's driver framed, and those its input no
    /// longer holds.
    pub(crate) fn framed(&mut self, framed: u64, removed: u64) {
        self.accounting.framed += framed;
        self.accounting.removed += removed;
    }

    /// What the parser made of each record of a batch.
    pub(crate) fn records(&mut self, batch: &sinex_model::Batch) {
        self.accounting.records(&batch.records);
    }

    /// What admission decided for a batch's readings.
    pub(crate) fn add_outcome(&mut self, out: &sinex_store::Outcome) {
        decided(&mut self.accounting, out);
        self.dirty_keys += out.dirty_keys;
    }

    pub(crate) fn finish(&mut self, started: Instant) {
        self.wall = started.elapsed();
    }

    pub(crate) fn pass_work(
        &mut self,
        work: &sinex_source_core::shared_pass::ArchivePassStats,
        captured: bool,
    ) {
        self.files_stored += u64::from(captured);
        self.pass_decoded_bytes += work.decoded_bytes;
        self.pass_record_bytes += work.record_bytes_stored;
    }
    pub(crate) fn to_json(&self) -> Value {
        serde_json::to_value(self.report()).expect("source totals serialize")
    }
    fn report(&self) -> SourceTotals {
        let per_s = |n: u64, d: Duration| n as f64 / d.as_secs_f64().max(1e-9);
        SourceTotals {
            polls: self.polls,
            files_stored: self.files_stored,
            pass_decoded_bytes: self.pass_decoded_bytes,
            pass_record_bytes: self.pass_record_bytes,
            materials: self.materials,
            material_bytes: self.material_bytes,
            batches: self.batches,
            accounting: self.accounting.clone(),
            dirty_keys: self.dirty_keys,
            wall_s: self.wall.as_secs_f64(),
            admission_s: self.admit_time.as_secs_f64(),
            poll_s: self.poll_time.as_secs_f64(),
            parse_s: self.parse_time.as_secs_f64(),
            queue_s: self.queue_time.as_secs_f64(),
            service_s: self.service_time.as_secs_f64(),
            admission_readings_per_s: per_s(self.accounting.readings, self.admit_time),
            readings_per_s: per_s(self.accounting.readings, self.wall),
            mb_per_s: self.material_bytes as f64 / 1e6 / self.wall.as_secs_f64().max(1e-9),
        }
    }

    pub(crate) fn add(&mut self, o: Totals) {
        self.polls += o.polls;
        self.files_stored += o.files_stored;
        self.pass_decoded_bytes += o.pass_decoded_bytes;
        self.pass_record_bytes += o.pass_record_bytes;
        self.materials += o.materials;
        self.material_bytes += o.material_bytes;
        self.batches += o.batches;
        self.accounting.add(&o.accounting);
        self.dirty_keys += o.dirty_keys;
        self.admit_time += o.admit_time;
        self.poll_time += o.poll_time;
        self.parse_time += o.parse_time;
        self.queue_time += o.queue_time;
        self.service_time += o.service_time;
        self.wall += o.wall;
    }
}

#[cfg(test)]
pub(crate) mod tests;
