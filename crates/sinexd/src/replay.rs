//! Replay: read stored materials again with the current parsers and rules. The
//! scope is materials (named, a binding's, or those with readings of some types
//! in a time window), narrowed by type and time.
//!
//! Each part sequence (an input's parts, linked first to last) is replayed
//! from its first part, because a parser's carried state flows from part to
//! part. Preparation finds complete record boundaries and joins batches
//! sharing a key or a source removal. Each writer turn replaces one or more
//! such groups and saves the next boundary with them. A finished sequence
//! has only a receipt. A retry reconstructs parser carry from the originals
//! without admitting the committed prefix again.
//! The new readings carry the operation's ID as their run, so an undo finds
//! what the replay admitted.
//!
//! `--dry-run` runs exactly the same transactions and rolls each back after
//! reading what it would change.
use crate::writer::{ReplaySequence, WriterHandle};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::{MaterialId, OperationId, RecordLocation, RecordOutcome, ReplayScope, Timestamp};
use sinex_source_core::{DrainInput, Limits, Source, drivers};
use sinex_sources::sources;
use sinex_store::Blobs;
use sinex_store::bindings;
use sinex_store::replay::{self, Diff, Stored};
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use uuid::Uuid;
pub(crate) mod prepared;

pub(crate) fn build_identity() -> Result<Value> {
    static BUILD: std::sync::OnceLock<Result<String, command_surface::Failure>> =
        std::sync::OnceLock::new();
    let build = BUILD
        .get_or_init(|| {
            let read = || -> Result<String> {
                let mut executable = std::fs::File::open("/proc/self/exe")?;
                let mut hash = blake3::Hasher::new();
                std::io::copy(&mut executable, &mut hash)?;
                Ok(hash.finalize().to_hex().to_string())
            };
            read().map_err(Error::failure)
        })
        .clone()?;
    let mut declarations: Vec<_> = sinex_model::event_types::declarations()
        .iter()
        .map(|d| (d.kind.clone(), d.definition_hash()))
        .collect();
    declarations.sort();
    Ok(json!({"build": build, "declarations": declarations}))
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Scope {
    pub materials: Vec<Uuid>,
    pub binding: Option<String>,
    pub event_types: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_kind: Vec<String>,
    pub from: Option<Timestamp>,
    pub until: Option<Timestamp>,
    /// Explicit readings per admission batch. Otherwise adapt the number of chunks per writer turn.
    pub batch_events: Option<u64>,
}

/// What a replay did, or in compare mode would do.
#[derive(Debug, Default)]
pub(crate) struct Report {
    pub operation: OperationId,
    pub sequences: usize,
    pub sequences_skipped: usize,
    pub materials: usize,
    /// Materials that yielded no events and kept their readings.
    pub materials_without_events: Vec<MaterialId>,
    pub events_read: usize,
    pub failures: usize,
    pub archived: usize,
    pub admitted: usize,
    pub diff: Diff,
    pub refused: Vec<Value>,
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "operation {} | sequences {} (skipped as done: {}) | materials re-read {} | readings {} | failures {} | archived {} | admitted {} | refused materials {}",
            self.operation,
            self.sequences,
            self.sequences_skipped,
            self.materials,
            self.events_read,
            self.failures,
            self.archived,
            self.admitted,
            self.refused.len()
        )?;
        if !self.materials_without_events.is_empty() {
            writeln!(
                f,
                "materials without events: {} (kept their readings)",
                self.materials_without_events.len()
            )?;
        }
        write!(
            f,
            "live records: {} unchanged, {} changed, {} added, {} removed",
            self.diff.unchanged,
            self.diff.changed.len(),
            self.diff.added.len(),
            self.diff.removed.len()
        )
    }
}

impl Report {
    /// The report as a reply: the counts, the summary line, and the changes
    /// (all of them with `all`, otherwise the first few of each kind).
    pub(crate) fn to_json(&self, compare: bool, all: bool) -> Value {
        json!({
            "operation": self.operation,
            "refused": self.refused,
            "partial": !self.refused.is_empty(),
            "compare_only": compare,
            "sequences": self.sequences,
            "sequences_skipped": self.sequences_skipped,
            "materials": self.materials,
            "materials_without_events": self.materials_without_events,
            "readings": self.events_read,
            "failures": self.failures,
            "archived": self.archived,
            "admitted": self.admitted,
            "unchanged": self.diff.unchanged,
            "changed": self.diff.changed.len(),
            "added": self.diff.added.len(),
            "removed": self.diff.removed.len(),
            "summary": self.to_string(),
            "changes": describe(&self.diff, all),
        })
    }
}

pub(crate) struct Options {
    pub scope: Scope,
    pub compare: bool,
    pub resume: Option<OperationId>,
    pub actor: String,
    pub unlock: Option<crate::material_access::sealing::Unlock>,
}

/// Replay with its parts: a read connection, the content store and the writer
/// (the daemon's API and a local `sinexd admin` run hold these).
pub(crate) async fn run(
    read_conn: &mut PgConnection,
    blobs: &Blobs,
    writer: &WriterHandle,
    o: Options,
) -> Result<Report> {
    let (operation, scope, done, prior_scope) = match o.resume {
        Some(op) => {
            let stored = replay::scope_of(read_conn, op)
                .await?
                .ok_or_else(|| Error::bad_request(format!("no replay operation {op}")))?;
            let done: BTreeSet<Uuid> = replay::sequences_done(read_conn, op)
                .await?
                .into_iter()
                .collect();
            if stored["sealed"] == Value::Bool(true) && o.unlock.is_none() {
                return Err(Error::refused(
                    "this replay read sealed materials; resuming it needs the operator unlock and --sealed",
                ));
            }
            // Do not quote private material selectors in a decode failure.
            let scope = Scope::deserialize(&stored).map_err(|error| {
                Error::internal(format!("stored replay scope: {:?}", error.classify()))
            })?;
            (op, scope, done, Some(stored))
        }
        None => (OperationId::new(), o.scope, BTreeSet::new(), None),
    };
    if !scope.allow_kind.is_empty() {
        if o.actor != "operator" {
            return Err(Error::refused(
                "only the operator can extend a material grant for replay",
            ));
        }
        let known = sinex_model::event_types::declarations();
        for name in &scope.allow_kind {
            if name.contains('*') || !known.iter().any(|d| d.kind.name == *name) {
                return Err(Error::bad_request(
                    "--allow-kind requires an exact declared event kind",
                ));
            }
        }
    }
    let in_scope: BTreeSet<Uuid> = match &prior_scope {
        Some(saved) => BTreeSet::deserialize(&saved["selected_materials"]).map_err(|e| {
            Error::internal(format!(
                "stored replay material selection: {:?}",
                e.classify()
            ))
        })?,
        None => replay::select(
            read_conn,
            &scope.materials,
            scope.binding.as_deref(),
            scope.event_types.as_deref(),
            scope.from.map(|t| t.0),
            scope.until.map(|t| t.0),
        )
        .await?
        .into_iter()
        .collect(),
    };
    let in_scope_list: Vec<Uuid> = in_scope.iter().copied().collect();
    let stored = if let Some(context) = prior_scope
        .as_ref()
        .and_then(|s| s.get("context_materials"))
    {
        // Only the accepted inputs can supply parser carry and withdrawals.
        // In particular a later full pass cannot widen an already committed range.
        let mut ids: Vec<Uuid> = Vec::deserialize(context).map_err(|error| {
            Error::conflict(format!("unreadable replay context: {:?}", error.classify()))
        })?;
        ids.extend_from_slice(&in_scope_list);
        replay::materials_of(read_conn, &[], &ids).await?
    } else {
        let inputs = replay::inputs_of(read_conn, &in_scope_list).await?;
        replay::materials_of(read_conn, &inputs, &in_scope_list).await?
    };
    // An archived material is not replayed until it is restored, and a
    // tombstoned one never is.
    if let Some(m) = stored
        .iter()
        .find(|m| in_scope.contains(&m.id) && m.status != "live")
    {
        return Err(Error::bad_request(format!(
            "material {} is {}; {}",
            m.id,
            m.status,
            if m.status == "archived" {
                "restore it before replaying it"
            } else {
                "it is never read again"
            }
        )));
    }
    // A material stored with no parser has nothing to read it with.
    if let Some(m) = stored
        .iter()
        .find(|m| in_scope.contains(&m.id) && m.parser.is_none())
    {
        return Err(Error::refused(m.parsed_with().unwrap_err()));
    }
    // A tombstoned part's bytes may be gone; the parts after it read on
    // from a fresh carry.
    let stored: Vec<Stored> = stored
        .into_iter()
        .filter(|m| m.status != "tombstoned")
        .collect();

    let sequences = accepted_sequences(&stored, &in_scope)?;
    let bindings = ReplayBindings::load(read_conn, &sequences).await?;
    let starting = prior_scope.is_none();
    let saved_scope = match prior_scope {
        Some(saved) => {
            if sequences.iter().any(|s| !done.contains(&s.parts[0].id)) {
                if saved["identity"] != build_identity()? {
                    return Err(Error::conflict(
                        "replay_build_changed: running build or declarations differ",
                    ));
                }
                // Whole-sequence operations predating range checkpoints have
                // no accepted context. Never invent one for an unfinished run.
                if saved.get("context_materials").is_none()
                    || saved["context_identity"] != context_identity(&sequences, &bindings)?
                {
                    return Err(Error::conflict(
                        "accepted replay context changed or is unavailable",
                    ));
                }
            }
            saved
        }
        None => {
            let mut saved = json!(scope);
            saved["identity"] = build_identity()?;
            saved["sealed"] = Value::Bool(o.unlock.is_some());
            saved["selected_materials"] = json!(in_scope_list);
            pin_context(&mut saved, &stored, &in_scope, &sequences, &bindings)?;
            saved["parsers"] = json!(
                stored
                    .iter()
                    .map(|m| (&m.parser, m.parser_version))
                    .collect::<BTreeSet<_>>()
            );
            saved
        }
    };
    if !o.compare && starting {
        crate::request_deadline::finish_read(read_conn).await?;
        writer
            .record_replay(
                operation,
                o.actor.clone(),
                saved_scope.clone(),
                vec![],
                o.unlock.clone(),
            )
            .await?;
    }
    let mut report = Report {
        operation,
        ..Report::default()
    };
    let prepare = async |read_conn: &mut PgConnection,
                         item: &AcceptedSequence<'_>,
                         report: &mut Report,
                         scratch|
           -> Result<Option<Replacement>> {
        let sequence: Vec<Stored> = item.parts.iter().copied().cloned().collect();
        let parsers = match bindings.sources(&item.parts) {
            Ok(parsers) => parsers,
            Err(reason) => {
                let refusals: Vec<_> = sequence.iter().filter(|m| in_scope.contains(&m.id)).map(|m| {
                    json!({"material":m.id, "parser":m.parser, "parser_version":m.parser_version,
                        "reason": if m.sent.is_some() { "producer_required" } else { "parser_unavailable" },
                        "detail":reason.to_string()})
                }).collect();
                if !o.compare {
                    writer
                        .record_replay(
                            operation,
                            o.actor.clone(),
                            saved_scope.clone(),
                            refusals.clone(),
                            o.unlock.clone(),
                        )
                        .await?;
                }
                report.refused.extend(refusals);
                return Ok(None);
            }
        };
        let bytes = crate::material_access::sealing::replay_bytes(
            read_conn,
            blobs,
            sequence
                .iter()
                .filter(|material| {
                    material.overview.role != sinex_model::MaterialRole::OriginalArchive
                })
                .map(|material| (material.id, material.blob.clone()))
                .collect(),
            o.unlock.as_ref(),
        )
        .await?;
        let read = SequenceReader {
            blobs: blobs.clone(),
            in_scope: sequence
                .iter()
                .map(|m| m.id)
                .filter(|id| in_scope.contains(id))
                .collect(),
            sequence,
            parsers,
            scope: Scope {
                event_types: scope.event_types.clone(),
                allow_kind: scope.allow_kind.clone(),
                from: scope.from,
                until: scope.until,
                batch_events: scope.batch_events,
                ..Scope::default()
            },
            operation,
            bytes,
            unlock: o.unlock.clone(),
            cut_through: item.cut_through,
        }
        .prepare(read_conn, scratch)
        .await
        .map_err(|e| e.within(format!("sequence from material {}", item.parts[0].id)))?;
        Ok(Some(read))
    };

    // An unapproved output in the last sequence must not let the first
    // sequence commit. A source admits only the kinds it declares, so only a
    // sequence that declares one outside its receipt is prepared before the
    // first commit, and that preparation is kept. The others commit one by
    // one, and a restart loses nothing of them.
    let mut pending = HashMap::new();
    let mut grants = GrantCheck::default();
    let mut scratch = None;
    for item in &sequences {
        let root = item.parts[0].id;
        let receipts: Vec<_> = item
            .parts
            .iter()
            .filter(|m| in_scope.contains(&m.id))
            .filter_map(|m| m.prefixes())
            .collect();
        if !done.contains(&root)
            && !receipts.is_empty()
            && may_exceed(&bindings, item, &receipts, &scope)
        {
            let file = match &scratch {
                Some(file) => std::sync::Arc::clone(file),
                None => scratch.insert(prepared::scratch(blobs.root())?).clone(),
            };
            let ready = prepare(read_conn, item, &mut report, Some(file)).await?;
            if let Some(ready) = &ready {
                grants.include(&ready.read.grants);
            }
            pending.insert(root, ready);
        }
    }
    grants.check()?;

    for item in &sequences {
        let root = item.parts[0].id;
        if done.contains(&root) {
            report.sequences_skipped += 1;
            continue;
        }
        let ready = match pending.remove(&root) {
            Some(ready) => ready,
            None => prepare(read_conn, item, &mut report, None).await?,
        };
        let Some(ready) = ready else { continue };
        let read = ready
            .replace(read_conn, writer, o.actor.clone(), o.compare)
            .await
            .map_err(|e| e.within(format!("sequence from material {root}")))?;
        report.materials += read.materials;
        report
            .materials_without_events
            .extend(read.materials_without_events);
        report.events_read += read.events_read;
        report.failures += read.failures;
        report.sequences += 1;
        report.archived += read.archived;
        report.admitted += read.admitted;
        merge(&mut report.diff, read.diff);
    }
    Ok(report)
}

/// Whether a source of the sequence declares a selected kind that a receipt
/// does not allow and the operator did not name.
fn may_exceed(
    bindings: &ReplayBindings,
    item: &AcceptedSequence<'_>,
    receipts: &[&[String]],
    scope: &Scope,
) -> bool {
    // Without a parser nothing is read; its turn records why.
    let Ok(sources) = bindings.sources(&item.parts) else {
        return false;
    };
    sources
        .iter()
        .flat_map(|local| local.source.spec().event_types)
        .filter(|kind| {
            scope
                .event_types
                .as_ref()
                .is_none_or(|selected| selected.iter().any(|name| name == *kind))
        })
        .any(|kind| {
            !scope.allow_kind.iter().any(|allowed| allowed == kind)
                && receipts
                    .iter()
                    .any(|prefixes| !crate::ingress::write_access::matches(prefixes, kind))
        })
}

/// Daemon replay uses the saved local binding or its named parser. A material
/// an outside producer sent is read here when its parser is built in (the
/// session and capture producers use the daemon's parsers); otherwise only its
/// producer can supply replacement readings, through ReplayScopeQuery and
/// ReplaySequence.
struct LocalReplaySource {
    source: Box<dyn Source>,
    host: Option<String>,
}

/// The same saved inputs drive the grant check, parser construction and
/// continuation identity. An invalid binding is a refusal, never a fallback
/// to the built-in parser's defaults. Do not retain decoder diagnostics:
/// these refusals go both to the caller and to the durable operation.
struct ReplayBindings(BTreeMap<String, Result<sinex_source_core::Binding, &'static str>>);

impl ReplayBindings {
    async fn load(conn: &mut PgConnection, sequences: &[AcceptedSequence<'_>]) -> Result<Self> {
        let mut parsers = BTreeMap::new();
        for part in sequences.iter().flat_map(|s| &s.parts) {
            if let (Some(name), Some(parser)) = (&part.binding, &part.parser) {
                parsers.entry(name).or_insert(parser);
            }
        }
        let names = parsers.keys().copied().cloned().collect::<Vec<_>>();
        let mut bound = BTreeMap::new();
        if !names.is_empty() {
            for s in bindings::named(conn, &names).await? {
                let name = s.binding.clone();
                // Both construction stages can quote private settings.
                let binding = match serde_json::from_value(s.settings) {
                    Err(_) => Err("invalid stored parser settings"),
                    Ok(settings) => Ok(sinex_source_core::Binding {
                        parser: parsers[&name].clone(),
                        name: s.binding,
                        source: s.source,
                        key_input: sinex_source_core::binding::stored_key_input(
                            &s.input,
                            s.key_input.as_deref(),
                        ),
                        part: s.part,
                        input: s.input.into(),
                        settings,
                    }),
                };
                bound.insert(name, binding);
            }
        }
        Ok(Self(bound))
    }

    fn sources(&self, sequence: &[&Stored]) -> Result<Vec<LocalReplaySource>> {
        sequence.iter().map(|m| self.source(m)).collect()
    }

    fn source(&self, m: &Stored) -> Result<LocalReplaySource> {
        let (parser, _) = m.parsed_with().map_err(Error::refused)?;
        let stored = m.binding.as_ref().and_then(|name| self.0.get(name));
        let binding = match stored {
            Some(Err(reason)) => {
                return Err(Error::bad_request(format!("material {}: {reason}", m.id)));
            }
            // A binding can have materials from more than one format.
            Some(Ok(b)) => sinex_source_core::Binding {
                parser: parser.to_owned(),
                ..b.clone()
            },
            // A producer's material is read here only as the built-in source
            // its frame named, with that source's own parser.
            None => match &m.sent {
                Some(sent) => sources::specs()
                    .into_iter()
                    .find(|spec| spec.name == sent.source && spec.parser == parser)
                    .map(|spec| sinex_source_core::Binding {
                        name: String::new(),
                        source: spec.name.to_owned(),
                        parser: spec.parser.to_owned(),
                        input: Default::default(),
                        key_input: Default::default(),
                        part: None,
                        settings: sinex_source_core::Settings::new(
                            m.host.as_deref().unwrap_or_default(),
                        ),
                    })
                    .ok_or_else(|| Error::bad_request("producer_required"))?,
                None => sources::binding_for_parser(parser, m.host.as_deref().unwrap_or_default())
                    .ok_or_else(|| {
                        Error::bad_request(format!(
                            "material {}: no source has parser {parser}",
                            m.id
                        ))
                    })?,
            },
        };
        let Ok(source) = sources::source_for(&binding) else {
            return Err(Error::bad_request(format!(
                "material {}: cannot initialize the recorded parser with its saved settings",
                m.id
            )));
        };
        Ok(LocalReplaySource {
            source,
            host: stored.map(|_| binding.settings.host),
        })
    }
}

/// Stored parts as lines from a first part through its successors. Parts
/// normally form one line; where a part has several successors, the earliest
/// continues the line and each other starts a line of its own, so every
/// stored part is in exactly one sequence.
fn sequences(stored: &[Stored]) -> Vec<Vec<&Stored>> {
    let by_id: HashMap<Uuid, &Stored> = stored.iter().map(|m| (m.id, m)).collect();
    let mut next: HashMap<Uuid, Vec<&Stored>> = HashMap::new();
    let mut roots = std::collections::VecDeque::new();
    for m in stored {
        match m.previous.filter(|p| by_id.contains_key(p)) {
            Some(p) => next.entry(p).or_default().push(m),
            None => roots.push_back(m),
        }
    }
    for after in next.values_mut() {
        after.sort_by_key(|m| (m.part_index, m.id));
    }
    let mut out = Vec::new();
    while let Some(root) = roots.pop_front() {
        let mut sequence = vec![root];
        let mut at = root.id;
        while let Some(after) = next.get(&at) {
            roots.extend(after[1..].iter().copied());
            sequence.push(after[0]);
            at = after[0].id;
        }
        out.push(sequence);
    }
    out
}

struct AcceptedSequence<'a> {
    parts: Vec<&'a Stored>,
    cut_through: Option<u64>,
}

fn accepted_sequences<'a>(
    stored: &'a [Stored],
    selected: &BTreeSet<Uuid>,
) -> Result<Vec<AcceptedSequence<'a>>> {
    let mut pending = selected.clone();
    let mut accepted = Vec::new();
    for mut parts in sequences(stored) {
        let Some(mut last) = parts.iter().rposition(|m| selected.contains(&m.id)) else {
            continue;
        };
        if parts.iter().any(|m| {
            u64::try_from(m.length)
                .is_ok_and(|length| drivers::sqlite_rows::records_removals(&m.overview, length))
        }) {
            // Later parts can establish removal of an earlier offered row.
            last = parts.len() - 1;
        }
        let cut_through = parts
            .get(last + 1)
            .and_then(|m| m.overview.previous_through);
        parts.truncate(last + 1);
        for m in &parts {
            pending.remove(&m.id);
        }
        accepted.push(AcceptedSequence { parts, cut_through });
    }
    if let Some(missing) = pending.first() {
        return Err(Error::conflict(format!(
            "material {missing} is in no replay sequence"
        )));
    }
    Ok(accepted)
}

/// Keep each material ID once. The ordered digest binds each root, parser
/// input and final cut to the selection without copying manifests into the operation.
fn pin_context(
    saved: &mut Value,
    stored: &[Stored],
    selected: &BTreeSet<Uuid>,
    sequences: &[AcceptedSequence<'_>],
    bindings: &ReplayBindings,
) -> Result<()> {
    saved["context_materials"] = json!(
        stored
            .iter()
            .filter(|m| !selected.contains(&m.id))
            .map(|m| m.id)
            .collect::<Vec<_>>()
    );
    saved["context_identity"] = context_identity(sequences, bindings)?;
    Ok(())
}

fn context_identity(
    sequences: &[AcceptedSequence<'_>],
    bindings: &ReplayBindings,
) -> Result<Value> {
    let mut digest = blake3::Hasher::new();
    serde_json::to_writer(&mut digest, &bindings.0)?;
    for sequence in sequences {
        serde_json::to_writer(&mut digest, &(sequence.parts.len(), sequence.cut_through))?;
        for m in &sequence.parts {
            serde_json::to_writer(
                &mut digest,
                &(
                    m.id,
                    m.input,
                    m.previous,
                    m.part_index,
                    &m.blob,
                    m.length,
                    &m.parser,
                    m.parser_version,
                    &m.manifest_hash,
                    &m.binding,
                    &m.host,
                    m.sent
                        .as_ref()
                        .map(|sent| (&sent.producer, &sent.source, &sent.kind_prefixes)),
                ),
            )?;
        }
    }
    Ok(json!(digest.finalize().to_hex().to_string()))
}

/// A selection filters both the old and new readings. An exception adds
/// only the named new kind to the permission check, never to the selection.
#[derive(Debug, Default)]
struct GrantCheck {
    allowed: BTreeSet<String>,
    denied: BTreeMap<String, usize>,
}

impl GrantCheck {
    fn include(&mut self, other: &Self) {
        self.allowed.extend(other.allowed.iter().cloned());
        for (kind, n) in &other.denied {
            *self.denied.entry(kind.clone()).or_default() += n;
        }
    }

    fn check(&self) -> Result<()> {
        if self.denied.is_empty() {
            return Ok(());
        }
        let denied = self
            .denied
            .iter()
            .map(|(kind, n)| format!("{kind} ({n})"))
            .collect::<Vec<_>>()
            .join(", ");
        let keep = self
            .allowed
            .iter()
            .filter(|k| !self.denied.contains_key(*k))
            .map(|k| format!("--kind {k}"))
            .collect::<Vec<_>>()
            .join(" ");
        let keep = if keep.is_empty() {
            "no offered kind is allowed on every selected material".to_owned()
        } else {
            format!(
                "restrict the same replay with {keep}, which leaves out every other kind it would read"
            )
        };
        let allow = self
            .denied
            .keys()
            .map(|k| format!("--allow-kind {k}"))
            .collect::<Vec<_>>()
            .join(" ");
        Err(Error::refused(format!(
            "material write grant excludes {denied}. No readings replaced. {keep}, or as operator explicitly extend this replay with {allow}"
        )))
    }
}

#[derive(Debug, Default)]
struct Read {
    grants: GrantCheck,
    materials: usize,
    materials_without_events: Vec<MaterialId>,
    events_read: usize,
    failures: usize,
    admitted: usize,
    archived: usize,
    diff: Diff,
}

struct SequenceReader {
    blobs: Blobs,
    sequence: Vec<Stored>,
    parsers: Vec<LocalReplaySource>,
    in_scope: BTreeSet<Uuid>,
    scope: Scope,
    operation: OperationId,
    bytes: HashMap<Uuid, crate::material_access::sealing::ReplayBytes>,
    unlock: Option<crate::material_access::sealing::Unlock>,
    /// How much of the last part its dropped successor records as admitted.
    cut_through: Option<u64>,
}

struct Replacement {
    plan: prepared::Plan,
    read: Read,
    root: Uuid,
    operation: OperationId,
    unlock: Option<crate::material_access::sealing::Unlock>,
    explicit_limit: bool,
}

impl SequenceReader {
    async fn prepare(
        self,
        conn: &mut PgConnection,
        scratch: Option<std::sync::Arc<std::fs::File>>,
    ) -> Result<Replacement> {
        let root = self.sequence[0].id;
        let operation = self.operation;
        let unlock = self.unlock.clone();
        let explicit_limit = self.scope.batch_events.is_some();
        let keys = sinex_store::privacy::StorageKeys::read(conn).await?;
        let file = match scratch {
            Some(file) => file,
            None => prepared::scratch(self.blobs.root())?,
        };
        // Dropping the request closes this receiver, including while the
        // blocking parser is waiting on stored input. Its reader checks it at
        // each read and each prepared batch.
        let (caller, pending) = tokio::sync::oneshot::channel::<()>();
        // Keep only the current manifest and one part of lookahead. A
        // material may have a timestamp and two offsets for every record.
        let parts: Vec<_> = self
            .sequence
            .iter()
            .filter(|m| m.overview.role != sinex_model::MaterialRole::OriginalArchive)
            .map(|m| (m.id, m.manifest_hash.clone()))
            .collect();
        let (send, mut manifests) = tokio::sync::mpsc::channel(1);
        let reading = tokio::task::spawn_blocking(move || -> Result<_> {
            let check: crate::writer::AdmissionCheck = std::sync::Arc::new(move || {
                if caller.is_closed() {
                    Err(Error::refused("replay preparation was cancelled"))
                } else {
                    Ok(())
                }
            });
            self.read(&check, prepared::Builder::new(file, keys), &mut manifests)
        });
        for (id, hash) in parts {
            let Ok(slot) = send.reserve().await else {
                break;
            };
            slot.send(replay::manifest(conn, id, &hash).await);
        }
        drop(send);
        let (mut plan, read) = reading.await??;
        drop(pending);
        plan.prepare(conn, root).await?;
        Ok(Replacement {
            plan,
            read,
            root,
            operation,
            unlock,
            explicit_limit,
        })
    }
}

impl Replacement {
    async fn replace(
        self,
        conn: &mut PgConnection,
        writer: &WriterHandle,
        actor: String,
        compare: bool,
    ) -> Result<Read> {
        let Self {
            mut plan,
            mut read,
            root,
            operation,
            unlock,
            explicit_limit,
        } = self;
        let check: crate::writer::AdmissionCheck = std::sync::Arc::new(move || {
            if let Some(unlock) = &unlock {
                unlock.check()?;
            }
            Ok(())
        });
        let preview_grants = if compare {
            Some(sinex_store::query::current_grants(conn).await?)
        } else {
            None
        };
        let mut removed = BTreeSet::new();
        let mut size = 1;
        while let Some(batches) = plan.next(size)? {
            let (events, failures) = batches.counts();
            let result = writer
                .replay(ReplaySequence {
                    operation,
                    actor: actor.clone(),
                    root,
                    mode: if let Some(grants) = &preview_grants {
                        crate::writer::ReplayMode::Compare(grants.clone())
                    } else {
                        crate::writer::ReplayMode::Apply
                    },
                    batches,
                    check: check.clone(),
                })
                .await;
            let (mut admitted, mut changed) = match result {
                Err(crate::writer::WriteError::Stale(_)) => {
                    // Another continuation committed this range. Its
                    // checkpoint, not our proposed end, decides where to go.
                    if plan.resume(conn, root).await? {
                        continue;
                    }
                    break;
                }
                other => other?,
            };
            let Some(archive) = admitted.first_mut() else {
                // A concurrent continuation already finished the sequence.
                break;
            };
            if !explicit_limit && let Some(&held) = archive.timings.get("replay_transaction") {
                size = crate::writer::next_bulk_size(size, held);
            }
            if compare {
                // Rollback restores a child shared by records on both sides
                // of a cut. Its second simulated archive is not another loss.
                let before = changed.removed.len();
                changed
                    .removed
                    .retain(|c| c.archived_id.is_none_or(|id| removed.insert(id)));
                archive.replay_archived -= before - changed.removed.len();
            }
            read.events_read += events;
            read.failures += failures;
            for outcome in admitted {
                read.admitted += outcome.admitted;
                read.archived += outcome.replay_archived;
            }
            merge(&mut read.diff, changed);
        }
        Ok(read)
    }
}

impl SequenceReader {
    /// Drain materials in order, carrying parser state. A read failure
    /// discards preparation before any replacement reaches admission.
    fn read(
        &self,
        check: &crate::writer::AdmissionCheck,
        mut prepared: prepared::Builder,
        manifests: &mut tokio::sync::mpsc::Receiver<sinex_store::Result<sinex_model::Manifest>>,
    ) -> Result<(prepared::Plan, Read)> {
        let Self {
            blobs,
            sequence,
            parsers,
            in_scope,
            scope,
            operation,
            bytes,
            unlock,
            cut_through,
        } = self;
        let unlock = unlock.as_ref();
        let mut report = Read::default();
        let mut send = |batch, start, bytes| {
            check()?;
            if let Some(unlock) = unlock {
                unlock.check()?;
            }
            prepared.push(batch, start, bytes)
        };
        let whole = scope.event_types.is_none() && scope.from.is_none() && scope.until.is_none();
        let narrowing = ReplayScope {
            materials: Vec::new(),
            event_types: scope.event_types.clone(),
            from: scope.from,
            until: scope.until,
        };
        let mut failed_records = Vec::new();
        let mut read_materials = Vec::new();
        let mut carry = Value::Null;
        let mut removals = drivers::sqlite_rows::ReplayRemovals::default();
        let mut generation: Option<String> = None;
        for (position, (m, parser)) in sequence.iter().zip(parsers).enumerate() {
            let source = &parser.source;
            // A later part read again what the reader had not admitted of this one.
            let admitted = match sequence.get(position + 1) {
                Some(next) => (next.previous == Some(m.id))
                    .then_some(next.overview.previous_through)
                    .flatten(),
                None => *cut_through,
            };
            if m.overview.role == sinex_model::MaterialRole::OriginalArchive {
                continue;
            }
            let bytes = bytes
                .get(&m.id)
                .ok_or_else(|| Error::internal("replay material bytes were not resolved"))?;
            let reference = sinex_model::MaterialRef {
                id: MaterialId(m.id),
                input: m.input.map(sinex_model::InputId),
                blob: m.blob.clone(),
                length: u64::try_from(m.length).map_err(|error| {
                    Error::internal(format!("material {}: negative length: {error}", m.id))
                })?,
                part_index: u32::try_from(m.part_index).map_err(|error| {
                    Error::internal(format!("material {}: negative part: {error}", m.id))
                })?,
                previous_part: m.previous.map(MaterialId),
                parser: m.parsed_with().map_err(Error::refused)?.0.to_owned(),
                parser_version: u32::try_from(m.parsed_with().map_err(Error::refused)?.1).map_err(
                    |error| {
                        Error::internal(format!(
                            "material {}: negative parser version: {error}",
                            m.id
                        ))
                    },
                )?,
                manifest: manifests
                    .blocking_recv()
                    .ok_or_else(|| Error::refused("replay preparation was cancelled"))??,
            };
            let opened = crate::material_access::open_checked(
                blobs,
                &bytes.located,
                reference,
                bytes.key.clone(),
                unlock,
                check.clone(),
            )?;
            let manifest = &opened.reference.manifest;
            let stored = opened.body;
            let mut records = stored.records(manifest, source.spec().framer)?;
            let rows_generation = drivers::sqlite_rows::generation(manifest);
            if rows_generation != generation.as_deref() {
                // A row ID names a row only within one database file.
                removals = drivers::sqlite_rows::ReplayRemovals::default();
                generation = rows_generation.map(str::to_owned);
            }
            if let Some(admitted) = admitted {
                records.retain(|&(_, end)| end as u64 <= admitted);
            }
            let records_at = &records;
            let order = drivers::reading_order(manifest);
            // Chunks are drained one at a time, so a material's events are never
            // all in memory at once. A material out of scope is still read for
            // the carry it passes on.
            let chunks = source
                .drainer(DrainInput {
                    source: source.spec().name,
                    class: source.spec().class,
                    material: MaterialId(m.id),
                    bytes: sinex_source_core::drain::RecordBytes::Reader(&*stored),
                    records: &records,
                    carry: carry.clone(),
                    reading_order: &*order,
                    // Keep the first writer turn small. Later turns combine
                    // adjacent chunks according to measured writer service time.
                    limits: Limits {
                        max_events: usize::try_from(scope.batch_events.unwrap_or(512))
                            .unwrap_or(usize::MAX),
                        max_bytes: 1 << 20,
                    },
                    manifest,
                })
                .map_err(|e| Error::internal(format!("material {}: {e}", m.id)))?;
            let scoped = in_scope.contains(&m.id);
            if scoped {
                report.materials += 1;
            }
            let mut yielded_events = false;
            let mut through = 0;
            for chunk in chunks {
                let chunk =
                    chunk.map_err(|e| Error::internal(format!("material {}: {e}", m.id)))?;
                carry = chunk.carry.clone();
                if !scoped {
                    continue;
                }
                let mut offered = Vec::new();
                let mut records: Vec<RecordOutcome> = chunk
                    .outcomes
                    .into_iter()
                    .filter_map(|outcome| match outcome {
                        RecordOutcome::Events { location, events } => {
                            yielded_events |= !events.is_empty();
                            let events: Vec<_> = events
                                .into_iter()
                                .filter(|e| narrowing.includes(e))
                                .inspect(|event| {
                                    if let Some(prefixes) = m.prefixes() {
                                        let kind = &event.event_type;
                                        if crate::ingress::write_access::matches(prefixes, kind) {
                                            if !report.grants.allowed.contains(kind) {
                                                report.grants.allowed.insert(kind.clone());
                                            }
                                        } else if !scope.allow_kind.contains(kind) {
                                            *report
                                                .grants
                                                .denied
                                                .entry(kind.clone())
                                                .or_default() += 1;
                                        }
                                    }
                                })
                                .collect();
                            if rows_generation.is_some()
                                && !events.is_empty()
                                && let Some(location) = location
                            {
                                offered.push(location);
                            }
                            (!events.is_empty())
                                .then_some(RecordOutcome::Events { location, events })
                        }
                        RecordOutcome::Failure { location, .. } => {
                            failed_records.push(location);
                            whole.then_some(outcome)
                        }
                    })
                    .collect();
                for location in offered.drain(..) {
                    let start = usize::try_from(location.record_offset).map_err(|error| {
                        Error::internal(format!("record offset exceeds address space: {error}"))
                    })?;
                    let end = records_at
                        .binary_search_by_key(&start, |&(start, _)| start)
                        .map(|i| records_at[i].1)
                        .map_err(|index| {
                            Error::internal(format!(
                                "offered record at offset {start} is not framed at index {index}"
                            ))
                        })?;
                    let record = sinex_source_core::drain::RecordBytes::Reader(&*stored)
                        .record(start, end)
                        .map_err(|e| Error::internal(format!("material {}: {e}", m.id)))?;
                    removals.offered(location, &record)?;
                }
                let start = RecordLocation {
                    material: MaterialId(m.id),
                    record_offset: through,
                };
                through = through
                    .max(u64::try_from(chunk.end).map_err(|e| Error::internal(e.to_string()))?);
                let size = through - start.record_offset;
                crate::material_access::sealing::seal_records(&mut records, bytes.key.as_ref())?;
                send(
                    prepared::ReadBatch {
                        source: Some(sinex_model::SourceRef {
                            name: source.spec().name.into(),
                            version: source.spec().parser_version,
                        }),
                        host: parser.host.clone(),
                        records,
                        removals: Vec::new(),
                    },
                    start,
                    size,
                )?;
            }
            let locations = if rows_generation.is_some() {
                removals.withdraw(manifest, &*stored, admitted)?
            } else {
                Vec::new()
            };
            if !locations.is_empty() {
                send(
                    prepared::ReadBatch {
                        source: None,
                        host: None,
                        records: Vec::new(),
                        removals: locations,
                    },
                    RecordLocation {
                        material: MaterialId(m.id),
                        record_offset: through,
                    },
                    0,
                )?;
            }
            if scoped {
                if yielded_events {
                    read_materials.push(MaterialId(m.id));
                } else {
                    report.materials_without_events.push(MaterialId(m.id));
                }
            }
        }
        let scope = ReplayScope {
            materials: read_materials,
            ..narrowing
        };
        Ok((prepared.finish(*operation, scope, failed_records)?, report))
    }
}

fn merge(into: &mut Diff, from: Diff) {
    into.unchanged += from.unchanged;
    into.changed.extend(from.changed);
    into.added.extend(from.added);
    into.removed.extend(from.removed);
}

/// Keep proposed values structured for the same final unlock transform
/// as other API reads. Committed sides are always citable.
fn describe(diff: &Diff, all: bool) -> Vec<Value> {
    let shown = if all { usize::MAX } else { 10 };
    let reference = |id: Uuid| format!("sinex:ev/{id}");
    let mut out = Vec::new();
    for (label, changes) in [
        ("changed", &diff.changed),
        ("added", &diff.added),
        ("removed", &diff.removed),
    ] {
        for c in changes.iter().take(shown) {
            let after = c
                .preview
                .as_ref()
                .map_or_else(|| json!(c.admitted_id.map(reference)), Clone::clone);
            out.push(json!({"change": label, "kind": c.event_type,
                "before": c.archived_id.map(reference), "after": after}));
        }
    }
    out
}

#[cfg(test)]
mod tests;
