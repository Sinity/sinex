//! Admission: the one way events are stored. One call per batch, inside the
//! caller's transaction:
//!
//! 1. register the source's input, observation, revision and material;
//! 2. apply privacy rules to each payload;
//! 3. stage the events with one `COPY`;
//! 4. classify every staged event in one set-based query against the live side
//!    tables: new, repeat, newer, older, or superseded by a newer reading in
//!    the same batch;
//! 5. allocate one `commit_seq` range for the admitted events;
//! 6. insert events, commit log and side-table rows, archive replaced readings;
//! 7. record failures and the source position;
//! 8. mark dirty keys for keyed derivations whose inputs changed.
//!
//! A replay's request to archive the readings it re-reads runs first, before
//! staging, so the new readings are classified against what remains. A
//! derived batch first drops the outputs whose inputs stopped being live
//! after the derivation read them (a replay or archive in between).
//!
//! The caller commits; events and progress are then saved together.
use crate::{Result, privacy};
use serde_json::Value;
use sinex_model::batch::DerivedScope;
use sinex_model::{ArchiveRequest, Batch, BatchKind, Event, EventId, Origin, ReadingOrder};
use sqlx::PgConnection;
use uuid::Uuid;

mod archive;
mod citations;
mod classify;
mod derived;
mod kinds;
mod orders;
mod register;
pub mod replacement;
mod write;

pub(crate) use archive::{archive_at, live_chain, position, remove_live, restore_at};
pub use citations::producer_replay_materials;
pub(crate) use derived::{KEY_INPUTS_PER_READ, mark_dirty, mark_selected_dirty};
pub use derived::{read_mark, readings_live};
pub(crate) use register::observed;

/// What a keyed derivation's key function sees of an admitted or archived event.
#[derive(Clone, Debug)]
pub struct KeyInput<'a> {
    pub id: Uuid,
    pub event_type: &'a str,
    pub ts_orig: Option<time::OffsetDateTime>,
    pub payload: &'a Value,
}

/// The key functions of the keyed derivations, supplied by the daemon, which
/// owns the derivation registry. Admission marks every returned key dirty.
pub trait DirtyKeys: Send + Sync {
    /// Whether a key function or a recorded read can consume this kind.
    /// Custom implementations remain conservative unless they declare it.
    fn reads_type(&self, _: &str) -> bool {
        true
    }
    /// Every registered producer target for this input. Neighbour selection
    /// does not restrict this mapping to the producer that offered a window.
    fn keys(&self, event: &KeyInput<'_>) -> Vec<(String, Value)>;
    /// The writer begins maintaining a previously deferred list before a
    /// command discovers its history. Eager implementations have no work.
    fn begin_storing_inputs(&self, _derivation: &str) {}
    /// Whether the store keeps the events `keys` names this key for, because
    /// the derivation reads the key by that list.
    fn stores_inputs(&self, _derivation: &str, _key: &Value) -> bool {
        false
    }
    /// Input types to check when newly recorded reads race admission.
    fn input_types(&self, _derivation: &str) -> &'static [&'static str] {
        &[]
    }
    /// Whether this daemon computes `derivation`'s keys. A dirty mark for a
    /// derivation it does not compute (an outside producer's) is never cleared.
    fn computes(&self, _derivation: &str) -> bool {
        true
    }
}

/// No keyed derivations registered.
pub struct NoDerivations;

impl DirtyKeys for NoDerivations {
    fn reads_type(&self, _: &str) -> bool {
        false
    }
    fn keys(&self, _: &KeyInput<'_>) -> Vec<(String, Value)> {
        Vec::new()
    }
}

/// Counts of what admission did with one batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub admitted: usize,
    /// Same content as the live reading: suppressed.
    pub repeats: usize,
    /// Newer readings that replaced (and archived) a live one.
    pub replaced: usize,
    /// Older readings of a record that has a newer live reading: suppressed.
    pub older: usize,
    /// Superseded by a newer reading of the same record in this batch.
    pub superseded: usize,
    /// Derived outputs dropped because an input they cite stopped being live
    /// after the derivation read it; the replacement input gets its own.
    pub superseded_input: usize,
    pub failures: usize,
    pub dirty_keys: usize,
    /// Live readings a replay archived before admitting its new readings.
    pub replay_archived: usize,
    /// Readings admission made for records their source dropped, one per
    /// live reading of each: offered beside the batch's own events.
    pub removed_at_source: usize,
    /// The commit sequence range given to admitted events.
    pub commit_seq: Option<(i64, i64)>,
    pub admitted_ids: Vec<EventId>,
    pub registered_kinds: Vec<(sinex_model::KindRef, String)>,
    /// Monotonic stage durations, without payloads or database identities.
    pub timings: std::collections::BTreeMap<&'static str, std::time::Duration>,
}

impl Outcome {
    pub fn counts(&self) -> sinex_model::AdmissionCounts {
        sinex_model::AdmissionCounts {
            admitted: self.admitted,
            repeats: self.repeats,
            replaced: self.replaced,
            older: self.older,
            superseded: self.superseded,
            superseded_input: self.superseded_input,
            failures: self.failures,
            dirty_keys: self.dirty_keys,
            replay_archived: self.replay_archived,
            removed_at_source: self.removed_at_source,
        }
    }

    pub fn from_counts(counts: sinex_model::AdmissionCounts) -> Self {
        let sinex_model::AdmissionCounts {
            admitted,
            repeats,
            replaced,
            older,
            superseded,
            superseded_input,
            failures,
            dirty_keys,
            replay_archived,
            removed_at_source,
        } = counts;
        Self {
            admitted,
            repeats,
            replaced,
            older,
            superseded,
            superseded_input,
            failures,
            dirty_keys,
            replay_archived,
            removed_at_source,
            ..Self::default()
        }
    }
}

// Borrowed outcomes add counts and positions; callers take request IDs separately.
impl std::ops::AddAssign<&Outcome> for Outcome {
    fn add_assign(&mut self, other: &Self) {
        self.admitted += other.admitted;
        self.repeats += other.repeats;
        self.replaced += other.replaced;
        self.older += other.older;
        self.superseded += other.superseded;
        self.superseded_input += other.superseded_input;
        self.failures += other.failures;
        self.dirty_keys += other.dirty_keys;
        self.replay_archived += other.replay_archived;
        self.removed_at_source += other.removed_at_source;
        for (&stage, &elapsed) in &other.timings {
            *self.timings.entry(stage).or_default() += elapsed;
        }
        if let Some((start, end)) = other.commit_seq {
            self.commit_seq = Some(match self.commit_seq {
                Some((first, last)) => (first.min(start), last.max(end)),
                None => (start, end),
            });
        }
    }
}

impl std::ops::AddAssign for Outcome {
    fn add_assign(&mut self, other: Self) {
        *self += &other;
        self.admitted_ids.extend(other.admitted_ids);
        self.registered_kinds.extend(other.registered_kinds);
    }
}

/// Admit `batch` inside the caller's open transaction.
pub(crate) async fn admit(
    conn: &mut PgConnection,
    cache: &mut privacy::Cache,
    batch: &Batch,
    keys: &dyn DirtyKeys,
    replay_receipt: Option<i64>,
) -> Result<(
    Outcome,
    std::collections::BTreeSet<String>,
    Option<crate::held_keys::HoldChange>,
)> {
    let mut required_blobs = std::collections::BTreeSet::new();
    let mut hold_change = None;
    if matches!(batch.kind, BatchKind::ProducerReplay(_)) != replay_receipt.is_some() {
        return Err(crate::Error::Invalid(
            "producer replay readings require their enclosing receipt".into(),
        ));
    }
    if let BatchKind::Ingress(frame) = &batch.kind {
        if frame.frame.is_empty() {
            return Err(crate::Error::Invalid("ingress frame needs a name".into()));
        }
        if let Some(outcome) = register::recorded(conn, frame).await? {
            return Ok((outcome, required_blobs, None));
        }
    }
    let head: i64 =
        sqlx::query_scalar("SELECT value FROM core.counters WHERE name='commit_seq' FOR UPDATE")
            .fetch_one(&mut *conn)
            .await?;
    // The frame number is reserved only after the identical-retry lookup.
    // Its deferred FK lets immutable event rows cite the final frame row on first insert.
    let frame_number = match &batch.kind {
        BatchKind::Ingress(_) => Some(crate::commit_log::reserve_frame_number(conn).await?),
        BatchKind::ProducerReplay(_) => replay_receipt,
        _ => None,
    };
    let provenance = register::provenance(conn, batch, frame_number).await?;
    let mut outcome = Outcome::default();
    let started = std::time::Instant::now();
    let mut parents = None;
    let kept_batch;
    let batch = match derived::without_superseded_inputs(conn, batch, &mut parents).await? {
        Some((kept, dropped)) => {
            outcome.superseded_input = dropped;
            kept_batch = kept;
            &kept_batch
        }
        None => batch,
    };
    let parent_check = started.elapsed();
    if let BatchKind::Ingress(frame) = &batch.kind
        && frame.refusal.is_none()
        && !frame.declarations.is_empty()
    {
        let family = frame.family.as_deref().ok_or_else(|| {
            crate::Error::Invalid("producer declaration has no configured family".into())
        })?;
        outcome.registered_kinds =
            sinex_schema::kinds::register(conn, family, &frame.declarations).await?;
    }
    // The live reading each offered event ends as: itself when admitted, the
    // reading it repeats when suppressed. A derived batch's keys own these.
    let mut resolved: Vec<Option<Uuid>> = Vec::new();
    let mut admitted_reading_order = None;

    if let BatchKind::Ingress(frame) = &batch.kind
        && frame
            .material
            .as_ref()
            .is_some_and(|p| !p.data_keys.is_empty() || !p.carry.is_null())
    {
        return Err(crate::Error::Invalid(
            "producers cannot send export-archive source state (data keys or carry)".into(),
        ));
    }
    let started = std::time::Instant::now();
    let registered: Option<&sinex_model::SourceProgress> = match &batch.kind {
        BatchKind::Source(progress) => Some(progress),
        BatchKind::Ingress(frame) => {
            if let Some(progress) = &frame.material
                && progress.source != frame.built_in_source
            {
                return Err(crate::Error::MaterialSource);
            }
            frame.material.as_ref()
        }
        BatchKind::Derived { .. }
        | BatchKind::Api { .. }
        | BatchKind::Replay { .. }
        | BatchKind::ProducerReplay(_) => None,
    };
    let new = if let Some(progress) = registered {
        if let Some(material) = &progress.material {
            required_blobs.insert(material.blob.clone());
        }
        register::source(conn, progress).await?
    } else {
        None
    };
    let mut events: Vec<Event> = batch.events().cloned().collect();
    let mut declarations = kinds::prepare(conn, batch, &mut events).await?;
    let failures = citations::check(
        conn,
        batch,
        new,
        &events,
        provenance.source_version.is_some(),
    )
    .await?;
    outcome.timings.insert("registration", started.elapsed());
    let started = std::time::Instant::now();
    for request in &batch.archive {
        if let ArchiveRequest::Replay {
            offsets,
            scope,
            operation,
            failed_records,
        } = request
        {
            // The archive can make another parent stale in this transaction.
            parents = None;
            let (archived, dirty) =
                archive::replay_scope(conn, scope, offsets, failed_records, *operation, keys)
                    .await?;
            outcome.replay_archived += archived;
            outcome.dirty_keys += dirty;
        }
    }

    outcome.timings.insert("replay_archive", started.elapsed());
    let started = std::time::Instant::now();
    apply_privacy(conn, cache, batch, &mut events, parents).await?;
    orders::assign(conn, batch, &mut events).await?;
    outcome
        .timings
        .insert("privacy", parent_check + started.elapsed());
    let started = std::time::Instant::now();
    outcome.removed_at_source = removed_at_source(conn, batch, &mut events).await?;
    let missing: Vec<_> = events
        .iter()
        .map(Event::kind_ref)
        .filter(|r| !declarations.contains_key(r))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let added = sinex_schema::kinds::load(conn, &missing).await?;
    if missing.iter().any(|r| !added.contains_key(r)) {
        return Err(crate::Error::Invalid(
            "a removal cites an unavailable declaration".into(),
        ));
    }
    declarations.extend(added);
    outcome
        .timings
        .insert("removed_at_source", started.elapsed());

    crate::lifecycle::respect_released_blobs(conn, &mut events).await?;
    if !events.is_empty() {
        let select_outputs = matches!(
            &batch.kind,
            BatchKind::Derived {
                scope: DerivedScope::Keys { .. },
                ..
            }
        );
        let classified = classify::stage_and_classify(
            conn,
            &events,
            new.map(|m| m.id.0).as_slice(),
            select_outputs,
            &mut outcome,
        )
        .await?;
        match &batch.kind {
            BatchKind::Ingress(frame) => {
                replacement::check_classified(conn, frame.replace.as_ref(), &events, &classified)
                    .await?;
            }
            BatchKind::ProducerReplay(_) => {
                replacement::check_classified(conn, None, &events, &classified).await?;
            }
            _ => {}
        }
        let started = std::time::Instant::now();
        write::advance_heads(conn, &classified).await?;
        orders::retain_suppressed(conn, batch, &events, &classified.ahead).await?;
        outcome.timings.insert("advance_heads", started.elapsed());
        let started = std::time::Instant::now();
        sqlx::query!(
            "DELETE FROM admission_stage AS staged
             WHERE NOT EXISTS (SELECT 1 FROM unnest($1::bigint[]) AS admitted(ord)
               WHERE admitted.ord = staged.ord)",
            &classified.admit
        )
        .execute(&mut *conn)
        .await?;
        outcome.timings.insert("discard", started.elapsed());
        let started = std::time::Instant::now();
        classify::keep_known(conn, &mut events, &classified.replaced, &declarations).await?;
        outcome.timings.insert("keep_known", started.elapsed());
        if !classified.admit.is_empty() {
            required_blobs.extend(
                write::insert_admitted(
                    conn,
                    batch,
                    &events,
                    &classified,
                    keys,
                    &mut outcome,
                    &provenance,
                )
                .await?,
            );
        }
        if matches!(&batch.kind, BatchKind::Derived { .. }) {
            admitted_reading_order = classified
                .admit
                .iter()
                .map(|ord| {
                    events[usize::try_from(*ord).expect("ord is an index")]
                        .reading_order
                        .0
                })
                .max();
        }
        resolved = classified.resolved;
    }

    let started = std::time::Instant::now();
    let replacement;
    let derived = match &batch.kind {
        BatchKind::Derived { derivation, scope } => Some((derivation, scope)),
        BatchKind::Ingress(frame) => match &frame.replace {
            Some(r) => {
                replacement = derived::replacement_scope(r, outcome.replaced)?;
                Some((&r.derivation, &replacement))
            }
            None => None,
        },
        _ => None,
    };
    if let Some((derivation, scope)) = derived {
        let public = matches!(&batch.kind, BatchKind::Ingress(_));
        let applied = derived::apply_derived(
            conn,
            derivation,
            scope,
            batch,
            &resolved,
            (admitted_reading_order, head),
            keys,
        )
        .await
        .map_err(|error| match error {
            crate::Error::ArchiveFirst(gone) if public => {
                replacement::archive_limit(outcome.replaced + gone.len())
            }
            other => other,
        })?;
        outcome.dirty_keys += applied.dirty;
        hold_change = applied.hold_change;
        if public && let Some(position) = applied.archived_at {
            let first = outcome.commit_seq.map_or(position, |(first, _)| first);
            outcome.commit_seq = Some((first, position));
        }
    }
    outcome.timings.insert("derived", started.elapsed());
    let started = std::time::Instant::now();
    write::record_failures(conn, batch.run, &failures).await?;
    outcome.failures = failures.len();
    if let BatchKind::Source(progress) = &batch.kind {
        write::save_position(conn, progress).await?;
    }
    if let BatchKind::Ingress(frame) = &batch.kind {
        register::frame(
            conn,
            frame,
            &batch.records,
            &outcome,
            &provenance,
            frame_number.expect("named frame reserved its frame number"),
        )
        .await?;
    }
    outcome.timings.insert("progress", started.elapsed());
    Ok((outcome, required_blobs, hold_change))
}

// A transfer page bounds PostgreSQL's compressed-array planning, not the number
// of parents checked. Keep the existing 256-ID admission page size.
const PARENT_PAGE: usize = 256;

#[derive(sqlx::FromRow)]
struct ParentRow {
    id: Uuid,
    class: String,
    #[sqlx(rename = "live!")]
    live: bool,
}

/// The committed readings `batch` cites as derived parents that are no
/// longer live. A planned write checks them before admission, so a parent
/// archived after the plan read it is a conflict the producer reads again
/// over, rather than the frame's refusal.
pub async fn parents_not_live(conn: &mut PgConnection, batch: &Batch) -> Result<Vec<Uuid>> {
    let parents: Vec<Uuid> = parent_ids(batch.events()).into_iter().collect();
    if parents.is_empty() {
        return Ok(vec![]);
    }
    Ok(sqlx::query_scalar!(
        r#"SELECT e.id AS "id!" FROM core.events e WHERE e.id = ANY($1::uuid[])
           AND NOT CASE WHEN e.equivalence_key IS NULL THEN
               EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = e.id)
           ELSE
               EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = e.id)
           END
           UNION ALL
           SELECT t.event_id FROM core.event_tombstones t WHERE t.event_id = ANY($1::uuid[])
           ORDER BY "id!""#,
        &parents,
    )
    .fetch_all(&mut *conn)
    .await?)
}

fn parent_ids<'a>(events: impl IntoIterator<Item = &'a Event>) -> std::collections::BTreeSet<Uuid> {
    // Deduplicate before building a SQL array. UUID order also groups nearby
    // chunks; original parent lists are never changed.
    events
        .into_iter()
        .filter_map(|event| match &event.origin {
            Origin::Derived { parents } => Some(parents.iter().map(|id| id.0)),
            Origin::Record { .. } => None,
        })
        .flatten()
        .collect()
}

fn parent_pages<'a>(
    events: impl IntoIterator<Item = &'a Event>,
) -> impl Iterator<Item = Vec<Uuid>> {
    let mut parents = parent_ids(events).into_iter();
    std::iter::from_fn(move || {
        let page: Vec<_> = parents.by_ref().take(PARENT_PAGE).collect();
        (!page.is_empty()).then_some(page)
    })
}

#[derive(Default)]
struct Parents {
    live: std::collections::HashMap<Uuid, sinex_model::Class>,
    unavailable: std::collections::HashMap<Uuid, &'static str>,
}

// The writer claim excludes concurrent lifecycle and replacement changes.
// Check classes and liveness together, even when the archive mark moved.
async fn read_parents<'a>(
    conn: &mut PgConnection,
    events: impl IntoIterator<Item = &'a Event>,
) -> Result<Parents> {
    let mut result = Parents::default();
    for parents in parent_pages(events) {
        let rows = sqlx::query_as::<_, ParentRow>(include_str!("admission/parent_rows.sql"))
            .bind(&parents)
            .persistent(false)
            .fetch_all(&mut *conn)
            .await?;
        let missing = rows.len() < parents.len();
        for row in rows {
            if row.live {
                result
                    .live
                    .insert(row.id, privacy::parse_class(&row.class)?);
            } else {
                result.unavailable.insert(row.id, "not live");
            }
        }
        if missing {
            for id in parents {
                if !result.live.contains_key(&id) {
                    result
                        .unavailable
                        .entry(id)
                        .or_insert("not a committed reading");
                }
            }
        }
    }
    Ok(result)
}

/// Apply the privacy rules to every event, once: reads never apply a rule
/// again.
async fn apply_privacy(
    conn: &mut PgConnection,
    cache: &mut privacy::Cache,
    batch: &Batch,
    events: &mut [Event],
    checked: Option<Parents>,
) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let checked = match checked {
        Some(checked) => checked,
        None => read_parents(conn, events.iter()).await?,
    };
    // A derived event is never below the highest class of its parents.
    for event in events.iter_mut() {
        if let Origin::Derived { parents } = &event.origin {
            for p in parents {
                let c = checked.live.get(&p.0).ok_or_else(|| {
                    let why = checked
                        .unavailable
                        .get(&p.0)
                        .copied()
                        .unwrap_or("not a committed reading");
                    crate::Error::Invalid(format!("derived parent {} is {why}", p.0))
                })?;
                event.class = event.class.max(*c);
            }
        }
    }
    let rules = cache.load(conn).await?;
    for event in events.iter_mut() {
        rules.protect_for_storage(event)?;
    }
    keep_removed_class(conn, events).await?;
    sqlx::query!(
        "UPDATE core.runs SET privacy_rules_seq = $2 WHERE id = $1 AND privacy_rules_seq IS DISTINCT FROM $2",
        batch.run.0,
        rules.seq
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Outside staging, send only the declared key fields needed for live
/// index locality. In particular, never send the recorded terminal output.
fn live_position(event: &Event) -> Option<String> {
    let (a, b) = match event.event_type.as_str() {
        "journal.entry" => {
            return Some(serde_json::json!({"cursor":event.payload.get("cursor")}).to_string());
        }
        "terminal.output" => ("recording", "sequence"),
        "pointer.moved" | "pointer.scrolled" => ("session", "logged_at"),
        _ => return None,
    };
    Some(serde_json::json!({(a): event.payload.get(a), (b): event.payload.get(b)}).to_string())
}

/// A reading that records a removal is never of a lower class than the live
/// reading it removes, so lowering a class later cannot reveal what was
/// removed.
async fn keep_removed_class(conn: &mut PgConnection, events: &mut [Event]) -> Result<()> {
    let removed: Vec<usize> = events
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e.record_state == sinex_model::RecordState::Removed && e.equivalence_key.is_some()
        })
        .map(|(i, _)| i)
        .collect();
    if removed.is_empty() {
        return Ok(());
    }
    let (sources, types, keys, positions): (Vec<_>, Vec<_>, Vec<_>, Vec<_>) = removed
        .iter()
        .map(|&i| {
            let e = &events[i];
            (
                e.source.clone(),
                e.event_type.to_owned(),
                e.equivalence_key.as_ref().expect("filtered").0.clone(),
                live_position(e),
            )
        })
        .collect();
    let live = sqlx::query!(
        r#"SELECT r.ord AS "ord!", e.class AS "class!"
           FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]) WITH ORDINALITY AS r(source, event_type, key, position, ord)
           JOIN core.live_equivalence l ON l.source = r.source AND l.event_type = r.event_type AND l.equivalence_key = ANY(core.live_keys(r.event_type, r.key, r.position::jsonb))
           JOIN core.events e ON e.id = l.event_id"#,
        &sources,
        &types,
        &keys,
        &positions as &[Option<String>],
    )
    .fetch_all(&mut *conn)
    .await?;
    for row in live {
        let class = privacy::parse_class(&row.class)?;
        let event =
            &mut events[removed[usize::try_from(row.ord - 1).expect("ordinality is positive")]];
        event.class = event.class.max(class);
    }
    Ok(())
}

/// Records the source dropped: a newer reading of each live one, removed.
/// Built from the stored reading, whose privacy rules already applied.
/// Returns how many readings it added.
async fn removed_at_source(
    conn: &mut PgConnection,
    batch: &Batch,
    events: &mut Vec<Event>,
) -> Result<usize> {
    let locations: std::collections::BTreeSet<_> = batch
        .archive
        .iter()
        .filter_map(|request| match request {
            ArchiveRequest::RemovedAtSource { locations } => Some(locations),
            ArchiveRequest::Replay { .. } => None,
        })
        .flatten()
        .collect();
    if locations.is_empty() {
        return Ok(0);
    }
    let materials: Vec<_> = locations.iter().map(|l| l.material.0).collect();
    let offsets: Vec<_> = locations
        .iter()
        .map(|l| {
            i64::try_from(l.record_offset).map_err(|error| {
                crate::Error::Invalid(format!("record offset exceeds stored range: {error}"))
            })
        })
        .collect::<Result<_>>()?;
    let readings = sqlx::query_file_as!(
        crate::event_row::EventRow,
        "src/admission/withdrawals.sql",
        &materials,
        &offsets,
    )
    .fetch_all(conn)
    .await?;
    let count = readings.len();
    for row in readings {
        let order = row.reading_order.checked_add(1).ok_or_else(|| {
            crate::Error::Invalid("source removal exceeds the stored reading order range".into())
        })?;
        let live = Event::try_from(row)?;
        let mut hash = blake3::Hasher::new();
        hash.update(&live.record_hash);
        hash.update(b"removed at source");
        events.push(Event {
            id: EventId::new(),
            reading_order: ReadingOrder(order),
            record_hash: *hash.finalize().as_bytes(),
            record_state: sinex_model::RecordState::Removed,
            replace: Some(sinex_model::ReplaceRule::ReplaceWhenNewer),
            validation: sinex_model::Validation::Unvalidated,
            ..live
        });
    }
    Ok(count)
}

#[cfg(test)]
mod tests;
