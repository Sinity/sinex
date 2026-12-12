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
use sinex_model::{ArchiveRequest, Batch, BatchKind, Event, EventId, Origin, ReadingOrder};
use sqlx::PgConnection;
use uuid::Uuid;

mod archive;
mod classify;
mod derived;
mod kinds;
mod orders;
mod register;
pub mod replacement;
mod write;

pub(crate) use archive::{archive_at, live_chain, position, remove_live, restore_at};
pub use derived::{ComputedKey, DerivedScope, ReadMark, RefusedInput, RefusedWork};
pub(crate) use derived::{mark_dirty, mark_inputs_dirty, mark_selected_dirty};
pub(crate) use register::observed;

/// What a keyed derivation's key function sees of an admitted or archived event.
#[derive(Clone, Debug)]
pub struct KeyInput<'a> {
    pub id: Uuid,
    pub event_type: &'a str,
    pub ts_orig: Option<time::OffsetDateTime>,
    pub payload: &'a Value,
}

/// The time a stored output of a keyed derivation covers, by the payload
/// fields that record it. Admission keeps this range for every live output
/// of the type a batch of the derivation's keys admits
/// (`derivation.outputs`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutputRange {
    pub derivation: &'static str,
    pub output_type: &'static str,
    pub start_field: &'static str,
    pub end_field: &'static str,
    /// A true field means the stored output is still open after its recorded end.
    pub open_field: Option<&'static str>,
    /// A stored output with no end stops overlapping after this field's time.
    pub fence_field: Option<&'static str>,
}

/// A changed input can affect the keys of a derivation whose live outputs of
/// `output_type` cover part of this range.
#[derive(Clone, Debug)]
pub struct AffectedRange {
    pub derivation: &'static str,
    pub output_type: &'static str,
    pub start: time::OffsetDateTime,
    pub end: time::OffsetDateTime,
}

/// The key functions of the keyed derivations, supplied by the daemon, which
/// owns the derivation registry. Admission marks every returned key dirty.
pub trait DirtyKeys: Send + Sync {
    /// Whether keys, affected ranges or neighbours can consume this kind.
    /// Custom implementations remain conservative unless they declare it.
    fn reads_type(&self, _: &str) -> bool {
        true
    }
    /// Every registered producer target for this input. Neighbour selection
    /// does not restrict this mapping to the producer that offered a window.
    fn keys(&self, event: &KeyInput<'_>) -> Vec<(String, Value)>;
    /// Whether the store keeps the events `keys` names this key for, because
    /// the derivation reads the key by that list.
    fn stores_inputs(&self, _derivation: &str, _key: &Value) -> bool {
        false
    }
    /// What the outputs named by [`DirtyKeys::affected_ranges`] cover.
    fn output_ranges(&self) -> Vec<OutputRange> {
        Vec::new()
    }
    fn affected_ranges(&self, _: &KeyInput<'_>) -> Vec<AffectedRange> {
        Vec::new()
    }
    fn nearby_inputs(&self, _: &KeyInput<'_>) -> Vec<crate::derivations::Window> {
        Vec::new()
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
    releasable_blob_kind: Option<&str>,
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
    sqlx::query("SELECT value FROM core.counters WHERE name='commit_seq' FOR UPDATE")
        .execute(&mut *conn)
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
    let kept_batch;
    let batch = match derived::without_superseded_inputs(conn, batch).await? {
        Some((kept, dropped)) => {
            outcome.superseded_input = dropped;
            kept_batch = kept;
            &kept_batch
        }
        None => batch,
    };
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
        BatchKind::Ingress(frame) => frame.material.as_ref(),
        BatchKind::Derived { .. }
        | BatchKind::Api { .. }
        | BatchKind::Replay { .. }
        | BatchKind::ProducerReplay(_) => None,
    };
    let derived = derived::batch_scope(batch)?;
    let mut new_materials = Vec::new();
    if let Some(progress) = registered {
        new_materials.extend(register::source(conn, progress).await?);
        if let Some(material) = &progress.material {
            required_blobs.insert(material.blob.clone());
        }
    }
    outcome.timings.insert("registration", started.elapsed());
    let started = std::time::Instant::now();
    for request in &batch.archive {
        if let ArchiveRequest::Replay {
            scope,
            operation,
            failed_records,
        } = request
        {
            let (archived, dirty) =
                archive::replay_scope(conn, scope, failed_records, *operation, keys).await?;
            outcome.replay_archived += archived;
            outcome.dirty_keys += dirty;
        }
    }

    outcome.timings.insert("replay_archive", started.elapsed());
    let mut events: Vec<Event> = batch.events().cloned().collect();
    let mut declarations = kinds::prepare(conn, batch, &mut events).await?;
    register::built_in_inputs(conn, batch, &events).await?;
    let started = std::time::Instant::now();
    apply_privacy(conn, cache, batch, &mut events).await?;
    orders::assign(conn, batch, &mut events).await?;
    outcome.timings.insert("privacy", started.elapsed());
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

    // This batch owns the offered bytes even when classification suppresses
    // a reading. Kind evaluation, not producer metadata, supplies the names.
    if let Some(kind) = releasable_blob_kind {
        crate::lifecycle::respect_released_blobs(conn, kind, &mut events).await?;
    }
    required_blobs.extend(
        events
            .iter()
            .flat_map(|event| event.owned_blobs.iter().map(|blob| blob.blob.clone())),
    );
    if !events.is_empty() {
        let select_outputs = matches!(
            (&batch.kind, &derived),
            (
                BatchKind::Derived { .. },
                Some((_, DerivedScope::Keys { .. }))
            )
        );
        let classified = classify::stage_and_classify(
            conn,
            &events,
            &new_materials,
            select_outputs,
            &mut outcome,
        )
        .await?;
        let known_materials = classified
            .admit
            .iter()
            .chain(classified.confirmed.iter().map(|(ord, _)| ord))
            .filter_map(|&ord| {
                events[usize::try_from(ord).expect("ord is an event index")].location()
            })
            .map(|(location, _)| location.material.0)
            .filter(|id| !new_materials.contains(id))
            .collect::<std::collections::BTreeSet<_>>();
        let known_materials = known_materials.into_iter().collect::<Vec<_>>();
        archive::require_live_materials(conn, &known_materials, "admitting readings from it")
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
            write::insert_admitted(
                conn,
                batch,
                &events,
                &classified,
                keys,
                &mut outcome,
                &provenance,
            )
            .await?;
        }
        if derived.is_some() {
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
    if let Some((derivation, mut scope)) = derived {
        let public = matches!(&batch.kind, BatchKind::Ingress(_));
        if public
            && let DerivedScope::Keys {
                replaces_at_most: Some(most),
                ..
            } = &mut scope
        {
            *most = most
                .checked_sub(outcome.replaced)
                .ok_or_else(|| replacement::archive_limit(outcome.replaced))?;
        }
        let applied = derived::apply_derived(
            conn,
            derivation,
            scope,
            batch,
            &resolved,
            admitted_reading_order,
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
    outcome.failures = write::record_failures(conn, batch).await?;
    if let BatchKind::Source(progress) = &batch.kind {
        write::save_position(conn, progress).await?;
    }
    if let BatchKind::Ingress(frame) = &batch.kind {
        register::frame(
            conn,
            frame,
            &outcome,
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
    let parents: Vec<Uuid> = batch
        .events()
        .filter_map(|event| match &event.origin {
            Origin::Derived { parents } => Some(parents.iter().map(|id| id.0)),
            Origin::Record { .. } => None,
        })
        .flatten()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    if parents.is_empty() {
        return Ok(vec![]);
    }
    Ok(sqlx::query_scalar!(
        r#"SELECT e.id AS "id!" FROM core.events e WHERE e.id = ANY($1::uuid[])
           AND NOT EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = e.id)
           AND NOT EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = e.id)
           UNION ALL
           SELECT t.event_id FROM core.event_tombstones t WHERE t.event_id = ANY($1::uuid[])
           ORDER BY "id!""#,
        &parents,
    )
    .fetch_all(&mut *conn)
    .await?)
}

fn parent_pages(events: &[Event]) -> impl Iterator<Item = Vec<Uuid>> {
    // Deduplicate before building a SQL array. UUID order also groups nearby
    // chunks; original parent lists are never changed.
    let parents: std::collections::BTreeSet<Uuid> = events
        .iter()
        .filter_map(|event| match &event.origin {
            Origin::Derived { parents } => Some(parents.iter().map(|id| id.0)),
            Origin::Record { .. } => None,
        })
        .flatten()
        .collect();
    let mut parents = parents.into_iter();
    std::iter::from_fn(move || {
        let page: Vec<_> = parents.by_ref().take(PARENT_PAGE).collect();
        (!page.is_empty()).then_some(page)
    })
}

/// Apply the privacy rules to every event, once: reads never apply a rule
/// again.
async fn apply_privacy(
    conn: &mut PgConnection,
    cache: &mut privacy::Cache,
    batch: &Batch,
    events: &mut [Event],
) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    // A derived event is never below the highest class of its parents, so
    // derivation cannot launder a class away.
    // The admission context's session writer claim excludes lifecycle and
    // replacement changes across these pages in this same transaction.
    let mut classes = std::collections::HashMap::new();
    for parents in parent_pages(events) {
        for row in sqlx::query_as::<_, ParentRow>(include_str!("admission/parent_rows.sql"))
            .bind(&parents)
            .persistent(false)
            .fetch_all(&mut *conn)
            .await?
        {
            if !row.live {
                return Err(crate::Error::Invalid(format!(
                    "derived parent {} is not live",
                    row.id
                )));
            }
            classes.insert(row.id, privacy::parse_class(&row.class)?);
        }
    }
    for event in events.iter_mut() {
        if let Origin::Derived { parents } = &event.origin {
            for p in parents {
                let c = classes.get(&p.0).ok_or_else(|| {
                    crate::Error::Invalid(format!(
                        "derived parent {} is not a committed reading",
                        p.0
                    ))
                })?;
                event.class = event.class.max(*c);
            }
        }
    }
    let rules = cache.load(conn).await?;
    for event in events.iter_mut() {
        rules.apply(event)?;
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
    let (sources, types, keys): (Vec<String>, Vec<String>, Vec<String>) = removed
        .iter()
        .map(|&i| {
            let e = &events[i];
            (
                e.source.clone(),
                e.event_type.to_owned(),
                e.equivalence_key.as_ref().expect("filtered").0.clone(),
            )
        })
        .collect();
    let live = sqlx::query!(
        r#"SELECT r.ord AS "ord!", e.class AS "class!"
           FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS r(source, event_type, key, ord)
           JOIN core.live_equivalence l ON l.source = r.source AND l.event_type = r.event_type AND l.equivalence_key = core.encode_equivalence_key(r.key)
           JOIN core.events e ON e.id = l.event_id"#,
        &sources,
        &types,
        &keys,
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
            i64::try_from(l.record_offset)
                .map_err(|_| crate::Error::Invalid("record offset exceeds stored range".into()))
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
