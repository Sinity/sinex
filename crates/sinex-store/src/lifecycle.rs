//! The lifecycle: archive (live to archived), restore (archived to live),
//! tombstone (archived to tombstoned, irreversible) and undo (the inverse of
//! an earlier operation), each over a scope, moving whole provenance chains.
//!
//! An operation runs in batches. Each batch is one writer transaction: it
//! takes the next roots of the scope after the saved position (ordered by
//! event ID, selected up to the commit position the operation started at),
//! takes their whole chains, checks every refusal, moves them and saves the
//! position and counts. Live admission is served between batches. A refusal
//! before the first batch commits changes and records nothing; a refusal
//! later ends the operation `stopped_early`, and resuming continues from the
//! saved position. A comparison runs the same selection and checks and writes
//! nothing.
//!
//! Chains:
//! - archive takes a root and every live descendant;
//! - restore takes a root and the descendants that left in the same move;
//!   keyed derivation outputs among them stay archived and their keys are
//!   derived again from what is live;
//! - tombstone takes a root and every descendant, all of which must already
//!   be archived; the readings become skeletons;
//! - undo of an operation archives what it made live (readings it restored or
//!   admitted) and then restores what it archived. That one rule undoes an
//!   archive, a restore, a replay and an undo.
//!
//! Keys dirtied by an operation are held until it ends, so no aggregate is
//! derived between two of its batches.
//!
//! Walks use the parent blocks (`sinex_schema::parent_blocks`) and visit each
//! distinct neighbour once. Archive selects each complete live chain once and
//! uses that selection for dirty keys, archive history and live-row removal;
//! payloads are read only for kinds a registered keyed derivation consumes,
//! and every key a selected member's output belongs to is marked dirty, even
//! without a current consumer. Restore checks record conflicts before writing
//! history, then groups the IDs that insert returned, in ID order: each group
//! shares one event read across source counts, both live tables, intervals and
//! dirty inputs, and neighbour windows run after every group restored its live
//! rows, all at the batch's one commit position.
use crate::admission::{
    DirtyKeys, archive_at, live_chain, mark_dirty, mark_selected_dirty, position, remove_live,
    restore_at,
};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use sinex_model::lifecycle::{Act, OperationResult, Scope};
use sinex_model::{ArchiveReason, DbCheck, OperationId};
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;
use uuid::Uuid;

mod grants;
pub use grants::{check_receipt_grants, check_scope_grants, check_scope_owner};
mod bytes;
mod materials;
mod owned_blobs;
mod select;
pub use bytes::remove_unreferenced;
pub(crate) use owned_blobs::respect_released_blobs;

/// Retry a batch outside the writer after an index update has held it back.
pub const READ_MODEL_RETRY_INTERVAL: Duration = Duration::from_millis(250);
pub use owned_blobs::{OwnedBlobRelease, owned_blob_removed, release_owned_blob};

/// An operation as the engine runs it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Operation {
    pub id: OperationId,
    pub act: Act,
    /// Computed by the daemon from the caller; never supplied by a request.
    pub actor: String,
    pub scope: Scope,
    /// The commit position the operation selects up to, fixed when it began,
    /// so a resumed operation selects what the uninterrupted one would.
    pub start_seq: i64,
}

/// Subjects and their accepted cut, independent of the operation that uses them.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Population {
    pub scope: Scope,
    pub count: u64,
    pub position: i64,
}

/// The saved position: the phase (an undo has two: archive, then restore),
/// the last root moved in it, and how many batches committed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    pub phase: u8,
    pub after: Option<Uuid>,
    pub batches: u64,
}

/// What an operation moved, or a comparison would move.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    /// Readings archived, by event type.
    pub archived: BTreeMap<String, u64>,
    /// Readings restored, by event type.
    pub restored: BTreeMap<String, u64>,
    /// Readings tombstoned, by event type.
    pub tombstoned: BTreeMap<String, u64>,
    /// Keyed aggregate readings left archived, their keys derived again.
    pub derived_again: u64,
    /// Materials whose status changed.
    pub materials: u64,
    /// Stored bytes marked for removal: no other material or event holds them.
    pub bytes_removed: u64,
    /// Materials tombstoned whose bytes another material still holds.
    pub bytes_kept: Vec<Uuid>,
}

impl Counts {
    pub fn add(&mut self, other: &Counts) {
        for (into, from) in [
            (&mut self.archived, &other.archived),
            (&mut self.restored, &other.restored),
            (&mut self.tombstoned, &other.tombstoned),
        ] {
            for (kind, n) in from {
                *into.entry(kind.clone()).or_default() += n;
            }
        }
        self.derived_again += other.derived_again;
        self.materials += other.materials;
        self.bytes_removed += other.bytes_removed;
        self.bytes_kept.extend(other.bytes_kept.iter().copied());
    }
}

/// Why one member cannot move.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refusal {
    /// The event or material that cannot move.
    pub member: Uuid,
    pub reason: String,
    /// A blocker named by the explanation, outside the selected population.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub related_event: Option<Uuid>,
}

impl Refusal {
    fn related_event(&self) -> Result<Option<Uuid>> {
        if self.related_event.is_some() {
            return Ok(self.related_event);
        }
        let reference = self
            .reason
            .strip_prefix("another reading of the record, ")
            .and_then(|rest| rest.strip_suffix(", is live; archive it first"))
            .or_else(|| {
                self.reason
                    .strip_prefix("its parent ")
                    .and_then(|rest| rest.strip_suffix(" would not be live"))
            });
        // Receipts that predate the typed ref kept these two IDs only
        // in the explanation. Their disclosure still needs a grant.
        // A malformed reference cannot establish a grant. Do not disclose
        // any part of the protected identifier through a UUID diagnostic.
        let Ok(id) = reference.map(Uuid::parse_str).transpose() else {
            return Err(Error::LifecycleGrant);
        };
        Ok(id)
    }

    fn extend_disclosed_events(refusals: &[Self], events: &mut Vec<Uuid>) -> Result<()> {
        for refusal in refusals {
            events.push(refusal.member);
            events.extend(refusal.related_event()?);
        }
        Ok(())
    }
}

/// What one batch did.
#[derive(Debug)]
pub enum Step {
    /// An index update holds a conflicting lock. Roll back and resubmit the
    /// same roots. No progress or refusal is recorded.
    ReadModelsBusy,
    Moved {
        progress: Progress,
        counts: Counts,
        /// The operation has nothing left to move and ended `ok`.
        done: bool,
        /// Stored bytes to punch once the transaction commits.
        remove: Vec<String>,
    },
    Refused {
        /// The committed prefix, even when the caller last saw an older one.
        progress: Progress,
        refusals: Vec<Refusal>,
    },
}

/// The kind of a recorded operation (`archive`, `replay`, …), if it exists.
pub async fn operation_kind(conn: &mut PgConnection, id: OperationId) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar!("SELECT kind FROM core.operations WHERE id = $1", id.0)
            .fetch_optional(conn)
            .await?,
    )
}

/// Committed progress and whether it ended successfully, read at the writer
/// boundary before a caller's previously prepared batch is applied.
pub async fn saved_progress(
    conn: &mut PgConnection,
    id: OperationId,
) -> Result<Option<(Progress, bool)>> {
    let row = sqlx::query!(
        r#"SELECT progress,COALESCE(result='ok',false) AS "done!" FROM core.operations WHERE id=$1"#,
        id.0
    ).fetch_optional(conn).await?;
    row.map(|row| -> Result<_> {
        let progress = serde_json::from_value(row.progress)
            .map_err(|error| Error::Invalid(format!("lifecycle progress: {error}")))?;
        Ok((progress, row.done))
    })
    .transpose()
}

/// One recorded lifecycle result, including every batch of an interrupted
/// operation. Read together so a receipt cannot combine different versions.
pub struct RecordedOperation {
    pub progress: Progress,
    pub result: Option<String>,
    pub counts: Counts,
    pub refusals: Vec<Refusal>,
}

pub async fn recorded(
    conn: &mut PgConnection,
    id: OperationId,
) -> Result<Option<RecordedOperation>> {
    let row = sqlx::query!(
        "SELECT result,progress,counts,refusals FROM core.operations WHERE id=$1",
        id.0
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| -> Result<_> {
        Ok(RecordedOperation {
            progress: serde_json::from_value(row.progress)
                .map_err(|error| Error::Invalid(format!("lifecycle progress: {error}")))?,
            result: row.result,
            counts: serde_json::from_value(row.counts)
                .map_err(|error| Error::Invalid(format!("lifecycle counts: {error}")))?,
            refusals: serde_json::from_value(row.refusals)
                .map_err(|error| Error::Invalid(format!("lifecycle refusals: {error}")))?,
        })
    })
    .transpose()
}

/// Start an operation: its start position is the newest commit now.
pub async fn begin(
    conn: &mut PgConnection,
    act: Act,
    actor: &str,
    scope: Scope,
) -> Result<Operation> {
    begin_at(act, actor, scope, crate::query::current_seq(conn).await?)
}

/// Start an operation with the cut already accepted by its subject resolver.
pub fn begin_at(act: Act, actor: &str, scope: Scope, start_seq: i64) -> Result<Operation> {
    match (act, &scope) {
        (
            Act::Tombstone,
            Scope::MaterialOnly {
                after: Some(after),
                before: Some(before),
                ..
            },
        ) if after >= before => {
            return Err(Error::Invalid("the time range is empty".into()));
        }
        (Act::Tombstone, Scope::MaterialOnly { .. }) => {}
        (_, Scope::MaterialOnly { .. }) => {
            return Err(Error::Invalid(
                "material-only scope requires tombstone".into(),
            ));
        }
        (Act::Undo, Scope::Operation { .. }) => {}
        (Act::Undo, _) => return Err(Error::Invalid("undo takes an operation".into())),
        (Act::Archive, Scope::Operation { .. }) => {
            return Err(Error::Invalid(
                "archive takes references, a query, materials, a run or a source; undo reverses an operation".into(),
            ));
        }
        _ => {}
    }
    Ok(Operation {
        id: OperationId::new(),
        act,
        actor: actor.to_owned(),
        scope,
        start_seq,
    })
}

/// The latest unfinished operation over the same actor, act and scope.
pub async fn unfinished(
    conn: &mut PgConnection,
    act: Act,
    actor: &str,
    scope: &Scope,
) -> Result<Option<OperationId>> {
    let value = serde_json::to_value(scope).expect("scopes serialize");
    Ok(sqlx::query_scalar!(
        "SELECT id FROM core.operations WHERE actor=$1 AND kind=$2 AND scope=$3 AND result IS DISTINCT FROM 'ok' ORDER BY at DESC LIMIT 1",
        actor, act.as_db(), value
    ).fetch_optional(conn).await?.map(OperationId))
}

/// A stored operation and its saved position, to resume it. Only one that
/// has not ended `ok` resumes.
pub async fn stored(conn: &mut PgConnection, id: OperationId) -> Result<(Operation, Progress)> {
    let row = sqlx::query!(
        "SELECT kind, actor, scope, start_seq, result, progress FROM core.operations WHERE id = $1",
        id.0
    )
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| Error::NotFound(format!("no operation {}", id.0)))?;
    let act = [Act::Archive, Act::Restore, Act::Tombstone, Act::Undo]
        .into_iter()
        .find(|act| act.as_db() == row.kind)
        .ok_or_else(|| {
            Error::Invalid(format!(
                "operation {} is a {}, which does not resume here",
                id.0, row.kind
            ))
        })?;
    if row.result.as_deref() == Some(OperationResult::Ok.as_db()) {
        return Err(Error::Invalid(format!(
            "operation {} already ended ok",
            id.0
        )));
    }
    let scope = serde_json::from_value(row.scope)
        .map_err(|e| Error::Invalid(format!("operation {}: scope: {e}", id.0)))?;
    let progress = serde_json::from_value(row.progress)
        .map_err(|e| Error::Invalid(format!("operation {}: progress: {e}", id.0)))?;
    Ok((
        Operation {
            id,
            act,
            actor: row.actor,
            scope,
            start_seq: row
                .start_seq
                .ok_or_else(|| Error::Invalid(format!("operation {} has no start", id.0)))?,
        },
        progress,
    ))
}

/// The phases of an act, each moving roots in one direction.
fn phases(act: Act) -> &'static [Phase] {
    match act {
        Act::Archive => &[Phase::Archive],
        Act::Restore => &[Phase::Restore],
        Act::Tombstone => &[Phase::Tombstone],
        Act::Undo => &[Phase::ArchiveMadeLive, Phase::Restore],
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Archive,
    /// Undo: archive what the target operation made live.
    ArchiveMadeLive,
    Restore,
    Tombstone,
}

impl Phase {
    /// Whether this phase's roots are live (otherwise archived).
    fn takes_live(self) -> bool {
        matches!(self, Phase::Archive | Phase::ArchiveMadeLive)
    }
}

/// The roots selected for one writer transaction. Source IDs are streamed
/// once on the caller's read connection; their current state is checked here.
#[derive(Debug)]
pub enum Roots {
    Query(i64),
    Source {
        operation: OperationId,
        ids: Vec<Uuid>,
        complete: bool,
    },
}

/// Enumerate immutable source identities once, including currently archived
/// readings. A restore before their writer batch must still be observed.
pub fn source_roots<'a>(
    conn: &'a mut PgConnection,
    op: &'a Operation,
    after: Option<Uuid>,
) -> Result<futures::stream::BoxStream<'a, Result<Uuid>>> {
    use futures::TryStreamExt;
    let Scope::Source {
        source,
        after: from,
        before,
    } = &op.scope
    else {
        return Err(Error::Invalid("source roots require a source scope".into()));
    };
    let lower = after.unwrap_or(Uuid::from_u128(0x0000_0000_0000_7000_8000_0000_0000_0000));
    let bounded = from.is_some() || before.is_some();
    Ok(Box::pin(
        sqlx::query_scalar!(
            r#"SELECT e.id FROM core.events e
           WHERE e.source=$1 AND e.id >= $2 AND pg_catalog.uuid_cmp(e.id,$2)>0
             AND e.commit_seq <= $3
             AND (NOT $4 OR e.ts_orig IS NOT NULL)
             AND ($5::timestamptz IS NULL OR e.ts_orig >= $5)
             AND ($6::timestamptz IS NULL OR e.ts_orig < $6)
           ORDER BY e.id"#,
            source,
            lower,
            op.start_seq,
            bounded,
            from.map(|t| t.0),
            before.map(|t| t.0)
        )
        .fetch(conn)
        .map_err(Error::from),
    ))
}

/// Stream retained readings that the declared parser now leaves in material.
pub fn material_only_roots<'a>(
    conn: &'a mut PgConnection,
    op: &'a Operation,
    after: Option<Uuid>,
    event_type: &str,
    record_field: &str,
    matches: fn(&serde_json::Value) -> bool,
) -> Result<futures::stream::BoxStream<'a, Result<Uuid>>> {
    use futures::TryStreamExt;
    let Scope::MaterialOnly {
        source,
        after: from,
        before,
        ..
    } = &op.scope
    else {
        return Err(Error::Invalid(
            "material-only roots require a material-only scope".into(),
        ));
    };
    let lower = after.unwrap_or(select::FIRST_V7);
    Ok(Box::pin(
        sqlx::query!(
            r#"SELECT id, payload -> $3::text AS "record" FROM core.events
           WHERE source = $1 AND event_type = $2 AND material_id IS NOT NULL
             AND id >= $4 AND pg_catalog.uuid_cmp(id, $4) > 0 AND commit_seq <= $5
             AND ($6::timestamptz IS NULL OR ts_orig >= $6)
             AND ($7::timestamptz IS NULL OR ts_orig < $7)
           ORDER BY id"#,
            source,
            event_type,
            record_field,
            lower,
            op.start_seq,
            from.map(|t| t.0),
            before.map(|t| t.0),
        )
        .fetch(conn)
        .map_err(Error::from)
        .try_filter_map(move |row| {
            futures::future::ready(Ok(row.record.filter(matches).map(|_| row.id)))
        }),
    ))
}

/// Limit each statement in the current writer transaction.
pub async fn set_batch_statement_timeout(conn: &mut PgConnection, timeout: Duration) -> Result<()> {
    sqlx::query!(
        "SELECT set_config('statement_timeout', $1, true)",
        format!("{}ms", timeout.as_millis()),
    )
    .fetch_one(conn)
    .await?;
    Ok(())
}

/// Run one batch of `op` inside the caller's transaction: at most `roots`
/// roots and their chains. On a refusal or busy read model the caller rolls back.
pub async fn step(
    conn: &mut PgConnection,
    op: &Operation,
    progress: Progress,
    roots: Roots,
    keys: &dyn DirtyKeys,
) -> Result<Step> {
    Ok(step_at(conn, op, progress, roots, keys, None).await?.0)
}

/// [`step`], with the commit position a batch that moved wrote at: where it
/// dirtied keys.
pub(crate) async fn step_at(
    conn: &mut PgConnection,
    op: &Operation,
    mut progress: Progress,
    roots: Roots,
    keys: &dyn DirtyKeys,
    grants: Option<&str>,
) -> Result<(Step, Option<i64>)> {
    let check_grants = grants.is_some();
    if let Some(grants) = grants {
        sqlx::query_scalar!("SELECT set_config('sinex.grants', $1, true)", grants)
            .fetch_one(&mut *conn)
            .await?;
    }
    let committed = progress;
    if progress.batches == 0 && progress.phase == 0 && progress.after.is_none() {
        if check_grants {
            check_scope_grants(conn, &op.scope, op.start_seq).await?;
        }
        let refusals = select::whole_request(conn, op).await?;
        if !refusals.is_empty() {
            return Ok((
                Step::Refused {
                    progress: committed,
                    refusals,
                },
                None,
            ));
        }
    }
    if op.act == Act::Tombstone && !crate::read_models::try_lock_for_tombstone(conn).await? {
        return Ok((Step::ReadModelsBusy, None));
    }
    let material_only = matches!(op.scope, Scope::MaterialOnly { .. });
    let seq = position(conn).await?;
    let mut counts = Counts::default();
    let mut remove = Vec::new();
    let mut done = false;
    let mut applied = false;
    // One batch moves one set of roots; it also finishes every phase whose
    // roots run out, so the last batch ends the operation.
    loop {
        let Some(&phase) = phases(op.act).get(usize::from(progress.phase)) else {
            done = true;
            break;
        };
        if let Roots::Source {
            operation,
            ids,
            complete,
        } = &roots
        {
            if *operation != op.id {
                return Err(Error::Invalid(
                    "source roots belong to another operation".into(),
                ));
            }
            if !op.scope.streamed_source() || op.act == Act::Undo {
                return Err(Error::Invalid(
                    "prepared source roots require one source phase".into(),
                ));
            }
            if ids.windows(2).any(|pair| pair[0] >= pair[1])
                || ids
                    .first()
                    .is_some_and(|id| progress.after.is_some_and(|after| *id <= after))
            {
                return Err(Error::Invalid(
                    "source roots must follow saved progress in ID order".into(),
                ));
            }
            let found = select::source_batch(conn, op, phase, ids).await?;
            if !found.is_empty() {
                let planned = plan(
                    conn,
                    op,
                    phase,
                    &found,
                    &HashSet::new(),
                    &HashSet::new(),
                    material_only,
                )
                .await?;
                if check_grants {
                    planned.check_grants(conn, &found).await?;
                }
                if !planned.refusals.is_empty() {
                    return Ok((
                        Step::Refused {
                            progress: committed,
                            refusals: planned.refusals,
                        },
                        None,
                    ));
                }
                if material_only {
                    archive_members(conn, op, &planned.live, seq, keys).await?;
                    for member in &planned.live {
                        *counts
                            .archived
                            .entry(member.event_type.clone())
                            .or_default() += 1;
                    }
                }
                let moved = apply(conn, op, phase, &planned, seq, keys).await?;
                counts.add(&moved.counts);
                remove.extend(moved.remove);
            }
            if let Some(last) = ids.last() {
                progress.after = Some(*last);
            }
            if *complete {
                progress.phase += 1;
                progress.after = None;
                done = true;
            }
            break;
        }
        let Roots::Query(limit) = &roots else {
            unreachable!()
        };
        let found = select::roots(conn, op, phase, progress.after, *limit).await?;
        if found.is_empty() {
            let moved = match materials::finish_phase(conn, op, phase, seq, check_grants).await? {
                materials::Finish::Moved(moved) => moved,
                materials::Finish::Refused(refusal) => {
                    return Ok((
                        Step::Refused {
                            progress: committed,
                            refusals: vec![refusal],
                        },
                        None,
                    ));
                }
            };
            counts.materials += moved.materials;
            counts.bytes_removed += moved.remove.len() as u64;
            counts.bytes_kept.extend(moved.kept);
            remove.extend(moved.remove);
            progress.phase += 1;
            progress.after = None;
            continue;
        }
        if applied {
            break;
        }
        let planned = plan(
            conn,
            op,
            phase,
            &found,
            &HashSet::new(),
            &HashSet::new(),
            false,
        )
        .await?;
        if check_grants {
            planned.check_grants(conn, &found).await?;
        }
        if !planned.refusals.is_empty() {
            return Ok((
                Step::Refused {
                    progress: committed,
                    refusals: planned.refusals,
                },
                None,
            ));
        }
        let moved = apply(conn, op, phase, &planned, seq, keys).await?;
        counts.add(&moved.counts);
        remove.extend(moved.remove);
        progress.after = found.last().copied();
        applied = true;
    }
    progress.batches += 1;
    save(conn, op, &progress, &counts).await?;
    if done {
        end(conn, op.id, OperationResult::Ok, &[]).await?;
    }
    Ok((
        Step::Moved {
            progress,
            counts,
            done,
            remove,
        },
        Some(seq),
    ))
}

/// Record the batch's progress and add its counts; the first batch records
/// the operation.
async fn save(
    conn: &mut PgConnection,
    op: &Operation,
    progress: &Progress,
    counts: &Counts,
) -> Result<()> {
    let scope = serde_json::to_value(&op.scope).expect("scopes serialize");
    let progress = serde_json::to_value(progress).expect("progress serializes");
    let stored: Option<serde_json::Value> = sqlx::query_scalar!(
        "SELECT counts FROM core.operations WHERE id = $1 FOR UPDATE",
        op.id.0
    )
    .fetch_optional(&mut *conn)
    .await?;
    let mut total: Counts = match &stored {
        Some(value) => serde_json::from_value(value.clone()).unwrap_or_default(),
        None => Counts::default(),
    };
    total.add(counts);
    let total = serde_json::to_value(&total).expect("counts serialize");
    sqlx::query!(
        r#"INSERT INTO core.operations (id, kind, actor, scope, start_seq, counts, progress)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           ON CONFLICT (id) DO UPDATE SET counts = EXCLUDED.counts, progress = EXCLUDED.progress,
             result = NULL, refusals = '[]'::jsonb"#,
        op.id.0,
        op.act.as_db(),
        op.actor,
        scope,
        op.start_seq,
        total,
        progress,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// End an operation: record its result, end position and refusals. A
/// `stopped_early` operation resumes later.
pub async fn end(
    conn: &mut PgConnection,
    operation: OperationId,
    result: OperationResult,
    refusals: &[Refusal],
) -> Result<()> {
    let refusals = serde_json::to_value(refusals).expect("refusals serialize");
    sqlx::query!(
        r#"UPDATE core.operations SET result = $2, refusals = $3,
             end_seq = (SELECT value FROM core.counters WHERE name = 'commit_seq')
           WHERE id = $1"#,
        operation.0,
        result.as_db(),
        refusals
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// How a driven operation ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Ended {
    Ok {
        operation: OperationId,
        progress: Progress,
        counts: Counts,
    },
    /// Nothing moved and nothing was recorded.
    Refused(Vec<Refusal>),
    /// Some batches moved; the operation resumes from its saved position.
    StoppedEarly {
        operation: OperationId,
        progress: Progress,
        counts: Counts,
        refusals: Vec<Refusal>,
    },
}

/// One batch as its writer ran it.
#[derive(Debug)]
pub struct Ran {
    pub step: Step,
    /// How long the batch held the writer, excluding queueing.
    pub held: Duration,
}

/// Where an operation's batches run, each in its own writer transaction:
/// the daemon's writer, or [`OnConnection`] for a caller that holds the
/// writer claim itself. A batch reads the operation's saved progress, and a
/// refused batch after the first records the stopped prefix.
#[allow(async_fn_in_trait)]
pub trait Batches {
    type Error: From<Error>;
    async fn batch(
        &mut self,
        op: &Operation,
        roots: Roots,
    ) -> std::result::Result<Ran, Self::Error>;
    /// Whether `error` is a batch that exceeded its statement timeout and
    /// can be retried with fewer roots.
    fn timed_out(error: &Self::Error) -> bool;
    /// End `op` early after its committed batches.
    async fn stop(
        &mut self,
        op: OperationId,
        refusals: Vec<Refusal>,
    ) -> std::result::Result<(), Self::Error>;
    /// The roots of the next batch after one of `roots` that held the writer
    /// for `held`.
    fn next_roots(&self, roots: i64, held: Duration) -> i64;
}

/// Run `op` from `progress` to its end, starting with `roots` roots per
/// batch. With `source`, roots are the streamed identities, else the scope
/// query selects them. A material-only batch that times out is retried with
/// half the roots; a single root that times out stops the operation early.
pub async fn drive<B: Batches>(
    batches: &mut B,
    op: &Operation,
    mut progress: Progress,
    mut roots: i64,
    source: Option<futures::stream::BoxStream<'_, Result<Uuid>>>,
) -> std::result::Result<Ended, B::Error> {
    use futures::{StreamExt, TryStreamExt};
    let mut source = source.map(StreamExt::fuse);
    let material_only = matches!(op.scope, Scope::MaterialOnly { .. });
    let mut pending = std::collections::VecDeque::new();
    let mut total = Counts::default();
    loop {
        let selected = if let Some(stream) = &mut source {
            while (pending.len() as i64) <= roots {
                let Some(id) = stream.try_next().await? else {
                    break;
                };
                pending.push_back(id);
            }
            Roots::Source {
                operation: op.id,
                ids: pending.iter().copied().take(roots as usize).collect(),
                complete: (pending.len() as i64) <= roots,
            }
        } else {
            Roots::Query(roots)
        };
        let ran = match batches.batch(op, selected).await {
            Err(error) if material_only && B::timed_out(&error) && roots > 1 => {
                roots /= 2;
                continue;
            }
            Err(error) if material_only && B::timed_out(&error) && progress.batches > 0 => {
                let refusals = vec![Refusal {
                    member: pending.front().copied().unwrap_or(op.id.0),
                    related_event: None,
                    reason: "one root exceeded the database statement timeout".into(),
                }];
                batches.stop(op.id, refusals.clone()).await?;
                return Ok(Ended::StoppedEarly {
                    operation: op.id,
                    progress,
                    counts: total,
                    refusals,
                });
            }
            result => result?,
        };
        match ran.step {
            Step::ReadModelsBusy => tokio::time::sleep(READ_MODEL_RETRY_INTERVAL).await,
            Step::Moved {
                progress: saved,
                counts,
                done,
                ..
            } => {
                pending.drain(..pending.len().min(roots as usize));
                total.add(&counts);
                progress = saved;
                if done {
                    return Ok(Ended::Ok {
                        operation: op.id,
                        progress,
                        counts: total,
                    });
                }
                roots = batches.next_roots(roots, ran.held);
            }
            Step::Refused {
                progress: refused,
                refusals,
            } => {
                if refused.batches == 0 {
                    return Ok(Ended::Refused(refusals));
                }
                return Ok(Ended::StoppedEarly {
                    operation: op.id,
                    progress: refused,
                    counts: total,
                    refusals,
                });
            }
        }
    }
}

/// Batches on a connection that holds the writer claim, with a fixed number
/// of roots each. Stored bytes freed by a tombstone are left marked for
/// [`remove_unreferenced`].
pub struct OnConnection<'a> {
    pub conn: &'a mut PgConnection,
    pub keys: &'a dyn DirtyKeys,
}

impl Batches for OnConnection<'_> {
    type Error = Error;

    async fn batch(&mut self, op: &Operation, roots: Roots) -> Result<Ran> {
        use sqlx::Connection;
        let started = std::time::Instant::now();
        let mut tx = self.conn.begin().await?;
        let progress = saved_progress(&mut tx, op.id)
            .await?
            .map(|(progress, _)| progress)
            .unwrap_or_default();
        let step = step(&mut tx, op, progress, roots, self.keys).await?;
        match &step {
            Step::Moved { .. } => tx.commit().await?,
            Step::ReadModelsBusy => tx.rollback().await?,
            Step::Refused { progress, refusals } => {
                tx.rollback().await?;
                if progress.batches > 0 {
                    self.stop(op.id, refusals.clone()).await?;
                }
            }
        }
        Ok(Ran {
            step,
            held: started.elapsed(),
        })
    }

    fn timed_out(_: &Error) -> bool {
        false
    }

    async fn stop(&mut self, op: OperationId, refusals: Vec<Refusal>) -> Result<()> {
        use sqlx::Connection;
        let mut tx = self.conn.begin().await?;
        end(&mut tx, op, OperationResult::StoppedEarly, &refusals).await?;
        tx.commit().await?;
        Ok(())
    }

    fn next_roots(&self, roots: i64, _: Duration) -> i64 {
        roots
    }
}

/// [`drive`] on a connection that holds the writer, `roots` roots a batch.
pub async fn drive_on(
    conn: &mut PgConnection,
    op: &Operation,
    progress: Progress,
    roots: i64,
    keys: &dyn DirtyKeys,
) -> Result<Ended> {
    drive(&mut OnConnection { conn, keys }, op, progress, roots, None).await
}

/// What `op` would move, without writing anything: the same selection,
/// chains and refusals as its batches.
pub async fn compare(conn: &mut PgConnection, op: &Operation, roots: i64) -> Result<Comparison> {
    compare_with_grants(conn, op, roots, false).await
}

pub async fn compare_with_grants(
    conn: &mut PgConnection,
    op: &Operation,
    roots: i64,
    check_grants: bool,
) -> Result<Comparison> {
    if check_grants {
        check_scope_grants(conn, &op.scope, op.start_seq).await?;
    }
    let mut comparison = Comparison {
        refusals: select::whole_request(conn, op).await?,
        ..Comparison::default()
    };
    if !comparison.refusals.is_empty() {
        return Ok(comparison);
    }
    // Members an earlier phase would take out of the live set.
    let mut leaving = HashSet::new();
    let mut restored = HashSet::new();
    let mut seen = HashSet::new();
    for &phase in phases(op.act) {
        let mut after = None;
        loop {
            let found = select::roots(conn, op, phase, after, roots).await?;
            let Some(last) = found.last().copied() else {
                break;
            };
            after = Some(last);
            let planned = plan(conn, op, phase, &found, &leaving, &restored, false).await?;
            if check_grants {
                planned.check_grants(conn, &found).await?;
            }
            comparison.refusals.extend(planned.refusals);
            for member in &planned.members {
                if seen.insert((phase.takes_live(), member.id)) {
                    let into = match phase {
                        Phase::Archive | Phase::ArchiveMadeLive => &mut comparison.counts.archived,
                        Phase::Restore => &mut comparison.counts.restored,
                        Phase::Tombstone => &mut comparison.counts.tombstoned,
                    };
                    *into.entry(member.event_type.clone()).or_default() += 1;
                    if phase.takes_live() {
                        leaving.insert(member.id);
                    } else {
                        restored.insert(member.id);
                    }
                }
            }
            comparison.counts.derived_again += planned.derived_again.len() as u64;
        }
        let moving = seen
            .iter()
            .filter_map(|&(live, id)| (live == phase.takes_live()).then_some(id));
        match materials::compare_phase(conn, op, phase, moving, check_grants).await? {
            materials::Finish::Moved(moved) => {
                comparison.counts.materials += moved.materials;
                comparison.counts.bytes_removed += moved.remove.len() as u64;
                comparison.counts.bytes_kept.extend(moved.kept);
            }
            materials::Finish::Refused(refusal) => comparison.refusals.push(refusal),
        }
    }
    Ok(comparison)
}

/// The cascade an operation would apply and what would refuse it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Comparison {
    pub counts: Counts,
    pub refusals: Vec<Refusal>,
}

#[derive(Clone, Debug)]
struct Member {
    id: Uuid,
    event_type: String,
}

/// One batch's chains and what refuses them. Read-only.
struct Plan {
    members: Vec<Member>,
    /// Live members selected for archiving before a material-only tombstone.
    live: Vec<Member>,
    /// Keyed derivation outputs of a restored chain, left archived; their
    /// keys are derived again.
    derived_again: Vec<Uuid>,
    refusals: Vec<Refusal>,
}

impl Plan {
    async fn check_grants(&self, conn: &mut PgConnection, roots: &[Uuid]) -> Result<()> {
        let mut ids: Vec<_> = roots
            .iter()
            .copied()
            .chain(
                self.members
                    .iter()
                    .chain(&self.live)
                    .map(|member| member.id),
            )
            .chain(self.derived_again.iter().copied())
            .collect();
        Refusal::extend_disclosed_events(&self.refusals, &mut ids)?;
        grants::events(conn, &ids).await
    }
}

/// `restoring` names readings an earlier batch of the same comparison would
/// already have restored; a real batch sees them live.
async fn plan(
    conn: &mut PgConnection,
    op: &Operation,
    phase: Phase,
    roots: &[Uuid],
    leaving: &HashSet<Uuid>,
    restored: &HashSet<Uuid>,
    material_only: bool,
) -> Result<Plan> {
    // Recursive cardinality estimates grow independently of the chain's real size.
    // Keep lookups parameterized by each discovered ID.
    match phase {
        Phase::Archive | Phase::ArchiveMadeLive => Ok(Plan {
            members: live_chain(conn, roots)
                .await?
                .into_iter()
                .map(|(id, event_type)| Member { id, event_type })
                .collect(),
            live: Vec::new(),
            derived_again: vec![],
            refusals: vec![],
        }),
        Phase::Tombstone => {
            let chain = sqlx::query_scalar!(
                r#"WITH RECURSIVE chain(id) AS (
                     SELECT unnest($1::uuid[])
                     UNION
                     SELECT c.child FROM chain CROSS JOIN LATERAL (
                       SELECT child FROM core.event_children_of(chain.id) OFFSET 0) c)
                   SELECT id AS "id!" FROM chain ORDER BY id"#,
                roots
            )
            .fetch_all(&mut *conn)
            .await?;
            // A generic plan sees the outer bounds but cannot prune compressed
            // batches by the individual IDs in this chain.
            let rows = sqlx::query_as::<_, (Uuid, String, bool)>(
                "SELECT e.id, e.event_type,
                     (EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = e.id)
                      OR EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = e.id))
                   FROM core.events e WHERE e.id = ANY($1) AND e.id >= $2 AND e.id <= $3",
            )
            .bind(&chain)
            .bind(chain.first())
            .bind(chain.last())
            .persistent(false)
            .fetch_all(&mut *conn)
            .await?;
            let mut planned = Plan {
                members: Vec::with_capacity(rows.len()),
                live: Vec::new(),
                derived_again: Vec::new(),
                refusals: Vec::new(),
            };
            for (id, event_type, live) in rows {
                let member = Member { id, event_type };
                if live {
                    if material_only {
                        planned.live.push(member.clone());
                    } else if !leaving.contains(&id) {
                        planned.refusals.push(Refusal {
                            member: id,
                            related_event: None,
                            reason: "live; archive it first".into(),
                        });
                    }
                }
                planned.members.push(member);
            }
            Ok(planned)
        }
        Phase::Restore => {
            let whole_operation = matches!(op.scope, Scope::Operation { .. });
            plan_restore(conn, roots, leaving, restored, whole_operation).await
        }
    }
}

/// A restore takes each root with the descendants that left in the same move:
/// the same operation, or for a move without one, the same position.
///
/// A restore of a whole operation brings back every reading that left with
/// it, but takes them in batches of roots. A descendant with another parent
/// that left in the same operation and is still archived outside this batch
/// waits, with its own descendants, for the batch that restores that parent;
/// refusing it would stop the operation at a state its later batches resolve.
/// Any other restore refuses such a child, since nothing it will run brings
/// that parent back.
async fn plan_restore(
    conn: &mut PgConnection,
    roots: &[Uuid],
    leaving: &HashSet<Uuid>,
    restored: &HashSet<Uuid>,
    whole_operation: bool,
) -> Result<Plan> {
    let rows = sqlx::query!(
        r#"WITH RECURSIVE chain(id, operation, seq) AS (
             SELECT a.event_id, a.operation_id, a.archived_seq FROM audit.archived a
             WHERE a.event_id = ANY($1)
             UNION
             SELECT c.child, chain.operation, chain.seq
             FROM chain CROSS JOIN LATERAL (
               SELECT child FROM core.event_children_of(chain.id) OFFSET 0) c
             JOIN audit.archived a ON a.event_id = c.child
               AND ((chain.operation IS NOT NULL AND a.operation_id = chain.operation)
                 OR (chain.operation IS NULL AND a.operation_id IS NULL AND a.archived_seq = chain.seq)))
           SELECT m.id AS "id!",
             ARRAY(SELECT parent FROM core.event_parents_of(m.id)) AS "parents!",
             ARRAY(SELECT p.parent FROM core.event_parents_of(m.id) p
                   JOIN audit.archived a ON a.event_id = p.parent
                   WHERE a.operation_id = m.operation) AS "same_move!",
             EXISTS (SELECT 1 FROM derivation.outputs o WHERE o.event_id = m.id) AS "keyed!"
           FROM (SELECT DISTINCT ON (id) id, operation FROM chain ORDER BY id) m"#,
        roots
    )
    .fetch_all(&mut *conn)
    .await?;
    // A keyed output is derived again from what is live, and so is anything
    // derived from it.
    let mut held: HashSet<Uuid> = rows.iter().filter(|r| r.keyed).map(|r| r.id).collect();
    loop {
        let before = held.len();
        for r in &rows {
            if r.parents.iter().any(|p| held.contains(p)) {
                held.insert(r.id);
            }
        }
        if held.len() == before {
            break;
        }
    }
    let chain: HashSet<Uuid> = rows.iter().map(|r| r.id).collect();
    let mut waiting: HashSet<Uuid> = HashSet::new();
    if whole_operation {
        for r in &rows {
            if r.same_move
                .iter()
                .any(|p| !chain.contains(p) && !restored.contains(p))
            {
                waiting.insert(r.id);
            }
        }
        loop {
            let before = waiting.len();
            for r in &rows {
                if r.parents.iter().any(|p| waiting.contains(p)) {
                    waiting.insert(r.id);
                }
            }
            if waiting.len() == before {
                break;
            }
        }
    }
    let mut restoring: Vec<Uuid> = rows
        .iter()
        .filter(|r| !held.contains(&r.id) && !waiting.contains(&r.id))
        .map(|r| r.id)
        .collect();
    restoring.sort_unstable();
    let mut members = Vec::with_capacity(restoring.len());
    let leaving: Vec<Uuid> = leaving.iter().copied().collect();
    let mut refusals = Vec::new();
    // Only the record conflict check needs event columns. Return each
    // member's type here, including members with several blockers.
    for r in sqlx::query!(
        r#"WITH members AS MATERIALIZED (
             SELECT e.id, e.source, e.event_type, e.equivalence_key, e.material_id, e.record_offset, e.output_index
             FROM core.events e WHERE e.id = ANY($1) AND e.id >= $3 AND e.id <= $4
           ), conflicts AS (
             SELECT m.id, coalesce(k.event_id, l.event_id) AS other FROM members m
             LEFT JOIN core.live_equivalence k ON m.equivalence_key IS NOT NULL AND k.source = m.source
               AND k.event_type = m.event_type AND k.equivalence_key = core.encode_equivalence_key(m.equivalence_key)
             LEFT JOIN core.live_locations l ON m.equivalence_key IS NULL AND l.material_id = m.material_id
               AND l.record_offset = m.record_offset AND l.event_type = m.event_type AND l.output_index = m.output_index
             WHERE coalesce(k.event_id, l.event_id) <> m.id
               AND NOT (coalesce(k.event_id, l.event_id) = ANY($2))
             UNION ALL
             SELECT a.id, b.id FROM members a JOIN members b ON a.id < b.id
               AND a.source = b.source AND a.event_type = b.event_type
               AND a.equivalence_key = b.equivalence_key
             UNION ALL
             -- A keyless location occupies one slot even across sources.
             SELECT a.id, b.id FROM members a JOIN members b ON a.id < b.id
               AND a.equivalence_key IS NULL AND b.equivalence_key IS NULL
               AND a.material_id = b.material_id AND a.record_offset = b.record_offset
               AND a.event_type = b.event_type AND a.output_index = b.output_index
           )
           SELECT m.id AS "id!", m.event_type AS "event_type!", c.others AS "others?"
           FROM members m LEFT JOIN (
             SELECT id, array_agg(other) AS others FROM conflicts GROUP BY id
           ) c USING (id)"#,
        &restoring,
        &leaving,
        restoring.first(),
        restoring.last(),
    )
    .fetch_all(&mut *conn)
    .await?
    {
        members.push(Member { id: r.id, event_type: r.event_type });
        for other in r.others.unwrap_or_default() {
            refusals.push(Refusal {
                member: r.id,
                related_event: Some(other),
                reason: format!(
                    "another reading of the record, {other}, is live; archive it first"
                ),
            });
        }
    }
    // A keyed output needs its parents live too, unless they are derived
    // again with it. Only parents outside the restore need live head probes.
    let (children, parents): (Vec<_>, Vec<_>) = rows
        .iter()
        .filter(|r| !waiting.contains(&r.id))
        .filter(|r| !r.parents.iter().any(|p| held.contains(p)))
        .flat_map(|r| r.parents.iter().map(|p| (r.id, *p)))
        .filter(|(_, p)| restoring.binary_search(p).is_err() && !restored.contains(p))
        .unzip();
    if !parents.is_empty() {
        for r in sqlx::query!(
            r#"SELECT p.id AS "id!", p.parent AS "parent!"
               FROM unnest($1::uuid[], $2::uuid[]) p(id, parent)
               WHERE p.parent = ANY($3) OR NOT (
                 EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = p.parent)
                 OR EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = p.parent))"#,
            &children,
            &parents,
            &leaving,
        )
        .fetch_all(&mut *conn)
        .await?
        {
            refusals.push(Refusal {
                member: r.id,
                related_event: Some(r.parent),
                reason: format!("its parent {} would not be live", r.parent),
            });
        }
    }
    Ok(Plan {
        members,
        live: Vec::new(),
        derived_again: held.into_iter().collect(),
        refusals,
    })
}

struct Applied {
    counts: Counts,
    remove: Vec<String>,
}

fn selected_members(members: &[Member]) -> Vec<(Uuid, &str)> {
    members
        .iter()
        .map(|member| (member.id, member.event_type.as_str()))
        .collect()
}

async fn archive_members(
    conn: &mut PgConnection,
    op: &Operation,
    members: &[Member],
    seq: i64,
    keys: &dyn DirtyKeys,
) -> Result<()> {
    if members.is_empty() {
        return Ok(());
    }
    let selected = selected_members(members);
    let ids: Vec<_> = members.iter().map(|member| member.id).collect();
    mark_selected_dirty(conn, &selected, seq, keys, None).await?;
    archive_at(conn, &ids, seq, ArchiveReason::Archive, None, Some(op.id.0)).await?;
    remove_live(conn, &ids).await
}

async fn apply(
    conn: &mut PgConnection,
    op: &Operation,
    phase: Phase,
    planned: &Plan,
    seq: i64,
    keys: &dyn DirtyKeys,
) -> Result<Applied> {
    let mut counts = Counts::default();
    let by_kind = |into: &mut BTreeMap<String, u64>| {
        for m in &planned.members {
            *into.entry(m.event_type.clone()).or_default() += 1;
        }
    };
    let mut remove = Vec::new();
    match phase {
        Phase::Archive | Phase::ArchiveMadeLive => {
            archive_members(conn, op, &planned.members, seq, keys).await?;
            by_kind(&mut counts.archived);
        }
        Phase::Restore => {
            let selected = selected_members(&planned.members);
            counts.restored = restore_at(conn, &selected, seq, op.id.0, keys).await?;
            // Only keys that still select the restored output and that this
            // daemon computes: a withdrawn membership is history, and an
            // outside producer's key would stay dirty for good.
            let output_keys = sqlx::query!(
                "SELECT DISTINCT derivation, key FROM derivation.outputs
                 WHERE event_id = ANY($1) AND selected IS NOT FALSE",
                &planned.derived_again
            )
            .fetch_all(&mut *conn)
            .await?;
            mark_dirty(
                conn,
                output_keys
                    .into_iter()
                    .filter(|r| keys.computes(&r.derivation))
                    .map(|r| (r.derivation, r.key))
                    .collect(),
                seq,
            )
            .await?;
            counts.derived_again += planned.derived_again.len() as u64;
        }
        Phase::Tombstone => {
            remove.extend(bytes::tombstone_events(conn, &planned.members, op.id, seq).await?);
            counts.bytes_removed += remove.len() as u64;
            by_kind(&mut counts.tombstoned);
        }
    }
    Ok(Applied { counts, remove })
}

/// Run an archive or restore of named readings to its end, for tests
/// elsewhere in the crate.
#[cfg(test)]
pub(crate) async fn move_events(
    conn: &mut PgConnection,
    act: Act,
    events: Vec<sinex_model::EventId>,
    keys: &dyn DirtyKeys,
) -> Ended {
    let op = begin(
        conn,
        act,
        "test",
        Scope::Events {
            events,
            query: None,
        },
    )
    .await
    .unwrap();
    drive_on(conn, &op, Progress::default(), 64, keys)
        .await
        .unwrap()
}

#[cfg(test)]
mod tests;
