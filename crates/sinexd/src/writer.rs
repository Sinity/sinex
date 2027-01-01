//! The event-admission writer. It takes batches from three
//! channels in priority order, live before derived before bulk, so a stage
//! never starves live capture, and runs admission for each batch in its own
//! transaction.
//!
//! Besides single batches it runs a replay range (archive what is re-read,
//! admit the new readings; in compare mode, read the difference and roll
//! back) in one transaction, and one batch of a lifecycle operation at a time
//! (punching the extents of bytes a tombstone freed after commit), so live
//! batches are admitted between an operation's batches.
//!
//! One admission transaction covers checked and plain batches, source cursors
//! and stage accounting, durable request steps and replies, and watch
//! decisions with their checkpoints. After a source content refusal rolls back,
//! the writer halves the batch's records in rolled-back transactions until each
//! record refused on its own is found, then admits the rest with those failures
//! and the cursor in a fresh transaction; a refusal with no record fails every
//! record. A watch decision may commit a checkpoint alone or a report and its
//! deliveries with it, still checking their inputs and the checkpoint revision.
//! Lifecycle batches, owned-blob release, stage-only inventory and backup
//! operations have their own transactions.
use crate::{Error, Result};
mod admission;
use admission::{Admit, BatchResult, admit_batch};
pub(crate) use admission::{NewRequest, RequestStep, StageCheckpoint, StepRequest};

use serde_json::Value;
use sinex_model::{Batch, EventId, OperationId};
use sinex_store::lifecycle::{self, Refusal, Step};
use sinex_store::replay::{self, Diff};
use sinex_store::{AdmissionContext, Blobs, DirtyKeys, Outcome};
use sqlx::{Connection, PgConnection};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Priority {
    /// Live capture; the daemon's source tasks submit these.
    #[allow(dead_code, reason = "the daemon's source tasks submit live batches")]
    Live,
    /// Outputs of derivations, and replays, which re-derive.
    Derived,
    Bulk,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum WriteError {
    #[error("the request read deadline passed before writer admission")]
    ReadDeadline,
    #[error("a lifecycle batch exceeded the database statement timeout")]
    LifecycleBatchTimeout,
    #[error("admission refused the batch: {0}")]
    Refused(String),
    #[error("{0}")]
    Unauthorized(String),
    #[error("admission refused the batch: database refused invalid data ({0})")]
    InvalidData(String),
    #[error("storage refused admission: {0}")]
    StorageRefused(String),
    #[error("database unavailable: {0}")]
    Unavailable(String),
    #[error("the writer has stopped")]
    Stopped,
    /// The blob segment holds bytes this database cannot claim; the writer
    /// stops and the daemon exits so the operator decides.
    #[error("{0}")]
    SegmentAhead(String),
    #[error("{0}")]
    Internal(String),
    #[error("request identity was already used with different arguments")]
    RequestConflict,
    /// The inputs this write was computed from changed before it committed;
    /// the caller computes it again from the committed state.
    #[error("{0}; evaluate again")]
    Stale(String),
    /// A batch of computed keys would archive more previous outputs than one
    /// transaction may: these. Nothing was written; the derivation runner
    /// archives them in earlier transactions and submits the batch again.
    #[error("the batch would archive {} previous outputs; archive them first", .0.len())]
    ArchiveFirst(Vec<uuid::Uuid>),
}

/// How long one transaction of bulk work (a batch of a lifecycle operation,
/// a part of a large archive of outputs) should hold the writer. Live batches
/// wait at most about this long behind such work.
pub(crate) const BULK_HOLD: Duration = Duration::from_millis(250);

/// How many units the next transaction of bulk work takes, from the `size`
/// of the last and how long it `held` the writer.
pub(crate) fn next_bulk_size(size: usize, held: Duration) -> usize {
    if held < BULK_HOLD / 2 {
        size.saturating_mul(2)
    } else if held > BULK_HOLD * 2 && size > 1 {
        size / 2
    } else {
        size
    }
}

impl WriteError {
    /// The shared content-refusal reason. Transport callers record it without
    /// ever copying PostgreSQL's payload-bearing detail into diagnostics.
    pub(crate) fn content_refusal(&self) -> Option<String> {
        match self {
            Self::Refused(reason) => Some(reason.clone()),
            Self::InvalidData(code) => Some(format!("database refused invalid data ({code})")),
            _ => None,
        }
    }
}

impl From<WriteError> for command_surface::Failure {
    fn from(error: WriteError) -> Self {
        use command_surface::{Failure, FailureKind};
        let message = error.to_string();
        match error {
            WriteError::ReadDeadline => crate::request_deadline::timeout().into(),
            WriteError::LifecycleBatchTimeout => Failure::new(FailureKind::Timeout, message),
            WriteError::Refused(_) | WriteError::InvalidData(_) => {
                Failure::new(FailureKind::BadValue, message)
            }
            WriteError::Unauthorized(_) => Failure::new(FailureKind::Refused, message),
            WriteError::StorageRefused(_) => {
                Failure::new(FailureKind::Refused, message).with_code("storage_refused")
            }
            WriteError::SegmentAhead(_) => Failure::new(FailureKind::Refused, message)
                .with_code(sinex_store::failure::SEGMENT_AHEAD),
            WriteError::Unavailable(_) => {
                let mut failure = Failure::new(FailureKind::NotRunning, message)
                    .with_code("database_unavailable");
                failure.retryable = true;
                failure
            }
            WriteError::Stopped => {
                Failure::new(FailureKind::NotRunning, message).with_code("writer_stopped")
            }
            WriteError::Internal(_) | WriteError::ArchiveFirst(_) => {
                Failure::new(FailureKind::Internal, message)
            }
            WriteError::RequestConflict => {
                Failure::new(FailureKind::Conflict, message).with_code("request_conflict")
            }
            WriteError::Stale(_) => {
                let mut failure = Failure::new(FailureKind::Conflict, message).with_code("stale");
                failure.retryable = true;
                failure
            }
        }
    }
}

/// One atomic range of a prepared replay, or a complete producer frame.
pub(crate) struct ReplaySequence {
    pub operation: OperationId,
    pub actor: String,
    /// The sequence's first material, journaled when the sequence commits.
    pub root: uuid::Uuid,
    pub mode: ReplayMode,
    pub batches: crate::replay::prepared::Batches,
    pub check: AdmissionCheck,
}

pub(crate) enum ReplayMode {
    Compare(String),
    Apply,
    Producer {
        ingress: Box<crate::ingress::replay::CheckedReplay>,
        scope: Value,
    },
}

type Reply<T> = oneshot::Sender<Result<T, WriteError>>;

enum WriterJob {
    BeginStoringInputs(String, Reply<()>),
    Admit(Box<Admit>, Reply<BatchResult>),
    BeginRequest(NewRequest, Reply<sinex_store::requests::Accepted>),
    FinishRequest(OperationId, bool, Reply<()>),
    Replay(Box<ReplaySequence>, Reply<(Vec<Outcome>, Diff)>),
    Lifecycle {
        operation: Box<lifecycle::Operation>,
        roots: lifecycle::Roots,
        grants: Option<String>,
        reply: Reply<LifecycleStep>,
    },
    LifecycleRelease {
        operation: OperationId,
        reply: Reply<()>,
    },
    ReleaseOwnedBlob(Box<OwnedBlobRelease>, Reply<ReleasedBlob>),
    RecordReplay {
        operation: OperationId,
        actor: String,
        scope: Value,
        refusals: Vec<Value>,
        unlock: Option<crate::material_access::sealing::Unlock>,
        reply: Reply<()>,
    },
    Stage(StageWrite, Reply<()>),
    BackupPause(OperationId, String, Reply<()>),
    BackupFinish(OperationId, Reply<()>),
    BackupHold {
        operation: OperationId,
        actor: String,
        reply: Reply<sinex_model::backup::Hold>,
    },
    BackupSnapshot {
        operation: OperationId,
        actor: String,
        reply: Reply<sinex_store::backup::Snapshot>,
    },
    BackupRelease {
        hold: OperationId,
        operation: OperationId,
        actor: String,
        reply: Reply<sinex_model::backup::Hold>,
    },
}

/// What a stage operation writes besides its batches: its record in the
/// operations log, and the files it stores with no parser.
pub(crate) enum StageWrite {
    Begin {
        operation: OperationId,
        actor: String,
        scope: Value,
        inventory: sinex_model::stage::Inventory,
    },
    Progress {
        operation: OperationId,
        inventory: sinex_model::stage::Inventory,
        unparsed: Option<Box<sinex_store::stages::Unparsed>>,
        check: AdmissionCheck,
    },
    /// A stage that stopped early is being resumed: it has no result again.
    Reopen { operation: OperationId },
    End {
        operation: OperationId,
        result: sinex_model::lifecycle::OperationResult,
        counts: sinex_model::stage::Counts,
        inventory: sinex_model::stage::Inventory,
        refusals: Vec<String>,
    },
}

pub(crate) struct LifecycleStep {
    pub step: Step,
    /// Time processing on the writer, excluding queue and source reads.
    pub held: Duration,
}

struct Job {
    queued_at: std::time::Instant,
    work: WriterJob,
}

/// The longest the writer spends checking a planned read inside an
/// admission transaction. A check that needs longer refuses the write as a
/// conflict: the caller reads again from a recent position.
pub(crate) const PLANNED_READ_CHECK: Duration = Duration::from_millis(250);

/// A check beyond the caller's grants must not expose the changed IDs.
pub(crate) enum ReadScope {
    Visible(Vec<String>),
    All { conflict: &'static str },
}

/// Check a plan in the writer transaction. Outside callers check older
/// changes before submission so a long gap cannot monopolize the writer.
pub(crate) fn unchanged_since(
    read: sinex_model::planned_read::PlannedRead,
    scope: ReadScope,
) -> Precondition {
    let read = Arc::new((read, scope));
    Arc::new(move |conn, batch| {
        let read = read.clone();
        Box::pin(async move {
            let (read, scope) = &*read;
            let classes = match scope {
                ReadScope::Visible(classes) => Some(classes.as_slice()),
                ReadScope::All { .. } => None,
            };
            let stale = |reason| match scope {
                ReadScope::Visible(_) => WriteError::Stale(reason),
                ReadScope::All { conflict } => WriteError::Stale((*conflict).into()),
            };
            match sinex_store::payloads::changed_since_read_within(
                conn,
                read,
                classes,
                PLANNED_READ_CHECK,
            )
            .await?
            {
                Some(changes) => {
                    if let Some(reason) = stale_reason(&changes, read.position) {
                        return Err(stale(reason));
                    }
                }
                None => {
                    return Err(stale(format!(
                        "the planned read could not be checked within {} ms",
                        PLANNED_READ_CHECK.as_millis()
                    )));
                }
            }
            // A cited parent is part of what the write was planned on, in
            // its scopes or not.
            let Some(batch) = batch else { return Ok(()) };
            match sinex_store::admission::parents_not_live(conn, batch)
                .await?
                .first()
            {
                Some(parent) => Err(stale(format!(
                    "derived parent {parent} was archived after the planned read"
                ))),
                None => Ok(()),
            }
        })
    })
}

/// Changed readings named in a refusal; the rest are counted.
const NAMED_CHANGES: usize = 10;

/// Why a write planned at `position` is stale, if it is.
pub(crate) fn stale_reason(
    changes: &sinex_store::payloads::ReadChanges,
    position: i64,
) -> Option<String> {
    if changes.unchanged() {
        return None;
    }
    if changes.ahead {
        return Some(format!(
            "the planned read's position {position} is after this store's last commit; it was read from another history"
        ));
    }
    let mut parts = Vec::new();
    if !changes.readings.is_empty() {
        let named: Vec<String> = changes
            .readings
            .iter()
            .take(NAMED_CHANGES)
            .map(ToString::to_string)
            .collect();
        let more = changes.readings.len().saturating_sub(NAMED_CHANGES);
        parts.push(if more > 0 {
            format!("{} and {more} more", named.join(", "))
        } else {
            named.join(", ")
        });
    }
    if changes.tombstoned > 0 {
        parts.push(format!(
            "{} tombstoned reading(s) of its kinds",
            changes.tombstoned
        ));
    }
    Some(format!(
        "the readings this write was planned on changed after commit {position}: {}",
        parts.join("; ")
    ))
}

/// Where producers hand batches to the writer.
#[derive(Clone)]
pub(crate) struct WriterHandle {
    pub producer_grants: Arc<crate::ingress::fetch::ProducerGrants>,
    pub class_recipient: Option<Arc<sinex_sealing::Recipient>>,
    source_publication: sinex_transport::backup::Publication,
    derivations: Arc<tokio::sync::Mutex<()>>,
    requests: Arc<
        tokio::sync::Mutex<
            std::collections::HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>,
        >,
    >,
    held_keys: sinex_store::HeldKeys,
    live: mpsc::Sender<Job>,
    derived: mpsc::Sender<Job>,
    bulk: mpsc::Sender<Job>,
}

/// A check run just before and after the admission (cancellation, unlock
/// expiry); an error refuses the batch.
pub(crate) type AdmissionCheck = Arc<dyn Fn() -> Result<()> + Send + Sync>;

/// Check the state a write was planned against inside its transaction,
/// including a checkpoint or reply with no event batch. A refusal names
/// what changed; nothing commits and the caller plans again.
pub(crate) type Precondition = Arc<
    dyn for<'c> Fn(
            &'c mut PgConnection,
            Option<&'c Batch>,
        ) -> futures::future::BoxFuture<'c, std::result::Result<(), WriteError>>
        + Send
        + Sync,
>;

impl WriterHandle {
    pub(crate) fn source_publication(&self) -> sinex_transport::backup::Publication {
        self.source_publication.clone()
    }

    /// The dirty keys that wait for an operation this writer is running.
    pub(crate) fn held_keys(&self) -> &sinex_store::HeldKeys {
        &self.held_keys
    }

    /// Concurrent retries share preparation; the persisted receipt remains the
    /// authority after a crash or daemon restart. Unrelated requests do not wait.
    pub(crate) async fn lock_request(
        &self,
        caller: &str,
        id: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let key = format!("{}:{caller}{id}", caller.len());
        let turn = {
            let mut turns = self.requests.lock().await;
            turns.retain(|_, turn| turn.strong_count() != 0);
            if let Some(turn) = turns.get(&key).and_then(std::sync::Weak::upgrade) {
                turn
            } else {
                let turn = Arc::new(tokio::sync::Mutex::new(()));
                turns.insert(key, Arc::downgrade(&turn));
                turn
            }
        };
        turn.lock_owned().await
    }

    pub(crate) async fn begin_request(
        &self,
        caller: String,
        id: String,
        actor: String,
        arguments: Value,
    ) -> Result<sinex_store::requests::Accepted, WriteError> {
        let request = NewRequest {
            caller,
            id,
            actor,
            arguments,
        };
        self.ask(Priority::Live, |reply| {
            WriterJob::BeginRequest(request, reply)
        })
        .await
    }

    pub(crate) async fn finish_request(
        &self,
        operation: OperationId,
        failed: bool,
    ) -> Result<(), WriteError> {
        self.ask(Priority::Live, |reply| {
            WriterJob::FinishRequest(operation, failed, reply)
        })
        .await
    }

    /// Shared by keyed computations in commands and the background runner.
    pub(crate) async fn lock_derivations(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.derivations.clone().lock_owned().await
    }

    /// Replay one range in one transaction; comparisons keep no changes.
    pub(crate) async fn replay(
        &self,
        mut sequence: ReplaySequence,
    ) -> Result<(Vec<Outcome>, Diff), WriteError> {
        let (caller, pending) = oneshot::channel::<()>();
        let check = sequence.check;
        sequence.check = Arc::new(move || {
            if caller.is_closed() {
                return Err(Error::refused("replay was cancelled before commit"));
            }
            check()
        });
        let result = self
            .ask(Priority::Derived, |reply| {
                WriterJob::Replay(Box::new(sequence), reply)
            })
            .await;
        drop(pending);
        result
    }

    pub(crate) async fn record_replay(
        &self,
        operation: OperationId,
        actor: String,
        scope: Value,
        refusals: Vec<Value>,
        unlock: Option<crate::material_access::sealing::Unlock>,
    ) -> Result<(), WriteError> {
        self.ask(Priority::Derived, |reply| WriterJob::RecordReplay {
            operation,
            actor,
            scope,
            refusals,
            unlock,
            reply,
        })
        .await
    }

    /// After this acknowledgement all later admissions maintain the list.
    pub(crate) async fn begin_storing_inputs(&self, name: &str) -> Result<(), WriteError> {
        self.ask(Priority::Derived, |reply| {
            WriterJob::BeginStoringInputs(name.to_owned(), reply)
        })
        .await
    }

    /// Commit a stage update, including any new material and its extents.
    pub(crate) async fn stage(&self, write: StageWrite) -> Result<(), WriteError> {
        self.ask(Priority::Derived, |reply| WriterJob::Stage(write, reply))
            .await
    }

    pub(crate) async fn backup_pause(
        &self,
        operation: OperationId,
        actor: &str,
    ) -> Result<(), WriteError> {
        self.ask(Priority::Live, |reply| {
            WriterJob::BackupPause(operation, actor.to_owned(), reply)
        })
        .await
    }

    pub(crate) async fn backup_finish(&self, operation: OperationId) -> Result<(), WriteError> {
        self.ask(Priority::Live, |reply| {
            WriterJob::BackupFinish(operation, reply)
        })
        .await
    }

    pub(crate) async fn backup_hold(
        &self,
        actor: &str,
    ) -> Result<sinex_model::backup::Hold, WriteError> {
        self.ask(Priority::Derived, |reply| WriterJob::BackupHold {
            operation: OperationId::new(),
            actor: actor.into(),
            reply,
        })
        .await
    }

    pub(crate) async fn backup_snapshot(
        &self,
        operation: OperationId,
        actor: &str,
    ) -> Result<sinex_store::backup::Snapshot, WriteError> {
        self.ask(Priority::Derived, |reply| WriterJob::BackupSnapshot {
            operation,
            actor: actor.into(),
            reply,
        })
        .await
    }

    pub(crate) async fn backup_release(
        &self,
        hold: OperationId,
        actor: &str,
    ) -> Result<sinex_model::backup::Hold, WriteError> {
        self.ask(Priority::Derived, |reply| WriterJob::BackupRelease {
            hold,
            operation: OperationId::new(),
            actor: actor.into(),
            reply,
        })
        .await
    }

    pub(crate) async fn lock_lifecycle(
        &self,
        operation: OperationId,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_request("sinexd:lifecycle", &operation.to_string())
            .await
    }

    pub(crate) async fn lifecycle_batch(
        &self,
        operation: &lifecycle::Operation,
        roots: lifecycle::Roots,
        grants: Option<&str>,
    ) -> Result<LifecycleStep, WriteError> {
        self.ask(lifecycle_priority(operation), |reply| {
            WriterJob::Lifecycle {
                operation: Box::new(operation.clone()),
                roots,
                grants: grants.map(str::to_owned),
                reply,
            }
        })
        .await
    }

    pub(crate) async fn release_owned_blob(
        &self,
        release: OwnedBlobRelease,
    ) -> Result<ReleasedBlob, WriteError> {
        self.ask(Priority::Derived, |reply| {
            WriterJob::ReleaseOwnedBlob(Box::new(release), reply)
        })
        .await
    }

    /// Release the holds of an operation whose driver stopped without
    /// ending it, after any batch it queued on the same queue.
    pub(crate) async fn lifecycle_release(
        &self,
        operation: &lifecycle::Operation,
    ) -> Result<(), WriteError> {
        self.ask(lifecycle_priority(operation), |reply| {
            WriterJob::LifecycleRelease {
                operation: operation.id,
                reply,
            }
        })
        .await
    }

    async fn ask<R>(
        &self,
        priority: Priority,
        make: impl FnOnce(Reply<R>) -> WriterJob,
    ) -> Result<R, WriteError> {
        let (reply, answer) = oneshot::channel();
        let channel = match priority {
            Priority::Live => &self.live,
            Priority::Derived => &self.derived,
            Priority::Bulk => &self.bulk,
        };
        let queued_at = std::time::Instant::now();
        // Either closed channel means the writer can no longer answer.
        let Ok(permit) = channel.reserve().await else {
            return Err(WriteError::Stopped);
        };
        let work = make(reply);
        let deadline = if matches!(&work, WriterJob::BeginRequest(..)) {
            crate::request_deadline::check_read()
        } else {
            crate::request_deadline::admit()
        };
        if deadline.is_err() {
            return Err(WriteError::ReadDeadline);
        }
        permit.send(Job { queued_at, work });
        answer.await.unwrap_or(Err(WriteError::Stopped))
    }
}

/// The writer's receiving side, separate from the task so tests can queue work
/// before the writer starts.
pub(crate) struct Queues {
    held_keys: sinex_store::HeldKeys,
    live: mpsc::Receiver<Job>,
    derived: mpsc::Receiver<Job>,
    bulk: mpsc::Receiver<Job>,
    report_timings: bool,
}

impl Queues {
    /// Print each admission batch's counts and stage timings as one JSON line
    /// on standard error, for `cargo xtask bench`.
    pub(crate) fn reporting_timings(mut self, report: bool) -> Self {
        self.report_timings = report;
        self
    }
}

/// Channel depth per priority. A full channel makes producers wait, which is
/// the backpressure on capture and imports.
const DEPTH: usize = 16;

pub(crate) fn channels() -> (WriterHandle, Queues) {
    let (live, live_rx) = mpsc::channel(DEPTH);
    let (derived, derived_rx) = mpsc::channel(DEPTH);
    let (bulk, bulk_rx) = mpsc::channel(DEPTH);
    let held_keys = sinex_store::HeldKeys::default();
    (
        WriterHandle {
            held_keys: held_keys.clone(),
            producer_grants: Default::default(),
            class_recipient: None,
            source_publication: Default::default(),
            derivations: Arc::new(tokio::sync::Mutex::new(())),
            requests: Default::default(),
            live,
            derived,
            bulk,
        },
        Queues {
            held_keys,
            live: live_rx,
            derived: derived_rx,
            bulk: bulk_rx,
            report_timings: false,
        },
    )
}

/// Claim `connection` as the database's one writer. A session advisory lock, so
/// it lasts exactly as long as the connection: a killed writer frees it, a
/// second one is refused.
///
/// A writer that was just killed holds the lock until the server notices its
/// backend is gone, so a restart waits up to five seconds before refusing.
pub(crate) async fn claim(mut connection: PgConnection) -> Result<AdmissionContext> {
    sinex_store::query::name_connection(&mut connection, "sinex.writer").await?;
    let mut context = AdmissionContext::claim(connection).await?;
    sinex_schema::kinds::require_bundled(&mut context).await?;
    Ok(context)
}

/// Run the writer until every handle is dropped. A failed batch is rolled back
/// and refused; the writer continues with the next. If the connection is lost
/// the writer stops with an error: the daemon exits, and the next start runs
/// the recovery (backup policy, segment tail, unreferenced extents) that an
/// in-process reconnect would skip.
///
/// `store` is the content store the batches' bytes are in. The writer admits a
/// batch only while every file it registers is there; it also deletes the
/// bytes a tombstone freed. Both happen here, one after the other, so bytes
/// checked before an admission cannot be deleted before it commits. A writer
/// without a store admits only batches that register no bytes.
pub(crate) async fn run(
    url: String,
    connection: AdmissionContext,
    queues: Queues,
    keys: Arc<dyn DirtyKeys>,
    store: Option<Blobs>,
) -> crate::Result<()> {
    run_notifying(url, connection, queues, keys, store, watch::channel(0).0).await
}

/// [`run`], also counting committed batches on `commits`, which wakes the
/// commit-log reader and the publisher. Returns why the writer stopped when
/// it stopped because the blob segment holds bytes this database cannot
/// claim: the daemon then exits with that refusal's status instead of
/// answering every later write with it.
pub(crate) async fn run_notifying(
    url: String,
    mut connection: AdmissionContext,
    mut queues: Queues,
    keys: Arc<dyn DirtyKeys>,
    store: Option<Blobs>,
    commits: watch::Sender<u64>,
) -> crate::Result<()> {
    connection = connection
        .with_blobs(store.clone())
        .with_held_keys(queues.held_keys.clone());
    let store = store.as_ref();
    let mut released_punches = false;
    loop {
        let (job, live) = tokio::select! {
            biased;
            Some(job) = queues.live.recv() => (job, true),
            Some(job) = queues.derived.recv() => (job, false),
            Some(job) = queues.bulk.recv() => (job, false),
            else => return Ok(()),
        };
        // A release leaves deferred extent punching to do. The next writer group
        // attempts it; no reopen, timer, or second task is needed.
        if released_punches && let Some(store) = store {
            if let Err(error) = lifecycle::remove_unreferenced(&mut connection, store).await {
                tracing_punch_error(&error);
            }
            if let Err(error) = store.finish_retired(&mut connection).await {
                tracing_punch_error(&error);
            }
            released_punches = false;
        }
        let service_started = std::time::Instant::now();
        macro_rules! answer {
            ($reply:expr, $result:expr) => {{
                let result = $result;
                let ahead = match &result {
                    Err(WriteError::SegmentAhead(message)) => Some(message.clone()),
                    _ => None,
                };
                answer(&mut connection, &commits, $reply, result).await?;
                if let Some(message) = ahead {
                    return Err(Error::Failure(
                        command_surface::Failure::new(
                            command_surface::FailureKind::Refused,
                            message,
                        )
                        .with_code(sinex_store::failure::SEGMENT_AHEAD),
                    ));
                }
                // A commit whose segment owner record could not be synced was
                // refused. Stop rather than answer anything more, including a
                // resend that would find that commit recorded; the restart
                // writes the record again before accepting any work.
                if store.is_some_and(Blobs::owner_unsynced) {
                    return Err(Error::internal(
                        "the segment owner record could not be synced",
                    ));
                }
            }};
        }
        match job.work {
            WriterJob::BeginStoringInputs(name, reply) => {
                keys.begin_storing_inputs(&name);
                answer!(reply, Ok(()));
            }
            WriterJob::FinishRequest(operation, failed, reply) => {
                let result: Result<_, WriteError> = async {
                    let mut tx = connection.begin().await?;
                    sinex_store::requests::finish(tx.connection(), operation, failed).await?;
                    tx.commit().await?;
                    Ok(())
                }
                .await;
                answer!(reply, result);
            }
            WriterJob::BeginRequest(request, reply) => {
                let result: Result<_, WriteError> = async {
                    let mut tx = connection.begin().await?;
                    let accepted = request.begin(tx.connection()).await?;
                    tx.commit().await?;
                    Ok(accepted)
                }
                .await;
                answer!(reply, result);
            }
            WriterJob::Admit(admit, reply) => {
                let result = admit_batch(&mut connection, &admit, keys.as_ref(), store).await;
                let result = result.map(|mut admitted| {
                    batch_timings(
                        &mut admitted.outcome,
                        admit.batch().filter(|_| queues.report_timings),
                        live,
                        service_started.duration_since(job.queued_at),
                        service_started.elapsed(),
                    );
                    admitted
                });
                answer!(reply, result);
            }
            WriterJob::Replay(mut sequence, reply) => {
                answer!(
                    reply,
                    replay_sequence(&mut connection, &mut sequence, keys.as_ref()).await
                );
            }
            WriterJob::RecordReplay {
                operation,
                actor,
                scope,
                refusals,
                unlock,
                reply,
            } => {
                answer!(
                    reply,
                    record_replay(
                        &mut connection,
                        operation,
                        &actor,
                        &scope,
                        &refusals,
                        || {
                            if reply.is_closed() {
                                return Err(WriteError::Refused(
                                    "replay was cancelled before commit".into(),
                                ));
                            }
                            unlock.as_ref().map_or(Ok(()), |key| {
                                key.check()
                                    .map_err(|error| WriteError::Refused(error.to_string()))
                            })
                        }
                    )
                    .await
                );
            }
            WriterJob::Lifecycle {
                operation,
                roots,
                grants,
                reply,
            } => {
                answer!(
                    reply,
                    lifecycle_step(
                        &mut connection,
                        &operation,
                        roots,
                        keys.as_ref(),
                        store,
                        grants.as_deref()
                    )
                    .await
                );
            }
            WriterJob::LifecycleRelease { operation, reply } => {
                queues.held_keys.release(operation.0);
                answer!(reply, Ok::<(), WriteError>(()));
            }
            WriterJob::ReleaseOwnedBlob(release, reply) => {
                answer!(
                    reply,
                    release_owned_blob(&mut connection, store, *release).await
                );
            }
            WriterJob::BackupPause(operation, actor, reply) => {
                answer!(
                    reply,
                    crate::backup::policy::pause(&mut connection, operation, &actor)
                        .await
                        .map_err(WriteError::from)
                );
            }
            WriterJob::BackupFinish(operation, reply) => {
                answer!(
                    reply,
                    crate::backup::policy::finish(&mut connection, operation)
                        .await
                        .map_err(WriteError::from)
                );
            }
            WriterJob::BackupHold {
                operation,
                actor,
                reply,
            } => {
                answer!(
                    reply,
                    sinex_store::backup::hold(&mut connection, operation, &actor)
                        .await
                        .map(|(hold, _)| hold)
                        .map_err(WriteError::from)
                );
            }
            WriterJob::BackupSnapshot {
                operation,
                actor,
                reply,
            } => {
                answer!(
                    reply,
                    backup_snapshot(
                        &mut connection,
                        &url,
                        operation,
                        &actor,
                        &mut released_punches
                    )
                    .await
                );
            }
            WriterJob::BackupRelease {
                hold,
                operation,
                actor,
                reply,
            } => {
                let result = sinex_store::backup::release(&mut connection, hold, operation, &actor)
                    .await
                    .map_err(WriteError::from);
                if result.is_ok() {
                    released_punches = true;
                }
                answer!(reply, result);
            }
            WriterJob::Stage(write, reply) => {
                answer!(reply, stage_write(&mut connection, write, &reply).await);
            }
        }
    }
}

/// Release the caller's typed answer. A failure on a lost connection stops
/// the writer after the caller has its answer.
async fn answer<R>(
    connection: &mut AdmissionContext,
    commits: &watch::Sender<u64>,
    reply: Reply<R>,
    result: Result<R, WriteError>,
) -> crate::Result<()> {
    let lost = match &result {
        Ok(_) => {
            commits.send_modify(|n| *n += 1);
            None
        }
        Err(_) => connection.ping().await.err(),
    };
    // Admission has finished. A disconnected caller cannot undo it,
    // and the writer must still check the connection below.
    reply.send(result).ok();
    match lost {
        Some(cause) => Err(Error::internal(format!(
            "the writer lost its database connection: {cause}"
        ))),
        None => Ok(()),
    }
}

/// Queue and service partition the wait from submission through commit.
/// Only compute reporting fields when the daemon was asked for timings.
fn batch_timings(
    outcome: &mut Outcome,
    reported: Option<&Batch>,
    live: bool,
    queue: Duration,
    service: Duration,
) {
    outcome.timings.insert("queue", queue);
    outcome.timings.insert("service", service);
    if let Some(batch) = reported {
        use sinex_model::BatchKind;
        // The live queue also serves API requests and control frames.
        let live_capture = live
            && match &batch.kind {
                BatchKind::Source(_) => true,
                BatchKind::Ingress(frame) => {
                    frame.built_in_source.is_some()
                        && frame.refusal.is_none()
                        && frame.replace.is_none()
                }
                _ => false,
            };
        let timings: std::collections::BTreeMap<_, _> = outcome
            .timings
            .iter()
            .map(|(name, duration)| (*name, duration.as_secs_f64() * 1000.0))
            .collect();
        eprintln!(
            "{}",
            serde_json::json!({"admission_batch": {
                "live_capture": live_capture,
                "events": batch.event_count(), "admitted": outcome.admitted,
                "repeats": outcome.repeats, "replaced": outcome.replaced,
                "older": outcome.older, "superseded": outcome.superseded,
                "failures": outcome.failures, "timings_ms": timings
            }})
        );
    }
}

/// A transaction that could not run must remain pending at the producer.
/// Only invalid content can be recorded as a final refusal.
impl From<sqlx::Error> for WriteError {
    fn from(error: sqlx::Error) -> Self {
        sinex_store::Error::from(error).into()
    }
}

impl From<sinex_store::Error> for WriteError {
    fn from(error: sinex_store::Error) -> Self {
        use sinex_store::Error;
        use sinex_store::failure::{AdmissionDatabaseFailure, admission_database_failure};

        if let Some(database) = admission_database_failure(&error) {
            return match database {
                AdmissionDatabaseFailure::Unavailable(Some(code))
                | AdmissionDatabaseFailure::Cancelled(code) => {
                    Self::Unavailable(format!("database reported {code}"))
                }
                AdmissionDatabaseFailure::Unavailable(None) => Self::Unavailable(error.to_string()),
                AdmissionDatabaseFailure::InvalidData(code) => Self::InvalidData(code.into_owned()),
                AdmissionDatabaseFailure::Content(code) => {
                    Self::Refused(format!("database refused invalid data ({code})"))
                }
                AdmissionDatabaseFailure::Internal(Some(code)) => {
                    Self::Internal(format!("database operation failed ({code})"))
                }
                AdmissionDatabaseFailure::Internal(None) => {
                    Self::Internal("database operation failed".into())
                }
            };
        }
        match error {
            Error::SegmentAhead { .. } => Self::SegmentAhead(error.to_string()),
            Error::RequestConflict => Self::RequestConflict,
            Error::KeyOwnership
            | Error::LifecycleGrant
            | Error::LifecycleOwner
            | Error::MaterialSource => Self::Unauthorized(error.to_string()),
            Error::StaleCheckpoint => Self::Stale("signal checkpoint changed".into()),
            Error::ArchiveFirst(outputs) => Self::ArchiveFirst(outputs),
            Error::Blob(hashed_blobs::Error::Refused(_) | hashed_blobs::Error::Corrupt { .. }) => {
                Self::StorageRefused(error.to_string())
            }
            Error::Blob(hashed_blobs::Error::Io(ref cause))
                if matches!(
                    cause.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem
                ) =>
            {
                Self::StorageRefused(error.to_string())
            }
            Error::Blob(_) => Self::Unavailable(error.to_string()),
            Error::Invalid(_)
            | Error::InvalidCitation(_)
            | Error::Schema(sinex_schema::Error::Declaration(_)) => {
                Self::Refused(error.to_string())
            }
            Error::Unsealed(_) => Self::Refused(error.to_string()),
            _ => Self::Internal(error.to_string()),
        }
    }
}

async fn replay_sequence(
    connection: &mut AdmissionContext,
    sequence: &mut ReplaySequence,
    keys: &dyn DirtyKeys,
) -> Result<(Vec<Outcome>, Diff), WriteError> {
    let started = Instant::now();
    let refuse = |e: &dyn std::fmt::Display| WriteError::Refused(e.to_string());
    (sequence.check)().map_err(|e| refuse(&e))?;
    if let ReplayMode::Producer { ingress, scope } = &sequence.mode {
        let mut scope_tx = connection.begin().await?;
        if let Some(recorded) = crate::ingress::replay::recorded(&mut scope_tx, ingress)
            .await
            .map_err(crate::ingress::Check::write_error)?
        {
            scope_tx.rollback().await?;
            return Ok((vec![recorded], Diff::default()));
        }
        crate::ingress::replay::check_scope(&mut scope_tx, ingress)
            .await
            .map_err(crate::ingress::Check::write_error)?;
        // A refused replacement keeps its authorised scope, so another parse
        // cannot reuse that operation. Event changes still commit together.
        replay::begin(&mut scope_tx, sequence.operation, &sequence.actor, scope).await?;
        scope_tx
            .commit_checked(|| (sequence.check)().map_err(|e| refuse(&e)))
            .await?;
    }
    let mut tx = connection.begin().await?;
    if let ReplayMode::Producer { ingress, .. } = &sequence.mode {
        if let Some(recorded) = crate::ingress::replay::recorded(&mut tx, ingress)
            .await
            .map_err(crate::ingress::Check::write_error)?
        {
            tx.rollback().await?;
            return Ok((vec![recorded], Diff::default()));
        }
        crate::ingress::replay::check(&mut tx, ingress)
            .await
            .map_err(crate::ingress::Check::write_error)?;
    }
    let ack_number = if matches!(sequence.mode, ReplayMode::Producer { .. }) {
        Some(sinex_store::commit_log::reserve_frame_number(&mut tx).await?)
    } else {
        None
    };
    if matches!(sequence.mode, ReplayMode::Compare(_)) {
        // The archive references an operation, but a preview never commits
        // it. Its temporary row needs no selection or parser metadata.
        replay::begin(
            &mut tx,
            sequence.operation,
            &sequence.actor,
            &serde_json::json!({}),
        )
        .await?;
    }
    if matches!(sequence.mode, ReplayMode::Apply)
        && !replay::advance(
            &mut tx,
            sequence.operation,
            &sequence.actor,
            sequence.root,
            sequence.batches.range(),
        )
        .await?
    {
        // A concurrent continuation moved the boundary. Never advance past
        // a range it did not commit, or archive its new readings again.
        if replay::next_record(&mut tx, sequence.operation, sequence.root)
            .await?
            .is_some()
        {
            return Err(WriteError::Stale(
                "another continuation advanced replay".into(),
            ));
        }
        tx.rollback().await?;
        return Ok((Vec::new(), Diff::default()));
    }
    let archived_after = replay::last_archive_change(&mut tx).await?;
    let mut outcomes = Vec::new();
    while let Some(batch) = sequence.batches.next() {
        (sequence.check)().map_err(|e| refuse(&e))?;
        let batch = batch.map_err(|e| refuse(&e))?;
        let outcome = if matches!(batch.kind, sinex_model::BatchKind::ProducerReplay(_)) {
            let receipt = ack_number.ok_or_else(|| {
                WriteError::Refused("producer replay readings have no accepted frame".into())
            })?;
            tx.admit_producer_replay(&batch, keys, receipt).await?
        } else {
            tx.admit(&batch, keys).await?
        };
        outcomes.push(outcome);
    }
    let diff = if matches!(sequence.mode, ReplayMode::Producer { .. }) {
        Diff::default()
    } else {
        let admitted: Vec<uuid::Uuid> = outcomes
            .iter()
            .flat_map(|o| o.admitted_ids.iter().map(|id| id.0))
            .collect();
        let grants = match &sequence.mode {
            ReplayMode::Compare(grants) => Some(grants.as_str()),
            _ => None,
        };
        replay::diff(
            &mut tx,
            sequence.operation,
            archived_after,
            &admitted,
            grants,
        )
        .await?
    };
    if let ReplayMode::Producer { ingress, .. } = &sequence.mode {
        crate::ingress::replay::finish(
            &mut tx,
            ingress,
            &outcomes,
            ack_number.expect("producer replay reserved an ack number"),
        )
        .await
        .map_err(crate::ingress::Check::write_error)?;
    }
    if matches!(sequence.mode, ReplayMode::Compare(_)) {
        tx.rollback().await?;
    } else {
        if !matches!(sequence.mode, ReplayMode::Apply) {
            replay::claim_sequence(&mut tx, sequence.operation, sequence.root).await?;
        }
        tx.commit_checked(|| (sequence.check)().map_err(|e| refuse(&e)))
            .await?;
    }
    let held = started.elapsed();
    if let Some(first) = outcomes.first_mut() {
        first.timings.insert("replay_transaction", held);
    }
    if held > BULK_HOLD {
        eprintln!(
            "sinexd: replay {} held the writer for {held:?} ({} source bytes, {} batches)",
            sequence.operation,
            sequence.batches.bytes(),
            outcomes.len().saturating_sub(1)
        );
    }
    Ok((outcomes, diff))
}

async fn record_replay(
    connection: &mut PgConnection,
    operation: OperationId,
    actor: &str,
    scope: &Value,
    refusals: &[Value],
    check: impl FnOnce() -> Result<(), WriteError>,
) -> Result<(), WriteError> {
    let mut tx = connection.begin().await?;
    replay::begin(&mut tx, operation, actor, scope).await?;
    replay::record_refusals(&mut tx, operation, refusals).await?;
    check()?;
    tx.commit().await?;
    Ok(())
}

async fn stage_write(
    connection: &mut AdmissionContext,
    write: StageWrite,
    reply: &Reply<()>,
) -> Result<(), WriteError> {
    use sinex_store::stages;
    let mut tx = connection.begin().await?;
    let written = match &write {
        StageWrite::Begin {
            operation,
            actor,
            scope,
            inventory,
        } => stages::begin(tx.connection(), *operation, actor, scope, inventory).await,
        StageWrite::Progress {
            operation,
            inventory,
            unparsed,
            ..
        } => {
            async {
                if let Some(unparsed) = unparsed {
                    tx.register_unparsed(unparsed).await?;
                }
                stages::progress(tx.connection(), *operation, inventory).await
            }
            .await
        }
        StageWrite::Reopen { operation } => stages::reopen(tx.connection(), *operation).await,
        StageWrite::End {
            operation,
            result,
            counts,
            inventory,
            refusals,
        } => {
            stages::end(
                tx.connection(),
                *operation,
                *result,
                counts,
                inventory,
                refusals,
            )
            .await
        }
    };
    match written {
        Ok(()) => {
            tx.commit_checked(|| {
                if let StageWrite::Progress { check, .. } = &write {
                    if reply.is_closed() {
                        return Err(WriteError::Refused("stage stopped before commit".into()));
                    }
                    check().map_err(|e| WriteError::Refused(e.to_string()))?;
                }
                Ok::<_, WriteError>(())
            })
            .await?
        }
        Err(error) => {
            tx.rollback().await?;
            return Err(WriteError::from(error));
        }
    }
    Ok(())
}

/// Bytes a reading owns, released because an outside copy holds the same
/// bytes. The copy is checked before the release and again inside its
/// transaction, so the stored bytes go only while the copy is in place.
pub(crate) struct OwnedBlobRelease {
    pub actor: String,
    pub event: EventId,
    pub event_type: &'static str,
    pub payload: Value,
    pub blob: String,
    /// The lifecycle operation's kind, as its log names it.
    pub operation_kind: &'static str,
    pub scope: Value,
    pub still_present: Box<dyn Fn() -> bool + Send>,
}

pub(crate) struct ReleasedBlob {
    pub operation: OperationId,
    pub bytes_removed: bool,
}

async fn release_owned_blob(
    connection: &mut AdmissionContext,
    store: Option<&Blobs>,
    release: OwnedBlobRelease,
) -> Result<ReleasedBlob, WriteError> {
    let store = store.ok_or_else(|| sinex_store::Error::Invalid("no content store".into()))?;
    let changed =
        || sinex_store::Error::Invalid("the verified original changed before release".into());
    if !(release.still_present)() {
        return Err(changed().into());
    }
    let mut tx = connection.begin().await?;
    let operation = match lifecycle::release_owned_blob(
        tx.connection(),
        lifecycle::OwnedBlobRelease {
            event: release.event,
            event_type: release.event_type,
            payload: &release.payload,
            blob: &release.blob,
            actor: &release.actor,
            operation_kind: release.operation_kind,
            scope: &release.scope,
        },
    )
    .await
    {
        Ok(operation) => operation,
        Err(error) => {
            tx.rollback().await?;
            return Err(error.into());
        }
    };
    if !(release.still_present)() {
        tx.rollback().await?;
        return Err(changed().into());
    }
    tx.commit().await?;
    lifecycle::remove_unreferenced(connection, store).await?;
    let bytes_removed = lifecycle::owned_blob_removed(connection, &release.blob).await?;
    Ok(ReleasedBlob {
        operation,
        bytes_removed,
    })
}

fn lifecycle_priority(operation: &lifecycle::Operation) -> Priority {
    match operation.scope {
        sinex_model::lifecycle::Scope::MaterialOnly { .. } => Priority::Bulk,
        _ => Priority::Derived,
    }
}

async fn lifecycle_step(
    connection: &mut AdmissionContext,
    operation: &lifecycle::Operation,
    mut roots: lifecycle::Roots,
    keys: &dyn DirtyKeys,
    store: Option<&Blobs>,
    grants: Option<&str>,
) -> Result<LifecycleStep, WriteError> {
    let started = Instant::now();
    let mut tx = connection.begin().await?;
    // A cancelled caller can leave its already-queued batch to commit. The
    // next attempt must observe that commit here, after reaching the writer.
    let (progress, done) = lifecycle::saved_progress(tx.connection(), operation.id)
        .await?
        .unwrap_or_default();
    let mut skip = done;
    // Trim only a valid same-operation stream; malformed batches still reach
    // the lifecycle's existing validation and refusal.
    if !done
        && let lifecycle::Roots::Source {
            operation: source_operation,
            ids,
            complete,
        } = &mut roots
        && *source_operation == operation.id
        && operation.scope.streamed_source()
        && operation.act != sinex_model::lifecycle::Act::Undo
        && ids.windows(2).all(|pair| pair[0] < pair[1])
    {
        ids.retain(|id| progress.after.is_none_or(|after| *id > after));
        skip = ids.is_empty() && !*complete;
    }
    if skip {
        tx.rollback().await?;
        return Ok(LifecycleStep {
            step: Step::Moved {
                progress,
                counts: Default::default(),
                done,
                remove: Vec::new(),
            },
            held: started.elapsed(),
        });
    }
    let material_only = matches!(
        operation.scope,
        sinex_model::lifecycle::Scope::MaterialOnly { .. }
    );
    if material_only {
        // Cold compressed chunks and locks can make a single delete much slower
        // than the previous batch. Roll it back and retry fewer roots.
        lifecycle::set_batch_statement_timeout(tx.connection(), Duration::from_secs(2)).await?;
    }
    let single_root = match &roots {
        lifecycle::Roots::Source { ids, .. } if ids.len() == 1 => Some(ids[0]),
        _ => None,
    };
    let step = match tx
        .lifecycle_step(operation, progress, roots, keys, grants)
        .await
    {
        Ok(step) => step,
        Err(error)
            if material_only
                && matches!(
                    sinex_store::failure::admission_database_failure(&error),
                    Some(sinex_store::failure::AdmissionDatabaseFailure::Cancelled(_))
                ) =>
        {
            // A single root cannot be split. Record its refusal through the
            // same rollback and stop as any other refused committed prefix.
            if let Some(member) = single_root
                && progress.batches > 0
            {
                Step::Refused {
                    progress,
                    refusals: vec![Refusal {
                        member,
                        related_event: None,
                        reason: "one root exceeded the database statement timeout".into(),
                    }],
                }
            } else {
                tx.rollback().await?;
                return Err(WriteError::LifecycleBatchTimeout);
            }
        }
        Err(error) => {
            tx.rollback().await?;
            return Err(WriteError::from(error));
        }
    };
    match &step {
        Step::ReadModelsBusy => tx.rollback().await?,
        Step::Refused { progress, refusals } => {
            tx.rollback().await?;
            if progress.batches > 0 {
                // Record the stopped prefix before another job can resume
                // this operation. The refused batch and its position rolled back.
                lifecycle_end(connection, operation.id, refusals).await?;
            }
        }
        Step::Moved { remove, .. } => {
            tx.commit().await?;
            // Bytes left marked (no store here, or a failed punch) are
            // removed at the writer's next start.
            if !remove.is_empty()
                && let Some(store) = store
            {
                lifecycle::remove_unreferenced(connection, store).await?;
            }
        }
    }
    Ok(LifecycleStep {
        step,
        held: started.elapsed(),
    })
}

async fn lifecycle_end(
    connection: &mut AdmissionContext,
    operation: OperationId,
    refusals: &[Refusal],
) -> Result<(), WriteError> {
    let mut tx = connection.begin().await?;
    tx.end_operation(
        operation,
        sinex_model::lifecycle::OperationResult::StoppedEarly,
        refusals,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;

// A failed punch stays marked in PostgreSQL and the next reopen retries it.
fn tracing_punch_error(error: &sinex_store::Error) {
    eprintln!("deferred backup punch: {error}");
}

async fn backup_snapshot(
    connection: &mut AdmissionContext,
    url: &str,
    operation: OperationId,
    actor: &str,
    released_punches: &mut bool,
) -> Result<sinex_store::backup::Snapshot, WriteError> {
    let (hold, created) = sinex_store::backup::hold(connection, operation, actor).await?;
    if !created {
        return Err(WriteError::Refused(
            "a fresh exported snapshot needs a fresh backup operation".into(),
        ));
    }
    match export_snapshot(url, hold).await {
        Ok(snapshot) => Ok(snapshot),
        Err(error) => {
            // Only a freshly committed hold reaches this point. No client
            // could have received a job for it, so no client can release it.
            match sinex_store::backup::release(connection, operation, OperationId::new(), actor)
                .await
            {
                Ok(_) => {
                    *released_punches = true;
                    Err(error)
                }
                Err(cleanup) => Err(WriteError::Internal(format!(
                    "{error}; could not confirm release of backup hold {operation}: {cleanup}"
                ))),
            }
        }
    }
}

async fn export_snapshot(
    url: &str,
    hold: sinex_model::backup::Hold,
) -> Result<sinex_store::backup::Snapshot, WriteError> {
    let operation = hold.id;
    // No queued write advances the boundary before the exporting transaction opens.
    let options = url
        .parse::<sqlx::postgres::PgConnectOptions>()
        .map_err(|error| WriteError::Unavailable(error.to_string()))?
        .application_name(&crate::backup::policy::application(operation));
    let exporter = PgConnection::connect_with(&options)
        .await
        .map_err(|error| WriteError::Unavailable(error.to_string()))?;
    Ok(sinex_store::backup::Snapshot::export(exporter, hold, url.to_owned()).await?)
}
