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
//! deliveries with it, still checking its observed position and revision.
//! Lifecycle batches, owned-blob release, stage-only inventory and backup
//! operations have their own transactions.
use crate::{Error, Result};
use std::collections::BTreeMap;

use serde_json::Value;
use sinex_model::event_types::library::FileCopy;
use sinex_model::{Batch, EventId, EventPayload, OperationId};
use sinex_store::lifecycle::{self, Progress, Refusal, Step};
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
    Compare,
    Apply,
    Producer {
        ingress: Box<crate::ingress::replay::CheckedReplay>,
        scope: Value,
    },
}

type Reply<T> = oneshot::Sender<Result<T, WriteError>>;

enum WriterJob {
    Admit(Box<Admit>, Reply<Admitted>),
    BeginRequest {
        caller: String,
        id: String,
        actor: String,
        arguments: Value,
        reply: Reply<sinex_store::requests::Accepted>,
    },
    FinishRequest(OperationId, bool, Reply<()>),
    Replay(Box<ReplaySequence>, Reply<(Vec<Outcome>, Diff)>),
    Lifecycle {
        operation: Box<lifecycle::Operation>,
        roots: lifecycle::Roots,
        grants: Option<String>,
        reply: Reply<LifecycleStep>,
    },
    LifecycleEnd {
        operation: OperationId,
        refusals: Vec<Refusal>,
        reply: Reply<()>,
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

/// A staged binding's accounting once a batch commits, short of admission's
/// decisions for that batch: the writer adds them and saves it under the
/// batch's binding in the transaction that saves its cursor, so a
/// resumed stage's accounting includes exactly what was committed.
#[derive(Clone, Debug)]
pub(crate) struct StageCheckpoint {
    pub operation: OperationId,
    pub accounting: sinex_model::Accounting,
}

/// One batch for admission: what must hold for it to commit, and what
/// commits beside it in its transaction.
struct Admit {
    batch: Option<Arc<Batch>>,
    /// Run before and after admission (cancellation, unlock expiry).
    check: AdmissionCheck,
    precondition: Option<Precondition>,
    /// Content refused by admission becomes the source's recorded failures,
    /// so the source advances past it.
    record_refusals: bool,
    side_write: Option<SideWrite>,
}

impl Admit {
    fn plain(batch: Arc<Batch>) -> Self {
        Self::new(Some(batch))
    }

    fn new(batch: Option<Arc<Batch>>) -> Self {
        Self {
            batch,
            check: Arc::new(|| Ok(())),
            precondition: None,
            record_refusals: false,
            side_write: None,
        }
    }
}

/// What a commit saves beside its batch, committed with it or not at all.
enum SideWrite {
    /// A staged binding's accounting with admission's decisions for the batch.
    Stage(StageCheckpoint),
    /// A request step's answer; a retry of the step is answered from it.
    Request(RequestStep),
    /// A complete watch decision, including any dispatched deliveries.
    Signals(Box<sinex_store::signals::Commit>),
}

type ResponseBuilder = Arc<dyn Fn(&Outcome) -> Result<Value> + Send + Sync>;

/// The committed answer is computed from admission's actual outcome.
#[derive(Clone)]
pub(crate) struct RequestStep {
    pub request: StepRequest,
    pub index: usize,
    pub response: ResponseBuilder,
}

/// The request whose step this is.
#[derive(Clone)]
pub(crate) enum StepRequest {
    /// Accepted before its steps ran.
    Accepted(OperationId),
    /// Accepted and finished with this one step, so a refusal leaves no
    /// request behind and its ID stays free.
    Whole {
        caller: String,
        id: String,
        actor: String,
        arguments: Value,
    },
}

impl StepRequest {
    async fn operation(&self, conn: &mut PgConnection) -> Result<OperationId, sinex_store::Error> {
        match self {
            Self::Accepted(operation) => Ok(*operation),
            Self::Whole {
                caller,
                id,
                actor,
                arguments,
            } => {
                let request = sinex_store::requests::Request {
                    caller,
                    id,
                    actor,
                    arguments,
                };
                Ok(sinex_store::requests::begin(conn, &request)
                    .await?
                    .operation)
            }
        }
    }
}

pub(crate) struct Admitted {
    pub outcome: Outcome,
    /// A request step's committed answer.
    pub reply: Option<Value>,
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
        self.ask(Priority::Live, |reply| WriterJob::BeginRequest {
            caller,
            id,
            actor,
            arguments,
            reply,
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

    pub(crate) async fn submit_request(
        &self,
        priority: Priority,
        batch: Option<Batch>,
        step: RequestStep,
        check: AdmissionCheck,
        precondition: Option<Precondition>,
    ) -> Result<Admitted, WriteError> {
        let admitted = self
            .admit(
                priority,
                Admit {
                    check,
                    precondition,
                    side_write: Some(SideWrite::Request(step)),
                    ..Admit::new(batch.map(Arc::new))
                },
            )
            .await?;
        if admitted.reply.is_none() {
            return Err(WriteError::Internal(
                "request admission omitted its reply".into(),
            ));
        }
        Ok(admitted)
    }

    /// Shared by keyed computations in commands and the background runner.
    pub(crate) async fn lock_derivations(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.derivations.clone().lock_owned().await
    }

    /// A batch admitted only while `check` passes and, when given,
    /// `precondition` holds in its transaction.
    pub(crate) async fn submit_checked(
        &self,
        priority: Priority,
        batch: Batch,
        check: AdmissionCheck,
        precondition: Option<Precondition>,
    ) -> Result<Outcome, WriteError> {
        self.admit(
            priority,
            Admit {
                check,
                precondition,
                ..Admit::plain(batch.into())
            },
        )
        .await
        .map(|admitted| admitted.outcome)
    }

    /// A source advances past refused content, retaining its bytes and failures.
    pub(crate) async fn submit_source(
        &self,
        priority: Priority,
        batch: Batch,
        check: AdmissionCheck,
        stage: Option<StageCheckpoint>,
    ) -> Result<Outcome, WriteError> {
        // Backup pauses publication before asking this writer for its snapshot.
        let _publication: tokio::sync::OwnedRwLockReadGuard<()> =
            self.source_publication.enter().await;
        self.admit(
            priority,
            Admit {
                check,
                record_refusals: true,
                side_write: stage.map(SideWrite::Stage),
                ..Admit::plain(batch.into())
            },
        )
        .await
        .map(|admitted| admitted.outcome)
    }

    /// Evaluations read one snapshot. An outlet update only needs the
    /// checkpoint revision that the side write checks.
    pub(crate) async fn submit_signals(
        &self,
        batch: Option<Batch>,
        checkpoint: Box<sinex_store::signals::Commit>,
        check: Option<AdmissionCheck>,
    ) -> Result<Outcome, WriteError> {
        let mut admit = Admit::new(batch.map(Arc::new));
        if let Some(expected) = checkpoint.observed_seq {
            admit.precondition = Some(Arc::new(move |conn, _| {
                Box::pin(async move {
                    if sinex_store::query::current_seq(conn).await? != expected {
                        return Err(WriteError::Stale(
                            "signal evaluation input snapshot changed".into(),
                        ));
                    }
                    Ok(())
                })
            }));
        }
        if let Some(check) = check {
            admit.check = check;
        }
        admit.side_write = Some(SideWrite::Signals(checkpoint));
        self.admit(Priority::Live, admit)
            .await
            .map(|admitted| admitted.outcome)
    }

    /// Submit a batch and wait until it is committed (or refused).
    pub(crate) async fn submit(
        &self,
        priority: Priority,
        batch: impl Into<Arc<Batch>>,
    ) -> Result<Outcome, WriteError> {
        self.admit(priority, Admit::plain(batch.into()))
            .await
            .map(|admitted| admitted.outcome)
    }

    /// Admit one batch with what it requires and what commits beside it.
    async fn admit(&self, priority: Priority, admit: Admit) -> Result<Admitted, WriteError> {
        self.ask(priority, |reply| WriterJob::Admit(Box::new(admit), reply))
            .await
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
    ) -> Result<(), WriteError> {
        self.ask(Priority::Derived, |reply| WriterJob::RecordReplay {
            operation,
            actor,
            scope,
            refusals,
            reply,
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

    pub(crate) async fn lifecycle_batch(
        &self,
        operation: &lifecycle::Operation,
        roots: lifecycle::Roots,
        grants: Option<&str>,
    ) -> Result<LifecycleStep, WriteError> {
        let priority = if matches!(
            operation.scope,
            sinex_model::lifecycle::Scope::MaterialOnly { .. }
        ) {
            Priority::Bulk
        } else {
            Priority::Derived
        };
        self.ask(priority, |reply| WriterJob::Lifecycle {
            operation: Box::new(operation.clone()),
            roots,
            grants: grants.map(str::to_owned),
            reply,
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

    /// End an operation stopped early, recording what refused it.
    pub(crate) async fn lifecycle_stopped(
        &self,
        operation: OperationId,
        refusals: Vec<Refusal>,
    ) -> Result<(), WriteError> {
        self.ask(Priority::Derived, |reply| WriterJob::LifecycleEnd {
            operation,
            refusals,
            reply,
        })
        .await
    }

    /// Release the holds of an operation whose driver stopped without
    /// ending it, after any batch it queued on the same queue.
    pub(crate) async fn lifecycle_release(
        &self,
        operation: &lifecycle::Operation,
    ) -> Result<(), WriteError> {
        let priority = if matches!(
            operation.scope,
            sinex_model::lifecycle::Scope::MaterialOnly { .. }
        ) {
            Priority::Bulk
        } else {
            Priority::Derived
        };
        let id = operation.id;
        self.ask(priority, |reply| WriterJob::LifecycleRelease {
            operation: id,
            reply,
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
        let deadline = if matches!(&work, WriterJob::BeginRequest { .. }) {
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
    Ok(context.with_releasable_blob_kind(FileCopy::EVENT_TYPE))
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
            WriterJob::BeginRequest {
                caller,
                id,
                actor,
                arguments,
                reply,
            } => {
                let result: Result<_, WriteError> = async {
                    let mut tx = connection.begin().await?;
                    let accepted = sinex_store::requests::begin(
                        tx.connection(),
                        &sinex_store::requests::Request {
                            caller: &caller,
                            id: &id,
                            actor: &actor,
                            arguments: &arguments,
                        },
                    )
                    .await?;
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
                        admit.batch.as_deref().filter(|_| queues.report_timings),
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
                reply,
            } => {
                answer!(
                    reply,
                    record_replay(&mut connection, operation, &actor, &scope, &refusals)
                        .await
                        .map(drop)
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
            WriterJob::LifecycleEnd {
                operation,
                refusals,
                reply,
            } => {
                answer!(
                    reply,
                    lifecycle_end(&mut connection, operation, &refusals)
                        .await
                        .map(drop)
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
                    backup_snapshot(&mut connection, &url, operation, &actor).await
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
                answer!(reply, stage_write(&mut connection, write).await.map(drop));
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

/// Admit one batch in one transaction, with its precondition and side write.
async fn admit_batch(
    connection: &mut AdmissionContext,
    admit: &Admit,
    keys: &dyn DirtyKeys,
    store: Option<&Blobs>,
) -> Result<Admitted, WriteError> {
    let batch = admit.batch.as_deref();
    let error = match admit_attempt(connection, admit, batch, keys, store).await? {
        Attempt::Committed(done) => return Ok(done),
        Attempt::Refused(error) => error,
    };
    let Some(batch) = batch.filter(|batch| admit.record_refusals && refusable_source(batch)) else {
        return Err(error.into());
    };
    let reason = recordable_refusal(error)?;
    // Charge records refused on their own first. If the remaining records
    // still conflict as a group, charge the original refusal to the batch.
    if let Some(records) = refused_records(connection, batch, keys).await?
        && !records.is_empty()
    {
        let partial = refused_source(batch, &records);
        match admit_attempt(connection, admit, Some(&partial), keys, store).await? {
            Attempt::Committed(done) => return Ok(done),
            Attempt::Refused(error) => {
                recordable_refusal(error)?;
            }
        }
    }
    let failed = refused_source(batch, &whole_batch(batch, &reason));
    match admit_attempt(connection, admit, Some(&failed), keys, store).await? {
        Attempt::Committed(done) => Ok(done),
        Attempt::Refused(error) => Err(error.into()),
    }
}

/// Only admission can refuse source content. A failed precondition, side
/// write or final check aborts the job, even if it reports invalid data.
enum Attempt {
    Committed(Admitted),
    Refused(sinex_store::Error),
}

async fn admit_attempt(
    connection: &mut AdmissionContext,
    admit: &Admit,
    batch: Option<&Batch>,
    keys: &dyn DirtyKeys,
    store: Option<&Blobs>,
) -> Result<Attempt, WriteError> {
    let check = &*admit.check;
    let unavailable = |e: &dyn std::fmt::Display| WriteError::Unavailable(e.to_string());
    let checks_started = std::time::Instant::now();
    check().map_err(|error| WriteError::Refused(error.to_string()))?;
    let names: Vec<String> = batch
        .into_iter()
        .flat_map(Batch::stored_bytes)
        .map(str::to_owned)
        .collect();
    if !names.is_empty() {
        let missing = match store {
            Some(store) => store
                .first_missing(connection, &names)
                .await
                .map_err(|e| unavailable(&e))?,
            None => names.first().cloned(),
        };
        if let Some(name) = missing {
            return Err(WriteError::Unavailable(format!(
                "the content store does not hold {name}; store the bytes again and resubmit"
            )));
        }
    }
    let checks_time = checks_started.elapsed();
    let begin_started = std::time::Instant::now();
    let mut tx = connection.begin().await?;
    let begin_time = begin_started.elapsed();
    let request = match &admit.side_write {
        Some(SideWrite::Request(step)) => {
            Some((step.request.operation(tx.connection()).await?, step.index))
        }
        _ => None,
    };
    if let Some((operation, index)) = request
        && let Some(recorded) =
            sinex_store::requests::step(tx.connection(), operation, index).await?
    {
        let recorded: sinex_store::requests::CommittedStep = serde_json::from_value(recorded)
            .map_err(|error| WriteError::Internal(format!("committed request outcome: {error}")))?;
        tx.rollback().await?;
        return Ok(Attempt::Committed(Admitted {
            outcome: recorded.outcome(),
            reply: Some(recorded.reply),
        }));
    }
    if let Some(precondition) = &admit.precondition
        && let Err(refusal) = precondition(tx.connection(), batch).await
    {
        tx.rollback().await?;
        return Err(refusal);
    }
    let mut outcome = match batch {
        None => Outcome::default(),
        Some(batch) => match tx.admit(batch, keys).await {
            Ok(outcome) => outcome,
            Err(error) => {
                tx.rollback().await?;
                return Ok(Attempt::Refused(error));
            }
        },
    };
    let saved = async {
        let reply = save_side_write(
            &mut tx,
            batch,
            admit.side_write.as_ref(),
            request,
            &mut outcome,
            keys,
        )
        .await?;
        check().map_err(|error| WriteError::Refused(error.to_string()))?;
        Ok(reply)
    }
    .await;
    let reply = match saved {
        Ok(reply) => reply,
        Err(error) => {
            tx.rollback().await?;
            return Err(error);
        }
    };
    let started = Instant::now();
    tx.commit().await?;
    outcome.timings.insert("commit", started.elapsed());
    outcome.timings.insert("checks", checks_time);
    outcome.timings.insert("begin", begin_time);
    Ok(Attempt::Committed(Admitted { outcome, reply }))
}

/// A missing seal or invalid citation gives no evidence that could
/// justify advancing the source cursor, even when isolating a single row.
fn recordable_refusal(error: sinex_store::Error) -> Result<String, WriteError> {
    if matches!(
        error,
        sinex_store::Error::Unsealed(_) | sinex_store::Error::InvalidCitation(_)
    ) {
        return Err(error.into());
    }
    let error = WriteError::from(error);
    error.content_refusal().ok_or(error)
}

/// Side writes use the actual admission outcome and share its transaction.
async fn save_side_write(
    tx: &mut sinex_store::AdmissionTransaction<'_>,
    batch: Option<&Batch>,
    side_write: Option<&SideWrite>,
    request: Option<(OperationId, usize)>,
    outcome: &mut Outcome,
    keys: &dyn DirtyKeys,
) -> Result<Option<Value>, WriteError> {
    match side_write {
        None => {}
        Some(SideWrite::Stage(stage)) => {
            let batch = batch.expect("a stage checkpoint accompanies a source batch");
            save_stage(tx.connection(), batch, stage, outcome).await?;
        }
        Some(SideWrite::Request(step)) => {
            let (operation, index) = request.expect("a request step has its request");
            let reply = (step.response)(outcome)
                .map_err(|error| WriteError::Internal(error.to_string()))?;
            if let Some(batch) = batch {
                sinex_store::runs::end(tx.connection(), batch.run).await?;
            }
            let recorded = sinex_store::requests::CommittedStep::new(reply.clone(), outcome);
            let recorded = serde_json::to_value(recorded)
                .map_err(|error| WriteError::Internal(error.to_string()))?;
            sinex_store::requests::save_step(tx.connection(), operation, index, &recorded).await?;
            if matches!(step.request, StepRequest::Whole { .. }) {
                sinex_store::requests::finish(tx.connection(), operation, false).await?;
            }
            return Ok(Some(reply));
        }
        Some(SideWrite::Signals(commit)) => save_signal_commit(tx, keys, commit, outcome).await?,
    }
    Ok(None)
}

/// A signal checkpoint may be accompanied by several deliveries. Each is
/// admitted in the same transaction before recording the dispatch.
async fn save_signal_commit(
    tx: &mut sinex_store::AdmissionTransaction<'_>,
    keys: &dyn DirtyKeys,
    commit: &sinex_store::signals::Commit,
    outcome: &mut Outcome,
) -> Result<(), WriteError> {
    if let Some(handed) = &commit.deliveries {
        for (event, read) in &handed.events {
            let delivery = Batch {
                run: handed.run,
                kind: sinex_model::BatchKind::Derived {
                    derivation: crate::signals::DELIVERIES.into(),
                    scope: sinex_model::batch::DerivedScope::Keys {
                        position: commit.observed_seq.unwrap_or(0),
                        keys: vec![sinex_model::batch::ComputedKey {
                            key: event.payload["delivery_id"].clone(),
                            dirty_seq: commit.observed_seq.unwrap_or(0),
                            wait: None,
                            reads: Vec::new(),
                        }],
                        read: *read,
                        replaces_at_most: None,
                    },
                },
                records: vec![sinex_model::RecordOutcome::Events {
                    location: None,
                    events: vec![event.clone()],
                }],
                archive: vec![],
            };
            let admitted = tx.admit(&delivery, keys).await?;
            if admitted.superseded_input != 0 {
                return Err(WriteError::Stale(
                    "delivery inputs stopped being available".into(),
                ));
            }
            *outcome += admitted;
        }
    }
    let mut state = commit.checkpoint.clone();
    if commit.observed_seq.is_some() {
        state.observed_seq = sinex_store::query::current_seq(tx).await?;
    }
    sinex_store::signals::save(tx, &commit.host, commit.expected_revision, &state).await?;
    Ok(())
}

/// Whether a refused source batch may record its records as failures: each
/// event lies within its record, and none carries separately owned files,
/// which need a material reference before their events can be discarded.
fn refusable_source(batch: &Batch) -> bool {
    matches!(batch.kind, sinex_model::BatchKind::Source(_))
        && batch.events().all(|event| event.owned_blobs.is_empty())
        && batch.records.iter().all(|record| match record {
            // Validation can fail before admission checks the event origins.
            // Never charge an unrelated enclosing record for such a refusal.
            sinex_model::RecordOutcome::Events { location, events } => {
                location.is_some_and(|location| {
                    events
                        .iter()
                        .all(|e| e.location().map(|(l, _)| l) == Some(location))
                })
            }
            _ => true,
        })
}

/// Every event-bearing record of `batch` refused for `reason`.
fn whole_batch(batch: &Batch, reason: &str) -> BTreeMap<usize, String> {
    batch
        .records
        .iter()
        .enumerate()
        .filter(|(_, record)| matches!(record, sinex_model::RecordOutcome::Events { .. }))
        .map(|(index, _)| (index, reason.to_owned()))
        .collect()
}

/// `batch` with the `refused` records replaced by failures.
fn refused_source(batch: &Batch, refused: &BTreeMap<usize, String>) -> Batch {
    let mut failed = batch.clone();
    for (index, reason) in refused {
        if let sinex_model::RecordOutcome::Events {
            location: Some(location),
            ..
        } = failed.records[*index]
        {
            failed.records[*index] = sinex_model::RecordOutcome::Failure {
                location,
                reason: format!("content refused: {reason}"),
            };
        }
    }
    failed
}

/// The event-bearing records of `batch` that admission refuses on their own,
/// with their reasons, found by halving the records in transactions that are
/// rolled back. `None` when the batch without any records is refused too:
/// the refusal belongs to the batch, not to a record.
async fn refused_records(
    connection: &mut AdmissionContext,
    batch: &Batch,
    keys: &dyn DirtyKeys,
) -> Result<Option<BTreeMap<usize, String>>, WriteError> {
    let records: Vec<usize> = batch
        .records
        .iter()
        .enumerate()
        .filter(|(_, record)| matches!(record, sinex_model::RecordOutcome::Events { .. }))
        .map(|(index, _)| index)
        .collect();
    if trial(connection, batch, &[], keys).await?.is_some() {
        return Ok(None);
    }
    let mut refused = BTreeMap::new();
    let mut pending = vec![records.as_slice()];
    while let Some(part) = pending.pop() {
        let Some(reason) = trial(connection, batch, part, keys).await? else {
            continue;
        };
        if let [index] = part {
            refused.insert(*index, reason);
        } else {
            let (left, right) = part.split_at(part.len() / 2);
            pending.extend([right, left]);
        }
    }
    Ok(Some(refused))
}

/// The content refusal of admitting `batch` with only the event-bearing
/// `records`, in a transaction that is always rolled back.
async fn trial(
    connection: &mut AdmissionContext,
    batch: &Batch,
    records: &[usize],
    keys: &dyn DirtyKeys,
) -> Result<Option<String>, WriteError> {
    let mut part = batch.clone();
    part.records = batch
        .records
        .iter()
        .enumerate()
        .filter(|(index, record)| {
            !matches!(record, sinex_model::RecordOutcome::Events { .. })
                || records.binary_search(index).is_ok()
        })
        .map(|(_, record)| record.clone())
        .collect();
    let mut tx = connection.begin().await?;
    let admitted = tx.admit(&part, keys).await;
    tx.rollback().await?;
    match admitted {
        Ok(_) => Ok(None),
        Err(error) => recordable_refusal(error).map(Some),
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
        scope_tx.commit().await?;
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
    if matches!(sequence.mode, ReplayMode::Compare) {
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
        replay::diff(&mut tx, sequence.operation, archived_after, &admitted).await?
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
    if matches!(sequence.mode, ReplayMode::Compare) {
        tx.rollback().await?;
    } else {
        (sequence.check)().map_err(|e| refuse(&e))?;
        if !matches!(sequence.mode, ReplayMode::Apply) {
            replay::claim_sequence(&mut tx, sequence.operation, sequence.root).await?;
        }
        tx.commit().await?;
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
) -> Result<Outcome, WriteError> {
    let mut tx = connection.begin().await?;
    replay::begin(&mut tx, operation, actor, scope).await?;
    replay::record_refusals(&mut tx, operation, refusals).await?;
    tx.commit().await?;
    Ok(Outcome::default())
}

/// Save a staged binding's accounting, with admission's decisions for the
/// batch. The cursor stays in `raw.positions`, saved by the same transaction.
async fn save_stage(
    conn: &mut PgConnection,
    batch: &Batch,
    stage: &StageCheckpoint,
    outcome: &Outcome,
) -> Result<(), sinex_store::Error> {
    let sinex_model::BatchKind::Source(progress) = &batch.kind else {
        return Err(sinex_store::Error::Invalid(
            "a stage checkpoint comes with a source batch".into(),
        ));
    };
    let mut accounting = stage.accounting.clone();
    crate::stage::decided(&mut accounting, outcome);
    sinex_store::stages::checkpoint(
        conn,
        stage.operation,
        &progress.binding,
        &sinex_model::stage::Checkpoint { accounting },
    )
    .await
}

async fn stage_write(
    connection: &mut AdmissionContext,
    write: StageWrite,
) -> Result<Outcome, WriteError> {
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
        Ok(()) => tx.commit().await?,
        Err(error) => {
            tx.rollback().await?;
            return Err(WriteError::from(error));
        }
    }
    Ok(Outcome::default())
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
    let mut progress = Progress::default();
    // A cancelled caller can leave its already-queued batch to commit. The
    // next attempt must observe that commit here, after reaching the writer.
    if let Some((saved, done)) = lifecycle::saved_progress(tx.connection(), operation.id).await? {
        progress = saved;
        if done {
            tx.rollback().await?;
            return Ok(LifecycleStep {
                step: Step::Moved {
                    progress,
                    counts: Default::default(),
                    done: true,
                    remove: Vec::new(),
                },
                held: started.elapsed(),
            });
        }
    }
    // Trim only a valid same-operation stream; malformed batches still reach
    // the lifecycle's existing validation and refusal.
    if let lifecycle::Roots::Source {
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
        if ids.is_empty() && !*complete {
            tx.rollback().await?;
            return Ok(LifecycleStep {
                step: Step::Moved {
                    progress,
                    counts: Default::default(),
                    done: false,
                    remove: Vec::new(),
                },
                held: started.elapsed(),
            });
        }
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
    let step = match tx
        .lifecycle_step(operation, progress, roots, keys, grants)
        .await
    {
        Ok(step) => step,
        Err(error) => {
            tx.rollback().await?;
            if material_only
                && matches!(
                    sinex_store::failure::admission_database_failure(&error),
                    Some(sinex_store::failure::AdmissionDatabaseFailure::Cancelled(_))
                )
            {
                return Err(WriteError::LifecycleBatchTimeout);
            }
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
) -> Result<Outcome, WriteError> {
    let mut tx = connection.begin().await?;
    tx.end_operation(
        operation,
        sinex_model::lifecycle::OperationResult::StoppedEarly,
        refusals,
    )
    .await?;
    tx.commit().await?;
    Ok(Outcome::default())
}

#[cfg(test)]
mod tests;

// A failed punch stays marked in PostgreSQL and the next reopen retries it.
fn tracing_punch_error(error: &sinex_store::Error) {
    eprintln!("deferred backup punch: {error}");
}

async fn backup_snapshot(
    connection: &mut AdmissionContext,
    url: &str,
    operation: OperationId,
    actor: &str,
) -> Result<sinex_store::backup::Snapshot, WriteError> {
    let (hold, created) = sinex_store::backup::hold(connection, operation, actor).await?;
    if !created {
        return Err(WriteError::Refused(
            "a fresh exported snapshot needs a fresh backup operation".into(),
        ));
    }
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
