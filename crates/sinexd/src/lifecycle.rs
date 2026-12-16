//! Lifecycle operations through the one writer: archive, restore, tombstone
//! and undo, their comparisons, and resuming one that stopped early. Each
//! batch is one writer job, so live admission runs between batches; the batch
//! size follows how long the previous batch held the writer.
//!
//! Source scopes stream their reading IDs once on the read connection at the
//! operation's start position and saved lower bound; the writer never waits
//! for that stream inside a transaction. Batch sizing counts only time on the
//! writer, not selection or queueing. A batch that exceeds the statement
//! timeout rolls back and retries with fewer roots; one that meets a search or
//! embedding index lock retries the same roots outside the writer without
//! advancing.
use crate::Result;
use crate::writer::{WriteError, WriterHandle};
use futures::TryStreamExt;
use serde_json::{Value, json};
use sinex_model::lifecycle::{Act, Scope};
use sinex_model::{DbCheck, OperationId};
use sinex_store::lifecycle::{self, Comparison, Counts, Operation, Progress, Refusal};
use sqlx::PgConnection;

type SourceRoots<'a> = futures::stream::BoxStream<'a, sinex_store::Result<uuid::Uuid>>;

const FIRST_ROOTS: i64 = 256;
const FIRST_MATERIAL_ONLY_ROOTS: i64 = 16;

/// How an operation ended, as a caller is told.
#[derive(Debug)]
pub(crate) enum Answer {
    /// Ended `ok`, or a comparison: the cascade.
    Done(Value),
    /// Refused before anything moved; nothing was recorded.
    Refused(String),
    /// Moved some batches, then met a refusal; resumable.
    StoppedEarly(String, Value),
}

impl Answer {
    /// The reply every surface gives: ok, refused (kind `refused`, nothing
    /// moved), or stopped early with what moved.
    pub(crate) fn reply(self) -> sinex_protocol::Reply {
        use command_surface::{Failure, FailureKind};
        match self {
            Self::Done(result) => sinex_protocol::Reply::Ok { result },
            Self::Refused(reason) => {
                sinex_protocol::Reply::failed(Failure::new(FailureKind::Refused, reason))
            }
            Self::StoppedEarly(reason, result) => sinex_protocol::Reply::StoppedEarly {
                failure: sinex_protocol::stopped_early(Failure::new(FailureKind::Refused, reason)),
                result,
            },
        }
    }
}

/// Start `act` over `scope`, or with `compare` report what it would move.
pub(crate) async fn run(
    read: &mut PgConnection,
    writer: &WriterHandle,
    act: Act,
    actor: &str,
    scope: Scope,
    compare: bool,
) -> Result<Answer> {
    let op = lifecycle::begin(read, act, actor, scope).await?;
    run_operation(read, writer, &op, compare).await
}

/// Use an operation whose subjects and cut have already been accepted.
pub(crate) async fn run_operation(
    read: &mut PgConnection,
    writer: &WriterHandle,
    op: &Operation,
    compare: bool,
) -> Result<Answer> {
    if matches!(op.scope, Scope::MaterialOnly { .. }) && op.actor != "operator" {
        return Err(crate::Error::refused(
            "only the operator can select material-only readings",
        ));
    }
    if compare {
        return preview(read, op).await;
    }
    crate::request_deadline::release_read_deadline(read).await?;
    let source = source_roots(read, op, None)?;
    drive(writer, op, Progress::default(), source, None).await
}

fn source_roots<'a>(
    read: &'a mut PgConnection,
    op: &'a Operation,
    after: Option<uuid::Uuid>,
) -> Result<Option<SourceRoots<'a>>> {
    Ok(match &op.scope {
        Scope::Source { .. } => Some(lifecycle::source_roots(read, op, after)?),
        Scope::MaterialOnly {
            source,
            parser_version,
            ..
        } => {
            let rule = sinex_sources::sources::sinnix_lake::lake_source(source)
                .filter(|source| source.spec.parser_version == *parser_version)
                .and_then(|source| source.material_only)
                .ok_or_else(|| {
                    crate::Error::refused("the operation's parser rule is unavailable")
                })?;
            Some(lifecycle::material_only_roots(
                read,
                op,
                after,
                rule.event_type,
                rule.record_field,
                rule.matches,
            )?)
        }
        _ => None,
    })
}

pub(crate) async fn preview(read: &mut PgConnection, op: &Operation) -> Result<Answer> {
    compare(read, op, false).await
}

pub(crate) async fn preview_granted(read: &mut PgConnection, op: &Operation) -> Result<Answer> {
    use sqlx::Connection;
    let mut tx = read.begin().await?;
    sinex_store::query::read_one_snapshot(&mut tx).await?;
    let answer = compare(&mut tx, op, true).await?;
    tx.commit().await?;
    Ok(answer)
}

async fn compare(read: &mut PgConnection, op: &Operation, check_grants: bool) -> Result<Answer> {
    if matches!(op.scope, Scope::MaterialOnly { .. }) {
        let mut roots = source_roots(read, op, None)?.expect("material-only scope streams roots");
        let mut matching_readings = 0u64;
        while roots.try_next().await?.is_some() {
            matching_readings += 1;
        }
        return Ok(Answer::Done(json!({
            "compare_only": true,
            "act": op.act.as_db(),
            "scope": op.scope,
            "matching_readings": matching_readings,
        })));
    }
    let Comparison { counts, refusals } =
        lifecycle::compare_with_grants(read, op, FIRST_ROOTS * 16, check_grants).await?;
    Ok(Answer::Done(json!({
        "compare_only": true,
        "act": op.act.as_db(),
        "scope": op.scope,
        "cascade": counts,
        "refusals": refusals,
        "would_refuse": !refusals.is_empty(),
    })))
}

/// Archiving a removed producer's outputs continues its existing source operation after restart.
pub(crate) async fn archive_removed_source(
    read: &mut PgConnection,
    writer: &WriterHandle,
    source: String,
) -> Result<Answer> {
    let scope = Scope::Source {
        source,
        after: None,
        before: None,
    };
    let existing = lifecycle::unfinished(read, Act::Archive, "sinex", &scope).await?;
    if let Some(id) = existing {
        resume(read, writer, id, None).await
    } else {
        run(read, writer, Act::Archive, "sinex", scope, false).await
    }
}

/// Continue an operation from its saved position.
pub(crate) async fn resume(
    read: &mut PgConnection,
    writer: &WriterHandle,
    operation: OperationId,
    grants: Option<&str>,
) -> Result<Answer> {
    let (op, progress) = lifecycle::stored(read, operation).await?;
    if grants.is_some()
        && let Some(recorded) = lifecycle::recorded(read, op.id).await?
    {
        lifecycle::check_receipt_grants(read, &op, &recorded.refusals).await?;
    }
    crate::request_deadline::release_read_deadline(read).await?;
    let source = if progress.phase == 0 {
        source_roots(read, &op, progress.after)?
    } else {
        None
    };
    let answer = drive(writer, &op, progress, source, grants).await?;
    if let Some(recorded) = lifecycle::recorded(read, op.id).await? {
        if grants.is_some() {
            lifecycle::check_receipt_grants(read, &op, &recorded.refusals).await?;
        }
        let receipt = report(
            &op,
            &recorded.progress,
            &recorded.counts,
            &recorded.refusals,
        );
        return Ok(match answer {
            Answer::Done(_) => Answer::Done(receipt),
            Answer::StoppedEarly(reason, _) => Answer::StoppedEarly(reason, receipt),
            refused => refused,
        });
    }
    Ok(answer)
}

pub(crate) async fn committed_granted(
    read: &mut PgConnection,
    op: &Operation,
) -> Result<Option<Answer>> {
    let Some(recorded) = lifecycle::recorded(read, op.id).await? else {
        return Ok(None);
    };
    granted_answer(read, op, &recorded).await
}

async fn granted_answer(
    read: &mut PgConnection,
    op: &Operation,
    recorded: &lifecycle::RecordedOperation,
) -> Result<Option<Answer>> {
    let Some(result) = &recorded.result else {
        return Ok(None);
    };
    lifecycle::check_receipt_grants(read, op, &recorded.refusals).await?;
    let value = report(op, &recorded.progress, &recorded.counts, &recorded.refusals);
    Ok(Some(if result == "ok" {
        Answer::Done(value)
    } else {
        Answer::StoppedEarly(refusal_line(op, &recorded.refusals), value)
    }))
}

/// A typed request owns one operation identity, including the interval after
/// its final batch commits and before the client receives its receipt.
pub(crate) async fn retry(
    read: &mut PgConnection,
    writer: &WriterHandle,
    op: &Operation,
    grants: &str,
) -> Result<Answer> {
    loop {
        let stored = lifecycle::recorded(read, op.id).await?;
        let progress = if let Some(stored) = stored {
            if let Some(answer) = granted_answer(read, op, &stored).await? {
                return Ok(answer);
            }
            // A retry may have less access even while the operation is still unfinished.
            lifecycle::check_receipt_grants(read, op, &stored.refusals).await?;
            stored.progress
        } else {
            Progress::default()
        };
        crate::request_deadline::release_read_deadline(read).await?;
        let source = if progress.phase == 0 {
            source_roots(read, op, progress.after)?
        } else {
            None
        };
        let result = drive(writer, op, progress, source, Some(grants)).await?;
        if matches!(result, Answer::Refused(_)) {
            return Ok(result);
        }
        // The operation owns cumulative counts, including batches from an earlier
        // attempt. Read those after the driver finishes rather than reconstructing
        // the receipt from only this attempt's batches.
    }
}

/// The daemon's writer runs each batch as one job, so live admission runs
/// between batches; the batch size follows how long the previous batch held
/// the writer.
struct ThroughWriter<'a> {
    writer: &'a WriterHandle,
    grants: Option<&'a str>,
}

impl lifecycle::Batches for ThroughWriter<'_> {
    type Error = WriteError;

    async fn batch(
        &mut self,
        op: &Operation,
        roots: lifecycle::Roots,
    ) -> std::result::Result<lifecycle::Ran, WriteError> {
        let completed = self.writer.lifecycle_batch(op, roots, self.grants).await?;
        Ok(lifecycle::Ran {
            step: completed.step,
            held: completed.held,
        })
    }

    fn timed_out(error: &WriteError) -> bool {
        matches!(error, WriteError::LifecycleBatchTimeout)
    }

    async fn stop(
        &mut self,
        op: OperationId,
        refusals: Vec<Refusal>,
    ) -> std::result::Result<(), WriteError> {
        self.writer.lifecycle_stopped(op, refusals).await
    }

    fn next_roots(&self, roots: i64, held: std::time::Duration) -> i64 {
        i64::try_from(crate::writer::next_bulk_size(
            usize::try_from(roots).unwrap_or(1),
            held,
        ))
        .unwrap_or(i64::MAX)
    }
}

async fn drive(
    writer: &WriterHandle,
    op: &Operation,
    progress: Progress,
    source: Option<SourceRoots<'_>>,
    grants: Option<&str>,
) -> Result<Answer> {
    let roots = if matches!(op.scope, Scope::MaterialOnly { .. }) {
        FIRST_MATERIAL_ONLY_ROOTS
    } else {
        FIRST_ROOTS
    };
    let mut unended = Unended {
        writer: Some(writer.clone()),
        op: op.clone(),
    };
    let ended = lifecycle::drive(
        &mut ThroughWriter { writer, grants },
        op,
        progress,
        roots,
        source,
    )
    .await?;
    // Every `Ended` either released the holds in its last batch, held none or
    // recorded the stop, which released them.
    unended.writer = None;
    Ok(match ended {
        lifecycle::Ended::Ok {
            progress, counts, ..
        } => Answer::Done(report(op, &progress, &counts, &[])),
        lifecycle::Ended::Refused(refusals) => Answer::Refused(refusal_line(op, &refusals)),
        lifecycle::Ended::StoppedEarly {
            progress,
            counts,
            refusals,
            ..
        } => Answer::StoppedEarly(
            format!(
                "{}; operation {} stopped early after {} batches; `resume {}` continues it once the cause is cleared",
                refusal_line(op, &refusals),
                op.id.0,
                progress.batches,
                op.id.0
            ),
            report(op, &progress, &counts, &refusals),
        ),
    })
}

/// Holds the positions an operation's committed batches hold until its
/// driver ends it. A driver that returns an error or is dropped (a caller
/// that went away, a failed root stream) releases them through the writer
/// after any batch it already queued, so the held keys are computed as after
/// a restart; the operation itself stays resumable.
struct Unended {
    writer: Option<WriterHandle>,
    op: Operation,
}

impl Drop for Unended {
    fn drop(&mut self) {
        let Some(writer) = self.writer.take() else {
            return;
        };
        let op = self.op.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = writer.lifecycle_release(&op).await {
                    eprintln!(
                        "sinexd: releasing the holds of operation {}: {error}",
                        op.id.0
                    );
                }
            });
        }
    }
}

fn report(op: &Operation, progress: &Progress, moved: &Counts, refusals: &[Refusal]) -> Value {
    let mut report = json!({
        "operation": op.id,
        "act": op.act.as_db(),
        "actor": op.actor,
        "scope": op.scope,
        "batches": progress.batches,
        "cascade": moved,
        "refusals": refusals,
        "result": if refusals.is_empty() { "ok" } else { "stopped_early" },
    });
    if op.act != Act::Tombstone {
        report["undo"] = json!(format!("sinexctl op:{} undo", op.id));
    }
    report
}

fn refusal_line(op: &Operation, refusals: &[Refusal]) -> String {
    let shown: Vec<String> = refusals
        .iter()
        .take(5)
        .map(|r| format!("{}: {}", r.member, r.reason))
        .collect();
    let more = refusals.len().saturating_sub(shown.len());
    format!(
        "{} refused: {}{}",
        op.act.as_db(),
        shown.join("; "),
        if more > 0 {
            format!(" (and {more} more)")
        } else {
            String::new()
        }
    )
}

#[cfg(test)]
mod tests;
