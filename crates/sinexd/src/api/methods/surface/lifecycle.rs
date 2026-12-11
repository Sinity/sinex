//! One accepted selection supplies every lifecycle step in the line.
use super::*;
use sinex_model::{
    EventId, OperationId,
    lifecycle::{Act, Scope},
};
use sinex_protocol::rows::{Rows, Step, StepOutcome, StepReply};
use sinex_store::{
    lifecycle::Operation,
    query::Question,
    requests::{Accepted, CommittedStep, LifecyclePopulation},
};
use sqlx::{Connection, PgConnection};

pub(super) async fn resolve_events(
    conn: &mut PgConnection,
    named: &[String],
) -> Result<(Vec<EventId>, i64)> {
    let position = sinex_store::query::current_seq(conn).await?;
    let mut events = Vec::with_capacity(named.len());
    for text in named {
        let reference = query::parse_reference(text).map_err(|error| error.failure(text))?;
        events.push(EventId(
            sinex_store::query::resolve(conn, &reference).await?,
        ));
    }
    Ok((events, position))
}

impl Api {
    pub(super) async fn lifecycle_population(
        &self,
        conn: &mut PgConnection,
        request: &Rows,
        named: Option<&[String]>,
        question: Option<&Question>,
        accepted: Option<&Accepted>,
    ) -> Result<LifecyclePopulation> {
        if let Some(accepted) = accepted
            && let Some(population) = accepted.lifecycle_population()?
        {
            sinex_store::lifecycle::check_scope_grants(
                conn,
                &population.scope,
                population.position,
            )
            .await?;
            return Ok(population);
        }
        let (scope, count, position) = if let Some(named) = named {
            let mut snapshot = conn.begin().await?;
            sinex_store::query::read_one_snapshot(&mut snapshot).await?;
            let (events, position) = resolve_events(&mut snapshot, named).await?;
            snapshot.commit().await?;
            let count = events.len() as u64;
            (
                Scope::Events {
                    events,
                    query: None,
                },
                count,
                position,
            )
        } else if let Some(text) = request
            .selection
            .as_deref()
            .and_then(|text| text.strip_prefix("op:"))
        {
            let operation = text
                .parse::<uuid::Uuid>()
                .map_err(|_| Error::bad_request("op: needs an operation ID"))?;
            (
                Scope::Operation {
                    operation: OperationId(operation),
                },
                1,
                sinex_store::query::current_seq(conn).await?,
            )
        } else {
            let question = question.ok_or_else(|| {
                Error::bad_request(
                    "lifecycle steps need event, material, run, source or operation subjects",
                )
            })?;
            let (scope, count) = question.lifecycle_scope(conn).await?;
            (scope, count, question.position)
        };
        let population = LifecyclePopulation {
            scope,
            count,
            position,
        };
        sinex_store::lifecycle::check_scope_grants(conn, &population.scope, population.position)
            .await?;
        if let Some(accepted) = accepted {
            sinex_store::requests::accept_lifecycle_population(
                conn,
                accepted.operation,
                &population,
            )
            .await?;
        }
        Ok(population)
    }

    pub(super) async fn lifecycle_line(
        &self,
        request: &Rows,
        caller: &Caller,
        conn: &mut PgConnection,
        population: &LifecyclePopulation,
        accepted: Option<&Accepted>,
        index: usize,
    ) -> Result<StepOutcome> {
        let (act, options) = match &request.steps[index] {
            Step::Archive(options) => (Act::Archive, options),
            Step::Restore(options) => (Act::Restore, options),
            Step::Undo(options) => (Act::Undo, options),
            _ => unreachable!("lifecycle step"),
        };
        if let Some(outcome) = saved_lifecycle(conn, accepted, index).await? {
            return Ok(outcome);
        }
        let operation = if let Some(operation) = lifecycle_operation(accepted, index)? {
            operation
        } else {
            if population.count > 1 && !options.all && request.references.is_none() {
                return Err(Error::refused(
                    "this query selects several rows; --all authorizes the complete selection",
                ));
            }
            let mut operation =
                sinex_store::lifecycle::begin(conn, act, caller.actor, population.scope.clone())
                    .await?;
            operation.start_seq = population.position;
            if let Some(accepted) = accepted.filter(|_| !options.dry_run) {
                sinex_store::requests::accept_lifecycle(conn, accepted.operation, index, operation)
                    .await?
            } else {
                operation
            }
        };
        let result = if options.dry_run {
            crate::lifecycle::preview_granted(conn, &operation).await?
        } else {
            crate::lifecycle::retry(conn, self.writer()?, &operation, &caller.grants).await?
        };
        let outcome = lifecycle_outcome(result);
        if let Some(accepted) = accepted.filter(|_| !options.dry_run)
            && let StepOutcome::Done {
                reply: StepReply::Written(reply),
            }
            | StepOutcome::StoppedEarly { reply, .. } = &outcome
        {
            // Explicit resume can later advance the native operation. Keep the
            // ordered request's original reply after it has been observed here.
            let receipt = CommittedStep::new(reply.clone(), &sinex_store::Outcome::default());
            sinex_store::requests::save_step(
                conn,
                accepted.operation,
                index,
                &serde_json::to_value(receipt)?,
            )
            .await?;
        }
        Ok(outcome)
    }
}

pub(super) async fn committed_lifecycle(
    conn: &mut PgConnection,
    accepted: Option<&Accepted>,
    index: usize,
) -> Result<Option<StepOutcome>> {
    if let Some(outcome) = saved_lifecycle(conn, accepted, index).await? {
        return Ok(Some(outcome));
    }
    let Some(operation) = lifecycle_operation(accepted, index)? else {
        return Ok(None);
    };
    Ok(crate::lifecycle::committed_granted(conn, &operation)
        .await?
        .map(lifecycle_outcome))
}

async fn saved_lifecycle(
    conn: &mut PgConnection,
    accepted: Option<&Accepted>,
    index: usize,
) -> Result<Option<StepOutcome>> {
    let Some(saved) = accepted.and_then(|accepted| accepted.step(index)) else {
        return Ok(None);
    };
    let operation = lifecycle_operation(accepted, index)?
        .ok_or_else(|| Error::internal("committed lifecycle step has no operation"))?;
    let receipt: CommittedStep = serde_json::from_value(saved.clone())?;
    let refusals = serde_json::from_value::<Vec<_>>(receipt.reply["refusals"].clone())?;
    sinex_store::lifecycle::check_receipt_grants(conn, &operation, &refusals).await?;
    Ok(Some(receipt_outcome(receipt.reply)))
}

fn lifecycle_operation(accepted: Option<&Accepted>, index: usize) -> Result<Option<Operation>> {
    match accepted {
        Some(accepted) => Ok(accepted.lifecycle(index)?),
        None => Ok(None),
    }
}

fn lifecycle_outcome(answer: crate::lifecycle::Answer) -> StepOutcome {
    match answer {
        crate::lifecycle::Answer::Refused(reason) => StepOutcome::Failed {
            error: Error::refused(reason).failure(),
        },
        crate::lifecycle::Answer::Done(reply)
        | crate::lifecycle::Answer::StoppedEarly(_, reply) => receipt_outcome(reply),
    }
}

fn receipt_outcome(reply: Value) -> StepOutcome {
    if reply["result"] == "stopped_early" {
        let operation = reply["operation"].as_str().unwrap_or("unknown");
        StepOutcome::StoppedEarly {
            error: command_surface::Failure::new(
                command_surface::FailureKind::StoppedEarly,
                format!(
                    "operation {operation} stopped early; resume {operation} continues it once its refusals are cleared"
                ),
            ),
            reply,
        }
    } else {
        StepOutcome::Done {
            reply: StepReply::Written(reply),
        }
    }
}
