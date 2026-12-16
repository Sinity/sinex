//! One accepted selection supplies every lifecycle step in the line.
use super::*;
use sinex_model::{
    OperationId,
    lifecycle::{Act, Scope},
};
use sinex_protocol::rows::{Rows, Step, StepOutcome, StepReply};
use sinex_store::{
    lifecycle::{Operation, Population},
    query::{LifecycleUnits, Question},
    requests::{Accepted, CommittedStep},
};
use sqlx::{Connection, PgConnection};

impl Api {
    pub(super) async fn lifecycle_population(
        &self,
        conn: &mut PgConnection,
        request: &Rows,
        named: Option<&[query::Reference]>,
        question: Option<&Question>,
        preview: Option<Population>,
        accepted: Option<&Accepted>,
    ) -> Result<Population> {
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
        let population = if let Some(preview) = preview {
            preview
        } else if let Some(named) = named {
            let mut snapshot = conn.begin().await?;
            sinex_store::query::read_one_snapshot(&mut snapshot).await?;
            let (events, position) =
                sinex_store::query::resolve_events(&mut snapshot, named).await?;
            snapshot.commit().await?;
            let count = events.len() as u64;
            Population {
                scope: Scope::Events {
                    events,
                    query: None,
                },
                count,
                position,
            }
        } else if let Some(text) = request
            .selection
            .as_deref()
            .and_then(|text| text.strip_prefix("op:"))
        {
            let operation = text.parse::<uuid::Uuid>().map_err(|error| {
                Error::bad_request(format!("op: needs an operation ID: {error}"))
            })?;
            Population {
                scope: Scope::Operation {
                    operation: OperationId(operation),
                },
                count: 1,
                position: sinex_store::query::current_seq(conn).await?,
            }
        } else {
            let question = question.ok_or_else(|| {
                Error::bad_request(
                    "lifecycle steps need event, material, run, source or operation subjects",
                )
            })?;
            question
                .lifecycle_scope(conn, LifecycleUnits::Movable)
                .await?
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
        population: &Population,
        accepted: Option<&Accepted>,
        index: usize,
    ) -> Result<StepOutcome> {
        let (act, options) = match &request.steps[index] {
            Step::Archive(options) => (Act::Archive, options),
            Step::Restore(options) => (Act::Restore, options),
            Step::Undo(options) => (Act::Undo, options),
            _ => unreachable!("lifecycle step"),
        };
        if population.count > 1 && !options.all && request.references.is_none() {
            return Err(Error::refused(
                "this query selects several rows; --all authorizes the complete selection",
            ));
        }
        let operation = sinex_store::lifecycle::begin_at(
            act,
            caller.actor,
            population.scope.clone(),
            population.position,
        )?;
        self.apply_lifecycle(
            conn,
            operation,
            &caller.grants,
            options.dry_run,
            accepted,
            index,
        )
        .await
    }

    async fn apply_lifecycle(
        &self,
        conn: &mut PgConnection,
        operation: Operation,
        grants: &str,
        dry_run: bool,
        accepted: Option<&Accepted>,
        index: usize,
    ) -> Result<StepOutcome> {
        if let Some(outcome) = saved_lifecycle(conn, accepted, index).await? {
            return Ok(outcome);
        }
        let operation = if let Some(stored) = lifecycle_operation(accepted, index)? {
            stored
        } else if let Some(accepted) = accepted.filter(|_| !dry_run) {
            sinex_store::requests::accept_lifecycle(conn, accepted.operation, index, operation)
                .await?
        } else {
            operation
        };
        let result = if dry_run {
            crate::lifecycle::preview_granted(conn, &operation).await?
        } else {
            crate::lifecycle::retry(conn, self.writer()?, &operation, grants).await?
        };
        let outcome = lifecycle_outcome(result);
        if let Some(accepted) = accepted.filter(|_| !dry_run)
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

pub(super) struct Named(pub Api);

impl command_surface::Operation for Named {
    type Request = sinex_protocol::Lifecycle;
    type Response = Value;

    fn execute(
        &self,
        request: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(async move {
            let api = self.0.clone();
            // An accepted write continues when a transport loses the reply.
            let result =
                tokio::spawn(async move { api.named_lifecycle(request, context).await }).await;
            match result {
                Ok(Ok(StepOutcome::Done {
                    reply: StepReply::Written(value),
                })) => SurfaceAnswer::ok(value),
                Ok(Ok(StepOutcome::Failed { error })) => SurfaceAnswer::error(error),
                Ok(Ok(StepOutcome::StoppedEarly { error, reply })) => {
                    SurfaceAnswer::error_after(reply, error)
                }
                Ok(Ok(_)) => {
                    SurfaceAnswer::error(Error::internal("unexpected lifecycle response").failure())
                }
                Ok(Err(error)) => SurfaceAnswer::error(error.failure()),
                Err(error) => SurfaceAnswer::error(
                    Error::internal(format!("lifecycle task: {error}")).failure(),
                ),
            }
        })
    }
}

impl Api {
    async fn named_lifecycle(
        &self,
        request: sinex_protocol::Lifecycle,
        context: RequestContext,
    ) -> Result<StepOutcome> {
        let producer = context.caller().identity::<crate::ingress::Producer>();
        let (actor, grants) = if let Some(producer) = producer {
            let read = &producer.requests.read_grants;
            let write = crate::ingress::write_access::write(read, &producer.name)?;
            let mut classes = write
                .classes
                .iter()
                .chain(read[&producer.name].classes.iter());
            let grants = if classes.any(|class| *class == sinex_model::Class::Guarded) {
                "guarded".to_owned()
            } else {
                String::new()
            };
            (format!("producer:{}", producer.name), grants)
        } else {
            let caller = context
                .caller()
                .identity::<Caller>()
                .ok_or_else(|| Error::refused("lifecycle needs an authenticated caller"))?;
            (caller.actor.to_owned(), caller.grants.clone())
        };
        if request.act == Act::Tombstone && !request.compare {
            return Err(Error::refused(
                "tombstoning is reserved to the operator through the permanent command",
            ));
        }
        let writer = self.writer()?;
        // Keep retries serialized through the last saved step. Refusals of
        // scope or grants must leave no request or lifecycle operation behind.
        let _turn: tokio::sync::OwnedMutexGuard<()> = writer
            .lock_request(context.caller().scope(), &context.request_id)
            .await;
        let mut conn = self.reads.acquire().await?;
        sinex_store::query::set_grants(&mut conn, &grants).await?;
        let arguments = json!({"operation":context.request().operation,"arguments":context.request().arguments});
        let prior = if request.compare {
            None
        } else {
            sinex_store::requests::lookup(
                &mut conn,
                &sinex_store::requests::Request {
                    caller: context.caller().scope(),
                    id: &context.request_id,
                    actor: &actor,
                    arguments: &arguments,
                },
            )
            .await?
        };
        let operation = match lifecycle_operation(prior.as_ref(), 0)? {
            Some(operation) => operation,
            None => {
                sinex_store::lifecycle::begin(&mut conn, request.act, &actor, request.scope).await?
            }
        };
        if let Some(producer) = producer {
            sinex_store::lifecycle::check_scope_owner(
                &mut conn,
                &operation.scope,
                operation.start_seq,
                &producer.name,
            )
            .await?;
        }
        sinex_store::lifecycle::check_scope_grants(
            &mut conn,
            &operation.scope,
            operation.start_seq,
        )
        .await?;
        let accepted = if request.compare || prior.is_some() {
            prior
        } else {
            Some(
                writer
                    .begin_request(
                        context.caller().scope().into(),
                        context.request_id.clone(),
                        actor,
                        arguments,
                    )
                    .await?,
            )
        };
        let result = self
            .apply_lifecycle(
                &mut conn,
                operation,
                &grants,
                request.compare,
                accepted.as_ref(),
                0,
            )
            .await;
        if let Some(accepted) = accepted {
            writer
                .finish_request(
                    accepted.operation,
                    !matches!(result, Ok(StepOutcome::Done { .. })),
                )
                .await?;
        }
        result
    }
}
