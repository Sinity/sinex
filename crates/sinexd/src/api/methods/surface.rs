//! Shared operation handlers. Product authentication supplies the caller;
//! the common table owns request metadata, schema validation and dispatch.
use super::*;
use command_surface::{Answer as SurfaceAnswer, Operation, OperationFuture, RequestContext};
use sinex_commands::Status;
use std::sync::Arc;

mod lifecycle;

pub(crate) fn table(api: Api) -> command_surface::OperationTable {
    let mut table =
        command_surface::OperationTable::new(Arc::clone(sinex_commands::declarations()));
    table
        .bind("rows", RowsOperation(api.clone()))
        .expect("rows binds its declared request and reply");
    table
        .bind("status", StatusOperation(api.clone()))
        .expect("status binds its declared request and reply");
    table
        .bind("sql", SqlOperation(api))
        .expect("SQL binds its typed request and page");
    table
}

struct SqlOperation(Api);
impl Operation for SqlOperation {
    type Request = sinex_protocol::sql::Sql;
    type Response = sinex_protocol::sql::SqlReply;
    fn accepts_native_failure_code(&self, code: &str, kind: command_surface::FailureKind) -> bool {
        sinex_store::failure::accepts_database_failure_code(code, kind)
    }
    fn execute(
        &self,
        request: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Self::Response>> {
        Box::pin(async move {
            let Some(caller) = context.caller().identity::<Caller>().cloned() else {
                return SurfaceAnswer::error(
                    Error::refused("SQL needs an authenticated Sinex caller").failure(),
                );
            };
            let api = self.0.clone();
            let cursor = context.request().cursor.clone();
            let remaining = context
                .read_deadline()
                .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
            let result = crate::request_deadline::run(remaining, async move {
                api.sql(&caller, request.sql, request.page_size, cursor)
                    .await
            })
            .await;
            match result {
                Ok(page) => {
                    let mut answer = SurfaceAnswer::ok(page);
                    answer
                        .envelope
                        .notes
                        .push(sinex_protocol::DATA_NOTICE.into());
                    if let Some(cursor) = answer.value().and_then(|page| page.page.cursor.clone()) {
                        match read_continuation(
                            &context,
                            &context.request().arguments,
                            Some(cursor),
                        ) {
                            Ok(request) => answer.envelope.next.push(command_surface::Next {
                                label: "next".into(),
                                request,
                            }),
                            Err(error) => return SurfaceAnswer::error(error.failure()),
                        }
                    }
                    answer
                }
                Err(error) => SurfaceAnswer::error(error.failure()),
            }
        })
    }
}

struct StatusOperation(Api);

impl Operation for StatusOperation {
    type Request = Status;
    type Response = Value;

    fn execute(
        &self,
        _: Status,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(async move {
            let Some(caller) = context.caller().identity::<Caller>() else {
                return SurfaceAnswer::error(command_surface::Failure::new(
                    command_surface::FailureKind::Refused,
                    "status needs an authenticated Sinex caller",
                ));
            };
            let api = self.0.clone();
            let caller = caller.clone();
            let remaining = context
                .read_deadline()
                .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
            // Database acquisition and statement cancellation use the same
            // accepted deadline as the common operation context.
            let status =
                crate::request_deadline::run(remaining, async move { api.status(&caller).await })
                    .await;
            match status {
                Ok(status) => {
                    let mut answer = SurfaceAnswer::ok(status);
                    answer
                        .envelope
                        .notes
                        .push(sinex_protocol::DATA_NOTICE.into());
                    answer
                }
                Err(error) => SurfaceAnswer::error(error.failure()),
            }
        })
    }
}

struct RowsOperation(Api);

impl Operation for RowsOperation {
    type Request = sinex_protocol::rows::Rows;
    type Response = sinex_protocol::rows::RowsReply;

    fn execute(
        &self,
        request: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Self::Response>> {
        Box::pin(async move {
            let Some(caller) = context.caller().identity::<Caller>().cloned() else {
                return SurfaceAnswer::error(
                    Error::refused("rows need an authenticated Sinex caller").failure(),
                );
            };
            let api = self.0.clone();
            let metadata = context.clone();
            let remaining = context
                .read_deadline()
                .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
            match crate::request_deadline::run(remaining, async move {
                api.rows(request, &caller, &metadata).await
            })
            .await
            {
                Ok(answer) => answer,
                Err(error) => SurfaceAnswer::error(error.failure()),
            }
        })
    }
}

impl Api {
    async fn rows(
        &self,
        request: sinex_protocol::rows::Rows,
        caller: &Caller,
        metadata: &RequestContext,
    ) -> Result<SurfaceAnswer<sinex_protocol::rows::RowsReply>> {
        use sinex_protocol::rows::{
            ReadView, Rows, RowsReply, Step, StepOutcome, StepReply, StepReport,
        };
        request.validate()?;
        let mut context = self.context();
        let mut conn = self.acquire(caller).await?;
        let writes = request.steps.iter().any(|step| match step {
            Step::Read(_) => false,
            Step::Archive(options) | Step::Restore(options) | Step::Undo(options) => {
                !options.dry_run
            }
            Step::Save(_) | Step::Note(_) => true,
        });
        let lifecycle = request
            .steps
            .iter()
            .any(|step| matches!(step, Step::Archive(_) | Step::Restore(_) | Step::Undo(_)));
        let reads = request.steps.is_empty()
            || request
                .steps
                .iter()
                .any(|step| matches!(step, Step::Read(_)));
        if request
            .steps
            .iter()
            .any(|step| matches!(step, Step::Save(_) | Step::Note(_)))
            && !caller.grants.split(',').any(|grant| grant == "guarded")
        {
            return Err(Error::refused("query authoring requires the guarded grant"));
        }
        let writer = if writes {
            Some(self.writer.as_ref().ok_or_else(Error::no_writer)?)
        } else {
            None
        };
        let _turn = if let Some(writer) = writer {
            Some(
                writer
                    .lock_request(metadata.caller().scope(), &metadata.request_id)
                    .await,
            )
        } else {
            None
        };
        let accepted = if let Some(writer) = writer {
            Some(
                writer
                    .begin_request(
                        metadata.caller().scope().into(),
                        metadata.request_id.clone(),
                        caller.actor.into(),
                        json!({"operation":metadata.request().operation,"arguments":metadata.request().arguments}),
                    )
                    .await?,
            )
        } else {
            None
        };
        let selected_reference = request
            .selection
            .as_deref()
            .and_then(|text| query::parse_reference(text).ok());
        let mut preview_population = None;
        let question = if let Some(operation) = request.accepted {
            let question =
                sinex_store::requests::question(&mut conn, operation, metadata.caller().scope())
                    .await?;
            if request.selection.as_deref() != Some(question.text.as_str()) {
                return Err(Error::bad_request(
                    "accepted continuation belongs to another question",
                ));
            }
            Some(question)
        } else if (lifecycle || (reads && accepted.is_some()))
            && selected_reference.is_none()
            && let Some(text) = request
                .selection
                .as_deref()
                .filter(|text| !text.starts_with("op:"))
        {
            let question = if let Some(question) = accepted
                .as_ref()
                .and_then(|accepted| accepted.question.as_ref())
            {
                question.clone()
            } else {
                if let Some(accepted) = &accepted {
                    sinex_store::requests::accept_question(
                        &mut conn,
                        accepted.operation,
                        text,
                        &context,
                        lifecycle,
                    )
                    .await?
                } else {
                    let (question, population) = sinex_store::query::Question::select_lifecycle(
                        &mut conn,
                        text,
                        &context,
                        sinex_store::query::LifecycleUnits::Movable,
                    )
                    .await?;
                    preview_population = Some(population);
                    question
                }
            };
            Some(question)
        } else {
            None
        };
        if let Some(question) = &question {
            context = question.context()?;
        }
        let named = match &request.references {
            Some(references) => Some(
                references
                    .iter()
                    .map(|text| query::parse_reference(text).map_err(|error| error.failure(text)))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            ),
            None => selected_reference
                .as_ref()
                .filter(|reference| !matches!(reference, query::Reference::Window { .. }))
                .map(|reference| vec![reference.clone()]),
        };
        let lifecycle_population = if lifecycle {
            let population = self
                .lifecycle_population(
                    &mut conn,
                    &request,
                    named.as_deref(),
                    question.as_ref(),
                    preview_population,
                    accepted.as_ref(),
                )
                .await?;
            Some(population)
        } else {
            None
        };
        let records;
        let mut references = Vec::new();
        let population;
        let position;
        if !reads {
            records = Vec::new();
            population = None;
            position = lifecycle_population
                .as_ref()
                .map_or(0, |population| population.position);
        } else if let Some(named) = named {
            let read = async {
                use sqlx::Connection;
                let mut snapshot = conn.begin().await?;
                sinex_store::query::read_one_snapshot(&mut snapshot).await?;
                let (events, at) = match &lifecycle_population {
                    Some(population) => {
                        let sinex_model::lifecycle::Scope::Events { events, .. } =
                            &population.scope
                        else {
                            return Err(Error::internal("accepted references need event subjects"));
                        };
                        (events.clone(), population.position)
                    }
                    None => sinex_store::query::resolve_events(&mut snapshot, &named).await?,
                };
                let ids: Vec<_> = events.iter().map(|event| event.0).collect();
                let records =
                    sinex_store::query::read_events(&mut snapshot, &ids, Some(at)).await?;
                snapshot.commit().await?;
                Ok::<_, Error>((ids, at, records))
            }
            .await;
            let (ids, at, selected) = match read {
                Ok(selected) => selected,
                Err(error) => {
                    if let Some(accepted) = &accepted {
                        writer
                            .expect("write request")
                            .finish_request(accepted.operation, true)
                            .await?;
                        return retained_write_reply(
                            &mut conn,
                            &request,
                            accepted,
                            error.failure(),
                        )
                        .await;
                    }
                    return Err(error);
                }
            };
            position = at;
            references = ids.into_iter().map(|id| format!("sinex:ev/{id}")).collect();
            records = selected;
            population = None;
        } else {
            let text = request.selection.as_deref().expect("validated selection");
            let window_query;
            let text = if matches!(selected_reference, Some(query::Reference::Window { .. })) {
                window_query = format!("recall {text}");
                window_query.as_str()
            } else {
                text
            };
            let page = Page {
                size: request.page_size,
                cursor: metadata.cursor().map(str::to_owned),
            };
            let selected = if let Some(question) = &question {
                question.read(&mut conn, &page).await
            } else {
                sinex_store::query::read_page(&mut conn, text, &context, &page).await
            }
            .map_err(|error| match error {
                sinex_store::Error::Query(error) => Error::from(error).in_query(text),
                error => Error::from(error),
            });
            let selected = match selected {
                Ok(selected) => selected,
                Err(error) => {
                    if let Some(accepted) = &accepted {
                        writer
                            .expect("write request")
                            .finish_request(accepted.operation, true)
                            .await?;
                        return retained_write_reply(
                            &mut conn,
                            &request,
                            accepted,
                            error.failure(),
                        )
                        .await;
                    }
                    return Err(error);
                }
            };
            let page = selected.answer;
            position = page.resolved.commit_seq;
            context.now = page.resolved.now.parse()?;
            for id in selected.event_ids.into_iter().flatten() {
                references.push(format!("sinex:ev/{id}"));
            }
            records = page.rows.clone();
            population = Some(page);
        }
        let count = population
            .as_ref()
            .map_or(records.len() as u64, |page| page.total as u64);
        let shown = records.len() as u64;
        let mut reports = Vec::new();
        let mut next = Vec::new();
        let mut failed = false;
        for (index, step) in request.steps.iter().enumerate() {
            let Step::Read(read) = step else {
                if matches!(step, Step::Archive(_) | Step::Restore(_) | Step::Undo(_)) {
                    let result = if failed {
                        lifecycle::committed_lifecycle(&mut conn, accepted.as_ref(), index)
                            .await
                            .map(|outcome| outcome.unwrap_or(StepOutcome::NotRun))
                    } else {
                        self.lifecycle_line(
                            &request,
                            caller,
                            &mut conn,
                            lifecycle_population
                                .as_ref()
                                .expect("lifecycle selection accepted"),
                            accepted.as_ref(),
                            index,
                        )
                        .await
                    };
                    let outcome = result.unwrap_or_else(|error| StepOutcome::Failed {
                        error: error.failure(),
                    });
                    failed |= matches!(
                        outcome,
                        StepOutcome::Failed { .. } | StepOutcome::StoppedEarly { .. }
                    );
                    reports.push(StepReport {
                        verb: step.verb().into(),
                        outcome,
                    });
                    continue;
                }
                let recorded = accepted.as_ref().and_then(|accepted| accepted.step(index));
                let outcome = if let Some(recorded) = recorded {
                    let recorded: sinex_store::requests::CommittedStep =
                        serde_json::from_value(recorded.clone())?;
                    StepOutcome::Done {
                        reply: StepReply::Written(recorded.reply),
                    }
                } else if failed {
                    StepOutcome::NotRun
                } else {
                    let operation = accepted.as_ref().expect("write request accepted").operation;
                    let result = match step {
                        Step::Save(save) => {
                            self.save_question(
                                request.selection.as_deref().expect("save has a question"),
                                save,
                                caller,
                                operation,
                                index,
                                metadata,
                            )
                            .await
                        }
                        Step::Note(note) => {
                            self.note_moment(note, caller, operation, index, metadata)
                                .await
                        }
                        Step::Read(_) | Step::Archive(_) | Step::Restore(_) | Step::Undo(_) => {
                            unreachable!("step handled separately")
                        }
                    };
                    match result {
                        Ok(reply) => {
                            if request.steps[index + 1..]
                                .iter()
                                .any(|step| matches!(step, Step::Read(_)))
                            {
                                crate::request_deadline::handoff_read(&mut conn).await?;
                            }
                            StepOutcome::Done {
                                reply: StepReply::Written(reply),
                            }
                        }
                        Err(error) => {
                            failed = true;
                            StepOutcome::Failed {
                                error: error.failure(),
                            }
                        }
                    }
                };
                reports.push(StepReport {
                    verb: step.verb().into(),
                    outcome,
                });
                continue;
            };
            let outcome = if failed {
                StepOutcome::NotRun
            } else {
                let result: Result<StepReply> = async {
                    let at = read
                        .at
                        .as_ref()
                        .map(|at| at.parse::<i64>())
                        .transpose()
                        .map_err(|_| {
                            Error::bad_request("read --at needs an exact commit position")
                        })?
                        .unwrap_or(position);
                    match read.view {
                        ReadView::Full => {
                            if references.len() == records.len() {
                                let ids = references
                                    .iter()
                                    .map(|reference| {
                                        reference
                                            .strip_prefix("sinex:ev/")
                                            .ok_or_else(|| {
                                                Error::internal(
                                                    "selected event reference is malformed",
                                                )
                                            })?
                                            .parse::<uuid::Uuid>()
                                            .map_err(|error| Error::internal(error.to_string()))
                                    })
                                    .collect::<Result<Vec<_>>>()?;
                                Ok(StepReply::Records(
                                    sinex_store::query::read_events(&mut conn, &ids, Some(at))
                                        .await?,
                                ))
                            } else if at == position {
                                Ok(StepReply::Records(records.clone()))
                            } else {
                                // Grouped rows exist only at the selection's
                                // position; there is no event to reread.
                                Err(Error::bad_request(
                                    "read --at needs event references, not grouped rows",
                                ))
                            }
                        }
                        ReadView::Trace => {
                            if references.len() != records.len() {
                                return Err(Error::bad_request(
                                    "trace needs event references, not grouped rows",
                                ));
                            }
                            let mut pages = Vec::new();
                            for reference in &references {
                                let text = format!("trace {reference}");
                                let page = sinex_store::query::read_at(
                                    &mut conn,
                                    &text,
                                    &context,
                                    &Page {
                                        size: read.page_size,
                                        cursor: read.cursor.clone(),
                                    },
                                    at,
                                )
                                .await?;
                                if let Some(cursor) = &page.page.cursor {
                                    let mut continued = read.clone();
                                    continued.cursor = Some(cursor.clone());
                                    continued.at = Some(at.to_string());
                                    let call = Rows {
                                        references: Some(vec![reference.clone()]),
                                        steps: vec![Step::Read(continued)],
                                        ..Rows::default()
                                    };
                                    next.push(read_continuation(metadata, call, None)?);
                                }
                                pages.push(page);
                            }
                            Ok(StepReply::Trace(pages))
                        }
                    }
                }
                .await;
                match result {
                    Ok(reply) => StepOutcome::Done { reply },
                    Err(error) => {
                        failed = true;
                        StepOutcome::Failed {
                            error: error.failure(),
                        }
                    }
                }
            };
            reports.push(StepReport {
                verb: "read".into(),
                outcome,
            });
        }
        if let Some(accepted) = &accepted {
            writer
                .expect("write request")
                .finish_request(accepted.operation, failed)
                .await?;
        }
        if let Some(cursor) = population
            .as_ref()
            .and_then(|page| page.page.cursor.as_ref())
        {
            let mut call = request.clone();
            // A page continues only the read, never an earlier write in the line.
            if question.is_some() {
                call.accepted = accepted
                    .as_ref()
                    .map(|accepted| accepted.operation)
                    .or(request.accepted);
            }
            call.steps = request
                .steps
                .iter()
                .filter(|step| matches!(step, Step::Read(_)))
                .cloned()
                .collect();
            next.push(read_continuation(metadata, call, Some(cursor.clone()))?);
        }
        let read_as = population.as_ref().map(|page| page.read_as.clone());
        let source_rows = population
            .as_ref()
            .is_some_and(|page| page.table == sinex_query::Table::Sources.name());
        let mut reply = RowsReply {
            population,
            references,
            steps: reports,
        };
        if caller.grants.split(',').any(|grant| grant == "sealed") {
            let mut values = Vec::new();
            if let Some(page) = &mut reply.population {
                values.extend(page.rows.iter_mut());
            }
            for report in &mut reply.steps {
                if let StepOutcome::Done { reply } = &mut report.outcome {
                    match reply {
                        StepReply::Records(records) => values.extend(records.iter_mut()),
                        StepReply::Written(_) => {}
                        StepReply::Trace(pages) => {
                            for page in pages {
                                values.extend(page.rows.iter_mut());
                            }
                        }
                    }
                }
            }
            self.unseal_values(values).await?;
        }
        let mut answer = if shown == 0 && !writes && !lifecycle {
            SurfaceAnswer::empty(reply)
        } else {
            SurfaceAnswer::ok(reply)
        };
        answer
            .envelope
            .notes
            .push(sinex_protocol::DATA_NOTICE.into());
        if question
            .as_ref()
            .is_some_and(sinex_store::query::Question::retains_unit_subjects)
        {
            let note = if source_rows {
                "Selected source identities and their order are retained. Source health is available in current reads."
            } else {
                "Selected subjects and their order are retained. Mutable unit values are read from their current state."
            };
            answer.envelope.notes.push(note.into());
        }
        answer.envelope.read_as = read_as;
        if reads || !lifecycle {
            answer.envelope.count = Some(command_surface::Count::exact(count));
            answer.envelope.shown = Some(shown);
        }
        answer.envelope.next = next
            .into_iter()
            .map(|request| command_surface::Next {
                label: "next".into(),
                request,
            })
            .collect();
        Ok(answer)
    }
}

/// A failed read on retry still reports every write that already committed.
async fn retained_write_reply(
    conn: &mut sqlx::PgConnection,
    request: &sinex_protocol::rows::Rows,
    accepted: &sinex_store::requests::Accepted,
    error: command_surface::Failure,
) -> Result<SurfaceAnswer<sinex_protocol::rows::RowsReply>> {
    use sinex_protocol::rows::{RowsReply, Step, StepOutcome, StepReply, StepReport};
    let first_read = request
        .steps
        .iter()
        .position(|step| matches!(step, Step::Read(_)));
    let mut reports = Vec::with_capacity(request.steps.len());
    for (index, step) in request.steps.iter().enumerate() {
        let (verb, outcome) = match step {
            Step::Read(_) if Some(index) == first_read => (
                "read",
                StepOutcome::Failed {
                    error: error.clone(),
                },
            ),
            Step::Read(_) => ("read", StepOutcome::NotRun),
            Step::Archive(_) | Step::Restore(_) | Step::Undo(_) => (
                step.verb(),
                match lifecycle::committed_lifecycle(conn, Some(accepted), index).await {
                    Ok(outcome) => outcome.unwrap_or(StepOutcome::NotRun),
                    Err(error) => StepOutcome::Failed {
                        error: error.failure(),
                    },
                },
            ),
            Step::Save(_) | Step::Note(_) => {
                let outcome = if let Some(recorded) = accepted.step(index) {
                    let recorded: sinex_store::requests::CommittedStep =
                        serde_json::from_value(recorded.clone())?;
                    StepOutcome::Done {
                        reply: StepReply::Written(recorded.reply),
                    }
                } else {
                    StepOutcome::NotRun
                };
                (step.verb(), outcome)
            }
        };
        reports.push(StepReport {
            verb: verb.into(),
            outcome,
        });
    }
    let mut answer = SurfaceAnswer::ok(RowsReply {
        population: None,
        references: Vec::new(),
        steps: reports,
    });
    answer
        .envelope
        .notes
        .push(sinex_protocol::DATA_NOTICE.into());
    Ok(answer)
}

fn read_continuation(
    metadata: &RequestContext,
    arguments: impl serde::Serialize,
    cursor: Option<String>,
) -> Result<command_surface::RunnableRequest> {
    let mut request = metadata.request().clone();
    request.arguments = serde_json::to_value(arguments)?;
    request.cursor = cursor;
    let identity = blake3::hash(&serde_json::to_vec(&(
        metadata.caller().scope(),
        metadata.caller().authorship(),
        &request.operation,
        &request.arguments,
        &request.cursor,
    ))?);
    request.request_id = format!("read:{}", identity.to_hex());
    Ok(request)
}
