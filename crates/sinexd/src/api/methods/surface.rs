//! Shared operation handlers. Product authentication supplies the caller;
//! the common table owns request metadata, schema validation and dispatch.
use super::*;
use command_surface::{Answer as SurfaceAnswer, Operation, OperationFuture, RequestContext};
use sinex_commands::Status;
use sqlx::Connection;
use std::sync::Arc;

pub(crate) mod events;
mod lifecycle;
mod reads;
mod replay;
mod wait;

pub(crate) fn table(api: Api) -> command_surface::OperationTable {
    let mut table =
        command_surface::OperationTable::new(Arc::clone(sinex_commands::declarations()));
    table
        .bind("replay_scope", replay::ReplayScope)
        .expect("replay scope binds a material selection");
    table
        .bind("snapshot", replay::Snapshot)
        .expect("snapshot binds a consumer cursor");
    table
        .bind("material_bytes", reads::MaterialBytes(api.clone()))
        .expect("material bytes bind the range reader");
    table
        .bind("lifecycle", lifecycle::Named(api.clone()))
        .expect("lifecycle binds a named selection");
    table
        .bind("event_page", events::EventPage(api.clone()))
        .expect("event page binds a list of IDs");
    table
        .bind("execution", events::Execution(api.clone()))
        .expect("execution binds an exact UUID");
    table
        .bind("public_context", reads::PublicContext(api.clone()))
        .expect("public context binds the policy read");
    table
        .bind("rows", RowsOperation(api.clone()))
        .expect("rows binds its declared request and reply");
    table
        .bind("status", StatusOperation(api.clone()))
        .expect("status binds its declared request and reply");
    table
        .bind("sql", SqlOperation(api.clone()))
        .expect("SQL binds its typed request and page");
    for fields in [false, true] {
        table
            .bind(
                if fields { "fields" } else { "kinds" },
                reads::KindsOperation {
                    api: api.clone(),
                    fields,
                },
            )
            .expect("declaration reads bind their typed request");
    }
    table
        .bind("saved", reads::SavedOperation(api.clone()))
        .expect("saved questions bind their typed request");
    table
        .bind("complete", reads::CompleteOperation)
        .expect("completion binds its typed request");
    table
        .bind("coverage", reads::CoverageOperation(api.clone()))
        .expect("coverage binds its typed request");
    table
        .bind("discover", reads::DiscoverOperation(api))
        .expect("discovery binds its typed request");
    table
        .check_bound()
        .expect("every declared operation has a handler");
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
            let result = crate::request_deadline::run("sql", remaining, async move {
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
            // Each part read is reported, so a timeout names the parts
            // still being read rather than setup.
            let progress = context.clone();
            let report = move |stage: String, parts: u64| {
                // The enclosing deadline owns cancellation. This callback only
                // refreshes the diagnostic that the deadline will return.
                progress.progress(stage, parts, None).ok();
            };
            let status = crate::request_deadline::run("status", remaining, async move {
                api.status(&caller, &report).await
            })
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
            match crate::request_deadline::run("rows", remaining, async move {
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
        mut request: sinex_protocol::rows::Rows,
        caller: &Caller,
        metadata: &RequestContext,
    ) -> Result<SurfaceAnswer<sinex_protocol::rows::RowsReply>> {
        use sinex_protocol::rows::{
            ReadView, Rows, RowsReply, Step, StepOutcome, StepReply, StepReport,
        };
        request.validate()?;
        let selected_reference = match request
            .selection
            .as_deref()
            .filter(|_| !matches!(request.steps.as_slice(), [Step::Recall(_)]))
        {
            Some(text) if text.starts_with("sinex:") || uuid::Uuid::try_parse(text).is_ok() => {
                Some(query::parse_reference(text).map_err(|error| error.failure(text))?)
            }
            _ => None,
        };
        let time = matches!(selected_reference, Some(query::Reference::Window { .. }))
            || request
                .selection
                .as_deref()
                .is_some_and(sinex_model::query_definition::time_selection);
        if time && request.steps.is_empty() {
            request.steps.push(Step::Read(sinex_protocol::rows::Read {
                view: ReadView::Timeline,
                ..Default::default()
            }));
        }
        let time_query = time.then(|| {
            format!(
                "recall {} | sort by when | fields id,source,event_type,when",
                request.selection.as_deref().expect("time selection")
            )
        });
        let writes = request.steps.iter().any(|step| match step {
            Step::Read(_) | Step::Recall(_) => false,
            Step::Archive(options) | Step::Restore(options) | Step::Undo(options) => {
                !options.dry_run
            }
            Step::Save(_) | Step::Note(_) => true,
        });
        // Stay ahead of request acceptance, population selection and recall rendering.
        if request.explain {
            if metadata.cursor().is_some() {
                return Err(Error::bad_request("explain starts a new question"));
            }
            let recall = matches!(request.steps.as_slice(), [Step::Recall(_)]);
            let text = match request.steps.as_slice() {
                [Step::Recall(options)] => {
                    self.recall_question(request.selection.as_deref(), options.cwd.as_deref())?
                }
                _ => time_query.or(request.selection).expect("validated query"),
            };
            let mut conn = self.acquire(caller).await?;
            let plan = sinex_store::query::explain(
                &mut conn,
                &text,
                &self.context(),
                recall,
                request.windows.as_deref(),
            )
            .await
            .map_err(|error| Error::from(error).in_query(&text))?;
            return Ok(SurfaceAnswer::ok(RowsReply {
                population: None,
                references: Vec::new(),
                steps: vec![StepReport {
                    verb: "explain".into(),
                    outcome: StepOutcome::Done {
                        reply: StepReply::Explain {
                            plan: Box::new(plan),
                            would_write: writes,
                            steps: request.steps,
                        },
                    },
                }],
            }));
        }
        if let [Step::Read(read)] = request.steps.as_slice()
            && let Some(timeout) = read.wait.as_deref()
        {
            let query = request
                .selection
                .as_deref()
                .ok_or_else(|| Error::bad_request("wait needs a query"))?;
            let end = self.wait_for_query(caller, query, timeout, read).await?;
            return Ok(SurfaceAnswer::ok(RowsReply {
                population: None,
                references: vec![],
                steps: vec![StepReport {
                    verb: "read".into(),
                    outcome: StepOutcome::Done {
                        reply: StepReply::Wait(Box::new(end)),
                    },
                }],
            }));
        }
        if let [Step::Recall(recall)] = request.steps.as_slice() {
            return self.recall_line(&request, recall, caller, metadata).await;
        }
        let mut context = self.context();
        let mut conn = self.acquire(caller).await?;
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
        if request.windows.is_some() && named.is_some() {
            return Err(Error::bad_request("windows needs a table query"));
        }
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
        // Keep read-only named lines on the snapshot that resolved their
        // references. Mixed lines keep their accepted cut across writes.
        let in_snapshot = named.is_some() && !lifecycle && !writes;
        let mut snapshot = None;
        let conn = if in_snapshot {
            let tx = snapshot.insert(conn.begin().await?);
            sinex_store::query::read_one_snapshot(tx).await?;
            &mut **tx
        } else {
            &mut *conn
        };
        let selected = async {
            if !reads {
                let position = lifecycle_population
                    .as_ref()
                    .map_or(0, |population| population.position);
                return Ok((Vec::new(), position, None));
            }
            if let Some(named) = &named {
                let (events, position) = if let Some(population) = &lifecycle_population {
                    let sinex_model::lifecycle::Scope::Events { events, .. } = &population.scope
                    else {
                        return Err(Error::internal("accepted references need event subjects"));
                    };
                    (events.clone(), population.position)
                } else if in_snapshot {
                    sinex_store::query::resolve_events(conn, named).await?
                } else {
                    let mut tx = conn.begin().await?;
                    sinex_store::query::read_one_snapshot(&mut tx).await?;
                    let resolved = sinex_store::query::resolve_events(&mut tx, named).await?;
                    tx.commit().await?;
                    resolved
                };
                return Ok((
                    events.into_iter().map(|event| event.0).collect(),
                    position,
                    None,
                ));
            }
            let text = time_query
                .as_deref()
                .or(request.selection.as_deref())
                .expect("validated selection");
            let page = Page {
                size: request.page_size,
                cursor: metadata.cursor().map(str::to_owned),
                total: request.total,
            };
            let selected = if let Some(question) = &question {
                question.read(conn, &page).await
            } else {
                sinex_store::query::read_page(
                    conn,
                    text,
                    &context,
                    &page,
                    request.windows.as_deref(),
                )
                .await
            }
            .map_err(|error| match error {
                sinex_store::Error::Query(error) => Error::from(error).in_query(text),
                error => Error::from(error),
            })?;
            let page = selected.answer;
            let position = page.resolved.commit_seq;
            context.now = page.resolved.now.parse()?;
            let ids = selected.event_ids.into_iter().flatten().collect();
            Ok((ids, position, Some(page)))
        }
        .await;
        let (event_ids, position, population) = match selected {
            Ok(selected) => selected,
            Err(error) => {
                if let Some(accepted) = &accepted {
                    writer
                        .expect("write request")
                        .finish_request(accepted.operation, true)
                        .await?;
                    return retained_write_reply(conn, &request, accepted, error.failure()).await;
                }
                return Err(error);
            }
        };
        let shown = population
            .as_ref()
            .map_or(event_ids.len(), |page| page.rows.len()) as u64;
        let count = population
            .as_ref()
            .map_or(command_surface::Count::exact(shown), |page| {
                command_surface::Count {
                    value: page.total as u64,
                    lower_bound: !page.total_exact,
                }
            });
        let event_selection = event_ids.len() as u64 == shown;
        let mut reports = Vec::new();
        let mut next = Vec::new();
        let mut failed = false;
        for (index, step) in request.steps.iter().enumerate() {
            let Step::Read(read) = step else {
                if matches!(step, Step::Archive(_) | Step::Restore(_) | Step::Undo(_)) {
                    let result = if failed {
                        lifecycle::committed_lifecycle(conn, accepted.as_ref(), index)
                            .await
                            .map(|outcome| outcome.unwrap_or(StepOutcome::NotRun))
                    } else {
                        self.lifecycle_line(
                            &request,
                            caller,
                            conn,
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
                        Step::Read(_)
                        | Step::Recall(_)
                        | Step::Archive(_)
                        | Step::Restore(_)
                        | Step::Undo(_) => {
                            unreachable!("step handled separately")
                        }
                    };
                    match result {
                        Ok(reply) => {
                            if request.steps[index + 1..]
                                .iter()
                                .any(|step| matches!(step, Step::Read(_)))
                            {
                                crate::request_deadline::release_read_deadline(conn).await?;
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
                        .map_err(|error| {
                            Error::bad_request(format!(
                                "read --at needs an exact commit position: {error}"
                            ))
                        })?
                        .unwrap_or(position);
                    match read.view {
                        ReadView::Timeline if time && at == position && question.is_none() => {
                            timeline(
                                &population
                                    .as_ref()
                                    .ok_or_else(|| {
                                        Error::internal("time listing needs a population")
                                    })?
                                    .rows,
                            )
                        }
                        ReadView::Full | ReadView::Timeline => {
                            if event_selection {
                                let rows = if in_snapshot {
                                    let historical = read.at.is_some().then_some(at);
                                    sinex_store::query::read_events(conn, &event_ids, historical)
                                        .await?
                                } else if named.is_some() {
                                    let mut tx = conn.begin().await?;
                                    sinex_store::query::read_one_snapshot(&mut tx).await?;
                                    let rows = sinex_store::query::read_events(
                                        &mut tx,
                                        &event_ids,
                                        Some(at),
                                    )
                                    .await?;
                                    tx.commit().await?;
                                    rows
                                } else {
                                    sinex_store::query::read_events(conn, &event_ids, Some(at))
                                        .await?
                                };
                                if read.view == ReadView::Timeline {
                                    timeline(&rows)
                                } else {
                                    Ok(StepReply::Records(rows))
                                }
                            } else if read.view == ReadView::Timeline {
                                Err(Error::bad_request("timeline needs event references"))
                            } else if at == position {
                                Ok(StepReply::Records(
                                    population.as_ref().expect("grouped rows").rows.clone(),
                                ))
                            } else {
                                // Grouped rows exist only at the selection's
                                // position; there is no event to reread.
                                Err(Error::bad_request(
                                    "read --at needs event references, not grouped rows",
                                ))
                            }
                        }
                        ReadView::Trace => {
                            if !event_selection {
                                return Err(Error::bad_request(
                                    "trace needs event references, not grouped rows",
                                ));
                            }
                            let trace = sinex_model::query_reply::Trace {
                                direction: read.direction.unwrap_or_default(),
                                depth: read.depth,
                            };
                            let mut pages = Vec::new();
                            for id in &event_ids {
                                let page = Page {
                                    total: false,
                                    size: read.page_size,
                                    cursor: read.cursor.clone(),
                                };
                                let page = if in_snapshot {
                                    sinex_store::query::trace_resolved(
                                        conn, *id, &context, &page, at, trace,
                                    )
                                    .await?
                                } else {
                                    sinex_store::query::trace_at(
                                        conn, *id, &context, &page, at, trace,
                                    )
                                    .await?
                                };
                                if let Some(cursor) = &page.page.cursor {
                                    let mut continued = read.clone();
                                    continued.cursor = Some(cursor.clone());
                                    continued.at = Some(at.to_string());
                                    let call = Rows {
                                        references: Some(vec![format!("sinex:ev/{id}")]),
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
        if let Some(snapshot) = snapshot {
            if failed {
                snapshot.rollback().await?;
            } else {
                snapshot.commit().await?;
            }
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
            references: event_ids
                .into_iter()
                .map(|id| format!("sinex:ev/{id}"))
                .collect(),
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
                        StepReply::Written(_)
                        | StepReply::Timeline(_)
                        | StepReply::Recall(_)
                        | StepReply::Wait(_)
                        | StepReply::Explain { .. } => {}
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
            answer.envelope.count = Some(count);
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
            Step::Recall(_) => unreachable!("a recall line writes nothing"),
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

pub(super) fn read_continuation(
    metadata: &RequestContext,
    arguments: impl serde::Serialize,
    cursor: Option<String>,
) -> Result<command_surface::RunnableRequest> {
    let mut request = metadata.request().clone();
    request.arguments = serde_json::to_value(arguments)?;
    request.cursor = cursor;
    // Object member order in client arguments must not change the identity.
    let identity = canonical_json::canonical_hash(
        "sinex-read-continuation",
        &(
            metadata.caller().scope(),
            metadata.caller().authorship(),
            &request.operation,
            &request.arguments,
            &request.cursor,
        ),
    )
    .map_err(|error| Error::internal(error.to_string()))?;
    request.request_id = format!("read:{}", identity.to_hex());
    Ok(request)
}

fn timeline(rows: &[serde_json::Value]) -> Result<sinex_protocol::rows::StepReply> {
    use sinex_protocol::rows::{StepReply, TimelineLane, TimelinePoint};
    let mut lanes = std::collections::BTreeMap::<String, Vec<TimelinePoint>>::new();
    for row in rows {
        let field = |name: &str| {
            row[name]
                .as_str()
                .ok_or_else(|| Error::internal(format!("timeline needs {name}")))
        };
        lanes
            .entry(field("source")?.to_owned())
            .or_default()
            .push(TimelinePoint {
                when: serde_json::from_value(row["when"].clone()).map_err(Error::internal)?,
                event_type: field("event_type")?.to_owned(),
                citation: format!("sinex:ev/{}", field("id")?),
            });
    }
    Ok(StepReply::Timeline(
        lanes
            .into_iter()
            .map(|(source, mut points)| {
                points.sort_by_key(|point| (point.when.is_none(), point.when));
                TimelineLane { source, points }
            })
            .collect(),
    ))
}
