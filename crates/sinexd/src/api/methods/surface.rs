//! Shared operation handlers. Product authentication supplies the caller;
//! the common table owns request metadata, schema validation and dispatch.
use super::*;
use command_surface::{Answer as SurfaceAnswer, Operation, OperationFuture, RequestContext};
use sqlx::Connection;
use std::sync::Arc;

mod commands;
pub(crate) mod events;
mod lifecycle;
mod plan;
mod reads;
mod replay;
mod selection;
mod steps;
mod wait;

pub(super) fn page_count(page: &sinex_model::query_reply::QueryPage) -> command_surface::Count {
    command_surface::Count {
        value: page.total as u64,
        lower_bound: !page.total_exact,
    }
}

pub(super) fn event_references(ids: impl IntoIterator<Item = sinex_model::EventId>) -> Vec<String> {
    ids.into_iter().map(|id| format!("sinex:ev/{id}")).collect()
}

pub(crate) fn table(api: Api) -> command_surface::OperationTable {
    table_with(api, Arc::clone(sinex_commands::declarations()))
}

pub(crate) fn table_with(
    api: Api,
    declarations: Arc<command_surface::OperationDeclarations>,
) -> command_surface::OperationTable {
    let mut table = command_surface::OperationTable::new(declarations);
    commands::bind(&mut table, &api);
    table
        .bind("replay_scope", replay::ReplayScope)
        .expect("replay scope binds a material selection");
    table
        .bind("snapshot", replay::Snapshot)
        .expect("snapshot binds a consumer cursor");
    reads::bind(&mut table, &api);
    table
        .bind("lifecycle", lifecycle::Named(api.clone()))
        .expect("lifecycle binds a named selection");
    table
        .bind("rows", RowsOperation(api))
        .expect("rows binds its declared request and reply");
    table
        .check_bound()
        .expect("every declared operation has a handler");
    table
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
            match crate::request_deadline::run("rows", &context, async move {
                api.rows(request, &caller, &metadata).await
            })
            .await
            {
                Ok(answer) => answer,
                Err(error) => SurfaceAnswer::error(sinex_commands::request_failure(
                    context.request(),
                    error.failure(),
                )),
            }
        })
    }
}

impl Api {
    /// Explain before taking a writer turn or selecting any rows.
    async fn explain_rows(
        &self,
        plan: plan::Plan,
        caller: &Caller,
        metadata: &RequestContext,
    ) -> Result<SurfaceAnswer<sinex_protocol::rows::RowsReply>> {
        use sinex_protocol::rows::{RowsReply, Step, StepOutcome, StepReply, StepReport};
        let request = plan.request;
        if metadata.cursor().is_some() {
            return Err(Error::bad_request("explain starts a new question"));
        }
        let recall = matches!(request.steps.as_slice(), [Step::Recall(_)]);
        let text = match request.steps.as_slice() {
            [Step::Recall(options)] => {
                self.recall_question(request.selection.as_deref(), options.cwd.as_deref())?
            }
            _ => plan
                .time_query
                .or(request.selection)
                .expect("validated query"),
        };
        let mut conn = self.acquire(caller).await?;
        let explanation = sinex_store::query::explain(
            &mut conn,
            &text,
            &self.context(),
            recall,
            request.windows.as_deref(),
        )
        .await
        .map_err(|error| Error::from(error).in_query(&text))?;
        Ok(SurfaceAnswer::ok(RowsReply {
            repeat: false,
            population: None,
            references: Vec::new(),
            steps: vec![StepReport {
                verb: "explain".into(),
                outcome: StepOutcome::Done {
                    reply: StepReply::Explain {
                        plan: Box::new(explanation),
                        would_write: plan.writes,
                        steps: request.steps,
                    },
                },
            }],
        }))
    }

    async fn rows(
        &self,
        request: sinex_protocol::rows::Rows,
        caller: &Caller,
        metadata: &RequestContext,
    ) -> Result<SurfaceAnswer<sinex_protocol::rows::RowsReply>> {
        use sinex_protocol::rows::{RowsReply, Step, StepOutcome, StepReply, StepReport};
        let plan = plan::Plan::of(request)?;
        let request = &plan.request;
        if request.explain {
            return self.explain_rows(plan, caller, metadata).await;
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
                repeat: false,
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
            return self.recall_line(request, recall, caller, metadata).await;
        }
        let mut conn = self.acquire(caller).await?;
        if plan.authors && !caller.holds("guarded") {
            return Err(Error::refused("query authoring requires the guarded grant"));
        }
        // A retry must hold the turn until it has returned all saved receipts.
        let turn = if plan.writes {
            let writer = self.writer()?;
            let scope = metadata.caller().scope();
            let guard = writer.lock_request(scope, &metadata.request_id).await;
            let accepted = writer.begin_request(
                scope.into(),
                metadata.request_id.clone(),
                caller.actor.into(),
                json!({"operation":metadata.request().operation,"arguments":metadata.request().arguments}),
            ).await?;
            Some((guard, accepted))
        } else {
            None
        };
        let accepted = turn.as_ref().map(|(_, accepted)| accepted);
        let mut cut = selection::Cut::resolve(self, &mut conn, &plan, metadata, accepted).await?;
        let mut snapshot = None;
        let conn = if plan.snapshot() {
            let tx = snapshot.insert(conn.begin().await?);
            sinex_store::query::read_one_snapshot(tx).await?;
            &mut **tx
        } else {
            &mut *conn
        };
        let selected = cut.select(conn, &plan, metadata).await;
        let line = steps::Line {
            api: self,
            caller,
            metadata,
            plan: &plan,
            accepted,
            cut: &cut,
        };
        let selection = match selected {
            Ok(selection) => selection,
            Err(error) => {
                let Some(accepted) = accepted else {
                    return Err(error);
                };
                self.writer()?
                    .finish_request(accepted.operation, true)
                    .await?;
                let reports = line.execute(conn, Err(error)).await?;
                let mut answer = SurfaceAnswer::ok(RowsReply {
                    repeat: accepted.repeat,
                    population: None,
                    references: Vec::new(),
                    steps: reports.steps,
                });
                answer
                    .envelope
                    .notes
                    .push(sinex_protocol::DATA_NOTICE.into());
                return Ok(answer);
            }
        };
        let reports = line.execute(conn, Ok(&selection)).await?;
        if let Some(snapshot) = snapshot {
            if reports.failed {
                snapshot.rollback().await?;
            } else {
                snapshot.commit().await?;
            }
        }
        if let Some(accepted) = accepted {
            self.writer()?
                .finish_request(accepted.operation, reports.failed)
                .await?;
        }
        line.answer(selection, reports).await
    }
}

impl steps::Line<'_> {
    async fn answer(
        &self,
        selection: selection::Selection,
        reports: steps::Reports,
    ) -> Result<SurfaceAnswer<sinex_protocol::rows::RowsReply>> {
        use sinex_protocol::rows::{RowsReply, Step, StepOutcome, StepReply};
        let steps::Reports {
            steps, mut next, ..
        } = reports;
        let plan = self.plan;
        let request = &plan.request;
        let accepted = self.accepted;
        let cut = self.cut;
        let shown = selection.shown();
        let selection::Selection {
            population,
            event_ids,
            ..
        } = selection;
        let count = population
            .as_ref()
            .map_or(command_surface::Count::exact(shown), page_count);
        if let Some(cursor) = population
            .as_ref()
            .and_then(|page| page.page.cursor.as_ref())
        {
            let mut call = request.clone();
            // A page continues only the read, never an earlier write in the line.
            if cut.question.is_some() {
                call.accepted = accepted
                    .map(|accepted| accepted.operation)
                    .or(request.accepted);
            }
            call.steps.retain(|step| matches!(step, Step::Read(_)));
            next.push(read_continuation(
                self.metadata,
                call,
                Some(cursor.clone()),
            )?);
        }
        let read_as = population.as_ref().map(|page| page.read_as.clone());
        let source_rows = population
            .as_ref()
            .is_some_and(|page| page.table == sinex_query::Table::Sources.name());
        let mut reply = RowsReply {
            repeat: accepted.is_some_and(|request| request.repeat),
            population,
            references: event_references(event_ids.into_iter().map(sinex_model::EventId)),
            steps,
        };
        if self.caller.holds("sealed") {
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
            self.api.unseal_values(values).await?;
        }
        let mut answer = if shown == 0 && !plan.writes && !plan.lifecycle {
            SurfaceAnswer::empty(reply)
        } else {
            SurfaceAnswer::ok(reply)
        };
        answer
            .envelope
            .notes
            .push(sinex_protocol::DATA_NOTICE.into());
        if cut
            .question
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
        if plan.reads || !plan.lifecycle {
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
