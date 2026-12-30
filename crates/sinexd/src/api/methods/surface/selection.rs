//! Resolve one question for the entire line. A lifecycle preview computes
//! its population here, while a retry uses the one held by the writer.
use super::plan::Subject;
use super::*;
use sinex_model::query_reply::QueryPage;
use sinex_protocol::rows::{Read, ReadView, Rows, Step, StepReply};
use sinex_store::{lifecycle::Population, query::Question, requests::Accepted};
use sqlx::{Connection, PgConnection};

pub(super) struct Cut {
    pub context: Context,
    pub question: Option<Question>,
    pub lifecycle: Option<Population>,
}

impl Cut {
    pub(super) async fn resolve(
        api: &Api,
        conn: &mut PgConnection,
        plan: &plan::Plan,
        metadata: &RequestContext,
        accepted: Option<&Accepted>,
    ) -> Result<Self> {
        let request = &plan.request;
        let mut context = api.context();
        let mut preview_population = None;
        let question = if let Subject::Continued(operation) = plan.subject {
            let question =
                sinex_store::requests::question(conn, operation, metadata.caller().scope()).await?;
            if request.selection.as_deref() != Some(question.text.as_str()) {
                return Err(Error::bad_request(
                    "accepted continuation belongs to another question",
                ));
            }
            Some(question)
        } else if let Subject::Fixed = plan.subject {
            let text = request.selection.as_deref().expect("fixed question");
            let question = match accepted {
                Some(accepted) => match &accepted.question {
                    Some(question) => question.clone(),
                    None => {
                        sinex_store::requests::accept_question(
                            conn,
                            accepted.operation,
                            text,
                            &context,
                            plan.lifecycle,
                        )
                        .await?
                    }
                },
                None => {
                    let (question, population) = Question::select_lifecycle(
                        conn,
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
        let lifecycle = if plan.lifecycle {
            let population = api
                .lifecycle_population(
                    conn,
                    request,
                    plan.subject.named(),
                    question.as_ref(),
                    preview_population,
                    accepted,
                )
                .await?;
            Some(population)
        } else {
            None
        };
        Ok(Self {
            context,
            question,
            lifecycle,
        })
    }

    pub(super) async fn select(
        &mut self,
        conn: &mut PgConnection,
        plan: &plan::Plan,
        metadata: &RequestContext,
    ) -> Result<Selection> {
        let request = &plan.request;
        if !plan.reads {
            let position = self
                .lifecycle
                .as_ref()
                .map_or(0, |population| population.position);
            return Ok(Selection {
                event_ids: Vec::new(),
                position,
                population: None,
            });
        }
        if let Some(named) = plan.subject.named() {
            let (events, position) = if let Some(population) = &self.lifecycle {
                let sinex_model::lifecycle::Scope::Events { events, .. } = &population.scope else {
                    return Err(Error::internal("accepted references need event subjects"));
                };
                (events.clone(), population.position)
            } else if plan.snapshot() {
                sinex_store::query::resolve_events(conn, named).await?
            } else {
                let mut tx = conn.begin().await?;
                sinex_store::query::read_one_snapshot(&mut tx).await?;
                let resolved = sinex_store::query::resolve_events(&mut tx, named).await?;
                tx.commit().await?;
                resolved
            };
            return Ok(Selection {
                event_ids: events.into_iter().map(|event| event.0).collect(),
                position,
                population: None,
            });
        }
        let text = plan
            .time_query
            .as_deref()
            .or(request.selection.as_deref())
            .expect("validated selection");
        let page = Page {
            size: request.page_size,
            cursor: metadata.cursor().map(str::to_owned),
            total: request.total,
        };
        let selected = if let Some(question) = &self.question {
            question.read(conn, &page).await
        } else {
            sinex_store::query::read_page(
                conn,
                text,
                &self.context,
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
        self.context.now = page.resolved.now.parse()?;
        let ids = selected.event_ids.into_iter().flatten().collect();
        Ok(Selection {
            event_ids: ids,
            position,
            population: Some(page),
        })
    }
}

/// A grouped page can have fewer event IDs than displayed rows.
pub(super) struct Selection {
    pub event_ids: Vec<uuid::Uuid>,
    pub position: i64,
    pub population: Option<QueryPage>,
}

impl Selection {
    pub(super) fn shown(&self) -> u64 {
        self.population
            .as_ref()
            .map_or(self.event_ids.len(), |page| page.rows.len()) as u64
    }

    pub(super) async fn read(
        &self,
        conn: &mut PgConnection,
        read: &Read,
        plan: &plan::Plan,
        cut: &Cut,
        metadata: &RequestContext,
        next: &mut Vec<command_surface::RunnableRequest>,
    ) -> Result<StepReply> {
        let position = self.position;
        let event_selection = self.event_ids.len() as u64 == self.shown();
        let at = read
            .at
            .as_ref()
            .map(|at| at.parse::<i64>())
            .transpose()
            .map_err(|error| {
                Error::bad_request(format!("read --at needs an exact commit position: {error}"))
            })?
            .unwrap_or(position);
        match read.view {
            ReadView::Timeline
                if plan.time_query.is_some() && at == position && cut.question.is_none() =>
            {
                timeline(
                    &self
                        .population
                        .as_ref()
                        .ok_or_else(|| Error::internal("time listing needs a population"))?
                        .rows,
                )
            }
            ReadView::Full | ReadView::Timeline => {
                if event_selection {
                    let rows = if plan.snapshot() {
                        let historical = read.at.is_some().then_some(at);
                        sinex_store::query::read_events(conn, &self.event_ids, historical).await?
                    } else if plan.subject.named().is_some() {
                        let mut tx = conn.begin().await?;
                        sinex_store::query::read_one_snapshot(&mut tx).await?;
                        let rows =
                            sinex_store::query::read_events(&mut tx, &self.event_ids, Some(at))
                                .await?;
                        tx.commit().await?;
                        rows
                    } else {
                        sinex_store::query::read_events(conn, &self.event_ids, Some(at)).await?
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
                        self.population.as_ref().expect("grouped rows").rows.clone(),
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
                for id in &self.event_ids {
                    let page = Page {
                        total: false,
                        size: read.page_size,
                        cursor: read.cursor.clone(),
                    };
                    let page = if plan.snapshot() {
                        sinex_store::query::trace_resolved(
                            conn,
                            *id,
                            &cut.context,
                            &page,
                            at,
                            trace,
                        )
                        .await?
                    } else {
                        sinex_store::query::trace_at(conn, *id, &cut.context, &page, at, trace)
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
