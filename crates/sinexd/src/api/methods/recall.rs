//! Recall reads its answer at one commit position and presents it from the
//! rows of that read. An interactive recall stores nothing; its pages
//! are the query cursor's pages at the same position, under the clock of
//! the first page, so a relative window (`last 2h`) does not move.
use super::*;
use crate::Result;

impl Api {
    /// The recall compiler's question for a recall line: a saved recall
    /// question as itself, otherwise `recall` around the selection.
    pub(super) fn recall_question(
        &self,
        selection: Option<&str>,
        cwd: Option<&str>,
    ) -> Result<String> {
        let selection = selection.map(str::trim);
        if let Some(saved) =
            selection.filter(|text| query::saved::is_invocation(text, &self.context()))
        {
            if cwd.is_some() {
                return Err(Error::bad_request(
                    "cwd applies only to the selection latest; a saved question holds its own filters",
                ));
            }
            return Ok(saved.to_owned());
        }
        if let Some(words) = selection
            && cwd.is_none()
            && query::template::topic_selection(words, &self.context())
        {
            return Ok(format!(
                "{words} | fields id, event_type, kind_version, source, when, payload, recall_class"
            ));
        }
        let mut text = match selection {
            Some(around) if !around.is_empty() => format!("recall {around}"),
            _ => "recall".to_owned(),
        };
        if let Some(cwd) = cwd {
            if selection != Some("latest") {
                return Err(Error::bad_request(
                    "cwd applies only to the selection latest; use a session-field query for other filters",
                ));
            }
            text.push_str(" where cwds ^ ");
            text.push_str(&serde_json::to_string(&cwd).expect("strings serialize"));
        }
        Ok(text)
    }

    /// A recall line: the population is the recall compiler's page and the
    /// step reply its rendered pack. A next page repeats the same line.
    pub(super) async fn recall_line(
        &self,
        request: &sinex_protocol::rows::Rows,
        recall: &sinex_protocol::rows::Recall,
        caller: &Caller,
        metadata: &command_surface::RequestContext,
    ) -> Result<command_surface::Answer<sinex_protocol::rows::RowsReply>> {
        use sinex_protocol::rows::{RowsReply, StepOutcome, StepReply, StepReport};
        let text = self.recall_question(request.selection.as_deref(), recall.cwd.as_deref())?;
        let page = Page {
            total: request.total,
            size: request.page_size,
            cursor: metadata.cursor().map(str::to_owned),
        };
        // command-surface counts one token per four UTF-8 bytes, rounded up.
        let budget = metadata
            .request()
            .budget_tokens
            .resolve(Some(1200))
            .map_or(usize::MAX, |tokens| (tokens as usize).saturating_mul(4));
        let (mut population, mut pack) = self
            .recall_answer(caller, &text, page, self.context(), budget)
            .await
            .map_err(|error| error.in_query(&text))?;
        if caller.grants.split(',').any(|grant| grant == "sealed") {
            self.unseal_values(
                population
                    .rows
                    .iter_mut()
                    .chain(population.recall.as_mut())
                    .chain([&mut pack]),
            )
            .await?;
        }
        let shown = population.rows.len() as u64;
        let count = population.total as u64;
        let cursor = population.page.cursor.clone();
        let read_as = population.read_as.clone();
        let references = population
            .rows
            .iter()
            .filter_map(|row| {
                row["id"]
                    .as_str()?
                    .parse::<uuid::Uuid>()
                    .ok()
                    .map(|id| format!("sinex:ev/{id}"))
            })
            .collect();
        let mut answer = command_surface::Answer::ok(RowsReply {
            repeat: false,
            population: Some(population),
            references,
            steps: vec![StepReport {
                verb: "recall".into(),
                outcome: StepOutcome::Done {
                    reply: StepReply::Recall(pack),
                },
            }],
        });
        if shown == 0 {
            answer = command_surface::Answer::empty(answer.value().expect("ok answer").clone());
        }
        answer
            .envelope
            .notes
            .push(sinex_protocol::DATA_NOTICE.into());
        answer.envelope.read_as = Some(read_as);
        answer.envelope.count = Some(command_surface::Count::exact(count));
        answer.envelope.shown = Some(shown);
        if let Some(cursor) = cursor {
            answer.envelope.next.push(command_surface::Next {
                label: "next".into(),
                request: super::surface::read_continuation(metadata, request, Some(cursor))?,
            });
        }
        Ok(answer)
    }

    async fn recall_answer(
        &self,
        caller: &Caller,
        text: &str,
        page: Page,
        ctx: Context,
        budget: usize,
    ) -> Result<(sinex_model::query_reply::QueryPage, Value)> {
        let mut conn = self.acquire(caller).await?;
        let text = text.trim();
        let selected = sinex_store::query::read_recall(&mut conn, text, &ctx, &page).await?;
        if selected.historical {
            return self
                .recall_preview(&mut conn, caller, selected, budget)
                .await;
        }
        let read = selected.answer;
        let answer = serde_json::to_value(&read)?;
        let mut pack = json!({});
        let parents: Vec<sinex_model::EventId> = read
            .rows
            .iter()
            .filter_map(|row| row["id"].as_str()?.parse::<uuid::Uuid>().ok())
            .map(sinex_model::EventId)
            .collect();
        let versions = sinex_store::derivations::producer_versions(&mut conn, &parents).await?;
        let presentation = sinex_model::presentation::compile(
            sinex_model::presentation::Context {
                citation: None,
                producer_versions: Some(versions.clone()),
                title: if read.table == "events" {
                    "Topic".into()
                } else {
                    "Recorded context".into()
                },
                evaluated_at: read.resolved.now.clone(),
                as_of: read.resolved.commit_seq,
                day_setting: format!("{} {}", read.resolved.day_start, read.resolved.zone),
            },
            crate::recall::sections(&answer),
            budget,
        );
        pack["machine"] = json!({"read_as":presentation.context.as_of,
            "sections":presentation.sections.iter().filter(|section| section.title=="Machine").collect::<Vec<_>>()});
        pack["text"] = json!(presentation.markdown);
        pack["presentation"] = json!(presentation);
        pack["producer_versions"] = versions;
        Ok((read, pack))
    }

    async fn recall_preview(
        &self,
        conn: &mut sqlx::PgConnection,
        caller: &Caller,
        selected: sinex_store::query::RecallRead,
        budget: usize,
    ) -> Result<(sinex_model::query_reply::QueryPage, Value)> {
        let versions = sinex_store::derivations::producer_versions(conn, &selected.parents).await?;
        let answer = serde_json::to_value(&selected.answer)?;
        let mut pack = json!({});
        let sections = crate::recall::sections(&answer);
        let day_setting = format!(
            "{} {}",
            selected.answer.resolved.day_start, selected.answer.resolved.zone
        );
        let time_setting_version = blake3::hash(
            serde_json::to_vec(&json!([
                selected.answer.resolved.zone,
                selected.answer.resolved.day_start
            ]))?
            .as_slice(),
        )
        .to_hex()
        .to_string();
        let presentation = sinex_model::presentation::compile(
            sinex_model::presentation::Context {
                citation: None,
                producer_versions: Some(versions.clone()),
                title: "Historical context preview".into(),
                evaluated_at: selected.answer.resolved.now.clone(),
                as_of: selected.answer.resolved.commit_seq,
                day_setting,
            },
            sections,
            budget,
        );
        pack["historical_preview"] = json!({"materialized":false,
            "reason":"Historical read contexts use an unmaterialized preview because their selected inputs can already be archived.",
            "read_as":selected.answer.resolved.commit_seq,"zone":selected.answer.resolved.zone,
            "day_start":selected.answer.resolved.day_start,"time_setting_version":time_setting_version,
            "grants":caller.grants.split(',').filter(|grant| !grant.is_empty()).collect::<Vec<_>>(),
            "raw_citations":selected.parents.iter().map(|parent| format!("sinex:ev/{parent}")).collect::<Vec<_>>()});
        pack["text"] = json!(presentation.markdown);
        pack["machine"] = json!({"read_as":presentation.context.as_of,"historical_preview":true,
            "sections":presentation.sections.iter().filter(|section| section.title=="Machine").collect::<Vec<_>>()});
        pack["presentation"] = json!(presentation);
        pack["producer_versions"] = versions;
        Ok((selected.answer, pack))
    }
}
