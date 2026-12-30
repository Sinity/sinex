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
        let selected = {
            let mut conn = self.acquire(caller).await?;
            sinex_store::query::read_recall(&mut conn, text.trim(), &self.context(), &page)
                .await
                .map_err(|error| Error::from(error).in_query(&text))?
        };
        let mut pack = recall_pack(&selected, caller, budget)?;
        let mut population = selected.answer;
        if caller.holds("sealed") {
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
        let count = super::surface::page_count(&population);
        let cursor = population.page.cursor.clone();
        let read_as = population.read_as.clone();
        let references = super::surface::event_references(selected.event_ids);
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
        answer.envelope.count = Some(count);
        answer.envelope.shown = Some(shown);
        if let Some(cursor) = cursor {
            answer.envelope.next.push(command_surface::Next {
                label: "next".into(),
                request: super::surface::read_continuation(metadata, request, Some(cursor))?,
            });
        }
        Ok(answer)
    }
}

fn recall_pack(
    selected: &sinex_store::query::RecallRead,
    caller: &Caller,
    budget: usize,
) -> Result<Value> {
    let read = &selected.answer;
    let sections = crate::recall::sections(&serde_json::to_value(read)?);
    let title = if selected.historical_parents.is_some() {
        "Historical context preview"
    } else if read.table == "events" {
        "Topic"
    } else {
        "Recorded context"
    };
    let presentation = sinex_model::presentation::compile(
        sinex_model::presentation::Context {
            citation: None,
            producer_versions: Some(selected.producer_versions.clone()),
            title: title.into(),
            evaluated_at: read.resolved.now.clone(),
            as_of: read.resolved.commit_seq,
            day_setting: format!("{} {}", read.resolved.day_start, read.resolved.zone),
        },
        sections.all,
        budget,
    );
    let machine = sections.machine.map(|index| &presentation.sections[index]);
    let mut pack = json!({
        "machine":{"read_as":presentation.context.as_of, "sections":machine.as_slice()},
        "text":presentation.markdown,
        "presentation":presentation,
        "producer_versions":selected.producer_versions,
    });
    if let Some(parents) = &selected.historical_parents {
        let time_setting_version = blake3::hash(&serde_json::to_vec(&json!([
            read.resolved.zone,
            read.resolved.day_start
        ]))?)
        .to_hex()
        .to_string();
        pack["machine"]["historical_preview"] = json!(true);
        pack["historical_preview"] = json!({"materialized":false,
            "reason":"Historical read contexts use an unmaterialized preview because their selected inputs can already be archived.",
            "read_as":read.resolved.commit_seq,"zone":read.resolved.zone,
            "day_start":read.resolved.day_start,"time_setting_version":time_setting_version,
            "grants":caller.grants.split(',').filter(|grant| !grant.is_empty()).collect::<Vec<_>>(),
            "raw_citations":super::surface::event_references(parents.iter().copied())});
    }
    Ok(pack)
}
