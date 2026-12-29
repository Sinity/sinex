//! Query authoring: saved questions and moment notes.
use super::*;
use crate::writer::{Priority, ReadScope, RequestStep, StepRequest, unchanged_since};
use crate::{Error, Result};
use sinex_model::Timestamp;
use sinex_model::event_types::query::{Mark, QueryRecord, Saved};
use sinex_model::planned_read::{PlannedRead, Test};
use sinex_model::query_definition::SavedQuery;
use sinex_query::saved::parameter;
use std::sync::Arc;

impl Api {
    async fn query_authoring_connection(&self, caller: &Caller) -> Result<Conn> {
        if !caller.grants.split(',').any(|grant| grant == "guarded") {
            return Err(Error::refused("query authoring requires the guarded grant"));
        }
        self.acquire(caller).await
    }

    pub(super) async fn note_moment(
        &self,
        note: &sinex_protocol::rows::Note,
        caller: &Caller,
        operation: sinex_model::OperationId,
        index: usize,
    ) -> Result<Value> {
        let mut conn = self.query_authoring_connection(caller).await?;
        if let Some(saved) = sinex_store::requests::step(&mut conn, operation, index).await? {
            let saved: sinex_store::requests::CommittedStep = serde_json::from_value(saved)?;
            return Ok(saved.reply);
        }
        let now = Timestamp::now();
        let record = QueryRecord::Mark(Mark {
            command_record: note.command_record.clone(),
            focus_record: note.focus_record.clone(),
            host: self.host.clone(),
            at: note
                .at
                .as_deref()
                .map(|text| timestamp(&self.context(), "at", text))
                .transpose()?
                .unwrap_or(now),
            text: Some(note.text.clone()),
            cwd: note.cwd.clone(),
            command: note.command.clone(),
            app: note.app.clone(),
            title: note.title.clone(),
            by: caller.actor.into(),
            written_at: now,
        });
        self.admit_query_record(&mut conn, caller, record, now, (operation, index))
            .await
    }

    pub(super) async fn save_question(
        &self,
        query: &str,
        save: &sinex_protocol::rows::Save,
        caller: &Caller,
        operation: sinex_model::OperationId,
        index: usize,
    ) -> Result<Value> {
        let mut conn = self.query_authoring_connection(caller).await?;
        if let Some(saved) = sinex_store::requests::step(&mut conn, operation, index).await? {
            let saved: sinex_store::requests::CommittedStep = serde_json::from_value(saved)?;
            return Ok(saved.reply);
        }
        let now = Timestamp::now();
        let parameters = save
            .parameter
            .iter()
            .map(|value| parameter(value))
            .collect::<Result<Vec<_>, _>>()?;
        let context = self.context();
        let definition = SavedQuery {
            name: save.name.clone(),
            query: query.into(),
            template: query::template::parse(query, &context)
                .map_err(|error| error.failure(query))?,
            parameters: parameters.clone(),
        };
        sinex_store::query::validate_saved(&mut conn, &definition, caller.actor, &context)
            .await
            .map_err(|error| Error::from(error).in_query(query))?;
        let position = sinex_store::query::current_seq(&mut conn).await?;
        if let Some((event, location)) =
            sinex_store::query::matching_save(&mut conn, &definition, caller.actor).await?
        {
            // The observation and its receipt must still agree when the
            // writer takes its turn, even though no reading needs replacing.
            let mut read = PlannedRead::new(position);
            read.read(
                Saved::EVENT_TYPE,
                &["name"],
                std::slice::from_ref(&save.name),
                Test::Equals,
            );
            let material = location.material;
            let citation = format!("sinex:record/{material}/{}", location.record_offset);
            let step = RequestStep {
                request: StepRequest::Accepted(operation),
                index,
                response: Arc::new(move |_| {
                    Ok(json!({"event": event, "material": material, "citation": citation}))
                }),
            };
            crate::request_deadline::finish_read(&mut conn).await?;
            let check = unchanged_since(
                read,
                ReadScope::All {
                    conflict: "the saved question changed while checking its definition",
                },
            );
            return self
                .writer
                .as_ref()
                .ok_or_else(Error::no_writer)?
                .submit_request(Priority::Live, None, step, Arc::new(|| Ok(())), Some(check))
                .await?
                .reply
                .ok_or_else(|| Error::internal("a saved question has no receipt"));
        }
        let record = QueryRecord::Saved(Saved {
            template: definition.template,
            name: save.name.clone(),
            query: query.into(),
            parameters,
            by: caller.actor.into(),
            written_at: now,
        });
        self.admit_query_record(&mut conn, caller, record, now, (operation, index))
            .await
    }

    async fn admit_query_record(
        &self,
        conn: &mut sqlx::PgConnection,
        caller: &Caller,
        record: QueryRecord,
        now: Timestamp,
        step: (sinex_model::OperationId, usize),
    ) -> Result<Value> {
        let writer = self.writer.as_ref().ok_or_else(Error::no_writer)?;
        let acquired =
            sinex_sources::sources::query::request_material(record, caller.actor, &self.host, now);
        let material = acquired
            .material
            .as_ref()
            .map(|material| material.id)
            .ok_or_else(|| Error::internal("query acquisition has no material"))?;
        let source = Arc::new(sinex_sources::sources::query::request_source());
        let binding = format!("query.request:{}@{}", caller.actor, self.host);
        let (operation, index) = step;
        let done = crate::submit::request(
            conn,
            writer,
            &self.blobs,
            source,
            &binding,
            &self.host,
            acquired,
            crate::submit::Admission::Step(
                RequestStep {
                    request: StepRequest::Accepted(operation),
                    index,
                    response: Arc::new(move |outcome| authored_reply(material, outcome)),
                },
                None,
            ),
        )
        .await?;
        if let Some(reply) = done.reply {
            return Ok(reply);
        }
        authored_reply(material, &done.outcome)
    }
}

/// Admission supplies the exact identity even if a later write archives it.
fn authored_reply(
    material: sinex_model::MaterialId,
    outcome: &sinex_store::Outcome,
) -> Result<Value> {
    if outcome.admitted != 1 || outcome.failures != 0 {
        return Err(Error::internal(
            "query request was not admitted as one event",
        ));
    }
    let [id] = outcome.admitted_ids.as_slice() else {
        return Err(Error::internal(
            "query admission did not return its one event identity",
        ));
    };
    Ok(json!({"event":id,"citation":format!("sinex:record/{material}/0"),"material":material}))
}
