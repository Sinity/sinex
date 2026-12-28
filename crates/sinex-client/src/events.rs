//! Typed reads of events through the query language.
use crate::{Client, protocol_mismatch};
use command_surface::{Failure, FailureKind, Outcome, RunnableRequest};
use serde::de::DeserializeOwned;
use sinex_model::OperationId;
use sinex_model::query_reply::ResolvedRead;
use sinex_protocol::rows::{Rows, RowsReply};

/// The whole answer of one `events` query.
#[derive(Debug)]
pub struct Events<P> {
    /// The clock, day setting and commit position it was read at.
    pub resolved: ResolvedRead,
    /// Each event's citation (`sinex:ev/<id>`) and payload, in the query's
    /// order.
    pub rows: Vec<(String, P)>,
}

/// The condition that `field` equals one of `values`.
pub fn any_of<'a>(field: &str, values: impl IntoIterator<Item = &'a str>) -> String {
    let alternatives: Vec<_> = values
        .into_iter()
        .map(|value| format!("{field} = {}", quoted(value)))
        .collect();
    format!("({})", alternatives.join(" OR "))
}

/// `value` as a text literal of the query language.
pub fn quoted(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

impl Client {
    /// Every event `query` selects, at commit position `at` or the current
    /// one. The rows are what this client's token may see. An answer over
    /// part of the evidence is a failure: a caller could not tell what is
    /// missing from what does not exist.
    pub async fn events<P: DeserializeOwned>(
        &self,
        query: &str,
        at: Option<i64>,
    ) -> Result<Events<P>, Failure> {
        #[derive(serde::Deserialize)]
        struct Row<P> {
            id: String,
            payload: P,
        }
        let selection = match at {
            Some(position) => format!("{query} | as of seq {position}"),
            None => query.to_owned(),
        };
        let mut request = RunnableRequest::new(
            "rows",
            serde_json::to_value(Rows {
                selection: Some(selection),
                ..Default::default()
            })
            .expect("a rows request serializes"),
            OperationId::new().to_string(),
        );
        request.deadline = self.deadline;
        let mut rows = Vec::new();
        loop {
            let answer = self
                .surface::<RowsReply>(&request)
                .await
                .map_err(|error| error.failure("rows"))?;
            let reply = match answer.outcome {
                Outcome::Ok(reply) | Outcome::Empty(reply) => reply,
                Outcome::Degraded { missing, .. } => {
                    return Err(Failure::new(
                        FailureKind::NotRunning,
                        format!("the read was incomplete: {}", missing.join("; ")),
                    ));
                }
                Outcome::Error(failure) | Outcome::ErrorAfter { error: failure, .. } => {
                    return Err(failure);
                }
            };
            let page = reply
                .population
                .ok_or_else(|| protocol_mismatch("rows", "no population"))?;
            for row in page.rows {
                let row: Row<P> =
                    serde_json::from_value(row).map_err(|e| protocol_mismatch("rows", e))?;
                rows.push((format!("sinex:ev/{}", row.id), row.payload));
            }
            // The cursor holds the first page's position and grants; the
            // daemon refuses it when either no longer applies.
            match page.page.cursor {
                Some(cursor) => request.cursor = Some(cursor),
                None => {
                    return Ok(Events {
                        resolved: page.resolved,
                        rows,
                    });
                }
            }
        }
    }
}
