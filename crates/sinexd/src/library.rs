//! Media library commands. Scans and previews feed the library derivation;
//! curation goes through the request path as planned curation records. Reads
//! use live events.
use crate::writer::WriterHandle;
use crate::{Error, Result};
use serde_json::{Value, json};
use sinex_library::reads;
use sinex_model::event_types::library::{FileCopy, Item, LibraryRecord};
use sinex_model::{EventId, EventPayload, Timestamp};
use sinex_protocol::Request;
use sinex_sources::sources::library as library_source;
use sinex_store::Blobs;
use sqlx::PgConnection;

mod curation;
mod media;
mod scan;
mod views;

use views::{collection_view, item_view, rank_view};

/// What a library operation writes with.
pub(crate) struct Library<'a> {
    pub writer: &'a WriterHandle,
    pub blobs: &'a Blobs,
    pub host: &'a str,
    pub cache: &'a std::path::Path,
    pub roots: &'a [std::path::PathBuf],
    pub time_settings: sinex_model::time_settings::TimeSettings,
}

type R<T> = Result<T>;

/// The channel every library request arrives on: the daemon's API. The
/// API does not yet report whether the CLI, MCP or the web called it.
const VIA_API: &str = "api";

/// How one library request is stored and admitted.
struct Stored<'a> {
    action: &'a str,
    via: &'a str,
    at: Timestamp,
    /// Stored bytes the records cite beyond their material (a preview).
    cited: Vec<sinex_model::OwnedBlob>,
    /// For planned curation records: the receipt committed with them, and
    /// what they rest on, checked inside the admitting transaction.
    planned: Option<(Receipt, Option<sinex_model::planned_read::PlannedRead>)>,
}

/// A request as the log of requests keeps it, and its reply but for the
/// material and events only admission knows.
struct Receipt {
    request: crate::writer::StepRequest,
    reply: Value,
}

impl Receipt {
    fn step(self, material: Value) -> crate::writer::RequestStep {
        let Self { request, mut reply } = self;
        reply["material"] = material;
        crate::writer::RequestStep {
            request,
            index: 0,
            response: std::sync::Arc::new(move |outcome| {
                let mut reply = reply.clone();
                let written = reply["written"].as_array_mut().expect("a list of records");
                if outcome.admitted_ids.len() != written.len() {
                    return Err(Error::internal(format!(
                        "{} of {} curation records were admitted",
                        outcome.admitted_ids.len(),
                        written.len()
                    )));
                }
                for (record, event) in written.iter_mut().zip(&outcome.admitted_ids) {
                    record["event"] = json!(event);
                }
                Ok(reply)
            }),
        }
    }
}

impl Library<'_> {
    async fn release_copy(
        &self,
        conn: &mut PgConnection,
        event: &str,
        content: &str,
        actor: &str,
    ) -> R<Value> {
        let event = EventId(uuid::Uuid::parse_str(event).map_err(Error::bad_value)?);
        let payload = sinex_store::query::event_payload(conn, "library.copy", event)
            .await?
            .ok_or_else(|| Error::not_found(format!("library copy {event}")))?;
        let reading: FileCopy = serde_json::from_value(payload.clone())?;
        if reading.host != self.host
            || reading.content != content
            || !reading.stored
            || reading.vanished_at.is_some()
        {
            return Err(Error::refused(
                "the reading does not name that stored local copy",
            ));
        }
        let path = std::path::PathBuf::from(&reading.path);
        if !path.is_absolute() {
            return Err(Error::refused(
                "the library copy has no absolute original location",
            ));
        }
        let hash = reading.content.clone();
        let size = reading.size;
        let file = tokio::task::spawn_blocking(move || {
            sinex_transport::verified_file::VerifiedFile::open(&path, size, &hash)
        })
        .await?
        .ok_or_else(|| Error::refused("the original file does not match the recorded bytes"))?;
        let scope = json!({"event": event, "blob": reading.content, "path": reading.path});
        let result = self
            .writer
            .release_owned_blob(crate::writer::OwnedBlobRelease {
                actor: actor.to_owned(),
                event,
                event_type: FileCopy::EVENT_TYPE,
                payload,
                blob: reading.content,
                operation_kind: "library-release-copy",
                scope,
                still_present: Box::new(move || file.still_present()),
            })
            .await?;
        Ok(
            json!({"operation":result.operation, "content":content, "bytes_removed":result.bytes_removed}),
        )
    }

    /// Store and admit one library request. All its records commit together
    /// or none do (one material, admitted in one batch).
    async fn write(
        &self,
        conn: &mut PgConnection,
        records: Vec<LibraryRecord>,
        actor: &str,
        stored: Stored<'_>,
    ) -> R<Value> {
        if records.is_empty() {
            return Ok(json!({"records":0}));
        }
        let n = records.len();
        let binding = format!("library.request:{actor}@{}", self.host);
        let mut acquired = library_source::request_material(
            &records,
            library_source::RequestWriter {
                author: actor,
                via: stored.via,
            },
            self.host,
            stored.action,
            stored.at,
        );
        if !stored.cited.is_empty() {
            acquired
                .material
                .as_mut()
                .expect("request has material")
                .manifest
                .details
                .insert("owned_blobs".into(), serde_json::to_value(stored.cited)?);
        }
        // Boxed: the request future is the bulk of every library write, and
        // inline it gave each caller's debug-build poll frame a ~15 KiB slot
        // per await site, enough to overflow a 2 MiB thread stack.
        let source = std::sync::Arc::new(library_source::request_source());
        if let Some((receipt, planned_read)) = stored.planned {
            let material = json!(acquired.material.as_ref().map(|material| material.id));
            return Box::pin(crate::submit::request_step(
                conn,
                self.writer,
                self.blobs,
                source,
                &binding,
                self.host,
                acquired,
                receipt.step(material),
                planned_read.map(curation::unchanged_since),
            ))
            .await?
            .reply
            .ok_or_else(|| Error::internal("a curation request has no reply"));
        }
        let result = Box::pin(crate::submit::request(
            conn,
            self.writer,
            self.blobs,
            source,
            &binding,
            self.host,
            acquired,
        ))
        .await?;
        if result.outcome.failures > 0 {
            return Err(Error::bad_request(format!(
                "{} of {n} library records failed to read back",
                result.outcome.failures
            )));
        }
        Ok(
            json!({"records":n, "admitted":result.outcome.admitted, "replaced":result.outcome.replaced,
            "material":result.material}),
        )
    }

    async fn item_or(&self, conn: &mut PgConnection, item: &str) -> R<Item> {
        reads::item(conn, item)
            .await?
            .ok_or_else(|| Error::bad_request(format!("no library item {item}")))
    }
}

/// Run one library command: reads need only `conn`; writes need the writer.
#[expect(
    clippy::too_many_arguments,
    reason = "Dispatch borrows the caller’s storage and access policy without giving library reads a writer of their own"
)]
pub(crate) async fn dispatch(
    conn: &mut PgConnection,
    writer: Option<&WriterHandle>,
    blobs: &Blobs,
    host: &str,
    roots: &[std::path::PathBuf],
    cache: &std::path::Path,
    time_settings: sinex_model::time_settings::TimeSettings,
    request: Request,
    actor: &str,
) -> R<Value> {
    let reads_only = matches!(
        request,
        Request::LibraryItem { .. }
            | Request::LibraryCollection { .. }
            | Request::LibraryRank { .. }
    );
    let writer = match (writer, reads_only) {
        (_, true) => {
            return match request {
                Request::LibraryItem { item } => item_view(conn, &item).await,
                Request::LibraryCollection { collection } => {
                    collection_view(conn, collection.as_deref()).await
                }
                Request::LibraryRank {
                    scale,
                    judges,
                    collection,
                    next_size,
                    rule,
                } => {
                    rank_view(
                        conn,
                        &scale,
                        judges.as_deref(),
                        collection.as_deref(),
                        next_size,
                        rule.as_deref(),
                    )
                    .await
                }
                _ => unreachable!("reads only"),
            };
        }
        (Some(w), false) => w,
        (None, false) => {
            return Err(Error::no_writer());
        }
    };
    let library = Library {
        writer,
        blobs,
        host,
        roots,
        cache,
        time_settings,
    };
    match request {
        Request::LibraryReleaseCopy { event, content } => {
            library.release_copy(conn, &event, &content, actor).await
        }
        Request::LibraryAdd { path, reference } => {
            library
                .add(
                    conn,
                    std::path::Path::new(&path),
                    reference.unwrap_or(false),
                )
                .await
        }
        Request::LibraryCurate {
            request_id: id,
            writes,
        } => library.curate(conn, id, &writes, actor).await,
        Request::LibraryOpen { item, rendition } => {
            library.open(conn, &item, rendition.as_deref()).await
        }
        Request::LibraryViewed {
            item,
            seconds,
            player,
        } => {
            if seconds.is_some_and(|seconds| seconds < 0.0) {
                return Err(Error::bad_request("seconds must not be negative"));
            }
            library
                .viewed(
                    conn,
                    &item,
                    seconds,
                    player.as_deref().unwrap_or("unknown"),
                    actor,
                )
                .await
        }
        Request::LibraryPreview { item } => library.preview(conn, &item, actor).await,
        Request::LibraryImport { path } => {
            library
                .import(conn, std::path::Path::new(&path), actor)
                .await
        }
        _ => unreachable!("only library requests reach here"),
    }
}

#[cfg(test)]
mod tests;
