//! Media library commands. Scans and previews feed the library derivation;
//! curation goes through the request path as planned curation records. Reads
//! use live events.
use crate::api::{Api, Caller};
use crate::writer::WriterHandle;
use crate::{Error, Result};
use serde_json::{Value, json};
use sinex_library::reads;
use sinex_model::event_types::library::{FileCopy, Item, LibraryRecord};
use sinex_model::{EventId, EventPayload, Timestamp};
use sinex_protocol::domain;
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
    planned: Option<(Receipt, sinex_model::planned_read::PlannedRead)>,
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
            return Box::pin(crate::submit::request(
                conn,
                self.writer,
                self.blobs,
                source,
                &binding,
                self.host,
                acquired,
                crate::submit::Admission::Step(
                    receipt.step(material),
                    Some(curation::unchanged_since(planned_read)),
                ),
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
            crate::submit::Admission::Plain(None),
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

impl Api {
    fn library_writer(&self) -> Result<Library<'_>> {
        Ok(Library {
            writer: self.writer.as_ref().ok_or_else(Error::no_writer)?,
            blobs: &self.blobs,
            host: &self.host,
            roots: &self.library_roots,
            cache: &self.library_cache,
            time_settings: sinex_model::time_settings::TimeSettings::from_parts(
                self.zone.clone(),
                self.day_start,
            )?,
        })
    }

    async fn library_input(&self, caller: &Caller, path: String) -> Result<std::path::PathBuf> {
        let path = std::path::PathBuf::from(path);
        if caller.actor == "operator" {
            return Ok(path);
        }
        let config = self.source_config.clone();
        let host = self.host.clone();
        tokio::task::spawn_blocking(move || {
            crate::stage::within_roots([path.as_path()], &config.agent_stage_roots(&host)?)?;
            Ok(path)
        })
        .await?
    }

    pub(crate) async fn library_item(
        &self,
        caller: &Caller,
        request: domain::LibraryItem,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        item_view(&mut conn, &request.item).await
    }

    pub(crate) async fn library_collection(
        &self,
        caller: &Caller,
        request: domain::LibraryCollection,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        collection_view(&mut conn, request.collection.as_deref()).await
    }

    pub(crate) async fn library_rank(
        &self,
        caller: &Caller,
        request: domain::LibraryRank,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        rank_view(
            &mut conn,
            &request.scale,
            request.judges.as_deref(),
            request.collection.as_deref(),
            request.next_size,
            request.rule.as_deref(),
        )
        .await
    }

    pub(crate) async fn library_release_copy(
        &self,
        caller: &Caller,
        request: domain::LibraryReleaseCopy,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        self.library_writer()?
            .release_copy(&mut conn, &request.event, &request.content, caller.actor)
            .await
    }

    pub(crate) async fn library_add(
        &self,
        caller: &Caller,
        request: domain::LibraryAdd,
    ) -> Result<Value> {
        let path = self.library_input(caller, request.path).await?;
        let mut conn = self.acquire(caller).await?;
        self.library_writer()?
            .add(&mut conn, &path, request.reference.unwrap_or(false))
            .await
    }

    pub(crate) async fn library_import(
        &self,
        caller: &Caller,
        request: domain::LibraryImport,
    ) -> Result<Value> {
        let path = self.library_input(caller, request.path).await?;
        let mut conn = self.acquire(caller).await?;
        self.library_writer()?
            .import(&mut conn, &path, caller.actor)
            .await
    }

    pub(crate) async fn library_curate(
        &self,
        caller: &Caller,
        request: domain::LibraryCurate,
        request_id: Option<String>,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        self.library_writer()?
            .curate(&mut conn, request_id, &request.writes, caller.actor)
            .await
    }

    pub(crate) async fn library_open(
        &self,
        caller: &Caller,
        request: domain::LibraryOpen,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        self.library_writer()?
            .open(&mut conn, &request.item, request.rendition.as_deref())
            .await
    }

    pub(crate) async fn library_viewed(
        &self,
        caller: &Caller,
        request: domain::LibraryViewed,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        self.library_writer()?
            .viewed(
                &mut conn,
                &request.item,
                request.seconds,
                request.player.as_deref().unwrap_or("unknown"),
                caller.actor,
            )
            .await
    }

    pub(crate) async fn library_preview(
        &self,
        caller: &Caller,
        request: domain::LibraryPreview,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        self.library_writer()?
            .preview(&mut conn, &request.item, caller.actor)
            .await
    }
}

#[cfg(test)]
mod tests;
