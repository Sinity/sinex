//! Executing requests: one function per command of the table, shared by every
//! surface. Reads use the read pool; writes go to the writer as batches, so
//! admission stays the only way anything is stored.
use crate::writer::WriterHandle;
use crate::{Error, Result};
use serde_json::{Value, json};
use sinex_model::{EventPayload, OperationId, RunId};
use sinex_protocol::{Access, DATA_NOTICE, Reply, Request};
use sinex_query::{self as query, Context};
use sinex_store::query::Page;
use sqlx::PgPool;

mod analysis;
mod backup;
pub(crate) use backup::StartedBackup;
mod forecast;
mod fusion;
mod kinds;
mod operations;
mod privacy;
mod queries;
mod recall;
mod signals;
mod sql;
mod status;
pub(crate) mod surface;
#[cfg(test)]
pub(crate) use status::Problem;
pub(crate) use status::{HISTORY_WINDOW, status_fields, waiting_histories};

pub(crate) use sql::SqlCursors;

/// The daemon's read side and its handle on the writer.
#[derive(Clone)]
pub(crate) struct Api {
    pub reads: PgPool,
    pub writer: Option<WriterHandle>,
    pub backup_copy: std::sync::Arc<tokio::sync::Mutex<()>>,
    pub backup_producers: Option<(async_nats::Client, sinex_protocol::Subjects, Vec<String>)>,
    /// The content store.
    pub blobs: sinex_store::Blobs,
    pub zone: jiff::tz::TimeZone,
    pub day_start: jiff::civil::Time,
    pub derivations: crate::derivation_runner::Catalog,
    /// Classes the agent token is granted besides `open` (`guarded` only by
    /// the operator's explicit grant; never `sealed`).
    pub agent_grants: Vec<sinex_model::Class>,
    /// The sealed class's unlock session, shared by every call.
    pub unlock: std::sync::Arc<tokio::sync::Mutex<Option<Unlocked>>>,
    /// This machine's name, for library requests and scans.
    pub host: String,
    pub source_config: std::sync::Arc<crate::binding_runner::Config>,
    pub source_status: crate::binding_runner::SourceStatus,
    /// The self-sampler's last outcome, which status reports beside the
    /// samples it committed.
    pub sampler: crate::telemetry::SamplerStatus,
    /// The stages this daemon is reading now, so one is never read twice
    /// at once.
    pub running_stages: crate::stage::Running,
    /// The daemon's shutdown. A stage reading in the background stops at it,
    /// ends `stopped_early`, and `resume` reads it again later.
    pub stop: tokio::sync::watch::Receiver<bool>,
    pub library_cache: std::path::PathBuf,
    pub library_roots: Vec<std::path::PathBuf>,
    /// Read-only SQL statements with pages still to read.
    pub sql_cursors: SqlCursors,
}

/// An unlock session: the operator's identity until it expires, and the data
/// keys it has unwrapped.
pub(crate) struct Unlocked {
    unlock: crate::material_access::sealing::Unlock,
    keys: std::collections::HashMap<String, sinex_sealing::Zeroizing<[u8; 32]>>,
}

impl Drop for Unlocked {
    fn drop(&mut self) {
        self.unlock.revoke();
    }
}

/// Who is calling: the actor recorded on writes and the classes whose values
/// they may read.
#[derive(Clone, Debug)]
pub(crate) struct Caller {
    pub actor: &'static str,
    pub grants: String,
}

type Conn = crate::request_deadline::ReadConnection;

/// A time argument, read the same way by every command: a duration back
/// from `anchor` (`2h`, `7d`), or a time expression under the request's
/// clock and logical day (`yesterday`, `2026-09-14`, an RFC 3339 instant).
fn time_argument(
    ctx: &Context,
    name: &str,
    text: &str,
    anchor: jiff::Timestamp,
) -> Result<jiff::Timestamp> {
    let refused = || {
        Error::bad_value(format!(
            "{name} {text}: not a time; use a duration such as 2h, a day such as yesterday or 2026-09-14, or an instant such as 2026-09-14T10:00:00Z"
        ))
    };
    match query::time::duration(text) {
        Some(seconds) => anchor
            .checked_sub(jiff::SignedDuration::try_from_secs_f64(seconds).map_err(|_| refused())?)
            .map_err(|_| refused()),
        None => query::time::instant(ctx, text).ok_or_else(refused),
    }
}

/// [`time_argument`] measured back from the request's clock, as the stored
/// instant type.
fn timestamp(ctx: &Context, name: &str, text: &str) -> Result<sinex_model::Timestamp> {
    stored(name, text, time_argument(ctx, name, text, ctx.now)?)
}

/// A time argument that names a future instant: a duration counts forward
/// from the request's clock (`2h` is two hours from now); other forms are
/// read as in [`time_argument`].
fn future_timestamp(ctx: &Context, name: &str, text: &str) -> Result<sinex_model::Timestamp> {
    let at = match query::time::duration(text) {
        Some(seconds) => jiff::SignedDuration::try_from_secs_f64(seconds)
            .ok()
            .and_then(|duration| ctx.now.checked_add(duration).ok())
            .ok_or_else(|| {
                Error::bad_value(format!("{name} {text}: outside the supported range"))
            })?,
        None => time_argument(ctx, name, text, ctx.now)?,
    };
    stored(name, text, at)
}

fn stored(name: &str, text: &str, at: jiff::Timestamp) -> Result<sinex_model::Timestamp> {
    Ok(sinex_model::Timestamp(
        time::OffsetDateTime::from_unix_timestamp_nanos(at.as_nanosecond())
            .map_err(|_| Error::bad_value(format!("{name} {text}: outside the supported range")))?,
    ))
}

/// A result carrying captured text, with the data notice first.
fn data(result: Value) -> Reply {
    let mut out = json!({ "notice": DATA_NOTICE });
    if let (Some(o), Value::Object(r)) = (out.as_object_mut(), result) {
        o.extend(r);
    }
    Reply::Ok { result: out }
}

impl Api {
    /// The caller for a token's access. The operator token holds `guarded`;
    /// the agent token what the operator granted it; the read token nothing.
    pub(crate) async fn caller(&self, access: Access) -> Caller {
        let (actor, grants): (&'static str, Vec<&str>) = match access {
            Access::Read => ("reader", vec![]),
            Access::Agent => (
                "agent",
                self.agent_grants
                    .iter()
                    .filter(|c| **c == sinex_model::Class::Guarded)
                    .map(|_| "guarded")
                    .collect(),
            ),
            Access::Operator => {
                let mut session = self.unlock.lock().await;
                if session.as_ref().is_some_and(|s| s.unlock.check().is_err()) {
                    *session = None;
                }
                if session.is_some() {
                    ("operator", vec!["guarded", "sealed"])
                } else {
                    ("operator", vec!["guarded"])
                }
            }
        };
        Caller {
            actor,
            grants: grants.join(","),
        }
    }

    /// A read connection that sees only what `caller` may (the visibility
    /// views read `sinex.grants`).
    pub(crate) async fn acquire(&self, caller: &Caller) -> Result<Conn> {
        let mut conn = crate::request_deadline::acquire(&self.reads).await?;
        sinex_store::query::set_grants(&mut conn, &caller.grants).await?;
        Ok(conn)
    }

    pub(crate) fn context_at(&self, at: sinex_model::Timestamp) -> Result<Context> {
        let now = jiff::Timestamp::from_nanosecond(at.unix_ns())?;
        Ok(Context::new(now, self.zone.clone(), self.day_start))
    }

    pub(crate) fn context(&self) -> Context {
        Context::new(jiff::Timestamp::now(), self.zone.clone(), self.day_start)
    }

    pub(crate) async fn call(
        &self,
        call: impl Into<sinex_protocol::Call>,
        access: Access,
    ) -> Reply {
        let call = call.into();
        let default = sinex_protocol::command(call.request.method())
            .expect("declared command")
            .default_deadline();
        let duration = call.deadline.duration(Some(default));
        let api = self.clone();
        match crate::request_deadline::run(duration, async move {
            let caller = api.caller(access).await;
            api.answer(call.request, &caller).await
        })
        .await
        {
            Ok(reply) => reply,
            Err(error) => Reply::failed(error),
        }
    }

    async fn answer(&self, request: Request, caller: &Caller) -> Result<Reply> {
        let reply = self.dispatch(request, caller).await?;
        // Sealed values are unsealed only for a caller holding the class.
        match reply {
            Reply::Ok { mut result } => {
                if caller.grants.split(',').any(|g| g == "sealed") {
                    self.unseal(&mut result).await?;
                }
                Ok(Reply::Ok { result })
            }
            other => Ok(other),
        }
    }

    /// Replace every sealed payload in `value` with its plaintext, unwrapping
    /// each data key once per session.
    async fn unseal(&self, value: &mut Value) -> Result<()> {
        self.unseal_values(std::iter::once(value)).await
    }

    async fn unseal_values<'a>(
        &self,
        values: impl IntoIterator<Item = &'a mut Value>,
    ) -> Result<()> {
        let mut values: Vec<_> = values.into_iter().collect();
        let mut refs = Vec::new();
        for value in &values {
            crate::material_access::sealing::collect_sealed(value, &mut refs);
        }
        if refs.is_empty() {
            return Ok(());
        }
        let mut session = self.unlock.lock().await;
        let Some(s) = session.as_mut() else {
            return Ok(());
        };
        s.unlock.check()?;
        let mut conn = crate::request_deadline::acquire(&self.reads).await?;
        for r in refs {
            if s.keys.contains_key(&r) {
                continue;
            }
            if let Some(wrapped) = sinex_store::sealed::wrapped_key(&mut conn, &r).await? {
                let key = s.unlock.unwrap(&wrapped)?;
                s.keys.insert(r, sinex_sealing::Zeroizing::new(key));
            }
        }
        s.unlock.check()?;
        for value in &mut values {
            crate::material_access::sealing::unseal_in(value, &s.keys)?;
        }
        Ok(())
    }

    async fn dispatch(&self, request: Request, caller: &Caller) -> Result<Reply> {
        match request {
            Request::SourcesDiscover { last_plan } => self.sources_discover(last_plan).await,
            request @ Request::Watch { .. } => self.watch_request(caller, request).await,
            request @ (Request::Kinds { .. } | Request::Fields { .. }) => {
                self.kind_fields(caller, request).await
            }
            request @ Request::Backup { .. } => self.backup(caller, request).await,
            request @ (Request::QueryComplete { .. }
            | Request::QueryList
            | Request::Context { .. }) => self.query_request(caller, request).await,
            request @ Request::Recall { .. } => self.recall_request(caller, request).await,
            request @ Request::Show { .. } => self.show(caller, request).await,
            request @ Request::Tombstone { .. } => self.tombstone_request(caller, request).await,
            Request::Resume { operation } => self.resume(caller, &operation).await,
            request @ Request::Replay { .. } => self.replay_request(caller, request).await,
            request @ Request::Recompute { .. } => self.recompute_request(caller, request).await,
            request @ Request::Comparisons { .. } => self.comparisons(caller, request).await,
            Request::Crawl {
                allow,
                url,
                limit,
                pause,
            } => {
                self.crawl(caller, allow, url, limit, pause.unwrap_or(2))
                    .await
            }
            request @ (Request::ForecastIssue { .. }
            | Request::ForecastResolve { .. }
            | Request::ForecastReport) => self.forecast(request, caller).await.map(data),
            request @ (Request::AnalysisCatalog
            | Request::AnalysisRun { .. }
            | Request::AnalysisPanel { .. }
            | Request::Gaps { .. }
            | Request::AnalysisWhy { .. }
            | Request::Brief { .. }) => self.analysis(caller, request).await,
            Request::Follow { .. } => Err(Error::bad_request(
                "follow streams; use the API's follow stream",
            )),
            request @ Request::Stage { .. } => self.stage_request(caller, request).await,
            Request::StageList { active } => self.stage_list(caller, active.unwrap_or(false)).await,
            Request::StageShow { operation } => self.stage_show(caller, &operation).await,
            request @ (Request::Same { .. }
            | Request::Distinct { .. }
            | Request::WithdrawDecision { .. }) => {
                self.decide_pair(request, caller).await.map(data)
            }
            request @ (Request::PrivacyRules { .. }
            | Request::PrivacyRule { .. }
            | Request::PrivacyEnd { .. }
            | Request::PrivacyClass { .. }
            | Request::Unlock { .. }
            | Request::Lock
            | Request::PrivacyVerify) => self.privacy(request, caller).await,
            request @ (Request::LibraryAdd { .. }
            | Request::LibraryReleaseCopy { .. }
            | Request::LibraryItem { .. }
            | Request::LibraryCurate { .. }
            | Request::LibraryCollection { .. }
            | Request::LibraryRank { .. }
            | Request::LibraryOpen { .. }
            | Request::LibraryViewed { .. }
            | Request::LibraryPreview { .. }
            | Request::LibraryImport { .. }) => self.library(request, caller).await.map(data),
        }
    }

    /// The media library's commands (`crate::library`). Reads see only what
    /// the caller may, through the same visibility as every other read.
    async fn library(&self, request: Request, caller: &Caller) -> Result<Value> {
        if caller.actor != "operator"
            && let Request::LibraryAdd { path, .. } | Request::LibraryImport { path } = &request
        {
            let items = crate::stage::items(std::slice::from_ref(path), &[])?;
            let config = self.source_config.clone();
            let host = self.host.clone();
            tokio::task::spawn_blocking(move || {
                crate::stage::within_roots(&items, &config.agent_stage_roots(&host)?)
            })
            .await??;
        }
        let mut conn = self.acquire(caller).await?;
        crate::library::dispatch(
            &mut conn,
            self.writer.as_ref(),
            &self.blobs,
            &self.host,
            &self.library_roots,
            &self.library_cache,
            sinex_model::time_settings::TimeSettings::from_parts(self.zone.clone(), self.day_start),
            request,
            caller.actor,
        )
        .await
    }

    /// Return the last discovery plan or inspect input metadata again.
    async fn sources_discover(&self, last_plan: bool) -> Result<Reply> {
        if last_plan {
            let plan = self.source_status.lock().unwrap().discovery.clone();
            return Ok(Reply::Ok {
                result: json!({"inputs": plan.as_deref()}),
            });
        }
        let context = self.source_config.context(&self.host);
        let (inputs, unimplemented) = tokio::task::spawn_blocking(move || {
            sinex_sources::discovery::status(&context)
                .map(|inputs| (inputs, sinex_sources::unimplemented::census(&context)))
        })
        .await?
        .map_err(Error::internal)?;
        Ok(Reply::Ok {
            result: json!({"inputs": inputs, "unimplemented": unimplemented}),
        })
    }
}
