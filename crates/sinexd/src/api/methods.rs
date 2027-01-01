//! Executing requests: one function per command of the table, shared by every
//! surface. Reads use the read pool; writes go to the writer as batches, so
//! admission stays the only way anything is stored.
use crate::writer::WriterHandle;
use crate::{Error, Result};
use command_surface::Answer;
use serde_json::{Value, json};
use sinex_model::{EventPayload, OperationId, RunId};
use sinex_protocol::{Access, DATA_NOTICE, domain};
use sinex_query::{self as query, Context};
use sinex_store::query::Page;
use sqlx::PgPool;

mod analysis;
mod backup;
pub(crate) use backup::{StartedBackup, abandon_snapshot};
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
    pub changes: Option<(
        tokio::sync::watch::Receiver<u64>,
        tokio::sync::watch::Receiver<()>,
    )>,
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

impl Caller {
    /// Whether the caller may read values of the class named `grant`.
    pub(crate) fn holds(&self, grant: &str) -> bool {
        self.grants.split(',').any(|held| held == grant)
    }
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
        Some(seconds) => jiff::SignedDuration::try_from_secs_f64(seconds)
            .and_then(|duration| anchor.checked_sub(duration))
            .map_err(|error| refused().with_note(error)),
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
        time::OffsetDateTime::from_unix_timestamp_nanos(at.as_nanosecond()).map_err(|error| {
            Error::bad_value(format!(
                "{name} {text}: outside the supported range: {error}"
            ))
        })?,
    ))
}

/// A result carrying captured text, with the data notice first.
fn data(result: Value) -> Answer<Value> {
    Answer::ok(result).with_note(DATA_NOTICE)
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

    pub(crate) fn public_context(&self) -> Result<crate::public_context::Provider> {
        crate::public_context::Provider::new(
            self.context().clock()?.day.wire(),
            self.host.clone(),
            self.source_config.signals.as_ref(),
        )
    }

    pub(crate) fn context_at(&self, at: sinex_model::Timestamp) -> Result<Context> {
        let now = jiff::Timestamp::from_nanosecond(at.unix_ns())?;
        Ok(Context::new(now, self.zone.clone(), self.day_start))
    }

    pub(crate) fn context(&self) -> Context {
        Context::new(jiff::Timestamp::now(), self.zone.clone(), self.day_start)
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

    fn capture_failures(&self) -> Vec<crate::binding_runner::CaptureFailure> {
        // Discovery runs every minute. Allow a missed refresh and some jitter.
        self.source_status
            .lock()
            .unwrap()
            .capture
            .values()
            .filter(|(at, _)| at.elapsed() < std::time::Duration::from_secs(150))
            .flat_map(|(_, failures)| failures.iter())
            .filter(|failure| {
                !self
                    .source_config
                    .exclude
                    .get(failure.source)
                    .is_some_and(Option::is_some)
            })
            .cloned()
            .collect()
    }

    fn apply_capture_failures(
        failures: &[crate::binding_runner::CaptureFailure],
        inputs: &mut [sinex_source_core::discovery::DiscoveredInput],
    ) {
        use sinex_source_core::discovery::{Availability, Cause};
        for input in inputs {
            if input.availability == Availability::ProducerReported
                && let Some(failure) = failures.iter().find(|failure| {
                    input.source == failure.source
                        && input
                            .input
                            .as_ref()
                            .is_some_and(|path| path.ends_with(failure.stream))
                })
            {
                input.availability = Availability::Unavailable(Cause::Failed);
                input.reason = Some(failure.reason.clone());
            }
        }
    }

    /// Return the last discovery plan or inspect input metadata again.
    pub(super) async fn sources_discover(&self, last_plan: bool) -> Result<Value> {
        // A remote capture unit has its own status. It cannot change
        // discovery of a same-named input on this machine.
        let mut failures = self.capture_failures();
        failures.retain(|failure| failure.host.as_deref() == Some(self.host.as_str()));
        if last_plan {
            let mut plan = self.source_status.lock().unwrap().discovery.clone();
            if !failures.is_empty()
                && let Some(inputs) = &mut plan
            {
                Self::apply_capture_failures(&failures, std::sync::Arc::make_mut(inputs));
            }
            return Ok(json!({"inputs": plan.as_deref()}));
        }
        let context = self.source_config.context(&self.host);
        let (mut inputs, unimplemented) = tokio::task::spawn_blocking(move || {
            sinex_sources::discovery::status(&context)
                .map(|inputs| (inputs, sinex_sources::unimplemented::census(&context)))
        })
        .await?
        .map_err(Error::internal)?;
        Self::apply_capture_failures(&failures, &mut inputs);
        Ok(json!({"inputs": inputs, "unimplemented": unimplemented}))
    }
}
