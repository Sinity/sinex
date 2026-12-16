//! The commit-log reader for read models: one task that reads committed events
//! in commit order and feeds every read-model maintainer
//! (never database triggers). Each maintainer updates its tables and its
//! position (`core.consumer_positions`) in one transaction, so a restart
//! resumes exactly where it stopped: nothing is skipped, and nothing is applied
//! twice.
//!
//! Eligible read models share a page from their lowest position; models past
//! that page read their own in the same round. A model waiting to retry keeps
//! its position without choosing the other readers' page.
//! Per-event derivations are run by the derivation runner (`derive.rs`).
use crate::{Error, Result};
use futures::future::BoxFuture;
use sinex_store::commit_log::{self, Committed};
#[cfg(test)]
use sqlx::Connection;
use sqlx::PgConnection;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// Immediately available commits per maintenance batch. The commit reader's
/// payload byte budget also applies; an oversized first event travels alone.
const PAGE: i64 = 10_000;
/// How long a failed model waits before it is offered the same events again.
const RETRY: Duration = Duration::from_secs(1);

pub(crate) struct Reader {
    conn: PgConnection,
    models: Vec<Model>,
    report_timings: bool,
}

struct Model {
    model: Box<dyn ReadModel>,
    position: i64,
    retry_at: Option<Instant>,
}

impl Model {
    fn eligible(&self, now: Instant) -> bool {
        self.retry_at.is_none_or(|retry| retry <= now)
    }
}

impl Reader {
    /// Prepare any restored positions before callers can use them to decide a
    /// query is complete. A missing vector position requires a rebuild from
    /// stored events.
    pub(crate) async fn open(
        mut conn: PgConnection,
        read_models: Vec<Box<dyn ReadModel>>,
    ) -> Result<Self> {
        let mut models = Vec::with_capacity(read_models.len());
        for model in read_models {
            model.initialize(&mut conn).await?;
            let position = commit_log::consumer_position(&mut conn, model.name()).await?;
            models.push(Model {
                model,
                position,
                retry_at: None,
            });
        }
        Ok(Self {
            conn,
            models,
            report_timings: false,
        })
    }

    /// Print each applied page's read and apply times as one JSON line on
    /// standard error, for `cargo xtask bench`.
    pub(crate) fn reporting_timings(mut self, report: bool) -> Self {
        self.report_timings = report;
        self
    }

    /// Run until `stop` is set. The writer signals `commits` after each batch.
    /// `completed` wakes standing reads after a model saves its progress.
    pub(crate) async fn run(
        self,
        commits: watch::Receiver<u64>,
        completed: watch::Sender<()>,
        stop: watch::Receiver<bool>,
    ) -> Result<()> {
        self.run_pages(commits, completed, stop, PAGE).await
    }

    async fn run_pages(
        self,
        mut commits: watch::Receiver<u64>,
        completed: watch::Sender<()>,
        mut stop: watch::Receiver<bool>,
        page_size: i64,
    ) -> Result<()> {
        let Self {
            mut conn,
            mut models,
            report_timings: measure,
        } = self;
        if models.is_empty() {
            let _disconnected = stop.wait_for(|s| *s).await;
            return Ok(());
        }
        loop {
            if *stop.borrow() {
                return Ok(());
            }
            commits.borrow_and_update();
            // Use the same eligibility for choosing the cursor, fetching payloads,
            // and applying the page. Reconsider due retries on the next round.
            let now = Instant::now();
            // A round serves every eligible model once: a page from the lowest
            // position, then, for models already past that page, a page from
            // theirs, so a model rebuilding from the beginning never holds
            // back the ones at the head.
            let mut pending: Vec<usize> = (0..models.len())
                .filter(|i| models[*i].eligible(now))
                .collect();
            let mut read_any = false;
            let mut progressed = false;
            while let Some(from) = pending.iter().map(|i| models[*i].position).min() {
                let read_started = std::time::Instant::now();
                let page = commit_log::after_in_one_snapshot(
                    &mut conn,
                    from,
                    page_size,
                    sinex_store::PAGE_BYTES,
                    |seq, kind| {
                        pending.iter().any(|i| {
                            let state = &models[*i];
                            seq > state.position && state.model.wants(kind)
                        })
                    },
                )
                .await?;
                let Some(up_to) = page.up_to else {
                    break;
                };
                read_any = true;
                let read_time = read_started.elapsed();
                let mut served = Vec::new();
                for &i in &pending {
                    let Model {
                        model,
                        position,
                        retry_at,
                    } = &mut models[i];
                    if *position >= up_to {
                        continue;
                    }
                    served.push(i);
                    let start = page
                        .events
                        .partition_point(|e| e.row.commit_seq <= *position);
                    let events = &page.events[start..];
                    let started = std::time::Instant::now();
                    match apply_page(&mut conn, model.as_ref(), events, *position, up_to).await {
                        Ok(()) => {
                            if measure {
                                let apply_time = started.elapsed();
                                let count = events
                                    .iter()
                                    .filter(|e| model.wants(&e.row.event_type))
                                    .count();
                                eprintln!(
                                    "{}",
                                    serde_json::json!({"search_batch": {
                                        "consumer": model.name(), "events": count,
                                        "from": *position, "up_to": up_to,
                                        "timings_ms": {
                                            "read": read_time.as_secs_f64() * 1000.0,
                                            "apply": apply_time.as_secs_f64() * 1000.0,
                                        }
                                    }})
                                );
                            }
                            *position = up_to;
                            *retry_at = None;
                            progressed = true;
                        }
                        Err(error) => {
                            eprintln!(
                                "sinexd: {} failed after commit position {}: {error}",
                                model.name(),
                                *position
                            );
                            *retry_at = Some(Instant::now() + RETRY);
                        }
                    }
                }
                pending.retain(|i| !served.contains(i));
            }
            if progressed {
                completed.send_replace(());
            }
            if !read_any {
                let retry = models
                    .iter()
                    .filter_map(|model| model.retry_at)
                    .filter(|retry| *retry > now)
                    .min();
                tokio::select! {
                    _ = commits.changed() => {}
                    _ = stop.changed() => {}
                    _ = async {
                        if let Some(retry) = retry {
                            tokio::time::sleep_until(retry).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {}
                }
            }
        }
    }
}

async fn apply_page(
    conn: &mut PgConnection,
    model: &dyn ReadModel,
    events: &[Committed],
    after: i64,
    up_to: i64,
) -> Result<()> {
    let mut tx = sinex_store::read_models::begin_page(conn).await?;
    model.apply(events, after, up_to, &mut tx).await?;
    commit_log::set_consumer_position(&mut tx, model.name(), up_to).await?;
    tx.commit().await.map_err(Error::from)
}

/// A table kept only to make reads fast, maintained from committed events:
/// never by database triggers.
pub(crate) trait ReadModel: Send + Sync {
    fn name(&self) -> &'static str;
    /// Whether to fetch this kind's payload for the shared page.
    fn wants(&self, event_type: &str) -> bool;
    /// Before the first position is read: build from stored events, or start
    /// again when the model's rows are gone.
    fn initialize<'a>(&'a self, _: &'a mut PgConnection) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Apply the positions `(after, up_to]` inside `tx`: `events` are those
    /// of them whose kinds some model wants. The shared page may contain
    /// other models' event kinds.
    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        after: i64,
        up_to: i64,
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>>;
}

/// Every read model, in one list.
pub(crate) fn read_models() -> Vec<Box<dyn ReadModel>> {
    vec![
        Box::new(SearchText),
        Box::new(EmbeddingVectors),
        Box::new(CoverageHours),
    ]
}

/// The readings of each source per hour of event time, counted in SQL from
/// the positions themselves: no payload is read for it.
struct CoverageHours;

impl ReadModel for CoverageHours {
    fn name(&self) -> &'static str {
        sinex_store::coverage::CONSUMER
    }

    fn wants(&self, _: &str) -> bool {
        false
    }

    fn apply<'a>(
        &'a self,
        _: &'a [Committed],
        after: i64,
        up_to: i64,
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sinex_store::coverage::apply(tx, after, up_to)
                .await
                .map_err(Error::from)
        })
    }
}

/// The text index of events whose kind is searchable.
struct SearchText;

impl ReadModel for SearchText {
    fn name(&self) -> &'static str {
        sinex_store::read_models::SEARCH_TEXT
    }

    fn wants(&self, event_type: &str) -> bool {
        sinex_model::event_types::find(event_type).is_none_or(|kind| kind.search_fields.is_some())
    }

    fn initialize<'a>(&'a self, conn: &'a mut PgConnection) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if sinex_store::read_models::recover_unsupported_restore(conn).await? {
                eprintln!(
                    "sinexd: this database has no query cursor key, so it was restored without \
                     `admin restore-database`; the search index is rebuilt from the beginning"
                );
            }
            Ok(())
        })
    }

    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        _: i64,
        _: i64,
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sinex_store::read_models::set_search_memory_budget(tx).await?;
            sinex_store::read_models::apply_search_text(tx, events)
                .await
                .map_err(Error::from)
        })
    }
}

/// Vector read model and per-space pgvector indexes over stored embeddings.
struct EmbeddingVectors;
impl ReadModel for EmbeddingVectors {
    fn name(&self) -> &'static str {
        sinex_store::vectors::CONSUMER
    }
    fn wants(&self, kind: &str) -> bool {
        kind == "text.embedding"
    }
    fn initialize<'a>(&'a self, conn: &'a mut PgConnection) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sinex_store::vectors::initialize(conn)
                .await
                .map_err(Error::from)
        })
    }
    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        _: i64,
        _: i64,
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sinex_store::vectors::apply(tx, events)
                .await
                .map_err(Error::from)
        })
    }
}

#[cfg(test)]
mod tests;
