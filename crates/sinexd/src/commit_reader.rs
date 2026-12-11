//! The commit-log reader for read models: one task that reads committed events
//! in commit order (event positions and `core.commit_log`) and feeds every read-model maintainer
//! (never database triggers). Each maintainer updates its tables and its
//! position (`core.consumer_positions`) in one transaction, so a restart
//! resumes exactly where it stopped: nothing is skipped, and nothing is applied
//! twice.
//!
//! Eligible consumers share a page from their lowest position. A consumer
//! waiting to retry keeps its position without choosing the other readers' page.
//! Per-event derivations are run by the derivation runner (`derive.rs`).
use crate::{Error, Result};
use futures::future::BoxFuture;
use sinex_store::commit_log::{self, Committed};
use sqlx::{Connection, PgConnection};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// Immediately available commits per maintenance batch. The commit reader's
/// payload byte budget also applies; an oversized first event travels alone.
const PAGE: i64 = 10_000;
/// How long a failed consumer waits before it is offered the same events again.
const RETRY: Duration = Duration::from_secs(1);

/// Something fed committed events in commit order.
pub(crate) trait Consumer: Send + Sync {
    fn name(&self) -> &str;

    /// Whether the consumer reads events of this type. Events it does not
    /// read still advance its position.
    fn wants(&self, event_type: &str) -> bool;

    /// The saved position: the last commit position already handled.
    fn position<'a>(&'a self, conn: &'a mut PgConnection) -> BoxFuture<'a, Result<i64>>;

    /// Handle `events` (those it wants, in commit order) and commit `up_to` as
    /// the new position in the same transaction as the effect.
    fn handle<'a>(
        &'a mut self,
        events: &'a [Committed],
        up_to: i64,
        conn: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>>;
}

/// Run the reader until `stop` is set. `commits` changes whenever the writer
/// commits a batch. `completed` wakes readers after a consumer saves its progress.
pub(crate) async fn run(
    conn: PgConnection,
    consumers: Vec<Box<dyn Consumer>>,
    commits: watch::Receiver<u64>,
    completed: watch::Sender<()>,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    run_pages(conn, consumers, commits, completed, stop, PAGE).await
}

struct Reader {
    consumer: Box<dyn Consumer>,
    position: i64,
    retry_at: Option<Instant>,
}

impl Reader {
    fn eligible(&self, now: Instant) -> bool {
        self.retry_at.is_none_or(|retry| retry <= now)
    }
}

async fn run_pages(
    mut conn: PgConnection,
    consumers: Vec<Box<dyn Consumer>>,
    mut commits: watch::Receiver<u64>,
    completed: watch::Sender<()>,
    mut stop: watch::Receiver<bool>,
    page_size: i64,
) -> Result<()> {
    if consumers.is_empty() {
        let _ = stop.wait_for(|s| *s).await;
        return Ok(());
    }
    let measure = std::env::var_os("SINEX_BENCH_TIMINGS").is_some();
    let mut readers = Vec::with_capacity(consumers.len());
    for consumer in consumers {
        let position = consumer.position(&mut conn).await?;
        readers.push(Reader {
            consumer,
            position,
            retry_at: None,
        });
    }
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        commits.borrow_and_update();
        // Use the same eligibility for choosing the cursor, fetching payloads,
        // and applying the page. Reconsider due retries on the next page.
        let now = Instant::now();
        let from = readers
            .iter()
            .filter(|reader| reader.eligible(now))
            .map(|reader| reader.position)
            .min();
        let read_started = std::time::Instant::now();
        let page = if let Some(from) = from {
            commit_log::after_in_one_snapshot(
                &mut conn,
                from,
                page_size,
                sinex_store::PAGE_BYTES,
                |seq, kind| {
                    readers.iter().any(|reader| {
                        reader.eligible(now) && seq > reader.position && reader.consumer.wants(kind)
                    })
                },
            )
            .await?
        } else {
            commit_log::Page::default()
        };
        let Some(up_to) = page.up_to else {
            let retry = readers
                .iter()
                .filter_map(|reader| reader.retry_at)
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
            continue;
        };
        let read_time = read_started.elapsed();
        let mut progressed = false;
        for reader in &mut readers {
            if !reader.eligible(now) || reader.position >= up_to {
                continue;
            }
            let Reader {
                consumer,
                position,
                retry_at,
            } = reader;
            let mine: Vec<Committed> = page
                .events
                .iter()
                .filter(|e| e.row.commit_seq > *position && consumer.wants(&e.row.event_type))
                .cloned()
                .collect();
            let started = std::time::Instant::now();
            match consumer.handle(&mine, up_to, &mut conn).await {
                Ok(()) => {
                    if measure {
                        eprintln!(
                            "{}",
                            serde_json::json!({"search_batch": {
                                "consumer": consumer.name(), "events": mine.len(),
                                "from": *position, "up_to": up_to,
                                "timings_ms": {
                                    "read": read_time.as_secs_f64() * 1000.0,
                                    "apply": started.elapsed().as_secs_f64() * 1000.0,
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
                        consumer.name(),
                        *position
                    );
                    *retry_at = Some(Instant::now() + RETRY);
                }
            }
        }
        if progressed {
            completed.send_replace(());
        }
    }
}

/// A table kept only to make reads fast, maintained from committed events:
/// never by database triggers.
pub(crate) trait ReadModel: Send + Sync {
    fn name(&self) -> &'static str;
    fn wants(&self, event_type: &str) -> bool;
    /// Before the first position is read: build from stored events ahead of
    /// a possibly pruned log, or start again when the model's rows are gone.
    fn initialize<'a>(&'a self, _: &'a mut PgConnection) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Apply `events` inside the open transaction `tx`.
    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>>;
    /// The saved position.
    fn position<'a>(&'a self, conn: &'a mut PgConnection) -> BoxFuture<'a, Result<i64>> {
        Box::pin(async move {
            commit_log::consumer_position(conn, self.name())
                .await
                .map_err(Error::from)
        })
    }
    /// Save the position inside the transaction that applied up to it.
    fn save_position<'a>(
        &'a self,
        tx: &'a mut PgConnection,
        up_to: i64,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            commit_log::set_consumer_position(tx, self.name(), up_to)
                .await
                .map_err(Error::from)
        })
    }
}

/// Every read model, in one list.
pub(crate) fn read_models() -> Vec<Box<dyn ReadModel>> {
    vec![Box::new(SearchText), Box::new(EmbeddingVectors)]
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

    fn apply<'a>(
        &'a self,
        events: &'a [Committed],
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sinex_store::read_models::set_search_memory_budget(tx).await?;
            sinex_store::read_models::apply_search_text(tx, events)
                .await
                .map_err(Error::from)
        })
    }

    fn initialize<'a>(&'a self, conn: &'a mut PgConnection) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sinex_store::read_models::start_empty_search_from_the_beginning(conn)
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
        tx: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sinex_store::vectors::apply(tx, events)
                .await
                .map_err(Error::from)
        })
    }
}

/// A read model fed by the reader: its tables and its position change in one
/// transaction.
pub(crate) struct ReadModelRunner(pub Box<dyn ReadModel>);

impl Consumer for ReadModelRunner {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn wants(&self, event_type: &str) -> bool {
        self.0.wants(event_type)
    }

    fn position<'a>(&'a self, conn: &'a mut PgConnection) -> BoxFuture<'a, Result<i64>> {
        Box::pin(async move {
            self.0.initialize(conn).await?;
            self.0.position(conn).await
        })
    }

    fn handle<'a>(
        &'a mut self,
        events: &'a [Committed],
        up_to: i64,
        conn: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut tx = conn.begin().await?;
            // Roll back a page blocked on a model's lock so the reader can
            // offer the remaining models their next page.
            sqlx::query("SET LOCAL lock_timeout = '1s'")
                .execute(&mut *tx)
                .await?;
            self.0.apply(events, &mut tx).await?;
            self.0.save_position(&mut tx, up_to).await?;
            tx.commit().await.map_err(Error::from)
        })
    }
}

#[cfg(test)]
mod tests;
