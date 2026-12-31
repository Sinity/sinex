//! Read-only SQL, a page at a time. The first call opens a database cursor
//! over the statement and answers its first page; while rows remain, the
//! connection holding the cursor is kept under a random continuation token
//! that the next call presents. The daemon's memory for a statement is one
//! page, however many rows it selects, and every row stays reachable.
use super::*;
use crate::{Error, Result};
use sinex_store::query::read_sql;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A cursor nobody has read for this long is closed; its reader reruns the
/// statement. The server closes it too after ten idle minutes.
const IDLE: Duration = Duration::from_secs(5 * 60);

/// Open statements awaiting their next page, by continuation token.
#[derive(Clone)]
pub(crate) struct SqlCursors {
    open: Arc<tokio::sync::Mutex<HashMap<String, Idle>>>,
    idle: Duration,
}

impl Default for SqlCursors {
    fn default() -> Self {
        Self {
            open: Default::default(),
            idle: IDLE,
        }
    }
}

struct Idle {
    held: Held,
    expires: Instant,
    timer: tokio::task::JoinHandle<()>,
}

impl SqlCursors {
    async fn publish(&self, held: Held) -> String {
        let mut open = self.open.lock().await;
        let token = token();
        let expires = Instant::now() + self.idle;
        let cursors = Arc::downgrade(&self.open);
        let key = token.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep_until(expires.into()).await;
            if let Some(cursors) = cursors.upgrade() {
                cursors.lock().await.remove(&key);
            }
        });
        open.insert(
            token.clone(),
            Idle {
                held,
                expires,
                timer,
            },
        );
        token
    }

    #[cfg(test)]
    pub(crate) fn with_idle(idle: Duration) -> Self {
        Self {
            idle,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) async fn len(&self) -> usize {
        self.open.lock().await.len()
    }
}

/// The connection holding an open cursor, and who may read it.
struct Held {
    conn: crate::request_deadline::ReadConnection,
    statement: String,
    caller: (&'static str, String),
}

impl Api {
    pub(super) async fn sql(
        &self,
        caller: &Caller,
        statement: String,
        page_size: Option<u64>,
        cursor: Option<String>,
    ) -> Result<sinex_protocol::sql::SqlReply> {
        let rows = page_size.unwrap_or(read_sql::DEFAULT_ROWS);
        let mut held = match cursor {
            Some(token) => self.take_cursor(caller, &statement, &token).await?,
            None => {
                // The cursor lives in the connection's transaction, so a
                // statement that spans pages keeps its own connection, outside
                // the pool, until its last page.
                let mut conn = self.acquire(caller).await?.detach();
                read_sql::begin(&mut conn, &statement).await?;
                Held {
                    conn,
                    statement,
                    caller: (caller.actor, caller.grants.clone()),
                }
            }
        };
        let read = async {
            held.conn.prepare().await?;
            sinex_store::query::local_request_deadline(&mut held.conn).await?;
            let mut page = read_sql::fetch(&mut held.conn, rows).await?;
            if caller.holds("sealed") {
                self.unseal_values(page.rows.iter_mut()).await?;
            }
            Ok::<_, Error>(page)
        }
        .await;
        let page = match read {
            Ok(page) => page,
            Err(e) => {
                return Err(match read_sql::end(&mut held.conn).await {
                    Ok(()) => e,
                    Err(end) => e.with_note(format!("closing the SQL cursor failed: {end}")),
                });
            }
        };
        let count = page.rows.len();
        let next = if page.done {
            read_sql::end(&mut held.conn).await?;
            None
        } else {
            Some(self.sql_cursors.publish(held).await)
        };
        Ok(sinex_protocol::sql::SqlReply {
            rows: page.rows,
            count,
            page: sinex_model::query_reply::QueryPageInfo {
                size: rows,
                cursor: next,
            },
        })
    }

    /// The held cursor for `token`, if it is still open and belongs to this
    /// caller and statement. Enforce expiry even before the timer runs.
    async fn take_cursor(&self, caller: &Caller, statement: &str, token: &str) -> Result<Held> {
        let mut open = self.sql_cursors.open.lock().await;
        if let Some(entry) = open.get(token)
            && entry.expires > Instant::now()
            && (entry.held.caller.0 != caller.actor
                || entry.held.caller.1 != caller.grants
                || entry.held.statement != statement)
        {
            return Err(Error::refused(
                "this SQL cursor belongs to another statement or caller",
            ));
        }
        let Some(entry) = open.remove(token) else {
            return Err(stale());
        };
        entry.timer.abort();
        if entry.expires <= Instant::now() {
            return Err(stale());
        }
        Ok(entry.held)
    }
}

fn stale() -> Error {
    Error::new(
        command_surface::FailureKind::StaleCursor,
        "this SQL cursor is closed (read to the end, idle for five minutes, or already in use); run the statement again",
    )
}

/// An unguessable continuation token.
fn token() -> String {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).expect("the system random source is available");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
