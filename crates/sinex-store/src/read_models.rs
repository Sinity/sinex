//! Tables kept only to make reads fast, rebuildable, maintained by their
//! consumers through the commit-log reader, never by database triggers.
//!
//! Search keeps one normalized copy of a reading's text in `core.search_text`,
//! in numbered pieces when long; word, phrase and prefix queries use the word
//! index and trigram kinds share the column through a partial trigram index.
//! Search and embedding consumers keep a rebuild generation in `core.counters`
//! under their consumer name, advanced when an empty index with saved progress
//! is reset or the vector index is replaced. A tombstone batch takes the
//! search and embedding locks without waiting. The search worker maintains
//! the word and trigram indexes and its checkpoint in one transaction; its
//! foreground GIN cleanup uses the session's maintenance memory, capped at
//! 512 MiB, only for that transaction.
use crate::Result;
use crate::commit_log::Committed;
use sinex_model::kinds::Search;
use sinex_model::search_text;
use sqlx::{Connection, PgConnection, Postgres, Transaction};

/// The search read model's consumer name.
pub const SEARCH_TEXT: &str = "read.search_text";

// Distinct from the database writer's advisory lock. Index maintenance
// does not need this lock because it cannot reinsert a deleted event.
const SEARCH_UPDATE_LOCK: i64 = 0x7369_6e65_7853_5243;

/// Open the transaction for a read-model page. Give each lock acquisition
/// one second so a blocked model returns control to the shared reader.
pub async fn begin_page(conn: &mut PgConnection) -> Result<Transaction<'_, Postgres>> {
    let mut tx = conn.begin().await?;
    sqlx::query_scalar!("SELECT set_config('lock_timeout', '1s', true)")
        .fetch_one(&mut *tx)
        .await?;
    Ok(tx)
}

/// Reserve the indexes whose readers could restore deleted data. A busy
/// index never makes the writer wait. The caller rolls back on false;
/// PostgreSQL aborts the transaction if the vector table lock is busy.
pub(crate) async fn try_lock_for_tombstone(conn: &mut PgConnection) -> Result<bool> {
    if !sqlx::query_scalar!(
        r#"SELECT pg_try_advisory_xact_lock($1) AS "locked!""#,
        SEARCH_UPDATE_LOCK,
    )
    .fetch_one(&mut *conn)
    .await?
    {
        return Ok(false);
    }
    match sqlx::query("LOCK TABLE core.embedding_vectors IN SHARE ROW EXCLUSIVE MODE NOWAIT")
        .execute(conn)
        .await
    {
        Ok(_) => Ok(true),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// A consumer can reach the same position again after a rebuild. Version
/// each replacement atomically with its rows, separately from normal progress.
#[derive(Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ReadModelPosition {
    through: i64,
    generation: i64,
}

/// The commit position through which every read model a query uses has taken
/// in commits: the search read model for words, text and ranking, the vector
/// read model for similarity. Watches and follow reads both wait for it; a
/// query using no read model is never held back (`i64::MAX`).
pub async fn caught_up_through(
    conn: &mut PgConnection,
    reads: &sinex_query::ReadDependencies,
) -> Result<i64> {
    use crate::commit_log::consumer_position;
    let mut through = i64::MAX;
    if reads.search_text {
        through = through.min(consumer_position(conn, SEARCH_TEXT).await?);
    }
    if !reads.embeddings.is_empty() {
        through = through.min(consumer_position(conn, crate::vectors::CONSUMER).await?);
    }
    Ok(through)
}

pub(crate) async fn begin_rebuild(conn: &mut PgConnection, consumer: &str) -> Result<()> {
    sqlx::query!(
        "INSERT INTO core.counters AS c (name,value) VALUES ($1,1)
        ON CONFLICT (name) DO UPDATE SET value=c.value+1",
        consumer
    )
    .execute(conn)
    .await?;
    Ok(())
}

pub(crate) async fn read_model_position(
    conn: &mut PgConnection,
    consumer: &str,
    cut: i64,
) -> Result<ReadModelPosition> {
    let generation = sqlx::query_scalar!("SELECT value FROM core.counters WHERE name=$1", consumer)
        .fetch_optional(&mut *conn)
        .await?
        .unwrap_or(0);
    // A restore rewinds the search position with the rows it leaves out
    // (`rewind_search`), so a position is never ahead of the rows it covers.
    let through = crate::commit_log::consumer_position(conn, consumer)
        .await?
        .min(cut);
    Ok(ReadModelPosition {
        through,
        generation,
    })
}

/// Backups leave the search rows out and keep the position. A restore calls
/// this once, so the search reader indexes the restored events from the
/// beginning under a new generation that invalidates earlier search cursors.
/// A dump from before the shared position table keeps the position in
/// `core.search_position`, which a later upgrade copies forward; it is
/// rewound too.
pub async fn rewind_search(conn: &mut PgConnection) -> Result<()> {
    let mut tx = conn.begin().await?;
    rewind_search_in(&mut tx).await?;
    tx.commit().await?;
    Ok(())
}

async fn rewind_search_in(conn: &mut PgConnection) -> Result<()> {
    begin_rebuild(conn, SEARCH_TEXT).await?;
    crate::commit_log::rewind_consumer_position(conn, SEARCH_TEXT, 0).await?;
    sqlx::query(
        "DO $$ BEGIN
           IF to_regclass('core.search_position') IS NOT NULL THEN
             UPDATE core.search_position SET commit_seq = 0;
           END IF;
         END $$",
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Backups leave out the query cursor key's row as well as the search rows,
/// and `admin restore-database` writes a new key. A database restored any
/// other way therefore starts without a key: rewind the search index and
/// write the key, together. Returns whether it did.
pub async fn recover_unsupported_restore(conn: &mut PgConnection) -> Result<bool> {
    let mut tx = conn.begin().await?;
    let keyed =
        sqlx::query_scalar!(r#"SELECT EXISTS(SELECT 1 FROM core.query_cursor_key) AS "keyed!""#)
            .fetch_one(&mut *tx)
            .await?;
    if keyed {
        return Ok(false);
    }
    rewind_search_in(&mut tx).await?;
    sinex_schema::renew_query_cursor_key(&mut tx).await?;
    tx.commit().await?;
    Ok(true)
}

/// Give the search worker's open transaction the session maintenance budget,
/// capped at 512 MiB per foreground GIN cleanup. Commit or rollback restores the
/// original work_mem. Call only inside the search consumer's transaction.
pub async fn set_search_memory_budget(conn: &mut PgConnection) -> Result<()> {
    // Foreground pending-list cleanup uses work_mem, not maintenance_work_mem.
    sqlx::query_scalar!(
        "SELECT set_config('work_mem',
         LEAST(pg_size_bytes(current_setting('maintenance_work_mem')),536870912)::text || 'B',true)"
    )
    .fetch_one(conn)
    .await?;
    Ok(())
}

/// Index committed events' payload text in `core.search_text`, inside the
/// caller's transaction. The commit-log reader calls this with the events of
/// one maintenance batch and saves its position in the same transaction.
///
/// Sealed events are not indexed: their sensitive fields are encrypted and
/// their text must not reach the index in the clear.
pub async fn apply_search_text(conn: &mut PgConnection, events: &[Committed]) -> Result<()> {
    let mut ids = Vec::with_capacity(events.len());
    let mut parts = Vec::with_capacity(events.len());
    let mut texts = Vec::with_capacity(events.len());
    let mut trigrams = Vec::with_capacity(events.len());
    for event in events.iter().filter(|event| event.row.class != "sealed") {
        let Some(fields) = search_text::fields(&event.row.event_type, event.search) else {
            continue;
        };
        let text = search_text::text(&event.row.payload, fields.fields);
        for (part, piece) in search_text::pieces(&text).enumerate() {
            ids.push(event.row.id);
            parts.push(part as i32);
            texts.push(piece.to_owned());
            trigrams.push(fields.mode == Search::WordsAndTrigram);
        }
    }
    if ids.is_empty() {
        return Ok(());
    }
    // Serialize with tombstoning so a delayed page cannot restore removed text.
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(SEARCH_UPDATE_LOCK)
        .execute(&mut *conn)
        .await?;
    sqlx::query!(
        r#"INSERT INTO core.search_text AS stored (event_id, part, text, trigram)
           SELECT input.event_id, input.part, input.text, input.trigram
           FROM unnest($1::uuid[], $2::integer[], $3::text[], $4::boolean[])
             AS input(event_id, part, text, trigram)
           WHERE NOT EXISTS (
               SELECT 1 FROM core.event_tombstones t WHERE t.event_id = input.event_id
           )
           ON CONFLICT (event_id, part) DO UPDATE
             SET text = EXCLUDED.text, trigram = EXCLUDED.trigram
             WHERE (stored.text, stored.trigram) IS DISTINCT FROM (EXCLUDED.text, EXCLUDED.trigram)"#,
        &ids,
        &parts,
        &texts,
        &trigrams,
    )
    .execute(conn)
    .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
