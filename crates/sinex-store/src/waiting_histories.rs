//! The bytes a newly found input already held when it was first seen, kept
//! out of the store until they are accepted. Each waiting history names its
//! binding, how many bytes the input held, and either the cursor from which
//! the binding follows only what is written later or why its format cannot
//! make that cut.
use crate::bindings::Stored;
use crate::{Error, Result};
use serde_json::Value;
use sinex_model::Timestamp;
use sqlx::{Connection, PgConnection};
use std::collections::{BTreeMap, BTreeSet};

/// One waiting history.
#[derive(Clone, Debug, PartialEq)]
pub struct Waiting {
    pub binding: String,
    pub source: String,
    pub input: String,
    pub existing_bytes: i64,
    /// The cursor after the existing bytes; `None` when nothing is read.
    pub follow_from: Option<Value>,
    /// Why the format has no boundary, when `follow_from` is `None`.
    pub reason: Option<String>,
    pub found_at: Timestamp,
}

fn timestamp(value: time::OffsetDateTime) -> Result<Timestamp> {
    Timestamp::from_unix_ns(value.unix_timestamp_nanos()).map_err(|e| Error::Invalid(e.to_string()))
}

/// Record `binding` with the history it held when first seen. A binding that
/// already waits keeps its first record.
pub async fn hold(
    conn: &mut PgConnection,
    binding: &Stored,
    existing_bytes: u64,
    follow_from: std::result::Result<Value, String>,
) -> Result<()> {
    let existing_bytes = i64::try_from(existing_bytes)
        .map_err(|error| Error::Invalid(format!("existing bytes exceed a bigint: {error}")))?;
    let (follow_from, reason) = match follow_from {
        Ok(cursor) => (Some(cursor), None),
        Err(reason) => (None, Some(reason)),
    };
    let mut tx = conn.begin().await?;
    crate::bindings::save(&mut tx, binding).await?;
    sqlx::query!(
        "INSERT INTO raw.waiting_histories (binding, existing_bytes, follow_from, reason)
         VALUES ($1, $2, $3, $4) ON CONFLICT (binding) DO NOTHING",
        binding.binding,
        existing_bytes,
        follow_from,
        reason,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Accept exactly one input that has never been followed. Its saved binding
/// remains, so the next plan starts its normal reader at the beginning.
/// A following reader needs a separate prefix import, never a cursor reset.
pub async fn accept_whole(conn: &mut PgConnection, binding: &str) -> Result<()> {
    let removed = sqlx::query!(
        "DELETE FROM raw.waiting_histories WHERE binding = $1 AND follow_from IS NULL",
        binding
    )
    .execute(conn)
    .await?;
    if removed.rows_affected() != 1 {
        return Err(Error::Invalid(
            "no whole history waiting for this exact binding".into(),
        ));
    }
    Ok(())
}

/// Every waiting history, largest first.
pub async fn all(conn: &mut PgConnection) -> Result<Vec<Waiting>> {
    sqlx::query!(
        "SELECT w.binding, b.source, b.input, w.existing_bytes, w.follow_from, w.reason, w.found_at
         FROM raw.waiting_histories w JOIN raw.bindings b ON b.binding = w.binding
         ORDER BY w.existing_bytes DESC, w.binding"
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|row| {
        Ok(Waiting {
            binding: row.binding,
            source: row.source,
            input: row.input,
            existing_bytes: row.existing_bytes,
            follow_from: row.follow_from,
            reason: row.reason,
            found_at: timestamp(row.found_at)?,
        })
    })
    .collect()
}

/// What decides how a binding seen for the first time starts.
#[derive(Clone, Debug, Default)]
pub struct FirstSight {
    /// Bindings recorded by an earlier read or stage: their accepted scope
    /// resumes, even before their first committed position.
    pub recorded: BTreeSet<String>,
    /// Waiting histories by binding.
    pub waiting: BTreeMap<String, Waiting>,
    /// When Sinex began following each source on `host`: its earliest
    /// recorded binding there.
    pub followed_since: BTreeMap<String, Timestamp>,
}

impl FirstSight {
    pub async fn load(conn: &mut PgConnection, host: &str) -> Result<Self> {
        let recorded = sqlx::query_scalar!("SELECT binding FROM raw.bindings")
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .collect();
        let waiting = all(&mut *conn)
            .await?
            .into_iter()
            .map(|waiting| (waiting.binding.clone(), waiting))
            .collect();
        let followed_since = sqlx::query!(
            r#"SELECT source, min(found_at) AS "found_at!" FROM raw.bindings
               WHERE settings->>'host' = $1 GROUP BY source"#,
            host
        )
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(|row| Ok((row.source, timestamp(row.found_at)?)))
        .collect::<Result<_>>()?;
        Ok(Self {
            recorded,
            waiting,
            followed_since,
        })
    }
}

/// Count matching live readings by input binding. A replay may have a different
/// run, but it still cites the material of the same original input.
pub async fn overlap(
    conn: &mut PgConnection,
    source: &str,
    event_type: &str,
    matches: impl Fn(Timestamp, &Value) -> bool,
) -> Result<BTreeMap<String, u64>> {
    use futures::TryStreamExt;
    let mut counts = BTreeMap::new();
    let mut rows = sqlx::query!(
        r#"SELECT i.binding, e.ts_orig, e.payload
           FROM core.live_equivalence l
           JOIN core.events e ON e.id=l.event_id AND e.source=l.source AND e.event_type=l.event_type
           JOIN raw.materials m ON m.id=e.material_id
           JOIN raw.inputs i ON i.id=m.input_id
           WHERE l.source=$1 AND l.event_type=$2 AND e.record_state='present'
             AND core.class_visible(e.class)"#,
        source,
        event_type,
    )
    .fetch(conn);
    while let Some(row) = rows.try_next().await? {
        if let Some(at) = row.ts_orig
            && matches(Timestamp(at), &row.payload)
        {
            *counts.entry(row.binding).or_default() += 1;
        }
    }
    Ok(counts)
}
