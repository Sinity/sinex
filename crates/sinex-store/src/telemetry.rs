//! What the daemon's telemetry samples read: how far each reader of the
//! commit log is behind, each derivation's waiting work, and each source's
//! counts. One read-only transaction per sample.
use crate::{Result, derivations::Cursor};
use sinex_model::Timestamp;
pub use sinex_model::event_types::telemetry::SinexTelemetry as Sample;
use sqlx::{Connection, PgConnection};
use std::collections::BTreeMap;
use std::time::Duration;

/// Per-event derivations count eligible inputs, not global commit positions.
pub const WAITING_INPUTS: &str = "waiting_inputs";
/// Present as 1 when [`WAITING_INPUTS`] reached [`WAITING_INPUTS_CAP`]: at
/// least that many inputs wait.
pub const WAITING_INPUTS_AT_LEAST: &str = "waiting_inputs_at_least";
/// Counting stops here; a sample's cost stays bounded by it, not by the
/// backlog, while small backlogs stay exact.
pub const WAITING_INPUTS_CAP: i64 = 100_000;

/// Queue observations exist independently of a commit cursor.
pub const DIRTY_KEYS: &str = "dirty_keys";
pub const WAITING_KEYS: &str = "waiting_keys";
/// Whole-history recomputes a derivation owes and has not yet marked.
pub const PENDING_RECOMPUTES: &str = "pending_recomputes";
pub const REFUSED_WORK: &str = "refused_work";
/// The commit position of a keyed derivation's oldest dirty mark. Against the
/// writer's sampled commit positions it dates the mark, which a count of keys
/// cannot: a steady count may be the same keys or ones replaced each pass.
pub const OLDEST_DIRTY: &str = "oldest_dirty_seq";

/// One part's numbers, as a sample records them.
#[derive(Clone, Debug, PartialEq)]
pub struct Reading {
    /// `writer`, `publisher`, `search index`, `derivation` or `source`.
    pub component: &'static str,
    /// The publisher checkpoint, derivation or source, when identified.
    pub name: String,
    pub measures: BTreeMap<String, f64>,
}

fn reading(component: &'static str, name: &str, measures: &[(&str, i64)]) -> Reading {
    Reading {
        component,
        name: name.to_owned(),
        // Counts are far below 2^53, where a JSON number stops being exact.
        measures: measures
            .iter()
            .map(|(k, v)| ((*k).to_owned(), *v as f64))
            .collect(),
    }
}

/// Every part's numbers now.
pub async fn read(
    conn: &mut PgConnection,
    publisher: Option<&str>,
    per_event: &[(&str, &[&str])],
) -> Result<Vec<Reading>> {
    let mut tx = conn.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let head = sqlx::query!(
        r#"SELECT
             (SELECT value FROM core.counters WHERE name = 'commit_seq') AS "commit_seq!",
             (SELECT commit_seq FROM core.consumer_positions WHERE consumer = $1) AS "published?",
             (SELECT count(*) FROM raw.failures WHERE failed_at > now() - interval '1 hour') AS "failures_1h!""#,
        publisher,
    )
    .fetch_one(&mut *tx)
    .await?;
    let search = crate::diagnostics::positions(&mut tx)
        .await?
        .search_position;
    let publisher = publisher.unwrap_or_default();
    let mut out = vec![
        reading(
            "writer",
            "",
            &[
                ("commit_seq", head.commit_seq),
                ("failed_records_1h", head.failures_1h),
            ],
        ),
        match head.published {
            Some(position) => reading(
                "publisher",
                publisher,
                &[
                    ("position", position),
                    ("behind", head.commit_seq - position),
                ],
            ),
            None => reading("publisher", publisher, &[]),
        },
        reading(
            "search index",
            "",
            &[
                ("position", search.unwrap_or(0)),
                ("behind", head.commit_seq - search.unwrap_or(0)),
            ],
        ),
    ];
    // A paused derivation can hold most of the queue. Read that backlog
    // once for the whole sample, including the oldest pending position.
    let derivations = sqlx::query!(
        r#"SELECT d.name AS "name!",
             coalesce(k.dirty, 0) AS "dirty!",
             (SELECT count(*) FROM derivation.waiting w WHERE w.derivation = d.name) AS "waiting!",
             (SELECT count(*) FROM derivation.refusals f WHERE f.derivation = d.name) AS "refused!",
             (SELECT count(*) FROM core.operations o WHERE o.kind = 'derivation_recompute'
                AND o.result IS NULL AND o.scope->>'derivation' = d.name) AS "recomputes!",
             k.oldest_dirty AS "oldest_dirty?",
             coalesce(p.commit_seq, 0) AS "position!", p.after_event
           FROM registry.derivations d
             LEFT JOIN (
               SELECT derivation, count(*) AS dirty, min(first_dirty_seq) AS oldest_dirty
               FROM derivation.dirty GROUP BY derivation
             ) k ON k.derivation = d.name
             LEFT JOIN core.consumer_positions p ON p.consumer = 'derivation/' || d.name
           ORDER BY d.name"#,
    )
    .fetch_all(&mut *tx)
    .await?;
    for d in derivations {
        let mut measures = vec![
            (DIRTY_KEYS, d.dirty),
            (WAITING_KEYS, d.waiting),
            (REFUSED_WORK, d.refused),
            (PENDING_RECOMPUTES, d.recomputes),
        ];
        if let Some(oldest) = d.oldest_dirty {
            measures.push((OLDEST_DIRTY, oldest));
        }
        if let Some((_, kinds)) = per_event.iter().find(|(name, _)| *name == d.name.as_str()) {
            let kinds: Vec<String> = kinds.iter().map(|kind| (*kind).to_owned()).collect();
            let cursor = Cursor {
                seq: d.position,
                after: d.after_event,
            };
            let (waiting, at_least) =
                waiting_inputs(&mut tx, &kinds, cursor, WAITING_INPUTS_CAP).await?;
            measures.push(("position", d.position));
            measures.push((WAITING_INPUTS, waiting));
            if at_least {
                measures.push((WAITING_INPUTS_AT_LEAST, 1));
            }
        }
        out.push(reading("derivation", &d.name, &measures));
    }
    let sources = sqlx::query!(
        r#"SELECT source, events, extract(epoch FROM now() - last_seen)::bigint AS "seconds_since_seen!"
           FROM core.source_counts ORDER BY source"#,
    )
    .fetch_all(&mut *tx)
    .await?;
    for s in sources {
        out.push(reading(
            "source",
            &s.source,
            &[
                ("events", s.events),
                ("seconds_since_seen", s.seconds_since_seen),
            ],
        ));
    }
    tx.rollback().await?;
    Ok(out)
}

/// Inputs of `kinds` waiting after `cursor`, counted up to `cap`, and
/// whether the count reached it and is only a lower bound.
async fn waiting_inputs(
    conn: &mut PgConnection,
    kinds: &[String],
    cursor: Cursor,
    cap: i64,
) -> Result<(i64, bool)> {
    // The kind and position let PostgreSQL skip irrelevant event chunks
    // and use their indexes. A generic plan cannot see these values.
    let waiting = sqlx::query_file_scalar!(
        "src/telemetry/waiting_inputs.sql",
        kinds,
        cursor.seq,
        cap,
        cursor.after
    )
    .persistent(false)
    .fetch_one(&mut *conn)
    .await?;
    Ok((waiting.min(cap), waiting >= cap))
}

/// Stored samples during `window`, oldest first within each component.
pub async fn recent(
    conn: &mut PgConnection,
    event_type: &str,
    window: Duration,
) -> Result<Vec<Sample>> {
    let seconds = window.as_secs_f64();
    let samples = sqlx::query_file_scalar!("src/telemetry/recent.sql", event_type, seconds,)
        .fetch_all(conn)
        .await?;
    Ok(samples.into_iter().map(|sample| sample.0).collect())
}

/// Only committed samples from this host may trigger its disk warnings.
pub async fn filesystems(
    conn: &mut PgConnection,
    host: &str,
    window: Duration,
    seq: i64,
) -> Result<Vec<(sinex_model::EventId, Sample)>> {
    use sinex_model::EventPayload;
    Ok(sqlx::query_file!(
        "src/telemetry/filesystems.sql",
        Sample::EVENT_TYPE,
        host,
        window.as_secs_f64(),
        seq
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|r| (sinex_model::EventId(r.id), r.sample.0))
    .collect())
}

/// This host's stored free-space samples of the last `window`, oldest first:
/// filesystem, time, available bytes.
pub async fn free_space(
    conn: &mut PgConnection,
    host: &str,
    window: Duration,
) -> Result<Vec<(u64, Timestamp, u64)>> {
    use sinex_model::EventPayload;
    let rows = sqlx::query_file!(
        "src/telemetry/free_space.sql",
        Sample::EVENT_TYPE,
        host,
        window.as_secs_f64(),
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let sample = row.sample.0;
            let free = *sample.measures.get("available_bytes")?;
            Some((sample.name.parse().ok()?, sample.sampled_at, free as u64))
        })
        .collect())
}

#[cfg(test)]
mod tests;
