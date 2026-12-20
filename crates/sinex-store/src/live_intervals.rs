//! The live intervals side table (`core.live_intervals`): for every live
//! event of an interval kind that lasts longer than an instant, how far it
//! reaches, so a window read finds the earlier intervals that reach it by
//! index instead of reading the kind's history. An interval reaches to its
//! end, or to the bound its kind declares for an end left unknown. Admission
//! and restore add rows, archiving removes them, each in the transaction
//! that changes liveness. The store computes every end with
//! `core.interval_end` and reads every bound with `core.payload_time`, so
//! the rows a schema upgrade wrote and the rows admission writes agree.
//!
//! A report that lasts until the next report with the same narrowing value
//! (`until_next_us`) has a row whenever its time is known, so the rows of
//! one value are its reports in time order. A report that becomes live ends
//! the earlier report that still reaches its time and is ended by the first
//! later one; a report that leaves the live set gives the report it ended
//! its next end again.
use crate::Result;
use crate::event_row::EventRow;
use sinex_model::clock::{INTERVAL_KINDS, IntervalKind};
use sinex_model::derivation::{InputQuery, Kind};
use sqlx::PgConnection;
use time::OffsetDateTime;
use uuid::Uuid;

/// The interval kinds as the parallel arrays the statements unnest.
pub(crate) struct Declared {
    pub(crate) event_types: Vec<String>,
    pub(crate) end_fields: Vec<String>,
    pub(crate) end_rules: Vec<String>,
    pub(crate) narrowed_by: Vec<Option<String>>,
    pub(crate) bounded_by: Vec<Option<String>>,
}

pub(crate) fn declared() -> Declared {
    Declared {
        event_types: INTERVAL_KINDS
            .iter()
            .map(|k| k.event_type.to_owned())
            .collect(),
        end_fields: INTERVAL_KINDS
            .iter()
            .map(|k| k.end.field().to_owned())
            .collect(),
        end_rules: INTERVAL_KINDS
            .iter()
            .map(|k| k.end.rule().to_owned())
            .collect(),
        narrowed_by: INTERVAL_KINDS
            .iter()
            .map(|k| k.narrowed_by.map(str::to_owned))
            .collect(),
        bounded_by: INTERVAL_KINDS
            .iter()
            .map(|k| k.bounded_by.map(str::to_owned))
            .collect(),
    }
}

/// Both statements provide a `readings` relation. Keep the interval
/// projection in the statement that reads it and let SQLx check both.
macro_rules! insert {
    ($kinds:ident, $before:literal, $after:literal $(, $bind:expr)* $(,)?) => {
        sqlx::query!(
            $before + r#"
            INSERT INTO core.live_intervals (event_id, event_type, narrowing, started_at, ended_at)
            SELECT s.id, s.event_type, s.payload->>k.narrowed_by, s.ts_orig, i.ended_at
            FROM readings s
            JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[])
              AS k(event_type, end_field, end_rule, narrowed_by, bounded_by)
              ON k.event_type = s.event_type
            CROSS JOIN LATERAL (
              SELECT coalesce(core.interval_end(k.end_rule, s.ts_orig, s.payload->k.end_field),
                              core.payload_time(s.payload->>k.bounded_by)) AS ended_at) i
            WHERE s.ts_orig IS NOT NULL AND (i.ended_at IS NULL OR i.ended_at > s.ts_orig)
            "# + $after,
            &$kinds.event_types,
            &$kinds.end_fields,
            &$kinds.end_rules,
            &$kinds.narrowed_by as &[Option<String>],
            &$kinds.bounded_by as &[Option<String>],
            $($bind,)*
        )
    };
}
pub(crate) use insert;

/// Record the staged batch's intervals; every staged event is admitted live.
pub(crate) async fn admitted(conn: &mut PgConnection) -> Result<()> {
    let kinds = declared();
    insert!(
        kinds,
        "WITH readings AS (SELECT id, event_type, ts_orig, payload FROM admission_stage)",
        "",
    )
    .execute(&mut *conn)
    .await?;
    let reports = until_next();
    if reports.event_types.is_empty() {
        return Ok(());
    }
    let ids = sqlx::query_scalar!(
        "SELECT id FROM admission_stage WHERE event_type = ANY($1)",
        &reports.event_types,
    )
    .fetch_all(&mut *conn)
    .await?;
    followed(conn, &ids).await
}

/// The kinds whose reports last until the next report, with their end rule
/// and field, as parallel arrays.
struct UntilNext {
    event_types: Vec<String>,
    rules: Vec<String>,
    fields: Vec<String>,
}

fn until_next() -> UntilNext {
    let kinds: Vec<_> = INTERVAL_KINDS
        .iter()
        .filter(|k| matches!(k.end, sinex_model::clock::IntervalEnd::UntilNext(_)))
        .collect();
    UntilNext {
        event_types: kinds.iter().map(|k| k.event_type.to_owned()).collect(),
        rules: kinds.iter().map(|k| k.end.rule().to_owned()).collect(),
        fields: kinds.iter().map(|k| k.end.field().to_owned()).collect(),
    }
}

/// Order newly live reports among the live ones: each ends at the first
/// later report of its value, and the report before it that still reaches
/// its time ends there. Only the neighbours of each new report are read.
pub(crate) async fn followed(conn: &mut PgConnection, events: &[Uuid]) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let reports = until_next();
    sqlx::query!(
        "UPDATE core.live_intervals l SET ended_at = n.next
         FROM core.live_intervals r
         CROSS JOIN LATERAL (
           SELECT o.started_at AS next FROM core.live_intervals o
           WHERE o.event_type = r.event_type AND o.narrowing = r.narrowing
             AND o.started_at > r.started_at
           ORDER BY o.started_at LIMIT 1) n
         WHERE r.event_id = ANY($1) AND r.event_type = ANY($2) AND l.event_id = r.event_id
           AND (l.ended_at IS NULL OR l.ended_at > n.next)",
        events,
        &reports.event_types,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "UPDATE core.live_intervals l SET ended_at = c.at
         FROM (
           SELECT p.event_id, min(r.started_at) AS at
           FROM core.live_intervals r
           CROSS JOIN LATERAL (
             SELECT o.event_id FROM core.live_intervals o
             WHERE o.event_type = r.event_type AND o.narrowing = r.narrowing
               AND o.ended_at IS NOT NULL
               AND tstzrange(o.started_at, o.ended_at, '[]') @> r.started_at
               AND o.started_at < r.started_at AND o.ended_at > r.started_at
             UNION ALL
             SELECT o.event_id FROM core.live_intervals o
             WHERE o.event_type = r.event_type AND o.narrowing = r.narrowing
               AND o.ended_at IS NULL AND o.started_at < r.started_at
           ) p
           WHERE r.event_id = ANY($1) AND r.event_type = ANY($2)
           GROUP BY p.event_id) c
         WHERE l.event_id = c.event_id",
        events,
        &reports.event_types,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The live report each report among `inputs` follows: the same kind and
/// narrowing value's latest earlier report. A report's end is the next
/// report, so admitting, archiving or restoring one changes how far the
/// report before it reaches, and the keys that read that one must be marked.
pub(crate) async fn preceding_reports(
    conn: &mut PgConnection,
    inputs: &[crate::admission::KeyInput<'_>],
) -> Result<Vec<(Uuid, String, Option<OffsetDateTime>, serde_json::Value)>> {
    let mut types = Vec::new();
    let mut narrowings = Vec::new();
    let mut starts = Vec::new();
    for input in inputs {
        let Some(kind) = IntervalKind::of(input.event_type)
            .filter(|kind| matches!(kind.end, sinex_model::clock::IntervalEnd::UntilNext(_)))
        else {
            continue;
        };
        let (Some(field), Some(at)) = (kind.narrowed_by, input.ts_orig) else {
            continue;
        };
        let Some(value) = input.payload.get(field).and_then(serde_json::Value::as_str) else {
            continue;
        };
        types.push(input.event_type.to_owned());
        narrowings.push(value.to_owned());
        starts.push(at);
    }
    if types.is_empty() {
        return Ok(Vec::new());
    }
    // Split the lookup so Postgres can apply TimescaleDB chunk exclusion and
    // compressed-batch min/max metadata on id and ts_orig. Joining core.events
    // directly to the lateral subquery caused a full scan of every chunk and
    // batch of that event_type.
    let targets = sqlx::query!(
        r#"SELECT DISTINCT p.event_id AS "event_id!", q.event_type AS "event_type!", p.started_at AS "started_at!"
           FROM unnest($1::text[], $2::text[], $3::timestamptz[]) AS q(event_type, narrowing, at)
           CROSS JOIN LATERAL (
             SELECT o.event_id, o.started_at FROM core.live_intervals o
             WHERE o.event_type = q.event_type AND o.narrowing = q.narrowing AND o.started_at < q.at
             ORDER BY o.started_at DESC LIMIT 1) p"#,
        &types,
        &narrowings,
        &starts,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut rows = Vec::with_capacity(targets.len());
    for target in targets {
        if let Some(row) = sqlx::query!(
            r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.ts_orig, e.payload AS "payload!"
               FROM core.events e
               WHERE e.id = $1 AND e.event_type = $2 AND e.ts_orig = $3"#,
            target.event_id,
            target.event_type,
            target.started_at,
        )
        .fetch_optional(&mut *conn)
        .await?
        {
            rows.push((row.id, row.event_type, row.ts_orig, row.payload));
        }
    }
    Ok(rows)
}

/// Forget the intervals among events that just left the live set. A report
/// that ended an earlier one hands it the end it has without it.
pub(crate) async fn archived(conn: &mut PgConnection, events: &[Uuid]) -> Result<()> {
    let reports = until_next();
    let gone = sqlx::query!(
        r#"DELETE FROM core.live_intervals WHERE event_id = ANY($1)
           RETURNING event_type, narrowing, started_at"#,
        events
    )
    .fetch_all(&mut *conn)
    .await?;
    let gone: Vec<_> = gone
        .into_iter()
        .filter(|row| reports.event_types.contains(&row.event_type))
        .filter_map(|row| Some((row.event_type, row.narrowing?, row.started_at)))
        .collect();
    if gone.is_empty() {
        return Ok(());
    }
    let (types, (narrowings, starts)): (Vec<_>, (Vec<_>, Vec<_>)) = gone
        .into_iter()
        .map(|(event_type, narrowing, started_at)| (event_type, (narrowing, started_at)))
        .unzip();
    sqlx::query!(
        "UPDATE core.live_intervals l SET ended_at = c.ended_at
         FROM (
           SELECT p.event_id,
                  least(core.interval_end(k.rule, p.started_at, e.payload->k.field),
                        (SELECT min(o.started_at) FROM core.live_intervals o
                         WHERE o.event_type = p.event_type AND o.narrowing = p.narrowing
                           AND o.started_at > p.started_at)) AS ended_at
           FROM unnest($1::text[], $2::text[], $3::timestamptz[]) AS g(event_type, narrowing, started_at)
           JOIN core.live_intervals p
             ON p.event_type = g.event_type AND p.narrowing = g.narrowing
            AND tstzrange(p.started_at, p.ended_at, '[]') @> g.started_at
            AND p.ended_at = g.started_at AND p.started_at < g.started_at
           JOIN unnest($4::text[], $5::text[], $6::text[]) AS k(event_type, rule, field)
             ON k.event_type = p.event_type
           JOIN core.events e ON e.id = p.event_id
         ) c
         WHERE l.event_id = c.event_id",
        &types,
        &narrowings,
        &starts,
        &reports.event_types,
        &reports.rules,
        &reports.fields,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The value of an interval kind's narrowing field that a window kind fixes.
fn fixed<'a>(interval: &IntervalKind, kind: &'a Kind) -> Option<&'a str> {
    let field = interval.narrowed_by?;
    kind.equal
        .iter()
        .find(|(name, _)| name == field)?
        .1
        .as_str()
}

/// What the index is asked: each interval kind's event type with the
/// narrowing value a window kind fixes, or with none for the whole type.
fn asked(window: &InputQuery) -> (Vec<String>, Vec<Option<String>>) {
    let mut asked: Vec<(&str, Option<&str>)> = Vec::new();
    for interval in &window.intervals {
        let mut values: Vec<Option<&str>> = window
            .kinds
            .iter()
            .filter(|kind| kind.event_type == interval.event_type)
            .map(|kind| fixed(interval, kind))
            .collect();
        // A kind that fixes no value reads the whole type, which covers the rest.
        if values.contains(&None) {
            values = vec![None];
        }
        for value in values {
            if !asked.contains(&(interval.event_type, value)) {
                asked.push((interval.event_type, value));
            }
        }
    }
    asked
        .into_iter()
        .map(|(event_type, value)| (event_type.to_owned(), value.map(str::to_owned)))
        .unzip()
}

/// How many selected events one row read covers, as for commit-order pages.
const ROWS_PER_READ: usize = 64;

/// The live events of the window's interval kinds that started before the
/// window and reach its start, or are open. The index selects their
/// identities; their rows are then read in small groups bounded by ID, kind
/// and time, so compressed batches outside a group are skipped.
pub(crate) async fn reaching(
    conn: &mut PgConnection,
    window: &InputQuery,
    start: OffsetDateTime,
    end: Option<OffsetDateTime>,
) -> Result<Vec<EventRow>> {
    let (event_types, narrowings) = asked(window);
    if event_types.is_empty() {
        return Ok(Vec::new());
    }
    let mut selected = sqlx::query_file!(
        "src/derivations/sql/reaching.sql",
        &event_types,
        &narrowings as &[Option<String>],
        start,
        end,
    )
    .fetch_all(&mut *conn)
    .await?;
    selected.sort_by_key(|row| (row.started_at, row.event_id));
    let (kind_types, contains) = crate::derivations::kind_arrays(&window.kinds);
    let mut rows = Vec::with_capacity(selected.len());
    for group in selected.chunks(ROWS_PER_READ) {
        let ids: Vec<Uuid> = group.iter().map(|row| row.event_id).collect();
        let mut types: Vec<String> = group.iter().map(|row| row.event_type.clone()).collect();
        types.sort();
        types.dedup();
        rows.extend(
            sqlx::query_file_as!(
                EventRow,
                "src/derivations/sql/reaching_rows.sql",
                &ids,
                ids.iter().min().copied(),
                ids.iter().max().copied(),
                &types,
                group.first().map(|row| row.started_at),
                group.last().map(|row| row.started_at),
                &kind_types,
                &contains,
            )
            .fetch_all(&mut *conn)
            .await?,
        );
    }
    rows.sort_by_key(|row| (row.ts_orig, row.commit_seq));
    Ok(rows)
}
