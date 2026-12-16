//! Source coverage: the hourly read model of admitted readings
//! (`core.coverage_hours`) and the coverage facet of timed answers.
//!
//! The read model counts, per source, UTC hour of event time, kind and class,
//! the readings Sinex admitted, including readings since archived and the
//! skeletons of tombstoned ones: a reading that existed was captured, so
//! resetting the consumer's position rebuilds the same rows. Recorded gaps
//! and declared complete intervals are few and are read at answer time from
//! their live events, so a later catch-up read never removes a gap.
use crate::Result;
use sinex_model::query_reply::{CoverageFacet, RecordedGap, SourceCoverageFacet};
use sinex_query::CoverageScope;
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet};
use time::OffsetDateTime;

/// The coverage read model's consumer name.
pub const CONSUMER: &str = "read.coverage_hours";

const HOUR: i64 = 3_600_000_000;

/// Half-open `[start, end)` spans in microseconds.
type Spans = Vec<(i64, i64)>;

/// Every source that has events, by name.
pub async fn sources(conn: &mut PgConnection) -> Result<Vec<String>> {
    Ok(
        sqlx::query_scalar!("SELECT source FROM core.source_counts ORDER BY source")
            .fetch_all(&mut *conn)
            .await?,
    )
}

/// Count the readings at positions `(after, up_to]` into their hours, inside
/// the caller's transaction. A recorded gap is a reading of what was not
/// captured, so it never makes its own hour captured. One statement reads each position's event or,
/// when it was tombstoned since, the tombstone's skeleton, never both.
pub async fn apply(conn: &mut PgConnection, after: i64, up_to: i64) -> Result<()> {
    sqlx::query!(
        r#"INSERT INTO core.coverage_hours AS c (source, hour, event_type, class, readings)
           SELECT source, date_bin('1 hour', ts_orig, TIMESTAMPTZ 'epoch'), event_type, class, count(*)
           FROM (
             SELECT source, ts_orig, event_type, class FROM core.events
             WHERE commit_seq > $1 AND commit_seq <= $2 AND ts_orig IS NOT NULL
               AND event_type <> 'capture.gap'
             UNION ALL
             SELECT source, ts_orig, event_type, class FROM core.event_tombstones
             WHERE original_commit_seq > $1 AND original_commit_seq <= $2
               AND ts_orig IS NOT NULL AND class IS NOT NULL AND event_type <> 'capture.gap'
           ) r
           GROUP BY 1, 2, 3, 4
           ON CONFLICT (source, hour, event_type, class)
             DO UPDATE SET readings = c.readings + EXCLUDED.readings"#,
        after,
        up_to,
    )
    .execute(conn)
    .await?;
    Ok(())
}

fn micros(t: OffsetDateTime) -> i64 {
    i64::try_from(t.unix_timestamp_nanos() / 1000).expect("timestamps fit microseconds")
}

fn instant(micros: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(micros) * 1000)
        .expect("microseconds from a timestamp")
}

fn text(micros: i64) -> String {
    jiff::Timestamp::from_microsecond(micros)
        .expect("microseconds from a timestamp")
        .to_string()
}

/// `[start, end)` spans merged into a sorted disjoint list.
fn merged(mut spans: Spans) -> Spans {
    spans.sort_unstable();
    let mut out: Spans = Vec::with_capacity(spans.len());
    for (start, end) in spans {
        match out.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => out.push((start, end)),
        }
    }
    out
}

/// The coverage facet of an answer read at commit position `seq` over
/// `scope`, under the caller's grants: hours whose readings the caller may
/// not see, and gaps whose bounds it may not read, stay unknown to it.
pub async fn facet(
    conn: &mut PgConnection,
    scope: &CoverageScope,
    seq: i64,
) -> Result<CoverageFacet> {
    let as_micros = |t: jiff::Timestamp| t.as_microsecond();
    let (from, to) = (as_micros(scope.from), as_micros(scope.to));
    let first_hour = from.div_euclid(HOUR) * HOUR;
    let hours = u64::try_from((to - first_hour + HOUR - 1).div_euclid(HOUR)).unwrap_or(0);
    let kinds: Option<Vec<String>> = scope.kinds.as_ref().map(|k| k.iter().cloned().collect());
    let through = crate::commit_log::consumer_position(conn, CONSUMER)
        .await?
        .min(seq);
    let names: Vec<String> = match &scope.sources {
        Some(sources) => sources.iter().cloned().collect(),
        None => {
            sqlx::query_scalar!(
                r#"SELECT source AS "source!" FROM (
                 SELECT DISTINCT source FROM core.visible_coverage_hours
                 WHERE $1::text[] IS NOT NULL AND event_type = ANY($1)
                 UNION
                 SELECT source FROM core.source_counts WHERE $1::text[] IS NULL
                 UNION
                 SELECT name FROM registry.sources WHERE $1::text[] IS NULL OR event_types && $1
               ) s ORDER BY 1"#,
                kinds.as_deref(),
            )
            .fetch_all(&mut *conn)
            .await?
        }
    };
    let captured: BTreeMap<String, i64> = sqlx::query!(
        r#"SELECT source AS "source!", count(DISTINCT hour) AS "hours!"
           FROM core.visible_coverage_hours
           WHERE source = ANY($1) AND hour >= $2 AND hour < $3
             AND ($4::text[] IS NULL OR event_type = ANY($4))
           GROUP BY source"#,
        &names,
        instant(first_hour),
        instant(to),
        kinds.as_deref(),
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|row| (row.source, row.hours))
    .collect();
    let gaps = sqlx::query!(
        r#"SELECT e.source AS "source!",
             core.payload_time(e.payload->>'start') AS start,
             core.payload_time(e.payload->>'end') AS "end",
             e.payload->>'reason' AS "reason!"
           FROM core.visible_events e
           WHERE e.event_type = 'capture.gap' AND e.source = ANY($1)
             AND core.class_visible(e.class) AND e.commit_seq <= $2
             AND NOT audit.is_archived_at(e.id, $2)
             AND e.payload ? 'reason'
           ORDER BY e.commit_seq, e.id"#,
        &names,
        seq,
    )
    .fetch_all(&mut *conn)
    .await?;
    let complete = sqlx::query!(
        r#"SELECT c.source AS "source!",
             core.payload_time(e.payload->>'started_at') AS started,
             core.payload_time(e.payload->>'ended_at') AS ended
           FROM core.visible_coverage_readings c
           JOIN core.visible_events e ON e.id = c.event_id
           WHERE c.live AND NOT c.missing AND c.source = ANY($1)
             AND c.kind_version = (SELECT max(version) FROM registry.event_types WHERE name = 'source.coverage')
             AND e.payload->>'completeness' = 'complete'
             AND e.payload->>'state' <> 'recorded_unknown_coverage'"#,
        &names,
    )
    .fetch_all(&mut *conn)
    .await?;
    let clip = |start: Option<OffsetDateTime>, end: Option<OffsetDateTime>| {
        let start = start.map_or(from, micros).max(from);
        let end = end.map_or(to, micros).min(to);
        (start < end).then_some((start, end))
    };
    let mut listed: BTreeMap<&str, Vec<RecordedGap>> = BTreeMap::new();
    let mut gap_spans: BTreeMap<&str, Spans> = BTreeMap::new();
    for gap in &gaps {
        let Some(span) = clip(gap.start, gap.end) else {
            continue;
        };
        listed.entry(&gap.source).or_default().push(RecordedGap {
            from: gap.start.map(micros).map(text),
            to: gap.end.map(micros).map(text),
            reason: gap.reason.clone(),
        });
        gap_spans.entry(&gap.source).or_default().push(span);
    }
    let mut declared: BTreeMap<&str, Spans> = BTreeMap::new();
    for row in &complete {
        if let (Some(started), Some(ended)) = (row.started, row.ended)
            && let Some(span) = clip(Some(started), Some(ended))
        {
            declared.entry(&row.source).or_default().push(span);
        }
    }
    // Only hours a gap or a complete interval touches need their captured
    // state one by one; every other uncaptured hour is unknown.
    let (mut window_sources, mut window_starts, mut window_ends) =
        (Vec::new(), Vec::new(), Vec::new());
    for (source, spans) in gap_spans.iter().chain(&declared) {
        for (start, end) in spans {
            window_sources.push((*source).to_owned());
            window_starts.push(instant(*start));
            window_ends.push(instant(*end));
        }
    }
    let mut captured_in_windows: BTreeSet<(String, i64)> = BTreeSet::new();
    if !window_sources.is_empty() {
        for row in sqlx::query!(
            r#"SELECT DISTINCT h.source AS "source!", h.hour AS "hour!"
               FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[]) AS w(source, s, e)
               JOIN core.visible_coverage_hours h ON h.source = w.source
                 AND h.hour >= date_bin('1 hour', w.s, TIMESTAMPTZ 'epoch') AND h.hour < w.e
               WHERE $4::text[] IS NULL OR h.event_type = ANY($4)"#,
            &window_sources,
            &window_starts,
            &window_ends,
            kinds.as_deref(),
        )
        .fetch_all(&mut *conn)
        .await?
        {
            captured_in_windows.insert((row.source, micros(row.hour)));
        }
    }
    let span = (to - from) as f64;
    let mut sources = Vec::with_capacity(names.len());
    for name in &names {
        let captured_hours = captured.get(name).copied().unwrap_or(0) as u64;
        let gaps = listed.remove(name.as_str()).unwrap_or_default();
        let gap_spans = merged(gap_spans.remove(name.as_str()).unwrap_or_default());
        let complete_spans = merged(declared.remove(name.as_str()).unwrap_or_default());
        let complete_fraction = if span > 0.0 {
            complete_spans
                .iter()
                .map(|(s, e)| (e - s) as f64)
                .sum::<f64>()
                / span
        } else {
            0.0
        };
        let mut touched = BTreeSet::new();
        for (start, end) in gap_spans.iter().chain(&complete_spans) {
            let mut hour = start.div_euclid(HOUR) * HOUR;
            while hour < *end {
                touched.insert(hour);
                hour += HOUR;
            }
        }
        let (mut gap_hours, mut complete_hours) = (0u64, 0u64);
        for hour in touched {
            if captured_in_windows.contains(&(name.clone(), hour)) {
                continue;
            }
            let part = (hour.max(from), (hour + HOUR).min(to));
            if gap_spans.iter().any(|(s, e)| *s < part.1 && *e > part.0) {
                gap_hours += 1;
            } else if complete_spans
                .iter()
                .any(|(s, e)| *s <= part.0 && *e >= part.1)
            {
                complete_hours += 1;
            }
        }
        sources.push(SourceCoverageFacet {
            source: name.clone(),
            hours,
            captured_hours,
            gap_hours,
            complete_hours,
            unknown_hours: hours.saturating_sub(captured_hours + gap_hours + complete_hours),
            complete_fraction,
            gaps,
        });
    }
    Ok(CoverageFacet {
        from: text(from),
        to: text(to),
        through,
        lower_bound: sources.is_empty() || sources.iter().any(|s| s.complete_fraction < 1.0),
        sources,
    })
}

#[cfg(test)]
mod tests;
