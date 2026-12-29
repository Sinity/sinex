//! Source coverage: the hourly read model of admitted readings
//! (`core.coverage_hours`) and the coverage facet of timed answers.
//!
//! The read model counts, per source, UTC hour of event time, kind and class,
//! the readings Sinex admitted, including readings since archived and the
//! skeletons of tombstoned ones: a reading that existed was captured, so
//! resetting the consumer's position rebuilds the same rows. Recorded gaps
//! and the evidence that a source was live (its deliveries and read
//! outcomes) are read when an answer is built, so a later catch-up read never
//! removes a gap, and a quiet hour of a live source reads as empty.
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

/// Compare recorded counts at the same hour grain as the coverage facet.
/// An hour with no readings on either side cannot witness a difference.
pub async fn compare_hours(
    conn: &mut PgConnection,
    scope: &CoverageScope,
    left: &str,
    right: &str,
) -> Result<Vec<sinex_model::query_reply::HourDifference>> {
    let rows = sqlx::query!(
        r#"SELECT hour AS "hour!", a AS "a?", b AS "b?" FROM (
             SELECT hour,
               (sum(readings) FILTER (WHERE source = $1))::bigint AS a,
               (sum(readings) FILTER (WHERE source = $2))::bigint AS b
             FROM core.visible_coverage_hours
             WHERE source IN ($1, $2) AND hour >= date_bin('1 hour', $3::timestamptz, TIMESTAMPTZ 'epoch')
               AND hour < $4
             GROUP BY hour
           ) counts WHERE a IS DISTINCT FROM b ORDER BY hour"#,
        left, right, instant(scope.from.as_microsecond()), instant(scope.to.as_microsecond()),
    ).fetch_all(conn).await?;
    Ok(rows
        .into_iter()
        .map(|row| sinex_model::query_reply::HourDifference {
            hour: text(micros(row.hour)),
            readings: BTreeMap::from([(left.into(), row.a), (right.into(), row.b)]),
        })
        .collect())
}

/// The coverage facet of an answer read at commit position `seq` over
/// `scope`, under the caller's grants. Every caller sees every hour's
/// readings, as it sees every reading's time; a gap whose payload it may not
/// read keeps that source's uncaptured hours unknown to it.
pub async fn facet(
    conn: &mut PgConnection,
    scope: &CoverageScope,
    seq: i64,
    now: jiff::Timestamp,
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
    // A gap whose payload the caller may not read has bounds unknown to it,
    // so no hour of that source is known empty to that caller.
    let withheld: BTreeSet<String> = sqlx::query_scalar!(
        r#"SELECT DISTINCT e.source AS "source!" FROM core.visible_events e
           WHERE e.event_type = 'capture.gap' AND e.source = ANY($1)
             AND NOT core.class_visible(e.class) AND e.commit_seq <= $2
             AND NOT audit.is_archived_at(e.id, $2)"#,
        &names,
        seq,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .collect();
    let live = liveness(conn, &names, instant(from), instant(to)).await?;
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
    let stalled = stalls(
        conn,
        &names,
        instant(from),
        instant(to),
        instant(as_micros(now)),
        seq,
    )
    .await?;
    for (source, start, end) in &stalled {
        let Some(span) = clip(
            Some(*start),
            Some(end.unwrap_or_else(|| instant(as_micros(now)))),
        ) else {
            continue;
        };
        listed.entry(source).or_default().push(RecordedGap {
            from: Some(text(micros(*start))),
            to: end.map(micros).map(text),
            reason: "stalled".into(),
        });
        gap_spans.entry(source).or_default().push(span);
    }
    let mut covered: BTreeMap<&str, Spans> = BTreeMap::new();
    for (source, start, end) in &live {
        if !withheld.contains(source)
            && let Some(span) = clip(Some(*start), Some(*end))
        {
            covered.entry(source).or_default().push(span);
        }
    }
    // Only hours a gap or a live stretch touches need their captured state
    // one by one; every other uncaptured hour is unknown.
    let (mut window_sources, mut window_starts, mut window_ends) =
        (Vec::new(), Vec::new(), Vec::new());
    for (source, spans) in gap_spans.iter().chain(&covered) {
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
        let live_spans = subtract(
            &merged(covered.remove(name.as_str()).unwrap_or_default()),
            &gap_spans,
        );
        let covered_fraction = if span > 0.0 {
            live_spans.iter().map(|(s, e)| (e - s) as f64).sum::<f64>() / span
        } else {
            0.0
        };
        let mut touched = BTreeSet::new();
        for (start, end) in gap_spans.iter().chain(&live_spans) {
            let mut hour = start.div_euclid(HOUR) * HOUR;
            while hour < *end {
                touched.insert(hour);
                hour += HOUR;
            }
        }
        let (mut gap_hours, mut empty_hours) = (0u64, 0u64);
        for hour in touched {
            if captured_in_windows.contains(&(name.clone(), hour)) {
                continue;
            }
            let part = (hour.max(from), (hour + HOUR).min(to));
            if gap_spans.iter().any(|(s, e)| *s < part.1 && *e > part.0) {
                gap_hours += 1;
            } else if live_spans.iter().any(|(s, e)| *s <= part.0 && *e >= part.1) {
                empty_hours += 1;
            }
        }
        sources.push(SourceCoverageFacet {
            absence: None,
            source: name.clone(),
            hours,
            captured_hours,
            empty_hours,
            gap_hours,
            unknown_hours: hours.saturating_sub(captured_hours + gap_hours + empty_hours),
            covered_fraction,
            gaps,
        });
    }
    Ok(CoverageFacet {
        from: text(from),
        to: text(to),
        through,
        lower_bound: sources.is_empty() || sources.iter().any(|s| s.covered_fraction < 1.0),
        sources,
    })
}

/// `spans` without `holes`; both sorted and disjoint.
fn subtract(spans: &[(i64, i64)], holes: &[(i64, i64)]) -> Spans {
    let mut out = Vec::new();
    for &(start, end) in spans {
        let mut at = start;
        for &(hole_start, hole_end) in holes {
            if hole_end <= at || hole_start >= end {
                continue;
            }
            if hole_start > at {
                out.push((at, hole_start));
            }
            at = at.max(hole_end);
        }
        if at < end {
            out.push((at, end));
        }
    }
    out
}

/// The stretches each of `sources` is known to have been live around
/// `[from, to)`. Its evidence is every delivery a producer made for it and
/// every outcome its readers recorded; two consecutive pieces no further
/// apart than its declared bound (`silent_after` for a continuous source,
/// `every` for a scheduled one), with no failed read between, show it live
/// between them: a reader's cursor took in everything written meanwhile, and a
/// stream records every interval it may have missed as a gap. Bounded
/// observations a reader declared complete are live stretches too. A source
/// with no declared bound has only those.
async fn liveness(
    conn: &mut PgConnection,
    sources: &[String],
    from: OffsetDateTime,
    to: OffsetDateTime,
) -> Result<Vec<(String, OffsetDateTime, OffsetDateTime)>> {
    let chained = sqlx::query!(
        r#"WITH bound AS (
             SELECT name AS source,
               CASE expectation WHEN 'continuous' THEN silent_after ELSE every END AS bound
             FROM registry.sources
             WHERE name = ANY($1) AND expectation IN ('continuous', 'cadence')
           ), points AS (
             SELECT f.source_name AS source, f.received_at AS at, false AS failed
             FROM core.ingress_frames f JOIN bound b ON b.source = f.source_name
             WHERE f.refusal IS NULL
               AND f.received_at >= $2::timestamptz - b.bound AND f.received_at <= $3::timestamptz + b.bound
             UNION ALL
             SELECT c.source, c.ended_at, c.missing
             FROM core.visible_coverage_readings c JOIN bound b ON b.source = c.source
             WHERE c.ended_at >= $2::timestamptz - b.bound AND c.ended_at <= $3::timestamptz + b.bound
           ), links AS (
             SELECT p.source, p.at,
               lag(p.at) OVER w AS prev,
               coalesce(p.failed OR lag(p.failed) OVER w OR p.at - lag(p.at) OVER w > b.bound, true)
                 AS breaks
             FROM points p JOIN bound b ON b.source = p.source
             WINDOW w AS (PARTITION BY p.source ORDER BY p.at)
           ), islands AS (
             SELECT source, prev, at, breaks,
               sum(breaks::int) OVER (PARTITION BY source ORDER BY at ROWS UNBOUNDED PRECEDING)
                 AS island
             FROM links
           )
           SELECT source AS "source!", min(prev) AS "start!", max(at) AS "end!"
           FROM islands WHERE NOT breaks GROUP BY source, island"#,
        sources,
        from,
        to,
    )
    .fetch_all(&mut *conn)
    .await?;
    let declared = sqlx::query!(
        r#"SELECT c.source AS "source!",
             core.payload_time(e.payload->>'started_at') AS started,
             core.payload_time(e.payload->>'ended_at') AS ended
           FROM core.visible_coverage_readings c
           JOIN core.visible_events e ON e.id = c.event_id
           WHERE NOT c.missing AND c.source = ANY($1)
             AND e.payload->>'completeness' = 'complete'
             AND e.payload->>'state' <> 'recorded_unknown_coverage'"#,
        sources,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut out: Vec<_> = chained
        .into_iter()
        .map(|row| (row.source, row.start, row.end))
        .collect();
    out.extend(
        declared
            .into_iter()
            .filter_map(|row| Some((row.source, row.started?, row.ended?))),
    );
    Ok(out)
}

/// A missing read ends at the next success of that binding on that host.
/// A producer's silence starts at its declared deadline, never before its
/// first delivery. Include the predecessor of the window so a long outage
/// remains visible to a query made entirely inside it.
async fn stalls(
    conn: &mut PgConnection,
    sources: &[String],
    from: OffsetDateTime,
    to: OffsetDateTime,
    now: OffsetDateTime,
    seq: i64,
) -> Result<Vec<(String, OffsetDateTime, Option<OffsetDateTime>)>> {
    if from >= now {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"WITH streams AS (
             SELECT name, silent_after FROM registry.sources
             WHERE name = ANY($1) AND expectation = 'continuous' AND exclusion IS NULL
           ), deliveries AS (
             SELECT s.name, s.silent_after, d.received_at
             FROM streams s CROSS JOIN LATERAL (
                (SELECT received_at FROM core.ingress_frames
                 WHERE source_name = s.name AND refusal IS NULL AND received_at < $2
                 ORDER BY received_at DESC LIMIT 1)
                UNION ALL
                SELECT received_at FROM core.ingress_frames
                WHERE source_name = s.name AND refusal IS NULL AND received_at >= $2 AND received_at < $3
                UNION ALL
                (SELECT received_at FROM core.ingress_frames
                 WHERE source_name = s.name AND refusal IS NULL AND received_at >= $3 AND received_at <= $4
                 ORDER BY received_at LIMIT 1)
             ) d
           ), silent AS (
             SELECT name AS source, received_at + silent_after + interval '1 microsecond' AS started,
                    lead(received_at) OVER (PARTITION BY name ORDER BY received_at) AS ended
             FROM deliveries
           ), failures AS (
             SELECT c.source, c.ended_at AS started, e.payload->>'binding' AS binding,
                    e.payload->>'host' AS host, c.commit_seq
             FROM core.visible_coverage_readings c JOIN core.visible_events e ON e.id = c.event_id
             WHERE c.source = ANY($1) AND c.missing AND c.commit_seq <= $5
               AND c.ended_at < $3 AND e.payload ? 'binding' AND e.payload ? 'host'
           ), missing AS (
             SELECT f.source, f.started, (
               SELECT c.ended_at FROM core.visible_coverage_readings c
               JOIN core.visible_events e ON e.id = c.event_id
               WHERE c.source = f.source AND c.commit_seq > f.commit_seq AND c.commit_seq <= $5
                 AND NOT c.missing AND c.ended_at <= $4
                 AND e.payload->>'binding' = f.binding AND e.payload->>'host' = f.host
               ORDER BY c.commit_seq LIMIT 1
             ) AS ended FROM failures f
           )
           SELECT source AS "source!", min(started) AS "started!", ended AS "ended?"
           FROM (SELECT * FROM silent UNION ALL SELECT * FROM missing) intervals
           WHERE started < $3 AND coalesce(ended,$4) > greatest(started,$2)
           GROUP BY source, ended ORDER BY source, min(started)"#,
        sources, from, to.min(now), now, seq,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| (r.source, r.started, r.ended))
        .collect())
}

#[cfg(test)]
mod tests;
