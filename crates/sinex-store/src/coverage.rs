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
use crate::query::time_bound;
use sinex_model::query_reply::{CoverageFacet, RecordedGap, SourceCoverageFacet};
use sinex_query::{CoverageScope, Op};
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
        left, right, time_bound(scope.from, Op::Le)?, time_bound(scope.to, Op::Lt)?,
    ).fetch_all(conn).await?;
    Ok(rows
        .into_iter()
        .map(|row| sinex_model::query_reply::HourDifference {
            hour: text(micros(row.hour)),
            readings: BTreeMap::from([(left.into(), row.a), (right.into(), row.b)]),
        })
        .collect())
}

struct Captured {
    names: Vec<String>,
    counts: BTreeMap<String, i64>,
    // At the frontier, expand individual hours only for gaps and live stretches.
    hours: BTreeMap<String, BTreeSet<i64>>,
}

/// The aggregate has no admission dimension. For a past cut, read
/// the same population as apply(), once for counts and gap precedence.
/// Discovery includes earlier hours outside the window, just as at the head.
async fn historical(
    conn: &mut PgConnection,
    sources: Option<Vec<String>>,
    kinds: Option<&[String]>,
    first_hour: OffsetDateTime,
    to: OffsetDateTime,
    seq: i64,
) -> Result<Captured> {
    let rows = sqlx::query!(
        r#"WITH readings AS (
             SELECT source, ts_orig, event_type FROM core.visible_events WHERE commit_seq <= $1
             UNION ALL
             SELECT source, ts_orig, event_type FROM core.event_tombstones
             WHERE original_commit_seq <= $1 AND class IS NOT NULL
           )
           SELECT source AS "source!",
             CASE WHEN ts_orig >= $2 AND ts_orig < $3 AND event_type <> 'capture.gap'
               THEN date_bin('1 hour', ts_orig, TIMESTAMPTZ 'epoch') END AS "hour?"
           FROM readings
           WHERE ($4::text[] IS NULL OR (event_type = ANY($4) AND ts_orig IS NOT NULL AND event_type <> 'capture.gap'))
             AND ($5::text[] IS NULL OR (source = ANY($5) AND ts_orig >= $2 AND ts_orig < $3))
           UNION
           SELECT name, NULL::timestamptz FROM registry.sources
           WHERE $5::text[] IS NULL AND ($4::text[] IS NULL OR event_types && $4)"#,
        seq, first_hour, to, kinds, sources.as_deref(),
    ).fetch_all(conn).await?;
    let mut hours = BTreeMap::<String, BTreeSet<i64>>::new();
    for row in rows {
        let captured = hours.entry(row.source).or_default();
        if let Some(hour) = row.hour {
            captured.insert(micros(hour));
        }
    }
    Ok(Captured {
        names: sources.unwrap_or_else(|| hours.keys().cloned().collect()),
        counts: hours
            .iter()
            .map(|(name, set)| (name.clone(), set.len() as i64))
            .collect(),
        hours,
    })
}

async fn at_frontier(
    conn: &mut PgConnection,
    sources: Option<Vec<String>>,
    kinds: Option<&[String]>,
    first_hour: OffsetDateTime,
    to: OffsetDateTime,
) -> Result<Captured> {
    let names: Vec<String> = match sources {
        Some(sources) => sources,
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
                kinds,
            )
            .fetch_all(&mut *conn)
            .await?
        }
    };
    let counts: BTreeMap<String, i64> = sqlx::query!(
        r#"SELECT source AS "source!", count(DISTINCT hour) AS "hours!"
           FROM core.visible_coverage_hours
           WHERE source = ANY($1) AND hour >= $2 AND hour < $3
             AND ($4::text[] IS NULL OR event_type = ANY($4))
           GROUP BY source"#,
        &names,
        first_hour,
        to,
        kinds,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|row| (row.source, row.hours))
    .collect();
    Ok(Captured {
        names,
        counts,
        hours: BTreeMap::new(),
    })
}

/// The coverage facet of an answer read at commit position `seq` over
/// `scope`, under the caller's grants. Every caller sees every hour's
/// readings, as it sees every reading's time; a gap whose payload it may not
/// read keeps that source's uncaptured hours unknown to it.
pub async fn facet(
    conn: &mut PgConnection,
    scope: &CoverageScope,
    seq: i64,
    head: i64,
    now: jiff::Timestamp,
) -> Result<CoverageFacet> {
    // Enclose the requested span at stored precision. An inclusive end
    // on the hour becomes the following nanosecond in the query plan.
    let from = micros(time_bound(scope.from, Op::Le)?);
    let to = micros(time_bound(scope.to, Op::Lt)?);
    let first_hour = from.div_euclid(HOUR) * HOUR;
    let hours = u64::try_from((to - first_hour + HOUR - 1).div_euclid(HOUR)).unwrap_or(0);
    let kinds: Option<Vec<String>> = scope.kinds.as_ref().map(|k| k.iter().cloned().collect());
    // A lagging consumer also cannot reconstruct a past cut. Its source
    // names can already include later admissions, even at the same position.
    let through = if seq == head {
        crate::commit_log::consumer_position(conn, CONSUMER).await?
    } else {
        seq
    };
    let sources = scope.sources.as_ref().map(|s| s.iter().cloned().collect());
    let Captured {
        names,
        counts,
        hours: mut captured,
    } = if seq < head {
        historical(
            conn,
            sources,
            kinds.as_deref(),
            instant(first_hour),
            instant(to),
            seq,
        )
        .await?
    } else {
        at_frontier(
            conn,
            sources,
            kinds.as_deref(),
            instant(first_hour),
            instant(to),
        )
        .await?
    };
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
    let mut covered: BTreeMap<&str, Spans> = BTreeMap::new();
    let evidence = evidence(
        conn,
        &names,
        instant(from),
        instant(to),
        instant(now.as_microsecond()),
        seq,
    )
    .await?;
    for interval in &evidence {
        let Some(span) = clip(
            Some(interval.start),
            Some(
                interval
                    .end
                    .unwrap_or_else(|| instant(now.as_microsecond())),
            ),
        ) else {
            continue;
        };
        let source = interval.source.as_str();
        if interval.stalled {
            listed.entry(source).or_default().push(RecordedGap {
                from: Some(text(micros(interval.start))),
                to: interval.end.map(micros).map(text),
                reason: "stalled".into(),
            });
            gap_spans.entry(source).or_default().push(span);
        } else if !withheld.contains(source) {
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
    if seq == head && !window_sources.is_empty() {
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
            captured
                .entry(row.source)
                .or_default()
                .insert(micros(row.hour));
        }
    }
    let span = (to - from) as f64;
    let mut sources = Vec::with_capacity(names.len());
    for name in &names {
        let captured_hours = counts.get(name).copied().unwrap_or(0) as u64;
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
            if captured.get(name).is_some_and(|set| set.contains(&hour)) {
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
        from: scope.from.to_string(),
        to: scope.to.to_string(),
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

struct Interval {
    source: String,
    start: OffsetDateTime,
    end: Option<OffsetDateTime>,
    stalled: bool,
}

/// A single chain of contacts decides both liveness and silence. Keep the
/// neighbors outside the requested window for a query wholly inside a gap.
/// A newer reading preserves its predecessor as historical evidence. An
/// explicit archive removes that evidence until restored at the read cut.
async fn evidence(
    conn: &mut PgConnection,
    sources: &[String],
    from: OffsetDateTime,
    to: OffsetDateTime,
    now: OffsetDateTime,
    seq: i64,
) -> Result<Vec<Interval>> {
    if from >= now {
        return Ok(Vec::new());
    }
    let to = to.min(now);
    // Native admission time is the UUIDv7 millisecond. Use primary-key
    // ranges for the window and ordered seeks for its neighbors.
    let first_id = |t: OffsetDateTime| {
        let ms = (micros(t) + 999).div_euclid(1000).clamp(0, (1 << 48) - 1);
        uuid::Uuid::from_u128((ms as u128) << 80)
    };
    Ok(sqlx::query_as!(Interval,
        r#"WITH policy AS (
             SELECT name AS source, expectation, coalesce(silent_after, every) AS bound,
                    expectation = 'cadence' OR NOT (shapes && ARRAY['live-stream','media']) AS poll
             FROM registry.sources WHERE name = ANY($1) AND exclusion IS NULL
               AND expectation IN ('continuous','cadence')
           ), readings AS (
             SELECT c.source, c.commit_seq, c.ended_at, c.missing,
                    e.payload->>'binding' AS binding, e.payload->>'host' AS host,
                    CASE WHEN NOT c.missing AND e.payload->>'completeness' = 'complete'
                        AND e.payload->>'state' <> 'recorded_unknown_coverage'
                      THEN core.payload_time(e.payload->>'started_at') END AS declared
             FROM core.visible_coverage_readings c
             LEFT JOIN core.visible_events e ON e.id = c.event_id
             WHERE c.source = ANY($1) AND c.commit_seq <= $5 AND c.ended_at <= $4
               AND NOT coalesce((SELECT a.archived AND a.reason <> 'newer_reading'
                  FROM audit.archive_changes a WHERE a.event_id = c.event_id
                    AND a.commit_seq <= $5 ORDER BY a.commit_seq DESC LIMIT 1), false)
           ), native AS NOT MATERIALIZED (
             SELECT e.source, e.id, e.ts_coided AS at FROM core.visible_events e
             WHERE e.commit_seq <= $5 AND e.ts_coided <= $4 AND NOT audit.is_archived_at(e.id, $5)
           ), frames AS NOT MATERIALIZED (
             SELECT source_name AS source, received_at AS at FROM core.ingress_frames
             WHERE refusal IS NULL AND received_at <= $4 AND (commit_seq <= $5 OR
               (commit_seq IS NULL AND $5 >= (SELECT value FROM core.counters WHERE name='commit_seq')))
           ), deliveries AS (
             SELECT p.source, d.at FROM policy p
             LEFT JOIN core.source_counts sc ON sc.source = p.source
             CROSS JOIN LATERAL (
                (SELECT at FROM frames WHERE source = p.source AND at < $2 ORDER BY at DESC LIMIT 1)
                UNION ALL SELECT at FROM frames WHERE source = p.source AND at >= $2 AND at < $3
                UNION ALL (SELECT at FROM frames WHERE source = p.source AND at >= $3 ORDER BY at LIMIT 1)
                UNION ALL
                (SELECT at FROM native WHERE source = p.source AND id < $6
                   AND (sc.last_seen IS NOT NULL OR $5 < (SELECT value FROM core.counters WHERE name='commit_seq'))
                   ORDER BY id DESC LIMIT 1)
                UNION ALL (SELECT at FROM native WHERE source = p.source AND id >= $7
                   AND (sc.last_seen >= $3 OR $5 < (SELECT value FROM core.counters WHERE name='commit_seq'))
                   ORDER BY id LIMIT 1)
             ) d WHERE p.expectation = 'continuous'
             UNION ALL
             SELECT source, at FROM native JOIN policy USING(source)
             WHERE expectation = 'continuous' AND id >= $6 AND id < $7
           ), contacts AS (
             SELECT source, at FROM deliveries
             UNION
             SELECT source, ended_at FROM readings JOIN policy USING(source) WHERE poll AND NOT missing
           ), links AS (
             SELECT source, at, lead(at) OVER (PARTITION BY source ORDER BY at) AS next_at,
                    at + bound AS deadline
             FROM contacts JOIN policy USING(source)
           ), outcomes AS (
             SELECT source, ended_at, missing,
               min(commit_seq) FILTER (WHERE NOT missing) OVER (
                 PARTITION BY source, binding, host ORDER BY commit_seq
                 ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS recovery
             FROM readings WHERE binding IS NOT NULL AND host IS NOT NULL
           ), intervals AS (
             SELECT source, at AS started, next_at AS ended, false AS stalled FROM links l
             WHERE next_at <= deadline AND NOT EXISTS (
               SELECT 1 FROM readings r WHERE r.source = l.source AND r.missing
                 AND r.ended_at BETWEEN l.at AND l.next_at)
             UNION ALL SELECT source, declared, ended_at, false FROM readings WHERE declared IS NOT NULL
             UNION ALL SELECT source, deadline + interval '1 microsecond', next_at, true FROM links
             WHERE next_at IS NULL OR next_at > deadline
             UNION ALL
             SELECT o.source, o.ended_at, r.ended_at, true FROM outcomes o
             LEFT JOIN readings r ON r.commit_seq = o.recovery AND r.source = o.source
             WHERE o.missing
           ), stretches AS (
             SELECT *, max(coalesce(ended,$4)) OVER (PARTITION BY source, stalled
               ORDER BY started, ended ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS previous
             FROM intervals WHERE started < $3 AND coalesce(ended,$4) > greatest(started,$2)
           ), islands AS (
             SELECT *, count(*) FILTER (WHERE previous IS NULL OR started > previous)
               OVER (PARTITION BY source, stalled ORDER BY started, ended) AS island
             FROM stretches
           )
           SELECT source AS "source!", min(started) AS "start!",
             CASE WHEN bool_and(ended IS NOT NULL) THEN max(ended) END AS "end?",
             stalled AS "stalled!"
           FROM islands GROUP BY source, stalled, island ORDER BY source, min(started)"#,
        sources, from, to, now, seq, first_id(from), first_id(to),
    )
    .fetch_all(conn)
    .await?)
}

#[cfg(test)]
mod tests;
