//! Reads for the derivation runner: the live events a key reads, the keys
//! waiting to be recomputed, and committed events in commit order. Writes go
//! through admission (`DerivedScope`), never from here, except the registry
//! rows written at daemon start and the comparisons a recompute command keeps.
use crate::Result;
use crate::event_row::EventRow;
use serde_json::Value;
#[cfg(test)]
use sinex_model::RecordLocation;
use sinex_model::derivation::{InputQuery, InputRange, Kind, Neighbour, Read, Span};
use sinex_model::{Event, EventId, Timestamp};
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use time::OffsetDateTime;
use uuid::Uuid;

/// A committed event and its place in commit order.
#[derive(Clone, Debug)]
pub struct Committed {
    pub event: Event,
    pub commit_seq: i64,
}

mod state_transitions;

/// What one key's query read: its live inputs in order, every span the read
/// covered, and when a read the evaluation clock cut short can change
/// without new input (a stored event after the clock becomes visible).
#[derive(Clone, Debug, Default)]
pub struct Resolved {
    pub inputs: Vec<Committed>,
    pub reads: Vec<Read>,
    pub refresh_at: Option<Timestamp>,
}

fn between(
    kind: &Kind,
    from: Option<OffsetDateTime>,
    until: Option<OffsetDateTime>,
    overlap: bool,
) -> Read {
    Read {
        kind: kind.clone(),
        span: Span::Between {
            from: from.map(Timestamp),
            until: until.map(Timestamp),
            overlap,
        },
    }
}

/// The spans a plain read of `query` over `bounds` covers: its kinds by
/// start, its interval kinds by overlap, and unknown times when asked for.
/// `open_end` drops the upper bound of a read the clock cut short.
pub fn window_reads(
    query: &InputQuery,
    bounds: (Option<Timestamp>, Option<Timestamp>),
    open_end: bool,
) -> Vec<Read> {
    let mut reads = Vec::new();
    for kind in &query.kinds {
        let overlap = query
            .intervals
            .iter()
            .any(|interval| interval.event_type == kind.event_type);
        reads.push(Read {
            kind: kind.clone(),
            span: Span::Between {
                from: bounds.0,
                until: if open_end { None } else { bounds.1 },
                overlap,
            },
        });
        if query.includes_unknown_times() {
            reads.push(Read {
                kind: kind.clone(),
                span: Span::UnknownTime,
            });
        }
    }
    reads
}

/// The earliest live event of `kinds` after `at`: when a read cut at `at`
/// first returns more.
async fn next_after(
    conn: &mut PgConnection,
    kinds: &[Kind],
    at: Timestamp,
) -> Result<Option<Timestamp>> {
    let (types, contains) = kind_arrays(kinds);
    let Some(at) = ceiling(at) else {
        return Ok(None);
    };
    Ok(sqlx::query_scalar!(
        r#"SELECT min(e.ts_orig) FROM core.events e
           WHERE e.event_type = ANY($1) AND e.ts_orig >= $3
             AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                         WHERE k.event_type = e.event_type AND (k.contains = '{}'::jsonb OR (e.payload @> k.contains
                           AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                                           WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text))))
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
        &types,
        &contains,
        at,
    )
    .fetch_one(&mut *conn)
    .await?
    .map(Timestamp))
}

/// PostgreSQL containment can preselect candidates. Never turn a conflicting
/// conjunction into a last-write-wins object. SQL compares each complete
/// field's jsonb text too, preserving array order and integer vs float.
fn equal_fields(kind: &Kind) -> Option<Value> {
    let fields = Value::Object(kind.equal.iter().cloned().collect());
    kind.admits(&kind.event_type, &fields).then_some(fields)
}

pub(crate) fn kind_arrays(kinds: &[Kind]) -> (Vec<String>, Vec<Value>) {
    kinds
        .iter()
        .filter_map(|k| Some((k.event_type.clone(), equal_fields(k)?)))
        .unzip()
}

/// PostgreSQL event times lie on microseconds. Both inclusive lower and
/// exclusive upper bounds round up, including before the Unix epoch.
pub(crate) fn ceiling(bound: Timestamp) -> Option<OffsetDateTime> {
    let fractional = i64::from(bound.0.nanosecond() % 1_000);
    bound
        .0
        .checked_add(time::Duration::nanoseconds((1_000 - fractional) % 1_000))
}

/// First stored instant strictly after the bound. Used both to find the
/// next boundary and to include the final instant of a token lifetime.
fn first_after(bound: Timestamp) -> Option<OffsetDateTime> {
    ceiling(Timestamp(bound.0.checked_add(time::Duration::NANOSECOND)?))
}

/// Physical half-open index bounds. Resolving a request can also select
/// individual events outside this scan, or find no scan at all.
#[derive(Clone, Copy, Debug)]
struct Bounds {
    start: Option<OffsetDateTime>,
    end: Option<OffsetDateTime>,
}

impl Bounds {
    const ALL: Self = Self {
        start: None,
        end: None,
    };

    fn window(start: Timestamp, end: Timestamp) -> Option<Self> {
        Some(Self {
            start: Some(ceiling(start)?),
            end: ceiling(end),
        })
    }
}

/// A dirty key: recompute it.
#[derive(Clone, Debug, PartialEq)]
pub struct DirtyKey {
    pub derivation: String,
    pub key: Value,
    pub last_dirty_seq: i64,
}

impl TryFrom<EventRow> for Committed {
    type Error = crate::Error;
    fn try_from(row: EventRow) -> Result<Self> {
        Ok(Self {
            commit_seq: row.commit_seq,
            event: Event::try_from(row)?,
        })
    }
}

/// How a range resolved: the plain read it leaves (none when it selects
/// events by ID alone), the evaluation clock when it cut that read short,
/// and the events it selected by ID.
struct Range {
    bounds: Option<Bounds>,
    clock_cut: Option<Timestamp>,
    ids: Vec<Uuid>,
}

impl Range {
    fn plain(bounds: Option<Bounds>) -> Self {
        Self {
            bounds,
            clock_cut: None,
            ids: Vec::new(),
        }
    }
}

/// Resolve a range in the snapshot, adding to `reads` every span resolving it
/// covered beyond the plain read it leaves.
async fn resolve_range(
    conn: &mut PgConnection,
    query: &InputQuery,
    reads: &mut Vec<Read>,
) -> Result<Range> {
    Ok(match &query.range {
        InputRange::All { .. } => Range::plain(Some(Bounds::ALL)),
        InputRange::Window { start, end } => Range::plain(Bounds::window(*start, *end)),
        InputRange::Stored => {
            return Err(crate::Error::Invalid(
                "a stored-input range is resolved against the key's stored inputs".into(),
            ));
        }
        InputRange::Connected {
            kinds,
            at,
            end_field,
            gap_ns,
        } => {
            let (types, contains) = kind_arrays(kinds);
            let gap = gap_ns.to_string();
            // The chain is a run of neighbours in time order: an event can
            // join or split it only between the nearest events outside it.
            let bounds = sqlx::query!(
                r#"WITH RECURSIVE matching AS NOT MATERIALIZED (
                     SELECT e.id, e.ts_orig, coalesce((e.payload->>$3)::timestamptz, e.ts_orig) AS finish
                     FROM core.events e WHERE e.event_type=ANY($1)
                       AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                   WHERE k.event_type=e.event_type AND (k.contains = '{}'::jsonb OR (e.payload @> k.contains
                                     AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                                                     WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text))))
                       AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
                   ), chain(id, start, finish) AS (
                     SELECT id, ts_orig, finish FROM matching WHERE ts_orig=$4
                     UNION
                     SELECT n.id, n.ts_orig, n.finish
                     FROM chain c CROSS JOIN LATERAL (
                       (SELECT * FROM matching WHERE ts_orig<c.start ORDER BY ts_orig DESC, id LIMIT 1)
                       UNION ALL
                       (SELECT * FROM matching WHERE ts_orig>c.start ORDER BY ts_orig, id LIMIT 1)
                     ) n WHERE extract(epoch FROM n.ts_orig-c.finish) * 1000000000 < $5::text::numeric
                           AND extract(epoch FROM c.start-n.finish) * 1000000000 < $5::text::numeric)
                   , span AS (SELECT min(start) AS start, max(start) AS last, max(finish) AS finish FROM chain)
                   SELECT s.start, s.finish,
                     (SELECT max(m.ts_orig) FROM matching m WHERE m.ts_orig < s.start) AS "before",
                     (SELECT min(m.ts_orig) FROM matching m WHERE m.ts_orig > s.last) AS "after"
                   FROM span s"#,
                &types, &contains, *end_field, at.0, gap,
            ).fetch_one(&mut *conn).await?;
            let (Some(start), Some(end)) = (bounds.start, bounds.finish) else {
                reads.extend(
                    kinds
                        .iter()
                        .map(|kind| between(kind, Some(at.0), Some(at.0), false)),
                );
                return Ok(Range::plain(None));
            };
            reads.extend(
                kinds
                    .iter()
                    .map(|kind| between(kind, bounds.before, bounds.after, false)),
            );
            Range::plain(Some(Bounds {
                start: Some(start),
                end: Timestamp(end)
                    .unix_ns()
                    .checked_add(*gap_ns)
                    .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
                    .and_then(ceiling),
            }))
        }
        InputRange::IntervalEnvelope {
            kind,
            subject,
            start,
            end,
            gap_us,
        } => {
            let narrow_field = sinex_model::clock::IntervalKind::of(&kind.event_type)
                .and_then(|kind| kind.narrowed_by)
                .ok_or_else(|| {
                    crate::Error::Invalid("interval envelope needs a narrowing field".into())
                })?;
            let bounds = sqlx::query_file!(
                "src/derivations/sql/interval-envelope.sql",
                &kind.event_type,
                subject,
                narrow_field,
                equal_fields(kind),
                start.0,
                end.0,
                *gap_us,
            )
            .fetch_one(&mut *conn)
            .await?;
            // The envelope looks one gap beyond each edge it reaches.
            let gap = time::Duration::microseconds(*gap_us);
            let from = bounds
                .start
                .unwrap_or(start.0)
                .min(start.0)
                .checked_sub(gap);
            let until = bounds.until.map_or(end.0, |until| until.max(end.0));
            reads.push(between(kind, from, until.checked_add(gap), true));
            Range::plain(bounds.start.map(|start| Bounds {
                start: Some(start),
                end: bounds.until,
            }))
        }
        InputRange::IntervalGroup {
            kinds,
            start,
            end,
            through_next,
        } => {
            let (types, contains) = kind_arrays(kinds);
            let declared = crate::live_intervals::declared();
            let bounds = sqlx::query_file!(
                "src/derivations/sql/interval-group.sql",
                &types,
                &contains,
                start.0,
                end.0,
                through_next.map(|at| at.0),
                &declared.event_types,
                &declared.end_rules,
                &declared.end_fields,
            )
            .fetch_one(&mut *conn)
            .await?;
            let clock_cut = through_next.filter(|now| bounds.hi >= now.0);
            reads.extend(kinds.iter().map(|kind| {
                between(
                    kind,
                    Some(bounds.lo),
                    clock_cut.is_none().then_some(bounds.hi),
                    true,
                )
            }));
            Range {
                bounds: Some(Bounds {
                    start: Some(bounds.lo),
                    end: match clock_cut {
                        Some(now) => ceiling(now),
                        _ => first_after(Timestamp(bounds.hi)),
                    },
                }),
                clock_cut,
                ids: Vec::new(),
            }
        }
        InputRange::Extent { kinds } => {
            // Any event of these kinds can move the extent.
            reads.extend(kinds.iter().map(|kind| between(kind, None, None, false)));
            let (types, contains) = kind_arrays(kinds);
            let bounds = sqlx::query!(
                r#"SELECT min(e.ts_orig) AS start, max(e.ts_orig) AS finish
                   FROM core.events e WHERE e.event_type = ANY($1) AND e.ts_orig IS NOT NULL
                     AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                 WHERE k.event_type = e.event_type AND (k.contains = '{}'::jsonb OR (e.payload @> k.contains
                                   AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                                                   WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text))))
                     AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
                &types, &contains,
            ).fetch_one(&mut *conn).await?;
            let (Some(start), Some(end)) = (bounds.start, bounds.finish) else {
                return Ok(Range::plain(None));
            };
            Range::plain(Some(Bounds {
                start: Some(start),
                end: first_after(Timestamp(end)),
            }))
        }
        InputRange::StateTransitions { start, end, rule } => {
            let (Some(start), Some(end)) = (ceiling(*start), ceiling(*end)) else {
                return Ok(Range::plain(None));
            };
            let selection = state_transitions::resolve(conn, rule, start, end).await?;
            reads.extend(selection.reads);
            Range {
                bounds: None,
                clock_cut: None,
                ids: selection.ids,
            }
        }
        InputRange::UntilNext {
            start,
            after,
            kinds,
            now,
        } => {
            let from = first_after(after.unwrap_or(*start));
            let (types, contains) = kind_arrays(kinds);
            let end = sqlx::query_scalar!(
                r#"SELECT min(e.ts_orig) AS finish FROM core.events e
                   WHERE e.event_type = ANY($1) AND e.ts_orig >= $3
                     AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                 WHERE k.event_type = e.event_type AND (k.contains = '{}'::jsonb OR (e.payload @> k.contains
                                   AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                                                   WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text))))
                     AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
                &types, &contains, from,
            ).fetch_one(&mut *conn).await?;
            // Anything earlier than the boundary found, or any later one
            // when none was, would be the boundary instead.
            reads.extend(kinds.iter().map(|kind| between(kind, from, end, false)));
            let boundary = end.map(Timestamp);
            let clock_cut = boundary.is_none_or(|end| end > *now).then_some(*now);
            Range {
                bounds: Bounds::window(*start, boundary.unwrap_or(*now).min(*now)),
                clock_cut,
                ids: Vec::new(),
            }
        }
    })
}

/// Keep both event-time bounds on the index even in a generic plan. Unknown
/// times are a disjoint read, requested only for an unbounded selection.
/// The rows come in no particular order: [`read_window`] orders them with the
/// inputs it adds, and a sort of whole events here would spill to disk on
/// every read of a large window.
async fn read_range(
    conn: &mut PgConnection,
    w: &InputQuery,
    bounds: Bounds,
) -> Result<Vec<Committed>> {
    let (types, contains) = kind_arrays(&w.kinds);
    let reaching = match bounds.start {
        Some(start) => crate::live_intervals::reaching(conn, w, start, bounds.end).await?,
        None => Vec::new(),
    };
    let rows = sqlx::query_as!(EventRow, r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", CASE WHEN e.material_id IS NULL THEN core.event_parent_ids(e.id) END AS "parents?", e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_precision, e.ts_until, e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
           FROM (
             SELECT * FROM core.events
             WHERE event_type = ANY($1::text[])
               AND ts_orig >= coalesce($2::timestamptz, '-infinity')
               AND ts_orig < coalesce($3::timestamptz, 'infinity')
             UNION ALL
             SELECT * FROM core.events
             WHERE $5 AND event_type = ANY($1) AND ts_orig IS NULL
           ) e
           WHERE EXISTS (SELECT 1 FROM unnest($1::text[], $4::jsonb[]) AS k(event_type, contains)
                         WHERE k.event_type = e.event_type AND (k.contains = '{}'::jsonb OR (e.payload @> k.contains
                           AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                                           WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text))))
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
        &types,
        bounds.start,
        bounds.end,
        &contains,
        w.includes_unknown_times(),
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut out = Vec::with_capacity(reaching.len() + rows.len());
    for r in reaching.into_iter().chain(rows) {
        out.push(Committed::try_from(r)?);
    }
    Ok(out)
}

/// Live inputs, including neighbours and selected boundaries, sorted by
/// original time and commit order, with every span the read covered.
pub async fn read_window(conn: &mut PgConnection, w: &InputQuery) -> Result<Resolved> {
    let mut reads = Vec::new();
    let Range {
        bounds,
        clock_cut,
        mut ids,
    } = resolve_range(conn, w, &mut reads).await?;
    let mut refresh_at = None;
    let mut out = match bounds {
        Some(bounds) => {
            reads.extend(window_reads(
                w,
                (bounds.start.map(Timestamp), bounds.end.map(Timestamp)),
                clock_cut.is_some(),
            ));
            if let Some(now) = clock_cut {
                refresh_at = next_after(conn, &w.kinds, now).await?;
            }
            read_range(conn, w, bounds).await?
        }
        None => Vec::new(),
    };
    // Exact membership alone cannot prune compressed groups. Keep the ID
    // bounds close together and constrain the segment kinds as well.
    ids.sort_unstable();
    ids.dedup();
    for batch in ids.chunks(1024) {
        let rows = sqlx::query_as!(EventRow, r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", CASE WHEN e.material_id IS NULL THEN core.event_parent_ids(e.id) END AS "parents?", e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_precision, e.ts_until, e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
           FROM core.events e WHERE e.id = ANY($1)
             AND e.id >= $2 AND e.id <= $3 AND e.event_type = ANY($4)
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
        batch, batch[0], batch[batch.len()-1], &w.event_types(),
    ).fetch_all(&mut *conn).await?;
        for row in rows {
            out.push(Committed::try_from(row)?);
        }
    }
    if let Some(bounds) = bounds
        && (!w.before.is_empty() || !w.after.is_empty())
    {
        let mut seen: HashSet<EventId> = out.iter().map(|c| c.event.id).collect();
        let mut extra = Vec::new();
        for (n, after) in w
            .before
            .iter()
            .map(|n| (n, false))
            .chain(w.after.iter().map(|n| (n, true)))
        {
            for c in nearest(conn, bounds, n, after, &out, &mut reads).await? {
                if seen.insert(c.event.id) {
                    extra.push(c);
                }
            }
        }
        out.extend(extra);
    }
    out.sort_by_key(|c| (c.event.ts_orig.at, c.commit_seq));
    let mut seen = HashSet::new();
    reads.retain(|read| seen.insert(read.clone()));
    Ok(Resolved {
        inputs: out,
        reads,
        refresh_at,
    })
}

/// Fetch payloads in the order chosen by the page, preserving a restore's
/// position even when it differs from the event's original admission.
async fn read_inputs(
    conn: &mut PgConnection,
    rows: impl Iterator<Item = (i64, Uuid, String, Option<OffsetDateTime>)>,
    bytes: i64,
) -> Result<Vec<Committed>> {
    let selected: Vec<_> = rows
        .map(
            |(commit_seq, id, event_type, ts_orig)| crate::commit_log::Selected {
                commit_seq,
                event: Some(crate::commit_log::SelectedEvent {
                    id,
                    event_type,
                    ts_orig,
                }),
            },
        )
        .collect();
    let (events, _) = crate::commit_log::fetch_selected(conn, &selected, bytes).await?;
    events.into_iter().map(Committed::try_from).collect()
}

/// One window page: live events of a window without neighbours after
/// `after` in (`ts_orig`, commit order), at most `limit`, ending early once
/// their stored payloads pass `bytes` (the first is always read). Also how
/// many matched before the size bound.
async fn window_page(
    conn: &mut PgConnection,
    kinds: &[Kind],
    bounds: Bounds,
    after: Option<(OffsetDateTime, i64)>,
    limit: i64,
    bytes: i64,
) -> Result<(Vec<Committed>, i64)> {
    let (types, contains) = kind_arrays(kinds);
    let (after_ts, after_seq) = after.unzip();
    let rows = sqlx::query_file!(
        "src/derivations/sql/window_page.sql",
        &types,
        bounds.start.max(after_ts),
        bounds.end,
        &contains,
        after_ts,
        after_seq,
        limit,
        bytes,
    )
    .fetch_all(&mut *conn)
    .await?;
    let matched = rows.first().map_or(0, |r| r.matched);
    let out = read_inputs(
        conn,
        rows.into_iter()
            .map(|row| (row.commit_seq, row.id, row.event_type, row.ts_orig)),
        i64::MAX,
    )
    .await?;
    Ok((out, matched))
}

/// Windows read page by page, at most `page` rows and about `bytes` stored
/// payload bytes per query. Windows with the same
/// kinds and no neighbours, whose ranges touch or lie within one
/// window length of each other, share one paged query over their combined
/// range: one round trip per page for a run of adjacent keys (hours, days)
/// instead of one per key. Each
/// window is handed out as soon as the pages have passed its end, with exactly
/// what [`read_window`] returns for it, and its rows are then dropped, so a
/// reader holds about one page and the windows still open, never the whole
/// range. A window with neighbours is read alone.
pub struct Windows {
    page: i64,
    bytes: i64,
    /// What each paged window reads, handed out with its rows.
    reads: HashMap<usize, Vec<Read>>,
    alone: Vec<(usize, InputQuery)>,
    values: VecDeque<ValueGroup>,
    groups: VecDeque<Group>,
}

/// Adjacent windows read through one paged query.
struct Group {
    kinds: Vec<Kind>,
    union: Bounds,
    /// Windows not yet handed out, by start.
    open: Vec<(usize, Bounds)>,
    /// Rows read that an open window may still need, in reading order.
    rows: VecDeque<Committed>,
    after: Option<(OffsetDateTime, i64)>,
}

/// Windows with the same range and types, selecting string values of one
/// field, read all selected values in one paged query.
type ValueGroupKey = (Vec<String>, String, OffsetDateTime, OffsetDateTime);

struct ValueGroup {
    kinds: Vec<String>,
    field: String,
    start: OffsetDateTime,
    end: OffsetDateTime,
    open: BTreeMap<String, Vec<usize>>,
    rows: BTreeMap<String, Vec<Committed>>,
    after: Option<(String, OffsetDateTime, i64)>,
}

fn field_value(window: &InputQuery) -> Option<(&str, &str)> {
    let first = &window.kinds.first()?.equal;
    let [(field, Value::String(value))] = first.as_slice() else {
        return None;
    };
    window
        .kinds
        .iter()
        .all(|kind| &kind.equal == first)
        .then_some((field, value))
}

fn paged_bounds(query: &InputQuery) -> Option<Bounds> {
    if !query.before.is_empty() || !query.after.is_empty() || !query.intervals.is_empty() {
        return None;
    }
    match query.range {
        InputRange::Window { start, end } => Bounds::window(start, end),
        InputRange::All {
            unknown_times: false,
        } => Some(Bounds::ALL),
        _ => None,
    }
}

impl ValueGroup {
    async fn next(
        &mut self,
        conn: &mut PgConnection,
        page: i64,
        bytes: i64,
    ) -> Result<Vec<(usize, Vec<Committed>)>> {
        let values: Vec<_> = self.open.keys().cloned().collect();
        let (after_value, after_ts, after_seq) = self
            .after
            .clone()
            .map(|(value, ts, seq)| (Some(value), Some(ts), Some(seq)))
            .unwrap_or_default();
        let rows = sqlx::query_file!(
            "src/derivations/sql/value_page.sql",
            &values,
            self.field,
            &self.kinds,
            self.start,
            self.end,
            after_value,
            after_ts,
            after_seq,
            page,
            bytes,
        )
        .fetch_all(&mut *conn)
        .await?;
        let matched = rows.first().map_or(0, |row| row.matched);
        let finished = matched < page && rows.len() as i64 == matched;
        let mut events = read_inputs(
            conn,
            rows.iter()
                .map(|row| (row.commit_seq, row.id, row.event_type.clone(), row.ts_orig)),
            i64::MAX,
        )
        .await?
        .into_iter()
        .map(|row| (row.event.id.0, row))
        .collect::<HashMap<_, _>>();
        for row in rows {
            let Some(event) = events.remove(&row.id) else {
                continue;
            };
            self.after = Some((
                row.value.clone(),
                row.ts_orig.expect("window time"),
                row.commit_seq,
            ));
            self.rows.entry(row.value).or_default().push(event);
        }
        let complete: Vec<_> = self
            .open
            .keys()
            .filter(|value| {
                finished
                    || self
                        .after
                        .as_ref()
                        .is_some_and(|(last, _, _)| *value < last)
            })
            .cloned()
            .collect();
        let mut done = Vec::new();
        for value in complete {
            let rows = self.rows.remove(&value).unwrap_or_default();
            let indices = self.open.remove(&value).expect("open value");
            if let Some((&last, shared)) = indices.split_last() {
                done.extend(shared.iter().map(|&index| (index, rows.clone())));
                done.push((last, rows));
            }
        }
        Ok(done)
    }
}

impl Windows {
    pub fn new(windows: Vec<InputQuery>, page: i64, bytes: i64) -> Self {
        let mut alone = Vec::new();
        let mut value_groups: BTreeMap<ValueGroupKey, ValueGroup> = BTreeMap::new();
        let mut plain = HashMap::<Vec<Kind>, Vec<(usize, Bounds)>>::new();
        let mut reads = HashMap::new();
        for (index, window) in windows.into_iter().enumerate() {
            let Some(bounds) = paged_bounds(&window) else {
                alone.push((index, window));
                continue;
            };
            reads.insert(
                index,
                window_reads(
                    &window,
                    (bounds.start.map(Timestamp), bounds.end.map(Timestamp)),
                    false,
                ),
            );
            let (Some(start), Some(end), Some((field, value))) =
                (bounds.start, bounds.end, field_value(&window))
            else {
                plain.entry(window.kinds).or_default().push((index, bounds));
                continue;
            };
            let mut kinds = window.event_types();
            kinds.sort();
            let group = value_groups
                .entry((kinds.clone(), field.to_owned(), start, end))
                .or_insert_with(|| ValueGroup {
                    kinds,
                    field: field.to_owned(),
                    start,
                    end,
                    open: Default::default(),
                    rows: Default::default(),
                    after: None,
                });
            group.open.entry(value.to_owned()).or_default().push(index);
        }
        // Chain nearby ranges of the same kinds. Keep unbounded reads separate.
        let mut groups = VecDeque::new();
        for (kinds, mut ranges) in plain {
            ranges.sort_by_key(|(_, bounds)| bounds.start);
            let mut remaining = ranges.as_slice();
            while let Some(&(_, mut union)) = remaining.first() {
                let mut count = 1;
                if let (Some(start), Some(mut end)) = (union.start, union.end) {
                    let mut len = end - start;
                    for (_, next) in &remaining[1..] {
                        let (Some(next_start), Some(next_end)) = (next.start, next.end) else {
                            break;
                        };
                        if next_start - end > len {
                            break;
                        }
                        end = end.max(next_end);
                        len = len.max(next_end - next_start);
                        count += 1;
                    }
                    union.end = Some(end);
                }
                let (open, tail) = remaining.split_at(count);
                groups.push_back(Group {
                    kinds: kinds.clone(),
                    union,
                    open: open.to_vec(),
                    rows: VecDeque::new(),
                    after: None,
                });
                remaining = tail;
            }
        }
        // A randomized hash iteration order must not determine which keys run first.
        groups
            .make_contiguous()
            .sort_by_key(|group| group.open[0].0);
        Self {
            page: page.max(1),
            bytes,
            reads,
            alone,
            values: value_groups.into_values().collect(),
            groups,
        }
    }

    /// The next windows whose rows are complete, by their index in the list
    /// given to [`Windows::new`]; `None` once every window was handed out.
    pub async fn next(
        &mut self,
        conn: &mut PgConnection,
    ) -> Result<Option<Vec<(usize, Resolved)>>> {
        if let Some((i, query)) = self.alone.pop() {
            return Ok(Some(vec![(i, read_window(conn, &query).await?)]));
        }
        let Some(done) = self.next_paged(conn).await? else {
            return Ok(None);
        };
        Ok(Some(
            done.into_iter()
                .map(|(i, inputs)| {
                    let reads = self.reads.remove(&i).unwrap_or_default();
                    (
                        i,
                        Resolved {
                            inputs,
                            reads,
                            refresh_at: None,
                        },
                    )
                })
                .collect(),
        ))
    }

    async fn next_paged(
        &mut self,
        conn: &mut PgConnection,
    ) -> Result<Option<Vec<(usize, Vec<Committed>)>>> {
        while let Some(group) = self.values.front_mut() {
            if group.open.is_empty() {
                self.values.pop_front();
                continue;
            }
            let done = group.next(conn, self.page, self.bytes).await?;
            if !done.is_empty() {
                return Ok(Some(done));
            }
        }
        while let Some(group) = self.groups.front_mut() {
            if group.open.is_empty() {
                self.groups.pop_front();
                continue;
            }
            let (page, matched) = window_page(
                conn,
                &group.kinds,
                group.union,
                group.after,
                self.page,
                self.bytes,
            )
            .await?;
            // Finished only when the count bound was not reached and the size
            // bound cut nothing off.
            let finished = matched < self.page && page.len() as i64 == matched;
            if let Some(last) = page.last() {
                group.after = last.event.ts_orig.at.map(|t| (t.0, last.commit_seq));
            }
            group.rows.extend(page);
            // Rows come in time order, so a window ending at or before the
            // last row read has all of its rows.
            let reached = group.rows.back().and_then(|c| c.event.ts_orig.at);
            let mut done = Vec::new();
            group.open.retain(|&(i, w)| {
                if !finished && !w.end.is_some_and(|end| reached.is_some_and(|t| end <= t.0)) {
                    return true;
                }
                let inside = |c: &&Committed| {
                    c.event.ts_orig.at.is_some_and(|t| {
                        w.start.is_none_or(|start| t.0 >= start)
                            && w.end.is_none_or(|end| t.0 < end)
                    })
                };
                done.push((i, group.rows.iter().filter(inside).cloned().collect()));
                false
            });
            if let Some(start) = group.open.iter().map(|(_, w)| w.start).min().flatten() {
                while group
                    .rows
                    .front()
                    .is_some_and(|c| c.event.ts_orig.at.is_none_or(|t| t.0 < start))
                {
                    group.rows.pop_front();
                }
            } else if group.open.is_empty() {
                group.rows.clear();
            }
            if !done.is_empty() {
                return Ok(Some(done));
            }
        }
        Ok(None)
    }
}

async fn nearest(
    conn: &mut PgConnection,
    bounds: Bounds,
    n: &Neighbour,
    after: bool,
    window_events: &[Committed],
    reads: &mut Vec<Read>,
) -> Result<Vec<Committed>> {
    let mut filters = BTreeMap::<String, Vec<Value>>::new();
    for kind in &n.kinds {
        if let Some(equal) = equal_fields(kind) {
            filters
                .entry(kind.event_type.clone())
                .or_default()
                .push(equal);
        }
    }
    let (types, contains): (Vec<_>, Vec<_>) = filters
        .into_iter()
        .map(|(kind, predicates)| (kind, Value::Array(predicates)))
        .unzip();
    let Some(edge) = (if after { bounds.end } else { bounds.start }) else {
        return Ok(vec![]);
    };
    let mut out = Vec::new();
    let mut reach: HashMap<Option<&Value>, Option<i128>> = HashMap::new();
    if let Some(per) = n.per {
        // Each value with how far its read may go: the far bound of the
        // value's lifetime on this side, or none without a lifetime.
        for c in window_events
            .iter()
            .filter(|c| n.kinds.iter().any(|k| k.event_type == c.event.event_type))
        {
            let Some(value) = c.event.payload.get(per).filter(|value| !value.is_null()) else {
                continue;
            };
            let far = match (n.lifetime, value.as_str(), c.event.ts_orig.at) {
                (Some(lifetime), Some(token), Some(t)) => {
                    let (lo, hi) = lifetime.bounds(token, t.unix_ns(), &c.event.payload);
                    Some(if after { hi } else { lo })
                }
                _ => None,
            };
            let entry = reach.entry(Some(value)).or_insert(far);
            *entry = match (*entry, far) {
                (Some(a), Some(b)) => Some(if after { a.max(b) } else { a.min(b) }),
                _ => None,
            };
        }
    } else {
        // One unrestricted range for a request without a grouping field.
        reach.insert(None, None);
    }
    if reach.is_empty() {
        return Ok(out);
    }
    // Each value's read is the range [from, until) on the
    // `(event_type, ts_orig)` index: from the edge to the lifetime's
    // end after the window, from the lifetime's start to the edge
    // before it. Without a lifetime the range runs to the end of
    // time on that side.
    let mut values = Vec::with_capacity(reach.len());
    let mut limits = Vec::with_capacity(reach.len());
    for (value, far) in reach {
        values.push(value.cloned().unwrap_or(Value::Null));
        let far = far.and_then(|ns| Timestamp::from_unix_ns(ns).ok());
        limits.push(far.and_then(if after { first_after } else { ceiling }));
    }
    let sql = neighbour_sql(edge);
    let rows = sqlx::query_as::<_, EventRow>(&sql)
        .bind(&types)
        .bind(after)
        .bind(&contains)
        .bind(&values)
        .bind(n.per)
        .bind(i64::from(n.count))
        .bind(&limits)
        .persistent(false)
        .fetch_all(&mut *conn)
        .await?;
    // The database only orders each single-kind seek. Merge the limited
    // candidates here without asking a generic plan to sort event history.
    let mut groups = HashMap::<Value, Vec<Committed>>::new();
    for row in rows {
        let row = Committed::try_from(row)?;
        let value = n
            .per
            .map_or(Value::Null, |per| row.event.payload[per].clone());
        groups.entry(value).or_default().push(row);
    }
    for (index, value) in values.iter().enumerate() {
        let mut group = groups.remove(value).unwrap_or_default();
        group.sort_unstable_by_key(|row| (row.event.ts_orig.at, row.commit_seq));
        if !after {
            group.reverse();
        }
        group.truncate(n.count as usize);
        let far = if group.len() >= n.count as usize {
            group
                .last()
                .and_then(|row| row.event.ts_orig.at.map(|t| t.0))
        } else {
            limits[index]
        };
        out.extend(group);
        for kind in &n.kinds {
            let mut kind = kind.clone();
            if let Some(per) = n.per {
                kind.equal.push((per.to_owned(), value.clone()));
            }
            reads.push(if after {
                between(&kind, Some(edge), far, false)
            } else {
                between(&kind, far, Some(edge), false)
            });
        }
    }
    Ok(out)
}

/// Timescale excludes compressed chunks when planning a Merge Append only
/// if it can see the time boundary. Specialize just that typed value and
/// leave all selectors as parameters. Do not cache a statement per instant.
fn neighbour_sql(edge: OffsetDateTime) -> String {
    let micros = edge.unix_timestamp_nanos() / 1000;
    let edge =
        format!("((TIMESTAMP 'epoch' + INTERVAL '{micros} microseconds') AT TIME ZONE 'UTC')");
    format!(
        r#"SELECT x.*, CASE WHEN x.material_id IS NULL THEN core.event_parent_ids(x.id) END AS parents, (SELECT replace_rule FROM registry.event_types k WHERE k.name=x.event_type AND k.version=x.kind_version) AS replace_rule
           FROM unnest($4::jsonb[], $7::timestamptz[]) AS v(val, far_at)
           CROSS JOIN unnest($1::text[], $3::jsonb[]) AS wanted(event_type, filters)
           CROSS JOIN LATERAL (
               WITH matching AS NOT MATERIALIZED (
                 SELECT e.* FROM core.events e
                 WHERE e.event_type = wanted.event_type
                   AND ($5::text IS NULL OR (e.payload->$5::text)::text = v.val::text)
                   AND EXISTS (SELECT FROM jsonb_array_elements(wanted.filters) k(contains)
                               WHERE (k.contains = '{{}}'::jsonb OR (e.payload @> k.contains
                                 AND NOT EXISTS (SELECT FROM jsonb_each(k.contains) f
                                                 WHERE (e.payload->f.key)::text IS DISTINCT FROM f.value::text))))
                   -- Keep this lookup correlated. An anti-join can discard
                   -- index order and sort the entire history before LIMIT.
                   AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id OFFSET 0)
               )
               (SELECT * FROM matching WHERE $2 AND ts_orig >= {edge} AND ts_orig < coalesce(v.far_at, 'infinity') ORDER BY ts_orig ASC LIMIT $6)
               UNION ALL
               (SELECT * FROM matching WHERE NOT $2 AND ts_orig < {edge} AND ts_orig >= coalesce(v.far_at, '-infinity') ORDER BY ts_orig DESC LIMIT $6)
           ) x"#
    )
}

/// Where a per-event pass has reached: a commit position and the last input
/// covered within it, `None` covering the whole position. Several readings
/// share one position (a restore batch), so the position alone cannot resume
/// a page or writer batch that ended inside it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cursor {
    pub seq: i64,
    pub after: Option<Uuid>,
}

impl Cursor {
    /// The whole of `seq` and everything before it.
    pub fn through(seq: i64) -> Self {
        Self { seq, after: None }
    }

    /// Just past `committed`.
    pub fn past(committed: &Committed) -> Self {
        Self {
            seq: committed.commit_seq,
            after: Some(committed.event.id.0),
        }
    }

    /// Whether `committed` is after this cursor.
    pub fn before(&self, committed: &Committed) -> bool {
        (committed.commit_seq, committed.event.id.0) > (self.seq, self.after.unwrap_or(Uuid::max()))
    }
}

/// Trials and key discovery enumerate live admissions. Production follows
/// all changes that make an input visible, including each restore.
#[derive(Clone, Copy)]
pub enum InputStream {
    Admissions,
    Changes,
}

impl InputStream {
    pub async fn page(
        self,
        conn: &mut PgConnection,
        event_types: &[String],
        after: Cursor,
        limit: i64,
        bytes: i64,
    ) -> Result<Vec<Committed>> {
        // A generic commit bound can make PostgreSQL read every chunk's
        // kind index before discovering an empty tail. As for neighbours,
        // specialize only the typed edge and retain no statement per page.
        let sql = format!(
            include_str!("derivations/sql/after_seq.sql"),
            seq = after.seq
        );
        let rows = sqlx::query_as(&sql)
            .bind(event_types)
            .bind(limit)
            .bind(after.after)
            .bind(matches!(self, Self::Changes))
            .persistent(false)
            .fetch_all(&mut *conn)
            .await?;
        read_inputs(conn, rows.into_iter(), bytes).await
    }
}

/// A live input is behind if either admission or its latest restore is
/// beyond production. A cursor can be partway through one restore.
pub async fn behind(
    conn: &mut PgConnection,
    cursor: Cursor,
    inputs: &[Committed],
) -> Result<HashSet<Uuid>> {
    let ids: Vec<_> = inputs
        .iter()
        .filter(|row| !cursor.before(row))
        .map(|row| row.event.id.0)
        .collect();
    let mut behind: HashSet<_> = inputs
        .iter()
        .filter(|row| cursor.before(row))
        .map(|row| row.event.id.0)
        .collect();
    if !ids.is_empty() {
        behind.extend(
            sqlx::query_scalar!(
                "SELECT DISTINCT event_id FROM audit.archive_changes
             WHERE event_id = ANY($1) AND NOT archived AND (commit_seq, event_id) > ($2, $3)",
                &ids,
                cursor.seq,
                cursor.after.unwrap_or(Uuid::max())
            )
            .fetch_all(conn)
            .await?,
        );
    }
    Ok(behind)
}

/// A partial trial has at least one bound. Only an absent range covers
/// all inputs, including those with no known event time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputTimes {
    Since(Timestamp),
    Until(Timestamp),
    Between(Timestamp, Timestamp),
}

impl InputTimes {
    pub fn from_bounds(since: Option<Timestamp>, until: Option<Timestamp>) -> Option<Self> {
        match (since, until) {
            (Some(start), Some(end)) => Some(Self::Between(start, end)),
            (Some(start), None) => Some(Self::Since(start)),
            (None, Some(end)) => Some(Self::Until(end)),
            (None, None) => None,
        }
    }

    pub fn bounds(self) -> (Option<Timestamp>, Option<Timestamp>) {
        match self {
            Self::Since(start) => (Some(start), None),
            Self::Until(end) => (None, Some(end)),
            Self::Between(start, end) => (Some(start), Some(end)),
        }
    }
}

/// A partial recompute reads starting instants, without overlaps or neighbours.
pub async fn inputs_in_time_range(
    conn: &mut PgConnection,
    event_types: &[String],
    range: InputTimes,
    after: Option<(Timestamp, i64)>,
    limit: i64,
    bytes: i64,
) -> Result<Vec<Committed>> {
    let (from, until) = range.bounds();
    let (from, position) = after.map_or((from, i64::MIN), |(at, seq)| (Some(at), seq));
    let start = from.and_then(ceiling);
    if from.is_some() && start.is_none() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_file!(
        "src/derivations/sql/inputs_in_time_range.sql",
        event_types,
        start,
        until.and_then(ceiling),
        position,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    read_inputs(
        conn,
        rows.into_iter()
            .map(|row| (row.commit_seq, row.id, row.event_type, Some(row.ts_orig))),
        bytes,
    )
    .await
}

/// Stored output-order maxima for the requested producers, without reading history.
pub async fn reading_orders(
    conn: &mut PgConnection,
    producers: &[String],
) -> Result<BTreeMap<String, i64>> {
    if producers.is_empty() {
        return Ok(BTreeMap::new());
    }
    Ok(
        sqlx::query_file!("src/derivations/reading_orders.sql", producers)
            .fetch_all(conn)
            .await?
            .into_iter()
            .map(|r| (r.name, r.order))
            .collect(),
    )
}

/// The highest commit sequence so far.
pub async fn head(conn: &mut PgConnection) -> Result<i64> {
    Ok(
        sqlx::query_scalar!("SELECT value FROM core.counters WHERE name = 'commit_seq'")
            .fetch_one(&mut *conn)
            .await?,
    )
}

/// Dirty keys of `derivations`, oldest dirt first. Keys a running operation
/// holds wait for its end. `held` is read again after the rows: a batch that
/// committed between the first reading and the query made its hold visible
/// before its rows. Every key of a derivation whose version switch is
/// unfinished waits; that hold is read in the same snapshot as the rows.
pub async fn dirty(
    conn: &mut PgConnection,
    derivations: &[String],
    held: &crate::HeldKeys,
    limit: i64,
) -> Result<Vec<DirtyKey>> {
    let holds = held.now();
    let mut rows = sqlx::query_as!(
        DirtyKey,
        r#"SELECT derivation, key, last_dirty_seq FROM derivation.dirty d
           WHERE derivation = ANY($1)
             AND last_dirty_seq <> ALL($3::bigint[])
             AND NOT EXISTS (SELECT 1 FROM core.operations o
               WHERE o.kind='producer_switch' AND o.result IS NULL
                 AND o.start_seq IS NOT NULL
                 AND o.scope->>'derivation'=d.derivation)
             AND NOT EXISTS (SELECT 1 FROM derivation.refusals f
               WHERE f.derivation=d.derivation AND f.input=jsonb_build_object('key',d.key)
                 AND f.input_seq>=d.last_dirty_seq)
           ORDER BY first_dirty_seq, derivation LIMIT $2"#,
        derivations,
        limit,
        &holds.positions,
    )
    .fetch_all(&mut *conn)
    .await?;
    let holds = held.now();
    rows.retain(|key| !holds.positions.contains(&key.last_dirty_seq));
    Ok(rows)
}

/// A whole-history recompute a derivation owes: recorded by the upgrade that
/// introduced recorded reads, so every key records what it reads. It stays
/// unsettled, and status says so, until its keys are marked.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingRecompute {
    pub derivation: String,
    pub operation: Uuid,
}

pub async fn pending_recomputes(conn: &mut PgConnection) -> Result<Vec<PendingRecompute>> {
    Ok(sqlx::query_as!(
        PendingRecompute,
        r#"SELECT scope->>'derivation' AS "derivation!", id AS operation FROM core.operations
           WHERE kind = 'derivation_recompute' AND result IS NULL ORDER BY start_seq, id"#,
    )
    .fetch_all(conn)
    .await?)
}

/// End a pending recompute in the transaction that marks its last keys.
pub(crate) async fn settle_recompute(
    conn: &mut PgConnection,
    derivation: &str,
    operation: Uuid,
) -> Result<()> {
    let ended = sqlx::query!(
        "UPDATE core.operations SET result = 'ok',
           end_seq = (SELECT value FROM core.counters WHERE name = 'commit_seq')
         WHERE id = $1 AND kind = 'derivation_recompute' AND result IS NULL
           AND scope->>'derivation' = $2",
        operation,
        derivation,
    )
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if ended == 0 {
        return Err(crate::Error::Invalid(format!(
            "{derivation}: no pending recompute {operation}"
        )));
    }
    Ok(())
}

/// A pending key whose deadline has passed.
#[derive(Clone, Debug, PartialEq)]
pub struct Waiting {
    pub derivation: String,
    pub key: Value,
    pub since: Timestamp,
}

/// The pending keys of `derivations` whose deadline is at or before `now`,
/// by derivation and oldest first, in one query for every derivation of a
/// pass. Inputs that change a pending key mark it through its reads.
/// A deadline does not override a hold: a key dirtied at a position a running
/// operation holds, and every key of a derivation whose version switch is
/// unfinished, wait as [`dirty`] keys do.
pub async fn waiting(
    conn: &mut PgConnection,
    derivations: &[String],
    held: &crate::HeldKeys,
    now: time::OffsetDateTime,
) -> Result<Vec<Waiting>> {
    if derivations.is_empty() {
        return Ok(Vec::new());
    }
    let holds = held.now();
    let rows = sqlx::query!(
        r#"SELECT w.derivation, w.key, w.since FROM derivation.waiting w
           WHERE w.derivation = ANY($1::text[]) AND w.refresh_at <= $2
             AND NOT EXISTS (SELECT 1 FROM derivation.refusals f
               WHERE f.derivation = w.derivation AND f.input = jsonb_build_object('key', w.key))
             AND NOT EXISTS (SELECT 1 FROM derivation.dirty d
               WHERE d.derivation = w.derivation AND d.key = w.key
                 AND d.last_dirty_seq = ANY($3::bigint[]))
             AND NOT EXISTS (SELECT 1 FROM core.operations o
               WHERE o.kind = 'producer_switch' AND o.result IS NULL
                 AND o.start_seq IS NOT NULL AND o.scope->>'derivation' = w.derivation)
           ORDER BY w.derivation, w.since, w.key"#,
        derivations,
        now,
        &holds.positions,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut rows: Vec<Waiting> = rows
        .into_iter()
        .map(|r| Waiting {
            derivation: r.derivation,
            key: r.key,
            since: Timestamp(r.since),
        })
        .collect();
    // As in [`dirty`]: a hold committed while the query ran was visible first.
    let holds = held.now();
    if !holds.positions.is_empty() && !rows.is_empty() {
        let (names, keys): (Vec<String>, Vec<Value>) = rows
            .iter()
            .map(|w| (w.derivation.clone(), w.key.clone()))
            .unzip();
        let held_now: HashSet<(String, String)> = sqlx::query!(
            r#"SELECT p.derivation AS "derivation!", p.key AS "key!"
               FROM unnest($1::text[], $2::jsonb[]) AS p(derivation, key)
               WHERE EXISTS (SELECT 1 FROM derivation.dirty d
                 WHERE d.derivation = p.derivation AND d.key = p.key
                   AND d.last_dirty_seq = ANY($3::bigint[]))"#,
            &names,
            &keys,
            &holds.positions,
        )
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(|r| (r.derivation, r.key.to_string()))
        .collect();
        rows.retain(|w| !held_now.contains(&(w.derivation.clone(), w.key.to_string())));
    }
    Ok(rows)
}

/// The events stored as inputs of `keys`: for each, the events its key
/// function named it for, archived ones included.
pub async fn stored_inputs(
    conn: &mut PgConnection,
    derivation: &str,
    keys: &[Value],
) -> Result<Vec<(Value, Uuid)>> {
    Ok(sqlx::query!(
        r#"SELECT k.key AS "key!", i.event_id FROM unnest($2::jsonb[]) AS k(key)
           JOIN derivation.inputs i ON i.derivation = $1 AND i.key_hash = md5(k.key::text)::uuid"#,
        derivation,
        keys,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|r| (r.key, r.event_id))
    .collect())
}

/// Every key `derivation` has outputs under, so a recompute also reaches
/// keys its current key function no longer produces (a new version that
/// keys its windows differently).
pub async fn output_keys(conn: &mut PgConnection, derivation: &str) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar!(
        r#"SELECT DISTINCT key AS "key!" FROM derivation.outputs WHERE derivation = $1
        UNION SELECT input->'key' AS "key!" FROM derivation.refusals WHERE derivation=$1 AND input ? 'key' "#,
        derivation
    )
    .fetch_all(&mut *conn)
    .await?)
}

/// The live outputs a key last produced. The read visits the key's members
/// and the batches that hold them, whatever else the store holds.
pub async fn outputs(conn: &mut PgConnection, derivation: &str, key: &Value) -> Result<Vec<Event>> {
    let rows = sqlx::query_file_as!(
        EventRow,
        "src/derivations/sql/key_outputs.sql",
        derivation,
        key,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(Event::try_from(r)?);
    }
    Ok(out)
}

/// A stored output's value and the identity needed to compare it or retain
/// its read context. Reading this projection does not visit its lineage.
#[derive(Debug)]
pub struct OutputValue {
    pub id: EventId,
    pub event_type: String,
    pub equivalence_key: Option<String>,
    pub class: sinex_model::Class,
    pub payload: Value,
}

/// Whether `version` of `derivation` produced a live output under `key`. A
/// key the current version cannot decode is an obsolete shape to retire when
/// only other versions wrote under it, and a defect to refuse when this
/// version did.
pub async fn key_has_live_output_of_version(
    conn: &mut PgConnection,
    derivation: &str,
    key: &Value,
    version: u32,
) -> Result<bool> {
    Ok(sqlx::query_scalar!(
        r#"SELECT EXISTS (
             SELECT 1 FROM derivation.outputs o
             JOIN core.events e ON e.id = o.event_id
             JOIN core.runs r ON r.id = e.run_id
             JOIN core.manifests m ON m.id = r.manifest_id
             WHERE o.derivation = $1 AND o.key = $2 AND o.selected IS NOT FALSE
               AND m.version = $3
               AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = o.event_id)
           ) AS "owned!""#,
        derivation,
        key,
        version.to_string(),
    )
    .fetch_one(conn)
    .await?)
}

pub async fn key_output_values(
    conn: &mut PgConnection,
    derivation: &str,
    key: &Value,
) -> Result<Vec<OutputValue>> {
    sqlx::query!(
        r#"WITH live AS MATERIALIZED (
             SELECT o.event_id FROM derivation.outputs o
             WHERE o.derivation = $1 AND o.key = $2 AND o.selected IS NOT FALSE
               AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = o.event_id)
           )
           SELECT e.id, e.event_type, e.equivalence_key, e.class, e.payload
           FROM core.events e
           WHERE e.source = $1
             AND e.id >= (SELECT event_id FROM live ORDER BY event_id LIMIT 1)
             AND e.id <= (SELECT event_id FROM live ORDER BY event_id DESC LIMIT 1)
             AND e.id = ANY(ARRAY(SELECT event_id FROM live))
           ORDER BY e.ts_orig, e.commit_seq"#,
        derivation,
        key,
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|row| {
        Ok(OutputValue {
            id: EventId(row.id),
            event_type: row.event_type,
            equivalence_key: row.equivalence_key,
            class: crate::event_row::stored(&row.class, "class")?,
            payload: row.payload,
        })
    })
    .collect()
}

/// Which of the given outputs cite the same direct parents. Block order and
/// duplicate occurrences matter to citations, but not to this set test.
pub async fn same_parent_membership(
    conn: &mut PgConnection,
    outputs: &[EventId],
    parents: &[EventId],
) -> Result<HashSet<EventId>> {
    let outputs: Vec<_> = outputs.iter().map(|id| id.0).collect();
    let parents: Vec<_> = parents.iter().map(|id| id.0).collect();
    Ok(sqlx::query_scalar!(
        r#"WITH roots AS MATERIALIZED (SELECT DISTINCT unnest($2::uuid[]) AS id),
           block_sets AS (
             SELECT child, array_agg(DISTINCT block ORDER BY block) AS blocks
             FROM core.event_parent_block WHERE child = ANY($1::uuid[]) GROUP BY child
           ), candidates AS (
             SELECT array_agg(child) AS children, blocks FROM block_sets GROUP BY blocks
           )
           SELECT unnest(c.children) AS "id!" FROM candidates c
           WHERE NOT EXISTS (
             SELECT 1 FROM roots r FULL JOIN (
               SELECT DISTINCT unnest(b.members) AS id
               FROM core.parent_block b WHERE b.id = ANY(c.blocks)
             ) p USING (id)
             WHERE r.id IS NULL OR p.id IS NULL
           )"#,
        &outputs,
        &parents,
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(EventId)
    .collect())
}

/// The current outputs citing one per-event input.
pub async fn children_outputs(
    conn: &mut PgConnection,
    derivation: &str,
    input: sinex_model::EventId,
) -> Result<Vec<Event>> {
    let rows = sqlx::query_as!(EventRow, r#"WITH children AS MATERIALIZED (SELECT child FROM core.event_children_of($2))
           SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", CASE WHEN e.material_id IS NULL THEN core.event_parent_ids(e.id) END AS "parents?", e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_precision, e.ts_until, e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
           FROM core.events e
           WHERE e.source=$1
             AND e.id >= (SELECT child FROM children ORDER BY child LIMIT 1)
             AND e.id <= (SELECT child FROM children ORDER BY child DESC LIMIT 1)
             AND e.id = ANY(ARRAY(SELECT child FROM children))
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
           ORDER BY e.ts_orig,e.commit_seq"#, derivation,input.0)
        .fetch_all(conn).await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(Event::try_from(row)?);
    }
    Ok(out)
}

/// The producer versions that made the selected inputs, including mixed histories.
pub async fn producer_versions(
    conn: &mut PgConnection,
    inputs: &[sinex_model::EventId],
) -> Result<Value> {
    let ids: Vec<uuid::Uuid> = inputs.iter().map(|input| input.0).collect();
    let rows = sqlx::query!(
        // Visit each shared block once across the selected ancestry. Every
        // event in the closure contributes once, regardless of repetitions.
        r#"WITH RECURSIVE visited(event_id, block_id) AS (
               SELECT unnest($1::uuid[]), NULL::bigint
               UNION SELECT p.event_id, p.block_id
               FROM visited v CROSS JOIN LATERAL (
                 SELECT NULL::uuid AS event_id, l.block AS block_id
                 FROM core.event_parent_block l WHERE l.child = v.event_id
                 UNION ALL
                 SELECT unnest(b.members), NULL::bigint
                 FROM core.parent_block b WHERE b.id = v.block_id
               ) p
           ), selected AS (
               SELECT event_id AS id FROM visited WHERE event_id IS NOT NULL
           )
           SELECT e.source AS producer,m.name AS "manifest?",m.version AS "version?",
                  m.build AS "build?",material.parser AS "parser?",
                  material.parser_version AS "parser_version?",count(*)::bigint AS "events!"
           FROM core.events e
           LEFT JOIN core.runs r ON r.id=e.run_id
           LEFT JOIN core.manifests m ON m.id=r.manifest_id
           LEFT JOIN raw.materials material ON material.id=e.material_id
           WHERE e.id >= (SELECT id FROM selected ORDER BY id LIMIT 1)
             AND e.id <= (SELECT id FROM selected ORDER BY id DESC LIMIT 1)
             AND e.id = ANY(ARRAY(SELECT id FROM selected))
           GROUP BY e.source,m.name,m.version,m.build,material.parser,material.parser_version
           ORDER BY e.source,m.name,m.version,m.build,material.parser,material.parser_version"#,
        &ids
    )
    .fetch_all(conn)
    .await?;
    Ok(serde_json::json!(
        rows.into_iter()
            .map(
                |row| serde_json::json!({"producer":row.producer,"manifest":row.manifest,
            "version":row.version,"build":row.build,"parser":row.parser,
            "parser_version":row.parser_version,"events":row.events})
            )
            .collect::<Vec<_>>()
    ))
}

/// The name a per-event derivation reads the commit order under, in
/// `core.consumer_positions`.
pub fn consumer(derivation: &str) -> String {
    format!("derivation/{derivation}")
}

/// Where a per-event derivation has read to.
pub async fn position(conn: &mut PgConnection, derivation: &str) -> Result<i64> {
    crate::commit_log::consumer_position(conn, &consumer(derivation)).await
}

/// A per-event derivation's [`Cursor`].
pub async fn cursor(conn: &mut PgConnection, derivation: &str) -> Result<Cursor> {
    Ok(sqlx::query!(
        "SELECT commit_seq, after_event FROM core.consumer_positions WHERE consumer = $1",
        consumer(derivation)
    )
    .fetch_optional(&mut *conn)
    .await?
    .map_or_else(Cursor::default, |row| Cursor {
        seq: row.commit_seq,
        after: row.after_event,
    }))
}

/// Reset a per-event producer only as part of an explicit version switch.
/// Its largest output order stays, so the outputs it admits next are newer
/// than every earlier one.
pub async fn reset_position(conn: &mut PgConnection, derivation: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE core.consumer_positions SET commit_seq = 0, after_event = NULL, updated_at = now() WHERE consumer = $1",
        consumer(derivation)
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// A stored comparison: what a recompute of `derivation` at `version` would
/// change.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredComparison {
    pub id: i64,
    pub derivation: String,
    pub version: i64,
    pub range: Option<InputTimes>,
    pub made_at: Timestamp,
    pub keys: i64,
    pub unchanged: i64,
    pub added: i64,
    pub changed: i64,
    pub removed: i64,
    pub examples: Value,
    pub context: Value,
}

/// Keep a comparison. Comparisons are operations records, not events; they are
/// written by the command that made them.
pub async fn store_comparison(conn: &mut PgConnection, c: &StoredComparison) -> Result<i64> {
    let (from, until) = c.range.map(InputTimes::bounds).unwrap_or_default();
    Ok(sqlx::query_scalar!(
        r#"INSERT INTO derivation.comparisons
             (derivation, version, range_from, range_until, keys, unchanged, added, changed, removed, examples, context)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING id"#,
        c.derivation,
        c.version,
        from.map(|t| t.0),
        until.map(|t| t.0),
        c.keys,
        c.unchanged,
        c.added,
        c.changed,
        c.removed,
        c.examples,
        c.context,
    )
    .fetch_one(conn)
    .await?)
}

/// Stored comparisons, newest first, optionally of one derivation.
pub async fn comparisons(
    conn: &mut PgConnection,
    derivation: Option<&str>,
    page_size: i64,
    before: Option<i64>,
) -> Result<Vec<StoredComparison>> {
    let rows = sqlx::query!(
        r#"SELECT id, derivation, version, range_from, range_until, made_at, keys, unchanged,
             added, changed, removed, examples, context
           FROM derivation.comparisons
           WHERE ($1::text IS NULL OR derivation = $1) AND ($3::bigint IS NULL OR id < $3)
           ORDER BY id DESC LIMIT $2"#,
        derivation,
        page_size,
        before,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut kept: Vec<StoredComparison> = rows
        .into_iter()
        .map(|r| StoredComparison {
            id: r.id,
            derivation: r.derivation,
            version: r.version,
            range: InputTimes::from_bounds(
                r.range_from.map(Timestamp),
                r.range_until.map(Timestamp),
            ),
            made_at: Timestamp(r.made_at),
            keys: r.keys,
            unchanged: r.unchanged,
            added: r.added,
            changed: r.changed,
            removed: r.removed,
            examples: r
                .examples
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(comparison_example)
                .collect(),
            context: r.context,
        })
        .collect();
    resolve_old_payloads(conn, &mut kept).await?;
    Ok(kept)
}

/// A preview may name declared top-level properties. Map keys taken from
/// the payload can themselves contain protected data.
pub fn comparison_properties(kind: &str) -> Option<&'static serde_json::Map<String, Value>> {
    let kind = sinex_model::event_types::find(kind)?;
    (kind.declaration)()
        .payload_schema
        .as_ref()?
        .get("properties")?
        .as_object()
}

/// Retained examples can predate the current writer. Project the reference
/// anew so no producer key, unkeyed hash or stale payload copy escapes.
fn comparison_example(example: &Value) -> Option<Value> {
    let kind = example["kind"].as_str()?;
    if !matches!(kind, "added" | "changed" | "removed") {
        return None;
    }
    let event_type = example["event_type"]
        .as_str()
        .and_then(sinex_model::event_types::find)
        .map(|k| k.event_type);
    let properties = event_type.and_then(comparison_properties);
    let fields: Vec<_> = example["changed_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|field| properties.is_some_and(|p| p.contains_key(*field)))
        .collect();
    let side = |value: &Value| {
        value.as_object().map(|_| {
            let event = value["event"]
                .as_str()
                .and_then(|id| Uuid::parse_str(id).ok());
            let class = serde_json::from_value::<sinex_model::Class>(value["class"].clone()).ok();
            serde_json::json!({ "event": event, "class": class })
        })
    };
    Some(serde_json::json!({
        "kind": kind, "event_type": event_type, "changed_fields": fields,
        "old": side(&example["old"]), "new": side(&example["new"]),
    }))
}

/// A comparison keeps references to its old outputs. Their payloads are read
/// now, as this connection's grants show them; a tombstoned output has none.
async fn resolve_old_payloads(
    conn: &mut PgConnection,
    kept: &mut [StoredComparison],
) -> Result<()> {
    let old = |example: &Value| {
        example["old"]["event"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
    };
    let ids: Vec<Uuid> = kept
        .iter()
        .filter_map(|c| c.examples.as_array())
        .flatten()
        .filter_map(old)
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let payloads: std::collections::HashMap<Uuid, Value> = sqlx::query!(
        r#"SELECT id AS "id!", payload AS "payload!" FROM core.visible_events WHERE id = ANY($1)"#,
        &ids
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|row| (row.id, row.payload))
    .collect();
    for example in kept
        .iter_mut()
        .filter_map(|c| c.examples.as_array_mut())
        .flatten()
    {
        if let Some(payload) = old(example).and_then(|id| payloads.get(&id)) {
            example["old"]["payload"] = payload.clone();
        }
    }
    Ok(())
}

pub mod selection;

#[cfg(test)]
mod tests;

mod listed;
pub use listed::ListedInputs;

/// Inputs already diagnosed for this selected producer. The position may lag
/// after an interrupted later write; retrying it must not rerun failed inputs.
pub async fn refused_inputs(
    conn: &mut PgConnection,
    derivation: &str,
    inputs: &[Uuid],
) -> Result<HashSet<Uuid>> {
    let inputs: Vec<Value> = inputs
        .iter()
        .map(|id| {
            serde_json::to_value(sinex_model::batch::RefusedInput::Input(*id))
                .expect("work identities serialize")
        })
        .collect();
    Ok(sqlx::query_scalar!(r#"SELECT (input->>'input')::uuid AS "id!" FROM derivation.refusals WHERE derivation=$1 AND input=ANY($2)"#,derivation,&inputs)
        .fetch_all(conn).await?.into_iter().collect())
}

/// An unchanged failed key among a requested population. Callers can finish
/// the other keys while refusing an automatic retry of these inputs.
#[derive(Debug)]
pub struct RefusedKey {
    pub key: Value,
    pub reason: String,
}
pub async fn refused_keys(
    conn: &mut PgConnection,
    derivation: &str,
    keys: &[Value],
) -> Result<Vec<RefusedKey>> {
    let inputs: Vec<Value> = keys
        .iter()
        .map(|key| {
            serde_json::to_value(sinex_model::batch::RefusedInput::Key(key.clone()))
                .expect("work identities serialize")
        })
        .collect();
    Ok(sqlx::query_as!(RefusedKey,
        r#"SELECT f.input->'key' AS "key!",f.reason FROM derivation.refusals f
           WHERE f.derivation=$1 AND f.input=ANY($2)
             AND NOT EXISTS (SELECT 1 FROM derivation.dirty d WHERE d.derivation=$1 AND d.key=f.input->'key' AND d.last_dirty_seq>f.input_seq)
           ORDER BY f.input"#,derivation,&inputs).fetch_all(conn).await?)
}
