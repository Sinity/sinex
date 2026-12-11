//! Reads for the derivation runner: the live events a key reads, the keys
//! waiting to be recomputed, and committed events in commit order. Writes go
//! through admission (`DerivedScope`), never from here, except the registry
//! rows written at daemon start and the comparisons a recompute command keeps.
use crate::Result;
use crate::event_row::EventRow;
use serde_json::Value;
use sinex_model::{Event, EventId, RecordLocation, Timestamp};
use sqlx::PgConnection;
use std::collections::{BTreeMap, HashSet};
use time::OffsetDateTime;
use uuid::Uuid;

/// A committed event and its place in commit order.
#[derive(Clone, Debug)]
pub struct Committed {
    pub event: Event,
    pub commit_seq: i64,
}

/// Events of one type whose payload contains `contains`, a JSON object (`{}`
/// for every event of the type). An event is read when any kind admits it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Kind {
    pub event_type: String,
    pub contains: Value,
}

impl Kind {
    fn admits(&self, event_type: &str, payload: &Value) -> bool {
        self.contains.as_object().is_some_and(|fields| {
            sinex_model::state_transition::matches(
                &self.event_type,
                fields.iter().map(|(field, value)| (field.as_str(), value)),
                event_type,
                payload,
            )
        })
    }
}

/// The parallel arrays the queries unnest: each kind's type and containment.
fn kind_arrays(kinds: &[Kind]) -> (Vec<String>, Vec<Value>) {
    kinds
        .iter()
        .map(|k| (k.event_type.clone(), k.contains.clone()))
        .unzip()
}

/// The nearest events to a window edge.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Nearest {
    pub kinds: Vec<Kind>,
    /// One answer set per value of this payload field seen in the window.
    pub per: Option<&'static str>,
    pub count: i64,
    /// With `per`: each value is a token made when its run started, and its read stops at
    /// the lifetime the window records holding it give it.
    pub lifetime: Option<sinex_model::TokenLifetime>,
}

/// Live events of some kinds in a `ts_orig` window, plus nearest neighbours.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Window {
    pub range: Option<InputRange>,
    pub unknown_times: bool,
    pub kinds: Vec<Kind>,
    /// No start reads all earlier known times.
    pub start: Option<OffsetDateTime>,
    /// No end reads all later known times.
    pub end: Option<OffsetDateTime>,
    pub before: Vec<Nearest>,
    /// The interval kinds read by overlap: their live events that started
    /// before the window and reach its start, or have no end, are read too.
    pub intervals: Vec<&'static sinex_model::clock::IntervalKind>,
    pub after: Vec<Nearest>,
}

mod state_transitions;

/// Time bounds resolved from live records within the reader's snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum InputRange {
    Connected {
        kinds: Vec<Kind>,
        at: OffsetDateTime,
        end_field: &'static str,
        gap_ns: i128,
    },
    IntervalEnvelope {
        kind: Kind,
        subject: Option<String>,
        start: OffsetDateTime,
        end: OffsetDateTime,
        gap_us: i64,
    },
    Extent {
        kinds: Vec<Kind>,
    },
    StateTransitions {
        start: OffsetDateTime,
        end: OffsetDateTime,
        kinds: Vec<Kind>,
        subjects: &'static [sinex_model::state_transition::SubjectField],
        interruptions: Vec<Nearest>,
    },
    UntilNext {
        start: OffsetDateTime,
        after: Option<OffsetDateTime>,
        kinds: Vec<Kind>,
        field: &'static str,
        now: OffsetDateTime,
    },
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

async fn resolve_range(conn: &mut PgConnection, w: &Window) -> Result<Option<(Window, Vec<Uuid>)>> {
    let Some(range) = &w.range else {
        return Ok(Some((w.clone(), Vec::new())));
    };
    let mut resolved = w.clone();
    resolved.range = None;
    let mut prior = Vec::new();
    match range {
        InputRange::Connected {
            kinds,
            at,
            end_field,
            gap_ns,
        } => {
            let (types, contains) = kind_arrays(kinds);
            let gap = gap_ns.to_string();
            let bounds = sqlx::query!(
                r#"WITH RECURSIVE chain(id, start, finish) AS (
                     SELECT e.id AS "id!", e.ts_orig, coalesce((e.payload->>$3)::timestamptz, e.ts_orig)
                     FROM core.events e WHERE e.ts_orig=$4 AND e.event_type=ANY($1)
                       AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                   WHERE k.event_type=e.event_type AND e.payload @> k.contains)
                       AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
                     UNION
                     SELECT n.id, n.ts_orig, coalesce((n.payload->>$3)::timestamptz, n.ts_orig)
                     FROM chain c CROSS JOIN LATERAL (
                       (SELECT e.id, e.ts_orig, e.payload FROM core.events e
                        WHERE e.event_type=ANY($1) AND e.ts_orig<c.start
                          AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                      WHERE k.event_type=e.event_type AND e.payload @> k.contains)
                          AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
                        ORDER BY e.ts_orig DESC, e.id LIMIT 1)
                       UNION ALL
                       (SELECT e.id, e.ts_orig, e.payload FROM core.events e
                        WHERE e.event_type=ANY($1) AND e.ts_orig>c.start
                          AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                      WHERE k.event_type=e.event_type AND e.payload @> k.contains)
                          AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
                        ORDER BY e.ts_orig, e.id LIMIT 1)
                     ) n WHERE extract(epoch FROM n.ts_orig-c.finish) * 1000000000 < $5::text::numeric
                           AND extract(epoch FROM c.start-coalesce((n.payload->>$3)::timestamptz, n.ts_orig)) * 1000000000 < $5::text::numeric)
                   SELECT min(start) AS start, max(finish) AS finish FROM chain"#,
                &types, &contains, *end_field, at, gap,
            ).fetch_one(&mut *conn).await?;
            let (Some(start), Some(end)) = (bounds.start, bounds.finish) else {
                return Ok(None);
            };
            resolved.start = Some(start);
            resolved.end = Timestamp(end)
                .unix_ns()
                .checked_add(*gap_ns)
                .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
                .map(|at| at.0);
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
                subject.as_deref(),
                narrow_field,
                &kind.contains,
                start,
                end,
                *gap_us,
            )
            .fetch_one(&mut *conn)
            .await?;
            if bounds.start.is_none() {
                return Ok(None);
            }
            resolved.start = bounds.start;
            resolved.end = bounds.until;
        }
        InputRange::Extent { kinds } => {
            let (types, contains) = kind_arrays(kinds);
            let bounds = sqlx::query!(
                r#"SELECT min(e.ts_orig) AS start, max(e.ts_orig) AS finish
                   FROM core.events e WHERE e.event_type = ANY($1) AND e.ts_orig IS NOT NULL
                     AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                 WHERE k.event_type = e.event_type AND e.payload @> k.contains)
                     AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
                &types, &contains,
            ).fetch_one(&mut *conn).await?;
            let (Some(start), Some(end)) = (bounds.start, bounds.finish) else {
                return Ok(None);
            };
            resolved.start = Some(start);
            resolved.end = Timestamp::from_unix_ns(Timestamp(end).unix_ns() + 1_000)
                .ok()
                .map(|at| at.0);
        }
        InputRange::StateTransitions {
            start,
            end,
            kinds,
            subjects,
            interruptions,
        } => {
            let boundaries =
                state_transitions::resolve(conn, kinds, *start, *end, subjects, interruptions)
                    .await?;
            resolved.start = Some(*start);
            resolved.end = Some(boundaries.until);
            prior = boundaries.prior;
        }
        InputRange::UntilNext {
            start,
            after,
            kinds,
            field,
            now,
        } => {
            let (types, contains) = kind_arrays(kinds);
            let end = sqlx::query_scalar!(
                r#"SELECT min((e.payload->>$3)::timestamptz) AS finish FROM core.events e
                   WHERE e.event_type = ANY($1) AND (e.payload->>$3)::timestamptz > $4
                     AND EXISTS (SELECT 1 FROM unnest($1::text[], $2::jsonb[]) AS k(event_type, contains)
                                 WHERE k.event_type = e.event_type AND e.payload @> k.contains)
                     AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
                &types, &contains, *field, after.unwrap_or(*start),
            ).fetch_one(&mut *conn).await?;
            resolved.start = Some(*start);
            resolved.end = Some(end.unwrap_or(*now).min(*now));
        }
    }
    Ok(Some((resolved, prior)))
}

/// Live events in the window, sorted by `ts_orig` then commit order, with the
/// neighbours appended (also sorted, without repeats). Events that start in
/// the window are a range of the kind and time index; earlier intervals that
/// reach it come from the live intervals index.
pub async fn read_window(conn: &mut PgConnection, w: &Window) -> Result<Vec<Committed>> {
    let Some((resolved, prior)) = resolve_range(conn, w).await? else {
        return Ok(Vec::new());
    };
    let w = &resolved;
    let (types, contains) = kind_arrays(&w.kinds);
    let reaching = match w.start {
        Some(start) => crate::live_intervals::reaching(conn, w, start).await?,
        None => Vec::new(),
    };
    let rows = sqlx::query_as!(EventRow, r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", e.parents, e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
           FROM core.events e
           WHERE e.event_type = ANY($1) AND (e.ts_orig IS NOT NULL OR $5)
             AND ($3::timestamptz IS NULL OR e.ts_orig < $3)
             AND ($2::timestamptz IS NULL OR e.ts_orig >= $2)
             AND EXISTS (SELECT 1 FROM unnest($1::text[], $4::jsonb[]) AS k(event_type, contains)
                         WHERE k.event_type = e.event_type AND e.payload @> k.contains)
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
           ORDER BY e.ts_orig, e.commit_seq"#,
        &types,
        w.start,
        w.end,
        &contains,
        w.unknown_times,
    )
    .fetch_all(&mut *conn)
    .await?;
    // The reaching intervals start before the window, so they come first.
    let mut out = Vec::with_capacity(reaching.len() + rows.len());
    for r in reaching.into_iter().chain(rows) {
        out.push(Committed::try_from(r)?);
    }
    if !prior.is_empty() {
        let rows = sqlx::query_as!(EventRow, r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", e.parents, e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
           FROM core.events e WHERE e.id = ANY($1)
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
        &prior,
    ).fetch_all(&mut *conn).await?;
        for row in rows {
            out.push(Committed::try_from(row)?);
        }
    }
    let mut seen: HashSet<EventId> = out.iter().map(|c| c.event.id).collect();
    let mut extra = Vec::new();
    for (n, after) in w
        .before
        .iter()
        .map(|n| (n, false))
        .chain(w.after.iter().map(|n| (n, true)))
    {
        for c in nearest(conn, w, n, after, &out).await? {
            if seen.insert(c.event.id) {
                extra.push(c);
            }
        }
    }
    out.extend(extra);
    out.sort_by_key(|c| (c.event.ts_orig.at, c.commit_seq));
    Ok(out)
}

/// One window page: live events of a window without neighbours after
/// `after` in (`ts_orig`, commit order), at most `limit`, ending early once
/// their stored payloads pass `bytes` (the first is always read). Also how
/// many matched before the size bound.
async fn window_page(
    conn: &mut PgConnection,
    w: &Window,
    after: Option<(OffsetDateTime, i64)>,
    limit: i64,
    bytes: i64,
) -> Result<(Vec<Committed>, i64)> {
    let (types, contains) = kind_arrays(&w.kinds);
    let (after_ts, after_seq) = after.unzip();
    let rows = sqlx::query_file!(
        "src/derivations/sql/window_page.sql",
        &types,
        w.start,
        w.end,
        &contains,
        after_ts,
        after_seq,
        limit,
        bytes,
    )
    .fetch_all(&mut *conn)
    .await?;
    let matched = rows.first().map_or(0, |r| r.matched);
    let selected: Vec<_> = rows
        .into_iter()
        .map(|row| crate::commit_log::Selected {
            commit_seq: row.commit_seq,
            event: Some(crate::commit_log::SelectedEvent {
                id: row.id,
                event_type: row.event_type,
                ts_orig: row.ts_orig,
            }),
        })
        .collect();
    let (events, _) = crate::commit_log::fetch_selected(conn, &selected, i64::MAX).await?;
    let out = events
        .into_iter()
        .map(Committed::try_from)
        .collect::<Result<_>>()?;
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
    windows: Vec<Window>,
    page: i64,
    bytes: i64,
    alone: Vec<usize>,
    values: std::collections::VecDeque<ValueGroup>,
    groups: std::collections::VecDeque<Group>,
}

/// Adjacent windows read through one paged query.
struct Group {
    union: Window,
    /// Windows not yet handed out, by start.
    open: Vec<usize>,
    /// Rows read that an open window may still need, in reading order.
    rows: std::collections::VecDeque<Committed>,
    after: Option<(OffsetDateTime, i64)>,
    finished: bool,
}

/// Windows with the same range and types, selecting string values of one
/// field, read all selected values in one paged query.
type ValueGroupKey = (Vec<String>, String, OffsetDateTime, OffsetDateTime);

struct ValueGroup {
    kinds: Vec<String>,
    field: String,
    start: OffsetDateTime,
    end: OffsetDateTime,
    open: std::collections::BTreeMap<String, Vec<usize>>,
    rows: std::collections::BTreeMap<String, Vec<Committed>>,
    after: Option<(String, OffsetDateTime, i64)>,
}

fn field_value(window: &Window) -> Option<(&str, &str)> {
    let first = window.kinds.first()?.contains.as_object()?;
    if first.len() != 1
        || window
            .kinds
            .iter()
            .any(|kind| kind.contains != window.kinds[0].contains)
    {
        return None;
    }
    let (field, value) = first.iter().next()?;
    Some((field, value.as_str()?))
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
        let selected: Vec<_> = rows
            .iter()
            .map(|row| crate::commit_log::Selected {
                commit_seq: row.commit_seq,
                event: Some(crate::commit_log::SelectedEvent {
                    id: row.id,
                    event_type: row.event_type.clone(),
                    ts_orig: row.ts_orig,
                }),
            })
            .collect();
        let (events, _) = crate::commit_log::fetch_selected(conn, &selected, i64::MAX).await?;
        let mut events = events
            .into_iter()
            .map(|row| (row.id, row))
            .collect::<std::collections::HashMap<_, _>>();
        for row in rows {
            let Some(event) = events.remove(&row.id) else {
                continue;
            };
            self.after = Some((
                row.value.clone(),
                row.ts_orig.expect("window time"),
                row.commit_seq,
            ));
            self.rows
                .entry(row.value)
                .or_default()
                .push(Committed::try_from(event)?);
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
            for index in self.open.remove(&value).expect("open value") {
                done.push((index, rows.clone()));
            }
        }
        Ok(done)
    }
}

impl Windows {
    pub fn new(windows: Vec<Window>, page: i64, bytes: i64) -> Self {
        let (alone, mut plain): (Vec<usize>, Vec<usize>) = (0..windows.len()).partition(|&i| {
            windows[i].unknown_times
                || windows[i].range.is_some()
                || !windows[i].before.is_empty()
                || !windows[i].after.is_empty()
                || !windows[i].intervals.is_empty()
        });
        let mut value_groups: std::collections::BTreeMap<ValueGroupKey, ValueGroup> =
            Default::default();
        plain.retain(|&index| {
            let window = &windows[index];
            let (Some(start), Some(end)) = (window.start, window.end) else {
                return true;
            };
            let Some((field, value)) = field_value(window) else {
                return true;
            };
            let mut kinds: Vec<_> = window
                .kinds
                .iter()
                .map(|kind| kind.event_type.clone())
                .collect();
            kinds.sort();
            kinds.dedup();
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
            false
        });
        // Group by kinds, then chain by start.
        plain.sort_by(|&a, &b| {
            let (wa, wb) = (&windows[a], &windows[b]);
            (format!("{:?}", wa.kinds), wa.start).cmp(&(format!("{:?}", wb.kinds), wb.start))
        });
        let mut groups = std::collections::VecDeque::new();
        let mut at = 0;
        while at < plain.len() {
            let first = &windows[plain[at]];
            let (Some(start), Some(mut end)) = (first.start, first.end) else {
                groups.push_back(Group {
                    union: first.clone(),
                    open: vec![plain[at]],
                    rows: std::collections::VecDeque::new(),
                    after: None,
                    finished: false,
                });
                at += 1;
                continue;
            };
            let mut len = end - start;
            let mut upto = at + 1;
            while upto < plain.len() {
                let w = &windows[plain[upto]];
                let (Some(next_start), Some(next_end)) = (w.start, w.end) else {
                    break;
                };
                let same = w.kinds == first.kinds;
                if !same || next_start > end + len {
                    break;
                }
                end = end.max(next_end);
                len = len.max(next_end - next_start);
                upto += 1;
            }
            groups.push_back(Group {
                union: Window {
                    start: first.start,
                    end: Some(end),
                    ..first.clone()
                },
                open: plain[at..upto].to_vec(),
                rows: std::collections::VecDeque::new(),
                after: None,
                finished: false,
            });
            at = upto;
        }
        Self {
            windows,
            page: page.max(1),
            bytes,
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
    ) -> Result<Option<Vec<(usize, Vec<Committed>)>>> {
        if let Some(i) = self.alone.pop() {
            return Ok(Some(vec![(i, read_window(conn, &self.windows[i]).await?)]));
        }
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
            let (page, matched) =
                window_page(conn, &group.union, group.after, self.page, self.bytes).await?;
            // Finished only when the count bound was not reached and the size
            // bound cut nothing off.
            group.finished = matched < self.page && page.len() as i64 == matched;
            if let Some(last) = page.last() {
                group.after = last.event.ts_orig.at.map(|t| (t.0, last.commit_seq));
            }
            group.rows.extend(page);
            // Rows come in time order, so a window ending at or before the
            // last row read has all of its rows.
            let reached = group.rows.back().and_then(|c| c.event.ts_orig.at);
            let complete = |w: &Window| {
                group.finished || w.end.is_some_and(|end| reached.is_some_and(|t| end <= t.0))
            };
            let mut done = Vec::new();
            let windows = &self.windows;
            group.open.retain(|&i| {
                let w = &windows[i];
                if !complete(w) {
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
            if let Some(start) = group.open.iter().map(|&i| windows[i].start).min().flatten() {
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
    w: &Window,
    n: &Nearest,
    after: bool,
    window_events: &[Committed],
) -> Result<Vec<Committed>> {
    let (types, contains) = kind_arrays(&n.kinds);
    let Some(edge) = (if after { w.end } else { w.start }) else {
        return Ok(vec![]);
    };
    let mut out = Vec::new();
    match n.per {
        None => {
            // A generic plan can use the (event_type, ts_orig) order when each
            // seek has one kind and a fixed direction. Only the limited
            // results from each kind need sorting together.
            let rows = sqlx::query_as!(EventRow, r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", e.parents, e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
           FROM (
             SELECT k.event_type, array_agg(k.contains) AS filters
             FROM unnest($1::text[], $4::jsonb[]) AS k(event_type, contains)
             GROUP BY k.event_type
           ) wanted
           CROSS JOIN LATERAL (
             (SELECT e.* FROM core.events e
              WHERE $2 AND e.event_type = wanted.event_type AND e.ts_orig >= $3
                AND e.payload @> ANY(wanted.filters)
                AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
              ORDER BY e.ts_orig ASC LIMIT $5)
             UNION ALL
             (SELECT e.* FROM core.events e
              WHERE NOT $2 AND e.event_type = wanted.event_type AND e.ts_orig < $3
                AND e.payload @> ANY(wanted.filters)
                AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
              ORDER BY e.ts_orig DESC LIMIT $5)
           ) e
           ORDER BY CASE WHEN $2 THEN e.ts_orig END ASC, CASE WHEN NOT $2 THEN e.ts_orig END DESC
           LIMIT $5"#,
                &types,
                after,
                edge,
                &contains,
                n.count,
            )
            .fetch_all(&mut *conn)
            .await?;
            for r in rows {
                out.push(Committed::try_from(r)?);
            }
        }
        Some(per) => {
            // Each value with how far its read may go: the far bound of the
            // value's lifetime on this side, or none without a lifetime.
            let mut reach: std::collections::BTreeMap<String, Option<i128>> =
                std::collections::BTreeMap::new();
            for c in window_events
                .iter()
                .filter(|c| n.kinds.iter().any(|k| k.event_type == c.event.event_type))
            {
                let value = match c.event.payload.get(per) {
                    Some(Value::String(s)) => s.clone(),
                    None | Some(Value::Null) => continue,
                    Some(other) => other.to_string(),
                };
                let far = match (n.lifetime, c.event.ts_orig.at) {
                    (Some(lifetime), Some(t)) => {
                        let (lo, hi) = lifetime.bounds(&value, t.unix_ns(), &c.event.payload);
                        Some(if after { hi } else { lo })
                    }
                    _ => None,
                };
                let entry = reach.entry(value).or_insert(far);
                *entry = match (*entry, far) {
                    (Some(a), Some(b)) => Some(if after { a.max(b) } else { a.min(b) }),
                    _ => None,
                };
            }
            if reach.is_empty() {
                return Ok(out);
            }
            // Each value's read is the range [from, until) on the
            // `(event_type, ts_orig)` index: from the edge to the lifetime's
            // end after the window, from the lifetime's start to the edge
            // before it. Without a lifetime the range runs to the end of
            // time on that side.
            // Before and after every stored time, inside PostgreSQL's range.
            let first = OffsetDateTime::UNIX_EPOCH - time::Duration::days(1_000_000);
            let last = OffsetDateTime::UNIX_EPOCH + time::Duration::days(2_900_000);
            let to_time = |ns: i128| {
                OffsetDateTime::from_unix_timestamp_nanos(ns).unwrap_or(if ns < 0 {
                    first
                } else {
                    last
                })
            };
            let mut values = Vec::with_capacity(reach.len());
            let mut from = Vec::with_capacity(reach.len());
            let mut until = Vec::with_capacity(reach.len());
            for (value, far) in reach {
                values.push(value);
                if after {
                    from.push(edge);
                    until.push(far.map_or(last, |ns| to_time(ns + 1)));
                } else {
                    from.push(far.map_or(first, to_time));
                    until.push(edge);
                }
            }
            let rows = sqlx::query_as!(EventRow, r#"SELECT x.id AS "id!", x.event_type AS "event_type!", x.kind_version AS "kind_version!", x.validation AS "validation!", x.source AS "source!", x.run_id AS "run_id!", x.material_id, x.record_offset, x.output_index AS "output_index!", x.parents, x.ts_orig, x.ts_quality AS "ts_quality!", x.ts_coided, x.ts_persisted AS "ts_persisted!", x.payload AS "payload!", x.equivalence_key, x.reading_order AS "reading_order!", x.record_hash AS "record_hash!", x.record_state AS "record_state!", x.class AS "class!", x.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=x.event_type AND k.version=x.kind_version) AS replace_rule
           FROM unnest($5::text[], $8::timestamptz[], $9::timestamptz[]) AS v(val, from_at, until_at) CROSS JOIN LATERAL (
                     SELECT e.*, (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule FROM core.events e
                     WHERE e.event_type = ANY($1)
                       AND e.ts_orig >= v.from_at AND e.ts_orig < v.until_at
                       AND (($2 AND e.ts_orig >= $3) OR (NOT $2 AND e.ts_orig < $3))
                       AND e.payload->>$6 = v.val
                       AND EXISTS (SELECT 1 FROM unnest($1::text[], $4::jsonb[]) AS k(event_type, contains)
                                   WHERE k.event_type = e.event_type AND e.payload @> k.contains)
                       AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
                     ORDER BY CASE WHEN $2 THEN e.ts_orig END ASC, CASE WHEN NOT $2 THEN e.ts_orig END DESC
                     LIMIT $7) x"#,
                &types,
                after,
                edge,
                &contains,
                &values,
                per,
                n.count,
                &from,
                &until,
            )
            .fetch_all(&mut *conn)
            .await?;
            for r in rows {
                out.push(Committed::try_from(r)?);
            }
        }
    }
    Ok(out)
}

/// Live committed and unhidden events after `after_seq`, in writer order,
/// ending early once their payloads pass `bytes` (the first is always read).
pub async fn after_seq(
    conn: &mut PgConnection,
    event_types: &[String],
    after_seq: i64,
    limit: i64,
    bytes: i64,
) -> Result<Vec<Committed>> {
    let selected: Vec<crate::commit_log::Selected> = sqlx::query_file!(
        "src/derivations/sql/after_seq.sql",
        event_types,
        after_seq,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|row| crate::commit_log::Selected {
        commit_seq: row.commit_seq,
        event: Some(crate::commit_log::SelectedEvent {
            id: row.id,
            event_type: row.event_type,
            ts_orig: row.ts_orig,
        }),
    })
    .collect();
    let (events, _) = crate::commit_log::fetch_selected(conn, &selected, bytes).await?;
    events.into_iter().map(Committed::try_from).collect()
}

/// Live inputs that start in this time range, without overlapping intervals
/// or neighbours. Continue from the last returned event's time and position.
pub async fn inputs_in_time_range(
    conn: &mut PgConnection,
    event_types: &[String],
    range: (Timestamp, Timestamp),
    after: Option<(Timestamp, i64)>,
    limit: i64,
    bytes: i64,
) -> Result<Vec<Committed>> {
    let (from, after_seq) = after.unwrap_or((range.0, i64::MIN));
    // PostgreSQL event times lie on microseconds. Both inclusive lower and
    // exclusive upper bounds round up, preserving their meaning for a
    // request whose timestamp is between two stored instants.
    let ceiling = |bound: Timestamp| {
        let fractional = i64::from(bound.0.nanosecond() % 1_000);
        bound
            .0
            .checked_add(time::Duration::nanoseconds((1_000 - fractional) % 1_000))
    };
    let Some(from) = ceiling(from) else {
        return Ok(Vec::new());
    };
    let selected: Vec<_> = sqlx::query_file!(
        "src/derivations/sql/inputs_in_time_range.sql",
        event_types,
        from,
        ceiling(range.1),
        after_seq,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|row| crate::commit_log::Selected {
        commit_seq: row.commit_seq,
        event: Some(crate::commit_log::SelectedEvent {
            id: row.id,
            event_type: row.event_type,
            ts_orig: Some(row.ts_orig),
        }),
    })
    .collect();
    let (events, _) = crate::commit_log::fetch_selected(conn, &selected, bytes).await?;
    events.into_iter().map(Committed::try_from).collect()
}

/// The live readings at these record locations, of any event type and output
/// number.
pub(crate) async fn live_at(
    conn: &mut PgConnection,
    locations: &[RecordLocation],
) -> Result<Vec<Event>> {
    let materials: Vec<Uuid> = locations.iter().map(|l| l.material.0).collect();
    let record_offsets: Vec<i64> = locations
        .iter()
        .map(|l| i64::try_from(l.record_offset).unwrap_or(i64::MAX))
        .collect();
    let rows = sqlx::query_as!(EventRow, r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", e.parents, e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
           FROM unnest($1::uuid[], $2::bigint[]) AS l(material_id, record_offset)
           JOIN core.events e ON e.material_id = l.material_id AND e.record_offset = l.record_offset
           WHERE EXISTS (SELECT 1 FROM core.live_locations c WHERE c.event_id = e.id)
              OR EXISTS (SELECT 1 FROM core.live_equivalence q WHERE q.event_id = e.id)
           ORDER BY e.commit_seq"#,
        &materials,
        &record_offsets,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(Event::try_from(r)?);
    }
    Ok(out)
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
/// before its rows.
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
           WHERE derivation = ANY($1) AND derivation <> ALL($3::text[])
             AND last_dirty_seq <> ALL($4::bigint[])
             AND NOT EXISTS (SELECT 1 FROM derivation.refusals f
               WHERE f.derivation=d.derivation AND f.input=jsonb_build_object('key',d.key)
                 AND f.input_seq>=d.last_dirty_seq)
           ORDER BY first_dirty_seq, derivation LIMIT $2"#,
        derivations,
        limit,
        &holds.derivations,
        &holds.positions,
    )
    .fetch_all(&mut *conn)
    .await?;
    let holds = held.now();
    rows.retain(|key| !holds.cover(&key.derivation, key.last_dirty_seq));
    Ok(rows)
}

/// A waiting key selected for recomputation.
#[derive(Clone, Debug, PartialEq)]
pub struct Waiting {
    pub key: Value,
    pub since: Timestamp,
    /// The key it named as what wakes it, when it named one.
    pub woken_by: Option<Value>,
}

/// The waiting keys of `derivation` to recompute now, oldest first. A key
/// that names what wakes it is selected when that key is among `dirty`, the
/// keys this pass recomputes. A key that names nothing is selected whenever
/// `dirty` holds any key. Either is selected once its refresh time has passed.
pub async fn waiting(
    conn: &mut PgConnection,
    derivation: &str,
    dirty: &[Value],
    now: time::OffsetDateTime,
) -> Result<Vec<Waiting>> {
    // Three indexed reads, so keys waiting on a named key cost nothing while
    // that key is clean.
    Ok(sqlx::query!(
        r#"SELECT w.key AS "key!", w.since AS "since!", w.woken_by FROM (
             SELECT key, since, woken_by FROM derivation.waiting
             WHERE derivation = $1 AND woken_by IS NULL AND ($2 OR refresh_at <= $4)
             UNION
             SELECT key, since, woken_by FROM derivation.waiting
             WHERE derivation = $1 AND woken_by = ANY($3::jsonb[])
             UNION
             SELECT key, since, woken_by FROM derivation.waiting
             WHERE derivation = $1 AND woken_by IS NOT NULL AND refresh_at <= $4
           ) w
           WHERE NOT EXISTS (SELECT 1 FROM derivation.refusals f
             WHERE f.derivation = $1 AND f.input = jsonb_build_object('key', w.key))
           ORDER BY w.since, w.key"#,
        derivation,
        !dirty.is_empty(),
        dirty,
        now,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|r| Waiting {
        key: r.key,
        since: Timestamp(r.since),
        woken_by: r.woken_by,
    })
    .collect())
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

/// The current outputs citing one per-event input.
pub async fn children_outputs(
    conn: &mut PgConnection,
    derivation: &str,
    input: sinex_model::EventId,
) -> Result<Vec<Event>> {
    let rows = sqlx::query_as!(EventRow, r#"WITH children AS MATERIALIZED (SELECT child FROM core.event_children_of($2))
           SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!", e.validation AS "validation!", e.source AS "source!", e.run_id AS "run_id!", e.material_id, e.record_offset, e.output_index AS "output_index!", e.parents, e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_coided, e.ts_persisted AS "ts_persisted!", e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!", e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!", e.commit_seq AS "commit_seq!", (SELECT replace_rule FROM registry.event_types k WHERE k.name=e.event_type AND k.version=e.kind_version) AS replace_rule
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
        r#"WITH RECURSIVE selected(id) AS (
               SELECT unnest($1::uuid[])
               UNION SELECT links.parent FROM selected s CROSS JOIN LATERAL core.event_parents_of(s.id) links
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
    ).fetch_all(conn).await?;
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

/// Reset a per-event producer only as part of an explicit version switch.
/// Its largest output order stays, so the outputs it admits next are newer
/// than every earlier one.
pub async fn reset_position(conn: &mut PgConnection, derivation: &str) -> Result<()> {
    sqlx::query!(
        "UPDATE core.consumer_positions SET commit_seq = 0, updated_at = now() WHERE consumer = $1",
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
    pub range: Option<(Option<Timestamp>, Option<Timestamp>)>,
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
    let (from, until) = c.range.unwrap_or((None, None));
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
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| StoredComparison {
            id: r.id,
            derivation: r.derivation,
            version: r.version,
            range: (r.range_from.is_some() || r.range_until.is_some())
                .then(|| (r.range_from.map(Timestamp), r.range_until.map(Timestamp))),
            made_at: Timestamp(r.made_at),
            keys: r.keys,
            unchanged: r.unchanged,
            added: r.added,
            changed: r.changed,
            removed: r.removed,
            examples: r.examples,
            context: r.context,
        })
        .collect())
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
            serde_json::to_value(crate::RefusedInput::Input(*id))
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
            serde_json::to_value(crate::RefusedInput::Key(key.clone()))
                .expect("work identities serialize")
        })
        .collect();
    Ok(sqlx::query_as!(RefusedKey,
        r#"SELECT f.input->'key' AS "key!",f.reason FROM derivation.refusals f
           WHERE f.derivation=$1 AND f.input=ANY($2)
             AND NOT EXISTS (SELECT 1 FROM derivation.dirty d WHERE d.derivation=$1 AND d.key=f.input->'key' AND d.last_dirty_seq>f.input_seq)
           ORDER BY f.input"#,derivation,&inputs).fetch_all(conn).await?)
}
