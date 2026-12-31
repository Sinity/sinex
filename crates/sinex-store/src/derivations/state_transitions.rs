//! Fetch each candidate once, keeping only the opening, possible display
//! changes and first closer of each run owned by the day. A single event
//! can close several runs or both close and open one.
//!
//! A backward read finds the last observation per named scope, resolving the
//! whole last timestamp and merging interruptions up to the day.
//! Both directions probe the adjacent hour first, which gives the
//! time index and compressed batches concrete bounds when imports put many
//! dates in one UUID chunk. For unresolved scopes the forward read then takes
//! the remaining history. The backward read widens in steps before it does: a
//! day usually starts after hours without a transition, and a probe without a
//! lower bound can unpack and sort a scope's whole compressed history to
//! return one row. Complete timestamps stream and the batch grows for long
//! refresh runs. SQL candidates may be a superset; the shared Rust
//! interpretation decides membership.
use super::*;
use futures::TryStreamExt;
use sinex_model::state_transition::{self, Fold, Interruption, Order, Step, Transitions};
use std::sync::Arc;

// Probe disjoint ranges close to the day first. In particular a UUID chunk
// can hold imports from many dates. The open last range is essential.
const NEAR: time::Duration = time::Duration::hours(1);
/// How much further back each probe for a predecessor reaches than the last,
/// and the furthest that still has a lower bound.
const WIDEN: i32 = 8;
const FURTHEST: time::Duration = time::Duration::hours(8 * 8 * 8 * 8);
const MAX_PAGE: i64 = 4096;

type Candidate = Arc<Committed>;

fn candidate(row: EventRow, rule: &Transitions) -> Result<Option<Step<Candidate>>> {
    let input = Arc::new(Committed::try_from(row)?);
    let event = &input.event;
    let order = Order::of(event).ok_or_else(|| {
        crate::Error::Invalid("state transition has no time or record identity".into())
    })?;
    Ok(rule.step(order, input.clone(), &event.event_type, &event.payload))
}

#[derive(Default)]
pub(super) struct Selection {
    pub inputs: Vec<Committed>,
    /// The spans the day, its predecessors and its closers were read from.
    pub reads: Vec<Read>,
}

fn rows<'a>(
    conn: &'a mut PgConnection,
    kinds: &[Kind],
    start: OffsetDateTime,
    end: Option<OffsetDateTime>,
    limit: Option<i64>,
    candidates: &[Value],
    stops: &[String],
) -> impl futures::Stream<Item = sqlx::Result<EventRow>> + Unpin + 'a {
    let (types, contains) = kind_arrays(kinds);
    sqlx::query_file_as!(
        EventRow,
        "src/derivations/sql/state_transition_rows.sql",
        &types,
        &contains,
        start,
        end,
        limit,
        candidates,
        stops,
    )
    .fetch(conn)
}

fn candidates<'a>(names: impl Iterator<Item = &'a str>) -> Vec<Value> {
    names
        .flat_map(|name| {
            state_transition::SCOPE_FIELDS
                .iter()
                .map(move |field| serde_json::json!({(*field): name}))
        })
        .collect()
}

fn scoped_reads(
    reads: &mut Vec<Read>,
    kind: &Kind,
    name: &str,
    from: Option<OffsetDateTime>,
    until: Option<OffsetDateTime>,
) {
    for field in state_transition::SCOPE_FIELDS {
        let mut kind = kind.clone();
        kind.equal
            .push(((*field).to_owned(), Value::String(name.to_owned())));
        reads.push(between(&kind, from, until, false));
    }
}

fn suspend_read(host: &str, from: Option<OffsetDateTime>, until: Option<OffsetDateTime>) -> Read {
    let mut kind = Interruption::Suspend.kind().clone();
    kind.equal
        .push(("host".to_owned(), Value::String(host.to_owned())));
    between(&kind, from, until, false)
}

pub(super) async fn resolve(
    conn: &mut PgConnection,
    rule: &Transitions,
    start: OffsetDateTime,
    end: OffsetDateTime,
) -> Result<Selection> {
    let changed = |a: &Candidate, b: &Candidate| {
        rule.display_fields.is_empty()
            || rule
                .display_fields
                .iter()
                .any(|&field| a.event.payload.get(field) != b.event.payload.get(field))
    };
    let selected = rule.inputs();
    let mut result = Selection::default();
    result.reads.extend(
        selected
            .iter()
            .map(|kind| between(kind, Some(start), Some(end), false)),
    );
    let mut day = Vec::new();
    let mut prior = HashMap::<String, Option<Step<Candidate>>>::new();
    {
        let mut stream = rows(conn, &selected, start, Some(end), None, &[], &[]);
        while let Some(row) = stream.try_next().await? {
            if let Some(step) = candidate(row, rule)? {
                if let Some(name) = step.observed_scope() {
                    prior.entry(name.to_owned()).or_default();
                }
                day.push(step);
            }
        }
    }

    // The predecessor is the greatest observation before the day. All
    // earlier observations are superseded for the purpose of day ownership.
    let (types, contains) = kind_arrays(&rule.kinds);
    let mut before = start;
    let mut back = NEAR;
    let mut lower = start.checked_sub(back);
    let mut take = 1_i64;
    loop {
        let missing = candidates(
            prior
                .iter()
                .filter(|(_, step)| step.is_none())
                .map(|(name, _)| name.as_str()),
        );
        if missing.is_empty() {
            break;
        }
        let mut stream = sqlx::query_file_as!(
            EventRow,
            "src/derivations/sql/state_transition_prior.sql",
            &types,
            &contains,
            lower,
            before,
            &missing,
            take,
        )
        .fetch(&mut *conn);
        let mut count = 0;
        while let Some(row) = stream.try_next().await? {
            before = row.ts_orig.expect("bounded transition");
            count += 1;
            // Containment can also find a bucket shadowed by another scope.
            if let Some(step) = candidate(row, rule)?
                && let Some(slot) = step.observed_scope().and_then(|name| prior.get_mut(name))
                && slot.as_ref().is_none_or(|old| step.order > old.order)
            {
                *slot = Some(step);
            }
        }
        if count >= take {
            take = (take * 2).min(MAX_PAGE);
        } else if let Some(edge) = lower {
            before = edge;
            back *= WIDEN;
            lower = (back <= FURTHEST)
                .then(|| start.checked_sub(back))
                .flatten();
            take = 1;
        } else {
            break;
        }
    }

    // A prior observation can be interrupted only in its named scope
    // (AFK) or on its recorded host (suspend). Without a predecessor no
    // earlier interruption can affect this day's ownership.
    let mut routes = Vec::new();
    for (name, step) in &prior {
        let from = step.as_ref().map(|step| step.order.at.0);
        for kind in &rule.kinds {
            scoped_reads(&mut result.reads, kind, name, from, Some(start));
        }
        let Some(step) = step else { continue };
        if rule.interruptions.contains(&Interruption::Afk) {
            scoped_reads(
                &mut result.reads,
                Interruption::Afk.kind(),
                name,
                from,
                Some(start),
            );
            routes.extend(candidates(std::iter::once(name.as_str())));
        }
        if rule.interruptions.contains(&Interruption::Suspend)
            && let Some(host) = step.observed_host()
        {
            result.reads.push(suspend_read(host, from, Some(start)));
            routes.push(serde_json::json!({"host": host}));
        }
    }
    let mut fold = Fold::new(Timestamp(start)..Timestamp(end));
    let mut prior: Vec<_> = prior.into_values().flatten().collect();
    let stops: Vec<_> = rule
        .interruptions
        .iter()
        .map(|stop| stop.kind().clone())
        .collect();
    // Merge the sparse predecessor observations with the intervening
    // interruptions. Never materialize a potentially long gap.
    prior.sort_unstable_by_key(|step| std::cmp::Reverse(step.order.at));
    if let Some(first) = prior.last()
        && !routes.is_empty()
    {
        let mut stream = rows(
            conn,
            &stops,
            first.order.at.0,
            Some(start),
            None,
            &routes,
            &[],
        );
        let mut page = Vec::new();
        let mut last = None;
        while let Some(row) = stream.try_next().await? {
            let at = row.ts_orig.expect("bounded transition");
            if last != Some(at) {
                fold.advance(&mut page);
                while let Some(step) = prior.pop_if(|step| step.order.at.0 <= at) {
                    page.push(step);
                }
                last = Some(at);
            }
            if let Some(step) = candidate(row, rule)? {
                page.push(step);
            }
        }
        fold.advance(&mut page);
    }
    day.extend(prior);
    fold.advance_if(&mut day, changed);
    drop(day);

    // A refresh can introduce a host inside this very page. Keep all
    // suspends eligible in SQL. AFK always names its affected scope.
    let stop_types = [Interruption::Suspend.kind().event_type.clone()];
    let mut after = end;
    let mut upper = end.checked_add(NEAR);
    let mut take = 256_i64;
    loop {
        let pending = candidates(fold.pending());
        if pending.is_empty() {
            break;
        }
        let mut stream = rows(
            conn,
            &selected,
            after,
            upper,
            Some(take),
            &pending,
            &stop_types,
        );
        let mut count = 0;
        let mut last = after;
        let mut page = Vec::new();
        while let Some(row) = stream.try_next().await? {
            count += 1;
            last = row.ts_orig.expect("bounded transition");
            if let Some(step) = candidate(row, rule)? {
                page.push(step);
            }
        }
        fold.advance_if(&mut page, changed);
        if count >= take {
            let Some(next) = last.checked_add(time::Duration::MICROSECOND) else {
                break;
            };
            after = next;
            take = (take * 2).min(MAX_PAGE);
        } else if let Some(edge) = upper.take() {
            after = edge;
        } else {
            break;
        }
    }
    // A fetched page may extend far beyond the last closer. A change can
    // affect this day only through that scope's first closer, ties included.
    // Suspend is routed by host, which may change at any refresh.
    for (name, runs) in fold.by_scope() {
        let last = runs.last().expect("nonempty scope");
        let until = last
            .closer
            .as_ref()
            .and_then(|row| row.event.ts_orig.at.map(|at| at.0));
        if until.is_none_or(|at| at >= end) {
            for kind in &selected {
                if kind != Interruption::Suspend.kind() {
                    scoped_reads(&mut result.reads, kind, &name, Some(end), until);
                }
            }
            if rule.interruptions.contains(&Interruption::Suspend) {
                // All hosts named after the boundary, plus the host in
                // effect at the boundary. Include both sides of a tie.
                let mut hosts = std::collections::BTreeSet::new();
                for row in last.refreshes.iter().rev().chain([&last.start]) {
                    if let Some(host) = state_transition::host(&row.event.payload) {
                        hosts.insert(host);
                    }
                    if row.event.ts_orig.at.is_some_and(|at| at.0 < end) {
                        break;
                    }
                }
                for host in hosts {
                    result.reads.push(suspend_read(host, Some(end), until));
                }
            }
        }
        for run in runs {
            // The final reference transfers the event exactly once, including
            // a suspend shared by several scopes and a closer that opens a run.
            result.inputs.extend(
                std::iter::once(run.start)
                    .chain(run.refreshes)
                    .chain(run.closer)
                    .filter_map(Arc::into_inner),
            );
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
