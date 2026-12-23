//! PostgreSQL supplies compact candidates in complete timestamp batches.
//! Only evidence for runs opened on this day is loaded as full events.
//!
//! Adjacent-transition reads project only ordering, scope, subject and
//! routing fields. A backward read finds the last observation per named scope,
//! resolving the whole last timestamp in recorded order, and merges
//! interruptions up to the day. Full events are then loaded by ID in bounded
//! groups for the openings, every refresh (a refresh can change a label
//! outside the candidate fields) and their first closers; a shared closer is
//! loaded once. Both directions probe the adjacent hour first, which gives the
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
use sinex_model::state_transition::{self, Fold, Order, RecordOrder, Step, Transitions};
use sinex_model::{MaterialId, ReadingOrder, RecordLocation};

// Probe disjoint ranges close to the day first. In particular a UUID chunk
// can hold imports from many dates. The open last range is essential.
const NEAR: time::Duration = time::Duration::hours(1);
/// How much further back each probe for a predecessor reaches than the last,
/// and the furthest that still has a lower bound.
const WIDEN: i32 = 8;
const FURTHEST: time::Duration = time::Duration::hours(8 * 8 * 8 * 8);
const MAX_PAGE: i64 = 4096;

struct Row {
    id: Uuid,
    event_type: String,
    source: String,
    material_id: Option<Uuid>,
    record_offset: Option<i64>,
    output_index: i64,
    at: OffsetDateTime,
    reading_order: i64,
    equivalence_key: Option<String>,
    record_hash: Vec<u8>,
    payload: Value,
}
impl Row {
    fn candidate(&self, rule: &Transitions) -> Result<Option<Step<Uuid>>> {
        Ok(rule.step(self.order()?, self.id, &self.event_type, &self.payload))
    }

    fn order(&self) -> Result<Order> {
        let location = match (self.material_id, self.record_offset) {
            (Some(material), Some(offset)) => Some((
                RecordLocation {
                    material: MaterialId(material),
                    record_offset: u64::try_from(offset).map_err(|error| {
                        crate::Error::Invalid(format!("negative record offset: {error}"))
                    })?,
                },
                u64::try_from(self.output_index).map_err(|error| {
                    crate::Error::Invalid(format!("negative output_index: {error}"))
                })?,
            )),
            _ => None,
        };
        Ok(Order {
            at: Timestamp(self.at),
            reading: ReadingOrder(self.reading_order),
            record: RecordOrder::of(
                &self.event_type,
                &self.source,
                &self.payload,
                location,
                self.equivalence_key.as_deref(),
                self.record_hash.as_slice().try_into().map_err(|error| {
                    crate::Error::Invalid(format!("invalid record hash size: {error}"))
                })?,
            )
            .ok_or_else(|| {
                crate::Error::Invalid("state transition has no record identity".into())
            })?,
        })
    }
}

#[derive(Default)]
pub(super) struct Selection {
    pub ids: Vec<Uuid>,
    /// The spans the day, its predecessors and its closers were read from.
    pub reads: Vec<Read>,
}

#[allow(clippy::too_many_arguments)]
fn rows<'a>(
    conn: &'a mut PgConnection,
    kinds: &[Kind],
    fields: &[String],
    start: OffsetDateTime,
    end: Option<OffsetDateTime>,
    limit: Option<i64>,
    candidates: &[Value],
    stops: &[String],
) -> impl futures::Stream<Item = sqlx::Result<Row>> + Unpin + 'a {
    let (types, contains) = kind_arrays(kinds);
    sqlx::query_file_as!(
        Row,
        "src/derivations/sql/state_transition_rows.sql",
        &types,
        &contains,
        start,
        end,
        fields,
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

pub(super) async fn resolve(
    conn: &mut PgConnection,
    rule: &Transitions,
    start: OffsetDateTime,
    end: OffsetDateTime,
) -> Result<Selection> {
    let fields = rule.fields();
    let selected = rule.inputs();
    let mut result = Selection::default();
    result.reads.extend(
        selected
            .iter()
            .map(|kind| between(kind, Some(start), Some(end), false)),
    );
    let mut day = Vec::new();
    let mut prior = HashMap::<String, Option<Step<Uuid>>>::new();
    {
        let mut stream = rows(conn, &selected, &fields, start, Some(end), None, &[], &[]);
        while let Some(row) = stream.try_next().await? {
            if let Some(step) = row.candidate(rule)? {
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
            Row,
            "src/derivations/sql/state_transition_prior.sql",
            &types,
            &contains,
            lower,
            before,
            &fields,
            &missing,
            take,
        )
        .fetch(&mut *conn);
        let mut count = 0;
        while let Some(row) = stream.try_next().await? {
            before = row.at;
            count += 1;
            // Containment can also find a bucket shadowed by another scope.
            if let Some(step) = row.candidate(rule)?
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

    // Each observed scope was read back to its predecessor, or to the start
    // of history when it has none.
    for (name, step) in &prior {
        let from = step.as_ref().map(|step| step.order.at.0);
        for kind in &rule.kinds {
            for field in state_transition::SCOPE_FIELDS {
                let mut kind = kind.clone();
                kind.equal
                    .push(((*field).to_owned(), Value::String(name.clone())));
                result.reads.push(between(&kind, from, Some(start), false));
            }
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
        && !stops.is_empty()
    {
        result.reads.extend(
            stops
                .iter()
                .map(|kind| between(kind, Some(first.order.at.0), Some(start), false)),
        );
        let mut stream = rows(
            conn,
            &stops,
            &fields,
            first.order.at.0,
            Some(start),
            None,
            &[],
            &[],
        );
        let mut page = Vec::new();
        let mut last = None;
        while let Some(row) = stream.try_next().await? {
            if last != Some(row.at) {
                fold.advance(&mut page);
                while let Some(step) = prior.pop_if(|step| step.order.at.0 <= row.at) {
                    page.push(step);
                }
                last = Some(row.at);
            }
            if let Some(step) = row.candidate(rule)? {
                page.push(step);
            }
        }
        fold.advance(&mut page);
    }
    day.extend(prior);
    fold.advance(&mut day);
    drop(day);

    // A refresh can introduce a host inside this very page. Keep all
    // interruption kinds eligible until no owned scope needs another row.
    let stops_read = stops.clone();
    let stop_types: Vec<_> = stops.into_iter().map(|k| k.event_type).collect();
    let mut after = end;
    let mut upper = end.checked_add(NEAR);
    let mut take = 256_i64;
    // How far the closers were read: past `end` only while a scope is open.
    let mut reach = Some(end);
    loop {
        let pending = candidates(fold.pending());
        if pending.is_empty() {
            break;
        }
        let mut stream = rows(
            conn,
            &selected,
            &fields,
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
            last = row.at;
            if let Some(step) = row.candidate(rule)? {
                page.push(step);
            }
        }
        fold.advance(&mut page);
        reach = if count >= take { Some(last) } else { upper };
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
    let closers = selected.iter().chain(&stops_read);
    result
        .reads
        .extend(closers.map(|kind| between(kind, Some(end), reach, false)));
    for run in fold.finish() {
        result.ids.push(run.start);
        result.ids.extend(run.refreshes);
        result.ids.extend(run.closer);
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
