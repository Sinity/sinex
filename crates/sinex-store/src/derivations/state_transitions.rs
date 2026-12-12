//! Read only the prior boundaries and the forward transitions a state day
//! needs. A transition that names no scope opens no interval, so it selects
//! no scope here: it has no prior state and no closer to look for.
use super::*;
use futures::TryStreamExt;
use sinex_model::state_transition::{self, Order, RecordOrder, SubjectField, Target};
use sinex_model::{MaterialId, ReadingOrder, RecordLocation};
use std::collections::HashMap;

// Probe disjoint ranges close to the day first. In particular a UUID chunk
// can hold imports from many dates. The open last range is essential.
const NEAR: time::Duration = time::Duration::hours(1);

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
    fn order(&self) -> Result<Order> {
        let location = match (self.material_id, self.record_offset) {
            (Some(material), Some(offset)) => Some((
                RecordLocation {
                    material: MaterialId(material),
                    record_offset: u64::try_from(offset)
                        .map_err(|_| crate::Error::Invalid("negative record offset".into()))?,
                },
                u64::try_from(self.output_index)
                    .map_err(|_| crate::Error::Invalid("negative output_index".into()))?,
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
                self.record_hash
                    .as_slice()
                    .try_into()
                    .map_err(|_| crate::Error::Invalid("invalid record hash size".into()))?,
            )
            .ok_or_else(|| {
                crate::Error::Invalid("state transition has no record identity".into())
            })?,
        })
    }
    fn scope(&self) -> Option<String> {
        state_transition::scope(&self.payload)
    }
}

struct Scope {
    prior: Option<Prior>,
    latest: Observation,
    closer: Option<OffsetDateTime>,
}

struct Prior {
    state: Observation,
    at: OffsetDateTime,
    ids: Vec<Uuid>,
}

struct Observation {
    order: Order,
    payload: Value,
}

impl Observation {
    fn interrupted(&self, name: &str, order: &Order, target: &Target<'_>) -> bool {
        self.order < *order && target.matches(name, &self.payload)
    }
}

pub(super) struct Boundaries {
    #[cfg(test)]
    pub from: OffsetDateTime,
    pub until: OffsetDateTime,
    pub prior: Vec<Uuid>,
    #[cfg(test)]
    pub visited: usize,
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

fn candidates(scopes: &HashMap<String, Scope>, wanted: impl Fn(&Scope) -> bool) -> Vec<Value> {
    scopes
        .iter()
        .filter(|(_, scope)| wanted(scope))
        .flat_map(|(name, _)| {
            state_transition::SCOPE_FIELDS
                .iter()
                .map(move |field| serde_json::json!({(*field): name}))
        })
        .collect()
}

fn targets<'a>(row: &'a Row, interruptions: &'a [Neighbour]) -> impl Iterator<Item = Target<'a>> {
    interruptions
        .iter()
        .filter(move |n| {
            n.kinds
                .iter()
                .any(|kind| kind.admits(&row.event_type, &row.payload))
        })
        .filter_map(move |n| Target::new(&row.payload, n.per))
}

// SQL pages end on complete timestamps. Buffer only one timestamp to put
// ties in the same order as the fold.
fn advance(
    scopes: &mut HashMap<String, Scope>,
    tied: &mut Vec<(Order, Row)>,
    kinds: &[Kind],
    subjects: &[SubjectField],
    interruptions: &[Neighbour],
) {
    tied.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    for (order, row) in tied.drain(..) {
        if kinds
            .iter()
            .any(|kind| kind.admits(&row.event_type, &row.payload))
        {
            if let Some(scope) = row.scope().and_then(|name| scopes.get_mut(&name))
                && scope.closer.is_none()
            {
                if state_transition::refreshes(
                    state_transition::subject(subjects, &scope.latest.payload).as_deref(),
                    state_transition::subject(subjects, &row.payload).as_deref(),
                ) {
                    scope.latest = Observation {
                        order,
                        payload: row.payload,
                    };
                } else {
                    scope.closer = Some(row.at);
                }
            }
        } else {
            for target in targets(&row, interruptions) {
                for (name, scope) in scopes.iter_mut() {
                    if scope.closer.is_none() && scope.latest.interrupted(name, &order, &target) {
                        scope.closer = Some(row.at);
                    }
                }
            }
        }
    }
}

pub(super) async fn resolve(
    conn: &mut PgConnection,
    kinds: &[Kind],
    start: OffsetDateTime,
    end: OffsetDateTime,
    subjects: &[SubjectField],
    interruptions: &[Neighbour],
) -> Result<Boundaries> {
    let mut fields: Vec<String> = state_transition::payload_fields(subjects)
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut selected = kinds.to_vec();
    selected.extend(interruptions.iter().flat_map(|n| n.kinds.iter().cloned()));
    for field in interruptions.iter().filter_map(|n| n.per) {
        if !fields.iter().any(|selected| selected == field) {
            fields.push(field.into());
        }
    }
    for kind in &selected {
        for (field, _) in &kind.equal {
            if !fields.contains(field) {
                fields.push(field.clone());
            }
        }
    }
    let mut scopes: HashMap<String, Scope> = HashMap::new();
    #[cfg(test)]
    let mut visited = 0;
    {
        // Every touched scope has a day observation later than any prior.
        // Keep its latest reading now, before considering interruptions.
        let mut day = rows(conn, kinds, &fields, start, Some(end), None, &[], &[]);
        while let Some(row) = day.try_next().await? {
            #[cfg(test)]
            {
                visited += 1;
            }
            if kinds
                .iter()
                .any(|kind| kind.admits(&row.event_type, &row.payload))
                && let Some(name) = row.scope()
            {
                let order = row.order()?;
                if scopes
                    .get(&name)
                    .is_none_or(|scope| order > scope.latest.order)
                {
                    scopes.insert(
                        name,
                        Scope {
                            prior: None,
                            latest: Observation {
                                order,
                                payload: row.payload,
                            },
                            closer: None,
                        },
                    );
                }
            }
        }
    }

    let (types, contains) = kind_arrays(kinds);
    let mut before = start;
    let mut lower = start.checked_sub(NEAR);
    let mut take = 1_i64;
    loop {
        // Do not keep walking a busy scope while looking for a missing one.
        // Containment is only a candidate filter (e.g. scope shadows bucket).
        let candidates = candidates(&scopes, |scope| scope.prior.is_none());
        if candidates.is_empty() {
            break;
        }
        let mut prior = sqlx::query_file_as!(
            Row,
            "src/derivations/sql/state_transition_prior.sql",
            &types,
            &contains,
            lower,
            before,
            &fields,
            &candidates,
            take,
        )
        .fetch(&mut *conn);
        let mut found = None;
        let mut count = 0;
        while let Some(row) = prior.try_next().await? {
            #[cfg(test)]
            {
                visited += 1;
            }
            found = Some(row.at);
            count += 1;
            if kinds
                .iter()
                .any(|kind| kind.admits(&row.event_type, &row.payload))
                && let Some(scope) = row.scope().and_then(|name| scopes.get_mut(&name))
                && scope.prior.as_ref().is_none_or(|prior| prior.at == row.at)
            {
                let order = row.order()?;
                if let Some(prior) = &mut scope.prior {
                    prior.ids.push(row.id);
                    if order > prior.state.order {
                        prior.state = Observation {
                            order,
                            payload: row.payload,
                        };
                    }
                } else {
                    scope.prior = Some(Prior {
                        state: Observation {
                            order,
                            payload: row.payload,
                        },
                        at: row.at,
                        ids: vec![row.id],
                    });
                }
            }
        }
        if let Some(at) = found
            && count >= take
        {
            before = at;
            // A long run of shadowed buckets or containment false positives
            // should not need a new plan for each distinct timestamp.
            take = take.saturating_mul(2);
        } else if let Some(edge) = lower.take() {
            before = edge;
            take = 1;
        } else {
            break;
        }
    }

    // For each edge, only interruptions following the last state at
    // that edge matter. The day's first state cannot supply a prior host.
    let stop_kinds: Vec<_> = interruptions
        .iter()
        .flat_map(|n| n.kinds.iter().cloned())
        .collect();
    if !scopes.is_empty() && !stop_kinds.is_empty() {
        let from = scopes
            .values()
            .filter_map(|s| s.prior.as_ref().map(|prior| prior.at))
            .min()
            .unwrap_or(start);
        let mut stops = rows(conn, &stop_kinds, &fields, from, Some(end), None, &[], &[]);
        while let Some(row) = stops.try_next().await? {
            #[cfg(test)]
            {
                visited += 1;
            }
            let order = row.order()?;
            for target in targets(&row, interruptions) {
                for (name, scope) in &mut scopes {
                    if row.at < start {
                        if let Some(prior) = &mut scope.prior
                            && prior.state.interrupted(name, &order, &target)
                        {
                            if prior.at != row.at {
                                prior.ids.clear();
                                prior.at = row.at;
                            }
                            prior.ids.push(row.id);
                        }
                    } else if scope.latest.interrupted(name, &order, &target) {
                        scope.closer.get_or_insert(row.at);
                    }
                }
            }
        }
    }

    // Future refreshes can change which subsequent interruptions apply.
    let stop_types: Vec<_> = stop_kinds.into_iter().map(|k| k.event_type).collect();
    let mut after = end;
    let mut upper = end.checked_add(NEAR);
    let mut take = 256_i64;
    loop {
        let pending = candidates(&scopes, |scope| scope.closer.is_none());
        if pending.is_empty() {
            break;
        }
        let mut future = rows(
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
        let mut tied = Vec::new();
        while let Some(row) = future.try_next().await? {
            #[cfg(test)]
            {
                visited += 1;
            }
            count += 1;
            if row.at != last {
                advance(&mut scopes, &mut tied, kinds, subjects, interruptions);
                last = row.at;
            }
            tied.push((row.order()?, row));
        }
        advance(&mut scopes, &mut tied, kinds, subjects, interruptions);
        if count >= take {
            // WITH TIES exhausted this timestamp, including all host changes.
            let Some(next) = last.checked_add(time::Duration::MICROSECOND) else {
                break;
            };
            after = next;
            take = take.saturating_mul(2);
        } else if let Some(edge) = upper.take() {
            after = edge;
        } else {
            break;
        }
    }
    #[cfg(test)]
    let from = scopes
        .values()
        .filter_map(|s| s.prior.as_ref().map(|prior| prior.at))
        .min()
        .map_or(start, |at| start.min(at));
    let until = scopes
        .values()
        .map(|scope| scope.closer.unwrap_or(scope.latest.order.at.0))
        .max()
        .map_or(end, |at| end.max(at));
    let until = Timestamp::from_unix_ns(Timestamp(until).unix_ns() + 1_000)
        .map_err(|error| crate::Error::Invalid(error.to_string()))?
        .0;
    Ok(Boundaries {
        #[cfg(test)]
        from,
        until,
        prior: scopes
            .into_values()
            .filter_map(|scope| scope.prior)
            .flat_map(|prior| prior.ids)
            .collect(),
        #[cfg(test)]
        visited,
    })
}

#[cfg(test)]
async fn bounds(
    conn: &mut PgConnection,
    kinds: &[Kind],
    start: OffsetDateTime,
    end: OffsetDateTime,
    subjects: &[SubjectField],
    interruptions: &[Neighbour],
) -> Result<(OffsetDateTime, OffsetDateTime)> {
    let result = resolve(conn, kinds, start, end, subjects, interruptions).await?;
    Ok((result.from, result.until))
}

#[cfg(test)]
mod tests;
