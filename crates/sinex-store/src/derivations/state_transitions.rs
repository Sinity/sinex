//! Read only the prior boundaries and the forward transitions a state day
//! needs. A transition that names no scope opens no interval, so it selects
//! no scope here: it has no prior state and no closer to look for.
use super::*;
use futures::TryStreamExt;
use sinex_model::state_transition::{self, SubjectField};
use std::collections::{HashMap, HashSet};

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
    payload: Value,
}
impl Row {
    fn stable(&self) -> Result<String> {
        let location = match (self.material_id, self.record_offset) {
            (Some(material), Some(offset)) => Some((
                material.to_string(),
                u64::try_from(offset)
                    .map_err(|_| crate::Error::Invalid("negative record offset".into()))?,
                u64::try_from(self.output_index)
                    .map_err(|_| crate::Error::Invalid("negative output_index".into()))?,
            )),
            _ => None,
        };
        Ok(sinex_model::record::stable_from_parts(
            &self.event_type,
            &self.source,
            &self.payload,
            location,
            self.equivalence_key.as_deref(),
            &self.id.to_string(),
        ))
    }
    fn scope(&self) -> Option<String> {
        state_transition::scope(&self.payload)
    }
}

#[derive(Default)]
struct Scope {
    previous: Option<OffsetDateTime>,
    prior: Vec<Uuid>,
    latest: Option<Observation>,
    closer: Option<OffsetDateTime>,
    refresh: Option<OffsetDateTime>,
    field_values: HashMap<&'static str, HashSet<String>>,
}
struct Observation {
    order: (OffsetDateTime, i64, String),
    subject: Option<String>,
    stop: bool,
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

fn remember(scope: &mut Scope, payload: &Value, fields: &[&'static str]) {
    for field in fields {
        if let Some(value) = payload.get(*field).and_then(Value::as_str) {
            scope
                .field_values
                .entry(*field)
                .or_default()
                .insert(value.to_owned());
        }
    }
}
fn observe(
    scope: &mut Scope,
    row: &Row,
    stable: &str,
    stop: bool,
    start: OffsetDateTime,
    end: OffsetDateTime,
    subjects: &[SubjectField],
) {
    if row.at < start && scope.previous.is_none_or(|prior| row.at >= prior) {
        if scope.previous != Some(row.at) {
            scope.prior.clear();
        }
        scope.previous = Some(row.at);
        scope.prior.push(row.id);
    }
    if row.at < end {
        let order = (row.at, row.reading_order, stable.to_owned());
        if scope.latest.as_ref().is_none_or(|last| order >= last.order) {
            scope.latest = Some(Observation {
                order,
                subject: state_transition::subject(subjects, &row.payload),
                stop,
            });
        }
    } else if scope.closer.is_none()
        && let Some(last) = &scope.latest
        && !last.stop
    {
        let subject = state_transition::subject(subjects, &row.payload);
        if stop || last.subject.is_none() || last.subject != subject {
            scope.closer = Some(row.at);
        } else {
            scope.refresh = Some(row.at);
        }
    }
}

pub(super) async fn resolve(
    conn: &mut PgConnection,
    kinds: &[Kind],
    start: OffsetDateTime,
    end: OffsetDateTime,
    subjects: &[SubjectField],
    interruptions: &[Nearest],
) -> Result<Boundaries> {
    let mut fields: Vec<String> = state_transition::payload_fields(subjects)
        .into_iter()
        .map(str::to_owned)
        .collect();
    let interruption_fields: Vec<_> = interruptions.iter().filter_map(|n| n.per).collect();
    let mut selected = kinds.to_vec();
    selected.extend(interruptions.iter().flat_map(|n| n.kinds.iter().cloned()));
    for field in &interruption_fields {
        if !fields.iter().any(|selected| selected == *field) {
            fields.push((*field).into());
        }
    }
    for kind in &selected {
        if let Some(equal) = kind.contains.as_object() {
            for field in equal.keys() {
                if !fields.contains(field) {
                    fields.push(field.clone());
                }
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
                let scope = scopes.entry(name).or_default();
                remember(scope, &row.payload, &interruption_fields);
                observe(scope, &row, &row.stable()?, false, start, end, subjects);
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
        let candidates = candidates(&scopes, |scope| scope.previous.is_none());
        if candidates.is_empty() {
            break;
        }
        let mut prior = sqlx::query_file!(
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
                && let Some(scope) =
                    state_transition::scope(&row.payload).and_then(|n| scopes.get_mut(&n))
                && scope.previous.is_none_or(|at| at == row.at)
            {
                remember(scope, &row.payload, &interruption_fields);
                scope.previous = Some(row.at);
                scope.prior.push(row.id);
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

    // A stop can match fields from any of the day's states or their priors.
    // Fold these only after all such fields are known.
    let stop_kinds: Vec<_> = interruptions
        .iter()
        .flat_map(|n| n.kinds.iter().cloned())
        .collect();
    if !scopes.is_empty() && !stop_kinds.is_empty() {
        let from = scopes
            .values()
            .filter_map(|s| s.previous)
            .min()
            .unwrap_or(start);
        let mut stops = rows(conn, &stop_kinds, &fields, from, Some(end), None, &[], &[]);
        while let Some(row) = stops.try_next().await? {
            #[cfg(test)]
            {
                visited += 1;
            }
            apply(
                &mut scopes,
                &row,
                kinds,
                subjects,
                interruptions,
                &interruption_fields,
                start,
                end,
            )?;
        }
    }

    // An interruption may name a host learned from a future refresh, so
    // restrict only state records to scopes that still need a closer.
    let stop_types: Vec<_> = stop_kinds.into_iter().map(|k| k.event_type).collect();
    let mut after = end;
    let mut upper = end.checked_add(NEAR);
    let mut take = 256_i64;
    loop {
        let pending = candidates(&scopes, |scope| {
            scope.closer.is_none() && scope.latest.as_ref().is_some_and(|last| !last.stop)
        });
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
        while let Some(row) = future.try_next().await? {
            #[cfg(test)]
            {
                visited += 1;
            }
            count += 1;
            last = row.at;
            apply(
                &mut scopes,
                &row,
                kinds,
                subjects,
                interruptions,
                &interruption_fields,
                start,
                end,
            )?;
        }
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
        .filter_map(|scope| scope.previous)
        .min()
        .map_or(start, |at| start.min(at));
    let until = scopes
        .values()
        .filter_map(|scope| scope.closer.or(scope.refresh))
        .max()
        .map_or(end, |at| end.max(at));
    let until = Timestamp::from_unix_ns(Timestamp(until).unix_ns() + 1_000)
        .map_err(|error| crate::Error::Invalid(error.to_string()))?
        .0;
    Ok(Boundaries {
        #[cfg(test)]
        from,
        until,
        prior: scopes.into_values().flat_map(|scope| scope.prior).collect(),
        #[cfg(test)]
        visited,
    })
}

#[allow(clippy::too_many_arguments)]
fn apply(
    scopes: &mut HashMap<String, Scope>,
    row: &Row,
    kinds: &[Kind],
    subjects: &[SubjectField],
    interruptions: &[Nearest],
    fields: &[&'static str],
    start: OffsetDateTime,
    end: OffsetDateTime,
) -> Result<()> {
    let stops: Vec<_> = interruptions
        .iter()
        .filter(|n| {
            n.kinds
                .iter()
                .any(|kind| kind.admits(&row.event_type, &row.payload))
        })
        .collect();
    let state = kinds
        .iter()
        .any(|kind| kind.admits(&row.event_type, &row.payload));
    if !state && stops.is_empty() {
        return Ok(());
    }
    let name = row.scope();
    let stable = row.stable()?;
    if stops.is_empty() {
        if let Some(scope) = name.and_then(|name| scopes.get_mut(&name)) {
            remember(scope, &row.payload, fields);
            observe(scope, row, &stable, false, start, end, subjects);
        }
        return Ok(());
    }
    if state && let Some(scope) = name.as_ref().and_then(|name| scopes.get_mut(name)) {
        remember(scope, &row.payload, fields);
    }
    for (scope_name, scope) in scopes {
        let matching = stops.iter().any(|n| {
            n.per.is_some_and(|field| {
                row.payload
                    .get(field)
                    .and_then(Value::as_str)
                    .is_some_and(|value| {
                        scope
                            .field_values
                            .get(field)
                            .is_some_and(|values| values.contains(value))
                    })
            })
        });
        if name.as_ref() == Some(scope_name) || matching {
            observe(
                scope,
                row,
                &stable,
                !stops.is_empty() && !state,
                start,
                end,
                subjects,
            );
        }
    }
    Ok(())
}

#[cfg(test)]
async fn bounds(
    conn: &mut PgConnection,
    kinds: &[Kind],
    start: OffsetDateTime,
    end: OffsetDateTime,
    subjects: &[SubjectField],
    interruptions: &[Nearest],
) -> Result<(OffsetDateTime, OffsetDateTime)> {
    let result = resolve(conn, kinds, start, end, subjects, interruptions).await?;
    Ok((result.from, result.until))
}

#[cfg(test)]
mod tests;
