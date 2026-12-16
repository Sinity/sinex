//! Sinex's rules read through the query engine and feed the shared
//! evaluator; the evaluator alone decides what fires.
use super::*;
use crate::Result;
use sinex_model::event_types::signal::RuleWritten;
use sinex_store::query::signals::WatchAnswer;
use sinex_store::signals::{Checkpoint, Evidence, Inputs};
use std::collections::{BTreeMap, BTreeSet};

/// Observe the authored rules in the snapshot at `seq`. A timer alone selects
/// only the rules due. The returned deadlines replace those of the selected rules.
pub(super) async fn evaluate(
    host: &Host<'_>,
    conn: &mut sqlx::PgConnection,
    state: &mut Checkpoint,
    at: Timestamp,
    seq: i64,
    read: sinex_store::ReadMark,
    subset: Option<&BTreeSet<String>>,
) -> Result<BTreeMap<String, i64>> {
    let (api, calendar) = (host.api, host.calendar);
    let now = millis(at)?;
    let mut deadlines = BTreeMap::new();
    sinex_store::query::set_grants(conn, "guarded").await?;
    let records = sinex_store::signals::rule_rows(conn, RuleWritten::EVENT_TYPE, seq).await?;
    let mut active = BTreeMap::new();
    for (id, payload) in records {
        if payload.get("withheld").is_some() {
            continue;
        }
        let Ok(written) = serde_json::from_value::<RuleWritten>(payload) else {
            continue;
        };
        if !written.withdrawn {
            active.insert(written.name.clone(), (id, written));
        }
    }
    let mut wanted: BTreeSet<_> = active
        .values()
        .map(|(_, written)| written.active.version.id.clone())
        .collect();
    if subset.is_none() {
        let volumes =
            sinex_store::telemetry::filesystems(conn, &api.host, crate::telemetry::EVERY * 3, seq)
                .await?;
        for (event, sample) in volumes {
            observe_storage(
                state,
                calendar,
                (event, &sample),
                now,
                read,
                &mut wanted,
                &active,
            )?;
        }
    }
    let removed: Vec<_> = state
        .rules
        .iter()
        .filter(|(id, _)| subset.is_none_or(|ids| ids.contains(*id)) && !wanted.contains(*id))
        .map(|(id, rule)| (id.clone(), rule.active.version.clone()))
        .collect();
    for (id, version) in removed {
        state.evaluator.withdraw(&version);
        state.rules.remove(&id);
    }
    for (_, (event, written)) in active {
        let rule = written.active;
        let key = rule.version.id.clone();
        if subset.is_some_and(|ids| !ids.contains(&key)) {
            continue;
        }
        match state.rules.get_mut(&key) {
            // A replayed rule keeps its revision under a new reading.
            Some(prior) if prior.active.version == rule.version => prior.event = event,
            prior => {
                // An archived newest revision leaves an older one current: it
                // is adopted afresh, since the evaluator only moves forward
                // within one rule's revisions.
                if let Some(prior) = prior
                    && prior.active.version.revision > rule.version.revision
                {
                    state.evaluator.withdraw(&prior.active.version);
                }
                state.evaluator.replace_rule(rule.clone(), now, calendar)?;
                state.rules.insert(
                    key.clone(),
                    sinex_store::signals::Rule {
                        active: rule.clone(),
                        event,
                        class: Class::Open,
                    },
                );
            }
        }
        let author = api
            .caller(match rule.author {
                ::signals::Author::Operator | ::signals::Author::Shipped => {
                    sinex_protocol::Access::Operator
                }
                _ => sinex_protocol::Access::Agent,
            })
            .await;
        // A rule reads only what its author could read when it was written
        // and can still read now.
        let mut granted = Vec::new();
        let mut readable = true;
        for required in &written.grants {
            let grant = match required {
                Class::Open => continue,
                Class::Guarded => "guarded",
                Class::Sealed => "sealed",
            };
            if author.grants.split(',').any(|current| current == grant) {
                granted.push(grant);
            } else {
                readable = false;
            }
        }
        sinex_store::query::set_grants(conn, &granted.join(",")).await?;
        let answer = if readable {
            rule_query(conn, &rule.rule, &api.context_at(at)?, seq).await?
        } else {
            None
        };
        if rule.rule.enabled
            && let Some(next) = answer.as_ref().and_then(|answer| answer.next_change)
        {
            deadlines.insert(key.clone(), deadline_millis(next)?);
        }
        // A historical answer can contain multiple readings of the same
        // occurrence. Check the whole delivery basis before observing any
        // rows. Filtering individual rows would invent a different answer.
        let answer = if let Some(answer) = answer.filter(|answer| answer.incomplete.is_none()) {
            let mut parents = vec![event.0];
            for row in &answer.rows {
                parents.extend(row.parents.iter().map(|id| id.0));
            }
            parents.sort_unstable();
            parents.dedup();
            read.holds(conn, &parents).await?.then_some(answer)
        } else {
            None
        };
        let mut rows = Vec::new();
        let mut value = None;
        let mut complete = answer.is_some();
        if let Some(answer) = answer {
            let state_rule = state.rules.get_mut(&key).expect("adopted above");
            state_rule.class = state_rule.class.max(answer.class);
            let rule_reference = rule_reference(&rule.rule.name);
            if let [row] = answer.rows.as_slice()
                && let Some(result) = row.result.as_object()
            {
                let mut numbers = result.values().filter_map(serde_json::Value::as_f64);
                if let (Some(number), None) = (numbers.next(), numbers.next()) {
                    value = Some(number);
                }
            }
            // Only the public projection can supply a threshold sample.
            if matches!(rule.rule.fires, ::signals::Fires::OnThreshold { .. }) && value.is_none() {
                complete = false;
            }
            for row in answer.rows {
                let occurrence = ::signals::Occurrence {
                    id: row.identity,
                    // Source keys and record coordinates already tell
                    // occurrences apart; a reread clock is not a new fact.
                    period: "native".into(),
                };
                let observed = row
                    .observed
                    .map(millis)
                    .transpose()?
                    .or_else(|| {
                        state
                            .evaluator
                            .observed_row(&rule.version, &occurrence)
                            .map(|row| row.observed)
                    })
                    .unwrap_or(now)
                    .min(now);
                rows.push(::signals::Row {
                    occurrence,
                    reference: row.reference.unwrap_or_else(|| rule_reference.clone()),
                    observed,
                    // The query carries the cited reading's time even when
                    // projected out. A prior checkpoint may contain an
                    // evaluation time in place of an unknown start.
                    start: row.start.map(millis).transpose()?,
                    end: row.end.map(millis).transpose()?,
                    origin: ::signals::Origin::Source,
                    evidence: serde_json::to_value(Evidence {
                        result: row.result,
                        inputs: Some(Inputs {
                            parents: row.parents,
                            read,
                        }),
                    })?,
                });
            }
        }
        state.evaluator.observe(::signals::Evaluation {
            rule: rule.version,
            at: now,
            complete,
            rows,
            value,
        })?;
    }
    Ok(deadlines)
}

/// SQLx nests this transaction as a savepoint in the step's read snapshot.
/// Roll back after a failed answer before reading another rule. Connection,
/// transaction and unexpected store failures escape.
async fn rule_query(
    conn: &mut sqlx::PgConnection,
    rule: &::signals::Rule,
    ctx: &sinex_query::Context,
    seq: i64,
) -> Result<Option<WatchAnswer>> {
    use sinex_store::Error as StoreError;

    let mut savepoint = conn.begin().await?;
    match sinex_store::query::signals::evaluate(&mut savepoint, &rule.query, ctx, seq, SOURCE).await
    {
        Ok(answer) => {
            savepoint.commit().await?;
            Ok(Some(answer))
        }
        Err(error) => {
            savepoint.rollback().await?;
            let reason = match &error {
                StoreError::Query(_)
                | StoreError::Invalid(_)
                | StoreError::InvalidCitation(_)
                | StoreError::NotFound(_) => error.to_string(),
                StoreError::Database(sqlx::Error::Database(db)) => {
                    // PostgreSQL data exceptions can quote private inputs.
                    let Some(code) = db.code().filter(|code| code.starts_with("22")) else {
                        return Err(error.into());
                    };
                    format!("query data exception (SQLSTATE {code})")
                }
                StoreError::Database(sqlx::Error::ColumnDecode { index, source })
                    if index == "0"
                        && source
                            .downcast_ref::<serde_json::Error>()
                            .is_some_and(|json| {
                                json.is_syntax()
                                    && json.to_string().starts_with("number out of range at line ")
                            }) =>
                {
                    // The JSONB result can hold numbers beyond serde_json's range.
                    // serde_json exposes this syntax error only through its message.
                    return Ok(None);
                }
                _ => return Err(error.into()),
            };
            eprintln!("sinexd: signals: rule {}: {reason}", rule.name);
            Ok(None)
        }
    }
}

/// The citation of a rule by its source record key, for rows that name no
/// single reading (groups and aggregates). It follows the rule's revisions.
pub(super) fn rule_reference(name: &str) -> String {
    let key = sinex_model::EquivalenceKey::of(
        RuleWritten::EVENT_TYPE,
        &["name"],
        &serde_json::json!({ "name": name }),
    )
    .expect("rule name is present");
    sinex_query::citation(
        "key",
        &format!(
            "{}/{}/{}",
            sinex_sources::sources::signals::SPEC.name,
            RuleWritten::EVENT_TYPE,
            key.0
        ),
    )
}

/// Shipped forecasts are measurements. Their source event is also the
/// authority for the delivery, with no synthetic authored record.
pub(super) fn observe_storage(
    state: &mut Checkpoint,
    calendar: &::signals::DayCalendar,
    (event, sample): (sinex_model::EventId, &sinex_store::telemetry::Sample),
    now: i64,
    read: sinex_store::ReadMark,
    wanted: &mut BTreeSet<String>,
    authored: &BTreeMap<String, (sinex_model::EventId, RuleWritten)>,
) -> Result<()> {
    use ::signals::{
        ActiveRule, Author, Compare, Deliver, Evaluation, Fires, Occurrence, Origin, Row, Rule,
        RuleVersion,
    };
    for (limit, interrupt) in crate::telemetry::storage::WARNINGS {
        let name = format!("filesystem-{}-{}d", sample.name, limit / 86400);
        if authored.contains_key(&name) {
            continue;
        }
        let key = format!("storage/{}", name);
        wanted.insert(key.clone());
        let version = RuleVersion {
            product: PRODUCT.into(),
            id: key.clone(),
            revision: 1,
        };
        let rule = Rule {
            name,
            query: format!(
                "Filesystem {} has less than {} days of space left",
                sample.name,
                limit / 86400
            ),
            fires: Fires::OnThreshold {
                value: limit as f64,
                compare: Compare::Less,
            },
            duration: Default::default(),
            min_change: 1,
            deliver: Deliver::Notice,
            target: None,
            command: None,
            interrupt,
            quiet_hours: None,
            rate_limit: None,
            scope: None,
            to: Vec::new(),
            enabled: true,
        };
        if let Some(existing) = state.rules.get_mut(&key) {
            existing.event = event;
        } else {
            let active = ActiveRule {
                version: version.clone(),
                rule,
                author: Author::Shipped,
                via: "telemetry".into(),
                live: true,
                shipped: Default::default(),
            };
            state
                .evaluator
                .replace_rule(active.clone(), now, calendar)?;
            state.rules.insert(
                key,
                sinex_store::signals::Rule {
                    active,
                    event,
                    class: Class::Open,
                },
            );
        }
        // A flat series clears a warning. A gap or missing sample cannot.
        let value = sample.measures.get("seconds_left").copied().or_else(|| {
            (sample.measures.get("consumed_bytes") == Some(&0.0)).then_some(limit as f64)
        });
        state.evaluator.observe(Evaluation {
            rule: version,
            at: now,
            complete: value.is_some(),
            value,
            rows: vec![Row {
                occurrence: Occurrence {
                    id: sample.name.clone(),
                    period: "native".into(),
                },
                reference: format!("sinex:ev/{event}"),
                observed: millis(sample.sampled_at)?.min(now),
                start: None,
                end: None,
                origin: Origin::Source,
                evidence: serde_json::to_value(Evidence {
                    result: serde_json::to_value(sample)?,
                    inputs: Some(Inputs {
                        parents: Vec::new(),
                        read,
                    }),
                })?,
            }],
        })?;
    }
    Ok(())
}
