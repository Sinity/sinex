//! Standing queries use the query binder and compiler and keep its complete order.
use super::*;
use compile::identity::Identity;
use sinex_model::{Class, EventId, Timestamp};
use std::collections::HashMap;

#[derive(Clone, Debug)]
pub struct SignalRow {
    /// Logical subject, independent of the readings currently used as evidence.
    pub identity: String,
    pub reference: Option<String>,
    pub event: Option<EventId>,
    /// Private contributors of this row, independent of the displayed fields.
    pub parents: Vec<EventId>,
    pub observed: Option<Timestamp>,
    pub start: Option<Timestamp>,
    pub end: Option<Timestamp>,
    pub result: Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Incomplete {
    Projection,
    Sealed,
}

#[derive(Clone, Debug)]
pub struct SignalAnswer {
    pub rows: Vec<SignalRow>,
    pub class: Class,
    pub incomplete: Option<Incomplete>,
    pub live: bool,
    pub read_as: i64,
}

/// The caller supplies one repeatable read snapshot and the rule's current
/// grants. No page boundary or presentation field determines occurrence identity.
pub async fn standing_query(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    seq: i64,
    own_source: &str,
) -> Result<SignalAnswer> {
    let mut ctx = ctx.clone();
    ctx.catalog = Some(catalog(conn, None).await?);
    let input = sinex_query::template::parse(text, &ctx)?;
    let mut bound = saved::resolve(conn, input).await?.bind(&ctx)?;
    let mut seq = seq;
    for stage in &bound.stages {
        match stage {
            Stage::AsOf(AsOf::Seq(position)) => seq = *position,
            Stage::AsOf(AsOf::Time(at)) => seq = seq_at(conn, *at).await?,
            _ => {}
        }
    }
    let head = current_seq(conn).await?;
    if seq < 0 || seq > head {
        return Err(Error::Invalid(
            "signal query position is outside the archive".into(),
        ));
    }
    let dependencies = bound.read_dependencies(seq == head);
    validate_references(conn, &dependencies, seq).await?;
    let live = bound
        .source
        .alias()
        .is_some_and(|alias| matches!(alias.name, "now" | "intervals"));
    let grants = current_grants(conn).await?;
    let mut class = if grants.split(',').any(|grant| grant == "sealed") {
        Class::Sealed
    } else if grants.split(',').any(|grant| grant == "guarded") {
        Class::Guarded
    } else {
        Class::Open
    };
    if !super::projections_ready(conn, &dependencies, seq).await? {
        return Ok(SignalAnswer {
            rows: Vec::new(),
            class,
            incomplete: Some(Incomplete::Projection),
            live,
            read_as: seq,
        });
    }
    exclude_signals(&mut bound, own_source);
    if matches!(
        bound.source,
        Source::Recall { .. } | Source::RecallLast { .. } | Source::RecallMark { .. }
    ) {
        let selection = recall::select(conn, &bound.source, &ctx, seq).await?;
        bound.source = Source::Table {
            table: Table::Events,
            alias: None,
        };
        bound.filter = Some(match bound.filter.take() {
            Some(filter) => Expr::And(vec![selection.filter(), filter]),
            None => selection.filter(),
        });
    }
    let shape = Identity::of(&bound);
    let selected = select_rows(conn, &bound, &ctx, seq, head).await?;
    let secret = crate::store_secret::key(conn).await?;
    let key = blake3::derive_key("sinex.owner_protocol.signal_occurrence.v1", &secret);
    let readings = load_readings(conn, &selected, &key, live, &mut class).await?;
    let mut rows = Vec::with_capacity(selected.len());
    for row in selected {
        // Only the physical outer event supplies a citation and clock. A
        // match can add many parents without changing this subject at all.
        let outer = row.event.map(|id| reading(&readings, id)).transpose()?;
        rows.push(SignalRow {
            identity: occurrence(&shape, &row.identity, &readings, &key)?,
            reference: row.event.map(|id| format!("sinex:ev/{id}")),
            event: row.event,
            parents: row.parents,
            observed: outer.and_then(|r| r.observed),
            start: outer.and_then(|r| r.start),
            end: outer.and_then(|r| r.end),
            result: row.result,
        });
    }
    Ok(SignalAnswer {
        rows,
        class,
        incomplete: (class == Class::Sealed).then_some(Incomplete::Sealed),
        live,
        read_as: seq,
    })
}

#[derive(Deserialize)]
struct Selected {
    identity: String,
    event: Option<EventId>,
    parents: Vec<EventId>,
    result: Json,
}

async fn select_rows(
    conn: &mut PgConnection,
    bound: &Plan,
    ctx: &Context,
    seq: i64,
    head: i64,
) -> Result<Vec<Selected>> {
    if let Source::Walk { walk, reference } = &bound.source {
        return walk::walk_at(conn, *walk, reference, seq, head)
            .await?
            .into_iter()
            // Walks bypass the SQL compiler and its source filters.
            .filter(|row| {
                !row["event_type"]
                    .as_str()
                    .is_some_and(|kind| kind.starts_with("signal."))
                    && row["payload"]["extra"].get("signal_origin").is_none()
            })
            .map(|result| {
                let id: EventId = serde_json::from_value(result["id"].clone())
                    .map_err(|_| Error::Invalid("signal walk lost its reading identity".into()))?;
                Ok(Selected {
                    identity: id.to_string(),
                    event: Some(id),
                    parents: vec![id],
                    result,
                })
            })
            .collect();
    }
    let compiled = super::compile_query(conn, ctx, seq, bound).await?;
    let select = format!(
        r#"SELECT jsonb_build_object('identity', q."_row_identity", 'event', q."_event_id",
            'parents', q."_parents", 'result', {})"#,
        compiled.json_object()
    );
    let (sql, params) = compiled.project(select).render();
    let rows = sql::bind_scalar(
        sqlx::query_scalar::<_, sqlx::types::Json<Selected>>(&sql),
        params,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| row.0).collect())
}

struct Reading {
    identity: String,
    observed: Option<Timestamp>,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
}

/// Original keys identify a fact even when grants mask the displayed key.
/// Only a keyed digest leaves this read. Payload times require visibility.
async fn load_readings(
    conn: &mut PgConnection,
    selected: &[Selected],
    key: &[u8; 32],
    live: bool,
    class: &mut Class,
) -> Result<HashMap<EventId, Reading>> {
    let mut ids: Vec<_> = selected
        .iter()
        .flat_map(|row| row.parents.iter().map(|id| id.0))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let mut readings = HashMap::with_capacity(ids.len());
    for batch in ids.chunks(1024) {
        let details = sqlx::query!(
            r#"SELECT id, class, ts_coided, ts_orig, source, event_type,
                 equivalence_key, material_id, record_offset, output_index,
                 CASE WHEN $2 AND core.class_visible(class) THEN
                   jsonb_build_object('started_at', payload->'started_at', 'ended_at', payload->'ended_at',
                     'fenced_at', payload->'fenced_at', 'end', payload->'end', 'observed_until', payload->'observed_until')
                 END AS "times?"
               FROM core.events WHERE id = ANY($1::uuid[])"#,
            batch,
            live,
        )
        .fetch_all(&mut *conn)
        .await?;
        if details.len() != batch.len() {
            return Err(Error::Invalid(
                "signal query reading became unavailable".into(),
            ));
        }
        for detail in details {
            *class = (*class).max(crate::privacy::parse_class(&detail.class)?);
            let identity = if let Some(record_key) = detail.equivalence_key {
                digest(key, &("key", detail.source, detail.event_type, record_key))?
            } else if let (Some(material), Some(offset)) =
                (detail.material_id, detail.record_offset)
            {
                digest(
                    key,
                    &(
                        "record",
                        material,
                        offset,
                        detail.event_type,
                        detail.output_index,
                    ),
                )?
            } else {
                // A historical keyless derived result identifies only its reading.
                digest(key, &("native_event", detail.id))?
            };
            let time =
                |field: &str| Timestamp::deserialize(detail.times.as_ref()?.get(field)?).ok();
            readings.insert(
                EventId(detail.id),
                Reading {
                    identity,
                    observed: detail.ts_coided.map(Timestamp),
                    start: time("started_at").or_else(|| detail.ts_orig.map(Timestamp)),
                    end: ["ended_at", "fenced_at", "end", "observed_until"]
                        .into_iter()
                        .find_map(time),
                },
            );
        }
    }
    Ok(readings)
}

fn reading(readings: &HashMap<EventId, Reading>, id: EventId) -> Result<&Reading> {
    readings
        .get(&id)
        .ok_or_else(|| Error::Invalid("signal event is missing from its lineage".into()))
}

fn digest(key: &[u8; 32], subject: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(subject).map_err(|error| Error::Invalid(error.to_string()))?;
    Ok(format!("native:{}", blake3::keyed_hash(key, &bytes)))
}

fn occurrence(
    shape: &Identity,
    identity: &str,
    readings: &HashMap<EventId, Reading>,
    key: &[u8; 32],
) -> Result<String> {
    match shape {
        Identity::Text | Identity::Group => Ok(identity.to_owned()),
        Identity::Event => {
            let id = identity
                .parse()
                .map_err(|_| Error::Invalid("invalid signal event identity".into()))?;
            Ok(reading(readings, EventId(id))?.identity.clone())
        }
        Identity::Pair(left, right) => {
            // Each nested pair is itself a string. Metadata IDs can also be
            // integers. Never infer the shape from a value or the parent set.
            let parts: [Json; 2] = serde_json::from_str(identity)
                .map_err(|_| Error::Invalid("invalid signal pair identity".into()))?;
            let part = |shape: &Identity, value: &Json| match value {
                Json::String(text) => occurrence(shape, text, readings, key),
                Json::Number(number) if matches!(shape, Identity::Text) => Ok(number.to_string()),
                _ => Err(Error::Invalid("invalid signal pair component".into())),
            };
            digest(
                key,
                &("pair", part(left, &parts[0])?, part(right, &parts[1])?),
            )
        }
    }
}

/// Both sides of a match can contribute readings to the result. Exclude
/// the deliverer's own observations before filtering or grouping either side.
fn exclude_signals(bound: &mut Plan, own_source: &str) {
    let mut plans = vec![bound];
    while let Some(plan) = plans.pop() {
        exclude_source(plan, own_source);
        let mut predicates: Vec<_> = plan.filter.iter_mut().collect();
        if let Source::RecallLast {
            filter: Some(filter),
        } = &mut plan.source
        {
            predicates.push(filter);
        }
        for stage in &mut plan.stages {
            match stage {
                Stage::Join(join) | Stage::Match(join) => plans.push(&mut join.inner),
                Stage::Where(filter) => predicates.push(filter),
                _ => {}
            }
        }
        while let Some(predicate) = predicates.pop() {
            match predicate {
                Expr::Order(join) => plans.push(&mut join.inner),
                Expr::And(items) | Expr::Or(items) => predicates.extend(items),
                Expr::Not(inner) => predicates.push(inner),
                _ => {}
            }
        }
    }
}

fn exclude_source(bound: &mut Plan, own_source: &str) {
    use sinex_query::Op;
    let table = bound.source.table();
    let exclude = |field: &str, op, value: &str| {
        Expr::Not(Box::new(Expr::Compare {
            lhs: Operand::Field(FieldRef::Field(
                table.field(field).expect("declared signal filter field"),
            )),
            op,
            rhs: sinex_query::Value::Text(value.into()),
        }))
    };
    let filter = match table {
        table if table.is_events() => {
            let product_delivery = Expr::Exists(Operand::Field(FieldRef::Payload {
                path: vec!["extra".into(), "signal_origin".into()],
                ty: sinex_query::tables::FieldType::Json,
            }));
            Expr::And(vec![
                exclude("event_type", Op::Prefix, "signal."),
                Expr::Not(Box::new(product_delivery)),
            ])
        }
        Table::Runs => exclude("producer", Op::Eq, "signals"),
        Table::Materials => exclude("parser", Op::Eq, "signals"),
        Table::Sources => exclude("source", Op::Eq, own_source),
        _ => return,
    };
    bound.filter = Some(match bound.filter.take() {
        Some(prior) => Expr::And(vec![prior, filter]),
        None => filter,
    });
}
