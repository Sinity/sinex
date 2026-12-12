//! Standing queries use the query binder and compiler and keep its complete order.
use super::*;
use sinex_model::{Class, EventId};

#[derive(Clone, Debug)]
pub struct SignalRow {
    /// Compiler identity for groups and metadata, record coordinates or key for events.
    pub identity: String,
    pub reference: Option<String>,
    pub event: Option<EventId>,
    /// Private contributors of this row, independent of the displayed fields.
    pub parents: Vec<EventId>,
    pub observed: Option<sinex_model::Timestamp>,
    pub start: Option<sinex_model::Timestamp>,
    pub end: Option<sinex_model::Timestamp>,
    pub result: Json,
}
#[derive(Clone, Debug)]
pub struct SignalAnswer {
    pub rows: Vec<SignalRow>,
    pub class: Class,
    pub complete: bool,
    pub reason: Option<String>,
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
    ctx.catalog = Some(sinex_query::QueryCatalog::new(
        sinex_schema::kinds::all(conn).await?.into_values(),
    ));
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
    if let Some(reference) = bound.similar_reference()? {
        crate::vectors::validate_reference(conn, reference, seq).await?;
    }
    let live = bound
        .source
        .alias()
        .is_some_and(|alias| matches!(alias.name, "now" | "intervals"));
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
    exclude_signals(&mut bound, own_source);
    let grouped = bound
        .stages
        .iter()
        .any(|stage| matches!(stage, Stage::Group(_)));
    let event_rows = bound.source.table().is_events() && !grouped;
    let values: Vec<Json> = match &bound.source {
        Source::Walk { walk, reference } => walk::walk_at(conn, *walk, reference, seq, head)
            .await?
            .into_iter()
            // Walks bypass the SQL compiler and its source filters.
            .filter(|row| {
                !row["event_type"]
                    .as_str()
                    .is_some_and(|kind| kind.starts_with("signal."))
                    && row["payload"]["extra"].get("signal_origin").is_none()
            })
            .map(|row| serde_json::json!({"identity":row["id"],"parents":[row["id"]],"row":row}))
            .collect(),
        _ => {
            let (sql, params) = {
                let compiled = super::compile_query(conn, &ctx, seq, &bound).await?;
                let mut sql = SqlFragment::text(format!(
                    "SELECT jsonb_build_object('identity',q.\"_row_identity\",'parents',q.\"_parents\",'row',{}) FROM (",
                    compiled.json_object()
                ));
                sql.append(compiled.answer).push(") q");
                sql.render()
            };
            sql::bind_scalar(sqlx::query_scalar(&sql), params)
                .fetch_all(&mut *conn)
                .await?
        }
    };
    let grants = current_grants(conn).await?;
    let mut class = if grants.split(',').any(|grant| grant == "sealed") {
        Class::Sealed
    } else if grants.split(',').any(|grant| grant == "guarded") {
        Class::Guarded
    } else {
        Class::Open
    };
    let secret = crate::store_secret::key(conn).await?;
    let identity_key = blake3::derive_key("sinex.owner_protocol.signal_occurrence.v1", &secret);
    let mut rows = Vec::with_capacity(values.len());
    for mut value in values {
        let identity = value["identity"]
            .as_str()
            .ok_or_else(|| Error::Invalid("signal query lost its row identity".into()))?
            .to_owned();
        let mut row = SignalRow {
            identity,
            reference: None,
            event: None,
            parents: serde_json::from_value(value["parents"].take())
                .map_err(|error| Error::Invalid(format!("signal row lineage: {error}")))?,
            observed: None,
            start: None,
            end: None,
            result: value["row"].take(),
        };
        if event_rows {
            let id: uuid::Uuid = row
                .identity
                .parse()
                .map_err(|_| Error::Invalid("signal event row has no reading identity".into()))?;
            let details=sqlx::query!(r#"SELECT jsonb_build_object('material',original.material_id,'record_offset',original.record_offset,'output',original.output_index,'source',original.source,'kind',original.event_type,'key',original.equivalence_key,'observed',visible.ts_coided,'start',visible.ts_orig,'payload',visible.payload) AS "details!",visible.class::text AS "class!" FROM core.visible_events visible JOIN core.events original ON original.id=visible.id WHERE visible.id=$1"#,id).fetch_optional(&mut *conn).await?;
            let Some(details) = details else {
                return Err(Error::Invalid(
                    "signal query reading became unavailable".into(),
                ));
            };
            let stored_class = details.class;
            let details = details.details;
            class = class.max(
                serde_json::from_value(serde_json::json!(stored_class))
                    .map_err(|error| Error::Invalid(error.to_string()))?,
            );
            row.event = Some(EventId(id));
            let natural_key = if let Some(key) = details["key"].as_str() {
                serde_json::json!(["key", details["source"], details["kind"], key])
            } else if details["material"].is_string() {
                serde_json::json!([
                    "record",
                    details["material"],
                    details["record_offset"],
                    details["output"]
                ])
            } else {
                // Historical keyless derived rows have no invented natural key.
                serde_json::json!(["native_event", id])
            };
            row.identity = format!(
                "native:{}",
                blake3::keyed_hash(
                    &identity_key,
                    &serde_json::to_vec(&natural_key)
                        .map_err(|error| Error::Invalid(error.to_string()))?
                )
            );
            // The immutable interpretation cited at match time survives replay.
            row.reference = Some(format!("sinex:ev/{id}"));
            row.observed = serde_json::from_value(details["observed"].clone()).ok();
            row.start = serde_json::from_value(details["start"].clone()).ok();
            if live {
                for field in ["ended_at", "fenced_at", "end", "observed_until"] {
                    if let Ok(end) = serde_json::from_value(details["payload"][field].clone()) {
                        row.end = Some(end);
                        break;
                    }
                }
                if let Ok(start) = serde_json::from_value(details["payload"]["started_at"].clone())
                {
                    row.start = Some(start);
                }
            }
        }
        rows.push(row);
    }
    let complete = class != Class::Sealed;
    Ok(SignalAnswer {
        rows,
        class,
        complete,
        reason: (!complete).then(|| "sealed_query_requires_available_plaintext".into()),
        live,
        read_as: seq,
    })
}

/// Both sides of a match can contribute readings to the result. Exclude
/// the deliverer's own observations before filtering or grouping either side.
fn exclude_signals(bound: &mut Plan, own_source: &str) {
    let mut plans = vec![bound];
    while let Some(plan) = plans.pop() {
        exclude_source(plan, own_source);
        let mut predicates: Vec<_> = plan.filter.iter_mut().collect();
        for stage in &mut plan.stages {
            match stage {
                Stage::Join(join) => plans.push(&mut join.inner),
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
