//! Watch queries use the query binder and compiler and keep its complete order.
use super::*;
use compile::identity::Identity;
use sinex_model::{Class, EventId, Timestamp};
use std::collections::HashMap;

#[derive(Clone, Debug)]
pub struct WatchRow {
    /// Logical subject, independent of the readings currently used as evidence.
    pub identity: String,
    pub reference: Option<String>,
    pub event: Option<EventId>,
    /// Private contributors of this row, independent of the displayed fields.
    pub parents: Vec<EventId>,
    /// When the last contributing reading was made, including for a group.
    pub observed: Option<Timestamp>,
    pub start: Option<Timestamp>,
    pub end: Option<Timestamp>,
    pub result: Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Incomplete {
    ReadModel,
    Sealed,
}

#[derive(Clone, Debug)]
pub struct WatchAnswer {
    pub rows: Vec<WatchRow>,
    pub class: Class,
    pub incomplete: Option<Incomplete>,
    /// Next source-health transition that can change this answer without a commit.
    pub next_change: Option<Timestamp>,
}

/// The deliverer's registered producer and the kind that can echo a delivery.
/// These names belong to the host catalog, outside the store.
#[derive(Clone, Copy)]
pub struct WatchSource {
    pub name: &'static str,
    pub parser: &'static str,
    pub notification: &'static str,
}

#[derive(Clone, Copy)]
pub(super) enum Purpose {
    Author,
    Evaluate(i64),
}

#[derive(Clone, Copy)]
pub(super) struct Scope {
    pub(super) source: WatchSource,
    pub(super) head: i64,
    pub(super) purpose: Purpose,
}

struct WatchQuery {
    bound: Plan,
    ctx: Context,
    seq: i64,
    scope: Scope,
    dependencies: ReadDependencies,
    live: bool,
}

async fn bind(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    source: WatchSource,
    purpose: Purpose,
) -> Result<WatchQuery> {
    let mut ctx = ctx.clone();
    ctx.catalog = Some(catalog(conn, None).await?);
    let input = sinex_query::template::parse(text, &ctx)?;
    let bound = saved::resolve(conn, input).await?.bind(&ctx)?;
    let head = current_seq(conn).await?;
    let position = match purpose {
        Purpose::Author => head,
        Purpose::Evaluate(position) => position,
    };
    let mut seq = position;
    for stage in &bound.stages {
        match stage {
            Stage::AsOf(AsOf::Seq(position)) => seq = *position,
            Stage::AsOf(AsOf::Time(at)) => seq = seq_at(conn, *at).await?,
            _ => {}
        }
    }
    if !(0..=head).contains(&position) || !(0..=head).contains(&seq) {
        return Err(Error::Invalid(
            "watch query position is outside the archive".into(),
        ));
    }
    if seq > position {
        return Err(Error::Invalid(
            "watch query history exceeds the evaluation position".into(),
        ));
    }
    let dependencies = bound.read_dependencies(seq == head);
    validate_references(conn, &dependencies, seq).await?;
    let live = bound
        .source
        .alias()
        .is_some_and(|alias| matches!(alias.name, "now" | "intervals"));
    Ok(WatchQuery {
        bound,
        ctx,
        seq,
        scope: Scope {
            source,
            head,
            purpose,
        },
        dependencies,
        live,
    })
}

/// Check the authored query under the caller's grants and return whether
/// occurrences carry live intervals. Read-model progress and row values
/// are only meaningful at evaluation time.
pub async fn validate_watch(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    own_source: WatchSource,
) -> Result<bool> {
    let mut query = bind(conn, text, ctx, own_source, Purpose::Author).await?;
    if let Source::Walk { reference, .. } = &query.bound.source {
        // Walks have no transforms, so registration always resolves at head.
        walk::resolve(conn, reference).await?;
    } else {
        let sql = query.statement(conn).await?;
        check_sql(conn, sql).await?;
    }
    Ok(query.live)
}

/// PostgreSQL checks the projected statement with its real parameter types
/// and permissions, without pulling a row from the underlying relation.
pub(super) async fn check_sql(conn: &mut PgConnection, mut query: SqlFragment) -> Result<()> {
    let (sql, params) = query.push(" LIMIT 0").render();
    sql::bind_scalar(sqlx::query_scalar::<_, Json>(&sql), params)
        .fetch_optional(conn)
        .await?;
    Ok(())
}

/// The caller supplies one repeatable read snapshot and the rule's current
/// grants. Explicit history can select an earlier cut, never a later one.
/// No page boundary or presentation field determines occurrence identity.
pub async fn evaluate(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    position: i64,
    own_source: WatchSource,
) -> Result<WatchAnswer> {
    let mut query = bind(conn, text, ctx, own_source, Purpose::Evaluate(position)).await?;
    let grants = current_grants(conn).await?;
    let mut class = if grants.split(',').any(|grant| grant == "sealed") {
        Class::Sealed
    } else if grants.split(',').any(|grant| grant == "guarded") {
        Class::Guarded
    } else {
        Class::Open
    };
    if crate::read_models::caught_up_through(conn, &query.dependencies).await? < query.seq {
        return Ok(WatchAnswer {
            rows: Vec::new(),
            class,
            incomplete: Some(Incomplete::ReadModel),
            next_change: None,
        });
    }
    require_indexed_references(conn, &query.dependencies).await?;
    let selected = select_rows(conn, &mut query).await?;
    let shape = Identity::of(&query.bound);
    let secret = crate::store_secret::key(conn).await?;
    let key = blake3::derive_key("sinex.owner_protocol.signal_occurrence.v1", &secret);
    let readings = load_readings(conn, &selected, &key, query.live, &mut class).await?;
    let mut rows = Vec::with_capacity(selected.len());
    for row in selected {
        // A late partner can complete an old match. Only the outer event
        // supplies its citation and effective interval.
        let outer = row.event.map(|id| reading(&readings, id)).transpose()?;
        rows.push(WatchRow {
            identity: occurrence(&shape, &row.identity, &readings, &key)?,
            reference: row.event.map(|id| format!("sinex:ev/{id}")),
            event: row.event,
            observed: row.parents.iter().filter_map(EventId::ts_coided).max(),
            parents: row.parents,
            start: outer.and_then(|r| r.start),
            end: outer.and_then(|r| r.end),
            result: row.result,
        });
    }
    let incomplete = (class == Class::Sealed).then_some(Incomplete::Sealed);
    // A source currently filtered out can enter the answer at a health boundary.
    let next_change = if incomplete.is_none() && query.dependencies.coverage_version {
        source_views::next_change(conn, query.ctx.now).await?
    } else {
        None
    };
    Ok(WatchAnswer {
        rows,
        class,
        incomplete,
        next_change,
    })
}

#[derive(Deserialize)]
struct Selected {
    identity: String,
    event: Option<EventId>,
    parents: Vec<EventId>,
    result: Json,
}

/// The one rule for which events a watch reads, as a SQL condition on the
/// events alias `t`: never a signal event, and never a notification Sinex
/// captured whose hints carry a product's delivery identifier, so a delivery
/// cannot match itself. Only this identity test reads the original
/// notification payload; displayed values still come from
/// core.visible_events. The notification kind is a declared name.
pub(super) fn read_by_watches(t: &str, source: WatchSource) -> String {
    let notification = source.notification.replace('\'', "''");
    format!(
        "({t}.event_type NOT LIKE 'signal.%' AND ({t}.event_type <> '{notification}' \
         OR NOT EXISTS (SELECT 1 FROM core.events n WHERE n.id = {t}.id \
         AND n.payload #>> '{{extra,signal_origin}}' IS NOT NULL)))"
    )
}

async fn select_rows(conn: &mut PgConnection, query: &mut WatchQuery) -> Result<Vec<Selected>> {
    if let Source::Walk { walk, reference } = &query.bound.source {
        // Walk nodes have fixed event metadata but a grant-masked payload.
        let mut rows = Vec::new();
        for result in walk::walk_at(conn, *walk, reference, query.seq, query.scope.head).await? {
            let id: EventId = serde_json::from_value(result["id"].clone()).map_err(|error| {
                Error::Invalid(format!(
                    "watch walk lost its reading identity ({:?})",
                    error.classify()
                ))
            })?;
            rows.push(Selected {
                identity: id.to_string(),
                event: Some(id),
                parents: vec![id],
                result,
            });
        }
        if !rows.is_empty() {
            let ids: Vec<uuid::Uuid> = rows
                .iter()
                .filter_map(|row| row.event)
                .map(|id| id.0)
                .collect();
            let sql = format!(
                "SELECT e.id FROM core.events e WHERE e.id = ANY($1) AND {}",
                read_by_watches("e", query.scope.source)
            );
            let readable: std::collections::HashSet<_> = sqlx::query_scalar::<_, uuid::Uuid>(&sql)
                .bind(&ids)
                .fetch_all(conn)
                .await?
                .into_iter()
                .collect();
            rows.retain(|row| row.event.is_some_and(|id| readable.contains(&id.0)));
        }
        return Ok(rows);
    }
    let (sql, params) = query.statement(conn).await?.render();
    let rows = sql::bind_scalar(
        sqlx::query_scalar::<_, sqlx::types::Json<Selected>>(&sql),
        params,
    )
    .fetch_all(conn)
    .await?;
    Ok(rows.into_iter().map(|row| row.0).collect())
}

impl WatchQuery {
    async fn statement(&mut self, conn: &mut PgConnection) -> Result<SqlFragment> {
        let (bound, ctx, seq, scope) = (&mut self.bound, &self.ctx, self.seq, self.scope);
        recall::watch_events(conn, bound, ctx, seq, scope).await?;
        let compiled = compile::calendar::compile_watch(conn, ctx, seq, bound, scope).await?;
        let select = format!(
            r#"SELECT jsonb_build_object('identity', q."_row_identity", 'event', q."_event_id",
            'parents', q."_parents", 'result', {})"#,
            compiled.json_object()
        );
        Ok(compiled.project(select))
    }
}

struct Reading {
    identity: String,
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
            r#"SELECT id, class, ts_orig, source, event_type,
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
                "watch query reading became unavailable".into(),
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
        .ok_or_else(|| Error::Invalid("watched event is missing from its lineage".into()))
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
            // A malformed stored identity can include private text.
            let Ok(id) = identity.parse() else {
                return Err(Error::Invalid("invalid watched event identity".into()));
            };
            Ok(reading(readings, EventId(id))?.identity.clone())
        }
        Identity::Pair(left, right) => {
            // Each nested pair is itself a string. Metadata IDs can also be
            // integers. Never infer the shape from a value or the parent set.
            let parts: [Json; 2] = serde_json::from_str(identity).map_err(|error| {
                Error::Invalid(format!(
                    "invalid watched pair identity ({:?})",
                    error.classify()
                ))
            })?;
            let part = |shape: &Identity, value: &Json| match value {
                Json::String(text) => occurrence(shape, text, readings, key),
                Json::Number(number) if matches!(shape, Identity::Text) => Ok(number.to_string()),
                _ => Err(Error::Invalid("invalid watched pair component".into())),
            };
            digest(
                key,
                &("pair", part(left, &parts[0])?, part(right, &parts[1])?),
            )
        }
    }
}
