//! Citations, `show`, provenance walks and recall's per-source account. These
//! are fixed queries, checked at compile time.
use crate::{Error, Result};
use serde_json::{Value as Json, json};
use sinex_model::{
    Event, EventId,
    query_reply::{FileCustody, Trace, TraceDirection, TraceLink},
};
use sinex_query::{Reference, Stage, Walk};
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use uuid::Uuid;

/// Ordered citation subjects and their cut. The caller supplies the snapshot
/// so the same resolved identities may also be read before it is released.
pub async fn resolve_events(
    conn: &mut PgConnection,
    references: &[Reference],
) -> Result<(Vec<EventId>, i64)> {
    let position = super::current_seq(conn).await?;
    let mut events = Vec::with_capacity(references.len());
    for reference in references {
        events.push(EventId(resolve(conn, reference).await?));
    }
    Ok((events, position))
}

/// Event citations keep live, archived and tombstoned identities. Record and
/// key citations resolve the live reading.
pub async fn resolve(conn: &mut PgConnection, reference: &Reference) -> Result<Uuid> {
    match reference {
        Reference::Window { .. } => Err(Error::Invalid(
            "a time window is a recall query, not one event".into(),
        )),
        Reference::At { at, event_type } => resolve_at(conn, *at, event_type).await,
        Reference::Event(id) => {
            let found = sqlx::query_scalar!(r#"SELECT id AS "id!" FROM core.visible_events WHERE id = $1 UNION SELECT event_id FROM core.event_tombstones WHERE event_id = $1"#, id)
                .fetch_optional(&mut *conn)
                .await?;
            found.ok_or_else(|| Error::NotFound(format!("no event {id}")))
        }
        Reference::Record {
            material,
            offset,
            event_type,
            output,
        } => {
            let output = output
                .map(i64::try_from)
                .transpose()
                .map_err(|error| Error::Invalid(format!("output index beyond i64: {error}")))?;
            let live = sqlx::query!(
                r#"SELECT e.id AS "event_id!", e.event_type AS "event_type!" FROM core.visible_events e
                   WHERE e.material_id = $1 AND e.record_offset = $2
                   AND ($3::text IS NULL OR e.event_type = $3)
                   AND ($4::bigint IS NULL OR e.output_index = $4)
                   AND (EXISTS (SELECT 1 FROM core.live_locations c WHERE c.event_id = e.id)
                        OR EXISTS (SELECT 1 FROM core.live_equivalence q WHERE q.event_id = e.id))"#,
                material,
                offset,
                event_type.as_deref(),
                output
            )
            .fetch_all(&mut *conn)
            .await?;
            match live.as_slice() {
                [one] => Ok(one.event_id),
                [] => {
                    let archived = sqlx::query_scalar!(
                        r#"SELECT e.id AS "id!" FROM core.visible_events e JOIN audit.archived a ON a.event_id = e.id
                           WHERE e.material_id = $1 AND e.record_offset = $2
                           AND ($3::text IS NULL OR e.event_type = $3)
                           AND ($4::bigint IS NULL OR e.output_index = $4)
                           ORDER BY a.archived_seq DESC"#,
                        material,
                        offset,
                        event_type.as_deref(),
                        output
                    )
                    .fetch_all(&mut *conn)
                    .await?;
                    Err(Error::NotFound(if archived.is_empty() {
                        "no reading of this record exists".to_string()
                    } else {
                        let ids: Vec<String> = archived.iter().map(Uuid::to_string).collect();
                        format!(
                            "no live reading of this record; archived: {}",
                            ids.join(", ")
                        )
                    }))
                }
                many => {
                    let kinds: Vec<String> = many.iter().map(|r| r.event_type.clone()).collect();
                    Err(Error::Invalid(format!(
                        "this record has several live outputs ({}); name the event type",
                        kinds.join(", ")
                    )))
                }
            }
        }
        Reference::Key {
            source,
            event_type,
            key,
        } => {
            let found = sqlx::query_scalar!(
                r#"SELECT e.id AS "id!" FROM core.visible_events e
                   WHERE e.source=$1 AND e.event_type=$2 AND e.equivalence_key=$3
                     AND EXISTS (SELECT 1 FROM core.live_equivalence live WHERE live.event_id=e.id) LIMIT 2"#,
                source,
                event_type,
                key
            )
            .fetch_all(&mut *conn)
            .await?;
            match found.as_slice() {
                [id] => Ok(*id),
                [] => Err(Error::Invalid(format!(
                    "no live {event_type} of {source} with key {key}"
                ))),
                _ => Err(Error::Invalid(
                    "several live readings share the visible key; cite the event by ID".into(),
                )),
            }
        }
    }
}

/// One event in full: the reading, whether it is live, where it came from,
/// and its parents.
pub async fn show(conn: &mut PgConnection, reference: &Reference) -> Result<Json> {
    let id = resolve(conn, reference).await?;
    Ok(read_events(conn, &[id], None).await?.remove(0))
}

/// A live event with a payload the caller can read, in the admitted model.
pub async fn read_live_event(
    conn: &mut PgConnection,
    reference: &Reference,
) -> Result<Option<Event>> {
    let id = resolve(conn, reference).await?;
    sqlx::query_as!(
        crate::event_row::EventRow,
        r#"SELECT e.id AS "id!", e.event_type AS "event_type!", e.kind_version AS "kind_version!",
           e.validation AS "validation!", e.source AS "source!",
           e.material_id, e.record_offset, e.output_index AS "output_index!", CASE WHEN e.material_id IS NULL THEN core.event_parent_ids(e.id) END AS "parents?",
           e.ts_orig, e.ts_quality AS "ts_quality!", e.ts_precision, e.ts_until,
           e.payload AS "payload!", e.equivalence_key, e.reading_order AS "reading_order!",
           e.record_hash AS "record_hash!", e.record_state AS "record_state!", e.class AS "class!",
           e.commit_seq AS "commit_seq!", k.replace_rule
           FROM core.visible_events e
           LEFT JOIN registry.event_types k ON k.name=e.event_type AND k.version=e.kind_version
           WHERE e.id=$1 AND core.class_visible(e.class) AND jsonb_typeof(e.payload)='object'
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)"#,
        id,
    )
    .fetch_optional(conn)
    .await?
    .map(Event::try_from)
    .transpose()
}

/// Full selected events in input order, including duplicates. One payload
/// query serves a page; projections never supply these trusted identities.
pub async fn read_events(
    conn: &mut PgConnection,
    ids: &[Uuid],
    position: Option<i64>,
) -> Result<Vec<Json>> {
    if let Some(position) = position {
        if position < 0 || position > super::current_seq(conn).await? {
            return Err(Error::Invalid(
                "read position is outside the known archive".into(),
            ));
        }
        if before_position(conn, ids, position).await?.len() != ids.len() {
            return Err(Error::NotFound(
                "a selected event was not present at the read position".into(),
            ));
        }
    }
    // The primary key makes each selected ID unique. Give the planner that
    // row bound before it chooses how to fetch the event's material metadata.
    let rows = sqlx::query_file!("src/query/read_events.sql", ids, position)
        .fetch_all(&mut *conn)
        .await?;
    let mut by_id = rows
        .into_iter()
        .map(|result| {
            let mut row = result.row;
            if let Some(stored) = result.stored {
                row["current_file"] = json!(FileCustody::new(
                    stored,
                    result.release_operation.map(Into::into)
                ));
            }
            let id = row["id"]
                .as_str()
                .ok_or_else(|| Error::Invalid("read event has no identity".into()))?
                .parse::<Uuid>()
                .map_err(|error| Error::Invalid(error.to_string()))?;
            Ok((id, row))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let missing: Vec<_> = ids
        .iter()
        .filter(|id| !by_id.contains_key(id))
        .copied()
        .collect();
    if !missing.is_empty() {
        let tombstones = sqlx::query_scalar!(
            r#"SELECT jsonb_build_object('id',event_id,'source',source,'event_type',event_type,
             'when',ts_orig,'state','tombstoned','class',class,'payload',NULL,
             'tombstone_operation',operation_id,'tombstoned',removed_at,
             'citation','sinex:ev/'||event_id,
             'unavailable','tombstoned reading has no payload') AS "row!"
           FROM core.event_tombstones WHERE event_id=ANY($1)"#,
            &missing,
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in tombstones {
            let id = row["id"]
                .as_str()
                .ok_or_else(|| Error::Invalid("tombstone has no identity".into()))?
                .parse::<Uuid>()
                .map_err(|error| Error::Invalid(error.to_string()))?;
            by_id.insert(id, row);
        }
    }
    ids.iter()
        .map(|id| {
            by_id
                .get(id)
                .cloned()
                .ok_or_else(|| Error::NotFound(format!("no event {id}")))
        })
        .collect()
}

/// A provenance walk's rows.
pub(crate) async fn walk_at(
    conn: &mut PgConnection,
    walk: Walk,
    reference: &Reference,
    position: i64,
    head: i64,
) -> Result<Vec<Json>> {
    let nodes = nodes(conn, walk, reference, position, head, None).await?;
    details(conn, walk, nodes, position).await
}

pub(super) struct TraceRead<'a> {
    pub options: Trace,
    pub resolved: bool,
    pub graph: Option<&'a mut Graph>,
}

/// Shared for a single multi-root trace only. An empty list records an
/// explored leaf. Distance, direction and cycle detection belong to each root.
#[derive(Default)]
pub(super) struct Graph {
    parents: BTreeMap<Uuid, Vec<Uuid>>,
    children: BTreeMap<Uuid, Vec<Uuid>>,
}

/// Resolve the graph before fetching any payloads. The read position and
/// grants protect immutable event data. Include missing material and event
/// identities in the continuation so losing either invalidates the walk.
pub(super) async fn nodes(
    conn: &mut PgConnection,
    walk: Walk,
    reference: &Reference,
    position: i64,
    head: i64,
    trace: Option<TraceRead<'_>>,
) -> Result<Vec<Json>> {
    let historical = position < head;
    if historical && !matches!(reference, Reference::Event(_)) {
        return Err(Error::Invalid(
            "historical provenance needs an exact event reference".into(),
        ));
    }
    let id = match (reference, &trace) {
        (Reference::Event(id), Some(TraceRead { resolved: true, .. })) => *id,
        _ => resolve(conn, reference).await?,
    };
    if historical && before_position(conn, &[id], position).await?.is_empty() {
        return Err(Error::NotFound(
            "the event was not present at this read position".into(),
        ));
    }
    let options = trace
        .as_ref()
        .map(|trace| trace.options)
        .unwrap_or_default();
    let mut graph = trace.and_then(|trace| trace.graph);
    let cut = historical.then_some(position);
    let mut seen = BTreeMap::new();
    let directions: &[Walk] = match (walk, options.direction) {
        (Walk::Trace, TraceDirection::Both) => &[Walk::Trace, Walk::Descendants],
        (Walk::Trace, TraceDirection::Down) => &[Walk::Descendants],
        _ => std::slice::from_ref(&walk),
    };
    if matches!(walk, Walk::Trace) {
        seen.insert(id, (0, TraceLink::Root));
    }
    for &direction in directions {
        let label = if matches!(direction, Walk::Descendants) {
            TraceLink::Down
        } else {
            TraceLink::Up
        };
        let edges = graph.as_deref_mut().map(|graph| match direction {
            Walk::Trace | Walk::Parents => &mut graph.parents,
            Walk::Descendants => &mut graph.children,
        });
        for (node, depth) in lineage(conn, id, direction, cut, options.depth, edges).await? {
            match seen.entry(node) {
                Entry::Vacant(entry) => {
                    entry.insert((depth, label));
                }
                Entry::Occupied(mut entry) if depth < entry.get().0 => {
                    entry.insert((depth, label));
                }
                Entry::Occupied(mut entry) if depth > 0 && depth == entry.get().0 => {
                    entry.insert((depth, TraceLink::Both));
                }
                Entry::Occupied(_) => {}
            }
        }
    }
    let selected = seen
        .into_iter()
        .map(|(id, (depth, direction))| json!({"id":id,"depth":depth,"direction":direction}))
        .collect();
    Ok(sqlx::query_scalar!(r#"SELECT jsonb_build_object(
           'id', f.id, 'depth', f.depth, 'direction', f.direction,
           'when', coalesce(e.ts_orig,t.ts_orig), 'reading',e.id, 'removed',t.event_id,'material',m.id) AS "node!"
           FROM jsonb_to_recordset($1::jsonb) AS f(id uuid,depth numeric,direction text)
           LEFT JOIN LATERAL (SELECT id,ts_orig,material_id FROM core.events WHERE id=f.id OFFSET 0) e ON true
           LEFT JOIN LATERAL (SELECT event_id,ts_orig FROM core.event_tombstones WHERE event_id=f.id OFFSET 0) t ON true
           LEFT JOIN LATERAL (SELECT id FROM raw.materials WHERE id=e.material_id OFFSET 0) m ON true
           ORDER BY f.depth, CASE WHEN $2 THEN coalesce(e.ts_orig,t.ts_orig) END NULLS LAST, f.id"#,
        Json::Array(selected), !matches!(walk,Walk::Trace)).fetch_all(conn).await?)
}

pub(super) async fn details(
    conn: &mut PgConnection,
    walk: Walk,
    selected: Vec<Json>,
    position: i64,
) -> Result<Vec<Json>> {
    // The visible view owns payload masking. Edges and tombstone skeletons
    // keep identity after a tombstone, without reconstructing cleared content.
    // Compressed event estimates can otherwise turn a small selected set into
    // whole-history joins. Keep each event and its details keyed by that set.
    let rows = sqlx::query_scalar!(
        r#"WITH selected AS (
             SELECT * FROM jsonb_to_recordset($1::jsonb) AS r(id uuid, depth numeric, direction text))
           SELECT jsonb_build_object(
             'depth', f.depth, 'id', f.id, 'direction',f.direction,
             'event_type', coalesce(e.event_type,t.event_type),
             'kind_version', e.kind_version, 'validation', e.validation,
             'source', coalesce(e.source,t.source), 'when', coalesce(e.ts_orig,t.ts_orig),
             'state', CASE WHEN e.id IS NULL AND t.event_id IS NOT NULL THEN 'tombstoned'
               WHEN e.id IS NULL THEN 'unavailable'
               WHEN audit.is_archived_at(f.id, $3) THEN 'archived' ELSE 'live' END,
             'unavailable', CASE WHEN e.id IS NULL AND t.event_id IS NULL THEN 'event record missing'
               WHEN t.event_id IS NOT NULL AND e.id IS NULL THEN 'tombstoned reading has no payload' END,
             'withheld', e.payload->'withheld', 'class', coalesce(e.class,t.class),
             'origin', CASE WHEN e.id IS NULL THEN NULL
               WHEN e.material_id IS NULL THEN 'derived' ELSE 'material' END,
             'material', e.material_id, 'offset', e.record_offset, 'output', e.output_index,
             'parents', CASE WHEN e.id IS NULL THEN
               (SELECT jsonb_agg(c.parent ORDER BY c.parent) FROM core.event_parents_of(f.id) c)
               WHEN e.material_id IS NULL THEN to_jsonb(core.event_parent_ids(e.id)) END,
             'bytes', CASE WHEN e.material_id IS NULL THEN NULL
               WHEN m.id IS NULL THEN 'unavailable: material record missing' ELSE m.blob END,
             'parser', m.parser, 'parser_version', m.parser_version,
             'run', e.run_id, 'producer', r.name,
             'tombstone_operation', t.operation_id, 'tombstoned', t.removed_at,
             'payload', e.payload) AS "row!"
           FROM selected f
           LEFT JOIN LATERAL (SELECT * FROM core.visible_events WHERE id=f.id OFFSET 0) e ON true
           LEFT JOIN LATERAL (SELECT * FROM core.event_tombstones WHERE event_id=f.id OFFSET 0) t ON true
           LEFT JOIN LATERAL (SELECT * FROM raw.materials WHERE id=e.material_id OFFSET 0) m ON true
           LEFT JOIN LATERAL (SELECT * FROM core.runs WHERE id=e.run_id OFFSET 0) r ON true
           ORDER BY f.depth,
             CASE WHEN $2 THEN coalesce(e.ts_orig,t.ts_orig) END NULLS LAST, f.id"#,
        Json::Array(selected),
        !matches!(walk, Walk::Trace),
        position,
    ).fetch_all(&mut *conn).await?;
    Ok(rows)
}

/// Read only the selected nodes' immutable commit metadata. A legacy skeleton
/// without that fact cannot establish a historical graph membership.
async fn before_position(
    conn: &mut PgConnection,
    ids: &[Uuid],
    position: i64,
) -> Result<Vec<Uuid>> {
    let rows = sqlx::query!(
        r#"SELECT f.id AS "id!", coalesce(e.commit_seq,t.original_commit_seq) AS position
           FROM unnest($1::uuid[]) f(id)
           LEFT JOIN LATERAL (SELECT commit_seq FROM core.events WHERE id=f.id OFFSET 0) e ON true
           LEFT JOIN LATERAL (SELECT original_commit_seq FROM core.event_tombstones WHERE event_id=f.id OFFSET 0) t ON true"#,
        ids,
    ).fetch_all(&mut *conn).await?;
    let mut selected = Vec::new();
    for row in rows {
        let committed = row.position.ok_or_else(|| Error::Invalid(format!(
            "event {} has no recorded original commit position; historical provenance is unknown", row.id,
        )))?;
        if committed <= position {
            selected.push(row.id);
        }
    }
    Ok(selected)
}

/// Breadth-first rounds make the first visit the shortest distance. Keeping
/// only visited IDs avoids both cycles and an exponential list of branch paths.
async fn lineage(
    conn: &mut PgConnection,
    root: Uuid,
    direction: Walk,
    position: Option<i64>,
    limit: Option<u64>,
    mut edges: Option<&mut BTreeMap<Uuid, Vec<Uuid>>>,
) -> Result<BTreeMap<Uuid, u64>> {
    let mut visited = BTreeMap::from([(root, 0_u64)]);
    let mut next_nodes = vec![root];
    let mut depth = 0_u64;
    while !next_nodes.is_empty() && limit.is_none_or(|max| depth < max) {
        let mut adjacent = BTreeSet::new();
        if let Some(known) = edges.as_deref_mut() {
            next_nodes.retain(|id| match known.entry(*id) {
                Entry::Occupied(entry) => {
                    adjacent.extend(entry.get().iter().copied());
                    false
                }
                Entry::Vacant(entry) => {
                    entry.insert(Vec::new());
                    true
                }
            });
        }
        if !next_nodes.is_empty() {
            // A standalone walk needs only the union of each frontier.
            // Multi-root walks also retain the owner of each distinct edge.
            struct Edge {
                owner: Option<Uuid>,
                neighbour: Uuid,
            }
            let found = match direction {
                Walk::Descendants => sqlx::query_as!(Edge,
                    r#"SELECT DISTINCT CASE WHEN $2 THEN f.id END AS "owner?", c.child AS "neighbour!" FROM unnest($1::uuid[]) f(id) CROSS JOIN LATERAL core.event_children_of(f.id) c"#,
                    &next_nodes, edges.is_some(),
                ).fetch_all(&mut *conn).await?,
                Walk::Trace | Walk::Parents => sqlx::query_as!(Edge,
                    r#"SELECT DISTINCT CASE WHEN $2 THEN f.id END AS "owner?", c.parent AS "neighbour!" FROM unnest($1::uuid[]) f(id) CROSS JOIN LATERAL core.event_parents_of(f.id) c"#,
                    &next_nodes, edges.is_some(),
                ).fetch_all(&mut *conn).await?,
            };
            for edge in found {
                adjacent.insert(edge.neighbour);
                if let (Some(known), Some(owner)) = (edges.as_deref_mut(), edge.owner) {
                    known
                        .get_mut(&owner)
                        .expect("explored frontier")
                        .push(edge.neighbour);
                }
            }
        }
        let mut adjacent: Vec<_> = adjacent.into_iter().collect();
        if let Some(position) = position {
            adjacent = before_position(conn, &adjacent, position).await?;
        }
        depth = depth
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("lineage depth exceeds u64".into()))?;
        if matches!(direction, Walk::Parents) {
            return Ok(adjacent.into_iter().map(|id| (id, depth)).collect());
        }
        next_nodes.clear();
        for id in adjacent {
            if let Entry::Vacant(entry) = visited.entry(id) {
                entry.insert(depth);
                next_nodes.push(id);
            }
        }
    }
    if matches!(direction, Walk::Descendants) {
        visited.remove(&root);
    }
    Ok(visited)
}

/// What each source recorded in a recall window, and which sources had no
/// data there: "no data", never "nothing happened".
pub(super) fn recall_rows(rows: &sinex_query::Plan) -> sinex_query::Plan {
    let mut selector = rows.clone();
    selector.stages = account_stages(&rows.stages).cloned().collect();
    selector
}

fn account_stages(stages: &[Stage]) -> impl Iterator<Item = &Stage> {
    stages
        .iter()
        .take_while(|stage| !matches!(stage, Stage::Group(_)))
}

/// The source counts give the page total when both use the same row selection.
pub(super) fn recall_total(query: &sinex_query::Plan, account: &Json) -> Option<i64> {
    if account_stages(&query.stages).count() != query.stages.len() {
        return None;
    }
    account
        .get("by_source")?
        .as_array()?
        .iter()
        .try_fold(0i64, |total, source| {
            total.checked_add(source["events"].as_i64()?)
        })
}

pub(crate) async fn recall_summary(
    conn: &mut PgConnection,
    from: jiff::Timestamp,
    to: jiff::Timestamp,
    seq: i64,
    inclusive_end: bool,
    rows: &sinex_query::Plan,
    ctx: &sinex_query::Context,
) -> Result<(Json, std::collections::BTreeSet<String>)> {
    let selector = recall_rows(rows);
    let compiled = super::compile::calendar::compile_native(conn, ctx, seq, &selector).await?;
    let source = compiled.output_column("source")?;
    let when = compiled.output_column("when")?;
    let id = compiled.output_column("id")?;
    let kind = compiled.output_column("event_type")?;
    let payload = compiled.output_column("payload")?;
    let version = compiled.output_column("kind_version")?;
    let class = super::fields::recall_class(
        &format!("q.{kind}"),
        &format!("q.{version}"),
        &format!("q.{payload}"),
    );
    // Rank only IDs and times. Expand the selected IDs with the normal
    // privacy-aware projection, never the payloads of the whole window.
    let mut account = super::SqlFragment::text(format!(
        "WITH selected AS (
           SELECT q.{source} AS source, q.{when} AS at_time, q.{id} AS id, {class} AS category
           FROM ("
    ));
    account.append(compiled.answer.clone()).push(
        ") q), ranked AS (
           SELECT *, row_number() OVER w AS n,
                  count(*) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS total
           FROM selected WINDOW w AS (PARTITION BY source, category ORDER BY at_time, id)
         )
         SELECT jsonb_build_object(
           'summary', jsonb_build_object('source', source, 'events', count(*), 'first', min(at_time), 'last', max(at_time)),
           'latest', to_jsonb(max(ROW(at_time IS NOT NULL, at_time, id))) ->> 'f3',
           'recall_class', category, 'source_total', grouping(category) = 1,
           'sample', jsonb_agg(id ORDER BY n) FILTER (WHERE category IN ('state','act','incident')
                AND (total <= 9 OR mod((n-1)*8, nullif(total-1,0)) < 8))
         ) FROM ranked GROUP BY GROUPING SETS ((source, (category = 'presentation')), (source, category))
           HAVING grouping(category) = 0 OR NOT bool_and(category = 'presentation')
           ORDER BY category NULLS FIRST, source"
    );
    let (sql, values) = account.render();
    let accounts: Vec<Json> = super::sql::bind_scalar(sqlx::query_scalar(&sql), values)
        .fetch_all(&mut *conn)
        .await?;
    let mut classes = Vec::new();
    let mut by_source = Vec::new();
    let mut latest_ids = Vec::new();
    let mut wanted = std::collections::BTreeSet::new();
    let mut present_sources = std::collections::BTreeSet::new();
    for mut row in accounts {
        let mut summary = row["summary"].take();
        present_sources.insert(
            serde_json::from_value::<String>(summary["source"].clone())
                .map_err(|e| Error::Invalid(e.to_string()))?,
        );
        if row["source_total"] == true {
            let id = row["latest"]
                .as_str()
                .and_then(|id| id.parse::<Uuid>().ok());
            wanted.extend(id);
            latest_ids.push(id);
            by_source.push(summary);
        } else {
            if row["recall_class"].is_null() {
                return Err(Error::Invalid(
                    "a historical kind has no declared recall class".into(),
                ));
            }
            summary["recall_class"] = row["recall_class"].take();
            let sample = row["sample"].take();
            wanted.extend(
                sample
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str()?.parse::<Uuid>().ok()),
            );
            summary["sample"] = sample;
            classes.push(summary);
        }
    }
    let ids = super::compile::text_array(&wanted.iter().map(Uuid::to_string).collect::<Vec<_>>());
    let mut latest;
    if !selector.ranked
        && selector
            .stages
            .iter()
            .all(|stage| matches!(stage, Stage::AsOf(_)))
    {
        // The chosen IDs already passed every selection predicate. Use the
        // normal event projection at this cut to render just those readings.
        let lookup = sinex_query::Plan {
            filter: None,
            ..selector
        };
        let events = super::compile::calendar::compile_native(conn, ctx, seq, &lookup).await?;
        let id = events.output_column("id")?;
        let row = events.json_object();
        latest = super::SqlFragment::text(format!(
            "SELECT jsonb_build_object('id', q.{id}, 'row', {row})
             FROM unnest("
        ));
        latest
            .param(ids)
            .push(
                "::text[]::uuid[]) AS wanted(id)
             CROSS JOIN LATERAL (SELECT candidate.* FROM (",
            )
            .append(events.answer)
            .push(format!(
                ") candidate WHERE candidate.{id} = wanted.id LIMIT 1) q"
            ));
    } else {
        // Staged or ranked selections may provide additional output values.
        let row = compiled.json_object();
        latest = super::SqlFragment::text(format!(
            "SELECT jsonb_build_object('id', q.{id}, 'row', {row}) FROM ("
        ));
        latest
            .append(compiled.answer)
            .push(format!(") q WHERE q.{id} = ANY("))
            .param(ids)
            .push("::text[]::uuid[])");
    }
    let (sql, values) = latest.render();
    let mut latest_rows: std::collections::HashMap<Uuid, Json> =
        super::sql::bind_scalar(sqlx::query_scalar::<_, Json>(&sql), values)
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .filter_map(|mut row| {
                let id = row["id"].as_str()?.parse().ok()?;
                Some((id, row["row"].take()))
            })
            .collect();
    for entry in &mut classes {
        if let Some(sample) = entry["sample"].as_array_mut() {
            for value in sample {
                let id = value.as_str().and_then(|v| v.parse::<Uuid>().ok());
                *value = id
                    .and_then(|id| latest_rows.get(&id))
                    .cloned()
                    .ok_or_else(|| {
                        Error::Invalid("a recall sample disappeared from its selection".into())
                    })?;
            }
        } else {
            entry["sample"] = json!([]);
        }
        let source = &entry["source"];
        let class = &entry["recall_class"];
        let window = if inclusive_end && from == to {
            format!("(when = {from} OR overlaps {from})")
        } else if inclusive_end {
            format!("((when >= {from} AND when <= {to}) OR overlaps {from} .. {to})")
        } else {
            format!("((when >= {from} AND when < {to}) OR overlaps {from} .. {to})")
        };
        entry["query"] = json!(format!(
            "events where source = {source} AND recall_class = {class} AND {window} | as of seq {seq}"
        ));
    }
    let latest_by_source: Vec<Json> = latest_ids
        .iter()
        .map(|id| {
            id.and_then(|id| latest_rows.remove(&id))
                .unwrap_or(Json::Null)
        })
        .collect();
    let bookkeeping_types: Vec<String> = super::recall::bookkeeping_types()
        .iter()
        .map(|kind| (*kind).into())
        .collect();
    let present: Vec<String> = by_source
        .iter()
        .filter_map(|r| r["source"].as_str())
        .map(str::to_owned)
        .collect();
    let at_head = super::current_seq(conn).await? == seq;
    // Counter bounds let point probes find a witness without visiting the
    // chunks between them. A source with no live readings now can only
    // have a surviving witness if it was archived after the cut.
    let no_data = sqlx::query_scalar!(
        r#"WITH readings AS NOT MATERIALIZED (
             SELECT e.id, e.source, e.ts_orig FROM core.visible_events e
             WHERE e.commit_seq <= $1
               AND NOT e.event_type = ANY($2)
               AND CASE WHEN $3 THEN NOT coalesce(
                 (SELECT true FROM audit.archived a WHERE a.event_id = e.id), false)
               ELSE NOT audit.is_archived_at(e.id, $1) END
           ),
           missing AS MATERIALIZED (
             SELECT source, events, first_event, last_event FROM core.source_counts
             WHERE NOT source = ANY($4)
           )
           SELECT c.source AS "name!" FROM missing c
           WHERE c.events > 0
             AND coalesce(
               (SELECT true FROM readings r WHERE r.source = c.source AND r.ts_orig = c.last_event LIMIT 1),
               (SELECT true FROM readings r WHERE r.source = c.source AND r.ts_orig = c.first_event AND c.first_event < c.last_event LIMIT 1),
               (SELECT true FROM readings r WHERE r.source = c.source AND r.ts_orig BETWEEN c.first_event AND c.last_event LIMIT 1),
               (SELECT true FROM readings r WHERE r.source = c.source AND r.ts_orig IS NULL LIMIT 1),
               false)
           UNION ALL
           SELECT DISTINCT e.source FROM (
             SELECT DISTINCT a.event_id FROM audit.archive_changes a
             WHERE NOT $3 AND a.commit_seq > $1 AND a.archived
               AND EXISTS (SELECT 1 FROM missing c WHERE c.events = 0)
           ) moved
           JOIN LATERAL (
             SELECT r.source FROM readings r WHERE r.id = moved.event_id LIMIT 1
           ) e ON true
           JOIN missing c ON c.source = e.source AND c.events = 0
           ORDER BY 1"#,
        seq,
        &bookkeeping_types,
        at_head,
        &present,
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok((
        json!({
            "from": from.to_string(),
            "to": to.to_string(),
            "inclusive_end": inclusive_end,
            "classes": classes,
            "by_source": by_source,
            "latest_by_source": latest_by_source,
            "no_data": no_data,
        }),
        present_sources,
    ))
}

/// A time citation names the current spanning output, independent of its ID.
async fn resolve_at(
    conn: &mut PgConnection,
    at: jiff::Timestamp,
    event_type: &str,
) -> Result<Uuid> {
    let alias = sinex_query::ALIASES
        .iter()
        .find(|a| a.spans && a.kinds.contains(&event_type))
        .ok_or_else(|| Error::Invalid(format!("{event_type} has no declared query span")))?;
    let (start, end, inclusive) = super::fields::span(sinex_query::Table::Events, Some(alias.name))
        .ok_or_else(|| Error::Invalid("event type has no query span".into()))?;
    // The citation names a live output, so the head's report ends apply.
    let at_head = |sql: String| {
        sql.replace(super::fields::REPORT_END, &super::fields::report_end(true))
            .replace("{t}", "e")
    };
    let (start, end) = (at_head(start), at_head(end));
    use sinex_query::Op;
    let start_bound = super::compile::time_bound(at, Op::Le)?;
    let end_bound = super::compile::time_bound(at, if inclusive { Op::Ge } else { Op::Gt })?;
    let sql = format!(
        "SELECT e.id FROM core.visible_events e WHERE e.event_type=$1 AND {start} <= $2 AND ({end} IS NULL OR {end} {} $3) AND e.payload IS NOT NULL AND NOT e.payload ? 'withheld' AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id) ORDER BY e.id",
        if inclusive { ">=" } else { ">" }
    );
    let ids: Vec<Uuid> = sqlx::query_scalar(&sql)
        .bind(event_type)
        .bind(start_bound)
        .bind(end_bound)
        .fetch_all(conn)
        .await?;
    match ids.as_slice() {
        [id] => Ok(*id),
        [] => Err(Error::Invalid(
            "no visible spanning output contains this time".into(),
        )),
        _ => Err(Error::Invalid(
            "several visible outputs contain this time; cite an event or record instead".into(),
        )),
    }
}

#[cfg(test)]
mod tests;
