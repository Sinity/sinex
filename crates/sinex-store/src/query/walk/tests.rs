use super::*;
use crate::query::{Page, TraceRoots, trace_pages};
use crate::{AdmissionContext, NoDerivations};
use sinex_model::event_types::{CommandFused, CommandImported};
use sinex_model::lifecycle::Act;
use sinex_model::query_reply::QueryPage;
use sinex_model::{
    Batch, BatchKind, Class, Event, EventId, MaterialId, Origin, ReadingOrder, RecordLocation,
    RecordOutcome, RunId, Timestamp,
};
use std::collections::BTreeSet;

async fn current_walk(
    conn: &mut PgConnection,
    direction: Walk,
    reference: &Reference,
) -> Result<Vec<Json>> {
    let position = crate::query::current_seq(conn).await?;
    walk_at(conn, direction, reference, position, position).await
}

fn source(class: Class) -> Event {
    Event::build(
        &CommandImported {
            command: "synthetic lineage root".into(),
            hostname: "fixture".into(),
            started_at: None,
            header_elapsed: None,
            paths: vec![],
            n: 0,
        },
        "fixture",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [1; 32],
        class,
    )
    .unwrap()
}

fn derived(parents: &[EventId], name: &str) -> Event {
    Event::build(
        &CommandFused {
            record: name.into(),
            command: "synthetic derived reading".into(),
            host: "fixture".into(),
            started_at: Timestamp::from_unix_secs(1_700_000_000).unwrap(),
            cwd: None,
            session: None,
            duration_ns: None,
            exit_code: None,
            execution: None,
            members: vec![sinex_model::event_types::fused::Member {
                record: format!("fixture:{}", "fixture"),
                source: "fixture".into(),
                event_type: "command.executed".into(),
                joined: sinex_model::event_types::fused::Joined::Lead,
            }],
            basis: sinex_model::event_types::fused::Basis::Rule,
            ambiguous: 1,
            competitors: vec![],
            rule_version: 1,
        },
        "fixture.derived",
        Origin::Derived {
            parents: parents.to_vec(),
        },
        ReadingOrder(1),
        *blake3::hash(name.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn batch(events: Vec<Event>) -> Batch {
    Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    }
}

async fn insert(conn: &mut AdmissionContext, event: Event) {
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(
        tx.admit_fixture(&batch(vec![event]), &NoDerivations)
            .await
            .unwrap()
            .admitted,
        1
    );
    tx.commit().await.unwrap();
}

async fn page(conn: &mut PgConnection, text: &str, size: u64, cursor: Option<String>) -> QueryPage {
    let context = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let operation = sinex_query::template::parse(text, &context).unwrap();
    crate::query::run_operation(
        conn,
        text,
        &operation,
        &context,
        &Page {
            total: false,
            size: Some(size),
            cursor,
        },
    )
    .await
    .unwrap()
}

async fn all_pages(conn: &mut PgConnection, text: &str) -> Vec<Json> {
    let mut rows = vec![];
    let mut cursor = None;
    loop {
        let answer = page(conn, text, 19, cursor).await;
        rows.extend(answer.rows);
        cursor = answer.page.cursor;
        if cursor.is_none() {
            assert_eq!(i64::try_from(rows.len()).unwrap(), answer.total);
            break;
        }
    }
    rows
}

fn depths(rows: &[Json]) -> BTreeMap<Uuid, u64> {
    let result: BTreeMap<_, _> = rows
        .iter()
        .map(|row| {
            (
                row["id"].as_str().unwrap().parse().unwrap(),
                row["depth"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        result.len(),
        rows.len(),
        "every reachable event appears once"
    );
    result
}

async fn remove_material(conn: &mut PgConnection, material: MaterialId) {
    // Simulate a missing historical link after normal admission.
    sqlx::query("DELETE FROM raw.materials WHERE id=$1")
        .bind(material.0)
        .execute(conn)
        .await
        .unwrap();
}

#[devkit::test]
async fn no_depth_caps_complete_deep_branches_through_continuation(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let root = source(Class::Open);
    let mut chain = vec![root.id];
    insert(&mut conn, root).await;
    for index in 1..=128 {
        let event = derived(&[*chain.last().unwrap()], &format!("chain-{index}"));
        chain.push(event.id);
        insert(&mut conn, event).await;
    }
    let branch = derived(&[chain[0]], "branch");
    let branch_id = branch.id;
    insert(&mut conn, branch).await;
    let join = derived(&[*chain.last().unwrap(), branch_id], "join");
    let join_id = join.id;
    insert(&mut conn, join).await;
    let up = all_pages(&mut conn, &format!("trace {}", join_id.0)).await;
    let actual = depths(&up);
    assert_eq!(actual.len(), 131);
    assert_eq!(actual[&join_id.0], 0);
    assert_eq!(actual[&branch_id.0], 1);
    assert_eq!(actual[&chain[0].0], 2);
    for (index, id) in chain.iter().enumerate().skip(1) {
        assert_eq!(actual[&id.0], u64::try_from(129 - index).unwrap());
    }
    assert_eq!(actual.values().copied().max(), Some(128));
    let down = all_pages(&mut conn, &format!("descendants {}", chain[0].0)).await;
    let actual = depths(&down);
    assert_eq!(actual.len(), 130);
    assert!(!actual.contains_key(&chain[0].0));
    assert_eq!(actual[&branch_id.0], 1);
    assert_eq!(actual[&join_id.0], 2);
    for (index, id) in chain.iter().enumerate().skip(1) {
        assert_eq!(actual[&id.0], u64::try_from(index).unwrap());
    }
    let parents = current_walk(&mut conn, Walk::Parents, &Reference::Event(join_id.0))
        .await
        .unwrap();
    assert_eq!(
        depths(&parents).keys().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([chain[128].0, branch_id.0])
    );
}

#[devkit::test]
async fn stored_edge_cycles_terminate_with_shortest_depths(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let ids = std::array::from_fn::<_, 4, _>(|_| Uuid::now_v7());
    // Stored historical edges can be malformed. Walking them must terminate
    // without inventing a depth limit or repeating a vertex for every path.
    let mut tx = conn.begin().await.unwrap();
    for (child, parents) in ids.into_iter().zip([
        vec![ids[2]],
        vec![ids[0]],
        vec![ids[1]],
        vec![ids[0], ids[2]],
    ]) {
        sqlx::query("SELECT core.store_event_parents($1,$2)")
            .bind(child)
            .bind(&parents)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO core.events(id,event_type,source,run_id,ts_quality,commit_seq,payload,reading_order,record_hash)
             VALUES($1,'command.fused','synthetic.cycle',uuidv7(),'unknown',1,'{}',1,decode(repeat('01',32),'hex'))",
        )
            .bind(child)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    sqlx::query("UPDATE core.counters SET value=1 WHERE name='commit_seq'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let self_loop = sqlx::query("SELECT core.store_event_parents($1,ARRAY[$1::uuid])")
        .bind(Uuid::now_v7())
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert_eq!(
        self_loop
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("23514")
    );
    let up = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        current_walk(&mut conn, Walk::Trace, &Reference::Event(ids[3])),
    )
    .await
    .expect("a finite cyclic graph must terminate")
    .unwrap();
    assert_eq!(
        depths(&up),
        BTreeMap::from([(ids[3], 0), (ids[0], 1), (ids[2], 1), (ids[1], 2)])
    );
    let down = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        current_walk(&mut conn, Walk::Descendants, &Reference::Event(ids[0])),
    )
    .await
    .expect("a finite cyclic graph must terminate")
    .unwrap();
    assert_eq!(
        depths(&down),
        BTreeMap::from([(ids[1], 1), (ids[2], 2), (ids[3], 1)])
    );
    assert_eq!(
        current_walk(&mut conn, Walk::Trace, &Reference::Event(ids[3]))
            .await
            .unwrap(),
        up
    );
}

#[devkit::test]
async fn traces_name_masked_archived_missing_and_tombstoned_links(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let root = source(Class::Guarded);
    let root_id = root.id;
    let material = root.location().unwrap().0.material;
    insert(&mut conn, root).await;
    remove_material(&mut conn, material).await;
    let missing_root = source(Class::Guarded);
    let missing = missing_root.id;
    insert(&mut conn, missing_root).await;
    let mut distinct = [root_id, missing];
    distinct.sort_unstable();
    let parents = [distinct[1], distinct[0], distinct[1]];
    let child = derived(&parents, "guarded child");
    let child_id = child.id;
    insert(&mut conn, child).await;
    let leaf = derived(&[child_id], "guarded leaf");
    let leaf_id = leaf.id;
    insert(&mut conn, leaf).await;
    let reference = Reference::Event(leaf_id.0);
    let masked = current_walk(&mut conn, Walk::Trace, &reference)
        .await
        .unwrap();
    assert_eq!(masked.len(), 4);
    assert!(
        masked
            .iter()
            .all(|row| row["payload"] == json!({"withheld":"guarded"})
                && row["withheld"] == "guarded")
    );
    let root_row = masked
        .iter()
        .find(|row| row["id"] == json!(root_id))
        .unwrap();
    assert_eq!(root_row["bytes"], "unavailable: material record missing");
    assert!(root_row["parents"].is_null());
    assert_eq!(masked[1]["parents"], json!(parents));
    sqlx::query("SELECT set_config('sinex.grants','guarded',false)")
        .execute(&mut conn)
        .await
        .unwrap();
    let allowed = current_walk(&mut conn, Walk::Trace, &reference)
        .await
        .unwrap();
    assert!(
        allowed
            .iter()
            .all(|row| row["payload"]["command"].is_string() && row["withheld"].is_null())
    );
    sqlx::query("SELECT set_config('sinex.grants','',false)")
        .execute(&mut conn)
        .await
        .unwrap();
    crate::lifecycle::tests::move_events(&mut conn, Act::Archive, vec![child_id], &NoDerivations)
        .await;
    let archived = current_walk(&mut conn, Walk::Trace, &reference)
        .await
        .unwrap();
    assert_eq!(archived[0]["state"], "archived");
    assert_eq!(archived[1]["state"], "archived");
    assert_eq!(archived[1]["parents"], json!(parents));
    assert!(archived[2..].iter().all(|row| row["state"] == "live"));
    // The kept skeleton and edges outlive tombstoned readings.
    let tombstoned = crate::lifecycle::tests::move_events(
        &mut conn,
        Act::Tombstone,
        vec![child_id],
        &NoDerivations,
    )
    .await;
    assert!(
        matches!(tombstoned, crate::lifecycle::Ended::Ok { .. }),
        "{tombstoned:?}"
    );
    // Simulate an older missing record while retaining its historical citation.
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("SELECT set_config('sinex.tombstone_operation', gen_random_uuid()::text, true)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM core.events WHERE id=$1")
        .bind(missing.0)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let rows = current_walk(&mut conn, Walk::Trace, &reference)
        .await
        .unwrap();
    let by_id: BTreeMap<_, _> = rows
        .iter()
        .map(|row| (row["id"].as_str().unwrap().parse::<Uuid>().unwrap(), row))
        .collect();
    assert_eq!(by_id.len(), 4);
    assert_eq!(by_id[&missing.0]["state"], "unavailable");
    assert_eq!(by_id[&missing.0]["unavailable"], "event record missing");
    for id in [child_id.0, leaf_id.0] {
        assert_eq!(by_id[&id]["state"], "tombstoned");
        assert!(by_id[&id]["payload"].is_null());
        assert!(by_id[&id]["tombstone_operation"].is_string());
    }
    assert_eq!(by_id[&child_id.0]["parents"], json!(distinct));
    assert_eq!(by_id[&leaf_id.0]["parents"], json!([child_id]));
    assert_eq!(by_id[&root_id.0]["payload"], json!({"withheld":"guarded"}));
    let down = current_walk(&mut conn, Walk::Descendants, &Reference::Event(root_id.0))
        .await
        .unwrap();
    assert_eq!(down.len(), 2);
    assert!(down.iter().all(|row| row["state"] == "tombstoned"));
    assert_eq!(
        show(&mut conn, &reference).await.unwrap()["state"],
        "tombstoned"
    );
}

#[devkit::test]
async fn trace_and_show_read_selected_events_in_compressed_history(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let root = source(Class::Open);
    let root_id = root.id;
    let Origin::Record { location, .. } = &root.origin else {
        unreachable!("source fixture has a material")
    };
    let material = location.material;
    let blob = format!("blake3:{}", "01".repeat(32));
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES ($1,0,'present')")
        .bind(&blob)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO raw.materials(id,blob,length,manifest,parser,parser_version)
         SELECT $1::uuid,$2,0,'{}'::jsonb,'fixture-parser',1
         UNION ALL
         SELECT uuidv7(),$2,0,'{}'::jsonb,'fixture-parser',1 FROM generate_series(1,4096)",
    )
    .bind(material.0)
    .bind(&blob)
    .execute(&mut *conn)
    .await
    .unwrap();
    insert(&mut conn, root).await;
    let child = derived(&[root_id], "selected child");
    let child_id = child.id;
    let child_lookup = (
        child.source.clone(),
        child.event_type.clone(),
        child.payload["record"].clone(),
        child.payload.clone(),
    );
    insert(&mut conn, child).await;
    let leaf = derived(&[child_id], "selected leaf");
    let leaf_id = leaf.id;
    insert(&mut conn, leaf).await;
    let unrelated_root = source(Class::Open);
    let unrelated_id = unrelated_root.id;
    let unrelated_material = unrelated_root.location().unwrap().0.material;
    insert(&mut conn, unrelated_root).await;
    remove_material(&mut conn, unrelated_material).await;
    let (source, kind, key, payload) = &child_lookup;
    sqlx::query("INSERT INTO derivation.outputs (derivation, key, event_id) VALUES ($1, $2, $3)")
        .bind(source)
        .bind(key)
        .bind(child_id.0)
        .execute(&mut *conn)
        .await
        .unwrap();
    assert_eq!(
        crate::payloads::live_derived(&mut conn, source, key, kind)
            .await
            .unwrap(),
        std::slice::from_ref(payload)
    );
    let unrelated: Vec<_> = (0..8192)
        .map(|index| derived(&[unrelated_id], &format!("unrelated-{index}")))
        .collect();
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(
        tx.admit(&batch(unrelated), &NoDerivations)
            .await
            .unwrap()
            .admitted,
        8192
    );
    tx.commit().await.unwrap();
    assert_eq!(
        sqlx::query(
            "INSERT INTO derivation.outputs (derivation, key, event_id)
             SELECT e.source, e.payload->'record', e.id FROM core.events e
             WHERE e.source=$1 AND e.event_type=$2 AND e.id<>$3",
        )
        .bind(source)
        .bind(kind)
        .bind(child_id.0)
        .execute(&mut *conn)
        .await
        .unwrap()
        .rows_affected(),
        8193
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.events")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        8196
    );
    let compressed: i64 =
        sqlx::query_scalar("SELECT count(compress_chunk(c)) FROM show_chunks('core.events') AS c")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(compressed > 0);
    sqlx::raw_sql("ANALYZE core.events; ANALYZE raw.materials; ANALYZE derivation.outputs")
        .execute(&mut *conn)
        .await
        .unwrap();

    let rows = current_walk(&mut conn, Walk::Trace, &Reference::Event(leaf_id.0))
        .await
        .unwrap();
    assert_eq!(
        depths(&rows),
        BTreeMap::from([(leaf_id.0, 0), (child_id.0, 1), (root_id.0, 2)])
    );
    assert!(rows.iter().all(|row| row["payload"]["command"].is_string()));

    let shown = show(&mut conn, &Reference::Event(root_id.0)).await.unwrap();
    assert_eq!(shown["id"], json!(root_id));
    assert_eq!(shown["state"], "live");
    assert_eq!(shown["material"], json!(material));
    assert_eq!(shown["blob"], blob);
    assert_eq!(shown["parser"], "fixture-parser");
    assert_eq!(shown["parser_version"], 1);
    let without_material = show(&mut conn, &Reference::Event(unrelated_id.0))
        .await
        .unwrap();
    assert_eq!(without_material["id"], json!(unrelated_id));
    assert!(without_material["material"].is_string());
    assert!(without_material["parser"].is_null());
    assert!(without_material["blob"].is_null());
    assert!(matches!(
        show(&mut conn, &Reference::Event(EventId::new().0)).await,
        Err(Error::NotFound(_))
    ));

    // Use the production SQL and count real plan work on this compressed fixture.
    let sql = include_str!("../read_events.sql");
    let explain: Json =
        sqlx::query_scalar(&format!("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) {sql}"))
            .bind(&[root_id.0][..])
            .bind(None::<i64>)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    fn collect_nodes<'a>(node: &'a Json, nodes: &mut Vec<&'a Json>) {
        nodes.push(node);
        if let Some(children) = node["Plans"].as_array() {
            for child in children {
                collect_nodes(child, nodes);
            }
        }
    }
    let mut nodes = Vec::new();
    collect_nodes(&explain[0]["Plan"], &mut nodes);
    assert!(nodes.iter().any(|node| node["Node Type"] == "Limit"
        && node["Actual Rows"].as_f64() == Some(1.0)
        && node["Actual Loops"].as_f64() == Some(1.0)));
    let material_scan = nodes
        .into_iter()
        .find(|node| node["Relation Name"] == "materials")
        .expect("the record has material metadata");
    assert_eq!(material_scan["Index Name"], "materials_pkey");
    assert_eq!(material_scan["Actual Rows"].as_f64(), Some(1.0));
    assert_eq!(material_scan["Actual Loops"].as_f64(), Some(1.0));

    // All 8,192 new readings share the selected source and kind. Their keys
    // must not add payload work to one exact-key read in compressed history.
    assert_eq!(
        crate::payloads::live_derived(&mut conn, source, key, kind)
            .await
            .unwrap(),
        std::slice::from_ref(payload)
    );
    assert!(
        crate::payloads::live_derived(&mut conn, source, &json!("absent"), kind)
            .await
            .unwrap()
            .is_empty()
    );
    let sql = include_str!("../../payloads/live_derived.sql");
    let explain: Json =
        sqlx::query_scalar(&format!("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) {sql}"))
            .bind(source)
            .bind(key)
            .bind(kind)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    let mut nodes = Vec::new();
    collect_nodes(&explain[0]["Plan"], &mut nodes);
    let lookup = nodes
        .iter()
        .find(|node| node["Index Name"] == "outputs_pkey")
        .expect("the lookup uses the complete derivation key");
    assert_eq!(lookup["Actual Rows"].as_f64(), Some(1.0));
    assert_eq!(lookup["Actual Loops"].as_f64(), Some(1.0));
    assert!(nodes.iter().any(|node| node["Node Type"] == "Limit"
        && node["Actual Rows"].as_f64() == Some(1.0)
        && node["Actual Loops"].as_f64() == Some(1.0)));
    assert!(
        nodes
            .iter()
            .any(|node| node["Index Name"] == "live_equivalence_event"
                && node["Actual Rows"].as_f64() == Some(1.0)
                && node["Actual Loops"].as_f64() == Some(1.0))
    );
}

#[devkit::test]
async fn historical_walk_excludes_a_later_child_and_keeps_prior_archive_state(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let root = source(Class::Open);
    let root_id = root.id;
    insert(&mut conn, root).await;
    let early = derived(&[root_id], "before-selection");
    let early_id = early.id;
    insert(&mut conn, early).await;
    let cut = crate::query::current_seq(&mut conn).await.unwrap();
    let late = derived(&[root_id], "after-selection");
    let late_id = late.id;
    insert(&mut conn, late).await;
    let moved = crate::lifecycle::tests::move_events(
        &mut conn,
        Act::Archive,
        vec![early_id],
        &NoDerivations,
    )
    .await;
    assert!(
        matches!(moved, crate::lifecycle::Ended::Ok { .. }),
        "{moved:?}"
    );
    let context = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let text = format!("descendants sinex:ev/{}", root_id.0);
    let past = crate::query::tests::read_at(&mut conn, &text, &context, &Page::default(), cut)
        .await
        .unwrap();
    assert_eq!(past.resolved.commit_seq, cut);
    assert_eq!(
        past.rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([early_id.0.to_string()])
    );
    assert!(past.rows.iter().all(|row| row["state"] == "live"));
    let full = read_events(&mut conn, &[early_id.0, root_id.0, early_id.0], Some(cut))
        .await
        .unwrap();
    assert_eq!(
        full.iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            early_id.0.to_string(),
            root_id.0.to_string(),
            early_id.0.to_string()
        ]
    );
    assert!(full.iter().all(|row| row["state"] == "live"));
    assert!(
        read_events(&mut conn, &[late_id.0], Some(cut))
            .await
            .is_err()
    );
    let current = current_walk(&mut conn, Walk::Descendants, &Reference::Event(root_id.0))
        .await
        .unwrap();
    assert!(current.iter().any(|row| row["id"] == late_id.0.to_string()));
    assert!(
        current
            .iter()
            .any(|row| row["id"] == early_id.0.to_string() && row["state"] == "archived")
    );
}

#[devkit::test]
async fn attached_relation_returns_child_fields(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let parent = source(Class::Open);
    let root = parent.id;
    insert(&mut conn, parent).await;
    let mut ids = Vec::new();
    for name in ["one", "two", "three"] {
        let child = derived(&[root], name);
        ids.push(child.id.0);
        insert(&mut conn, child).await;
    }
    ids.sort();
    for (window, expected) in [("first:2", &ids[..2]), ("last:2", &ids[1..])] {
        let query = format!(
            "events where event_type = command.imported with events(id,event_type)[event_type = command.fused,{window}] | fields id"
        );
        let rows = all_pages(&mut conn, &query).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], serde_json::json!(root.0));
        assert_eq!(
            rows[0]["events"],
            serde_json::json!(
                expected
                    .iter()
                    .map(|id| serde_json::json!({"id":id,"event_type":"command.fused"}))
                    .collect::<Vec<_>>()
            )
        );
    }
    let empty = all_pages(
        &mut conn,
        "events with events(id)[event_type = command.imported] | fields id",
    )
    .await;
    assert_eq!(empty.len(), 4);
    assert!(
        empty
            .iter()
            .all(|row| row["events"] == serde_json::json!([]))
    );
}

#[devkit::test]
async fn trace_both_pages_keep_links_depth_and_direction(db: devkit::pg::TestDatabase) {
    use sinex_model::query_reply::{Trace, TraceDirection};
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let root = source(Class::Open);
    let parent = root.id;
    insert(&mut conn, root).await;
    let pivot = derived(&[parent], "pivot");
    let id = pivot.id;
    insert(&mut conn, pivot).await;
    let child = derived(&[id], "child");
    let below = child.id;
    insert(&mut conn, child).await;
    insert(&mut conn, derived(&[below], "grandchild")).await;
    let cut = crate::query::current_seq(&mut conn).await.unwrap();
    let ctx = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let trace = Trace {
        direction: TraceDirection::Both,
        depth: Some(1),
    };
    let batch = trace_pages(
        &mut conn,
        TraceRoots::Exact(&[id.0, parent.0, id.0]),
        &ctx,
        &Page::default(),
        cut,
        trace,
    )
    .await
    .unwrap();
    assert_eq!(batch[0], batch[2]);
    assert_eq!(
        depths(&batch[0].rows),
        BTreeMap::from([(id.0, 0), (parent.0, 1), (below.0, 1)])
    );
    assert_eq!(
        depths(&batch[1].rows),
        BTreeMap::from([(parent.0, 0), (id.0, 1)])
    );
    assert_eq!(batch[1].rows[1]["direction"], "down");
    let mut page = Page {
        size: Some(1),
        ..Default::default()
    };
    let mut rows = Vec::new();
    loop {
        let reply = trace_pages(
            &mut conn,
            TraceRoots::Exact(&[id.0]),
            &ctx,
            &page,
            cut,
            trace,
        )
        .await
        .unwrap()
        .remove(0);
        assert_eq!(reply.total, 3);
        assert_eq!(reply.rows.len(), 1);
        rows.extend(reply.rows);
        page.cursor = reply.page.cursor;
        if page.cursor.is_none() {
            break;
        }
        assert!(
            trace_pages(
                &mut conn,
                TraceRoots::Exact(&[id.0]),
                &ctx,
                &page,
                cut,
                Trace::default()
            )
            .await
            .is_err()
        );
    }
    assert_eq!(
        depths(&rows),
        BTreeMap::from([(id.0, 0), (parent.0, 1), (below.0, 1)])
    );
    for (node, direction) in [(parent, "up"), (id, "root"), (below, "down")] {
        let row = rows.iter().find(|row| row["id"] == json!(node)).unwrap();
        assert_eq!(row["direction"], direction);
    }
}

#[devkit::test]
async fn trace_reads_wide_detail_only_for_chosen_nodes(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let root = source(Class::Open);
    let root_id = root.id;
    insert(&mut conn, root).await;
    let mut branches = Vec::new();
    for side in ["left", "right"] {
        let branch = derived(&[root_id], &side.repeat(16384));
        branches.push(branch.id);
        insert(&mut conn, branch).await;
    }
    let join = derived(&branches, "join");
    let id = join.id;
    insert(&mut conn, join).await;
    // Preserve the visible projection. Fail if the executor asks for a
    // payload outside this first page, even if the client never sees it.
    sqlx::raw_sql(&format!(
        r#"
        ALTER VIEW core.visible_events RENAME TO fixture_visible;
        CREATE FUNCTION core.page_payload(id uuid, body jsonb) RETURNS jsonb
        LANGUAGE plpgsql STABLE AS $$
        BEGIN
          IF id <> '{}'::uuid THEN RAISE EXCEPTION 'off-page payload %', id; END IF;
          RETURN body;
        END $$;
        CREATE VIEW core.visible_events AS
            SELECT id,ts_orig,material_id,record_offset,output_index,event_type,
                   kind_version,validation,source,class,run_id,
                   core.page_payload(id,payload) AS payload
            FROM core.fixture_visible;
    "#,
        id.0
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    let first = page(&mut conn, &format!("trace {}", id.0), 1, None).await;
    assert_eq!(first.total, 4);
    assert_eq!(first.rows.len(), 1);
    assert_eq!(first.rows[0]["id"], json!(id));
    assert!(first.page.cursor.is_some());
}
