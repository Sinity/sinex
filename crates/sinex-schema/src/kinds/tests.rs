use super::*;
use sinex_model::{Class, EventId, MaterialId, RunId};
use sqlx::{Connection, Executor};

/// Current declarations (name and version) separated from unversioned historical version one.
const CURRENT_KINDS: &[(&str, u64)] = &[
    ("activity.window", 2),
    ("activity.session", 2),
    ("activity.span", 2),
    ("input.coverage", 2),
    ("tag.applied", 2),
    ("conversation.day", 2),
    ("work.act", 2),
    ("work.episode", 2),
    ("work.suspension", 2),
    ("work.resumption", 2),
    ("context.pack", 2),
    ("activity.day", 2),
    ("activity.project_span", 2),
    ("analysis.request", 4),
    ("analysis.panel", 2),
    ("recipe.answer", 2),
    ("analysis.finding", 2),
    ("input.bout", 2),
    ("input.workload", 2),
    ("rhythm.deviation", 2),
    ("reference.about", 2),
];

#[test]
fn current_kind_map_separates_known_versions_from_unknown_version_one() {
    assert_eq!(CURRENT_KINDS.len(), 21);
    let names: std::collections::BTreeSet<_> = CURRENT_KINDS.iter().map(|(name, _)| name).collect();
    assert_eq!(names.len(), CURRENT_KINDS.len());
    for &(name, version) in CURRENT_KINDS {
        let current = (sinex_model::event_types::find(name).unwrap().declaration)();
        assert_eq!(
            current.kind,
            KindRef {
                name: name.into(),
                version
            }
        );
        assert!(current.payload_schema.is_some());
        assert!(current.key_rule.is_some());
        assert!(current.time_rule.is_some());
        let historical = KindDeclaration::historical(name.into());
        assert_eq!(historical.kind.version, 1);
        assert!(historical.payload_schema.is_none());
        assert!(historical.key_rule.is_none());
        assert!(historical.time_rule.is_none());
    }
}

#[devkit::test]
async fn already_versioned_compressed_readings_keep_known_schemas_and_references(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let current = (sinex_model::event_types::find("tag.applied")
        .unwrap()
        .declaration)();
    assert_eq!(current.kind.version, 2);
    let mut known_one = current.clone();
    known_one.kind.version = 1;
    register_checked(&mut conn, "sinex", std::slice::from_ref(&known_one))
        .await
        .unwrap();
    let payload = json!({"tag":"synthetic","record":"fixture","event_type":"command.imported","rules":[],"at":null});
    jsonschema::validator_for(known_one.payload_schema.as_ref().unwrap())
        .unwrap()
        .validate(&payload)
        .unwrap();
    let evaluated = known_one.evaluate(&payload, Class::Open).unwrap();
    let id = EventId::new();
    let material = MaterialId::new();
    sqlx::query("INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,output_index,ts_quality,commit_seq,payload,equivalence_key,reading_order,record_hash,kind_version,validation) VALUES($1,'tag.applied','fixture',$2,$3,123,32767,'unknown',1,$4,$5,1,decode(repeat('01',32),'hex'),1,'validated')")
        .bind(id.0).bind(RunId::new().0).bind(material.0).bind(&payload).bind(evaluated.equivalence_key.map(|key|key.0)).execute(&mut conn).await.unwrap();
    conn.execute("INSERT INTO core.live_equivalence SELECT source,event_type,core.encode_equivalence_key(equivalence_key),id,reading_order,record_hash FROM core.events; UPDATE core.counters SET value=1 WHERE name='commit_seq'").await.unwrap();
    let reference_sql = "SELECT to_jsonb(e)||jsonb_build_object('citation','sinex:record/'||material_id||'/'||record_offset||'/'||event_type||'/'||output_index) FROM core.events e WHERE id=$1";
    let before: Value = sqlx::query_scalar(reference_sql)
        .bind(id.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(before["kind_version"], 1);
    let compressed: i64 =
        sqlx::query_scalar("SELECT count(compress_chunk(c)) FROM show_chunks('core.events') c")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(compressed, 1);
    restore_v94(&mut conn).await;
    assert_eq!(
        crate::apply(&mut conn).await.unwrap(),
        crate::Applied::Upgraded {
            from: 94,
            to: crate::VERSION
        }
    );
    let after: Value = sqlx::query_scalar(reference_sql)
        .bind(id.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(after, before);
    let references = [known_one.kind.clone(), current.kind.clone()];
    let saved = load(&mut conn, &references).await.unwrap();
    assert_eq!(saved[&known_one.kind], known_one);
    assert_eq!(saved[&current.kind], *current);
    let still_compressed:i64=sqlx::query_scalar("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema='core' AND hypertable_name='events' AND is_compressed").fetch_one(&mut conn).await.unwrap();
    assert_eq!(still_compressed, compressed);
    let mut conflict = known_one.clone();
    conflict.payload_schema.as_mut().unwrap()["description"] = json!("An updated explanation");
    let mut newer = current.clone();
    newer.kind.version = 3;
    register_checked(&mut conn, "sinex", std::slice::from_ref(&conflict))
        .await
        .unwrap();
    conflict.payload_schema.as_mut().unwrap()["minProperties"] = json!(1);
    let error = register_checked(&mut conn, "sinex", &[newer.clone(), conflict])
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("definition_conflict: tag.applied version 1"),
        "{error}"
    );
    let after_conflict = load(
        &mut conn,
        &[known_one.kind.clone(), current.kind.clone(), newer.kind],
    )
    .await
    .unwrap();
    assert_eq!(after_conflict, saved);
    assert_eq!(
        sqlx::query_scalar::<_, Value>(reference_sql)
            .bind(id.0)
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        before
    );
}

#[devkit::test]
async fn outside_known_version_one_remains_registered_after_schema_apply(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut declaration = KindDeclaration::schemaless(
        KindRef {
            name: "fixture.known".into(),
            version: 1,
        },
        "fixture".into(),
        Some(sinex_model::event_types::RecallClass::Act),
    );
    declaration.payload_schema = Some(
        json!({"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false}),
    );
    register(&mut conn, "fixture", std::slice::from_ref(&declaration))
        .await
        .unwrap();
    assert_eq!(
        crate::apply(&mut conn).await.unwrap(),
        crate::Applied::Current {
            version: crate::VERSION
        }
    );
    let saved = load(&mut conn, std::slice::from_ref(&declaration.kind))
        .await
        .unwrap();
    assert_eq!(saved[&declaration.kind], declaration);
    let mut conflict = declaration.clone();
    conflict.payload_schema.as_mut().unwrap()["properties"]["value"]["type"] = json!("number");
    assert!(
        register(&mut conn, "fixture", &[conflict])
            .await
            .unwrap_err()
            .to_string()
            .contains("definition_conflict")
    );
    assert_eq!(
        load(&mut conn, &[declaration.kind.clone()]).await.unwrap(),
        saved
    );
}

#[devkit::test]
async fn contract_upgrade_keeps_versions_and_documents_through_rollback(
    db: devkit::pg::TestDatabase,
) {
    use crate::{Applied, VERSION, apply, initialize};
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut first = KindDeclaration::schemaless(
        KindRef {
            name: "fixture.annotated".into(),
            version: 1,
        },
        "fixture".into(),
        Some(sinex_model::event_types::RecallClass::Act),
    );
    first.payload_schema = Some(
        json!({"type":"object","properties":{"description":{"type":"string","description":"First explanation"}},"additionalProperties":false}),
    );
    let mut next = first.clone();
    next.kind.version += 1;
    next.payload_schema.as_mut().unwrap()["properties"]["description"]["description"] =
        json!("Second explanation");
    register(&mut conn, "fixture", &[first.clone(), next.clone()])
        .await
        .unwrap();
    let original = all(&mut conn).await.unwrap();
    restore_v94(&mut conn).await;
    assert!(matches!(
        initialize(&mut conn, &KindPrefixes::default()).await,
        Err(crate::Error::UpgradeNeeded { found: 94 })
    ));
    let mut changed = 0i64;
    for (sqlx::types::Json(d), hash) in stored(&mut conn, None).await.unwrap() {
        assert_eq!(d.document_hash(), hash);
        assert_eq!(d, original[&d.kind]);
        changed += i64::from(hash != d.definition_hash());
    }
    assert!(changed >= 2);
    // Inspect just the data step, before the schema ledger records it.
    // Use a fresh backend. The fixture connection can still have pending
    // counters for setup and the preceding reverse transaction.
    let mut probe = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut tx = probe.begin().await.unwrap();
    crate::upgrades::Step::KindContracts
        .run(&mut tx)
        .await
        .unwrap();
    let writes: Vec<(String, String, i64, i64, i64)> = sqlx::query_as(
        "SELECT schemaname::text,relname::text,n_tup_ins,n_tup_upd,n_tup_del
         FROM pg_stat_xact_user_tables WHERE n_tup_ins+n_tup_upd+n_tup_del > 0",
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert_eq!(
        writes,
        vec![("registry".into(), "event_types".into(), 0, changed, 0)]
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 94,
            to: VERSION
        }
    );
    assert_eq!(
        initialize(&mut conn, &KindPrefixes::default())
            .await
            .unwrap(),
        Applied::Current { version: VERSION }
    );
    assert_eq!(original, all(&mut conn).await.unwrap());
    let mut edit = first.clone();
    edit.payload_schema.as_mut().unwrap()["properties"]["description"]["description"] =
        json!("New explanation");
    assert_eq!(
        register(&mut conn, "fixture", std::slice::from_ref(&edit))
            .await
            .unwrap(),
        vec![(first.kind.clone(), first.definition_hash())]
    );
    let mut invalid = edit.clone();
    invalid.payload_schema.as_mut().unwrap()["title"] = json!(17);
    assert_eq!(edit.definition_hash(), invalid.definition_hash());
    assert!(validator(&invalid).is_err());
    edit.payload_schema.as_mut().unwrap()["properties"]["description"]["type"] = json!("integer");
    assert!(register(&mut conn, "fixture", &[edit]).await.is_err());
    next.kind.version += 1;
    register(&mut conn, "fixture", std::slice::from_ref(&next))
        .await
        .unwrap();
    restore_v94(&mut conn).await;
    apply(&mut conn).await.unwrap();
    let mut expected = original;
    expected.insert(next.kind.clone(), next);
    assert_eq!(expected, all(&mut conn).await.unwrap());
    assert!(sqlx::query("UPDATE registry.event_types SET definition_hash='changed' WHERE name='fixture.annotated'").execute(&mut conn).await.is_err());
}

#[devkit::test]
async fn contract_upgrade_rejects_an_unverified_document_without_advancing(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    restore_v94(&mut conn).await;
    sqlx::raw_sql(
        "ALTER TABLE registry.event_types DISABLE TRIGGER keep_definition;
        UPDATE registry.event_types SET definition_hash='different' WHERE name='command.imported';
        ALTER TABLE registry.event_types ENABLE TRIGGER keep_definition",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(
        crate::apply(&mut conn)
            .await
            .unwrap_err()
            .to_string()
            .contains("definition_conflict")
    );
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT max(version) FROM sinex_schema.applied")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        94
    );
}

// Subsequent builds may add declarations or edit bundled comments. Exercise
// this release's guarded reversal when available, otherwise construct the
// predecessor fixture using the declarations present in the test database.
async fn restore_v94(conn: &mut PgConnection) {
    let identity = crate::schema_identity(94, KindDeclaration::document_hash);
    if crate::VERSION == 95 && identity == crate::test_support::V94 {
        crate::test_support::restore_v94(conn).await.unwrap();
    } else {
        crate::test_support::before_kind_contracts(conn, &identity)
            .await
            .unwrap();
    }
}
