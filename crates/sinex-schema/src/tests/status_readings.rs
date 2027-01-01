use super::*;
use serde_json::json;
use sqlx::Executor;

#[devkit::test]
async fn fusion_status_upgrade_preserves_figures_and_class_counts(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    event_layout_before_time_check(&mut conn).await;
    restore_fusion_liveness_column(&mut conn).await;
    conn.execute(
        "UPDATE sinex_schema.applied SET version = 63;
         INSERT INTO core.fusion_readings (event_id, name, figure, class, live) VALUES
           ('01700000-0000-7000-8000-000000000001','command','undecided','open',true),
           ('01700000-0000-7000-8000-000000000002','command','undecided','guarded',true),
           ('01700000-0000-7000-8000-000000000003','command','undecided','guarded',false);
         INSERT INTO core.fusion_counts (name, figure, class, count) VALUES
           ('command','undecided','open',1), ('command','undecided','guarded',1);",
    )
    .await
    .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 63,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let counts: Vec<(String, i64)> =
        sqlx::query_as("SELECT class, count FROM core.fusion_counts ORDER BY class")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(counts, [("guarded".into(), 1), ("open".into(), 1)]);
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT right(event_id::text, 1) FROM core.fusion_readings ORDER BY event_id",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(ids, ["1", "2", "3"]);
}

#[devkit::test]
async fn status_upgrade_projects_compressed_coverage_and_counts_only_live_fusion(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    before_status_readings(&mut conn).await;
    sqlx::query("DELETE FROM sinex_schema.applied WHERE version = $1")
        .bind(VERSION)
        .execute(&mut conn)
        .await
        .unwrap();
    // The template records only its fresh version.
    sqlx::query("INSERT INTO sinex_schema.applied (version) VALUES ($1)")
        .bind(53)
        .execute(&mut conn)
        .await
        .unwrap();
    for (index, (kind, payload, archived)) in [
        ("source.coverage", json!({"observed_source":"fixture.logs","state":"missing","reason":"absent"}), true),
        ("source.coverage", json!({"observed_source":"fixture.logs","state":"observed","ended_at":"2020-01-01T00:00:00Z"}), false),
        ("fusion.considered_pair", json!({"family":"command","state":"undecided"}), false),
        ("fusion.considered_pair", json!({"family":"command","state":"undecided"}), true),
        ("command.fused", json!({"ambiguous":3}), false),
        ("fixture.unrelated", json!({"ambiguous":2}), false),
    ].into_iter().enumerate() {
        let id = sinex_model::EventId::new().0;
        sqlx::query(
            "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
             VALUES($1,$2,'fixture',$1,$1,0,'unknown',$3,$4,1,decode(repeat('01',32),'hex'))",
        )
        .bind(id)
        .bind(kind)
        .bind(index as i64 + 1)
        .bind(payload)
        .execute(&mut conn)
        .await
        .unwrap();
        if archived {
            super::lifecycle::archive_v60(&mut conn, &[id], 7).await;
        }
    }
    conn.execute("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunk")
        .await
        .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 53,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let coverage: Vec<(bool, bool, Option<String>, bool)> = sqlx::query_as(
        "SELECT live, missing, reason, ended_at IS NOT NULL
         FROM core.coverage_readings WHERE source = 'fixture.logs' ORDER BY commit_seq",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        coverage,
        [
            (false, true, Some("absent".into()), false),
            (true, false, None, true)
        ]
    );
    let counts: Vec<(String, String, i64)> =
        sqlx::query_as("SELECT name, figure, count FROM core.fusion_counts ORDER BY name")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        counts,
        [
            ("command".into(), "undecided".into(), 1),
            ("command.fused".into(), "ambiguous".into(), 1)
        ]
    );
}

#[devkit::test]
async fn discovery_upgrade_only_seeks_live_readings_and_preserves_legacy_unknowns(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute(
        "UPDATE sinex_schema.applied SET version=93, declaration_hash='before';
         INSERT INTO core.events(id,event_type,kind_version,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash,class)
         SELECT uuidv7(),'source.coverage',3,'fixture.coverage',uuidv7(),uuidv7(),0,'unknown',n,
           jsonb_strip_nulls(jsonb_build_object('observed_source','test.input',
               'bounded_by',CASE WHEN n IN (1,2,4) THEN 'discovery; no read attempt' END,
               'state',CASE WHEN n=2 THEN 'missing' ELSE 'recorded_unknown_coverage' END,
               'ended_at','2026-09-14T10:00:00Z')),
           1,decode(repeat('01',32),'hex'),'open' FROM generate_series(1,8192)n;
         INSERT INTO core.coverage_readings
         SELECT id,'test.input',kind_version,class,commit_seq,ts_coided,
                '2026-09-14T10:00:00Z',commit_seq=2,NULL,commit_seq <= 3 FROM core.events;
         ANALYZE core.coverage_readings; ANALYZE core.events",
    ).await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    let plan: Vec<String> = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) {}",
        crate::status_readings::DISCOVERY_BOUNDARIES
    ))
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    let plan = plan.join("\n");
    assert!(
        plan.contains("live_coverage_seen") && !plan.contains("Seq Scan"),
        "{plan}"
    );
    assert!(plan.contains("loops=2"), "{plan}");
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 93,
            to: VERSION
        }
    );
    let cleared: Vec<i64> = sqlx::query_scalar(
        "SELECT commit_seq FROM core.coverage_readings
         WHERE seen_at IS NULL AND ended_at IS NOT NULL",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(cleared, [1]);
    // A later restore of the old fourth observation applies the v94 projection.
    conn.execute("UPDATE core.coverage_readings SET live=true, seen_at=NULL WHERE commit_seq=4")
        .await
        .unwrap();
    conn.execute(include_str!("../../tests/fixtures/discovery-v93.sql"))
        .await
        .unwrap();
    let changed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.coverage_readings
         WHERE seen_at IS DISTINCT FROM uuid_extract_timestamp(event_id)",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(changed, 0);
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 93,
            to: VERSION
        }
    );
    let cleared: Vec<i64> = sqlx::query_scalar(
        "SELECT commit_seq FROM core.coverage_readings WHERE seen_at IS NULL ORDER BY commit_seq",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(cleared, [1, 4]);
}
