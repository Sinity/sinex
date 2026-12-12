use super::*;
use serde_json::json;
use sqlx::Executor;

pub(super) async fn before_status_readings(conn: &mut PgConnection) {
    super::search_text::search_before_pieces(conn).await;
    conn.execute(include_str!("before_status_readings.sql"))
        .await
        .unwrap();
}

/// The fusion projection stored liveness from schema 54 through 63.
pub(super) async fn restore_fusion_liveness_column(conn: &mut PgConnection) {
    conn.execute("ALTER TABLE core.fusion_readings ADD COLUMN live boolean NOT NULL")
        .await
        .unwrap();
}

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
