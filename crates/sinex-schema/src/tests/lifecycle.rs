use super::*;
use serde_json::Value;
use sqlx::{Executor, types::Uuid};

pub(super) async fn before_lifecycle_state(conn: &mut PgConnection) {
    super::status_readings::restore_fusion_liveness_column(conn).await;
    conn.execute(include_str!("../../tests/fixtures/lifecycle-v60.sql"))
        .await
        .unwrap();
    for view in crate::description::Description::current().views {
        conn.execute(
            view.statement
                .replacen("CREATE VIEW", "CREATE OR REPLACE VIEW", 1)
                .as_str(),
        )
        .await
        .unwrap();
    }
    conn.execute("DROP VIEW audit.archived_v61").await.unwrap();
    conn.execute(
        "DROP TABLE derivation.outputs;
         CREATE TABLE derivation.outputs (
           derivation text NOT NULL, key jsonb NOT NULL, event_id uuid NOT NULL,
           PRIMARY KEY (derivation, key, event_id)
         );
         CREATE INDEX outputs_event ON derivation.outputs (event_id)",
    )
    .await
    .unwrap();
    conn.execute(crate::output_ranges::TABLE).await.unwrap();
    for index in crate::output_ranges::INDEXES {
        conn.execute(*index).await.unwrap();
    }
}

pub(super) async fn archive_v60(conn: &mut PgConnection, ids: &[Uuid], position: i64) {
    sqlx::query(
        "WITH added AS (
           INSERT INTO audit.archived (event_id, archived_seq, reason)
           SELECT id, $2, 'archive' FROM unnest($1::uuid[]) id RETURNING *
         )
         INSERT INTO audit.archive_changes (change_seq, event_id, commit_seq, archived, reason, recorded_at)
         SELECT change_seq, event_id, archived_seq, true, reason, archived_at FROM added",
    )
    .bind(ids)
    .bind(position)
    .execute(conn)
    .await
    .unwrap();
}

/// Rows are seeded in the installed format, including both sides of
/// transitions, a pruned physical extent and a consumed archive identity.
#[devkit::test]
async fn lifecycle_upgrade_preserves_installed_state_and_history(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    before_lifecycle_state(&mut conn).await;
    conn.execute(include_str!("../../tests/fixtures/lifecycle-v60-data.sql"))
        .await
        .unwrap();
    let before = retained_state(&mut conn, "raw.materials").await;
    assert_eq!(
        before["visibility"],
        serde_json::json!([false, true, false, true])
    );
    assert_eq!(before["current_archive"].as_array().unwrap().len(), 1);
    assert_eq!(before["current_materials"].as_array().unwrap().len(), 4);

    conn.execute("CREATE VIEW public.lifecycle_query AS SELECT id FROM event_types.query_saved")
        .await
        .unwrap();
    assert!(matches!(
        initialize(&mut conn, &crate::kinds::KindPrefixes::default()).await,
        Err(Error::UpgradeNeeded { found: 60 })
    ));
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 60,
            to: VERSION
        }
    );
    assert_eq!(
        retained_state(&mut conn, "raw.material_state").await,
        before
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    conn.execute("SELECT * FROM public.lifecycle_query")
        .await
        .unwrap();
    let next: i64 = sqlx::query_scalar(
        "INSERT INTO audit.archive_changes (event_id,commit_seq,archived,reason)
         VALUES ('01810000-0000-7000-8000-000000000001',12,false,'restore')
         RETURNING change_seq",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(next, 84);
    let archived: i64 = sqlx::query_scalar("SELECT count(*) FROM audit.archived")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(archived, 0);
}

async fn retained_state(conn: &mut PgConnection, materials: &str) -> Value {
    sqlx::query_scalar(&format!(
        "SELECT jsonb_build_object(
           'visibility', (SELECT jsonb_agg(audit.is_archived_at('01810000-0000-7000-8000-000000000001', n) ORDER BY n)
                          FROM unnest(ARRAY[3,4,6,8]) n),
           'current_archive', (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.event_id) FROM audit.archived a),
           'current_materials', (SELECT jsonb_agg(to_jsonb(m) ORDER BY m.id) FROM {materials} m),
           'archive_history', (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.change_seq) FROM audit.archive_changes c),
           'material_history', (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.commit_seq) FROM raw.material_changes c),
           'tombstones', (SELECT jsonb_agg(to_jsonb(t) ORDER BY t.event_id) FROM core.event_tombstones t),
           'blobs', (SELECT jsonb_agg(to_jsonb(b) ORDER BY b.hash) FROM core.blobs b),
           'extents', (SELECT jsonb_agg(to_jsonb(x) ORDER BY x.hash) FROM core.blob_extents x),
           'chunks', (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.blob, c.ordinal) FROM core.blob_chunks c))"
    ))
    .fetch_one(conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn lifecycle_upgrade_refuses_divergent_installed_state(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    before_lifecycle_state(&mut conn).await;
    conn.execute(include_str!("../../tests/fixtures/lifecycle-v60-data.sql"))
        .await
        .unwrap();
    for (alter, undo, message) in [
        (
            "UPDATE audit.archived SET reason = 'replay'",
            "UPDATE audit.archived SET reason = 'archive'",
            "current archive and archive history disagree",
        ),
        (
            "UPDATE raw.materials SET status = 'live' WHERE status = 'tombstoned'",
            "UPDATE raw.materials SET status = 'tombstoned' WHERE id = '01820000-0000-7000-8000-000000000004'",
            "current material status and material history disagree",
        ),
    ] {
        conn.execute(alter).await.unwrap();
        let retained = retained_state(&mut conn, "raw.materials").await;
        assert!(
            apply(&mut conn)
                .await
                .unwrap_err()
                .to_string()
                .contains(message)
        );
        assert_eq!(applied_version(&mut conn).await, Some(60));
        assert_eq!(retained_state(&mut conn, "raw.materials").await, retained);
        conn.execute(undo).await.unwrap();
    }
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 60,
            to: VERSION
        }
    );
}
