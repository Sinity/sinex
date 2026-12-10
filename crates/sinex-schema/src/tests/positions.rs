use super::*;
use sqlx::Executor;

/// The shape before every reader's position shared one table: the search
/// position and the derivation positions in tables of their own, a change
/// position beside each consumer's commit position, and a durable mark of the
/// operation holding a dirty key.
pub(super) async fn positions_in_three_tables(conn: &mut PgConnection) {
    super::lifecycle::before_lifecycle_state(conn).await;
    conn.execute(include_str!(
        "../../tests/fixtures/positions-in-three-tables.sql"
    ))
    .await
    .unwrap();
}

/// Every reader resumes at its saved position from the one table, a
/// derivation keeps its largest output order, and a key an operation held
/// when the daemon stopped is an ordinary dirty key.
#[devkit::test]
async fn readers_resume_from_one_table_at_their_saved_positions(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    positions_in_three_tables(&mut conn).await;
    conn.execute(
        "UPDATE sinex_schema.applied SET version = 57;
         INSERT INTO core.consumer_positions (consumer, commit_seq, change_seq)
           VALUES ('publisher/SYNTHETIC/7', 41, 0), ('read.embeddings', 43, 0);
         INSERT INTO core.search_position (commit_seq) VALUES (47);
         INSERT INTO derivation.positions (derivation, commit_seq, reading_order)
           VALUES ('synthetic.text', 53, 4398046511157), ('synthetic.reset', 0, 61);
         INSERT INTO derivation.dirty (derivation, key, first_dirty_seq, last_dirty_seq, held_by)
           VALUES ('synthetic.daily', '{\"day\":\"2026-01-01\"}', 59, 59, '01810000-0000-7000-8000-000000000001'),
                  ('synthetic.daily', '{\"day\":\"2026-01-02\"}', 60, 61, NULL)",
    )
    .await
    .unwrap();

    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 57,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let positions: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT consumer, commit_seq, reading_order FROM core.consumer_positions ORDER BY consumer",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        positions,
        vec![
            ("derivation/synthetic.reset".into(), 0, 61),
            ("derivation/synthetic.text".into(), 53, 4_398_046_511_157),
            ("publisher/SYNTHETIC/7".into(), 41, 0),
            ("read.embeddings".into(), 43, 0),
            ("read.search_text".into(), 47, 0),
        ]
    );
    let dirty: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT key->>'day', first_dirty_seq, last_dirty_seq FROM derivation.dirty ORDER BY 1",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        dirty,
        vec![("2026-01-01".into(), 59, 59), ("2026-01-02".into(), 60, 61)]
    );
}
