use super::*;
use crate::lifecycle::{self, Operation, Step};
use crate::{commit_log, read_models};
use sinex_model::lifecycle::{Act, Scope};

async fn operation(conn: &mut PgConnection, act: Act, target: EventId) -> Operation {
    lifecycle::begin(
        conn,
        act,
        "test",
        Scope::Events {
            events: vec![target],
            query: None,
        },
    )
    .await
    .unwrap()
}

/// One batch of `op` inside the caller's transaction.
async fn first_batch(conn: &mut PgConnection, op: &Operation) {
    let step = lifecycle::step(
        conn,
        op,
        Default::default(),
        lifecycle::Roots::Query(16),
        &NoDerivations,
    )
    .await
    .unwrap();
    assert!(matches!(step, Step::Moved { .. }), "{step:?}");
}

async fn operations(conn: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM core.operations")
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn visible(conn: &mut PgConnection, position: i64) -> i64 {
    sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM core.events e
        WHERE commit_seq <= $1 AND NOT audit.is_archived_at(e.id,$1)"#,
        position
    )
    .fetch_one(conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn archive_history_preserves_archive_restore_archive_intervals_without_new_events(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let events: Vec<_> = (0..3).map(|key| keyed("history", key, 1, 1)).collect();
    admit_one(&mut conn, &batch(events.clone())).await;
    let target = events[0].id;
    let before = sqlx::query_scalar!("SELECT payload FROM core.events ORDER BY commit_seq")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(visible(&mut conn, 3).await, 3);
    let mut moved_at = vec![];
    for (act, total) in [(Act::Archive, 2), (Act::Restore, 3), (Act::Archive, 2)] {
        let start = commit_log::latest(&mut conn).await.unwrap();
        let ended =
            lifecycle::tests::move_events(&mut conn, act, vec![target], &NoDerivations).await;
        assert!(matches!(ended, lifecycle::Ended::Ok { .. }), "{ended:?}");
        let latest = commit_log::latest(&mut conn).await.unwrap();
        assert_eq!(
            latest,
            start + 1,
            "a one-event move is one batch and takes exactly the next position"
        );
        moved_at.push(latest);
        assert_eq!(
            visible(&mut conn, 3).await,
            3,
            "the view before the first archive survives every transition"
        );
        assert_eq!(visible(&mut conn, moved_at[0]).await, 2);
        if let Some(&restored) = moved_at.get(1) {
            assert_eq!(visible(&mut conn, restored).await, 3);
        }
        assert_eq!(visible(&mut conn, latest).await, total);
        let page = commit_log::tests::after(&mut conn, start, 10, i64::MAX)
            .await
            .unwrap();
        assert!(
            page.events.is_empty(),
            "metadata must not fabricate an event"
        );
        assert_eq!(page.up_to, Some(latest));
        assert_eq!(
            read_models::tests::catch_up_search_text(&mut conn)
                .await
                .unwrap(),
            latest
        );
    }
    let changes = changes_after(&mut conn, 0, 10).await.unwrap();
    assert_eq!(
        changes
            .iter()
            .map(|n| (n.commit_seq, n.archived))
            .collect::<Vec<_>>(),
        [
            (moved_at[0], true),
            (moved_at[1], false),
            (moved_at[2], true)
        ]
    );
    assert!(
        changes
            .windows(2)
            .all(|pair| pair[0].change_seq < pair[1].change_seq)
    );
    assert!(changes.iter().all(|change| change.event_id == target.0));
    assert_eq!(
        sqlx::query_scalar!("SELECT payload FROM core.events ORDER BY commit_seq")
            .fetch_all(&mut conn)
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM audit.archived"#)
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        1
    );
}

#[devkit::test]
async fn archive_changes_and_positions_roll_back_together(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let event = keyed("rollback", 1, 1, 1);
    admit_one(&mut conn, &batch(vec![event.clone()])).await;
    for act in [Act::Archive, Act::Restore] {
        let before = commit_log::latest(&mut conn).await.unwrap();
        let changes_before = changes_after(&mut conn, 0, 10).await.unwrap().len();
        let operations_before = operations(&mut conn).await;
        let op = operation(&mut conn, act, event.id).await;
        let mut tx = conn.begin().await.unwrap();
        first_batch(&mut tx, &op).await;
        assert_eq!(commit_log::latest(&mut tx).await.unwrap(), before + 1);
        tx.rollback().await.unwrap();
        assert_eq!(commit_log::latest(&mut conn).await.unwrap(), before);
        assert_eq!(
            changes_after(&mut conn, 0, 10).await.unwrap().len(),
            changes_before
        );
        let page = commit_log::tests::after(&mut conn, before, 10, i64::MAX)
            .await
            .unwrap();
        assert!(page.up_to.is_none());
        assert_eq!(
            operations(&mut conn).await,
            operations_before,
            "a rolled-back batch records no operation"
        );
        if act == Act::Archive {
            lifecycle::tests::move_events(&mut conn, Act::Archive, vec![event.id], &NoDerivations)
                .await;
        }
    }
}

#[devkit::test]
async fn cancelling_an_archive_transaction_does_not_publish_partial_history_or_a_position(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let event = keyed("cancel", 1, 1, 1);
    admit_one(&mut conn, &batch(vec![event.clone()])).await;
    let url = db.url(None);
    conn.close().await.unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let (ready, started) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut connection = crate::AdmissionContext::connect(&url).await.unwrap();
        let op = operation(&mut connection, Act::Archive, event.id).await;
        let mut tx = connection.begin().await.unwrap();
        first_batch(&mut tx, &op).await;
        ready.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    started.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let position = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        sqlx::query_scalar!("SELECT value FROM core.counters WHERE name='commit_seq' FOR UPDATE")
            .fetch_one(&mut conn),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        position, 1,
        "the aborted transaction releases its counter lock"
    );
    assert_eq!(visible(&mut conn, 1).await, 1);
    assert!(changes_after(&mut conn, 0, 10).await.unwrap().is_empty());
}

#[devkit::test]
async fn commit_pages_cover_deleted_tail_gaps_and_refuse_zero_limits(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_one(
        &mut conn,
        &batch((0..3).map(|key| keyed("gaps", key, 1, 1)).collect()),
    )
    .await;
    assert!(
        commit_log::tests::after(&mut conn, 0, 0, i64::MAX)
            .await
            .is_err()
    );
    // Positions whose events are gone (tombstoned) are covered without events
    // by the page that reads the tombstone's own later position.
    sqlx::raw_sql(
        "SELECT set_config('sinex.tombstone_operation', gen_random_uuid()::text, false);
         DELETE FROM core.events WHERE commit_seq >= 2;
         RESET sinex.tombstone_operation;
         UPDATE core.counters SET value = 4 WHERE name = 'commit_seq'",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let first = commit_log::tests::after(&mut conn, 0, 1, i64::MAX)
        .await
        .unwrap();
    assert_eq!(first.up_to, Some(1));
    assert_eq!(first.events.len(), 1);
    let gap = commit_log::tests::after(&mut conn, 1, 1, i64::MAX)
        .await
        .unwrap();
    assert_eq!(gap.up_to, Some(4));
    assert!(gap.events.is_empty());
    assert!(
        commit_log::tests::after(&mut conn, 4, 1, i64::MAX)
            .await
            .unwrap()
            .up_to
            .is_none()
    );
}

#[devkit::test]
async fn a_commit_page_ends_once_its_payloads_pass_the_byte_bound(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_one(
        &mut conn,
        &batch((0..3).map(|key| keyed("bytes", key, 1, 1)).collect()),
    )
    .await;
    // Any payload passes one byte: each page holds just its first event.
    let first = commit_log::tests::after(&mut conn, 0, 10, 1).await.unwrap();
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.up_to, Some(first.events[0].row.commit_seq));
    let second = commit_log::tests::after(&mut conn, first.up_to.unwrap(), 10, 1)
        .await
        .unwrap();
    assert_eq!(second.events.len(), 1);
    assert!(second.events[0].row.commit_seq > first.events[0].row.commit_seq);
    let all = commit_log::tests::after(&mut conn, 0, 10, crate::PAGE_BYTES)
        .await
        .unwrap();
    assert_eq!(all.events.len(), 3);
}

/// Up to `limit` archive changes after `after`, in the order they committed.
async fn changes_after(
    conn: &mut PgConnection,
    after: i64,
    limit: i64,
) -> crate::Result<Vec<commit_log::ArchiveChange>> {
    Ok(sqlx::query_as!(
        commit_log::ArchiveChange,
        r#"SELECT change_seq, event_id, commit_seq, archived, reason, replaced_by, operation_id, recorded_at
           FROM audit.archive_changes WHERE change_seq > $1 ORDER BY change_seq LIMIT $2"#,
        after,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?)
}
