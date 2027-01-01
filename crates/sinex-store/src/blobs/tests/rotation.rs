use super::*;

async fn publish(conn: &mut sqlx::PgConnection, store: &Blobs, bytes: &[u8]) -> String {
    let name = store.put(bytes).unwrap();
    let mut tx = conn.begin().await.unwrap();
    let names = std::slice::from_ref(&name);
    let extent = store.commit_extents(&mut tx, names).await.unwrap();
    database::register(&mut tx, names, &[bytes.len() as i64])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    store.acknowledge(extent).unwrap();
    name
}

#[devkit::test]
async fn rotation_preserves_held_files_and_orders_local_offsets_across_restart(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let old = Blobs::open(dir.path()).unwrap();
    old.recover(&mut conn).await.unwrap();
    let first = publish(&mut conn, &old, b"previous generation").await;
    let original = std::fs::read(dir.path().join(SEGMENT)).unwrap();
    let boundary = original.len() as u64;
    let hold = sinex_model::OperationId::new();
    crate::backup::hold(&mut conn, hold, "test").await.unwrap();
    drop(old);

    let open = || Blobs::open_with_segment_bytes(dir.path(), std::num::NonZeroU64::MIN).unwrap();
    let store = open();
    store.recover(&mut conn).await.unwrap();
    let tail = store.put(b"uncommitted successor").unwrap();
    let mut tx = conn.begin().await.unwrap();
    drop(store.commit_extents(&mut tx, &[tail]).await.unwrap());
    tx.rollback().await.unwrap();
    let path = dir.path().join(segments::name(boundary));
    assert!(path.metadata().unwrap().len() > 0);
    drop(store);

    let store = open();
    store.recover(&mut conn).await.unwrap();
    assert_eq!(path.metadata().unwrap().len(), 0);
    let second = publish(&mut conn, &store, b"next").await;
    let end = boundary + path.metadata().unwrap().len();
    assert_eq!(store.read_owner().unwrap().unwrap().committed, end);
    assert_eq!(
        crate::backup::segments(&mut conn, hold)
            .await
            .unwrap()
            .len(),
        1
    );
    let third = publish(&mut conn, &store, b"last").await;
    assert!(dir.path().join(segments::name(end)).exists());
    drop(store);

    let store = Blobs::open(dir.path()).unwrap();
    store.recover(&mut conn).await.unwrap();
    for (name, bytes) in [
        (&first, b"previous generation".as_slice()),
        (&second, b"next"),
        (&third, b"last"),
    ] {
        assert_eq!(
            store
                .read(&store.locate(&mut conn, name).await.unwrap())
                .unwrap(),
            bytes
        );
    }
    sqlx::query("UPDATE core.blobs SET status='deleting' WHERE hash=$1")
        .bind(&first)
        .execute(&mut conn)
        .await
        .unwrap();
    mark_detached_extents(&mut conn, std::slice::from_ref(&first))
        .await
        .unwrap();
    assert!(
        finish_deleting_extents(&mut conn, &store)
            .await
            .unwrap()
            .punched
            .is_empty()
    );
    assert_eq!(std::fs::read(dir.path().join(SEGMENT)).unwrap(), original);
    crate::backup::release(&mut conn, hold, sinex_model::OperationId::new(), "test")
        .await
        .unwrap();
    assert_eq!(
        finish_deleting_extents(&mut conn, &store)
            .await
            .unwrap()
            .punched,
        [first]
    );
    assert_eq!(
        store
            .read(&store.locate(&mut conn, &second).await.unwrap())
            .unwrap(),
        b"next"
    );
}

#[devkit::test]
async fn rotation_orders_commit_before_ack_and_preserves_crossed_retries(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let open = || Blobs::open_with_segment_bytes(dir.path(), std::num::NonZeroU64::MIN).unwrap();
    let store = open();
    store.recover(&mut conn).await.unwrap();
    let original = publish(&mut conn, &store, &[7; 8192]).await;
    let retry = store.put(b"retry").unwrap();
    let mut tx = conn.begin().await.unwrap();
    drop(
        store
            .commit_extents(&mut tx, std::slice::from_ref(&retry))
            .await
            .unwrap(),
    );
    tx.rollback().await.unwrap();
    let unrelated = publish(&mut conn, &store, b"unrelated").await;
    let previous = store.read_owner().unwrap().unwrap().committed;
    let last = store.put(b"last").unwrap();
    let mut tx = conn.begin().await.unwrap();
    let names = [retry.clone(), last.clone()];
    let commit = store.commit_extents(&mut tx, &names).await.unwrap();
    database::register(&mut tx, &names, &[5, 4]).await.unwrap();
    tx.commit().await.unwrap();
    assert!(dir.path().join(segments::name(previous)).exists());
    let limit = std::time::Duration::from_millis(20);
    assert!(store.await_owner_synced(&mut conn, limit).await.is_err());
    drop(commit);
    drop(store);
    let store = open();
    store.recover(&mut conn).await.unwrap();
    store.await_owner_synced(&mut conn, limit).await.unwrap();
    for (name, bytes) in [
        (&original, &[7; 8192][..]),
        (&retry, b"retry"),
        (&unrelated, b"unrelated"),
        (&last, b"last"),
    ] {
        assert_eq!(
            store
                .read(&store.locate(&mut conn, name).await.unwrap())
                .unwrap(),
            bytes
        );
    }
}

#[devkit::test]
async fn stale_catalog_must_not_truncate_a_committed_successor(db: devkit::pg::TestDatabase) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = Blobs::open_with_segment_bytes(dir.path(), std::num::NonZeroU64::MIN).unwrap();
    store.recover(&mut conn).await.unwrap();
    publish(&mut conn, &store, b"sealed").await;
    let base = store.read_owner().unwrap().unwrap().committed;
    publish(&mut conn, &store, b"acknowledged").await;
    drop(store);
    let path = dir.path().join(segments::name(base));
    let intact = std::fs::read(&path).unwrap();
    sqlx::query("DELETE FROM core.blob_segments WHERE segment=$1")
        .bind(segments::name(base))
        .execute(&mut conn)
        .await
        .unwrap();
    refused_without_change(&mut conn, dir.path()).await;
    assert_eq!(std::fs::read(path).unwrap(), intact);
}
