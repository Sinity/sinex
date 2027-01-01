use super::*;
use crate::Blobs;
use sqlx::Connection;

async fn stored(conn: &mut PgConnection, blobs: &Blobs, bytes: &[u8]) -> String {
    let name = blobs.put(bytes).unwrap();
    let mut tx = conn.begin().await.unwrap();
    let extent_commit = blobs
        .commit_extents(&mut tx, std::slice::from_ref(&name))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    blobs.acknowledge(extent_commit).unwrap();
    name
}

#[devkit::test]
async fn two_holds_protect_a_prefix_across_restart_until_last_release(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    blobs.load(&mut conn).await.unwrap();
    let bytes = b"independent original bytes, including the deleting extent";
    let name = stored(&mut conn, &blobs, bytes).await;
    let original = std::fs::read(dir.path().join("segments/current.hb")).unwrap();
    let one = OperationId::new();
    let two = OperationId::new();
    let (first, created) = hold(&mut conn, one, "test").await.unwrap();
    assert!(created);
    hold(&mut conn, two, "test").await.unwrap();
    assert_eq!(
        hold(&mut conn, one, "test").await.unwrap(),
        (first.clone(), false)
    );
    assert!(hold(&mut conn, one, "forged").await.is_err());
    sqlx::query!(
        "UPDATE core.blob_extents SET deleting=true WHERE hash=$1",
        name
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(
        crate::blobs::finish_deleting_extents(&mut conn, &blobs)
            .await
            .unwrap()
            .punched
            .is_empty()
    );
    drop(blobs);
    let reopened = Blobs::open(dir.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(
        std::fs::read(dir.path().join("segments/current.hb")).unwrap(),
        original
    );
    release(&mut conn, one, OperationId::new(), "test")
        .await
        .unwrap();
    assert!(
        crate::blobs::finish_deleting_extents(&mut conn, &reopened)
            .await
            .unwrap()
            .punched
            .is_empty()
    );
    release(&mut conn, two, OperationId::new(), "test")
        .await
        .unwrap();
    assert_eq!(
        crate::blobs::finish_deleting_extents(&mut conn, &reopened)
            .await
            .unwrap()
            .punched,
        [name]
    );
    assert_ne!(
        std::fs::read(dir.path().join("segments/current.hb")).unwrap(),
        original
    );
    assert!(list(&mut conn, None, 10).await.unwrap().is_empty());
    assert!(
        get(&mut conn, one)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_some()
    );
}

#[devkit::test]
async fn legacy_orphan_discovery_runs_once_and_a_restored_hold_defers_the_punch(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let owner = dir.path().join("segments/current.owner");
    let blobs = Blobs::open(dir.path()).unwrap();
    blobs.recover(&mut conn).await.unwrap();
    let name = stored(&mut conn, &blobs, b"old orphan under an exported prefix").await;
    let id = OperationId::new();
    hold(&mut conn, id, "test").await.unwrap();
    let segment = dir.path().join("segments/current.hb");
    let before = std::fs::read(&segment).unwrap();
    drop(blobs);
    // An older writer replaces the owner with just the database and end.
    let old = std::fs::read_to_string(&owner).unwrap();
    assert!(old.ends_with("citations 1\n"));
    std::fs::write(&owner, old.trim_end_matches("citations 1\n")).unwrap();
    let reopened = Blobs::open(dir.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(std::fs::read(&segment).unwrap(), before);
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT deleting FROM core.blob_extents WHERE hash=$1")
            .bind(&name)
            .fetch_one(&mut conn)
            .await
            .unwrap()
    );
    assert_eq!(std::fs::read_to_string(&owner).unwrap(), old);
    drop(reopened);
    // A restore carries the dump and segment prefix, not this writer's owner.
    std::fs::remove_file(&owner).unwrap();
    let restored = Blobs::open(dir.path()).unwrap();
    restored.recover(&mut conn).await.unwrap();
    assert_eq!(std::fs::read(&segment).unwrap(), before);
    release(&mut conn, id, OperationId::new(), "test")
        .await
        .unwrap();
    assert_eq!(
        crate::blobs::finish_deleting_extents(&mut conn, &restored)
            .await
            .unwrap()
            .punched,
        [name]
    );
    assert!(std::fs::read(&segment).unwrap().iter().all(|&b| b == 0));
}

#[devkit::test]
async fn a_prefix_hold_defers_orphan_cleanup_but_not_newer_appends(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    blobs.load(&mut conn).await.unwrap();
    let old = stored(&mut conn, &blobs, b"old protected orphan").await;
    let id = OperationId::new();
    hold(&mut conn, id, "test").await.unwrap();
    let before = std::fs::read(dir.path().join("segments/current.hb")).unwrap();
    let new = stored(&mut conn, &blobs, b"new unprotected orphan").await;
    let removed = crate::blobs::delete_unreferenced_extents(&mut conn, &blobs)
        .await
        .unwrap();
    assert_eq!(removed, vec![new]);
    assert_eq!(
        &std::fs::read(dir.path().join("segments/current.hb")).unwrap()[..before.len()],
        before
    );
    release(&mut conn, id, OperationId::new(), "test")
        .await
        .unwrap();
    assert_eq!(
        crate::blobs::finish_deleting_extents(&mut conn, &blobs)
            .await
            .unwrap()
            .punched,
        [old]
    );
}

#[devkit::test]
async fn a_lost_exporter_cannot_be_replaced_by_reusing_its_hold(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let (hold, _) = hold(&mut conn, OperationId::new(), "test").await.unwrap();
    let snapshot = Snapshot::export(
        PgConnection::connect(&url).await.unwrap(),
        hold.clone(),
        url.clone(),
    )
    .await
    .unwrap();
    let exported = snapshot.exported.clone();
    snapshot.close().await.unwrap();
    let mut importer = PgConnection::connect(&url).await.unwrap();
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut importer)
        .await
        .unwrap();
    assert!(
        sqlx::query(&format!(
            "SET TRANSACTION SNAPSHOT '{}'",
            exported.replace('\'', "''")
        ))
        .execute(&mut importer)
        .await
        .is_err()
    );
    assert!(
        get(&mut conn, hold.id)
            .await
            .unwrap()
            .unwrap()
            .released_at
            .is_none()
    );
    // A later writer boundary makes a fresh snapshot under the old hold invalid,
    // even though its stored row and protected extents remain present.
    super::hold(&mut conn, OperationId::new(), "test")
        .await
        .unwrap();
    assert!(
        Snapshot::export(PgConnection::connect(&url).await.unwrap(), hold, url)
            .await
            .is_err()
    );
}

#[devkit::test]
async fn release_is_an_attributed_committed_operation_and_an_identical_retry(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let (hold, _) = hold(&mut conn, OperationId::new(), "holder").await.unwrap();
    let release_id = OperationId::new();
    let released = release(&mut conn, hold.id, release_id, "releaser")
        .await
        .unwrap();
    assert!(released.released_at.is_some());
    let actual: (String, String, i64, i64, String) = sqlx::query_as(
        "SELECT kind,actor,start_seq,end_seq,result FROM core.operations WHERE id=$1",
    )
    .bind(release_id.0)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(actual.0, "backup_release");
    assert_eq!(actual.1, "releaser");
    assert!(actual.2 > hold.commit_position);
    assert_eq!(actual.2, actual.3);
    assert_eq!(actual.4, "ok");
    assert_eq!(
        release(&mut conn, hold.id, OperationId::new(), "retry")
            .await
            .unwrap(),
        released
    );
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.operations WHERE kind='backup_release'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(count, 1);
}

#[devkit::test]
async fn a_copy_is_refused_for_damage_in_any_live_extent(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open_with_segment_bytes(dir.path(), std::num::NonZeroU64::MIN).unwrap();
    blobs.load(&mut conn).await.unwrap();
    let mut names = Vec::new();
    for n in 0..7 {
        names.push(
            stored(
                &mut conn,
                &blobs,
                format!("synthetic extent {n}").as_bytes(),
            )
            .await,
        );
    }
    let id = OperationId::new();
    hold(&mut conn, id, "test").await.unwrap();
    assert_eq!(segments(&mut conn, id).await.unwrap().len(), names.len());
    // One batch, several with a partial last one, and an exact multiple.
    for batch in [1, 3, 7, 100] {
        validate_batches(&mut conn, id, dir.path(), batch)
            .await
            .unwrap();
    }
    for name in &names {
        let descriptor: Vec<u8> =
            sqlx::query_scalar("SELECT descriptor FROM core.blob_extents WHERE hash=$1")
                .bind(name)
                .fetch_one(&mut conn)
                .await
                .unwrap();
        let extent = hashed_blobs::Extent::decode(&descriptor).unwrap();
        let path = dir.path().join(&extent.segment);
        let intact = std::fs::read(&path).unwrap();
        let mut damaged = intact.clone();
        damaged[usize::try_from(extent.offset).unwrap() + 5] ^= 1;
        std::fs::write(&path, &damaged).unwrap();
        for batch in [3, 100] {
            assert!(
                validate_batches(&mut conn, id, dir.path(), batch)
                    .await
                    .is_err(),
                "{name} in batches of {batch}"
            );
        }
        // Bytes being deleted may already be gone, so they are not checked.
        sqlx::query("UPDATE core.blob_extents SET deleting=true WHERE hash=$1")
            .bind(name)
            .execute(&mut conn)
            .await
            .unwrap();
        validate_batches(&mut conn, id, dir.path(), 3)
            .await
            .unwrap();
        std::fs::write(&path, intact).unwrap();
        sqlx::query("UPDATE core.blob_extents SET deleting=false WHERE hash=$1")
            .bind(name)
            .execute(&mut conn)
            .await
            .unwrap();
    }
}
