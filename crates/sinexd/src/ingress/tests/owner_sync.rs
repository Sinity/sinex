use super::*;
use sinex_store::blobs::faults::HOLD_OWNER_SYNC;

/// A commit is in the database before its segment owner record is synced.
/// While that sync is held, a recorded query does not report the frame;
/// once it completes, the frame has one receipt and a freshly loaded store
/// reads back its original bytes.
#[devkit::test(multi_thread, timeout = "60s")]
async fn recorded_waits_for_the_owner_record_of_a_committed_frame(db: devkit::pg::TestDatabase) {
    let h = Arc::new(Harness::start(db).await);
    let original = b"synthetic line written while the owner sync is held\n";
    let (id, frame) = h.material_frame("held-owner-sync", original);
    HOLD_OWNER_SYNC.arm();
    // A failed assertion must not leave the writer held: the runtime could
    // not shut down.
    struct Release;
    impl Drop for Release {
        fn drop(&mut self) {
            HOLD_OWNER_SYNC.release();
        }
    }
    let _release = Release;
    let sending = tokio::spawn({
        let h = h.clone();
        async move { h.send("kitty", &frame).await }
    });
    tokio::task::spawn_blocking(|| HOLD_OWNER_SYNC.wait_held())
        .await
        .unwrap();
    assert_eq!(
        h.count("SELECT count(*) FROM core.ingress_frames WHERE frame = 'held-owner-sync'")
            .await,
        1,
        "the frame's commit is in the database while its owner sync is held"
    );
    let early = tokio::time::timeout(
        Duration::from_secs(3),
        h.recorded("kitty", &["held-owner-sync"]),
    )
    .await;
    if let Ok(acknowledgments) = early {
        assert!(
            acknowledgments.is_empty(),
            "recorded reported {acknowledgments:?} before the owner record was synced"
        );
    }

    HOLD_OWNER_SYNC.release();
    let ack = sending.await.unwrap();
    assert_eq!(ack.refusal(), None);
    assert_eq!(material(&ack), Some(id));
    assert_eq!(h.recorded("kitty", &["held-owner-sync"]).await, vec![ack]);
    assert_eq!(
        h.count("SELECT count(*) FROM raw.materials").await,
        1,
        "one stable receipt"
    );

    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let blob: String = sqlx::query_scalar("SELECT blob FROM raw.materials WHERE id = $1")
        .bind(id.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let reopened = Blobs::open(&h.store_dir).unwrap();
    reopened.load(&mut conn).await.unwrap();
    let located = reopened.locate(&mut conn, &blob).await.unwrap();
    assert_eq!(reopened.read(&located).unwrap(), original);
}
