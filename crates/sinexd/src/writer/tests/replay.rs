use super::*;

fn sequence(batches: Vec<Batch>) -> ReplaySequence {
    ReplaySequence {
        operation: OperationId::new(),
        actor: "test".into(),
        root: uuid::Uuid::now_v7(),
        mode: ReplayMode::Apply,
        batches: crate::replay::prepared::Batches::ready(batches),
        check: Arc::new(|| Ok(())),
    }
}

#[devkit::test]
async fn disconnected_queued_replay_never_admits_its_prepared_events(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = <PgConnection as Connection>::connect(&url).await.unwrap();
    let [offered] = batches(&mut connection, ["disconnected-replay"]).await;
    let (handle, mut queues) = channels();
    let replay_handle = handle.clone();
    let request = sequence(vec![offered]);
    sinex_store::replay::begin(
        &mut connection,
        request.operation,
        &request.actor,
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let replaying = tokio::spawn(async move { replay_handle.replay(request).await });
    // Receive the queued job before disconnecting its caller. Put that
    // same job back, then run the real writer after cancellation is certain.
    let job = queues.derived.recv().await.unwrap();
    replaying.abort();
    assert!(replaying.await.unwrap_err().is_cancelled());
    handle.derived.send(job).await.unwrap();
    let writer = tokio::spawn(run(
        url.clone(),
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    drop(handle);
    writer.await.unwrap().unwrap();
    let mut connection = <PgConnection as Connection>::connect(&url).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.events")
            .fetch_one(&mut connection)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.replayed_sequences")
            .fetch_one(&mut connection)
            .await
            .unwrap(),
        0
    );
}

#[devkit::test]
async fn a_later_prepared_batch_refusal_rolls_back_the_entire_replay_range(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut connection = <PgConnection as Connection>::connect(&url).await.unwrap();
    let [early, mut refused, live] = batches(
        &mut connection,
        ["prepared-before-refusal", "refused", "live-after-refusal"],
    )
    .await;
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    if let RecordOutcome::Events { events, .. } = &mut refused.records[0] {
        events[0].payload["command"] = serde_json::json!("nul\u{0}");
    }
    let request = sequence(vec![early, refused]);
    let operation = request.operation;
    handle
        .record_replay(
            operation,
            request.actor.clone(),
            serde_json::json!({}),
            vec![],
        )
        .await
        .unwrap();
    assert!(matches!(
        handle.replay(request).await,
        Err(WriteError::InvalidData(code)) if code == "22P05"
    ));
    let mut connection = <PgConnection as Connection>::connect(&url).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.events")
            .fetch_one(&mut connection)
            .await
            .unwrap(),
        0,
        "an earlier prepared batch cannot survive a later refusal"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM core.replayed_sequences WHERE operation_id=$1"
        )
        .bind(operation.0)
        .fetch_one(&mut connection)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        handle.submit(Priority::Live, live).await.unwrap().admitted,
        1
    );
    drop(handle);
    writer.await.unwrap().unwrap();
}
