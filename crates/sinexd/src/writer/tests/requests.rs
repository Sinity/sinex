use super::*;

#[devkit::test]
async fn request_retry_after_restart_returns_committed_identity_without_second_effect(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let arguments =
        serde_json::json!({"selection":"events", "steps":[{"verb":"save","name":"fixture"}]});
    let mut receipt = None;
    let mut operation = None;
    for attempt in 0..2 {
        let mut connection = sqlx::PgConnection::connect(&url).await.unwrap();
        let [offered] = batches(
            &mut connection,
            [if attempt == 0 {
                "first"
            } else {
                "must not commit"
            }],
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
        let accepted = handle
            .begin_request(
                "agent".into(),
                "lost-reply".into(),
                "agent".into(),
                arguments.clone(),
            )
            .await
            .unwrap();
        if let Some(operation) = operation {
            assert_eq!(accepted.operation, operation);
        }
        operation = Some(accepted.operation);
        let response = Arc::new(|outcome: &Outcome| {
            Ok(serde_json::json!({"events":outcome.admitted_ids, "commit":outcome.commit_seq}))
        });
        let done = handle
            .submit_request(
                Priority::Live,
                Some(offered),
                RequestStep {
                    request: StepRequest::Accepted(accepted.operation),
                    index: 0,
                    response,
                },
                Arc::new(|| Ok(())),
                None,
            )
            .await
            .unwrap();
        if let Some(receipt) = &receipt {
            assert_eq!(&done.reply, receipt);
        }
        receipt = Some(done.reply);
        assert_eq!(done.outcome.admitted, 1);
        drop(handle);
        writer.await.unwrap().unwrap();
    }
    let mut conn = sqlx::PgConnection::connect(&url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[devkit::test]
async fn failed_request_response_rolls_back_effect_and_receipt(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut connection = sqlx::PgConnection::connect(&url).await.unwrap();
    let [offered] = batches(&mut connection, ["rollback"]).await;
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        claim(connection).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    let accepted = handle
        .begin_request(
            "agent".into(),
            "rollback".into(),
            "agent".into(),
            serde_json::json!({}),
        )
        .await
        .unwrap();
    let result = handle
        .submit_request(
            Priority::Live,
            Some(offered),
            RequestStep {
                request: StepRequest::Accepted(accepted.operation),
                index: 0,
                response: Arc::new(|_| Err(Error::internal("response could not be constructed"))),
            },
            Arc::new(|| Ok(())),
            None,
        )
        .await;
    assert!(matches!(result, Err(WriteError::Internal(_))));
    drop(handle);
    writer.await.unwrap().unwrap();
    let mut conn = sqlx::PgConnection::connect(&url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert!(
        sinex_store::requests::step(&mut conn, accepted.operation, 0)
            .await
            .unwrap()
            .is_none()
    );
}

#[devkit::test]
async fn requests_planned_at_one_position_commit_only_the_winning_step(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::planned_read::{PlannedRead, Test};
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let [a, b] = batches(&mut conn, ["first", "second"]).await;
    let mut read = PlannedRead::new(sinex_store::query::current_seq(&mut conn).await.unwrap());
    read.read(
        "command.imported",
        &["hostname"],
        &["h".into()],
        Test::Equals,
    );
    let check = unchanged_since(
        read,
        ReadScope::All {
            conflict: "hostname changed",
        },
    );
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        claim(conn).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    let begin = |id: &str| {
        handle.begin_request(
            "agent".into(),
            id.into(),
            "agent".into(),
            serde_json::json!({}),
        )
    };
    let left = begin("first").await.unwrap().operation;
    let right = begin("second").await.unwrap().operation;
    let send = |operation, batch| {
        handle.submit_request(
            Priority::Live,
            batch,
            RequestStep {
                request: StepRequest::Accepted(operation),
                index: 0,
                response: Arc::new(|outcome| Ok(serde_json::json!(outcome.admitted_ids))),
            },
            Arc::new(|| Ok(())),
            Some(check.clone()),
        )
    };
    let (one, two) = tokio::join!(send(left, Some(a)), send(right, Some(b)));
    let (won, lost, committed) = match (one, two) {
        (Ok(done), Err(WriteError::Stale(reason))) if reason == "hostname changed" => {
            (left, right, done)
        }
        (Err(WriteError::Stale(reason)), Ok(done)) if reason == "hostname changed" => {
            (right, left, done)
        }
        _ => panic!("exactly one request must commit and the other must conflict"),
    };
    // A reply-only write is subject to the same plan. A committed retry,
    // however, must return its original result even after the plan is stale.
    assert!(matches!(send(lost, None).await, Err(WriteError::Stale(_))));
    assert_eq!(send(won, None).await.unwrap().reply, committed.reply);
    drop(handle);
    writer.await.unwrap().unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    assert!(
        sinex_store::requests::step(&mut conn, lost, 0)
            .await
            .unwrap()
            .is_none()
    );
    let events: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM core.events")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(committed.reply, serde_json::json!(events));
}

#[devkit::test]
async fn revocation_during_receipt_write_rolls_back_events_and_retry_succeeds(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let [batch] = batches(&mut conn, ["late-receipt"]).await;
    let (handle, queues) = channels();
    let writer = tokio::spawn(run(
        url.clone(),
        AdmissionContext::connect(&url).await.unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        None,
    ));
    let accepted = handle
        .begin_request(
            "agent".into(),
            "receipt".into(),
            "agent".into(),
            serde_json::json!({}),
        )
        .await
        .unwrap();
    let send = |check| {
        handle.submit_request(
            Priority::Live,
            Some(batch.clone()),
            RequestStep {
                request: StepRequest::Accepted(accepted.operation),
                index: 0,
                response: Arc::new(|_| Ok(serde_json::json!({"saved":true}))),
            },
            check,
            None,
        )
    };
    let unlock = crate::material_access::sealing::Unlock::new(
        sinex_sealing::Identity::generate(),
        Duration::from_secs(60),
    )
    .unwrap();
    let checked = unlock.clone();
    let outcome = interrupt_write(
        &mut conn,
        "LOCK TABLE core.operations IN SHARE MODE",
        send(Arc::new(move || checked.check())),
        || unlock.revoke(),
    )
    .await;
    assert!(matches!(outcome, Err(WriteError::Refused(_))));
    assert!(
        sinex_store::requests::step(&mut conn, accepted.operation, 0)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.events")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        0
    );
    assert_eq!(send(Arc::new(|| Ok(()))).await.unwrap().outcome.admitted, 1);
    assert!(
        sinex_store::requests::step(&mut conn, accepted.operation, 0)
            .await
            .unwrap()
            .is_some()
    );
    drop(handle);
    writer.await.unwrap().unwrap();
}
