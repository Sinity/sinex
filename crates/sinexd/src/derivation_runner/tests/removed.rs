use super::*;

#[devkit::test]
async fn outputs_of_removed_derivations_are_archived_once_through_the_lifecycle(
    db: devkit::pg::TestDatabase,
) {
    let w = World::new(db).await;
    // A reading the removed clipboard fusion wrote while an earlier build
    // registered it, and a reading no removed producer wrote.
    let mut singleton = zsh("copied text", 10, 1);
    singleton.source = "clipboard.fusion".into();
    let kept = zsh("make", 20, 2);
    let (singleton_id, kept_id) = (singleton.id, kept.id);
    w.admit(vec![singleton, kept]).await;
    {
        let mut conn = PgConnection::connect(&w.url).await.unwrap();
        sqlx::query(
            "INSERT INTO registry.derivations (name, kind, version, inputs, outputs)
             VALUES ('clipboard.fusion', 'keyed', 1, '{clipboard.copied}', '{clipboard.fused}')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        // Work and progress the earlier build left for it.
        for statement in [
            "INSERT INTO derivation.dirty (derivation, key, first_dirty_seq, last_dirty_seq) VALUES ('clipboard.fusion', '\"k\"', 1, 1)",
            "INSERT INTO derivation.inputs (derivation, key_hash, event_id) VALUES ('clipboard.fusion', gen_random_uuid(), gen_random_uuid())",
            "WITH r AS (INSERT INTO core.runs (id, name, host) VALUES (gen_random_uuid(), 'earlier', 'h') RETURNING id) INSERT INTO derivation.refusals (derivation, input, input_seq, reason, run_id) SELECT 'clipboard.fusion', '{\"key\": \"k\"}', 1, 'r', id FROM r",
            "INSERT INTO core.consumer_positions (consumer, commit_seq) VALUES ('derivation/clipboard.fusion', 1)",
            "INSERT INTO derivation.waiting (derivation, key) VALUES ('clipboard.fusion', '\"w\"')",
            "INSERT INTO derivation.comparisons (derivation, version, keys, unchanged, added, changed, removed, examples) VALUES ('clipboard.fusion', 1, 1, 1, 0, 0, 0, '[]')",
        ] {
            sqlx::query(statement).execute(&mut conn).await.unwrap();
        }
    }
    for table in [
        "derivation.dirty",
        "derivation.waiting",
        "derivation.comparisons",
    ] {
        assert_eq!(
            w.count(&format!(
                "SELECT count(*) FROM {table} WHERE derivation = 'clipboard.fusion'"
            ))
            .await,
            1,
            "{table} holds the removed derivation's row before the start"
        );
    }
    let _runner = w.runner().await;
    let archived = |id: sinex_model::EventId| {
        format!(
            "SELECT count(*) FROM audit.archived a JOIN core.operations o ON o.id = a.operation_id
             WHERE a.event_id = '{}' AND o.kind = 'archive' AND o.actor = 'sinex' AND o.result = 'ok'",
            id.0
        )
    };
    assert_eq!(
        w.count(&archived(singleton_id)).await,
        1,
        "archived, not deleted"
    );
    assert_eq!(
        w.count(&format!(
            "SELECT count(*) FROM core.events WHERE id = '{}'",
            singleton_id.0
        ))
        .await,
        1
    );
    assert_eq!(w.count(&archived(kept_id)).await, 0);
    // The removed producer's registration ends, so a later start records no
    // operation.
    let registered = "SELECT count(*) FROM registry.derivations WHERE name = 'clipboard.fusion'";
    assert_eq!(w.count(registered).await, 0);
    for table in [
        "derivation.dirty",
        "derivation.waiting",
        "derivation.comparisons",
        "derivation.inputs",
        "derivation.refusals",
    ] {
        assert_eq!(
            w.count(&format!(
                "SELECT count(*) FROM {table} WHERE derivation = 'clipboard.fusion'"
            ))
            .await,
            0,
            "{table} keeps nothing of a forgotten derivation"
        );
    }
    assert_eq!(
        w.count("SELECT count(*) FROM core.consumer_positions WHERE consumer = 'derivation/clipboard.fusion'")
            .await,
        0
    );
    let operations = "SELECT count(*) FROM core.operations WHERE actor = 'sinex'";
    assert_eq!(w.count(operations).await, 1);
    let _again = w.runner().await;
    assert_eq!(w.count(operations).await, 1);
    // The archive is a recorded operation: undo brings the record back.
    let operation: uuid::Uuid = {
        let mut conn = PgConnection::connect(&w.url).await.unwrap();
        sqlx::query_scalar("SELECT id FROM core.operations WHERE actor = 'sinex'")
            .fetch_one(&mut conn)
            .await
            .unwrap()
    };
    let mut read = PgConnection::connect(&w.url).await.unwrap();
    let answer = crate::lifecycle::run(
        &mut read,
        &w.handle,
        Act::Undo,
        "agent:test",
        Scope::Operation {
            operation: sinex_model::OperationId(operation),
        },
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(answer, crate::lifecycle::Answer::Done(_)),
        "{answer:?}"
    );
    assert_eq!(
        w.count(&format!(
            "SELECT count(*) FROM audit.archived WHERE event_id = '{}'",
            singleton_id.0
        ))
        .await,
        0
    );
    // An undo stands: the next start does not archive the reading again.
    let _after_undo = w.runner().await;
    assert_eq!(w.count(&archived(singleton_id)).await, 0);
    assert_eq!(w.count(operations).await, 1, "no second archive");
}
