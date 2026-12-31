use super::*;

fn output(parent: &Event, content: u8, order: i64) -> Event {
    Event::build(
        &sinex_model::event_types::derived::TagApplied {
            tag: "synthetic".into(),
            record: format!("command.executed:{}", parent.id),
            event_type: "command.executed".into(),
            rules: vec![format!("synthetic-{content}")],
            at: parent.ts_orig.at,
        },
        "synthetic.orders",
        Origin::Derived {
            parents: vec![parent.id],
        },
        ReadingOrder(order),
        [content; 32],
        Class::Open,
    )
    .unwrap()
}

fn derived(parent: &Event, events: Vec<Event>, position: i64) -> Batch {
    Batch {
        run: RunId::new(),
        kind: BatchKind::Derived {
            derivation: "synthetic.orders".into(),
            scope: sinex_model::batch::DerivedScope::Position {
                inputs: vec![parent.id.0],
                position,
                after: None,
                read: Default::default(),
            },
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    }
}

async fn progress(conn: &mut PgConnection) -> (i64, i64) {
    (
        crate::derivations::position(conn, "synthetic.orders")
            .await
            .unwrap(),
        crate::derivations::reading_orders(conn, &["synthetic.orders".into()])
            .await
            .unwrap()["synthetic.orders"],
    )
}

#[devkit::test]
async fn superseded_parent_drops_only_its_output_and_preserves_surviving_class(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let old = keyed("synthetic.parent", 1, 1, 1);
    let mut kept = keyed("synthetic.parent", 2, 1, 1);
    kept.class = Class::Guarded;
    admit_one(&mut conn, &batch(vec![old.clone(), kept.clone()])).await;
    let survivor = output(&kept, 2, 11);
    let mut offered = derived(&old, vec![output(&old, 1, 10), survivor.clone()], 10);
    if let BatchKind::Derived {
        scope: DerivedScope::Position { inputs, .. },
        ..
    } = &mut offered.kind
    {
        inputs.push(kept.id.0);
    }
    admit_one(&mut conn, &batch(vec![keyed("synthetic.parent", 1, 2, 2)])).await;
    let result = admit_one(&mut conn, &offered).await;
    assert_eq!(result.superseded_input, 1);
    assert_eq!(result.admitted, 1);
    let class: String = sqlx::query_scalar("SELECT class FROM core.events WHERE id=$1")
        .bind(survivor.id.0)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(class, "guarded");
}

#[devkit::test]
async fn output_order_and_position_commit_and_roll_back_together(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let parent = keyed("synthetic.parent", 1, 1, 1);
    admit_one(&mut conn, &batch(vec![parent.clone()])).await;
    let first = output(&parent, 1, 7);
    admit_one(&mut conn, &derived(&parent, vec![first.clone()], 10)).await;
    assert_eq!(progress(&mut conn).await, (10, 7));
    let high = 1_i64 << 40;
    let mut tx = conn.begin().await.unwrap();
    tx.admit(
        &derived(&parent, vec![output(&parent, 2, high)], 20),
        &NoDerivations,
    )
    .await
    .unwrap();
    assert_eq!(progress(&mut tx).await, (20, high));
    tx.rollback().await.unwrap();
    assert_eq!(progress(&mut conn).await, (10, 7));
    // An offered repeat with a larger order is not a stored interpretation.
    let mut repeated = first;
    repeated.reading_order = ReadingOrder(high * 2);
    let result = admit_one(&mut conn, &derived(&parent, vec![repeated], 20)).await;
    assert_eq!(result.repeats, 1);
    assert_eq!(progress(&mut conn).await, (20, 7));
    // Neither the progress row nor the live head may jump ahead of work
    // that can still replace this derived output.
    let mut tx = conn.begin().await.unwrap();
    let changed = tx
        .admit(
            &derived(&parent, vec![output(&parent, 2, high)], 30),
            &NoDerivations,
        )
        .await
        .unwrap();
    assert_eq!(changed.replaced, 1);
    tx.rollback().await.unwrap();
    // A complete empty result archives the prior output, retaining its order.
    admit_one(&mut conn, &derived(&parent, vec![], 30)).await;
    assert_eq!(progress(&mut conn).await, (30, 7));
    admit_one(
        &mut conn,
        &derived(&parent, vec![output(&parent, 2, high)], 40),
    )
    .await;
    assert_eq!(progress(&mut conn).await, (40, high));
    drop(conn);
    let mut reopened = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    assert_eq!(progress(&mut reopened).await, (40, high));
}

#[devkit::test]
async fn writer_order_survives_suppression_retry_and_tombstone(db: devkit::pg::TestDatabase) {
    use sinex_model::lifecycle::Act;
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let offer = |name, value, order, assign| {
        producer_offer(name, keyed("synthetic", 1, value, order), assign)
    };
    let first = admit_one(&mut writer, &offer("first", 1, 10, false)).await;
    let repeat = offer("repeat", 1, 30, false);
    assert_eq!(admit_one(&mut writer, &repeat).await.repeats, 1);
    assert_eq!(
        admit_one(&mut writer, &offer("late", 2, 20, false))
            .await
            .older,
        1
    );
    let assigned = offer("unchanged", 1, 0, true);
    for _ in 0..2 {
        assert_eq!(admit_one(&mut writer, &assigned).await.repeats, 1);
    }
    for act in [Act::Archive, Act::Tombstone] {
        let result = crate::lifecycle::tests::move_events(
            &mut writer,
            act,
            first.admitted_ids.clone(),
            &NoDerivations,
        )
        .await;
        assert!(
            matches!(result, crate::lifecycle::Ended::Ok { .. }),
            "{result:?}"
        );
    }
    writer.close().await.unwrap();
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let next = admit_one(&mut writer, &offer("next", 2, 0, true)).await;
    let rows = crate::confirmed::rows(&mut writer, &[next.admitted_ids[0].0])
        .await
        .unwrap();
    assert_eq!(rows[0].reading_order, 32);
}

#[devkit::test]
async fn assignment_covers_a_second_key_with_archived_history(db: devkit::pg::TestDatabase) {
    use sinex_model::lifecycle::Act;
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let old = admit_one(
        &mut writer,
        &batch(vec![
            keyed("synthetic", 1, 1, 10),
            keyed("synthetic", 2, 1, 40),
        ]),
    )
    .await;
    let result = crate::lifecycle::tests::move_events(
        &mut writer,
        Act::Archive,
        old.admitted_ids,
        &NoDerivations,
    )
    .await;
    assert!(
        matches!(result, crate::lifecycle::Ended::Ok { .. }),
        "{result:?}"
    );
    for (name, key, expected) in [("first", 1, 11), ("second", 2, 41)] {
        let offer = producer_offer(name, keyed("synthetic", key, 2, 0), true);
        let next = admit_one(&mut writer, &offer).await;
        let rows = crate::confirmed::rows(&mut writer, &[next.admitted_ids[0].0])
            .await
            .unwrap();
        assert_eq!(rows[0].reading_order, expected, "{name}");
    }
}

#[devkit::test]
async fn explicit_then_assigned_covers_history_and_live_confirmations(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let offer = |name, key, content, order, assign| {
        producer_offer(name, keyed("synthetic", key, content, order), assign)
    };
    // Establish the source and kind on a different key.
    admit_one(&mut writer, &offer("other", 1, 1, 900, false)).await;
    let original = keyed("synthetic", 2, 1, 40);
    admit_one(&mut writer, &batch(vec![original.clone()])).await;
    let low = offer("low", 2, 2, 3, false);
    assert_eq!(admit_one(&mut writer, &low).await.older, 1);
    // A non-producer observation confirms the content without rewriting its event.
    assert_eq!(
        admit_one(&mut writer, &batch(vec![keyed("synthetic", 2, 1, 60)]))
            .await
            .repeats,
        1
    );
    let changed = offer("changed", 2, 2, 0, true);
    let result = admit_one(&mut writer, &changed).await;
    assert_eq!((result.replaced, result.older), (1, 0));
    assert_eq!(
        admit_one(&mut writer, &changed).await.admitted_ids,
        result.admitted_ids
    );
    let rows = crate::confirmed::rows(&mut writer, &[original.id.0, result.admitted_ids[0].0])
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.reading_order).collect::<Vec<_>>(),
        [40, 61]
    );
}
