use super::*;

fn keys() -> Vec<String> {
    let digest = "a7".repeat(32);
    vec![
        digest.clone(),
        format!("hash:{digest}"),
        format!("sealed:{digest}"),
        digest.to_uppercase(),
        format!("{digest}\n"),
        format!("hash:{digest}\r\n"),
        format!("hash:{}", digest.to_uppercase()),
        String::new(),
        "zażółć 🦀".into(),
        "03a7".into(),
    ]
}

#[devkit::test]
async fn every_key_form_keeps_its_identity_and_public_spelling(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let keys = keys();
    let events: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| {
            let mut event = keyed("s", i as u8, 1, 1);
            event.equivalence_key = Some(sinex_model::EquivalenceKey(key.clone()));
            event
        })
        .collect();
    assert_eq!(
        admit_one(&mut conn, &batch(events.clone())).await.admitted,
        keys.len()
    );
    let encoded: Vec<(String,Vec<u8>)> = sqlx::query_as("SELECT core.decode_equivalence_key(equivalence_key),equivalence_key FROM core.live_equivalence ORDER BY equivalence_key")
        .fetch_all(&mut conn).await.unwrap();
    assert_eq!(encoded.len(), keys.len());
    for (key, bytes) in &encoded {
        assert!(keys.contains(key));
        if bytes[0] < 3 {
            assert_eq!(bytes.len(), 33);
        }
    }
    for event in &events {
        let reference = sinex_query::Reference::Key {
            source: "s".into(),
            event_type: event.event_type.clone(),
            key: event.equivalence_key.as_ref().unwrap().0.clone(),
        };
        // Resolve through the public query path as well as classification.
        let shown = crate::query::show(&mut conn, &reference).await.unwrap();
        assert!(shown.to_string().contains(&event.id.to_string()));
    }
    assert_eq!(
        admit_one(&mut conn, &batch(events)).await.repeats,
        keys.len()
    );
}

#[devkit::test]
async fn keyed_and_location_readings_stay_separate_when_the_text_matches(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut located = keyed("s", 1, 1, 1);
    located.equivalence_key = None;
    let Origin::Record {
        location,
        output_index,
    } = located.origin
    else {
        unreachable!()
    };
    let mut keyed = keyed("s", 2, 2, 2);
    keyed.equivalence_key = Some(sinex_model::EquivalenceKey(format!(
        "{}:{}:{}",
        location.material.0, location.record_offset, output_index
    )));
    let b = batch(vec![located.clone(), keyed.clone()]);
    let outcome = admit_one(&mut conn, &b).await;
    assert_eq!((outcome.admitted, outcome.superseded), (2, 0));
    let before = crate::query::current_seq(&mut conn).await.unwrap();
    let outcome = admit_one(&mut conn, &b).await;
    assert_eq!(
        (outcome.admitted, outcome.repeats, outcome.commit_seq),
        (0, 2, None)
    );
    assert_eq!(crate::query::current_seq(&mut conn).await.unwrap(), before);
    let stage: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_temp.admission_stage")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(stage, 0);
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![located.id],
        &NoDerivations,
    )
    .await;
    // Archiving the location's reading leaves the keyed reading live, and a
    // new reading of the archived record is admitted live.
    let mut read_again = located.clone();
    read_again.id = EventId::new();
    let outcome = admit_one(&mut conn, &batch(vec![read_again.clone(), keyed.clone()])).await;
    assert_eq!((outcome.admitted, outcome.repeats), (1, 1));
    let live: Vec<Uuid> = sqlx::query_scalar("SELECT event_id FROM core.live_locations")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(live, [read_again.id.0]);
}

fn cast(sequence: u64, order: i64) -> Event {
    Event::build(
        &sinex_model::event_types::machine::TerminalOutput {
            host: None,
            recording: "same-cast".into(),
            session: "s".into(),
            sequence,
            code: "o".into(),
            time: "1".into(),
            started_at: None,
            elapsed_ns: None,
            data_json: "null".into(),
        },
        "test.cast",
        keyed("s", 1, 1, 1).origin,
        ReadingOrder(order),
        [7; 32],
        Class::Open,
    )
    .unwrap()
}

#[devkit::test]
async fn cast_heads_survive_retries_archive_and_restore_across_layouts(
    db: devkit::pg::TestDatabase,
) {
    check_heads(db, cast).await;
}

#[devkit::test]
async fn pointer_heads_survive_retries_archive_and_restore_across_layouts(
    db: devkit::pg::TestDatabase,
) {
    check_heads(db, |position, order| {
        Event::build(
            &sinex_model::event_types::input::PointerMoved {
                session: "test-session".into(),
                logged_at: Timestamp::from_unix_secs(1_700_000_000).unwrap(),
                axis: "REL_X".into(),
                value: 1,
                absolute: false,
                n: u32::try_from(position).unwrap_or(u32::MAX),
                extra: Default::default(),
            },
            "test.pointer",
            keyed("s", 1, 1, 1).origin,
            ReadingOrder(order),
            [7; 32],
            Class::Guarded,
        )
        .unwrap()
    })
    .await;
}

fn journal(position: u64, order: i64) -> Event {
    let entry: sinex_model::event_types::machine::JournalEntry = serde_json::from_value(json!({
        "cursor":format!("s=0123456789abcdef0123456789abcdef;i={position:x};b=other;t=123"),
        "message":"fixture"
    }))
    .unwrap();
    Event::build(
        &entry,
        "machine.journald",
        keyed("s", 1, 1, 1).origin,
        ReadingOrder(order),
        [7; 32],
        Class::Guarded,
    )
    .unwrap()
}

#[devkit::test]
async fn journal_heads_survive_retries_archive_and_restore_across_layouts(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let unchanged: bool = sqlx::query_scalar(
        "SELECT bool_and(core.live_keys('journal.entry', repeat('ab',32), body)
                           = ARRAY[core.encode_equivalence_key(repeat('ab',32))])
         FROM unnest($1::jsonb[]) body",
    )
    .bind(vec![
        json!({}),
        json!({"cursor":"opaque"}),
        json!({"cursor":"s=0123456789abcdef0123456789abcdef;i=x;"}),
    ])
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(unchanged);
    conn.close().await.unwrap();
    check_heads(db, journal).await;
}

async fn check_heads(db: devkit::pg::TestDatabase, reading: fn(u64, i64) -> Event) {
    use crate::lifecycle::{self, tests::move_events};
    use sinex_model::lifecycle::Act;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let first = reading(1, 10);
    let id = first.id;
    let key = first.equivalence_key.clone().unwrap().0;
    // Two positions in one bucket still name different readings.
    let other = reading(2, 11);
    assert_eq!(
        admit_one(&mut conn, &batch(vec![first, other, reading(u64::MAX, 1)]))
            .await
            .admitted,
        3
    );
    let duplicated: i64 =
        sqlx::query_scalar("SELECT count(record_hash) FROM core.live_equivalence")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(duplicated, 0);
    let keys: Vec<(Vec<u8>, String)> = sqlx::query_as(
        "SELECT equivalence_key, core.decode_equivalence_key(equivalence_key)
         FROM core.live_equivalence ORDER BY reading_order DESC",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(keys.len(), 3);
    assert_eq!(keys[0].0[0], 4);
    assert_eq!(keys[0].0[..5], keys[1].0[..5]);
    assert!(keys[..2].iter().any(|k| k.1 == key));
    assert_eq!(
        admit_one(&mut conn, &batch(vec![reading(1, 12)]))
            .await
            .repeats,
        1
    );
    let mut next = reading(1, 0);
    let offer = producer_offer("assigned", next.clone(), true);
    orders::assign(&mut conn, &offer, std::slice::from_mut(&mut next))
        .await
        .unwrap();
    assert_eq!(next.reading_order, ReadingOrder(13));
    // Stand in for a live reading from the previous release.
    sqlx::query("UPDATE core.live_equivalence SET equivalence_key=core.encode_equivalence_key($1) WHERE event_id=$2")
        .bind(&key).bind(id.0).execute(&mut conn).await.unwrap();
    assert_eq!(
        admit_one(&mut conn, &batch(vec![reading(1, 15)]))
            .await
            .repeats,
        1
    );
    for act in [Act::Archive, Act::Restore] {
        let ended = move_events(&mut conn, act, vec![id], &NoDerivations).await;
        assert!(matches!(ended, lifecycle::Ended::Ok { .. }), "{ended:?}");
    }
    assert_eq!(
        admit_one(&mut conn, &batch(vec![reading(1, 16)]))
            .await
            .repeats,
        1
    );
    let head: (i32, String, i64) = sqlx::query_as(
        "SELECT get_byte(equivalence_key,0),core.decode_equivalence_key(equivalence_key),reading_order
         FROM core.live_equivalence WHERE event_id=$1"
    ).bind(id.0).fetch_one(&mut conn).await.unwrap();
    assert_eq!(head, (4, key, 16));
    let sealed = format!("sealed:{}", "ab".repeat(32));
    let unchanged: bool = sqlx::query_scalar(
        "SELECT core.live_keys($3,$1,$2) = ARRAY[core.encode_equivalence_key($1)]",
    )
    .bind(sealed)
    .bind(reading(1, 1).payload)
    .bind(reading(1, 1).event_type)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(unchanged);
}

#[devkit::test]
async fn a_new_cast_winner_blocks_restoring_an_old_head(db: devkit::pg::TestDatabase) {
    use crate::lifecycle::{self, tests::move_events};
    use sinex_model::lifecycle::Act;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let original = cast(4, 1);
    let id = original.id;
    admit_one(&mut conn, &batch(vec![original])).await;
    assert!(matches!(
        move_events(&mut conn, Act::Archive, vec![id], &NoDerivations).await,
        lifecycle::Ended::Ok { .. }
    ));
    let winner = cast(4, 2);
    let current = winner.id;
    assert_eq!(admit_one(&mut conn, &batch(vec![winner])).await.admitted, 1);
    assert!(matches!(
        move_events(&mut conn, Act::Restore, vec![id], &NoDerivations).await,
        lifecycle::Ended::Refused(_)
    ));
    let live: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT event_id FROM core.live_equivalence")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(live, [current.0]);
}

#[devkit::test]
async fn sparse_heads_compare_only_when_needed_on_compressed_history(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let history: Vec<_> = (0..4096).map(|k| journal(k, 10)).collect();
    let id = history[0].id.0;
    assert_eq!(admit_one(&mut conn, &batch(history)).await.admitted, 4096);
    let compressed: i64 =
        sqlx::query_scalar("SELECT count(compress_chunk(c)) FROM show_chunks('core.events') c")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(compressed > 0);
    sqlx::query("SET timescaledb.max_tuples_decompressed_per_dml_transaction=1")
        .execute(&mut *conn)
        .await
        .unwrap();
    let repeats: Vec<_> = (0..256).map(|n| journal(n, 10)).collect();
    let mut tx = conn.begin().await.unwrap();
    let classified =
        classify::stage_and_classify(&mut tx, &repeats, &[], false, &mut Outcome::default())
            .await
            .unwrap();
    assert_eq!(classified.resolved[0], Some(id));
    assert!(classified.confirmed.is_empty());
    // Make any history access fail inside this transaction. Retrying an
    // immutable record at the same order must need only its head.
    sqlx::query(
        "CREATE OR REPLACE FUNCTION core.head_hashes(ids uuid[])
         RETURNS TABLE(id uuid, source text, event_type text, record_hash bytea)
         LANGUAGE plpgsql STABLE STRICT AS $$
         BEGIN RAISE EXCEPTION 'unexpected event history read'; END $$",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let repeated =
        classify::stage_and_classify(&mut tx, &repeats, &[], false, &mut Outcome::default())
            .await
            .unwrap();
    assert_eq!(repeated.resolved, classified.resolved);
    tx.rollback().await.unwrap();

    let mut tx = conn.begin().await.unwrap();
    let mut different = journal(0, 20);
    different.record_hash = [8; 32];
    let mut removal = journal(1, 10);
    removal.record_state = sinex_model::RecordState::Removed;
    removal.record_hash = [9; 32];
    let mut revised = journal(2, 9);
    revised.replace = Some(sinex_model::ReplaceRule::ReplaceWhenNewer);
    revised.record_hash = [8; 32];
    let mut outcome = Outcome::default();
    let classified = classify::stage_and_classify(
        &mut tx,
        &[different, removal, revised, journal(3, 30)],
        &[],
        false,
        &mut outcome,
    )
    .await
    .unwrap();
    assert_eq!(classified.ahead, [0]);
    assert_eq!(classified.admit, [1]);
    assert_eq!(outcome.older, 1);
    assert_eq!(classified.confirmed.len(), 1);
    assert_eq!(classified.confirmed[0].0, 3);
    tx.rollback().await.unwrap();

    // A missing event cannot silently turn a confirmation into a repeat.
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("UPDATE core.live_equivalence SET event_id=uuidv7() WHERE event_id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    let result = classify::stage_and_classify(
        &mut tx,
        &[journal(0, 20)],
        &[],
        false,
        &mut Outcome::default(),
    )
    .await;
    assert!(
        matches!(result,Err(crate::Error::Invalid(reason)) if reason.contains("no matching event"))
    );
    tx.rollback().await.unwrap();

    let later: Vec<_> = (0..256).map(|n| journal(n, 40)).collect();
    let outcome = admit_one(&mut conn, &batch(later)).await;
    assert_eq!((outcome.admitted, outcome.repeats), (0, 256));
    let live: (i64, i64) = sqlx::query_as(
        "SELECT count(*),count(record_hash) FROM core.live_equivalence WHERE reading_order=40",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(live, (256, 256));
}

#[devkit::test]
async fn reverse_sparse_heads_keeps_post_upgrade_writes_and_orders_on_compressed_storage(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Executor;
    const REVERSE: &str =
        include_str!("../../../../sinex-schema/tests/fixtures/live-heads-v92.sql");
    let url = db.url(None);
    let mut writer = crate::AdmissionContext::connect(&url).await.unwrap();
    let mut entries: Vec<_> = (0..300).map(|i| journal(i, 10)).collect();
    entries.push(cast(8, 10));
    assert_eq!(admit_one(&mut writer, &batch(entries)).await.admitted, 301);
    let confirmed = admit_one(&mut writer, &batch(vec![journal(0, 40)])).await;
    assert_eq!(confirmed.repeats, 1);
    writer
        .execute("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    assert!(
        conn.execute(REVERSE)
            .await
            .unwrap_err()
            .to_string()
            .contains("stop the writer")
    );
    conn.execute("ROLLBACK").await.unwrap();
    let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
        .bind(sinex_schema::WRITER_LOCK)
        .fetch_one(&mut writer)
        .await
        .unwrap();
    assert!(released);
    writer.close().await.unwrap();
    let snapshot = "SELECT event_id,core.decode_equivalence_key(equivalence_key),reading_order FROM core.live_equivalence ORDER BY event_id";
    let before: Vec<(Uuid, String, i64)> =
        sqlx::query_as(snapshot).fetch_all(&mut conn).await.unwrap();
    assert_eq!(before.iter().filter(|row| row.2 == 40).count(), 1);
    let missing: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.live_equivalence WHERE record_hash IS NULL")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(missing, 300);
    conn.execute(include_str!(
        "../../../../sinex-schema/tests/fixtures/discovery-v93.sql"
    ))
    .await
    .unwrap();
    conn.execute(REVERSE).await.unwrap();
    let after: Vec<(Uuid, String, i64)> =
        sqlx::query_as(snapshot).fetch_all(&mut conn).await.unwrap();
    assert_eq!(after, before);
    let restored: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.live_equivalence k JOIN core.events e ON k.event_id=e.id
         WHERE k.record_hash=e.record_hash
           AND k.equivalence_key=(core.live_keys(e.event_type,e.equivalence_key,e.payload))[1]",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(restored, 301);
    assert_eq!(
        sinex_schema::apply(&mut conn).await.unwrap(),
        sinex_schema::Applied::Upgraded {
            from: 92,
            to: sinex_schema::VERSION
        }
    );
    let mut writer = crate::AdmissionContext::connect(&url).await.unwrap();
    let repeats = admit_one(
        &mut writer,
        &batch(vec![journal(0, 41), journal(1, 42), cast(8, 43)]),
    )
    .await;
    assert_eq!((repeats.admitted, repeats.repeats), (0, 3));
}
