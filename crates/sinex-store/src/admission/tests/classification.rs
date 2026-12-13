//! Classification compares each offered row with the live row for its key
//! or record location.
use super::*;
use sqlx::Executor;

const NEW: &str = include_str!("../classification.sql");
type Row = (i64, String, Option<Uuid>);

async fn rows(conn: &mut PgConnection, sql: &str) -> Vec<Row> {
    sqlx::query_as(sql)
        .bind(Vec::<Uuid>::new())
        .bind(false)
        .persistent(false)
        .fetch_all(conn)
        .await
        .unwrap()
}
async fn stage(conn: &mut PgConnection, events: &[Event]) {
    conn.execute("TRUNCATE pg_temp.admission_stage")
        .await
        .unwrap();
    let numbered = events
        .iter()
        .enumerate()
        .map(|(i, e)| (i as i64, e))
        .collect::<Vec<_>>();
    crate::admission_copy::copy(conn, &numbered).await.unwrap();
}
fn input(
    key: Option<&str>,
    material: MaterialId,
    record_offset: u64,
    hash: u8,
    order: i64,
) -> Event {
    let mut e = keyed("synthetic-classifier", 1, hash, order);
    e.equivalence_key = key.map(|key| sinex_model::EquivalenceKey(key.to_owned()));
    e.origin = Origin::Record {
        location: RecordLocation {
            material,
            record_offset,
        },
        output_index: 0,
    };
    e.record_hash = [hash; 32];
    e
}

#[devkit::test]
async fn classification_probes_preserve_rank_removal_and_location_semantics(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = writer.begin().await.unwrap();
    let material = MaterialId::new();
    let live = Uuid::now_v7();
    sqlx::query("INSERT INTO core.live_equivalence VALUES ('synthetic-classifier','command.executed',core.encode_equivalence_key('key'),$1,10,$2)")
        .bind(live).bind(&[1u8;32][..]).execute(&mut *conn).await.unwrap();
    sqlx::query("INSERT INTO core.live_locations VALUES ($1,7,'command.executed',0,$2,10,$3)")
        .bind(material.0)
        .bind(live)
        .bind(&[1u8; 32][..])
        .execute(&mut *conn)
        .await
        .unwrap();
    // Each case has its own stage, so the expected decision tests live
    // comparison independently of the duplicate-ranking test below.
    let cases = [
        (Some("key"), 7, 1, 10, "repeat"),
        (Some("key"), 7, 2, 11, "newer"),
        (Some("key"), 7, 2, 9, "older"),
        (Some("key"), 7, 2, 10, "newer"),
        (Some("key"), 7, 0, 10, "older"),
        (Some("missing"), 7, 2, 11, "new"),
        (None, 7, 1, 10, "repeat"),
        (None, 7, 2, 11, "newer"),
        (None, 8, 1, 10, "new"),
    ];
    for (key, record_offset, hash, order, state) in cases {
        let event = input(key, material, record_offset, hash, order);
        stage(&mut conn, &[event]).await;
        let expected = vec![(
            0,
            state.to_owned(),
            if state == "new" { None } else { Some(live) },
        )];
        assert_eq!(rows(&mut conn, NEW).await, expected);
    }
    let mut other_source = input(Some("key"), material, 7, 1, 10);
    other_source.source = "other-source".into();
    stage(&mut conn, &[other_source]).await;
    assert_eq!(rows(&mut conn, NEW).await, vec![(0, "new".into(), None)]);
    let mut no_location = input(None, material, 7, 1, 10);
    no_location.origin = Origin::Derived {
        parents: vec![sinex_model::EventId::new()],
    };
    stage(&mut conn, &[no_location]).await;
    assert_eq!(rows(&mut conn, NEW).await, vec![(0, "new".into(), None)]);
    let mut suppressed = input(Some("key"), material, 7, 2, 11);
    suppressed.replace = Some(sinex_model::ReplaceRule::SuppressRepeat);
    stage(&mut conn, &[suppressed.clone()]).await;
    assert_eq!(
        rows(&mut conn, NEW).await,
        vec![(0, "repeat".into(), Some(live))]
    );
    suppressed.record_state = sinex_model::RecordState::Removed;
    stage(&mut conn, &[suppressed]).await;
    assert_eq!(
        rows(&mut conn, NEW).await,
        vec![(0, "newer".into(), Some(live))]
    );
    let events = vec![
        input(Some("key"), material, 7, 1, 10),
        input(Some("key"), material, 7, 2, 11),
        input(Some("key"), material, 7, 2, 11),
        input(None, material, 7, 1, 10),
        input(None, material, 7, 2, 11),
    ];
    stage(&mut conn, &events).await;
    let actual = rows(&mut conn, NEW).await;
    // Superseded rows are not compared with live rows, so they carry none.
    assert_eq!(
        actual.iter().map(|r| r.2).collect::<Vec<_>>(),
        [None, None, Some(live), None, Some(live)]
    );
    assert_eq!(
        actual.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
        ["superseded", "superseded", "newer", "superseded", "newer"]
    );
    let mut outcome = Outcome::default();
    let classified = classify::stage_and_classify(&mut conn, &events, &[], false, &mut outcome)
        .await
        .unwrap();
    assert_eq!(classified.admit, [2, 4]);
    assert_eq!(classified.replaced, [(2, live), (4, live)]);
    assert_eq!(
        classified.resolved,
        [None, None, Some(events[2].id.0), None, Some(events[4].id.0)]
    );
    assert_eq!(outcome.superseded, 3);
}

#[devkit::test]
async fn classification_matches_offered_rows_among_many_live_keys(db: devkit::pg::TestDatabase) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = writer.begin().await.unwrap();
    let material = MaterialId::new();
    sqlx::query("INSERT INTO core.live_equivalence SELECT 'synthetic-classifier','command.executed',core.encode_equivalence_key('key-'||g),uuidv7(),10,decode(repeat('01',32),'hex') FROM generate_series(1,8192)g")
        .execute(&mut *conn).await.unwrap();
    sqlx::query("INSERT INTO core.live_locations SELECT $1,g,'command.executed',0,uuidv7(),10,decode(repeat('01',32),'hex') FROM generate_series(1,8192)g")
        .bind(material.0).execute(&mut *conn).await.unwrap();
    let mut events = Vec::new();
    let mut expected = Vec::new();
    for i in 1..=64 {
        for _ in 0..2 {
            events.push(input(Some(&format!("key-{i}")), material, i, 1, 10));
        }
        events.push(input(None, material, i, 1, 10));
        expected.extend(["superseded", "repeat", "repeat"]);
    }
    for i in 8193..8201 {
        events.push(input(
            Some(&format!("zzzz-missing-{i}")),
            material,
            i,
            1,
            10,
        ));
        events.push(input(None, material, i, 1, 10));
        expected.extend(["new", "new"]);
    }
    stage(&mut conn, &events).await;
    conn.execute(
        "ANALYZE core.live_equivalence; ANALYZE core.live_locations; ANALYZE pg_temp.admission_stage",
    )
    .await
    .unwrap();
    let actual = sqlx::query_file!("src/admission/classification.sql", &[] as &[Uuid], false)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    assert_eq!(
        actual.iter().map(|r| r.ord).collect::<Vec<_>>(),
        (0..events.len() as i64).collect::<Vec<_>>()
    );
    assert_eq!(
        actual.iter().map(|r| r.state.as_str()).collect::<Vec<_>>(),
        expected
    );
    for row in &actual {
        assert_eq!(row.live_id.is_some(), row.state == "repeat", "{}", row.ord);
    }
}

/// A reading of a kind whose records are told apart by their location.
fn sampled(material: MaterialId, record_offset: u64, percent: u8) -> Event {
    Event::build(
        &sinex_model::event_types::peripheral::BatterySampled {
            sampled_at: Timestamp::from_unix_secs(1_700_000_000).unwrap(),
            device: None,
            device_id: None,
            reported_by: "synthetic".into(),
            percent: Some(f64::from(percent)),
            millivolts: None,
            status: None,
            extra: Default::default(),
        },
        "synthetic-battery",
        Origin::Record {
            location: RecordLocation {
                material,
                record_offset,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [percent; 32],
        Class::Open,
    )
    .unwrap()
}

/// A source batch that offers `material` for registration with its events.
fn registering(material: MaterialId, events: Vec<Event>) -> Batch {
    let mut batch = batch(events);
    batch.kind = BatchKind::Source(Box::new(SourceProgress {
        source: None,
        host: None,
        data_keys: Vec::new(),
        binding: "synthetic-battery".into(),
        input: InputRef {
            kind: "file".into(),
            locator: "/synthetic/battery".into(),
            host: "h".into(),
        },
        observation: ObservationFacts {
            changed: true,
            ..Default::default()
        },
        revision: RevisionChange::Appended,
        material: Some(sinex_model::MaterialRef {
            id: material,
            input: None,
            blob: format!("blake3:{}", blake3::hash(b"synthetic").to_hex()),
            length: 9,
            part_index: 0,
            previous_part: None,
            parser: "synthetic".into(),
            parser_version: 1,
            manifest: Default::default(),
        }),
        cursor: json!(0),
        carry: json!({}),
        memory: None,
    }));
    batch
}

/// How often this session has looked a record up by its location in the
/// live table, once its pending counts are flushed.
async fn live_location_lookups(conn: &mut PgConnection) -> i64 {
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query_scalar("SELECT pg_stat_get_numscans('core.live_locations_pkey'::regclass)")
        .fetch_one(conn)
        .await
        .unwrap()
}

/// A batch that registers its material admits its records without looking
/// them up in the live table. Once the material is registered, a batch that
/// offers its records is compared with the live readings as before.
#[devkit::test]
async fn records_of_a_material_registered_with_the_batch_are_not_looked_up(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let material = MaterialId::new();
    let before = live_location_lookups(&mut writer).await;
    let first = admit_one(
        &mut writer,
        &registering(
            material,
            vec![sampled(material, 0, 90), sampled(material, 8, 89)],
        ),
    )
    .await;
    assert_eq!(first.admitted, 2);
    assert_eq!(live_location_lookups(&mut writer).await, before);

    let again = admit_one(
        &mut writer,
        &registering(
            material,
            vec![sampled(material, 0, 90), sampled(material, 4, 88)],
        ),
    )
    .await;
    assert_eq!((again.repeats, again.admitted), (1, 1));
    assert!(live_location_lookups(&mut writer).await > before);
    let live: i64 = sqlx::query_scalar("SELECT count(*) FROM core.live_locations")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    assert_eq!(live, 3);
}

/// The primary key refuses a second live reading of a record: an insert of
/// one beside the live reading fails, and the live reading stays.
#[devkit::test]
async fn the_primary_key_refuses_a_second_live_reading_of_a_record(db: devkit::pg::TestDatabase) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let material = MaterialId::new();
    let admitted = admit_one(
        &mut writer,
        &registering(material, vec![sampled(material, 0, 90)]),
    )
    .await;
    let second = sqlx::query(
        "INSERT INTO core.live_locations (material_id, record_offset, event_type, output_index, event_id, reading_order, record_hash)
         SELECT material_id, record_offset, event_type, output_index, uuidv7(), reading_order + 1, record_hash
         FROM core.live_locations",
    )
    .execute(&mut *writer)
    .await
    .unwrap_err();
    assert_eq!(
        second
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("23505")
    );
    let live: Vec<Uuid> = sqlx::query_scalar("SELECT event_id FROM core.live_locations")
        .fetch_all(&mut *writer)
        .await
        .unwrap();
    assert_eq!(live, vec![admitted.admitted_ids[0].0]);
}

mod confirmations;
