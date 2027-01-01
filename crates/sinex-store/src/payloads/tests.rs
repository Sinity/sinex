use super::*;
use sqlx::{Connection, Executor};

/// Add `count` compressed copy readings from position `from`; reading 2 shares
/// reading 1's content hash although its payload names other bytes.
async fn add_copies(conn: &mut PgConnection, from: i64, count: i64) {
    sqlx::query(
        "WITH readings AS (
           INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
           SELECT uuidv7(),$1,'fixture.copy',uuidv7(),uuidv7(),0,'unknown',n,
             jsonb_build_object('content','bytes-'||n,'path','/fixture/'||n),1,decode(repeat('01',32),'hex')
           FROM generate_series($2::bigint,$2::bigint+$3::bigint-1)n RETURNING id,payload,commit_seq
         ), lookup AS (
           INSERT INTO core.library_copy_fields (event_id,content_hash,path_hash)
           SELECT id,sha256(convert_to(CASE WHEN commit_seq=2 THEN 'bytes-1' ELSE payload->>'content' END,'UTF8')),
                     sha256(convert_to(payload->>'path','UTF8')) FROM readings
         ) INSERT INTO core.live_equivalence (source,event_type,equivalence_key,event_id,reading_order,record_hash)
         SELECT 'fixture.copy',$1,core.encode_equivalence_key(id::text),id,1,decode(repeat('01',32),'hex') FROM readings",
    )
    .bind(sinex_schema::COPY_FIELDS_EVENT_TYPE)
    .bind(from)
    .bind(count)
    .execute(&mut *conn)
    .await
    .unwrap();
    conn.execute(
        "SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('core.events') c",
    )
    .await
    .unwrap();
    conn.execute("ANALYZE core.library_copy_fields")
        .await
        .unwrap();
}

/// Count candidate tuples in the current transaction only. The event store
/// may decompress a different number of batches for the same candidates.
async fn lookup_cost(
    conn: &mut PgConnection,
    field: CopyField,
    values: &[String],
) -> (Vec<Value>, i64) {
    // The backend may still have unflushed counts from earlier lookups.
    // Take both samples inside the same transaction so only this call contributes.
    let reads = "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables
                 WHERE relid='core.library_copy_fields'::regclass";
    let mut tx = conn.begin().await.unwrap();
    let before: i64 = sqlx::query_scalar(reads).fetch_one(&mut *tx).await.unwrap();
    let found = live_copies(&mut tx, field, values).await.unwrap();
    let after: i64 = sqlx::query_scalar(reads).fetch_one(&mut *tx).await.unwrap();
    tx.rollback().await.unwrap();
    (
        found.into_iter().map(|row| row.payload).collect(),
        after - before,
    )
}

/// A copy lookup reads only the candidates its hashes select: what it reads
/// does not grow when other copies are added.
#[devkit::test]
async fn copy_fields_bound_compressed_lookup_to_matching_candidates(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let kind = sinex_schema::COPY_FIELDS_EVENT_TYPE;
    add_copies(&mut conn, 1, 4096).await;
    let lookups = || {
        [
            (CopyField::Content, "content", "bytes-1", 2),
            (CopyField::Path, "path", "/fixture/1", 1),
        ]
    };
    let mut costs = Vec::new();
    for (field, selector, input, _) in lookups() {
        let values = [input.to_owned()];
        let old = live_where(&mut conn, kind, &[selector], &values, RecordStates::Any)
            .await
            .unwrap();
        assert_eq!(
            old,
            [serde_json::json!({"content":"bytes-1","path":"/fixture/1"})]
        );
        let (found, cost) = lookup_cost(&mut conn, field, &values).await;
        assert_eq!(found, old);
        costs.push(cost);
    }
    add_copies(&mut conn, 4097, 4096).await;
    for ((field, _, input, expected), small) in lookups().into_iter().zip(costs) {
        let (found, cost) = lookup_cost(&mut conn, field, &[input.to_owned()]).await;
        assert_eq!(
            found,
            [serde_json::json!({"content":"bytes-1","path":"/fixture/1"})]
        );
        assert_eq!(
            (small, cost),
            (expected, expected),
            "{input}: candidate tuples read with 4096 and 8192 copies"
        );
    }
}

/// A planned read reports exactly the readings of its scopes admitted, archived or
/// restored after its position: new matches, archived matches, and nothing
/// of another kind, value or earlier position.
#[devkit::test]
async fn a_planned_read_reports_what_changed_in_its_scopes_after_its_position(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::planned_read::{PlannedRead, Test};
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    async fn reading(conn: &mut PgConnection, kind: &str, seq: i64, payload: Value) -> uuid::Uuid {
        sqlx::query_scalar(
            "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
             VALUES (uuidv7(),$1,'fixture.planned',uuidv7(),uuidv7(),0,'unknown',$2,$3,1,decode(repeat('01',32),'hex'))
             RETURNING id",
        )
        .bind(kind)
        .bind(seq)
        .bind(payload)
        .fetch_one(conn)
        .await
        .unwrap()
    }
    let kind = "fixture.note";
    let first = reading(
        &mut conn,
        kind,
        1,
        serde_json::json!({"root":"a","slots":["s1"]}),
    )
    .await;
    reading(
        &mut conn,
        kind,
        2,
        serde_json::json!({"root":"b","slots":["s2"]}),
    )
    .await;
    let mut planned_read = PlannedRead::new(2);
    planned_read.read(kind, &["root"], &["a".into()], Test::Equals);
    planned_read.read(kind, &["slots"], &["s3".into()], Test::Contains);
    assert_eq!(
        changed_since_read(&mut conn, &planned_read, None)
            .await
            .unwrap()
            .readings,
        []
    );

    let qualifying = reading(
        &mut conn,
        kind,
        3,
        serde_json::json!({"root":"c","slots":["s0","s3"]}),
    )
    .await;
    reading(
        &mut conn,
        kind,
        4,
        serde_json::json!({"root":"z","slots":["s4"]}),
    )
    .await;
    reading(
        &mut conn,
        "fixture.other",
        5,
        serde_json::json!({"root":"a","slots":["s3"]}),
    )
    .await;
    sqlx::query(
        "INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason) VALUES ($1,6,true,'archive')",
    )
    .bind(first)
    .execute(&mut conn)
    .await
    .unwrap();
    let expected = vec![
        sinex_model::EventId(qualifying),
        sinex_model::EventId(first),
    ];
    assert_eq!(
        changed_since_read(&mut conn, &planned_read, None)
            .await
            .unwrap()
            .readings,
        expected
    );
    // Readings of classes the caller cannot read do not count.
    assert_eq!(
        changed_since_read(&mut conn, &planned_read, Some(&["guarded".into()]))
            .await
            .unwrap()
            .readings,
        []
    );
    planned_read.position = 6;
    assert_eq!(
        changed_since_read(&mut conn, &planned_read, None)
            .await
            .unwrap()
            .readings,
        []
    );
}

/// A tombstone after the position counts though its payload is gone, and a
/// position this store has not reached is another history.
#[devkit::test]
async fn a_planned_read_sees_tombstones_and_positions_ahead_of_the_store(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::planned_read::{PlannedRead, Test};
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    sqlx::query("UPDATE core.counters SET value = 10 WHERE name = 'commit_seq'")
        .execute(&mut conn)
        .await
        .unwrap();
    let mut read = PlannedRead::new(2);
    read.read("fixture.note", &["root"], &["a".into()], Test::Equals);
    let before = changed_since_read(&mut conn, &read, None).await.unwrap();
    assert_eq!(before.tombstoned, 0);
    for (kind, seq) in [
        ("fixture.other", 3),
        ("fixture.note", 1),
        ("fixture.note", 4),
    ] {
        sqlx::query("INSERT INTO core.event_tombstones(event_id,source,event_type,operation_id,commit_seq,original_commit_seq,class) VALUES(uuidv7(),'fixture',$1,uuidv7(),$2,1,'open')")
            .bind(kind)
            .bind(seq)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let changes = changed_since_read(&mut conn, &read, None).await.unwrap();
    assert_eq!(
        changes.tombstoned, 1,
        "only the scope's kind after the position"
    );
    assert!(!changes.unchanged());
    assert_eq!(
        changed_since_read(&mut conn, &read, Some(&["guarded".into()]))
            .await
            .unwrap()
            .tombstoned,
        0
    );
    let head = crate::query::current_seq(&mut conn).await.unwrap();
    let mut ahead = PlannedRead::new(head + 1);
    ahead.read("fixture.note", &["root"], &["a".into()], Test::Equals);
    assert!(
        changed_since_read(&mut conn, &ahead, None)
            .await
            .unwrap()
            .ahead
    );
}

/// The check reads only the changes after the position it is given: with a
/// hundred thousand archive changes before it, the index scan over archive
/// changes returns the one after it. With a budget too short for the whole
/// gap, the check gives up instead of running on.
#[devkit::test]
async fn a_planned_read_check_reads_only_changes_after_its_position(db: devkit::pg::TestDatabase) {
    use sinex_model::planned_read::{PlannedRead, Test};
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute(
        "CREATE TEMP TABLE gap AS SELECT n, uuidv7() AS id FROM generate_series(1,100000) n;
         INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
         SELECT id,'fixture.note','fixture.gap',uuidv7(),uuidv7(),0,'unknown',n,
           jsonb_build_object('root','r'||n),1,decode(repeat('01',32),'hex')
         FROM gap;
         INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
         SELECT id, 100000+n, true, 'archive' FROM gap;
         INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
         SELECT id, 200001, false, 'restore' FROM gap WHERE n = 7;
         ANALYZE core.events; ANALYZE audit.archive_changes",
    )
    .await
    .unwrap();
    let mut read = PlannedRead::new(200000);
    read.read("fixture.note", &["root"], &["r7".into()], Test::Equals);
    let changes = changed_since_read(&mut conn, &read, None).await.unwrap();
    assert_eq!(changes.readings.len(), 1);
    let explain_text = format!(
        "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) {}",
        include_str!("changed_since_read.sql")
    );
    let explain = |position: i64, read: &PlannedRead| {
        sqlx::query_scalar::<_, Value>(&explain_text)
            .bind(position)
            .bind(serde_json::to_value(&read.scopes).unwrap())
            .bind(None::<Vec<String>>)
    };
    let plan = explain(200000, &read).fetch_one(&mut conn).await.unwrap();
    assert!(
        relation_rows(&plan[0]["Plan"], "archive_changes") <= 1.0,
        "{plan}"
    );
    // Sixty-four scopes scan the gap once, not once each.
    let mut wide = PlannedRead::new(100000);
    wide.read("fixture.note", &["root"], &["r7".into()], Test::Equals);
    for n in 0..63 {
        let field = format!("f{n}");
        wide.read(
            "fixture.note",
            &[field.as_str()],
            &["x".into()],
            Test::Equals,
        );
    }
    assert_eq!(wide.scopes.len(), 64);
    let changes = changed_since_read(&mut conn, &wide, None).await.unwrap();
    assert_eq!(changes.readings.len(), 1);
    let plan = explain(100000, &wide).fetch_one(&mut conn).await.unwrap();
    assert!(
        relation_rows(&plan[0]["Plan"], "archive_changes") <= 100001.0,
        "{plan}"
    );
    // One statement does the whole check, so its budget bounds all of it:
    // a gap that one scan cannot finish within the budget gives up.
    let mut old = wide.clone();
    old.position = 0;
    let mut tx = conn.begin().await.unwrap();
    let within =
        changed_since_read_within(&mut tx, &old, None, std::time::Duration::from_millis(1))
            .await
            .unwrap();
    assert_eq!(within, None, "the whole gap does not fit the budget");
}

/// Rows the plan's scans of `relation` returned.
fn relation_rows(node: &Value, relation: &str) -> f64 {
    let own = if node["Relation Name"] == relation {
        node["Actual Rows"].as_f64().unwrap_or(0.0) * node["Actual Loops"].as_f64().unwrap_or(1.0)
    } else {
        0.0
    };
    own + node["Plans"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|child| relation_rows(child, relation))
        .sum::<f64>()
}

/// Library reads (item, collection, rank, curation planning) use these
/// helpers on a caller's connection: a guarded payload is returned only when
/// the connection's grants lift `guarded`.
#[devkit::test]
async fn payload_reads_apply_the_connection_grants(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let kind = "fixture.item";
    sqlx::query(
        "WITH readings AS (
           INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash,class)
           SELECT uuidv7(),$1,'fixture.items',uuidv7(),uuidv7(),n,'unknown',n,
             jsonb_build_object('item','i'||n,'tags',jsonb_build_array('t')),1,decode(repeat('01',32),'hex'),
             CASE WHEN n=2 THEN 'guarded' ELSE 'open' END
           FROM generate_series(1,2)n RETURNING id
         ) INSERT INTO core.live_equivalence (source,event_type,equivalence_key,event_id,reading_order,record_hash)
         SELECT 'fixture.items',$1,core.encode_equivalence_key(id::text),id,1,decode(repeat('01',32),'hex') FROM readings",
    )
    .bind(kind)
    .execute(&mut conn)
    .await
    .unwrap();
    let values = ["i1".to_owned(), "i2".to_owned()];
    let tags = ["t".to_owned()];
    for (grants, expected) in [("", 1), ("guarded", 2)] {
        crate::query::set_grants(&mut conn, grants).await.unwrap();
        let read = [
            live_where(&mut conn, kind, &["item"], &values, RecordStates::Any)
                .await
                .unwrap(),
            live_containing(&mut conn, kind, &["tags"], &tags, RecordStates::Any)
                .await
                .unwrap(),
            live_all(&mut conn, kind, RecordStates::Any).await.unwrap(),
        ];
        for rows in read {
            assert_eq!(rows.len(), expected, "grants {grants:?}: {rows:?}");
        }
    }
}
