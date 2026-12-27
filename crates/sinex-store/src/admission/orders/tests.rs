use super::*;
use sinex_model::{
    Class, EquivalenceKey, KindRef, MaterialId, ProducerReplayReadings, RecordLocation, RunId,
    SourceRef,
};
use sqlx::{Connection, Executor};

const SOURCE: &str = "synthetic.seed";
const KIND: &str = "synthetic.seed_record";

fn reading(n: i64, located: bool) -> Event {
    let mut event = Event::submitted(
        KindRef {
            name: KIND.into(),
            version: 1,
        },
        serde_json::json!({}),
        SOURCE.into(),
        Origin::Record {
            location: RecordLocation {
                material: MaterialId(
                    Uuid::parse_str(&format!("01900000-0000-7000-8000-{n:012x}")).unwrap(),
                ),
                record_offset: n as u64,
            },
            output_index: (n % 2) as u64,
        },
        ReadingOrder(0),
        [1; 32],
        Class::Open,
    );
    event.equivalence_key = (!located).then(|| EquivalenceKey(format!("synthetic-key-{n}")));
    event
}

async fn frame(conn: &mut PgConnection, offers: &[(i64, bool, Option<i64>)]) -> Result<Vec<i64>> {
    let mut events = Vec::new();
    let mut assign_orders = Vec::new();
    for &(n, located, order) in offers {
        let mut event = reading(n, located);
        match order {
            Some(value) => event.reading_order = ReadingOrder(value),
            None => assign_orders.push(event.id),
        }
        events.push(event);
    }
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::ProducerReplay(Box::new(ProducerReplayReadings {
            producer: SOURCE.into(),
            family: SOURCE.into(),
            host: None,
            source: SourceRef {
                name: SOURCE.into(),
                version: 1,
            },
            assign_orders,
        })),
        records: vec![],
        archive: vec![],
    };
    assign(conn, &batch, &mut events).await?;
    Ok(events.into_iter().map(|e| e.reading_order.0).collect())
}

#[devkit::test]
async fn upgrade_and_assignment_cover_archived_keys_and_locations(db: devkit::pg::TestDatabase) {
    check_upgrade_and_assignment(&db, false).await;
    let compressed = devkit::pg::test_database().unwrap();
    check_upgrade_and_assignment(&compressed, true).await;
}

async fn check_upgrade_and_assignment(db: &devkit::pg::TestDatabase, compressed: bool) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute(include_str!(
        "../../../../sinex-schema/tests/fixtures/lineage-v68.sql"
    ))
    .await
    .unwrap();
    // The oldest rows own maxima, including a removed reading. A keyed
    // reading at a physical output is independent of that keyless output.
    conn.execute("SELECT remove_compression_policy('core.events');
      INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,output_index,parents,ts_quality,commit_seq,payload,equivalence_key,reading_order,record_hash,class,record_state)
      SELECT ('01700000-0000-7000-8000-'||lpad(to_hex(g+1),12,'0'))::uuid,'synthetic.seed_record','synthetic.seed',uuidv7(),
        CASE WHEN g>=4096 THEN ('01900000-0000-7000-8000-'||lpad(to_hex(g%64),12,'0'))::uuid END,
        CASE WHEN g>=4096 THEN g%64 END,g%2,
        CASE WHEN g<4096 THEN ARRAY[uuidv7()] END,'unknown',g+1,jsonb_build_object('synthetic',repeat(md5(g::text),128)),
        CASE WHEN g<4096 THEN 'synthetic-key-'||(g%64)::text WHEN g=8192 THEN 'different-subject' END,
        CASE WHEN g=0 THEN 4611686018427387911 WHEN g=4096 THEN 4611686018427387921 WHEN g=8192 THEN 9223372036854775800 ELSE g+1 END,
        decode(repeat('01',32),'hex'),'open',CASE WHEN g=0 THEN 'removed' ELSE 'present' END FROM generate_series(0,8192)g;
      INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
        SELECT id,10000,true,'archive' FROM core.events;
      INSERT INTO core.events(id,event_type,source,run_id,parents,ts_quality,commit_seq,payload,equivalence_key,reading_order,record_hash,class)
      SELECT ('01700000-0000-7000-8000-'||lpad(to_hex(g+10000),12,'0'))::uuid,
        CASE WHEN g<24576 THEN 'synthetic.seed_record' ELSE 'synthetic.other_record' END,
        CASE WHEN g<24576 THEN 'synthetic.other' ELSE 'synthetic.seed' END,uuidv7(),ARRAY[uuidv7()],'unknown',g+10001,'{}','synthetic-key-'||(g%24576)::text,9223372036854775800,decode(repeat('02',32),'hex'),'open'
        FROM generate_series(0,49151)g;
      INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
        SELECT id,60000,true,'archive' FROM core.events
        WHERE commit_seq BETWEEN 10001 AND 18192 OR commit_seq BETWEEN 34577 AND 42768;
      INSERT INTO core.live_equivalence
        SELECT source,event_type,core.encode_equivalence_key(equivalence_key),id,reading_order,record_hash
        FROM core.events WHERE commit_seq BETWEEN 18193 AND 34576 OR commit_seq > 42768;
      WITH historical AS (
        INSERT INTO core.events(id,event_type,source,run_id,parents,ts_quality,commit_seq,payload,reading_order,record_hash,class)
        VALUES (uuidv7(),'synthetic.derived','synthetic.legacy',uuidv7(),ARRAY[uuidv7()],'unknown',60001,'{}',1,decode(repeat('03',32),'hex'),'open')
        RETURNING id)
      INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
        SELECT id,60002,true,'archive' FROM historical;
      INSERT INTO core.event_children (parent,child)
        SELECT DISTINCT unnest(parents),id FROM core.events WHERE parents IS NOT NULL;
      ANALYZE audit.archive_changes; ANALYZE core.events; ANALYZE core.live_equivalence").await.unwrap();

    if compressed {
        conn.execute("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
            .await
            .unwrap();
    }
    conn.execute("ALTER TABLE core.events DROP CONSTRAINT compressible_event_time;
                  DELETE FROM sinex_schema.applied; INSERT INTO sinex_schema.applied(version) VALUES(66); TRUNCATE core.producer_orders").await.unwrap();
    // Existing low, high and counter-only subjects in the old digest format.
    for (subject, order) in [
        ("key:synthetic-key-0", 3),
        ("key:synthetic-key-1", 9000),
        ("record:01900000-0000-7000-8000-000000000001:1:1", 12000),
        ("key:synthetic-key-256", i64::MAX - 8),
    ] {
        let hash = blake3::hash(subject.as_bytes());
        sqlx::query("INSERT INTO core.producer_orders VALUES ($1,$2,$3,$4)")
            .bind(SOURCE)
            .bind(KIND)
            .bind(hash.as_bytes().as_slice())
            .bind(order)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    let start = std::time::Instant::now();
    assert_eq!(
        sinex_schema::apply(&mut conn).await.unwrap(),
        sinex_schema::Applied::Upgraded {
            from: 66,
            to: sinex_schema::VERSION
        }
    );
    eprintln!(
        "producer order upgrade compressed={compressed} elapsed={:?}",
        start.elapsed()
    );
    sinex_schema::require_current(&mut conn).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.producer_orders")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        count,
        16384 + 130,
        "no counter per unrelated live event or keyless derived event"
    );
    assert_eq!(
        frame(&mut conn, &[(0, true, Some(2)), (0, false, Some(1))])
            .await
            .unwrap(),
        [2, 1]
    );
    let mut offers = Vec::new();
    let mut want = Vec::new();
    for n in 0..64 {
        offers.extend([(n, false, None), (n, true, None)]);
        want.push(match n {
            0 => (1_i64 << 62) + 8,
            1 => 9001,
            _ => 4034 + n,
        });
        want.push(match n {
            0 => (1_i64 << 62) + 18,
            1 => 12001,
            _ => 8130 + n,
        });
    }
    offers.extend([(128, false, None), (128, true, None), (256, false, None)]);
    want.extend([0, 0, i64::MAX - 7]);
    assert_eq!(frame(&mut conn, &offers).await.unwrap(), want);
}

#[devkit::test]
async fn mixed_frame_probes_only_assigned_subjects_and_retains_departing_heads(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute(
        "INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,output_index,
             ts_quality,commit_seq,payload,equivalence_key,reading_order,record_hash,class)
         SELECT uuidv7(),'synthetic.seed_record','synthetic.seed',uuidv7(),
             ('01900000-0000-7000-8000-'||lpad(to_hex(g),12,'0'))::uuid,g,g%2,
             'unknown',g+1,'{}',CASE WHEN g%2=0 THEN 'synthetic-key-'||g END,10,
             decode(repeat('01',32),'hex'),'open' FROM generate_series(0,16383)g;
         INSERT INTO core.live_equivalence
           SELECT source,event_type,core.encode_equivalence_key(equivalence_key),id,40,record_hash
           FROM core.events WHERE equivalence_key IS NOT NULL;
         INSERT INTO core.live_locations
           SELECT material_id,record_offset,event_type,output_index,id,60,record_hash
           FROM core.events WHERE equivalence_key IS NULL;
         INSERT INTO core.producer_orders
           SELECT 'synthetic.seed','synthetic.seed_record',sha256(g::text::bytea),99 FROM generate_series(1,16384) g;
         ANALYZE core.producer_orders; ANALYZE core.live_equivalence; ANALYZE core.live_locations"
    ).await.unwrap();
    // Start with fresh backend statistics, excluding the two history scans
    // that populated the live tables.
    conn.close().await.unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute("SET plan_cache_mode=force_generic_plan")
        .await
        .unwrap();
    let explicit: Vec<_> = (0..1280).map(|n| (n, n % 2 == 1, Some(2))).collect();
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(frame(&mut tx, &explicit).await.unwrap(), vec![2; 1280]);
    let probes = "SELECT sum(seq_tup_read)::bigint, sum(idx_scan)::bigint
                  FROM pg_stat_xact_user_tables WHERE relid IN
                  ('core.live_equivalence'::regclass,'core.live_locations'::regclass)";
    let before: (i64, i64) = sqlx::query_as(probes).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(before, (0, 0));
    let counters: i64 = sqlx::query_scalar(
        "SELECT seq_scan + idx_scan + n_tup_ins + n_tup_upd FROM pg_stat_xact_user_tables
         WHERE relid='core.producer_orders'::regclass",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(counters, 0, "explicit orders touched the counters");
    let mixed = [
        (0, false, None),
        (1, true, Some(3)),
        (1, true, None),
        (0, false, Some(50)),
        (1, true, None),
        (0, false, None),
        (2, false, Some(4)),
        (3, true, Some(5)),
    ];
    assert_eq!(
        frame(&mut tx, &mixed).await.unwrap(),
        [41, 3, 61, 50, 62, 51, 4, 5]
    );
    let after: (i64, i64) = sqlx::query_as(probes).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(after, (0, 2));
    let counter_scan: i64 = sqlx::query_scalar(
        "SELECT seq_tup_read FROM pg_stat_xact_user_tables WHERE relid='core.producer_orders'::regclass",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(counter_scan, 0);
    let history =
        "SELECT coalesce(sum(seq_tup_read + idx_tup_fetch),0)::bigint FROM pg_stat_xact_user_tables
         WHERE schemaname='_timescaledb_internal' OR relid='audit.archive_changes'::regclass";
    let other: i64 = sqlx::query_scalar(history)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(other, 0, "frame read event or archive history");

    // Transfer the two confirmed heads that only saw low explicit orders.
    let ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM core.events WHERE record_offset IN (2,3)")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    let selected: i64 = sqlx::query_scalar(history)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert!(
        selected >= 2,
        "the control read must be visible to the probe"
    );
    archive_at(
        &mut tx,
        &ids,
        20000,
        sinex_model::ArchiveReason::Archive,
        None,
        None,
    )
    .await
    .unwrap();
    remove_live(&mut tx, &ids).await.unwrap();
    assert_eq!(
        frame(&mut tx, &[(2, false, None), (3, true, None)])
            .await
            .unwrap(),
        [41, 61]
    );
    assert!(matches!(
        frame(&mut tx, &[(4, false, Some(i64::MAX)), (4, false, None)]).await,
        Err(crate::Error::Invalid(_))
    ));
    tx.rollback().await.unwrap();
}
