//! A tombstone on compressed chunks decompresses the batches that hold its
//! events and no others, however far apart the events' IDs are.
use super::*;

const DAY_MS: u64 = 86_400_000;
/// 2023-11-14 00:00 UTC, long before the compression policy's seven days.
const FIRST_DAY_MS: u64 = 1_699_920_000_000;

/// A UUIDv7 made `ms` into `day`, with `counter` above its random bits.
fn id_at(day: u64, ms: u64, counter: u64) -> sinex_model::EventId {
    sinex_model::EventId(Uuid::from_u128(
        u128::from(FIRST_DAY_MS + day * DAY_MS + ms) << 80
            | 0x7 << 76
            | 0b10 << 62
            | u128::from(counter) << 32
            | 0x5eed,
    ))
}

/// (batches, rows) still compressed in the events table.
async fn compressed(conn: &mut PgConnection) -> (i64, i64) {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = '_timescaledb_internal' AND c.relname LIKE '%chunk_compressed' AND c.relkind = 'r'",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let mut total = (0, 0);
    for table in tables {
        let (batches, rows): (i64, i64) = sqlx::query_as(&format!(
            "SELECT count(*), coalesce(sum(_ts_meta_count), 0)::bigint FROM {table}"
        ))
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        total = (total.0 + batches, total.1 + rows);
    }
    total
}

async fn compress(conn: &mut PgConnection) {
    // The compression policy's own job, unscheduled so the background
    // scheduler cannot run it at the same time.
    let job: i32 = sqlx::query_scalar(
        "SELECT job_id FROM timescaledb_information.jobs
         WHERE proc_name = 'policy_compression' AND hypertable_schema = 'core' AND hypertable_name = 'events'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    sqlx::query("SELECT alter_job($1, scheduled => false)")
        .bind(job)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(&format!("CALL run_job({job})"))
        .execute(&mut *conn)
        .await
        .unwrap();
}

#[devkit::test]
async fn tombstone_across_compressed_days_decompresses_only_its_batches(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    // Three day chunks, four sources in each, four readings of each source
    // interleaved through the day: a source's rows of a day are one batch,
    // and the batches of a day overlap in ID range.
    let mut readings = Vec::new();
    for day in 0..3u64 {
        for source in 0..4u64 {
            for n in 0..4u64 {
                let mut event = reading(
                    &format!("spread.source{source}"),
                    (day * 4 + n) as u8,
                    1,
                    MaterialId::new(),
                    n,
                );
                event.id = id_at(day, 1_000 * n + source, 0);
                readings.push(event);
            }
        }
    }
    // Two readings of the first day made one after the other, in different
    // sources; a third made later that day, with rows of every source
    // between; and three outputs made on the third day, one of them derived
    // from the first of those readings.
    readings[9].id = id_at(0, 1_001, 1);
    let (root, next, later) = (
        readings[5].clone(),
        readings[9].clone(),
        readings[14].clone(),
    );
    assert_eq!(
        [&root, &next, &later].map(|event| event.source.as_str()),
        ["spread.source1", "spread.source2", "spread.source3"]
    );
    let mut outputs = Vec::new();
    for (n, parent) in [&readings[0], &root, &readings[3]].into_iter().enumerate() {
        let mut output = derived("spread.derived", n as u8, &[parent]);
        output.id = id_at(2, 1_500 + n as u64, 0);
        outputs.push(output);
    }
    admit(&mut conn, &batch(readings.clone())).await;
    admit(&mut conn, &batch(outputs.clone())).await;

    compress(&mut conn).await;
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM timescaledb_information.chunks
             WHERE hypertable_schema = 'core' AND hypertable_name = 'events' AND is_compressed"
        )
        .await,
        3
    );
    // A batch for each source of each day, and one for the outputs.
    assert_eq!(compressed(&mut conn).await, (13, 51));
    // A chunk holds one day of IDs by their creation time.
    let ends: Vec<i64> = sqlx::query_scalar(
        "SELECT (extract(epoch FROM range_end) * 1000)::bigint FROM timescaledb_information.chunks
         WHERE hypertable_schema = 'core' AND hypertable_name = 'events' ORDER BY 1",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        ends,
        [1u64, 2, 3].map(|day| (FIRST_DAY_MS + day * DAY_MS) as i64)
    );

    // A fourth day, read after the policy ran, so its chunk is not
    // compressed.
    let mut recent = Vec::new();
    for n in 0..3u64 {
        let mut event = reading(&format!("spread.source{n}"), 100, 1, MaterialId::new(), n);
        event.id = id_at(3, 1_000 * n, 0);
        recent.push(event);
    }
    admit(&mut conn, &batch(recent.clone())).await;

    let scope = events(&[&root, &next, &later, &recent[0], &recent[2]]);
    operate(&mut conn, Act::Archive, scope.clone(), 16).await;
    assert_eq!(
        compressed(&mut conn).await,
        (13, 51),
        "archiving changes no event row"
    );
    // Each compressed batch has at most four rows.
    sqlx::query("SET timescaledb.max_tuples_decompressed_per_dml_transaction = 4")
        .execute(&mut *conn)
        .await
        .unwrap();
    let ended = operate(&mut conn, Act::Tombstone, scope, 16).await;
    assert!(matches!(ended, Ended::Ok { .. }), "{ended:?}");
    for event in [&root, &next, &later, &outputs[1], &recent[0], &recent[2]] {
        assert_eq!(state(&mut conn, event).await, "tombstoned");
    }
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.events").await,
        48
    );
    // The members' IDs span all four days. Only the four batches that held
    // them were decompressed: three sources' of the first day and the
    // outputs' of the third, fifteen rows.
    assert_eq!(compressed(&mut conn).await, (9, 36));
}

#[devkit::test]
async fn sparse_tombstone_within_one_uuid_prefix(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let material = MaterialId::new();
    // Four full batches in one segment. All IDs are in the same millisecond
    // with the same upper 96 bits. With unknown event time, ID orders them.
    let base = id_at(0, 0, 0).0.as_u128();
    let readings: Vec<_> = (0..4000u64)
        .map(|n| {
            let mut event = Event::build(
                &sinex_model::event_types::operator::LogEntry {
                    written_at: None,
                    label: None,
                    text: format!("sample {n}"),
                },
                "sparse.log",
                Origin::Record {
                    location: RecordLocation {
                        material,
                        record_offset: n,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                *blake3::hash(&n.to_le_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap();
            event.id = sinex_model::EventId(Uuid::from_u128(base + u128::from(n)));
            event
        })
        .collect();
    // Repeated, unordered references still name two readings.
    let scope = events(&[&readings[3990], &readings[10], &readings[10]]);
    let missing = reading("absent", 0, 0, MaterialId::new(), 0);
    let mixed = events(&[&readings[10], &missing, &readings[11]]);
    let input = batch(readings);
    sqlx::query("INSERT INTO core.runs (id, name, host) VALUES ($1, 'test', 'h')")
        .bind(input.run.0)
        .execute(&mut *conn)
        .await
        .unwrap();
    admit(&mut conn, &input).await;
    compress(&mut conn).await;
    assert_eq!(compressed(&mut conn).await, (4, 4000));
    operate(&mut conn, Act::Archive, scope.clone(), 16).await;
    let Ended::Refused(refusals) = operate(&mut conn, Act::Tombstone, mixed, 16).await else {
        panic!("a missing reading and a live reading must refuse the whole request");
    };
    assert_eq!(refusals.len(), 2);
    assert!(
        refusals
            .iter()
            .any(|r| r.member == missing.id.0 && r.reason == "no such reading")
    );
    assert!(
        refusals
            .iter()
            .any(|r| r.reason == "live; archive it first")
    );
    sqlx::query("SET timescaledb.max_tuples_decompressed_per_dml_transaction = 1000")
        .execute(&mut *conn)
        .await
        .unwrap();

    // Silently suppress the second skeleton. Both payload deletes and the
    // first skeleton must roll back even though neither statement errors.
    let op = begin(&mut conn, Act::Tombstone, "agent:test", scope)
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION pg_temp.skip_skeleton() RETURNS trigger LANGUAGE plpgsql AS
           $$ BEGIN RETURN NULL; END $$;
         CREATE TRIGGER skip_skeleton BEFORE INSERT ON core.event_tombstones
           FOR EACH ROW WHEN (NEW.record_offset = 3990) EXECUTE FUNCTION pg_temp.skip_skeleton()",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let failed = drive_on(&mut conn, &op, Progress::default(), 16, &NoDerivations).await;
    assert!(matches!(failed, Err(Error::Invalid(_))), "{failed:?}");
    sqlx::query("DROP TRIGGER skip_skeleton ON core.event_tombstones")
        .execute(&mut *conn)
        .await
        .unwrap();
    assert_eq!(compressed(&mut conn).await, (4, 4000));
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.event_tombstones").await,
        0
    );
    assert_eq!(count(&mut conn, "SELECT events FROM core.runs").await, 4000);
    assert!(saved_progress(&mut conn, op.id).await.unwrap().is_none());

    let ended = drive_on(&mut conn, &op, Progress::default(), 16, &NoDerivations)
        .await
        .unwrap();
    assert!(matches!(ended, Ended::Ok { .. }), "{ended:?}");
    assert_eq!(compressed(&mut conn).await, (2, 2000));
    let gone: Vec<i64> = sqlx::query_scalar(
        "SELECT record_offset FROM core.event_tombstones
         WHERE operation_id=$1 ORDER BY record_offset",
    )
    .bind(op.id.0)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(gone, [10, 3990]);
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.events").await,
        3998
    );
    assert_eq!(count(&mut conn, "SELECT events FROM core.runs").await, 3998);
    assert_eq!(
        count(
            &mut conn,
            "SELECT value FROM core.counters WHERE name='tombstoned'"
        )
        .await,
        2
    );
}
