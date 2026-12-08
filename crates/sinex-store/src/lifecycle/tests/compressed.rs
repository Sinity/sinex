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
    // As in production, a statement that decompresses more rows than the
    // limit fails; the two consecutive readings' batches hold eight.
    sqlx::query("SET timescaledb.max_tuples_decompressed_per_dml_transaction = 8")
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

#[test]
fn a_delete_covers_one_chunk_and_on_a_compressed_one_consecutive_ids() {
    let id = |ms: u64, counter: u64, random: u32| {
        Uuid::from_u128(
            u128::from(ms) << 80
                | 0x7 << 76
                | 0b10 << 62
                | u128::from(counter) << 32
                | u128::from(random),
        )
    };
    // Chunks ending at 100 ms (compressed), 200 ms (not) and 300 ms
    // (compressed).
    let chunks = [(100, true), (200, false), (300, true)];
    let ids = [
        // Made one after the other; then one made later in the same
        // millisecond, and one in the next.
        id(5, 10, 7),
        id(5, 10, 9),
        id(5, 11, 3),
        id(5, 12, 8),
        id(5, 14, 0),
        id(6, 0, 0),
        // The second chunk starts at the first one's end.
        id(100, 0, 0),
        id(150, 9, 0),
        id(199, 0, 0),
        // The third chunk: two made one after the other.
        id(200, 0, 1),
        id(200, 1, 1),
        // Past every chunk listed.
        id(300, 0, 0),
        id(300, 5, 0),
    ];
    assert_eq!(
        bytes::delete_groups(&ids, &chunks),
        [
            &ids[..4],
            &ids[4..5],
            &ids[5..6],
            &ids[6..9],
            &ids[9..11],
            &ids[11..12],
            &ids[12..]
        ]
    );
    // A long stretch on a compressed chunk is split so no statement covers
    // more than a hundred events; on a chunk that is not, it is one.
    let long: Vec<Uuid> = (0..250).map(|n| id(5, n, 1)).collect();
    let sizes = |chunks: &[(i64, bool)]| -> Vec<usize> {
        bytes::delete_groups(&long, chunks)
            .into_iter()
            .map(<[Uuid]>::len)
            .collect()
    };
    assert_eq!(sizes(&[(100, true)]), [100, 100, 50]);
    assert_eq!(sizes(&[(100, false)]), [250]);
}
