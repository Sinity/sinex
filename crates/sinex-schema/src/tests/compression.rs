//! Compressed events read back exactly as they were written, on the events
//! table as the schema declares it and under the production compressor
//! setting, through every operation Sinex performs on compressed chunks:
//! the compression policy's own job, tombstone deletes, the policy's
//! recompression of the chunks they leave partial, and the backup's dump
//! restored the way the restore drill restores it; and through decompression.
//!
//! Each comparison is of the multiset of rows, every row encoded by its whole
//! text form (every column, `ts_coided` included) and hashed.
use super::*;
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, TestCaseError, TestRng, TestRunner};
use serde_json::{Value, json};
use sqlx::types::Uuid;
use std::collections::BTreeMap;

/// Production turns this on server-wide (nix/module.nix); it makes the
/// patched compressor close a batch at 64 MiB of one column's values.
const SESSION: &str = "SET TimeZone='UTC'; SET DateStyle='ISO, YMD'; SET IntervalStyle='postgres';
    SET bytea_output='hex'; SET extra_float_digits=1;
    SET timescaledb.enable_compressor_batch_limit=on";

async fn connect(url: &str) -> PgConnection {
    let mut conn = PgConnection::connect(url).await.unwrap();
    conn.execute(SESSION).await.unwrap();
    conn
}

type Rows = Vec<(Uuid, String)>;

/// Every stored row as (id, SHA-256 of the row's text), sorted with
/// duplicates kept.
async fn rows(conn: &mut PgConnection) -> Rows {
    sqlx::query_as(
        "SELECT id, encode(sha256(convert_to(e::text,'UTF8')),'hex') ||
           CASE WHEN e.material_id IS NULL THEN
             coalesce(encode(sha256(convert_to(core.event_parent_ids(e.id)::text,'UTF8')),'hex'), 'missing')
           ELSE '' END
         FROM core.events e ORDER BY 1, 2",
    )
    .fetch_all(conn)
    .await
    .unwrap()
}

/// The rows that differ between two multisets, for the failure message.
fn difference(stage: &str, expected: &Rows, got: &Rows) -> Option<String> {
    if expected == got {
        return None;
    }
    let mut counts: BTreeMap<&(Uuid, String), i64> = BTreeMap::new();
    for row in expected {
        *counts.entry(row).or_default() += 1;
    }
    for row in got {
        *counts.entry(row).or_default() -= 1;
    }
    let missing: Vec<_> = counts.iter().filter(|(_, n)| **n > 0).take(10).collect();
    let unexpected: Vec<_> = counts.iter().filter(|(_, n)| **n < 0).take(10).collect();
    Some(format!(
        "{stage}: {} rows expected, {} read; missing (row, count) {missing:?}; unexpected {unexpected:?}",
        expected.len(),
        got.len()
    ))
}

/// The compression policy's job, run the way the scheduler runs it, and
/// unscheduled so the background scheduler cannot run it concurrently.
pub(super) async fn policy_job(conn: &mut PgConnection) -> i32 {
    let job: i32 = sqlx::query_scalar(
        "SELECT job_id FROM timescaledb_information.jobs
         WHERE proc_name='policy_compression' AND hypertable_schema='core' AND hypertable_name='events'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    sqlx::query("SELECT alter_job($1, scheduled => false)")
        .bind(job)
        .execute(&mut *conn)
        .await
        .unwrap();
    job
}

async fn run_policy(conn: &mut PgConnection, job: i32) {
    conn.execute(format!("CALL run_job({job})").as_str())
        .await
        .unwrap();
}

/// (compressed chunks, all chunks) of the events table.
async fn chunks(conn: &mut PgConnection) -> (i64, i64) {
    sqlx::query_as(
        "SELECT count(*) FILTER (WHERE is_compressed), count(*) FROM timescaledb_information.chunks
         WHERE hypertable_schema='core' AND hypertable_name='events'",
    )
    .fetch_one(conn)
    .await
    .unwrap()
}

async fn decompress(conn: &mut PgConnection) {
    conn.execute("SELECT decompress_chunk(c) FROM show_chunks('core.events') c")
        .await
        .unwrap();
}

/// Deletes these events the way a tombstone does: in one transaction, each
/// statement bounded by the IDs it deletes, so the chunks keep their other
/// batches compressed.
async fn tombstone(conn: &mut PgConnection, ids: &[Uuid]) {
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("SELECT set_config('sinex.tombstone_operation', uuidv7()::text, true)")
        .execute(&mut *tx)
        .await
        .unwrap();
    let mut deleted = 0;
    for id in ids {
        deleted +=
            sqlx::query("DELETE FROM core.events WHERE id = ANY($1) AND id >= $2 AND id <= $2")
                .bind([*id])
                .bind(id)
                .execute(&mut *tx)
                .await
                .unwrap()
                .rows_affected();
    }
    assert_eq!(deleted, ids.len() as u64);
    tx.commit().await.unwrap();
}

/// One generated event, in the form `jsonb_to_recordset` reads.
#[derive(Clone, Debug)]
struct Event {
    day: u8,
    millisecond: u32,
    random: u64,
    segment: u8,
    event_type: u8,
    run: u8,
    origin: Origin,
    output_index: i64,
    ts_orig: Option<(Timestamp, &'static str)>,
    ts_persisted: String,
    commit_seq: i64,
    payload: Value,
    equivalence_key: Option<String>,
    reading_order: i64,
    record_hash: u8,
    record_state: &'static str,
    class: &'static str,
    kind_version: i64,
    validation: &'static str,
    tombstoned: bool,
}

#[derive(Clone, Debug)]
enum Origin {
    Material(u8, i64),
    Parents(Vec<u8>),
}

/// Day chunks: the first UUIDv7 millisecond, and three adjacent days long
/// before the policy's seven days.
const DAYS: [u64; 4] = [0, 20_089, 20_090, 20_091];
const DAY_MS: u64 = 86_400_000;

/// A UUIDv7 in that day's chunk; `index` makes it unique among the case's
/// rows while rows share milliseconds.
fn event_id(day: u8, millisecond: u32, random: u64, index: usize) -> Uuid {
    let ms = DAYS[day as usize] * DAY_MS + u64::from(millisecond);
    let rand_a = random & 0xfff;
    let rand_b = ((random >> 12) << 16 | index as u64) & ((1 << 62) - 1);
    Uuid::from_u128(
        u128::from(ms) << 80
            | 0x7 << 76
            | u128::from(rand_a) << 64
            | 0b10 << 62
            | u128::from(rand_b),
    )
}

/// A small pool, so dictionary-compressed columns repeat values.
fn pooled(kind: u8, n: u8) -> Uuid {
    Uuid::from_u128(
        0x0190_0000_0000_7000_8000_0000_0000_0000 | u128::from(kind) << 40 | u128::from(n),
    )
}

fn record(rows: &[Event], segments: u8) -> Value {
    Value::Array(
        rows.iter()
            .enumerate()
            .map(|(index, e)| {
                let (material_id, record_offset, parents) = match &e.origin {
                    Origin::Material(m, offset) => {
                        (json!(pooled(1, *m)), json!(offset), Value::Null)
                    }
                    Origin::Parents(ps) => (
                        Value::Null,
                        Value::Null,
                        json!(ps.iter().map(|p| pooled(2, *p)).collect::<Vec<_>>()),
                    ),
                };
                let hash = format!("\\x{}", format!("{:02x}", e.record_hash).repeat(32));
                json!({
                    "id": event_id(e.day, e.millisecond, e.random, index),
                    "event_type": format!("synthetic.kind{}", e.event_type),
                    "source": format!("synthetic.source{}", e.segment % segments),
                    "run_id": pooled(0, e.run),
                    "material_id": material_id,
                    "record_offset": record_offset,
                    "output_index": e.output_index,
                    "parents": parents,
                    "ts_orig": e.ts_orig.as_ref().map(|(t, _)| &t.text),
                    "ts_quality": e.ts_orig.as_ref().map_or("unknown", |(_, q)| q),
                    "ts_persisted": e.ts_persisted,
                    "commit_seq": e.commit_seq,
                    "payload": e.payload,
                    "equivalence_key": e.equivalence_key,
                    "reading_order": e.reading_order,
                    "record_hash": hash,
                    "record_state": e.record_state,
                    "class": e.class,
                    "kind_version": e.kind_version,
                    "validation": e.validation,
                })
            })
            .collect(),
    )
}

async fn insert_records(conn: &mut PgConnection, records: &Value) -> Result<(), sqlx::Error> {
    let mut tx = conn.begin().await?;
    sqlx::query(
        "SELECT core.store_event_parents(id, parents)
        FROM jsonb_to_recordset($1) AS r(id uuid, parents uuid[])
        WHERE parents IS NOT NULL",
    )
    .bind(records)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
    "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,
    output_index,ts_orig,ts_quality,ts_persisted,commit_seq,payload,equivalence_key,
    reading_order,record_hash,record_state,class,kind_version,validation)
  SELECT id,event_type,source,run_id,material_id,record_offset,output_index,ts_orig,ts_quality,
    ts_persisted,commit_seq,payload,equivalence_key,reading_order,record_hash,record_state,class,
    kind_version,validation FROM jsonb_to_recordset($1) AS r(id uuid,event_type text,source text,run_id uuid,
    material_id uuid,record_offset bigint,output_index bigint,parents uuid[],ts_orig timestamptz,
    ts_quality text,ts_persisted timestamptz,commit_seq bigint,payload jsonb,equivalence_key text,
    reading_order bigint,record_hash bytea,record_state text,class text,kind_version bigint,
    validation text)")
        .bind(records).execute(&mut *tx).await?;
    tx.commit().await
}

/// Text without NUL, which neither text nor jsonb can hold; sometimes a
/// short piece repeated into a value tens of kilobytes long.
fn text() -> impl Strategy<Value = String> {
    prop_oneof![
        8 => "[^\\x00]{0,24}",
        1 => Just(String::new()),
        1 => ("[^\\x00]{1,4}", 1usize..20_000).prop_map(|(piece, n)| piece.repeat(n)),
    ]
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::from),
        any::<f64>()
            .prop_filter("JSON numbers are finite", |f| f.is_finite())
            .prop_map(Value::from),
        text().prop_map(Value::String),
    ];
    leaf.prop_recursive(3, 24, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..6).prop_map(Value::Array),
            prop::collection::btree_map(text(), inner, 0..6)
                .prop_map(|m| Value::Object(m.into_iter().collect())),
        ]
    })
}

fn payload() -> impl Strategy<Value = Value> {
    prop::collection::btree_map(text(), json_value(), 0..6)
        .prop_map(|m| Value::Object(m.into_iter().collect()))
}

#[derive(Clone, Debug)]
struct Timestamp {
    text: String,
    compressible: bool,
}

const EDGE_TIMES: &[(&str, bool)] = &[
    ("infinity", true),
    ("-infinity", true),
    ("4714-11-24 00:00:00+00 BC", true),
    ("294247-01-01 23:59:59.999998+00", true),
    ("294247-01-02 00:59:59.999999+01", true),
    ("294247-01-01 23:59:59.999999+00", true),
    ("294247-01-02 00:00:00+00", false),
    ("294247-01-01 23:00:00-01", false),
    ("294276-12-31 23:59:59.999999+00", false),
];

/// PostgreSQL's entire Julian day range, sampled more densely in the
/// final 30 years. The first refused instant starts Julian day 109192571.
fn timestamp() -> impl Strategy<Value = Timestamp> {
    const FIRST_REFUSED_DAY: i32 = 109_192_571;
    const LAST_DAY: i32 = 109_203_527;
    prop_oneof![
        1 => prop::sample::select(EDGE_TIMES).prop_map(|(text, compressible)|
            Timestamp { text: text.to_owned(), compressible }),
        3 => (prop_oneof![0..=LAST_DAY, FIRST_REFUSED_DAY..=LAST_DAY], 0..24, 0..60, 0..60, 0..1_000_000)
            .prop_map(|(day, h, m, s, us)| Timestamp {
                text: format!("J{day} {h:02}:{m:02}:{s:02}.{us:06}+00"),
                compressible: day < FIRST_REFUSED_DAY,
            }),
        3 => (1u32..=9999, 1u32..=12, 1u32..=28, 0u32..24, 0u32..60, 0u32..60, 0u32..1_000_000, -14i32..=14)
            .prop_map(|(y, mo, d, h, mi, s, us, offset)| Timestamp {
                text: format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}{offset:+03}:00"),
                compressible: true,
            }),
    ]
}

/// Values from `min`: the bounds, a few small ones and any between.
fn extreme_i64(min: i64) -> impl Strategy<Value = i64> {
    let small = min.max(0);
    prop_oneof![
        1 => Just(min),
        1 => Just(i64::MAX),
        1 => small..small + 4,
        3 => min..=i64::MAX,
    ]
}

fn one_of(values: &'static [&'static str]) -> impl Strategy<Value = &'static str> {
    prop::sample::select(values)
}

fn event() -> impl Strategy<Value = Event> {
    let time_qualities: Vec<&'static str> = TimeQuality::VALUES
        .iter()
        .copied()
        .filter(|q| *q != "unknown")
        .collect();
    let identity = (
        0u8..4,
        prop_oneof![
            Just(0u32),
            Just(DAY_MS as u32 - 1),
            Just(1u32),
            0..DAY_MS as u32
        ],
        any::<u64>(),
        any::<u8>(),
        0u8..2,
        0u8..4,
    );
    let origin = prop_oneof![
        (0u8..6, extreme_i64(0)).prop_map(|(m, offset)| Origin::Material(m, offset)),
        prop::collection::vec(0u8..8, 1..4).prop_map(Origin::Parents),
    ];
    let times = (
        prop::option::weighted(0.8, (timestamp(), prop::sample::select(time_qualities))),
        timestamp().prop_map(|time| time.text),
        extreme_i64(i64::MIN),
        extreme_i64(i64::MIN),
    );
    let content = (
        payload(),
        prop::option::weighted(0.6, text()),
        0u8..4,
        one_of(RecordState::VALUES),
        one_of(Class::VALUES),
        extreme_i64(1),
        one_of(sinex_model::Validation::VALUES),
        prop::bool::weighted(0.25),
    );
    (identity, origin, extreme_i64(0), times, content).prop_map(
        |(
            (day, millisecond, random, segment, event_type, run),
            origin,
            output_index,
            (ts_orig, ts_persisted, commit_seq, reading_order),
            (
                payload,
                equivalence_key,
                record_hash,
                record_state,
                class,
                kind_version,
                validation,
                tombstoned,
            ),
        )| Event {
            day,
            millisecond,
            random,
            segment,
            event_type,
            run,
            origin,
            output_index,
            ts_orig,
            ts_persisted,
            commit_seq,
            payload,
            equivalence_key,
            reading_order,
            record_hash,
            record_state,
            class,
            kind_version,
            validation,
            tombstoned,
        },
    )
}

/// The seed comes from `SINEX_COMPRESSION_SEED` (64 hex digits) when set,
/// so a failure reproduces; otherwise each run draws a new one.
fn seed() -> [u8; 32] {
    match std::env::var("SINEX_COMPRESSION_SEED") {
        Ok(hex) => {
            let bytes: Vec<u8> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("seed is hex"))
                .collect();
            bytes.try_into().expect("seed is 32 bytes")
        }
        Err(_) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            *blake3::hash(format!("{now}/{}", std::process::id()).as_bytes()).as_bytes()
        }
    }
}

/// Generated events in a few day chunks, between one segment and dozens,
/// with every nullable column sometimes null, extreme and duplicate values,
/// and large text: the multiset of rows is unchanged by the policy's
/// compression, by tombstones on the compressed chunks, by the policy's
/// recompression of those partial chunks, by decompression, and by
/// compressing again. `PROPTEST_CASES` raises the number of cases for a
/// longer run.
#[devkit::test(multi_thread)]
async fn generated_events_read_back_exactly_through_compression() {
    // Property cases block on this runtime from proptest's thread, so the
    // test needs a multi-threaded runtime and takes its database directly.
    let db = devkit::pg::test_database().unwrap();
    let mut conn = connect(&db.url(None)).await;
    let job = policy_job(&mut conn).await;
    let conn = tokio::sync::Mutex::new(conn);
    let rt = tokio::runtime::Handle::current();
    let seed = seed();
    let cases = match std::env::var("PROPTEST_CASES") {
        Ok(n) => n.parse().expect("PROPTEST_CASES is a number"),
        Err(_) => 32,
    };
    let mut runner = TestRunner::new_with_rng(
        Config {
            cases,
            max_shrink_iters: 64,
            failure_persistence: None,
            ..Config::default()
        },
        TestRng::from_seed(RngAlgorithm::ChaCha, &seed),
    );
    let strategy = (1u8..=24, prop::collection::vec(event(), 1..80));
    let result = runner.run(&strategy, |(segments, mut events)| {
        // Include every boundary on every run, independently of the seed.
        let fixture = events[0].clone();
        events.push(Event { ts_orig: None, ..fixture.clone() });
        events.extend(EDGE_TIMES.iter().map(|&(text, compressible)| Event {
            ts_orig: Some((Timestamp { text: text.into(), compressible }, "intrinsic")),
            ..fixture.clone()
        }));
        let input = record(&events, segments);
        let failure = tokio::task::block_in_place(|| {
            rt.block_on(async {
                let mut conn = conn.lock().await;
                let conn = &mut *conn;
                conn.execute("TRUNCATE core.events, core.event_parent_block, core.parent_block")
                    .await.unwrap();
                let mut accepted = Vec::new();
                let mut tombstoned = Vec::new();
                for (event, row) in events.iter().zip(input.as_array().unwrap()) {
                    if event.ts_orig.as_ref().is_none_or(|(time, _)| time.compressible) {
                        accepted.push(row);
                        if event.tombstoned {
                            tombstoned.push(row["id"].as_str().unwrap().parse().unwrap());
                        }
                    } else {
                        let result = insert_records(conn, &json!([row])).await;
                        if !matches!(&result, Err(sqlx::Error::Database(e))
                            if e.code().as_deref() == Some("23514")
                                && e.constraint() == Some("compressible_event_time"))
                        {
                            return Some(format!("expected event time CHECK for {}: {result:?}", row["ts_orig"]));
                        }
                    }
                }
                let accepted = json!(accepted);
                if let Err(error) = insert_records(conn, &accepted).await {
                    return Some(format!("inserting accepted rows: {error}"));
                }
                let different_times: Vec<Uuid> = sqlx::query_scalar(
                    "SELECT id FROM jsonb_to_recordset($1) AS expected(id uuid, ts_orig timestamptz, ts_quality text)
                     FULL JOIN core.events e USING (id)
                     WHERE expected.id IS NULL OR e.id IS NULL
                        OR (expected.ts_orig, expected.ts_quality) IS DISTINCT FROM (e.ts_orig, e.ts_quality)",
                )
                .bind(&accepted)
                .fetch_all(&mut *conn)
                .await
                .unwrap();
                if !different_times.is_empty() {
                    return Some(format!("admission changed event times, qualities or identities: {different_times:?}"));
                }
                let mut expected = rows(conn).await;
                let all = chunks(conn).await.1;
                run_policy(conn, job).await;
                assert_eq!(
                    chunks(conn).await,
                    (all, all),
                    "the policy compressed every chunk"
                );
                if let Some(d) =
                    difference("after the policy compressed", &expected, &rows(conn).await)
                {
                    return Some(d);
                }
                if !tombstoned.is_empty() {
                    tombstone(conn, &tombstoned).await;
                    expected.retain(|(id, _)| !tombstoned.contains(id));
                    if let Some(d) = difference("after tombstones", &expected, &rows(conn).await) {
                        return Some(d);
                    }
                    run_policy(conn, job).await;
                    if let Some(d) = difference(
                        "after the policy recompressed",
                        &expected,
                        &rows(conn).await,
                    ) {
                        return Some(d);
                    }
                }
                decompress(conn).await;
                assert_eq!(chunks(conn).await.0, 0);
                if let Some(d) = difference("after decompression", &expected, &rows(conn).await) {
                    return Some(d);
                }
                run_policy(conn, job).await;
                difference("after compressing again", &expected, &rows(conn).await)
            })
        });
        match failure {
            None => Ok(()),
            Some(d) => Err(TestCaseError::fail(format!(
                "{d}\nrows ({segments} segments): {input}"
            ))),
        }
    });
    if let Err(error) = result {
        let seed: String = seed.iter().map(|b| format!("{b:02x}")).collect();
        panic!(
            "compression round trip failed; reproduce with SINEX_COMPRESSION_SEED={seed}\n{error}"
        );
    }
}

const PREDECESSOR: i32 = 67;

async fn before_event_time_check(conn: &mut PgConnection) {
    event_layout_before_time_check(conn).await;
    sqlx::query("UPDATE sinex_schema.applied SET version = $1, declaration_hash = NULL")
        .bind(PREDECESSOR)
        .execute(conn)
        .await
        .unwrap();
}

async fn insert_event_time(conn: &mut PgConnection, day: u8, at: &str) {
    sqlx::query(
        "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,
                                  ts_orig,ts_quality,commit_seq,payload,reading_order,record_hash)
         VALUES ($1,'synthetic.kind','synthetic.source',$1,$1,0,$2::text::timestamptz,
                 'intrinsic',1,'{}',1,sha256('synthetic'))",
    )
    .bind(event_id(day, 0, 0, 0))
    .bind(at)
    .execute(conn)
    .await
    .unwrap();
}

async fn stored_time_bounds(conn: &mut PgConnection) -> Vec<(i32, i64, i64, bool)> {
    sqlx::query_as(
        "SELECT s.chunk_id,s.range_start,s.range_end,s.valid
         FROM _timescaledb_catalog.chunk_column_stats s
         JOIN _timescaledb_catalog.hypertable h ON h.id = s.hypertable_id
         WHERE h.schema_name = 'core' AND h.table_name = 'events'
           AND s.column_name = 'ts_orig' AND s.chunk_id IS NOT NULL
         ORDER BY s.chunk_id",
    )
    .fetch_all(conn)
    .await
    .unwrap()
}

async fn event_time_rows(conn: &mut PgConnection) -> Vec<Value> {
    sqlx::query_scalar("SELECT to_jsonb(e) - 'parents' FROM core.events e ORDER BY id")
        .fetch_all(conn)
        .await
        .unwrap()
}

#[devkit::test]
async fn event_time_upgrade_keeps_rows_and_chunk_skipping(db: devkit::pg::TestDatabase) {
    let mut conn = connect(&db.url(None)).await;
    let job = policy_job(&mut conn).await;
    let fresh = catalog(&mut conn).await.unwrap();
    before_event_time_check(&mut conn).await;
    insert_event_time(&mut conn, 0, "2020-01-01 00:00:00+00").await;
    run_policy(&mut conn, job).await;
    insert_event_time(&mut conn, 1, "294247-01-01 23:59:59.999999+00").await;
    assert_eq!(chunks(&mut conn).await, (1, 2));
    let before = event_time_rows(&mut conn).await;
    let bounds = stored_time_bounds(&mut conn).await;
    assert!(bounds.iter().any(|&(_, start, end, valid)| {
        valid && start == 1_577_836_800_000_000 && end == start + 1
    }));

    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: PREDECESSOR,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    assert_eq!(event_time_rows(&mut conn).await, before);
    assert_eq!(chunks(&mut conn).await, (1, 2));
    assert_eq!(stored_time_bounds(&mut conn).await, bounds);
    run_policy(&mut conn, job).await;
    assert_eq!(chunks(&mut conn).await, (2, 2));
    assert_eq!(event_time_rows(&mut conn).await, before);
}

#[devkit::test]
async fn event_time_upgrade_rolls_back_on_stored_outliers(db: devkit::pg::TestDatabase) {
    let mut conn = connect(&db.url(None)).await;
    let job = policy_job(&mut conn).await;
    before_event_time_check(&mut conn).await;
    for compressed in [false, true] {
        if compressed {
            // Reproduce a compressed outlier from a store that had no bounds
            // when it compressed this chunk.
            conn.execute("SELECT disable_chunk_skipping('core.events', 'ts_orig')")
                .await
                .unwrap();
        }
        insert_event_time(&mut conn, 0, "294247-01-02 00:00:00+00").await;
        if compressed {
            run_policy(&mut conn, job).await;
            conn.execute("SELECT enable_chunk_skipping('core.events', 'ts_orig')")
                .await
                .unwrap();
        }
        let before = event_time_rows(&mut conn).await;
        let predecessor = catalog(&mut conn).await.unwrap();
        let layout = (i64::from(compressed), 1);
        assert_eq!(chunks(&mut conn).await, layout);

        let error = apply(&mut conn).await.unwrap_err().to_string();
        assert!(
            error.contains("check constraint \"compressible_event_time\"")
                && error.contains("is violated by some row"),
            "{error}"
        );
        assert_eq!(applied_version(&mut conn).await, Some(PREDECESSOR));
        assert_eq!(catalog(&mut conn).await.unwrap(), predecessor);
        assert_eq!(event_time_rows(&mut conn).await, before);
        assert_eq!(chunks(&mut conn).await, layout);
        conn.execute("TRUNCATE core.events").await.unwrap();
    }
}

/// The shapes that reach the byte limit of the batch-bytes patch, at sizes
/// the compressor sees in production: a payload over 64 MiB followed by
/// small ones, an equivalence key over 64 MiB followed by a null one, two
/// alternating 1 MiB payloads that stay dictionary-compressed across
/// batches closed by bytes, 1 MiB distinct payloads with every nullable
/// column null, more rows in one segment than a batch's row count can
/// express, a segment of one row and hundreds of small segments.
const SHAPES: &str = "CREATE FUNCTION pg_temp.v7(ms bigint, n bigint) RETURNS uuid LANGUAGE sql
  AS $$ SELECT (lpad(to_hex(ms),12,'0') || '7000' || '8' || lpad(to_hex(n),15,'0'))::uuid $$;
INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,
    commit_seq,payload,equivalence_key,reading_order,record_hash)
  SELECT pg_temp.v7(1732406400000 + s.ms, n), s.event_type, s.source,
    '01900000-0000-7000-8000-000000000001', '01900000-0000-7000-8000-000000000002', n,
    timestamptz '2024-11-24 00:00:00+00' + n * interval '1 second', 'captured',
    shape.ms * 100000 + n, s.payload, s.equivalence_key, n,
    decode(md5(n::text) || md5(s.source || n), 'hex')
  FROM (VALUES
    (1, 'synthetic.oversized', 'synthetic.payload', 1, 6),
    (2, 'synthetic.oversized', 'synthetic.key', 1, 3),
    (3, 'synthetic.repeated', 'synthetic.dictionary', 1, 130),
    (5, 'synthetic.long', 'synthetic.segment', 1, 33000),
    (6, 'synthetic.single', 'synthetic.row', 1, 1),
    (7, 'synthetic.many', 'synthetic.segments', 1, 900)
  ) AS shape(ms, event_type, source, first, last)
  CROSS JOIN LATERAL generate_series(shape.first, shape.last) n
  CROSS JOIN LATERAL (SELECT
    shape.ms + CASE WHEN shape.ms = 5 THEN 86400000 ELSE 0 END AS ms,
    shape.event_type,
    CASE WHEN shape.ms = 7 THEN shape.source || (n % 300) ELSE shape.source END AS source,
    CASE
      WHEN shape.ms = 1 AND n = 1 THEN jsonb_build_object('text', repeat('a', 70 * 1024 * 1024))
      WHEN shape.ms = 3 THEN jsonb_build_object('text', repeat(CASE WHEN n % 2 = 0 THEN 'x' ELSE 'y' END, 1024 * 1024))
      ELSE jsonb_build_object('n', n)
    END AS payload,
    CASE
      WHEN shape.ms = 1 THEN NULL
      WHEN shape.ms = 2 AND n = 1 THEN repeat('k', 68 * 1024 * 1024)
      WHEN shape.ms = 2 AND n = 2 THEN NULL
      WHEN shape.ms = 3 THEN CASE WHEN n % 2 = 0 THEN 'even' ELSE 'odd' END
      ELSE 'key' || (n % 7)
    END AS equivalence_key) s;
SELECT core.store_event_parents(pg_temp.v7(1732406400004, n), ARRAY[pg_temp.v7(1732406400000, n)])
  FROM generate_series(1, 70) n;
INSERT INTO core.events(id,event_type,source,run_id,ts_quality,commit_seq,payload,
    reading_order,record_hash)
  SELECT pg_temp.v7(1732406400004, n), 'synthetic.nulls', 'synthetic.unknown_time',
    '01900000-0000-7000-8000-000000000001', 'unknown', n,
    jsonb_build_object('text', repeat(md5(n::text), 32768)), n, decode(md5(n::text) || md5(n::text), 'hex')
  FROM generate_series(1, 70) n";

async fn compressed_tables(conn: &mut PgConnection) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = '_timescaledb_internal' AND c.relname LIKE '%chunk_compressed' AND c.relkind = 'r'",
    )
    .fetch_all(conn)
    .await
    .unwrap()
}

/// Batch row counts of one segment, smallest first.
async fn batches(conn: &mut PgConnection, source: &str) -> Vec<i32> {
    let mut counts = Vec::new();
    for table in compressed_tables(conn).await {
        counts.extend(
            sqlx::query_scalar::<_, i32>(&format!(
                "SELECT _ts_meta_count FROM {table} WHERE source = $1"
            ))
            .bind(source)
            .fetch_all(&mut *conn)
            .await
            .unwrap(),
        );
    }
    counts.sort();
    counts
}

/// The compression algorithms of one segment's payload batches.
async fn payload_algorithms(conn: &mut PgConnection, source: &str) -> Vec<String> {
    let mut algorithms = Vec::new();
    for table in compressed_tables(conn).await {
        algorithms.extend(
            sqlx::query_scalar::<_, String>(&format!(
                "SELECT DISTINCT (_timescaledb_functions.compressed_data_info(payload)).algorithm::text
                 FROM {table} WHERE source = $1"
            ))
            .bind(source)
            .fetch_all(&mut *conn)
            .await
            .unwrap(),
        );
    }
    algorithms
}

/// The production dump (`sinexd` backup: custom format, zstd, without the
/// key table's and search index's rows) restored into an empty prepared
/// database the way the restore drill restores it.
pub(super) async fn dump_and_restore(db: &devkit::pg::TestDatabase) -> String {
    let dump = std::process::Command::new("pg_dump")
        .args([
            "--no-password",
            "--format=custom",
            "--compress=zstd:level=3",
            "--exclude-table-data=privacy.data_keys",
            "--exclude-table-data=core.search_text",
            "--dbname",
            &db.url(None),
        ])
        .output()
        .unwrap();
    assert!(
        dump.status.success(),
        "{}",
        String::from_utf8_lossy(&dump.stderr)
    );
    // Named after the held slot, so no other test uses it; a failed run's
    // copy is replaced by the next run in the slot.
    let name = format!("{}_restored", db.name);
    db.sql(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        .unwrap();
    db.sql(&format!("CREATE DATABASE {name}")).unwrap();
    let url = db
        .url(None)
        .replacen(&format!("/{}?", db.name), &format!("/{name}?"), 1);
    let mut target = PgConnection::connect(&url).await.unwrap();
    let owner: String = sqlx::query_scalar("SELECT current_user::text")
        .fetch_one(&mut target)
        .await
        .unwrap();
    crate::prepare(&mut target, &owner).await.unwrap();
    target
        .execute("SELECT timescaledb_pre_restore()")
        .await
        .unwrap();
    let mut child = std::process::Command::new("pg_restore")
        .args(["--exit-on-error", "--dbname", &url])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    std::io::Write::write_all(&mut child.stdin.take().unwrap(), &dump.stdout).unwrap();
    let result = child.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    target
        .execute("SELECT timescaledb_post_restore()")
        .await
        .unwrap();
    target.close().await.unwrap();
    url
}

#[devkit::test]
async fn byte_limited_batches_read_back_exactly_through_compression_and_restore() {
    let db = devkit::pg::large_test_database().unwrap();
    let mut conn = connect(&db.url(None)).await;
    let job = policy_job(&mut conn).await;
    let mut tx = conn.begin().await.unwrap();
    tx.execute(SHAPES).await.unwrap();
    tx.commit().await.unwrap();
    let mut expected = rows(&mut conn).await;
    assert_eq!(expected.len(), 6 + 3 + 130 + 33_000 + 1 + 900 + 70);
    run_policy(&mut conn, job).await;
    assert_eq!(chunks(&mut conn).await, (2, 2));
    // The byte limit closed these batches: the oversized payload alone, the
    // repeated values every 64 MiB, the null-column rows likewise.
    assert_eq!(batches(&mut conn, "synthetic.payload").await, [1, 5]);
    let repeated = batches(&mut conn, "synthetic.dictionary").await;
    assert!(
        repeated.len() >= 3 && repeated.iter().sum::<i32>() == 130,
        "{repeated:?}"
    );
    let nulls = batches(&mut conn, "synthetic.unknown_time").await;
    assert!(
        nulls.len() >= 2 && nulls.iter().sum::<i32>() == 70,
        "{nulls:?}"
    );
    let long = batches(&mut conn, "synthetic.segment").await;
    assert!(
        long.len() >= 33 && long.iter().all(|n| *n <= 1000),
        "{long:?}"
    );
    assert_eq!(
        payload_algorithms(&mut conn, "synthetic.dictionary").await,
        ["DICTIONARY"]
    );
    let stages = [
        "after the policy compressed",
        "after tombstones",
        "after the policy recompressed",
        "after decompression",
        "after compressing again",
    ];
    if let Some(d) = difference(stages[0], &expected, &rows(&mut conn).await) {
        panic!("{d}");
    }
    let tombstoned: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM core.events WHERE (source = 'synthetic.payload' AND record_offset = 3)
           OR (source = 'synthetic.key' AND record_offset = 3)
           OR (source = 'synthetic.dictionary' AND record_offset IN (5, 6))
           OR (source = 'synthetic.unknown_time' AND commit_seq = 10)
           OR (source = 'synthetic.segment' AND record_offset % 1000 = 0)",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(tombstoned.len(), 1 + 1 + 2 + 1 + 33);
    tombstone(&mut conn, &tombstoned).await;
    expected.retain(|(id, _)| !tombstoned.contains(id));
    if let Some(d) = difference(stages[1], &expected, &rows(&mut conn).await) {
        panic!("{d}");
    }
    run_policy(&mut conn, job).await;
    if let Some(d) = difference(stages[2], &expected, &rows(&mut conn).await) {
        panic!("{d}");
    }
    decompress(&mut conn).await;
    assert_eq!(chunks(&mut conn).await, (0, 2));
    if let Some(d) = difference(stages[3], &expected, &rows(&mut conn).await) {
        panic!("{d}");
    }
    run_policy(&mut conn, job).await;
    assert_eq!(chunks(&mut conn).await, (2, 2));
    if let Some(d) = difference(stages[4], &expected, &rows(&mut conn).await) {
        panic!("{d}");
    }

    let restored = dump_and_restore(&db).await;
    let mut target = connect(&restored).await;
    assert_eq!(
        chunks(&mut target).await,
        (2, 2),
        "the restored chunks stay compressed"
    );
    if let Some(d) = difference(
        "after dump and restore",
        &expected,
        &rows(&mut target).await,
    ) {
        panic!("{d}");
    }
    decompress(&mut target).await;
    if let Some(d) = difference(
        "after decompressing the restored copy",
        &expected,
        &rows(&mut target).await,
    ) {
        panic!("{d}");
    }
    target.close().await.unwrap();
    db.sql(&format!("DROP DATABASE {}_restored WITH (FORCE)", db.name))
        .unwrap();
}
