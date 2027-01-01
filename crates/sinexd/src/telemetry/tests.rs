use super::*;
use sinex_protocol::Subjects;
use sqlx::Connection;

/// The work feed of a runner that has not computed anything.
fn idle() -> DerivationWork {
    DerivationWork::new(watch::channel(BTreeMap::new()).1)
}

#[devkit::test]
async fn spooled_publisher_position_belongs_to_the_current_confirmed_stream(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, dir.path(), Rotation::default()).unwrap();
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let js = publisher::context(async_nats::connect(nats.url()).await.unwrap());
    let confirmed = subjects.confirmed_stream();
    let broker = (&js, confirmed.as_str());
    publisher::ensure_stream(&mut conn, &js, &subjects)
        .await
        .unwrap();
    let stream = js.get_stream(&confirmed).await.unwrap();
    let previous = publisher::consumer_for(&publisher::stream_instance(&stream));
    sqlx::query("UPDATE core.counters SET value = 3 WHERE name = 'commit_seq'")
        .execute(&mut conn)
        .await
        .unwrap();
    sinex_store::commit_log::set_consumer_position(&mut conn, &previous, 3)
        .await
        .unwrap();
    sinex_store::commit_log::set_consumer_position(&mut conn, "publisher", 1)
        .await
        .unwrap();
    js.delete_stream(&confirmed).await.unwrap();

    let written = sample(
        &mut conn,
        &mut writer,
        broker,
        &[],
        &mut idle(),
        &Default::default(),
    )
    .await
    .unwrap();
    assert!(
        js.get_stream(&confirmed).await.is_err(),
        "sampling created the missing stream"
    );
    publisher::ensure_stream(&mut conn, &js, &subjects)
        .await
        .unwrap();
    let stream = js.get_stream(&confirmed).await.unwrap();
    let active = publisher::consumer_for(&publisher::stream_instance(&stream));
    assert_ne!(previous, active);
    sqlx::query("UPDATE core.counters SET value = 10 WHERE name = 'commit_seq'")
        .execute(&mut conn)
        .await
        .unwrap();
    // A different confirmed stream can already be further ahead.
    sinex_store::commit_log::set_consumer_position(&mut conn, "publisher/OTHER_CONFIRMED/1", 9)
        .await
        .unwrap();
    assert_eq!(
        sample(
            &mut conn,
            &mut writer,
            broker,
            &[],
            &mut idle(),
            &Default::default()
        )
        .await
        .unwrap(),
        written
    );
    sinex_store::commit_log::set_consumer_position(&mut conn, &active, 7)
        .await
        .unwrap();
    assert_eq!(
        sample(
            &mut conn,
            &mut writer,
            broker,
            &[],
            &mut idle(),
            &Default::default()
        )
        .await
        .unwrap(),
        written
    );
    drop(writer);
    let samples = read_samples(dir.path());
    assert_eq!(samples.len(), 3 * written);
    let publishers: Vec<_> = samples
        .iter()
        .filter(|s| s.component == "publisher")
        .collect();
    assert!(publishers[0].name.is_empty() && publishers[0].measures.is_empty());
    assert_eq!(publishers[1].name, active);
    assert!(
        publishers[1].measures.is_empty(),
        "new instance has no checkpoint yet"
    );
    assert_eq!(publishers[2].name, active);
    assert_eq!(publishers[2].measures["position"], 7.0);
    assert_eq!(publishers[2].measures["behind"], 3.0);
}

#[devkit::test]
async fn sampling_reconnects_after_its_database_connection_dies(db: devkit::pg::TestDatabase) {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let js = publisher::context(async_nats::connect(nats.url()).await.unwrap());
    let confirmed = subjects.confirmed_stream();
    let broker = (&js, confirmed.as_str());
    let database = db.url(None);
    let mut conn = PgConnection::connect(&database).await.unwrap();
    publisher::ensure_stream(&mut conn, &js, &subjects)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let mut observer = PgConnection::connect(&database).await.unwrap();
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&mut observer)
        .await
        .unwrap();
    assert!(terminated);
    assert!(conn.ping().await.is_err());
    let dir = tempfile::tempdir().unwrap();
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, dir.path(), Rotation::default()).unwrap();
    assert_eq!(
        sample_reconnecting(
            &mut conn,
            &database,
            &mut writer,
            broker,
            &[],
            &mut idle(),
            &Default::default()
        )
        .await
        .unwrap(),
        3
    );
    let replacement: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_ne!(replacement, pid);
    assert_eq!(
        sample_reconnecting(
            &mut conn,
            &database,
            &mut writer,
            broker,
            &[],
            &mut idle(),
            &Default::default()
        )
        .await
        .unwrap(),
        3
    );
    drop(writer);
    assert_eq!(read_samples(dir.path()).len(), 6);
}

// Read all indexed records, including rotated segments. A reconnect must
// never leave a partial sample or duplicate a component.
fn read_samples(dir: &std::path::Path) -> Vec<Sample> {
    use sinex_source_core::drivers::live_stream::{segment_records, segments};
    let samples: Vec<Sample> = segments(dir)
        .unwrap()
        .into_iter()
        .flat_map(|index| segment_records(dir, index).unwrap())
        .map(|record| serde_json::from_slice(&record.unwrap().bytes).unwrap())
        .collect();
    for round in samples.chunks(3) {
        let parts: Vec<_> = round.iter().map(|s| s.component.as_str()).collect();
        assert_eq!(parts, ["writer", "publisher", "search index"]);
    }
    samples
}
