//! The cost of settling the whole-history recomputes an upgrade leaves
//! owing, on a restored copy of a real store. Ignored by default; run it
//! with `SINEX_MEASURE_DATABASE` naming an upgraded copy, never the live
//! database: it computes every keyed derivation's history into it.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs SINEX_MEASURE_DATABASE, a restored and upgraded copy"]
async fn a_restored_store_settles_its_pending_recomputes() {
    let url = std::env::var("SINEX_MEASURE_DATABASE")
        .expect("set SINEX_MEASURE_DATABASE to a restored, upgraded copy");
    let time_settings = TimeSettings::new("Europe/Warsaw", 4, 0).unwrap();
    let keyed = Catalog::new(&Default::default()).unwrap().keyed;
    let connection = PgConnection::connect(&url).await.unwrap();
    let (handle, queues) = writer::channels();
    let writer = tokio::spawn(writer::run(
        url.clone(),
        writer::claim(connection).await.unwrap(),
        queues,
        Arc::new(Keys::new(&keyed, time_settings.clone())),
        None,
    ));
    let mut probe = PgConnection::connect(&url).await.unwrap();
    let scalar = async |conn: &mut PgConnection, sql: &str| -> i64 {
        sqlx::query_scalar(sql).fetch_one(conn).await.unwrap()
    };
    let pending_before = scalar(
        &mut probe,
        "SELECT count(*) FROM core.operations
         WHERE kind = 'derivation_recompute' AND result IS NULL",
    )
    .await;
    let started = Instant::now();
    let mut runner = DerivationRunner::start_for_test(
        PgConnection::connect(&url).await.unwrap(),
        handle,
        keyed,
        vec![],
        "measure",
        time_settings,
        crate::build_identity::current().unwrap(),
    )
    .await
    .unwrap();
    runner.settle_recomputes().await.unwrap();
    let marked_after = started.elapsed();
    let dirty_marked = scalar(&mut probe, "SELECT count(*) FROM derivation.dirty").await;
    runner.catch_up().await.unwrap();
    let total = started.elapsed();
    let mut per_derivation = BTreeMap::new();
    for (name, counts) in &runner.counts {
        per_derivation.insert(
            name.clone(),
            json!({
                "keys": counts.keys,
                "inputs": counts.inputs,
                "outputs": counts.outputs,
                "admitted": counts.admitted,
                "repeats": counts.repeats,
                "replaced": counts.replaced,
                "read_s": counts.read.as_secs_f64(),
                "compute_s": counts.compute.as_secs_f64(),
            }),
        );
    }
    let report = json!({
        "pending_recomputes_before": pending_before,
        "pending_recomputes_after": scalar(&mut probe,
            "SELECT count(*) FROM core.operations
             WHERE kind = 'derivation_recompute' AND result IS NULL").await,
        "seconds_to_mark": marked_after.as_secs_f64(),
        "keys_marked": dirty_marked,
        "seconds_total": total.as_secs_f64(),
        "dirty_after": scalar(&mut probe, "SELECT count(*) FROM derivation.dirty").await,
        "read_rows": scalar(&mut probe, "SELECT count(*) FROM derivation.reads").await,
        "read_bytes": scalar(&mut probe,
            "SELECT pg_total_relation_size('derivation.reads')").await,
        "derivations": per_derivation,
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    if let Ok(path) = std::env::var("SINEX_MEASURE_REPORT") {
        std::fs::write(path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
    }
    runner.end_runs().await.unwrap();
    drop(runner);
    writer.await.unwrap().unwrap();
}
