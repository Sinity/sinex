use super::*;
use crate::api::Problem;
use sinex_model::event_types::telemetry::SinexTelemetry;

fn sample_event(sample: SinexTelemetry) -> Event {
    Event::build(
        &sample,
        "sinex.telemetry",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(&serde_json::to_vec(&sample).unwrap()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn sample(at: Timestamp, position: i64, behind: i64) -> Event {
    sample_event(SinexTelemetry {
        component: "search index".into(),
        name: String::new(),
        sampled_at: at,
        measures: [
            ("position".into(), position as f64),
            ("behind".into(), behind as f64),
        ]
        .into(),
    })
}

async fn status(w: &World) -> Value {
    let (status, body) = surface::status_call(w, Some(READ), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["value"].clone()
}

fn export(name: &str) -> sinex_store::registry::Source {
    sinex_store::registry::Source {
        name: name.into(),
        shapes: vec!["snapshot".into()],
        version: 1,
        event_types: vec!["command.executed".into()],
        purpose: "Synthetic import".into(),
        expect: sinex_model::Expectation::Export,
        expires_after: None,
    }
}

/// A brief report must say what the full one says, including why Sinex is
/// not healthy and what each source last recorded.
#[devkit::test]
async fn a_brief_status_is_part_of_the_full_one(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let source = export("synthetic.export");
    sinex_store::registry::write_sources(&mut world.reads.acquire().await.unwrap(), &[source])
        .await
        .unwrap();
    let full = status(&world).await;
    let (code, body) = surface::status_call(&world, Some(READ), json!({"brief": true})).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let brief = &body["value"];

    let mut fields: Vec<_> = brief.as_object().unwrap().keys().collect();
    fields.sort();
    assert_eq!(fields, ["reasons", "source_states", "sources", "verdict"]);
    for field in ["reasons", "source_states", "verdict"] {
        assert_eq!(brief[field], full[field], "{field}");
    }
    let sources = brief["sources"].as_array().unwrap();
    assert_eq!(sources.len(), full["sources"].as_array().unwrap().len());
    assert_eq!(sources[0]["binding"], "synthetic.export");
    assert_eq!(sources[0]["state"], "unavailable");
    for (source, whole) in sources.iter().zip(full["sources"].as_array().unwrap()) {
        assert_eq!(source.as_object().unwrap().len(), 3);
        for (field, value) in source.as_object().unwrap() {
            assert_eq!(value, &whole[field], "{field}");
        }
    }
}

fn search(status: &Value) -> &Value {
    status["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|consumer| consumer["name"] == "search index")
        .unwrap()
}

/// Unrelated history must not add tuple visits to a status request.
#[devkit::test]
async fn status_runs_no_count_over_events(db: devkit::pg::TestDatabase) {
    async fn add_events(world: &World, from: i64, count: i64) {
        sqlx::query(
            "WITH added AS (
                 INSERT INTO core.events
                 (id,event_type,source,run_id,material_id,record_offset,ts_quality,
                  commit_seq,payload,reading_order,record_hash,class)
                 SELECT uuidv7(),'fixture.unrelated','fixture.history',uuidv7(),uuidv7(),
                        0,'unknown',n,'{}'::jsonb,1,decode(repeat('01',32),'hex'),'open'
                 FROM generate_series($1::bigint, $1::bigint + $2::bigint - 1) AS n
                 RETURNING commit_seq
             )
             UPDATE core.counters SET value=(SELECT max(commit_seq) FROM added)
             WHERE name='commit_seq'",
        )
        .bind(from)
        .bind(count)
        .execute(&world.reads)
        .await
        .unwrap();
        sqlx::query("ANALYZE core.events")
            .execute(&world.reads)
            .await
            .unwrap();
    }
    // Status runs several transactions. Only this pool backend reads the
    // private chunks, and it publishes its own counters before each sample.
    // Count index entries as well, so an index-only count is visible.
    async fn visits(world: &World) -> i64 {
        let mut conn = world.reads.acquire().await.unwrap();
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query_scalar(
            "WITH chunks AS (SELECT show_chunks('core.events') AS relid)
             SELECT (SELECT sum(seq_tup_read) FROM pg_stat_user_tables JOIN chunks USING (relid))::bigint
                  + (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes JOIN chunks USING (relid))::bigint",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap()
    }

    async fn status_cost(world: &World, events: i64) -> i64 {
        let before = visits(world).await;
        assert_eq!(status(world).await["commit_seq"], events);
        let after = visits(world).await;
        // The same backend must observe a full scan of the same population.
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
            .fetch_one(&world.reads)
            .await
            .unwrap();
        assert_eq!(count, events);
        assert!(visits(world).await - after >= events);
        after - before
    }

    let mut world = world_with_reads(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(1),
    )
    .await;
    // Join the commit-log reader before adding history so it cannot contribute
    // a background scan or a delayed flush to either measurement.
    world._stop.send_replace(true);
    world
        .read_model_task
        .take()
        .unwrap()
        .await
        .unwrap()
        .unwrap();
    add_events(&world, 1, 4096).await;
    let small = status_cost(&world, 4096).await;
    add_events(&world, 4097, 4096).await;
    assert_eq!(
        status_cost(&world, 8192).await,
        small,
        "event tuples read by status with 4096 and 8192 events"
    );
}

#[devkit::test]
async fn status_degraded_when_search_position_stalls(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let now = Timestamp::now();
    admit_events(
        &world,
        [600, 200, 1]
            .into_iter()
            .map(|seconds| {
                sample(
                    Timestamp(now.0 - time::Duration::seconds(seconds)),
                    100,
                    2_620_985,
                )
            })
            .collect(),
    )
    .await;
    let status = status(&world).await;
    assert_eq!(status["verdict"]["state"], "degraded", "{status}");
    assert_eq!(search(&status)["state"], "stalled", "{status}");
    assert_eq!(search(&status)["position"], 100);
    assert_eq!(search(&status)["last_advanced"], Value::Null);
    let reason = status["verdict"]["reason"].as_str().unwrap();
    assert!(
        reason.starts_with("search index: 2,620,985 behind, not advanced since "),
        "{reason}"
    );
    assert_eq!(status["reasons"][0], reason);
}

#[devkit::test]
async fn status_derivation_backlog_counts_only_unprocessed_inputs(db: devkit::pg::TestDatabase) {
    use sinex_model::{EventPayload, event_types::CommandImported};
    const NAME: &str = "synthetic.per-event";
    let world = world(db).await;
    let mut connection = world.reads.acquire().await.unwrap();
    sinex_store::registry::register_derivation(
        &mut connection,
        &sinex_store::registry::Derivation {
            name: NAME.into(),
            kind: "per_event",
            version: 1,
            inputs: vec![CommandExecuted::EVENT_TYPE.into()],
            outputs: vec![],
        },
    )
    .await
    .unwrap();
    let input = |text: &str| {
        Event::build(
            &CommandImported {
                command: text.into(),
                hostname: "fixture".into(),
                started_at: None,
                header_elapsed: None,
                paths: vec![],
                n: 0,
            },
            "synthetic.history",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            *blake3::hash(text.as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap()
    };
    let processed = input("processed input");
    let id = processed.id.0;
    admit_events(&world, vec![processed]).await;
    let position: i64 = sqlx::query_scalar("SELECT commit_seq FROM core.events WHERE id = $1")
        .bind(id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    sqlx::query("INSERT INTO core.consumer_positions (consumer, commit_seq) VALUES ('derivation/' || $1, $2)")
        .bind(NAME)
        .bind(position)
        .execute(&mut *connection)
        .await
        .unwrap();
    admit(&world, &["unrelated reading"], 0).await;

    let now = Timestamp::now();
    let legacy = sample_event(SinexTelemetry {
        component: "derivation".into(),
        name: NAME.into(),
        sampled_at: Timestamp(now.0 - time::Duration::minutes(12)),
        measures: [
            ("position".into(), position as f64),
            ("behind".into(), 99.0),
        ]
        .into(),
    });
    admit_events(&world, vec![legacy]).await;
    let sample_series = |reading: sinex_store::telemetry::Reading, seconds: &[i64]| {
        seconds
            .iter()
            .map(|seconds| {
                sample_event(SinexTelemetry {
                    component: reading.component.into(),
                    name: reading.name.clone(),
                    sampled_at: Timestamp(now.0 - time::Duration::seconds(*seconds)),
                    measures: reading.measures.clone(),
                })
            })
            .collect()
    };
    let derivation = |readings: Vec<sinex_store::telemetry::Reading>| {
        readings
            .into_iter()
            .find(|reading| reading.name == NAME)
            .unwrap()
    };
    let running = [(NAME, &[CommandImported::EVENT_TYPE][..])];
    let caught_up = derivation(
        sinex_store::telemetry::read(&mut connection, None, &running)
            .await
            .unwrap(),
    );
    admit_events(&world, sample_series(caught_up, &[710, 700])).await;
    let consumer = |status: &Value| {
        status["consumers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|consumer| consumer["name"] == format!("derivation {NAME}"))
            .unwrap()
            .clone()
    };
    let current = consumer(&status(&world).await);
    assert_eq!(current["position"], position);
    assert_eq!(current["behind"], 0);
    assert_eq!(current["state"], "current");

    admit_events(
        &world,
        vec![
            input("waiting input"),
            command("another unrelated reading", 2),
        ],
    )
    .await;
    let waiting = derivation(
        sinex_store::telemetry::read(&mut connection, None, &running)
            .await
            .unwrap(),
    );
    admit_events(&world, sample_series(waiting, &[600, 300, 1])).await;
    let report = status(&world).await;
    let stalled = consumer(&report);
    assert_eq!(stalled["behind"], 1);
    assert_eq!(stalled["state"], "stalled");
    assert!(report["reasons"].as_array().unwrap().iter().any(|reason| {
        reason
            .as_str()
            .unwrap()
            .starts_with(&format!("derivation {NAME}: 1 behind, not advanced since "))
    }));
    let paused = derivation(
        sinex_store::telemetry::read(&mut connection, None, &[])
            .await
            .unwrap(),
    );
    admit_events(&world, sample_series(paused, &[0])).await;
    let paused = consumer(&status(&world).await);
    assert_eq!(paused["behind"], Value::Null);
    assert_eq!(paused["state"], "idle");
    let reasons = status(&world).await["reasons"].to_string();
    assert!(
        !reasons.contains(&format!("derivation {NAME}")),
        "{reasons}"
    );
    for measure in ["dirty_keys", "waiting_keys", "refused_work"] {
        assert_eq!(paused[measure], 0);
    }
}

#[devkit::test]
async fn status_reports_rate_while_catching_up(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let now = Timestamp::now();
    admit_events(
        &world,
        [(601, 100, 900), (301, 400, 600), (1, 700, 300)]
            .into_iter()
            .map(|(seconds, position, behind)| {
                sample(
                    Timestamp(now.0 - time::Duration::seconds(seconds)),
                    position,
                    behind,
                )
            })
            .collect(),
    )
    .await;
    let status = status(&world).await;
    assert_eq!(status["verdict"]["state"], "healthy", "{status}");
    let consumer = search(&status);
    assert_eq!(consumer["state"], "catching_up");
    assert_eq!(consumer["rate"], 1.0);
    assert_eq!(consumer["estimate_seconds"], 300.0);
    let last = json!(Timestamp(now.0 - time::Duration::seconds(1)));
    assert_eq!(consumer["last_advanced"], last);
}

#[devkit::test]
async fn status_import_only_source_not_dead(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let source = export("synthetic.export");
    sinex_store::registry::write_sources(&mut world.reads.acquire().await.unwrap(), &[source])
        .await
        .unwrap();
    let status = status(&world).await;
    assert_eq!(status["sources"][0]["binding"], "synthetic.export");
    assert_eq!(status["sources"][0]["state"], "unavailable");
    assert_eq!(status["sources"][0]["reason"], "not_present");
    assert_eq!(status["source_states"]["unavailable"], 1);
    assert_eq!(status["verdict"]["state"], "unknown");
}

#[devkit::test]
async fn full_status_separates_export_receipt_from_each_products_last_activity(
    db: devkit::pg::TestDatabase,
) {
    let world = world(db).await;
    let products = [export("synthetic.first"), export("synthetic.second")];
    sinex_store::registry::write_sources(&mut world.reads.acquire().await.unwrap(), &products)
        .await
        .unwrap();

    // The first export arrived today, but its activity predates the second
    // product's. Receipt is the UUIDv7 timestamp, activity is the command time.
    let received = Timestamp::now().0.unix_timestamp();
    let reading = |product: &str, minute, receipt: i64| {
        let mut event = command(product, minute);
        event.source = product.into();
        event.id = sinex_model::EventId(uuid::Uuid::new_v7(uuid::Timestamp::from_unix(
            uuid::NoContext,
            receipt.try_into().unwrap(),
            0,
        )));
        event
    };
    let mut advanced = world.read_models.subscribe();
    let seq = submit_events(
        &world,
        vec![
            reading(&products[0].name, 17, received),
            reading(&products[1].name, 94, received - 86_400),
        ],
    )
    .await;
    while sinex_store::commit_log::consumer_position(
        &mut world.reads.acquire().await.unwrap(),
        sinex_store::coverage::CONSUMER,
    )
    .await
    .unwrap()
        < seq
    {
        advanced.changed().await.unwrap();
    }

    let report = status(&world).await;
    let rows = report["sources"].as_array().unwrap();
    let age = |product: &str, receipt: i64, hour: &str| {
        let row = rows.iter().find(|row| row["binding"] == product).unwrap();
        let seen: jiff::Timestamp = row["last_seen"].as_str().unwrap().parse().unwrap();
        let activity: jiff::Timestamp =
            row["last_captured_hour"].as_str().unwrap().parse().unwrap();
        assert_eq!(seen.as_second(), receipt, "{row}");
        assert_eq!(activity, hour.parse::<jiff::Timestamp>().unwrap(), "{row}");
        row["export_age"].as_i64().unwrap()
    };
    // Both rows use the same evaluation instant, independent of how long
    // admission and coverage indexing took.
    let first = age(&products[0].name, received, "2026-09-14T08:00:00Z");
    let second = age(&products[1].name, received - 86_400, "2026-09-14T09:00:00Z");
    assert_eq!(second - first, 86_400);
}

#[devkit::test]
async fn status_reads_every_source_page(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let sources: Vec<_> = (0..1003)
        .map(|index| sinex_store::registry::Source {
            name: format!("synthetic.export.{index:04}"),
            shapes: vec!["snapshot".into()],
            version: 1,
            event_types: vec![],
            purpose: "Synthetic import".into(),
            expect: sinex_model::Expectation::Export,
            expires_after: None,
        })
        .collect();
    sinex_store::registry::write_sources(&mut world.reads.acquire().await.unwrap(), &sources)
        .await
        .unwrap();
    let status = status(&world).await;
    assert_eq!(status["sources"].as_array().unwrap().len(), 1003);
    assert_eq!(status["sources"][1002]["binding"], "synthetic.export.1002");
    assert_eq!(status["source_states"]["unavailable"], 1003);
}

#[devkit::test]
async fn status_reports_advancing_consumer_falling_behind(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let now = Timestamp::now();
    admit_events(
        &world,
        [(301, 100, 100), (151, 150, 150), (1, 200, 200)]
            .into_iter()
            .map(|(seconds, position, behind)| {
                sample(
                    Timestamp(now.0 - time::Duration::seconds(seconds)),
                    position,
                    behind,
                )
            })
            .collect(),
    )
    .await;
    let status = status(&world).await;
    assert_eq!(status["verdict"]["state"], "degraded", "{status}");
    assert_eq!(search(&status)["state"], "falling_behind");
    assert_eq!(search(&status)["estimate_seconds"], Value::Null);
}

#[devkit::test]
async fn status_keeps_unmeasured_keyed_consumers_unknown(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let now = Timestamp::now();
    let latest = SinexTelemetry {
        component: "derivation".into(),
        name: "synthetic.keyed".into(),
        sampled_at: now,
        measures: [("dirty_keys".into(), 7.0), ("waiting_keys".into(), 2.0)].into(),
    };
    let earlier = SinexTelemetry {
        sampled_at: Timestamp(now.0 - time::Duration::minutes(1)),
        measures: [("dirty_keys".into(), 1.0), ("refused_work".into(), 4.0)].into(),
        ..latest.clone()
    };
    admit_events(&world, vec![sample_event(latest), sample_event(earlier)]).await;
    let sampled_at = json!(now);
    let status = status(&world).await;
    assert_eq!(status["verdict"]["state"], "unknown", "{status}");
    assert_eq!(
        status["verdict"]["reason"],
        "1 of 1 consumers have unmeasured progress: derivation synthetic.keyed"
    );
    assert_eq!(
        status["consumers"],
        json!([{
            "name":"derivation synthetic.keyed", "position":null, "behind":null,
            "sampled_at":sampled_at, "dirty_keys":7, "waiting_keys":2, "refused_work":null,
            "pending_recomputes":null,
            "behind_at_least":false, "rate":null, "advance_rate":null, "estimate_seconds":null,
            "last_advanced":null, "state":"unknown",
        }])
    );
}

#[test]
fn publisher_status_uses_consecutive_samples_from_the_current_stream() {
    let context = sinex_query::Context::utc(jiff::Timestamp::now());
    let at = Timestamp::now();
    let publisher = |seconds, name: &str, position: Option<i64>| SinexTelemetry {
        component: "publisher".into(),
        name: name.into(),
        sampled_at: Timestamp(at.0 + time::Duration::seconds(seconds)),
        measures: position
            .map(|p| {
                [
                    ("position".into(), p as f64),
                    ("behind".into(), (100 - p) as f64),
                ]
                .into()
            })
            .unwrap_or_default(),
    };
    let report = |samples: &[SinexTelemetry]| {
        let status =
            crate::api::status_fields(samples, &[], &context, &Default::default(), Vec::new())
                .unwrap();
        let rows = status["consumers"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["name"], "publisher");
        rows[0].clone()
    };
    let old = "publisher/TEST_CONFIRMED/1";
    let active = "publisher/TEST_CONFIRMED/2";
    let legacy = publisher(-600, "", Some(1));
    assert_eq!(report(std::slice::from_ref(&legacy))["behind"], Value::Null);
    // The store orders by sample name before time.
    let mut samples = vec![
        publisher(-120, active, Some(80)),
        legacy,
        publisher(-180, old, Some(90)),
    ];
    let first = report(&samples);
    assert_eq!(first["position"], 80);
    assert_eq!(first["rate"], Value::Null);
    samples.push(publisher(-60, active, Some(100)));
    let current = report(&samples);
    assert_eq!(current["behind"], 0);
    assert_eq!(current["state"], "current");
    for name in [active, ""] {
        let mut missing = samples.clone();
        missing.push(publisher(-30, name, None));
        let unknown = report(&missing);
        assert_eq!(unknown["state"], "unknown");
        assert_eq!(unknown["position"], Value::Null);
        assert_eq!(unknown["behind"], Value::Null);
        missing.push(publisher(-1, active, Some(100)));
        assert_eq!(report(&missing)["rate"], Value::Null);
    }
}

#[devkit::test]
async fn status_lists_waiting_histories_largest_first(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let mut conn = world.reads.acquire().await.unwrap();
    for (name, bytes, follow_from) in [
        ("synthetic:small", 10_u64, Ok(json!({"offset": 10}))),
        (
            "synthetic:large",
            2 << 30,
            Err("its export-archive input has no reliable boundary".to_owned()),
        ),
    ] {
        sinex_store::waiting_histories::hold(
            &mut conn,
            &sinex_store::bindings::Stored {
                binding: name.into(),
                source: "synthetic.source".into(),
                input: format!("/synthetic/{name}"),
                key_input: None,
                part: None,
                settings: json!({"host": "synthetic-host"}),
            },
            bytes,
            follow_from,
        )
        .await
        .unwrap();
    }
    drop(conn);
    let waiting = status(&world).await["waiting_histories"].clone();
    let listed: Vec<_> = waiting
        .as_array()
        .unwrap()
        .iter()
        .map(|w| {
            (
                w["binding"].as_str().unwrap(),
                w["existing_bytes"].as_i64().unwrap(),
                w["following"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        listed,
        [
            ("synthetic:large", 2 << 30, false),
            ("synthetic:small", 10, true)
        ]
    );
    assert_eq!(
        waiting[0]["reason"],
        "its export-archive input has no reliable boundary"
    );
}

fn keyed(at: Timestamp, seconds_ago: i64, dirty: f64) -> SinexTelemetry {
    SinexTelemetry {
        component: "derivation".into(),
        name: "synthetic.keyed".into(),
        sampled_at: Timestamp(at.0 - time::Duration::seconds(seconds_ago)),
        measures: [
            ("dirty_keys".into(), dirty),
            ("waiting_keys".into(), 3.0),
            ("oldest_dirty_seq".into(), 50.0),
        ]
        .into(),
    }
}

fn writer(at: Timestamp, seconds_ago: i64, commit_seq: f64) -> SinexTelemetry {
    SinexTelemetry {
        component: "writer".into(),
        name: String::new(),
        sampled_at: Timestamp(at.0 - time::Duration::seconds(seconds_ago)),
        measures: [("commit_seq".into(), commit_seq)].into(),
    }
}

fn fields(samples: &[SinexTelemetry], off: &[&str], problems: Vec<Problem>) -> Value {
    let context = sinex_query::Context::utc(jiff::Timestamp::now());
    let off = off.iter().map(|name| (*name).to_owned()).collect();
    crate::api::status_fields(samples, &[], &context, &off, problems).unwrap()
}

#[test]
fn keyed_derivation_classifies_its_dirty_key_trend() {
    let now = Timestamp::now();
    // The oldest mark (position 50) was committed after the old writer sample.
    let young = |a: f64, b: f64| {
        fields(
            &[
                writer(now, 1000, 40.0),
                keyed(now, 600, a),
                keyed(now, 1, b),
            ],
            &[],
            Vec::new(),
        )
    };
    let falling = young(9.0, 3.0);
    assert_eq!(falling["consumers"][0]["state"], "catching_up", "{falling}");
    // Six keys in 599 s leave three keys for about half that long.
    assert_eq!(falling["consumers"][0]["estimate_seconds"], 299.5);
    assert_eq!(falling["verdict"]["state"], "healthy");
    let growing = young(3.0, 9.0);
    assert_eq!(growing["consumers"][0]["state"], "growing", "{growing}");
    assert_eq!(growing["verdict"]["state"], "healthy");
    // Churn: the same count of keys, each computed within the stall age.
    let steady = young(5.0, 5.0);
    assert_eq!(steady["consumers"][0]["state"], "keeping_up", "{steady}");
}

#[test]
fn keyed_derivation_with_an_old_dirty_mark_is_stalled_whatever_its_count() {
    let now = Timestamp::now();
    // The writer had committed the oldest mark's position 1000 s ago.
    let samples = [
        writer(now, 1000, 60.0),
        keyed(now, 600, 9.0),
        keyed(now, 1, 3.0),
    ];
    let status = fields(&samples, &[], Vec::new());
    assert_eq!(status["consumers"][0]["state"], "stalled", "{status}");
    assert_eq!(status["verdict"]["state"], "degraded");
    let reason = status["verdict"]["reason"].as_str().unwrap();
    assert!(
        reason.starts_with("derivation synthetic.keyed: 3 dirty keys, the oldest marked before "),
        "{reason}"
    );
    // A writer sample younger than the stall age does not date it.
    let recent = fields(
        &[
            writer(now, 300, 60.0),
            keyed(now, 600, 9.0),
            keyed(now, 1, 3.0),
        ],
        &[],
        Vec::new(),
    );
    assert_eq!(recent["consumers"][0]["state"], "catching_up", "{recent}");
}

#[test]
fn turned_off_derivation_holds_its_keys_outside_the_verdict() {
    let now = Timestamp::now();
    let search = SinexTelemetry {
        component: "search index".into(),
        name: String::new(),
        sampled_at: now,
        measures: [("position".into(), 5.0), ("behind".into(), 0.0)].into(),
    };
    let samples = [keyed(now, 400, 3.0), keyed(now, 1, 3.0), search];
    let status = fields(&samples, &["synthetic.keyed"], Vec::new());
    let off = &status["consumers"][0];
    assert_eq!(off["state"], "off", "{status}");
    assert_eq!(off["held_keys"], 6);
    assert_eq!(status["verdict"]["state"], "healthy", "{status}");
    assert_eq!(status["reasons"], json!([]));
}

fn search_at(now: Timestamp, seconds: i64, position: f64, behind: f64) -> SinexTelemetry {
    SinexTelemetry {
        component: "search index".into(),
        name: String::new(),
        sampled_at: Timestamp(now.0 - time::Duration::seconds(seconds)),
        measures: [("position".into(), position), ("behind".into(), behind)].into(),
    }
}

#[test]
fn backlog_growth_is_judged_against_throughput() {
    let now = Timestamp::now();
    // Rising across three samples by 900 of 10,000 while the cursor
    // advanced 3,000: growth beyond a tenth of throughput falls behind.
    let falling = fields(
        &[
            search_at(now, 900, 1000.0, 10_000.0),
            search_at(now, 450, 2500.0, 10_450.0),
            search_at(now, 1, 4000.0, 10_900.0),
        ],
        &[],
        Vec::new(),
    );
    assert_eq!(
        falling["consumers"][0]["state"], "falling_behind",
        "{falling}"
    );
    assert_eq!(falling["verdict"]["state"], "degraded");
    // The same growth against a cursor that advanced 100,000 keeps up.
    let fast = fields(
        &[
            search_at(now, 900, 1000.0, 10_000.0),
            search_at(now, 450, 51_000.0, 10_450.0),
            search_at(now, 1, 101_000.0, 10_900.0),
        ],
        &[],
        Vec::new(),
    );
    assert_eq!(fast["consumers"][0]["state"], "keeping_up", "{fast}");
    // Growth that is not sustained over three samples keeps up.
    let status = fields(
        &[
            search_at(now, 300, 1000.0, 1000.0),
            search_at(now, 1, 2000.0, 1050.0),
        ],
        &[],
        Vec::new(),
    );
    let consumer = &status["consumers"][0];
    assert_eq!(consumer["state"], "keeping_up", "{status}");
    assert_eq!(status["verdict"]["state"], "healthy");
    // Rate is in the unit of `behind`; the cursor's speed is separate.
    assert_eq!(consumer["rate"], -50.0 / 299.0);
    assert_eq!(consumer["advance_rate"], 1000.0 / 299.0);
}

#[test]
fn every_problem_is_a_reason_and_only_degrading_ones_set_the_verdict() {
    let now = Timestamp::now();
    let search = SinexTelemetry {
        component: "search index".into(),
        name: String::new(),
        sampled_at: now,
        measures: [("position".into(), 5.0), ("behind".into(), 0.0)].into(),
    };
    let noted = Problem {
        reason: "ingress: 2 frames refused in 24h from synthetic".into(),
        degrades: false,
    };
    let status = fields(std::slice::from_ref(&search), &[], vec![noted]);
    assert_eq!(status["verdict"]["state"], "healthy", "{status}");
    assert_eq!(
        status["reasons"],
        json!(["ingress: 2 frames refused in 24h from synthetic"])
    );
    let problems = vec![
        Problem {
            reason: "producer synthetic: latest malformed frame at receipt 7".into(),
            degrades: false,
        },
        Problem {
            reason: "derivation synthetic.keyed: 2 refused inputs (2 in 24h), latest: bad".into(),
            degrades: true,
        },
    ];
    let status = fields(&[search], &[], problems);
    assert_eq!(
        status["verdict"],
        json!({"state": "degraded", "reason": "derivation synthetic.keyed: 2 refused inputs (2 in 24h), latest: bad"})
    );
    assert_eq!(status["reasons"].as_array().unwrap().len(), 2);
}

#[devkit::test]
async fn status_reasons_name_failing_reads(db: devkit::pg::TestDatabase) {
    let world = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
        |api| {
            api.source_status.lock().unwrap().failures.insert(
                "synthetic/input".into(),
                crate::binding_runner::ReadFailure {
                    error: "permission denied".into(),
                    since: "2026-01-01T00:00:00Z".into(),
                },
            );
        },
    )
    .await;
    let status = status(&world).await;
    assert_eq!(
        status["verdict"],
        json!({"state": "degraded", "reason": "synthetic/input: cannot be read: permission denied"}),
        "{status}"
    );
}

#[devkit::test]
async fn status_reads_the_present_without_the_telemetry_pipeline(db: devkit::pg::TestDatabase) {
    let world = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
        |api| api.sampler.update(|state| state.running = true),
    )
    .await;
    admit(&world, &["a reading"], 0).await;
    let status = status(&world).await;
    // No sample was committed, yet the live reading measures the search
    // index now, and the missing samples are themselves a problem.
    assert!(search(&status)["position"].is_i64(), "{status}");
    assert_eq!(
        status["verdict"]["reason"],
        "telemetry: no committed sample in the last 20 minutes"
    );
    assert_eq!(status["telemetry"]["sampler_running"], true);
    assert_eq!(status["telemetry"]["newest_sample_at"], Value::Null);
}

#[devkit::test]
async fn status_timeout_names_the_parts_still_being_read(db: devkit::pg::TestDatabase) {
    let world = world_with_reads(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(1),
    )
    .await;
    // Every part waits for the one pooled connection this test holds.
    let held = world.reads.acquire().await.unwrap();
    let (_, body) = surface::status_call_within(&world, Some(READ), json!({}), json!(200)).await;
    drop(held);
    let message = body.to_string();
    assert!(
        message.contains("deadline passed during status reads (")
            && message.contains("waiting for positions, telemetry, problems"),
        "{message}"
    );
}

#[devkit::test]
async fn status_expects_no_sample_just_after_the_sampler_starts(db: devkit::pg::TestDatabase) {
    let world = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
        |api| {
            api.sampler.update(|state| {
                state.running = true;
                state.started_at = Some(Timestamp::now());
            })
        },
    )
    .await;
    let status = status(&world).await;
    let reasons = status["reasons"].to_string();
    assert!(!reasons.contains("telemetry"), "{reasons}");
}

/// A capped backlog count is reported as a lower bound and never read as
/// measured catch-up or falling behind beyond what the bounds prove.
#[test]
fn capped_derivation_backlog_is_a_lower_bound() {
    let context = sinex_query::Context::utc(jiff::Timestamp::now());
    let now = Timestamp::now();
    let derivation = |seconds_ago: i64, position: i64, waiting: i64, at_least: bool| {
        let mut measures: std::collections::BTreeMap<String, f64> = [
            ("position".into(), position as f64),
            ("waiting_inputs".into(), waiting as f64),
        ]
        .into();
        if at_least {
            measures.insert("waiting_inputs_at_least".into(), 1.0);
        }
        SinexTelemetry {
            component: "derivation".into(),
            name: "synthetic.per-event".into(),
            sampled_at: Timestamp(now.0 - time::Duration::seconds(seconds_ago)),
            measures,
        }
    };
    let report = |samples: &[SinexTelemetry]| {
        let status =
            crate::api::status_fields(samples, &[], &context, &Default::default(), Vec::new())
                .unwrap();
        (status["consumers"][0].clone(), status.clone())
    };
    // Advancing while both counts sit at the cap shows progress, not a
    // measured catch-up, and does not hold the verdict.
    let (capped, status) = report(&[
        derivation(120, 10, 100_000, true),
        derivation(60, 20, 100_000, true),
    ]);
    assert_eq!(capped["behind"], 100_000);
    assert_eq!(capped["behind_at_least"], true);
    assert_eq!(capped["state"], "progressing");
    assert_eq!(capped["estimate_seconds"], Value::Null);
    assert_eq!(status["verdict"]["state"], "healthy", "{status}");
    // From at least the cap to fewer is provably catching up.
    let (below, _) = report(&[
        derivation(120, 10, 100_000, true),
        derivation(60, 20, 400, false),
    ]);
    assert_eq!(below["behind"], 400);
    assert_eq!(below["behind_at_least"], false);
    assert_eq!(below["state"], "catching_up");
    // From fewer to at least the cap while advancing is falling behind.
    let (rising, status) = report(&[
        derivation(120, 10, 400, false),
        derivation(60, 20, 100_000, true),
    ]);
    assert_eq!(rising["state"], "falling_behind");
    assert!(
        status["reasons"][0]
            .as_str()
            .unwrap()
            .starts_with("derivation synthetic.per-event: at least 100,000 behind"),
        "{status}"
    );
    // Both capped without advancing is no progress.
    let (idle, _) = report(&[
        derivation(120, 10, 100_000, true),
        derivation(60, 10, 100_000, true),
    ]);
    assert_eq!(idle["state"], "unknown");
    // An unchanged position is still a stall, reported as a lower bound.
    let (stalled, status) = report(&[
        derivation(600, 10, 100_000, true),
        derivation(400, 10, 100_000, true),
        derivation(1, 10, 100_000, true),
    ]);
    assert_eq!(stalled["state"], "stalled");
    assert!(
        status["reasons"][0]
            .as_str()
            .unwrap()
            .starts_with("derivation synthetic.per-event: at least 100,000 behind"),
        "{status}"
    );
}

#[devkit::test]
async fn storage_status_reports_the_last_measurement_without_committed_samples(
    db: devkit::pg::TestDatabase,
) {
    let world = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
        |api| {
            api.sampler.update(|state| {
                let now = Timestamp::now().unix_ns();
                for seconds in [6 * 3600, 3 * 3600, 0] {
                    let at =
                        Timestamp::from_unix_ns(now - i128::from(seconds) * 1_000_000_000).unwrap();
                    let free = 86400 + seconds as u64;
                    state.observe_storage(
                        at,
                        [
                            ("database".into(), Ok((7, free))),
                            ("broker".into(), Ok((7, free))),
                            ("store".into(), Ok((8, 24 * 86400 + seconds as u64))),
                            ("offline".into(), Err("unreadable".into())),
                        ],
                    );
                }
            });
        },
    )
    .await;
    let result = status(&world).await;
    let disks = result["storage"]["filesystems"].as_array().unwrap();
    assert_eq!(disks.len(), 3);
    let separate = disks.iter().find(|d| d["filesystem"] == 8).unwrap();
    assert_eq!(separate["seconds_left"], 24 * 86400);
    assert!(separate["warning"].is_null());
    let shared = disks.iter().find(|d| d["filesystem"] == 7).unwrap();
    assert_eq!(shared["available_bytes"], 86400);
    assert_eq!(shared["lowest_available_bytes"], 86400);
    assert_eq!(shared["seconds_left"], 86400);
    assert_eq!(shared["warning"], "interrupt");
    assert_eq!(result["verdict"]["state"], "degraded");
    let reasons = result["reasons"].as_array().unwrap();
    assert!(
        reasons
            .iter()
            .any(|r| r == "disk: 1.0 days until the filesystem of database, broker is full"),
        "{reasons:?}"
    );
    assert!(
        disks
            .iter()
            .any(|d| d["reason"] == "unreadable" && d["available_bytes"].is_null())
    );
}

#[test]
fn sources_that_stopped_or_wait_are_reasons_and_absent_ones_only_counted() {
    let source = |binding: &str, state: &str, reason: &str| json!({"binding": binding, "state": state, "reason": reason});
    let status = crate::api::status_fields(
        &[],
        &[
            source("work.first", "unavailable", "permission denied"),
            source("work.second", "waiting", "history waits for acceptance"),
            source("work.third", "unavailable", "not_present"),
        ],
        &sinex_query::Context::utc(jiff::Timestamp::now()),
        &Default::default(),
        Vec::new(),
    )
    .unwrap();
    assert_eq!(
        status["reasons"],
        json!([
            "sources unavailable: work.first",
            "sources waiting: work.second"
        ])
    );
    assert_eq!(status["source_states"]["unavailable"], 2);
}
