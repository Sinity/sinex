use super::*;
use serde_json::Value;
use sinex_model::event_types::{CommandImported, telemetry::SinexTelemetry};

/// A zsh command stated at `secs`.
fn stated(command: &str, secs: i64) -> Event {
    Event::build(
        &CommandImported {
            command: command.into(),
            hostname: "kestrel".into(),
            started_at: Some(Timestamp::from_unix_secs(secs).unwrap()),
            header_elapsed: Some(0),
            paths: vec![],
            n: 0,
        },
        "terminal.zsh",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        *blake3::hash(command.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

/// An implausible stated time is kept as stated and labelled, never refused
/// or filtered out for its value.
#[devkit::test]
async fn implausible_times_are_kept_and_labelled(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![
                stated("at epoch", 0),
                stated("in 1901", -2_177_452_800),
                stated("in 2023", 1_700_000_000),
                stated("in 2200", 7_258_118_400),
            ],
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(
        tx.admit_fixture(&batch, &NoDerivations)
            .await
            .unwrap()
            .admitted,
        4
    );
    tx.commit().await.unwrap();

    let all = ask(
        &mut conn,
        "events | fields when, time_suspect | sort by when",
    )
    .await;
    assert_eq!(
        column(&all, "time_suspect"),
        [
            json!(null),
            json!("epoch zero"),
            json!(null),
            json!("future")
        ]
    );
    let suspect = ask(&mut conn, "events where time_suspect:known | sort by when").await;
    assert_eq!(suspect.total, 2);
    let future = ask(&mut conn, "events where time_suspect = future").await;
    assert_eq!(future.total, 1);
}

/// Each event says which version of its producer wrote it, so outputs of two
/// derivation versions live side by side during a recompute are told apart.
#[devkit::test]
async fn events_name_their_producer_version(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    for (version, command) in [("1", "first"), ("2", "second")] {
        let run = crate::runs::start(
            &mut conn,
            &crate::runs::Manifest {
                name: "terminal.zsh",
                kind: "source",
                version,
                build: "test",
                emits: &["command.imported"],
            },
            "kestrel",
        )
        .await
        .unwrap();
        let batch = Batch {
            run,
            kind: BatchKind::Api {
                actor: "test".into(),
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events: vec![stated(command, 1_700_000_000)],
            }],
            archive: vec![],
        };
        let mut tx = conn.begin().await.unwrap();
        tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
        tx.commit().await.unwrap();
    }
    let a = ask(
        &mut conn,
        "events | fields when, producer_version | sort by producer_version",
    )
    .await;
    assert_eq!(column(&a, "producer_version"), [json!("1"), json!("2")]);
    let a = ask(&mut conn, "events where producer_version = 2").await;
    assert_eq!(a.total, 1);
}

fn telemetry_event(sample: SinexTelemetry, class: Class) -> Event {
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
        ReadingOrder(0),
        *blake3::hash(&serde_json::to_vec(&sample).unwrap()).as_bytes(),
        class,
    )
    .unwrap()
}

fn telemetry_batch(events: Vec<Event>) -> Batch {
    Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    }
}

#[devkit::test]
async fn telemetry_uses_work_totals_for_the_cost_per_key(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let sample = |minute: i64, measures| {
        telemetry_event(
            SinexTelemetry {
                component: "derivation".into(),
                name: "state.intervals".into(),
                sampled_at: Timestamp::from_unix_secs(BASE + 60 * minute).unwrap(),
                measures,
            },
            Class::Open,
        )
    };
    let work = |keys: f64, read, compute| {
        [
            ("keys_computed".into(), keys),
            ("read_s".into(), read),
            ("compute_s".into(), compute),
            ("write_s".into(), keys / 8.),
            ("inputs_read".into(), keys * 3.),
            ("outputs_written".into(), keys * 2.),
        ]
        .into()
    };
    let batch = telemetry_batch(vec![
        sample(0, work(1., 0.5, 0.25)),
        sample(1, work(3., 0.5, 1.75)),
        sample(2, work(0., 0., 0.)),
        sample(3, Default::default()),
        sample(-1440, work(100., 500., 600.)),
    ]);
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(
        tx.admit_fixture(&batch, &NoDerivations)
            .await
            .unwrap()
            .admitted,
        5
    );
    tx.commit().await.unwrap();
    let answer = ask(
        &mut conn,
        "telemetry where component = derivation AND name = state.intervals AND since:24h \
         | agg count as samples, count(keys_computed) as measured, sum(keys_computed) as keys, \
           sum(read_s) as reading, sum(compute_s) as computing, sum(write_s) as writing, \
           sum(inputs_read) as inputs, sum(outputs_written) as outputs \
         | fields samples, measured, keys, inputs, outputs, reading / keys as read_per_key, \
           computing / keys as compute_per_key, writing / keys as write_per_key",
    )
    .await;
    assert_eq!(answer.rows.len(), 1);
    let row = &answer.rows[0];
    assert_eq!(row["samples"], 4);
    assert_eq!(row["measured"], 3);
    assert_eq!(row["keys"].as_f64(), Some(4.));
    assert_eq!(row["inputs"].as_f64(), Some(12.));
    assert_eq!(row["outputs"].as_f64(), Some(8.));
    assert_eq!(row["read_per_key"].as_f64(), Some(0.25));
    assert_eq!(row["compute_per_key"].as_f64(), Some(0.5));
    assert_eq!(row["write_per_key"].as_f64(), Some(0.125));
}

#[devkit::test]
async fn telemetry_payloads_use_the_callers_class_grants(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let event = telemetry_event(
        SinexTelemetry {
            component: "derivation".into(),
            name: "example".into(),
            sampled_at: Timestamp::now(),
            measures: [("keys_computed".into(), 3.0)].into(),
        },
        Class::Guarded,
    );
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Replay {
            operation: OperationId::new(),
            source: None,
            host: None,
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![event],
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    assert_eq!(
        tx.admit_fixture(&batch, &NoDerivations)
            .await
            .unwrap()
            .admitted,
        1
    );
    tx.commit().await.unwrap();
    // A promoted field carries the same withholding marker as the payload.
    // It must not supply a number for filtering or aggregation.
    let projection = "telemetry | fields payload, keys_computed";
    let answer = ask(&mut conn, projection).await;
    for field in ["payload", "keys_computed"] {
        assert_eq!(column(&answer, field), [json!({"withheld": "guarded"})]);
    }
    let measured = "telemetry | agg count(keys_computed) as measured";
    assert_eq!(ask(&mut conn, measured).await.rows[0]["measured"], 0);
    let positive = "telemetry where keys_computed > 0";
    assert_eq!(ask(&mut conn, positive).await.total, 0);
    assert!(
        crate::telemetry::recent(
            &mut conn,
            "sinex.telemetry",
            std::time::Duration::from_secs(900)
        )
        .await
        .unwrap()
        .is_empty()
    );
    let answer = ask(&mut conn, "telemetry where payload.name = example").await;
    assert_eq!(answer.total, 0);
    set_grants(&mut conn, "guarded").await.unwrap();
    let visible = ask(&mut conn, projection).await;
    assert_eq!(visible.rows[0]["keys_computed"].as_f64(), Some(3.0));
    assert_eq!(ask(&mut conn, measured).await.rows[0]["measured"], 1);
    assert_eq!(ask(&mut conn, positive).await.total, 1);
    let payload: Value = sqlx::query_scalar(
        "SELECT payload FROM core.visible_events WHERE event_type = 'sinex.telemetry'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(payload["name"], "example");
    assert_eq!(
        crate::telemetry::recent(
            &mut conn,
            "sinex.telemetry",
            std::time::Duration::from_secs(900)
        )
        .await
        .unwrap()[0]
            .name,
        "example"
    );
}

#[devkit::test]
async fn telemetry_uses_admission_commit_order_and_visibility(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let event = telemetry_event(
        SinexTelemetry {
            component: "writer".into(),
            name: "".into(),
            sampled_at: Timestamp::now(),
            measures: Default::default(),
        },
        Class::Open,
    );
    let event_id = event.id;
    let batch = telemetry_batch(vec![event]);
    for admitted in [1, 0] {
        let mut tx = conn.begin().await.unwrap();
        assert_eq!(
            tx.admit_fixture(&batch, &NoDerivations)
                .await
                .unwrap()
                .admitted,
            admitted
        );
        tx.commit().await.unwrap();
    }
    assert_eq!(
        ask(&mut conn, "events where event_type = sinex.telemetry")
            .await
            .total,
        1
    );
    assert_eq!(ask(&mut conn, "telemetry").await.total, 1);
    let committed: i64 = sqlx::query_scalar("SELECT commit_seq FROM core.events WHERE id = $1")
        .bind(event_id.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(committed > 0);
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![event_id],
        &NoDerivations,
    )
    .await;
    assert_eq!(ask(&mut conn, "telemetry").await.total, 0);
    assert!(
        crate::telemetry::recent(
            &mut conn,
            "sinex.telemetry",
            std::time::Duration::from_secs(900)
        )
        .await
        .unwrap()
        .is_empty()
    );
}

#[devkit::test]
async fn focus_alias_marks_withheld_fields(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let payload = sinex_model::event_types::desktop::WindowSpan {
        database_generation: None,
        scope: None,
        host: None,
        bucket: "window-watcher".into(),
        span_id: 1,
        started_at: Timestamp::from_unix_secs(BASE).unwrap(),
        ended_at: Timestamp::from_unix_secs(BASE + 60).unwrap(),
        app: "editor".into(),
        title: Some("draft".into()),
        merged: 1,
    };
    let event = Event::build(
        &payload,
        "desktop.test",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Guarded,
    )
    .unwrap();
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![event],
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    let withheld = json!({"withheld": "guarded"});
    let answer = ask(&mut conn, "focus").await;
    assert_eq!(answer.total, 1);
    for field in ["app", "title", "start", "end", "duration"] {
        assert_eq!(
            column(&answer, field),
            std::slice::from_ref(&withheld),
            "{field}"
        );
    }
    let selected = ask(
        &mut conn,
        "focus | fields title as caption, duration | sort by duration",
    )
    .await;
    assert_eq!(
        column(&selected, "caption"),
        std::slice::from_ref(&withheld)
    );
    assert_eq!(column(&selected, "duration"), [withheld]);
    let filtered = ask(&mut conn, "focus where app = editor").await;
    assert_eq!(filtered.total, 0);
    let grouped = ask(&mut conn, "focus | count").await;
    assert_eq!(grouped.total, 1);
}
