use super::*;
use sqlx::Executor;
use std::time::Duration;

#[devkit::test]
async fn one_sample_visits_the_dirty_queue_at_most_once(db: devkit::pg::TestDatabase) {
    // The sample and the statistics flush use the same private backend.
    async fn visits(conn: &mut PgConnection) -> i64 {
        conn.execute("SELECT pg_stat_force_next_flush()")
            .await
            .unwrap();
        sqlx::query_scalar(
            "SELECT seq_tup_read + coalesce((SELECT sum(idx_tup_read)::bigint
             FROM pg_stat_user_indexes WHERE relid=t.relid), 0)
             FROM pg_stat_user_tables t WHERE relid='derivation.dirty'::regclass",
        )
        .fetch_one(conn)
        .await
        .unwrap()
    }
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    for name in ["busy", "other", "empty"] {
        crate::registry::register_derivation(
            &mut conn,
            &crate::registry::Derivation {
                name: name.into(),
                kind: "keyed",
                version: 1,
                inputs: vec![],
                outputs: vec![],
            },
        )
        .await
        .unwrap();
    }
    conn.execute(
        "INSERT INTO derivation.dirty (derivation, key, first_dirty_seq, last_dirty_seq)
         SELECT 'busy', to_jsonb(i), i, 1024 FROM generate_series(3, 1024) i
         UNION ALL VALUES ('other', '1'::jsonb, 2, 4), ('paused', '1'::jsonb, 1, 1)",
    )
    .await
    .unwrap();
    let before = visits(&mut conn).await;
    let pending = read(&mut conn, None, &[]).await.unwrap();
    let visited = visits(&mut conn).await - before;
    assert!(
        (1023..=1024).contains(&visited),
        "{visited} dirty keys visited"
    );
    let measures = |name| &pending.iter().find(|r| r.name == name).unwrap().measures;
    assert_eq!(measures("busy")[DIRTY_KEYS], 1022.0);
    assert_eq!(measures("busy")[OLDEST_DIRTY], 3.0);
    assert_eq!(measures("other")[OLDEST_DIRTY], 2.0);
    assert_eq!(measures("empty")[DIRTY_KEYS], 0.0);
    assert!(!measures("empty").contains_key(OLDEST_DIRTY));
    assert!(!pending.iter().any(|r| r.name == "paused"));
}

#[devkit::test]
async fn a_sample_keeps_one_snapshot_while_admission_commits(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut writer = PgConnection::connect(&url).await.unwrap();
    writer
        .execute("INSERT INTO core.source_counts (source, events, last_seen) VALUES ('test.source', 1, now())")
        .await
        .unwrap();
    writer
        .execute("UPDATE core.counters SET value = 1 WHERE name = 'commit_seq'")
        .await
        .unwrap();
    let mut reader = PgConnection::connect(&url).await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    let mut observer = PgConnection::connect(&url).await.unwrap();
    let mut transaction = writer.begin().await.unwrap();
    transaction
        .execute("LOCK TABLE core.source_counts IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let sample = tokio::spawn(async move { read(&mut reader, None, &[]).await.unwrap() });

    // Admission changes the counts after the sample read its commit position.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                 WHERE pid = $1 AND wait_event_type = 'Lock'
                   AND query LIKE '%FROM core.source_counts%')",
            )
            .bind(pid)
            .fetch_one(&mut observer)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the sample did not reach its source counts");
    transaction
        .execute("UPDATE core.counters SET value = 2 WHERE name = 'commit_seq'")
        .await
        .unwrap();
    transaction
        .execute("UPDATE core.source_counts SET events = 2 WHERE source = 'test.source'")
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let sample = sample.await.unwrap();
    let measures = |sample: &[Reading], component, name| {
        sample
            .iter()
            .find(|reading| reading.component == component && reading.name == name)
            .unwrap()
            .measures
            .clone()
    };
    assert_eq!(measures(&sample, "writer", "")["commit_seq"], 1.0);
    assert_eq!(measures(&sample, "source", "test.source")["events"], 1.0);
    let next = read(&mut writer, None, &[]).await.unwrap();
    assert_eq!(measures(&next, "writer", "")["commit_seq"], 2.0);
    assert_eq!(measures(&next, "source", "test.source")["events"], 2.0);
}

#[devkit::test]
async fn recent_samples_keep_history_within_the_window(db: devkit::pg::TestDatabase) {
    use sinex_model::{
        Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
        RecordOutcome, RunId, Timestamp,
    };
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let now = Timestamp::now();
    let mut events = Vec::new();
    for (minutes, position) in [(20, 10.0), (10, 20.0), (5, 30.0)] {
        let sampled_at = Timestamp(now.0 - time::Duration::minutes(minutes));
        events.push(
            Event::build(
                &Sample {
                    component: "search index".into(),
                    name: String::new(),
                    sampled_at,
                    measures: [
                        ("position".into(), position),
                        ("behind".into(), 40.0 - position),
                    ]
                    .into(),
                },
                "sinex.telemetry",
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(0),
                [0; 32],
                Class::Open,
            )
            .unwrap(),
        );
    }
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &crate::NoDerivations)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let samples = recent(&mut conn, "sinex.telemetry", Duration::from_secs(15 * 60))
        .await
        .unwrap();
    assert_eq!(
        samples,
        [
            Sample {
                component: "search index".into(),
                name: String::new(),
                sampled_at: Timestamp(now.0 - time::Duration::minutes(10)),
                measures: [("position".into(), 20.0), ("behind".into(), 20.0)].into()
            },
            Sample {
                component: "search index".into(),
                name: String::new(),
                sampled_at: Timestamp(now.0 - time::Duration::minutes(5)),
                measures: [("position".into(), 30.0), ("behind".into(), 10.0)].into()
            },
        ]
    );
    for kind in ["per_event", "keyed"] {
        crate::registry::register_derivation(
            &mut conn,
            &crate::registry::Derivation {
                name: format!("example.{kind}"),
                kind,
                version: 1,
                inputs: vec![],
                outputs: vec![],
            },
        )
        .await
        .unwrap();
    }
    let readings = read(&mut conn, None, &[("example.per_event", &[])])
        .await
        .unwrap();
    let search = readings
        .iter()
        .find(|reading| reading.component == "search index")
        .unwrap();
    assert_eq!(search.measures["position"], 0.0);
    assert_eq!(search.measures["behind"], 3.0);
    let publisher = readings
        .iter()
        .find(|reading| reading.component == "publisher")
        .unwrap();
    assert!(publisher.measures.is_empty());
    let initial = readings
        .iter()
        .find(|reading| reading.name == "example.per_event")
        .unwrap();
    assert_eq!(initial.measures["position"], 0.0);
    assert_eq!(initial.measures[WAITING_INPUTS], 0.0);
    let keyed = readings
        .iter()
        .find(|reading| reading.name == "example.keyed")
        .unwrap();
    assert_eq!(
        keyed.measures,
        [
            ("dirty_keys".into(), 0.0),
            ("waiting_keys".into(), 0.0),
            ("refused_work".into(), 0.0),
            ("pending_recomputes".into(), 0.0)
        ]
        .into()
    );

    // An input already below the cursor is work again at its restore position.
    let ids: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM core.events ORDER BY id")
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO core.consumer_positions (consumer, commit_seq) VALUES ('derivation/example.per_event', 3)",
    )
    .await
    .unwrap();
    use sinex_model::lifecycle::Act;
    for act in [Act::Archive, Act::Restore] {
        let ended = crate::lifecycle::tests::move_events(
            &mut conn,
            act,
            ids.iter().copied().map(sinex_model::EventId).collect(),
            &crate::NoDerivations,
        )
        .await;
        assert!(
            matches!(ended, crate::lifecycle::Ended::Ok { .. }),
            "{ended:?}"
        );
    }
    let readings = read(
        &mut conn,
        None,
        &[("example.per_event", &["sinex.telemetry"])],
    )
    .await
    .unwrap();
    let per_event = readings
        .iter()
        .find(|reading| reading.name == "example.per_event")
        .unwrap();
    assert_eq!(per_event.measures["position"], 3.0);
    assert_eq!(per_event.measures[WAITING_INPUTS], 3.0);
    assert!(!per_event.measures.contains_key(WAITING_INPUTS_AT_LEAST));
    // A backlog at the cap is reported as a lower bound; below it, exactly.
    let kinds = vec!["sinex.telemetry".to_owned()];
    assert_eq!(
        waiting_inputs(&mut conn, &kinds, Cursor::through(0), 2)
            .await
            .unwrap(),
        (2, true)
    );
    assert_eq!(
        waiting_inputs(&mut conn, &kinds, Cursor::through(0), 10)
            .await
            .unwrap(),
        (6, false)
    );
    assert_eq!(
        waiting_inputs(&mut conn, &kinds, Cursor::through(3), 1)
            .await
            .unwrap(),
        (1, true)
    );

    // All three restore notifications share a position. Stopping after
    // the second must leave exactly the third, even in a fresh sample.
    let seq: i64 = sqlx::query_scalar("SELECT max(commit_seq) FROM audit.archive_changes")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    for (after, expected) in [(Some(ids[1]), 1.0), (None, 0.0)] {
        sqlx::query("UPDATE core.consumer_positions SET commit_seq = $1, after_event = $2 WHERE consumer = 'derivation/example.per_event'")
            .bind(seq).bind(after).execute(&mut *conn).await.unwrap();
        let readings = read(
            &mut conn,
            None,
            &[("example.per_event", &["sinex.telemetry"])],
        )
        .await
        .unwrap();
        let sample = readings
            .iter()
            .find(|r| r.name == "example.per_event")
            .unwrap();
        assert_eq!(sample.measures[WAITING_INPUTS], expected);
        assert!(!sample.measures.contains_key(WAITING_INPUTS_AT_LEAST));
    }
}

#[devkit::test]
async fn recent_samples_lookup_only_their_own_archive_membership(db: devkit::pg::TestDatabase) {
    use sinex_model::{
        Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
        RecordOutcome, RunId, Timestamp,
    };
    const SAMPLES: usize = 4096;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let now = Timestamp::now();
    let mut events = Vec::new();
    let mut expected = Vec::new();
    let mut archived = Vec::new();
    for index in 0..SAMPLES {
        let outside = index % 11 == 0;
        let sample = Sample {
            component: "source".into(),
            name: format!("sample.{}", index % 8),
            sampled_at: Timestamp(
                now.0
                    - if outside {
                        time::Duration::minutes(30)
                    } else {
                        time::Duration::seconds(60 + (index / 16) as i64)
                    },
            ),
            measures: [("position".into(), index as f64)].into(),
        };
        let class = [Class::Open, Class::Guarded][index % 2];
        // Two source identities can report the same consumer and sample time.
        // Their distinct event IDs retain the existing final ordering key.
        let source = format!("telemetry.host{}", (index / 8) % 2);
        let event = Event::build(
            &sample,
            &source,
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(0),
            *blake3::hash(&index.to_le_bytes()).as_bytes(),
            class,
        )
        .unwrap();
        if index % 7 == 0 {
            archived.push(event.id.0);
        } else if !outside {
            expected.push((event.id.0, sample, class));
        }
        events.push(event);
    }
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &crate::NoDerivations)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    // Unrelated old archive entries outnumber the recent samples, as on a
    // retained store. They must not be visited to answer this window.
    conn.execute(
        "INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
        SELECT ('01800000-0000-7000-8000-'||lpad(to_hex(n),12,'0'))::uuid,1,true,'archive'
        FROM generate_series(1,32768)n",
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
        SELECT unnest($1::uuid[]),1,true,'archive'",
    )
    .bind(&archived)
    .execute(&mut *conn)
    .await
    .unwrap();
    conn.execute("ANALYZE core.events; ANALYZE audit.archive_changes")
        .await
        .unwrap();
    expected.sort_by(|a, b| {
        a.1.component
            .cmp(&b.1.component)
            .then(a.1.name.cmp(&b.1.name))
            .then(a.1.sampled_at.0.cmp(&b.1.sampled_at.0))
            .then(a.0.cmp(&b.0))
    });
    for (grants, classes) in [
        ("", vec![Class::Open]),
        ("guarded", vec![Class::Open, Class::Guarded]),
    ] {
        crate::query::set_grants(&mut conn, grants).await.unwrap();
        assert_eq!(
            recent(&mut conn, "sinex.telemetry", Duration::from_secs(15 * 60))
                .await
                .unwrap(),
            expected
                .iter()
                .filter(|(_, _, class)| classes.contains(class))
                .map(|(_, sample, _)| sample.clone())
                .collect::<Vec<_>>()
        );
    }

    // Execute plans only in this isolated test database. Count archive tuples
    // visited, rather than imposing a machine-dependent time budget.
    let statement = include_str!("recent.sql");
    fn archive_visits(value: &serde_json::Value) -> f64 {
        match value {
            serde_json::Value::Object(fields) => {
                let own = if fields.get("Relation Name").and_then(|v| v.as_str())
                    == Some("archive_changes")
                {
                    fields["Actual Rows"].as_f64().unwrap()
                        * fields["Actual Loops"].as_f64().unwrap()
                } else {
                    0.0
                };
                own + fields.values().map(archive_visits).sum::<f64>()
            }
            serde_json::Value::Array(values) => values.iter().map(archive_visits).sum(),
            _ => 0.0,
        }
    }
    let mut visits = Vec::new();
    let old = statement.replace(
        "(SELECT a.event_id FROM audit.archived a WHERE a.event_id = e.id) IS NULL",
        "NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)",
    );
    for sql in [statement, &old] {
        let plan: serde_json::Value =
            sqlx::query_scalar(&format!("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) {sql}"))
                .bind("sinex.telemetry")
                .bind(900.0_f64)
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        visits.push(archive_visits(&plan));
    }
    assert!(
        visits[0] <= SAMPLES as f64,
        "archive visits must be bounded by samples: {visits:?}"
    );
    assert!(
        visits[1] > SAMPLES as f64,
        "old query must expose the unrelated-history scan: {visits:?}"
    );
}

#[devkit::test]
async fn stored_free_space_is_one_hosts_filesystems_in_time_order(db: devkit::pg::TestDatabase) {
    use sinex_model::{
        Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
        RecordOutcome, RunId,
    };
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let now = Timestamp::now();
    let ago = |minutes| Timestamp(now.0 - time::Duration::minutes(minutes));
    // Two days ago is outside the window; the other host has its own disks.
    for (host, component, name, minutes, free) in [
        ("here", "filesystem", "7", 5, 30.0),
        ("here", "filesystem", "7", 90, 50.0),
        ("here", "filesystem", "8", 60, 40.0),
        ("here", "filesystem", "7", 2 * 24 * 60, 90.0),
        ("here", "search index", "7", 10, 1.0),
        ("elsewhere", "filesystem", "7", 20, 2.0),
    ] {
        let run = RunId::new();
        sqlx::query("INSERT INTO core.runs (id, name, host) VALUES ($1, 'test', $2)")
            .bind(run.0)
            .bind(host)
            .execute(&mut *conn)
            .await
            .unwrap();
        let event = Event::build(
            &Sample {
                component: component.into(),
                name: name.into(),
                sampled_at: ago(minutes),
                measures: [("available_bytes".into(), free)].into(),
            },
            "sinex.telemetry",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(0),
            [0; 32],
            Class::Open,
        )
        .unwrap();
        let batch = Batch {
            run,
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
        tx.admit_fixture(&batch, &crate::NoDerivations)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    assert_eq!(
        free_space(&mut conn, "here", Duration::from_secs(86400))
            .await
            .unwrap(),
        [(7, ago(90), 50), (8, ago(60), 40), (7, ago(5), 30)]
    );
}
