use super::*;

#[devkit::test]
async fn fill_keeps_missing_buckets_unknown_and_composes_with_paging_and_filters(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let text = "commands where when in 2026-09 | group by day(when) | count | fill";
    let answer = ask(&mut conn, text).await;
    assert_eq!(answer.total, 30);
    let recorded = answer
        .rows
        .iter()
        .find(|r| r["day"] == "2026-09-14")
        .unwrap();
    assert_eq!(recorded["count"], 5);
    assert_eq!(recorded["coverage"], "recorded");
    assert!(
        answer
            .rows
            .iter()
            .filter(|r| r["day"] != "2026-09-14")
            .all(|r| r["count"].is_null() && r["coverage"] == "no_data")
    );
    let filtered = ask(&mut conn, &format!("{text} | where count > 0")).await;
    assert_eq!(filtered.total, 1);
    let first = ask_page(
        &mut conn,
        text,
        Page {
            total: true,
            size: Some(3),
            cursor: None,
        },
    )
    .await;
    let second = ask_page(
        &mut conn,
        text,
        Page {
            total: true,
            size: Some(3),
            cursor: first.page.cursor,
        },
    )
    .await;
    assert_eq!(second.rows[0]["day"], "2026-09-04");
    let dimensions = ask_page(
        &mut conn,
        "commands where when in 2026-09 | group by day(when), cwd | count | fill",
        Page {
            total: true,
            ..Page::default()
        },
    )
    .await;
    assert_eq!(dimensions.total, 120);
}

#[devkit::test]
async fn typed_payload_aggregates_preserve_unknown_and_sort_as_numbers(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(&mut conn,"events where event_type = command.executed | agg sum(payload.exit_code), count(payload.exit_code)").await;
    assert_eq!(a.rows[0]["sum_payload_exit_code"], 2);
    assert_eq!(a.rows[0]["count_payload_exit_code"], 4);
    let a = ask(&mut conn,"events where event_type = command.executed | fields payload.exit_code | sort by payload.exit_code desc").await;
    assert_eq!(a.rows[0]["payload.exit_code"], 1);
    assert!(a.rows.last().unwrap()["payload.exit_code"].is_null());
}

#[devkit::test]
async fn source_views_distinguish_no_recorded_gaps_from_unknown_drift(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(
        &mut conn,
        "sources | fields source,gaps,drift,record_failures",
    )
    .await;
    assert_eq!(a.total, 2);
    for row in a.rows {
        assert_eq!(row["gaps"], 0);
        assert_eq!(row["drift"]["status"], "unknown");
        assert_eq!(row["record_failures"], 0);
    }
}

#[devkit::test]
async fn fill_uses_wall_clock_days_through_a_change_of_offset(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ctx = Context::new(
        "2026-11-01T00:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    let text = "commands where when in 2026-10 | group by day(when) | count | fill";
    let a = run(&mut conn, text, None, &ctx, &Page::default())
        .await
        .unwrap();
    assert_eq!(a.total, 31);
    assert_eq!(a.rows[24]["day"], "2026-10-25");
    assert_eq!(a.rows[30]["day"], "2026-10-31");
    let text = "commands where when in 2026-10 | group by week(when) | count | fill";
    let a = run(&mut conn, text, None, &ctx, &Page::default())
        .await
        .unwrap();
    assert_eq!(a.total, 5);
}

#[devkit::test]
async fn a_live_run_keeps_unrecorded_buckets_unknown(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    sqlx::query("INSERT INTO registry.sources(name,shapes,version,event_types,purpose,expectation,silent_after) VALUES ('terminal.atuin',ARRAY['live-stream'],1,ARRAY['command.executed'],'synthetic query test','continuous',interval '2 days')").execute(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO core.runs (id,name,host,started_at,ended_at) SELECT DISTINCT run_id,'synthetic','synthetic','2026-09-13T04:00:00Z'::timestamptz,'2026-09-16T04:00:00Z'::timestamptz FROM core.events",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let a = ask(
        &mut conn,
        "events where source = terminal.atuin AND when in 2026-09 | group by day(when) | count | fill",
    )
    .await;
    assert_eq!(a.rows[11]["coverage"], "no_data");
    assert!(a.rows[12]["count"].is_null());
    assert_eq!(a.rows[12]["coverage"], "no_data");
    assert_eq!(a.rows[13]["count"], 5);
    assert!(a.rows[14]["count"].is_null());
    assert_eq!(a.rows[14]["coverage"], "no_data");
    assert_eq!(a.rows[16]["coverage"], "no_data");
}

#[devkit::test]
async fn admission_runs_do_not_prove_gaps_and_drift_keeps_recorded_changes(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    sqlx::query("INSERT INTO registry.sources(name,shapes,version,event_types,purpose,expectation,silent_after) VALUES ('terminal.atuin',ARRAY['live-stream'],1,ARRAY['command.executed'],'synthetic query test','continuous',interval '2 days')").execute(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO core.runs (id,name,host,started_at,ended_at) SELECT DISTINCT run_id,'synthetic','synthetic','2026-09-14T04:00:00Z'::timestamptz,'2026-09-14T06:00:00Z'::timestamptz FROM core.events",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    admit_commands(&mut conn, &[("synthetic later", "/src/other")]).await;
    sqlx::query("INSERT INTO core.runs (id,name,host,started_at,ended_at) SELECT DISTINCT e.run_id,'synthetic','synthetic','2026-09-14T08:00:00Z'::timestamptz,'2026-09-14T09:00:00Z'::timestamptz FROM core.events e WHERE NOT EXISTS (SELECT 1 FROM core.runs r WHERE r.id=e.run_id)").execute(&mut conn).await.unwrap();
    let payload: sinex_model::event_types::health::HealthRecord = serde_json::from_value(json!({"provider":"samsung-health","category":"step_daily_trend","native_id":"synthetic-drift","start":null,"end":null,"offset_minutes":null,"values":{"count":1,"synthetic_added_field":true}})).unwrap();
    let event = Event::build(
        &payload,
        "terminal.atuin",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(3),
        [3; 32],
        Class::Open,
    )
    .unwrap();
    let source_question = "sources | fields source,drift | sort by source";
    let before_record = ask_page(
        &mut conn,
        source_question,
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await;
    let before_record_position = current_seq(&mut conn).await.unwrap();
    let drift_id = event.id;
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "synthetic".into(),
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
    sqlx::query("INSERT INTO core.runs (id,name,host,started_at,ended_at) VALUES ($1,'synthetic','synthetic','2026-09-14T08:30:00Z','2026-09-14T08:45:00Z')").bind(batch.run.0).execute(&mut conn).await.unwrap();
    let a = ask(
        &mut conn,
        "sources where source = terminal.atuin | fields source,gaps,drift",
    )
    .await;
    assert_eq!(a.total, 1);
    assert_eq!(a.rows[0]["gaps"], 0);
    assert_eq!(a.rows[0]["drift"]["status"], "changes_recorded");
    assert_eq!(a.rows[0]["drift"]["count"], 1);
    let gaps = ask(&mut conn, "gaps where source = terminal.atuin").await;
    assert_eq!(gaps.total, 0);
    let drift = ask(
        &mut conn,
        "drift where source = terminal.atuin | fields id,payload",
    )
    .await;
    assert_eq!(drift.total, 1);
    assert_eq!(drift.rows[0]["id"], drift_id.to_string());
    let before_archive = ask_page(
        &mut conn,
        source_question,
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await;
    let before = current_seq(&mut conn).await.unwrap();
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![drift_id],
        &NoDerivations,
    )
    .await;
    let now = ask(
        &mut conn,
        "sources where source = terminal.atuin | fields drift",
    )
    .await;
    assert_eq!(now.rows[0]["drift"]["count"], 0);
    for cursor in [before_archive.page.cursor, before_record.page.cursor] {
        let error = run(
            &mut conn,
            source_question,
            None,
            &ctx(),
            &Page {
                total: false,
                size: Some(1),
                cursor,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(error, Error::StaleCursor), "{error}");
    }
    let old = ask(
        &mut conn,
        &format!("drift where source = terminal.atuin | fields id | as of seq {before}"),
    )
    .await;
    assert_eq!(old.total, 1);
    let old = ask(
        &mut conn,
        &format!(
            "drift where source = terminal.atuin | fields id | as of seq {}",
            before_record_position
        ),
    )
    .await;
    assert_eq!(old.total, 0);
}

#[devkit::test]
async fn text_lists_compare_members_and_return_the_declared_array(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    spanning_session(&mut conn).await;
    for (condition, total) in [
        ("payload.cwds = /src/tide", 1),
        ("payload.cwds != /src/tide", 0),
        ("payload.cwds != /src/absent", 1),
        ("payload.cwds ~ TiDe", 1),
        ("payload.cwds ^ /src/o", 1),
        (r#"payload.cwds ~ ",""#, 0),
        ("payload.cwds = (/src/absent | /src/other)", 1),
    ] {
        let answer = ask(
            &mut conn,
            &format!(
                "events where event_type = shell.session AND {condition} | fields payload.cwds"
            ),
        )
        .await;
        assert_eq!(answer.total, total, "{condition}");
        if total == 1 {
            assert_eq!(
                answer.rows[0]["payload.cwds"],
                json!(["/src/tide", "/src/other"])
            );
        }
    }
}

async fn spanning_session(conn: &mut crate::AdmissionContext) {
    let parent: Uuid = sqlx::query_scalar("SELECT id FROM core.events LIMIT 1")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let event = Event::build(
        &sinex_model::event_types::ShellSession {
            host: "synthetic-list".into(),
            session: None,
            started_at: Timestamp::from_unix_secs(BASE - 86400).unwrap(),
            ended_at: Timestamp::from_unix_secs(BASE + 3600).unwrap(),
            end_is_lower_bound: false,
            day: "2026-09-13".into(),
            commands: 1,
            failed: 0,
            cwds: vec!["/src/tide".into(), "/src/other".into()],
        },
        "synthetic.sessions",
        Origin::Derived {
            parents: vec![sinex_model::EventId(parent)],
        },
        ReadingOrder(1),
        [8; 32],
        Class::Open,
    )
    .unwrap();
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "synthetic".into(),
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
}

#[devkit::test]
async fn filled_recall_keeps_recorded_buckets_before_its_window_and_intersects_filters(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    spanning_session(&mut conn).await;
    let answer = ask(&mut conn, "recall sinex:window/2026-09-14T08:30:00Z/2026-09-14T09:00:00Z | group by day(when) | count | fill").await;
    assert_eq!(answer.total, 2);
    assert_eq!(answer.rows[0]["day"], "2026-09-13");
    assert_eq!(answer.rows[0]["count"], 1);
    assert_eq!(answer.rows[0]["coverage"], "recorded");
    assert_eq!(answer.rows[1]["day"], "2026-09-14");
    assert!(answer.rows[1]["count"].is_null());
    let answer = ask(&mut conn, "recall sinex:window/2026-09-13T04:00:00Z/2026-09-16T04:00:00Z where when >= 2026-09-14T04:00:00Z AND when < 2026-09-15T04:00:00Z | group by day(when) | count | fill").await;
    assert_eq!(answer.total, 1);
    assert_eq!(answer.rows[0]["day"], "2026-09-14");
    assert_eq!(answer.rows[0]["count"], 10);
}

#[devkit::test]
async fn gap_replay_keeps_the_occurrence_and_cites_the_current_reading(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::{ArchiveRequest, ReplayScope, event_types::capture::Gap};

    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let context = ctx();
    let query = "gaps | fields stream";
    assert!(bind("gaps | fields payload.reason", &context).is_err());
    assert!(bind("gaps | fields event_type", &context).is_err());
    let material = MaterialId::new();
    let mut previous = None;
    for archived in [0, 1] {
        let event = Event::build(
            &Gap {
                stream: "input".into(),
                start: Some(Timestamp::from_unix_secs(BASE).unwrap()),
                end: None,
                reason: "disconnected".into(),
                sequence: None,
            },
            "fixture.capture",
            Origin::Record {
                location: RecordLocation {
                    material,
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            [1; 32],
            Class::Open,
        )
        .unwrap();
        let id = event.id;
        let operation = OperationId::new();
        let batch = Batch {
            run: RunId::new(),
            kind: BatchKind::Replay {
                operation,
                source: None,
                host: None,
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events: vec![event],
            }],
            archive: vec![ArchiveRequest::Replay {
                offsets: None..None,
                operation,
                scope: ReplayScope {
                    materials: vec![material],
                    ..Default::default()
                },
                failed_records: vec![],
            }],
        };
        let mut tx = conn.begin().await.unwrap();
        let outcome = tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
        assert_eq!((outcome.replay_archived, outcome.admitted), (archived, 1));
        tx.commit().await.unwrap();

        let page = read_page(&mut conn, query, &context, &Page::default(), None)
            .await
            .unwrap();
        assert_eq!(page.answer.rows, [json!({"stream":"input"})]);
        assert_eq!(page.event_ids, [None]);

        let seq = current_seq(&mut conn).await.unwrap();
        let answer = super::signals::watch_query(&mut conn, query, &context, seq)
            .await
            .unwrap();
        assert!(answer.incomplete.is_none());
        assert_eq!(answer.rows.len(), 1);
        let row = &answer.rows[0];
        assert_eq!(row.result, page.answer.rows[0]);
        assert_eq!(row.event, Some(id));
        assert_eq!(row.reference, Some(format!("sinex:ev/{id}")));
        assert_eq!(row.parents, [id]);
        assert_eq!(row.observed, id.ts_coided());
        let events = super::signals::watch_query(
            &mut conn,
            "events where event_type = capture.gap | fields source",
            &context,
            seq,
        )
        .await
        .unwrap();
        assert_eq!(events.rows.len(), 1);
        assert_eq!(row.identity, events.rows[0].identity);
        if let Some((old_id, identity)) = previous {
            assert_ne!(id, old_id);
            assert_eq!(row.identity, identity);
        }
        previous = Some((id, row.identity.clone()));
    }
}

#[devkit::test]
async fn recorded_gaps_follow_the_cut_and_current_grants_on_a_mixed_source(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::event_types::capture::Gap;

    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut reader = PgConnection::connect(&db.url(None)).await.unwrap();
    let source = "terminal.atuin";
    world(&mut conn).await;
    sqlx::query("INSERT INTO registry.sources(name,shapes,version,event_types,purpose,expectation,silent_after) VALUES ($1,ARRAY['live-stream','export-archive'],1,ARRAY['command.executed','capture.gap'],'synthetic mixed source','continuous',interval '2 days')")
        .bind(source).execute(&mut conn).await.unwrap();
    let at = Timestamp::from_unix_secs(BASE).unwrap();
    let make_gap = |stream: &str, why: &str, start, class| {
        Event::build(
            &Gap {
                stream: stream.into(),
                start,
                end: Some(at),
                reason: why.into(),
                sequence: None,
            },
            source,
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            [0; 32],
            class,
        )
        .unwrap()
    };
    let first = make_gap("host-a/input", "disconnected", Some(at), Class::Open);
    let first_id = first.id;
    let second = make_gap("host-a/input", "overflow", Some(at), Class::Open);
    let private = make_gap("host-b/input", "private interruption", None, Class::Guarded);
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "synthetic".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![first, second, private],
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    let cut = current_seq(&mut conn).await.unwrap();
    let q = format!("gaps where source = {source} | sort by start | as of seq {cut}");
    let count = format!("sources where source = {source} | fields gaps | as of seq {cut}");
    set_grants(&mut reader, "").await.unwrap();
    let first_page = ask_page(
        &mut reader,
        &q,
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await;
    assert_eq!(first_page.total, 2);
    let second_page = ask_page(
        &mut reader,
        &q,
        Page {
            total: false,
            size: Some(1),
            cursor: first_page.page.cursor,
        },
    )
    .await;
    assert_eq!(second_page.total, 2);
    assert_ne!(first_page.rows[0]["reason"], second_page.rows[0]["reason"]);
    assert_eq!(first_page.rows[0]["run"], second_page.rows[0]["run"]);
    assert_eq!(ask(&mut reader, &count).await.rows, [json!({"gaps":2})]);

    // A later historical import and declaration edit cannot reinterpret this cut.
    admit_commands(&mut conn, &[("synthetic historical reading", "/src/other")]).await;
    sqlx::query("UPDATE registry.sources SET shapes=ARRAY['export-archive'] WHERE name=$1")
        .bind(source)
        .execute(&mut conn)
        .await
        .unwrap();
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![first_id],
        &NoDerivations,
    )
    .await;
    assert_eq!(ask(&mut reader, &q).await.total, 2);
    assert_eq!(ask(&mut reader, "gaps").await.total, 1);

    set_grants(&mut reader, "guarded").await.unwrap();
    let guarded = ask(&mut reader, &q).await;
    assert_eq!(guarded.total, 3);
    let hidden = guarded
        .rows
        .iter()
        .find(|row| row["stream"] == "host-b/input")
        .unwrap();
    assert!(hidden["start"].is_null());
    assert_eq!(ask(&mut reader, &count).await.rows, [json!({"gaps":3})]);
    set_grants(&mut reader, "").await.unwrap();
    assert_eq!(ask(&mut reader, &q).await.total, 2);
}

#[devkit::test]
async fn hourly_fill_names_only_hours_that_occurred(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ctx = Context::new(
        "2026-11-01T00:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        jiff::civil::Time::constant(4, 30, 0, 0),
    );
    for (date, hours) in [("2026-03-29", vec![1, 3]), ("2026-10-25", vec![1, 2, 3])] {
        let text = format!(
            "commands where when >= {date} 01:00 AND when < {date} 04:00 | group by hour(when) | count | fill | sort by hour"
        );
        let answer = run(&mut conn, &text, None, &ctx, &Page::default())
            .await
            .unwrap();
        assert_eq!(
            answer
                .rows
                .iter()
                .map(|row| row["hour"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            hours
        );
    }
}
