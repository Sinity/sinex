//! State span endpoints are independent of an event's occurrence clock.
use super::*;

async fn adjacent_ticks(conn: &mut crate::AdmissionContext) -> Vec<Uuid> {
    use sinex_model::event_types::shell::CommandImported;
    let events: Vec<_> = [
        ("before", Some("1999-12-31T23:59:59.999999Z")),
        ("epoch", Some("2000-01-01T00:00:00.000000Z")),
        ("after", Some("2000-01-01T00:00:00.000001Z")),
        ("recent", Some("2026-09-14T08:00:00.000000Z")),
        ("unknown", None),
    ]
    .into_iter()
    .map(|(label, at)| {
        Event::build(
            &CommandImported {
                command: label.into(),
                hostname: "synthetic".into(),
                started_at: at.map(|at| serde_json::from_value(json!(at)).unwrap()),
                header_elapsed: None,
                paths: vec![],
                n: 0,
            },
            "synthetic.time",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            *blake3::hash(label.as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap()
    })
    .collect();
    let ids = events.iter().map(|event| event.id.0).collect();
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(
        &Batch {
            run: RunId::new(),
            kind: BatchKind::Api {
                actor: "test".into(),
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events,
            }],
            archive: vec![],
        },
        &NoDerivations,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    ids
}

#[devkit::test]
async fn fractional_bounds_select_exact_rows_and_lifecycle_subjects(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = adjacent_ticks(&mut conn).await;
    let selected = "events where source = synthetic.time";
    for (instant, split) in [
        ("1999-12-31T23:59:59.999999999Z", 1),
        ("2000-01-01T00:00:00.000000001Z", 2),
    ] {
        for (op, expected) in [
            ("=", &ids[..0]),
            ("!=", &ids[..4]),
            ("<", &ids[..split]),
            ("<=", &ids[..split]),
            (">", &ids[split..4]),
            (">=", &ids[split..4]),
        ] {
            for query in [
                format!("{selected} AND when {op} {instant} | sort by when | fields id"),
                format!(
                    "{selected} | sort by when | fields id, when as t | where t {op} {instant} | fields id"
                ),
            ] {
                let answer = ask(&mut conn, &query).await;
                assert_eq!(answer.total, expected.len() as i64, "{query}");
                assert_eq!(
                    column(&answer, "id"),
                    expected.iter().map(|id| json!(id)).collect::<Vec<_>>(),
                    "{query}"
                );
            }
        }
    }
    let aligned = "2000-01-01T00:00:00.000000Z";
    let off_grid = "2000-01-01T00:00:00.000000001Z";
    let not = ask(
        &mut conn,
        &format!("{selected} AND NOT (when = {off_grid}) | sort by when | fields id"),
    )
    .await;
    assert_eq!(
        column(&not, "id"),
        ids[..4].iter().map(|id| json!(id)).collect::<Vec<_>>()
    );
    let set = ask(
        &mut conn,
        &format!("{selected} AND when = ({aligned} | {off_grid}) | fields id"),
    )
    .await;
    assert_eq!(column(&set, "id"), [json!(ids[1])]);
    for (instant, expected) in [(aligned, vec![EventId(ids[1])]), (off_grid, vec![])] {
        let text = format!("{selected} | fields when as t | where t = {instant} | fields t");
        let (_, subjects) =
            Question::select_lifecycle(&mut conn, &text, &ctx(), LifecycleUnits::Events)
                .await
                .unwrap();
        let sinex_model::lifecycle::Scope::Events { events, .. } = &subjects.scope else {
            panic!("expected event scope, got {:?}", subjects.scope);
        };
        assert_eq!(subjects.count, expected.len() as u64);
        assert_eq!(*events, expected);
    }
    assert_eq!(ask(&mut conn, selected).await.total, 5);
}

#[devkit::test]
async fn computed_instants_survive_projection_join_calendar_and_cursor(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = adjacent_ticks(&mut conn).await;
    let base = format!("events where id = {}", ids[3]);
    let answer = ask(
        &mut conn,
        &format!(
            "{base} | fields when, when + 0.000000001s as shifted
         | fields shifted, shifted - when as delta | where delta > 0s"
        ),
    )
    .await;
    assert_eq!(
        answer.rows,
        [json!({"shifted": "2026-09-14T08:00:00.000000001+00:00", "delta": 0.000000001})]
    );
    let query = format!(
        "{base} | join ({base} | fields when + 0.000000001s as shifted, source) on source = source
         | where match.shifted > 2026-09-14T08:00:00.000000Z
         | fields match.shifted - when as delta"
    );
    assert_eq!(
        column(&ask(&mut conn, &query).await, "delta"),
        [json!(0.000000001)]
    );
    for (offset, expected) in [("0s", 1), ("0.000000001s", 0)] {
        let query =
            format!("{base} | join ({base} | fields when + {offset} as shifted) on when = shifted");
        assert_eq!(ask(&mut conn, &query).await.total, expected, "{query}");
    }
    let query = format!(
        "{base} | fields source, when + 0.000000001s as shifted
         | group by source | agg min(shifted) as first
         | where first > 2026-09-14T08:00:00.000000Z | fields first"
    );
    assert_eq!(
        column(&ask(&mut conn, &query).await, "first"),
        [json!("2026-09-14T08:00:00.000000001+00:00")]
    );
    let query =
        format!("{base} | fields when - 0.000000001s as shifted | fields hour(shifted) as hour");
    assert_eq!(column(&ask(&mut conn, &query).await, "hour"), [json!(7)]);
    let query = format!(
        "events where id = ({} | {}) |
         fields id, when + 0.000000001s as shifted | sort by shifted",
        ids[2], ids[3],
    );
    let first = ask_page(
        &mut conn,
        &query,
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await;
    assert_eq!(column(&first, "id"), [json!(ids[2])]);
    let next = ask_page(
        &mut conn,
        &query,
        Page {
            total: false,
            size: Some(1),
            cursor: Some(first.page.cursor.unwrap()),
        },
    )
    .await;
    assert_eq!(column(&next, "id"), [json!(ids[3])]);
    assert_eq!(next.total, 2);
    assert!(next.page.cursor.is_none());
}

#[devkit::test]
async fn fractional_bound_keeps_timestamp_index_condition(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    sqlx::query(
        "INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,
            ts_orig,ts_quality,commit_seq,payload,reading_order,record_hash,class)
         SELECT uuidv7(),'command.imported','synthetic.time',uuidv7(),uuidv7(),n,
            '2000-01-01T00:00:00Z'::timestamptz + n * interval '1 microsecond',
            'intrinsic',1,'{}',1,decode(repeat('01',32),'hex'),'open'
         FROM generate_series(1, 5000) n",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("ANALYZE core.events")
        .execute(&mut conn)
        .await
        .unwrap();
    async fn explain_native(conn: &mut PgConnection, operator: &str) -> Json {
        let text = format!(
            "events where event_type = command.imported
             AND when {operator} 2000-01-01T00:00:00.004998001Z | fields id"
        );
        let context = ctx();
        let plan = bind(&text, &context).unwrap();
        let compiled = compile::Compiler::new(&context, 1).compile(&plan).unwrap();
        let (statement, values) = compiled.answer.render();
        let explain = format!("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) {statement}");
        sql::bind_scalar(sqlx::query_scalar(&explain), values)
            .fetch_one(conn)
            .await
            .unwrap()
    }
    let native = explain_native(&mut conn, ">=").await;
    let numeric: Json = sqlx::query_scalar(
        "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF)
         SELECT id FROM core.events WHERE event_type = 'command.imported'
         AND extract(epoch from ts_orig) >= 946684800.004998001",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    fn plan_has(node: &Json, predicate: &impl Fn(&Json) -> bool) -> bool {
        predicate(node)
            || node["Plans"]
                .as_array()
                .is_some_and(|plans| plans.iter().any(|plan| plan_has(plan, predicate)))
    }
    let time_index = |node: &Json| {
        node["Index Cond"]
            .as_str()
            .is_some_and(|cond| cond.contains("ts_orig >="))
    };
    assert_eq!(
        native[0]["Plan"]["Actual Rows"].as_f64(),
        Some(2.),
        "{native}"
    );
    assert_eq!(
        numeric[0]["Plan"]["Actual Rows"].as_f64(),
        Some(2.),
        "{numeric}"
    );
    assert!(plan_has(&native[0]["Plan"], &time_index), "{native}");
    assert!(!plan_has(&numeric[0]["Plan"], &time_index), "{numeric}");

    let equality = explain_native(&mut conn, "=").await;
    assert_eq!(
        equality[0]["Plan"]["Actual Rows"].as_f64(),
        Some(0.),
        "{equality}"
    );
    assert!(
        plan_has(&equality[0]["Plan"], &|node| node["One-Time Filter"]
            == "false"),
        "{equality}"
    );
}

async fn marks(conn: &mut crate::AdmissionContext) {
    let events = [1, 2]
        .into_iter()
        .map(|offset| {
            Event::build(
                &sinex_model::event_types::query::Mark {
                    host: "synthetic".into(),
                    at: Timestamp::from_unix_secs(BASE + offset).unwrap(),
                    text: Some(format!("mark-{offset}")),
                    cwd: None,
                    command: None,
                    app: None,
                    title: None,
                    by: "synthetic".into(),
                    written_at: Timestamp::from_unix_secs(BASE + offset).unwrap(),
                    command_record: None,
                    focus_record: None,
                },
                "synthetic.marks",
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                *blake3::hash(format!("mark-{offset}").as_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap()
        })
        .collect();
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "synthetic".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
}

#[devkit::test]
async fn matched_endpoints_keep_spans_and_half_open_membership(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("work", "/synthetic")]).await;
    marks(&mut conn).await;
    let start = ask(
        &mut conn,
        "commands | join near (commands) within 0s at match.start | fields match.distance",
    )
    .await;
    assert_eq!(start.rows[0]["match.distance"].as_f64(), Some(0.));
    let end = ask(
        &mut conn,
        "commands | join near (commands) within 2s at match.end | fields match.distance",
    )
    .await;
    assert_eq!(end.rows[0]["match.distance"].as_f64(), Some(2.));
    let contained=ask(&mut conn,"commands | join containing (events where event_type = operator.mark) at match.when | fields match.payload.text").await;
    assert_eq!(column(&contained, "match.payload.text"), [json!("mark-1")]);
    let during=ask(&mut conn,"events where event_type = operator.mark AND during (commands) at match.end | fields payload.text").await;
    assert_eq!(column(&during, "payload.text"), [json!("mark-1")]);
    for (start, end, expected) in [
        ("00.000000001Z", "00.000000002Z", 1),
        ("02.000000000Z", "02.000000001Z", 0),
        ("01.999999999Z", "02.000000000Z", 1),
    ] {
        let text = format!(
            "commands where overlaps 2026-09-14T08:00:{start} .. 2026-09-14T08:00:{end} | fields id"
        );
        assert_eq!(ask(&mut conn, &text).await.total, expected, "{text}");
    }
}

#[devkit::test]
async fn missing_span_is_unknown_and_known_matches_win(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("work", "/synthetic")]).await;
    marks(&mut conn).await;
    let missing=ask(&mut conn,"commands where NOT near (events where event_type = operator.mark) within 1h at match.start").await;
    assert_eq!(
        missing.total, 0,
        "negation does not turn an absent span into a match"
    );
    let mixed=ask(&mut conn,"commands where near (events where event_type:(command.fused|operator.mark)) within 0s at match.start").await;
    assert_eq!(
        mixed.total, 1,
        "a known matching candidate wins over unknown candidates"
    );
    let no_match=ask(&mut conn,"events where event_type = operator.mark AND NOT near (events where event_type:(command.fused|operator.mark)) within 0s at match.start").await;
    assert_eq!(
        no_match.total, 0,
        "without a known match an unknown candidate remains unknown"
    );
}

/// Admit synthetic player reports `(player, title, status, seconds after
/// BASE, length in µs)` and return their IDs in order.
async fn player_reports(
    conn: &mut crate::AdmissionContext,
    reports: &[(&str, &str, &str, i64, Option<i64>)],
) -> Vec<EventId> {
    use sinex_model::event_types::session::{CaptureProgram, PlayerChanged};
    let events: Vec<_> = reports
        .iter()
        .map(|(player, title, status, offset, length_us)| {
            Event::build(
                &PlayerChanged {
                    bus_message: None,
                    captured_by: CaptureProgram::Sinex,
                    received_at: Timestamp::from_unix_secs(BASE + offset).unwrap(),
                    player: format!("org.mpris.MediaPlayer2.{player}"),
                    status: Some((*status).into()),
                    title: Some((*title).into()),
                    artists: vec!["synthetic".into()],
                    album: None,
                    url: None,
                    length_us: *length_us,
                    position_us: None,
                    snapshot: false,
                    heartbeat: false,
                    properties: Default::default(),
                },
                "synthetic.player",
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                *blake3::hash(title.as_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap()
        })
        .collect();
    let ids = events.iter().map(|event| event.id).collect();
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "synthetic".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    ids
}

/// How far each stored player report reaches, by title: seconds after BASE,
/// or `None` while it is ongoing.
async fn report_reach(conn: &mut PgConnection) -> Vec<(String, Option<i64>)> {
    sqlx::query_as(
        "SELECT e.payload->>'title', extract(epoch FROM l.ended_at)::bigint - $1
         FROM core.live_intervals l JOIN core.events e ON e.id = l.event_id
         WHERE l.event_type = 'player.changed' ORDER BY 1",
    )
    .bind(BASE)
    .fetch_all(conn)
    .await
    .unwrap()
}

const MINUTE_US: i64 = 60_000_000;
const WINDOW: &str = "overlaps 2026-09-14T08:04:00Z .. 2026-09-14T08:06:00Z";

/// A player's report lasts until the same player's next report, at most its
/// length; only the latest report of unknown length is ongoing. Old streams
/// stay out of later windows, a skipped track ends at the next report, and a
/// stream that starts inside a window is in it.
#[devkit::test]
async fn player_reports_last_until_the_same_players_next_report(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = player_reports(
        &mut conn,
        &[
            ("one", "old-stream", "Playing", -3600, None),
            ("one", "endless", "Playing", -3000, Some(i64::MAX)),
            ("one", "skipped", "Playing", -120, Some(10 * MINUTE_US)),
            ("one", "paused", "Paused", 60, Some(10 * MINUTE_US)),
            ("one", "stream", "Playing", 300, None),
            ("two", "other", "Playing", -600, Some(20 * MINUTE_US)),
        ],
    )
    .await;
    let reach = |pairs: &[(&str, Option<i64>)]| -> Vec<(String, Option<i64>)> {
        pairs.iter().map(|(t, r)| ((*t).to_owned(), *r)).collect()
    };
    assert_eq!(
        report_reach(&mut conn).await,
        reach(&[
            ("endless", Some(-120)),
            ("old-stream", Some(-3000)),
            ("other", Some(600)),
            ("paused", Some(300)),
            ("skipped", Some(60)),
            ("stream", None),
        ])
    );
    let in_window = [json!("other"), json!("stream")];
    for text in [
        format!("plays where {WINDOW} | sort by title | fields title"),
        format!(
            "events where event_type = player.changed AND {WINDOW} | sort by payload.title | fields payload.title as title"
        ),
        format!("events where {WINDOW} | sort by payload.title | fields payload.title as title"),
    ] {
        let answer = ask(&mut conn, &text).await;
        assert_eq!(column(&answer, "title"), in_window, "{text}");
    }
    let recalled = read_recall(
        &mut conn,
        "recall 2026-09-14T08:05:00Z ±60s | where event_type = player.changed | sort by payload.title | fields payload.title as title",
        &ctx(),
        &Page::default(),
    )
    .await
    .unwrap();
    assert_eq!(column(&recalled.answer, "title"), in_window);

    // The end a read sees at an earlier position is the one the head had
    // there: a later report, then its archive, change the head only.
    let ends = "plays | sort by title | fields title, end";
    let before = current_seq(&mut conn).await.unwrap();
    let at_head = ask(&mut conn, ends).await.rows;
    let later = player_reports(&mut conn, &[("one", "next", "Playing", 330, None)]).await;
    assert_eq!(
        report_reach(&mut conn)
            .await
            .into_iter()
            .find(|(t, _)| t == "stream"),
        Some(("stream".into(), Some(330)))
    );
    let as_of = format!("{ends} | as of seq {before}");
    assert_eq!(ask(&mut conn, &as_of).await.rows, at_head);
    let middle = current_seq(&mut conn).await.unwrap();
    let with_next = ask(&mut conn, ends).await.rows;
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        later,
        &NoDerivations,
    )
    .await;
    assert_eq!(ask(&mut conn, ends).await.rows, at_head);
    assert_eq!(
        ask(&mut conn, &format!("{ends} | as of seq {middle}"))
            .await
            .rows,
        with_next
    );
    // Archiving a report hands the report it ended its next end; restoring
    // it ends that report again.
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![ids[3]],
        &NoDerivations,
    )
    .await;
    let reached = report_reach(&mut conn).await;
    assert!(
        reached.contains(&("skipped".into(), Some(300))),
        "{reached:?}"
    );
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Restore,
        vec![ids[3]],
        &NoDerivations,
    )
    .await;
    assert!(
        report_reach(&mut conn)
            .await
            .contains(&("skipped".into(), Some(60)))
    );
}
