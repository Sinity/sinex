//! Signal adapters preserve record identity independently of displayed fields.
use super::*;
use crate::query::signals::validate_standing;

const SOURCE: crate::query::signals::SignalSource = crate::query::signals::SignalSource {
    name: "sinex.signals",
    parser: "signals",
    notification: "notification.shown",
};

pub(super) async fn standing_query(
    conn: &mut PgConnection,
    text: &str,
    context: &Context,
    seq: i64,
) -> crate::Result<crate::query::signals::SignalAnswer> {
    crate::query::initialize_calendar(conn).await?;
    crate::query::signals::evaluate(conn, text, context, seq, SOURCE).await
}

#[devkit::test]
async fn standing_queries_keep_fractional_instants_exact(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("tick", "/synthetic")]).await;
    let seq = current_seq(&mut conn).await.unwrap();
    for (instant, expected) in [
        ("2026-09-14T08:00:00.000000Z", vec![Some(EventId(ids[0].0))]),
        ("2026-09-14T08:00:00.000000001Z", vec![]),
    ] {
        let text = format!("commands where when = {instant} | fields command");
        let answer = standing_query(&mut conn, &text, &ctx(), seq).await.unwrap();
        assert!(answer.incomplete.is_none());
        assert_eq!(
            answer.rows.iter().map(|row| row.event).collect::<Vec<_>>(),
            expected
        );
    }
}

#[devkit::test]
async fn standing_queries_keep_record_and_group_keys_through_fields_and_replay(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let mut tx = conn.begin().await.unwrap();
    let seq = current_seq(&mut tx).await.unwrap();
    let plain = standing_query(
        &mut tx,
        "commands | sort by when | fields command",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(plain.rows.len(), 5);
    assert!(plain.incomplete.is_none());
    assert!(plain.rows.iter().all(|row| {
        row.reference
            .as_deref()
            .is_some_and(|reference| reference.starts_with("sinex:ev/"))
    }));
    assert!(
        plain
            .rows
            .iter()
            .all(|row| { row.identity.starts_with("native:") })
    );
    assert!(
        plain
            .rows
            .iter()
            .all(|row| row.result.as_object().unwrap().len() == 1)
    );
    let keys = plain
        .rows
        .iter()
        .map(|row| row.identity.clone())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(keys.len(), 5);
    let group = standing_query(
        &mut tx,
        "commands | group by cwd | count | sort by cwd | fields count",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(group.rows.len(), 4);
    // Projection hides cwd and every reading ID. Each group still carries
    // exactly its own contributors, including both commands in /src/tide.
    for (row, members) in group
        .rows
        .iter()
        .zip([vec![3], vec![0, 4], vec![1], vec![2]])
    {
        let mut expected: Vec<_> = members.into_iter().map(|i| EventId(ids[i].0)).collect();
        expected.sort_unstable();
        assert_eq!(row.parents, expected);
        assert_eq!(row.observed, expected.last().unwrap().ts_coided());
        assert_eq!((row.start, row.end), (None, None));
        assert_eq!(row.result, json!({"count": expected.len()}));
    }
    assert!(group.rows.iter().all(|row| row.reference.is_none()));
    assert_eq!(
        group
            .rows
            .iter()
            .map(|row| row.identity.as_str())
            .collect::<Vec<_>>(),
        [
            "[\"/home/iris\"]",
            "[\"/src/tide\"]",
            "[\"/src/tide/tools\"]",
            "[\"/src/tidepool\"]"
        ]
    );
    tx.rollback().await.unwrap();
    // A new interpretation of one derived key changes the event ID,
    // while the standing occurrence remains the same cited key.
    let old = ids[0].0;
    let mut event = Event::build(
        &CommandFused {
            record: format!("command.executed:{}", ids[0].1),
            command: "a changed interpretation".into(),
            host: "kestrel".into(),
            started_at: Timestamp::from_unix_secs(BASE).unwrap(),
            cwd: Some("/src/tide".into()),
            session: Some("s".into()),
            duration_ns: Some(2_000_000_000),
            exit_code: Some(0),
            execution: None,
            members: vec![sinex_model::event_types::fused::Member {
                record: format!("fixture:{}", "terminal.atuin"),
                source: "terminal.atuin".into(),
                event_type: "command.executed".into(),
                joined: sinex_model::event_types::fused::Joined::Lead,
            }],
            basis: sinex_model::event_types::fused::Basis::Rule,
            ambiguous: 1,
            competitors: vec![],
            rule_version: 1,
        },
        "derive.shell-fusion",
        Origin::Derived {
            parents: vec![EventId(ids[0].1)],
        },
        ReadingOrder(2),
        [9; 32],
        Class::Open,
    )
    .unwrap();
    let new = event.id;
    event.reading_order = ReadingOrder(2);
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
    let outcome = tx.admit(&batch, &NoDerivations).await.unwrap();
    assert_eq!(outcome.replaced, 1);
    tx.commit().await.unwrap();
    let seq = current_seq(&mut conn).await.unwrap();
    let replayed = standing_query(
        &mut conn,
        "commands | sort by when | fields command",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(
        replayed
            .rows
            .iter()
            .map(|row| row.identity.clone())
            .collect::<std::collections::BTreeSet<_>>(),
        keys
    );
    assert!(replayed.rows.iter().any(|row| row.event == Some(new)));
    assert!(
        replayed
            .rows
            .iter()
            .all(|row| row.event != Some(EventId(old)))
    );
}

#[devkit::test]
async fn signal_observations_do_not_feed_standing_event_queries(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let signal = admit_signal_outcome(&mut conn).await;
    let seq = current_seq(&mut conn).await.unwrap();
    let answer = standing_query(
        &mut conn,
        "events | group by event_type | count",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(answer.rows.len(), 2);
    assert!(answer.rows.iter().all(|row| {
        !row.result["event_type"]
            .as_str()
            .unwrap()
            .starts_with("signal.")
    }));
    assert!(answer.rows.iter().all(|row| row.parents.len() == 5));
    // An inner match also contributes to the outer reading, even when
    // neither event ID appears in the projection.
    let near = standing_query(
        &mut conn,
        "commands where near (events) within 0s | sort by when | fields command",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(near.rows.len(), ids.len());
    for (row, (fused, source)) in near.rows.iter().zip(ids) {
        let mut expected = vec![EventId(fused), EventId(source)];
        expected.sort_unstable();
        let mut parents = row.parents.clone();
        parents.sort_unstable();
        assert_eq!(parents, expected);
        assert_eq!(row.result.as_object().unwrap().len(), 1);
    }
    let trace = standing_query(&mut conn, &format!("trace {signal}"), &ctx(), seq)
        .await
        .unwrap();
    assert!(trace.rows.is_empty());
}

#[devkit::test]
async fn standing_join_occurrences_follow_each_matching_record_through_replay(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::event_types::operator::LogEntry;

    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let commands =
        admit_commands(&mut conn, &[("anchor", "/fixture"), ("bridge", "/fixture")]).await;
    let anchor = EventId(commands[0].0);
    let bridge = EventId(commands[1].0);
    admit_signal_outcome(&mut conn).await;
    let material = MaterialId::new();
    let inner =
        "events where source = fixture.matches OR event_type = signal.outcome | fields when";
    let nested = format!(
        "commands where command = bridge | join near ({inner}) within 5m \
         | sort by match.when | fields when"
    );
    let pairs = format!(
        "commands where command = anchor | join near ({inner}) within 5m \
         | sort by match.when | fields command"
    );
    let nested_pairs = format!(
        "commands where command = anchor | join near ({nested}) within 5m | fields command"
    );
    let predicate =
        format!("commands where command = anchor AND near ({inner}) within 5m | fields command");
    let context = ctx();
    let projected = json!({"command": "anchor"});
    let sorted = |mut parents: Vec<EventId>| {
        parents.sort_unstable();
        parents
    };
    let mut original = None;

    // Reversing the time order changes the positions of the two matches.
    for (order, times) in [(1, [10, 20]), (2, [20, 10])] {
        let mut readings = Vec::new();
        for (record_offset, seconds) in [17, 29].into_iter().zip(times) {
            let event = Event::build(
                &LogEntry {
                    written_at: Some(Timestamp::from_unix_secs(BASE + seconds).unwrap()),
                    label: None,
                    text: format!("reading {order}"),
                },
                "fixture.matches",
                Origin::Record {
                    location: RecordLocation {
                        material,
                        record_offset,
                    },
                    output_index: 0,
                },
                ReadingOrder(order),
                [order as u8; 32],
                Class::Open,
            )
            .unwrap();
            readings.push(event.id);
            let outcome = admit_signal_fixture(&mut conn, event).await;
            if order == 1 {
                assert_eq!(outcome.admitted, 1);
            } else {
                assert_eq!(outcome.replaced, 1);
            }
        }
        if order == 1 {
            // The ordinary join admits the signal observation as a third match.
            assert_eq!(ask(&mut conn, &pairs).await.rows.len(), 3);
        }

        let seq = current_seq(&mut conn).await.unwrap();
        let (left, right) = (readings[0], readings[1]);
        let cases = [
            (&pairs, vec![vec![anchor, left], vec![anchor, right]]),
            (
                &nested_pairs,
                vec![vec![anchor, bridge, left], vec![anchor, bridge, right]],
            ),
            (&predicate, vec![vec![anchor, left, right]]),
        ];
        let mut occurrences = Vec::new();
        for (query, expected_parents) in cases {
            let answer = standing_query(&mut conn, query, &context, seq)
                .await
                .unwrap();
            assert!(answer.incomplete.is_none(), "{query}");
            assert_eq!(answer.rows.len(), expected_parents.len(), "{query}");
            let mut keys = Vec::new();
            for parents in expected_parents {
                let expected = sorted(parents);
                let row = answer
                    .rows
                    .iter()
                    .find(|row| sorted(row.parents.clone()) == expected);
                let row = row.unwrap_or_else(|| panic!("{query}: missing parents {expected:?}"));
                assert_eq!(row.result, projected);
                assert_eq!(row.observed, expected.last().unwrap().ts_coided());
                assert_eq!(row.start, Some(Timestamp::from_unix_secs(BASE).unwrap()));
                assert_eq!(row.end, None);
                keys.push(row.identity.clone());
            }
            if let [left, right] = keys.as_slice() {
                assert_ne!(left, right, "{query}");
            }
            occurrences.push(keys);
        }

        if let Some((old_readings, old_occurrences)) = original {
            assert!(
                readings
                    .iter()
                    .zip(old_readings)
                    .all(|(new, old)| *new != old)
            );
            assert_eq!(occurrences, old_occurrences);
        }
        original = Some((readings, occurrences));
    }
}

#[devkit::test]
async fn standing_live_matches_keep_the_outer_interval(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let start = Timestamp::from_unix_secs(BASE).unwrap();
    let end = Timestamp::from_unix_secs(BASE + 90).unwrap();
    let interval =
        |name: &str, ended_at: Option<Timestamp>| sinex_model::event_types::StateInterval {
            interval_id: name.into(),
            state_kind: "desktop.focus".into(),
            subject_id: Some(name.into()),
            label: Some("partner".into()),
            started_at: start,
            ended_at,
            started_at_evidence: None,
            ended_at_evidence: None,
            fenced_at: None,
            start_event_type: "window.focused".into(),
            end_event_type: ended_at.map(|_| "window.focused".into()),
            attributes: Default::default(),
        };
    admit_derived(
        &mut conn,
        &[interval("closed", Some(end)), interval("open", None)],
    )
    .await;
    let partner = EventId(admit_commands(&mut conn, &[("partner", "/")]).await[0].0);
    let seq = current_seq(&mut conn).await.unwrap();
    for (outer, expected_end) in [("intervals where open = false", Some(end)), ("now", None)] {
        let query = format!("{outer} | join (commands) on subject = command | fields state");
        let answer = standing_query(&mut conn, &query, &ctx(), seq)
            .await
            .unwrap();
        assert!(
            validate_standing(&mut conn, &query, &ctx(), SOURCE)
                .await
                .unwrap()
        );
        assert_eq!(answer.rows.len(), 1, "{query}");
        let row = &answer.rows[0];
        assert_eq!((row.start, row.end), (Some(start), expected_end));
        assert_eq!(row.observed, partner.ts_coided());
        assert!(row.parents.contains(&partner));
    }
}

async fn admit_signal_outcome(conn: &mut crate::AdmissionContext) -> EventId {
    let event = Event::build(
        &sinex_model::event_types::signal::OutcomeRecorded {
            delivery_id: "fixture".into(),
            outcome: ::signals::Outcome::Shown,
            recorded_at: Timestamp::from_unix_secs(BASE).unwrap(),
        },
        "sinex.signals",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [7; 32],
        Class::Open,
    )
    .unwrap();
    let id = event.id;
    assert_eq!(admit_signal_fixture(conn, event).await.admitted, 1);
    id
}

async fn admit_signal_fixture(conn: &mut crate::AdmissionContext, event: Event) -> crate::Outcome {
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "fixture".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![event],
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    let result = tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    result
}
fn fired(reports: Vec<::signals::Report>) -> usize {
    reports
        .iter()
        .filter(|report| matches!(report, ::signals::Report::Fired(_)))
        .count()
}
fn observation(identity: String, reference: String, at: i64) -> ::signals::Row {
    ::signals::Row {
        occurrence: ::signals::Occurrence {
            id: identity,
            period: "record".into(),
        },
        reference,
        observed: at,
        start: Some(at),
        end: None,
        origin: ::signals::Origin::Source,
        evidence: json!({"fixture":true}),
    }
}
#[devkit::test]
async fn privacy_key_rules_and_new_readings_do_not_refire_the_fact(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let seq = current_seq(&mut conn).await.unwrap();
    let question = "commands | sort by when | fields command";
    let before = standing_query(&mut conn, question, &ctx(), seq)
        .await
        .unwrap();
    let identity = before.rows[0].identity.clone();
    assert!(identity.starts_with("native:"));
    assert!(!identity.contains(&ids[0].1.to_string()));
    let context = Context::new(
        "2026-10-29T12:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::get("UTC").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    let calendar = ::signals::DayCalendar::new(context.clock().unwrap().day);
    let active = ::signals::ActiveRule {
        version: ::signals::RuleVersion {
            product: "sinex".into(),
            id: "authored:identity-fixture".into(),
            revision: 1,
        },
        rule: serde_json::from_value(json!({"name":"identity-fixture","query":question})).unwrap(),
        author: ::signals::Author::Agent("fixture".into()),
        via: "fixture".into(),
        live: false,
        shipped: Default::default(),
    };
    let at = 1_800_000_000_000;
    let mut evaluator = ::signals::Evaluator::new(at - 1, vec![active.clone()], &calendar).unwrap();
    evaluator
        .observe(::signals::Evaluation {
            rule: active.version.clone(),
            at,
            complete: true,
            rows: vec![observation(
                identity.clone(),
                before.rows[0].reference.clone().unwrap(),
                at,
            )],
            value: None,
        })
        .unwrap();
    assert_eq!(fired(evaluator.reports(at, &calendar).unwrap()), 1);
    let mut reread = Event::build(
        &CommandFused {
            record: format!("command.executed:{}", ids[0].1),
            command: "new interpretation".into(),
            host: "kestrel".into(),
            started_at: Timestamp::from_unix_secs(BASE).unwrap(),
            cwd: Some("/src/tide".into()),
            session: Some("s".into()),
            duration_ns: None,
            exit_code: Some(0),
            execution: None,
            members: vec![sinex_model::event_types::fused::Member {
                record: format!("fixture:{}", "terminal.atuin"),
                source: "terminal.atuin".into(),
                event_type: "command.executed".into(),
                joined: sinex_model::event_types::fused::Joined::Lead,
            }],
            basis: sinex_model::event_types::fused::Basis::Rule,
            ambiguous: 1,
            competitors: vec![],
            rule_version: 1,
        },
        "derive.shell-fusion",
        Origin::Derived {
            parents: vec![EventId(ids[0].1)],
        },
        ReadingOrder(2),
        [51; 32],
        Class::Open,
    )
    .unwrap();
    let next_id = reread.id;
    reread.reading_order = ReadingOrder(2);
    let result = admit_signal_fixture(&mut conn, reread).await;
    assert_eq!(result.replaced, 1);
    let seq = current_seq(&mut conn).await.unwrap();
    let after = standing_query(&mut conn, question, &ctx(), seq)
        .await
        .unwrap();
    let current = after
        .rows
        .iter()
        .find(|row| row.event == Some(next_id))
        .unwrap();
    assert_eq!(current.identity, identity);
    evaluator
        .observe(::signals::Evaluation {
            rule: active.version.clone(),
            at: at + 1,
            complete: true,
            rows: vec![observation(
                current.identity.clone(),
                current.reference.clone().unwrap(),
                at,
            )],
            value: None,
        })
        .unwrap();
    assert_eq!(fired(evaluator.reports(at + 1, &calendar).unwrap()), 0);
    crate::privacy::add_rule(
        &mut conn,
        &crate::privacy::NewRule {
            name: "record key protection".into(),
            source: "derive.shell-fusion".into(),
            event_type: Some("command.fused".into()),
            field: Some("/record".into()),
            matcher: "all".into(),
            matcher_arg: None,
            class: Class::Open,
            action: crate::privacy::Action::Hash,
            author: "fixture".into(),
        },
    )
    .await
    .unwrap();
    // Rules apply when a reading is admitted (the mechanism Sinex runs until
    // output-time rules are built; docs/privacy.md describes that design), so
    // a rule written after both readings leaves the fact's identity
    // as it was.
    let protected = standing_query(&mut conn, question, &ctx(), seq)
        .await
        .unwrap();
    assert_eq!(
        protected
            .rows
            .iter()
            .map(|row| &row.identity)
            .collect::<Vec<_>>(),
        before
            .rows
            .iter()
            .map(|row| &row.identity)
            .collect::<Vec<_>>()
    );
}

#[devkit::test]
async fn keyless_record_coordinates_survive_rereading_and_distinguish_kinds_and_outputs(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::event_types::desktop::WindowClosed;
    use sinex_model::event_types::operator::LogEntry;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let location = RecordLocation {
        material: MaterialId::new(),
        record_offset: 17,
    };
    let payload = |text: &str| LogEntry {
        written_at: None,
        label: None,
        text: text.into(),
    };
    let build = |text: &str, output, order| {
        Event::build(
            &payload(text),
            "fixture.notes",
            Origin::Record {
                location,
                output_index: output,
            },
            ReadingOrder(order),
            *blake3::hash(text.as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap()
    };
    let first = build("first reading", 0, 1);
    assert!(first.equivalence_key.is_none());
    assert_eq!(admit_signal_fixture(&mut conn, first).await.admitted, 1);
    let seq = current_seq(&mut conn).await.unwrap();
    let before = standing_query(
        &mut conn,
        "events where source = fixture.notes | fields event_type",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(before.rows.len(), 1);
    let original = before.rows[0].identity.clone();
    assert_eq!(
        admit_signal_fixture(&mut conn, build("second reading", 0, 2))
            .await
            .replaced,
        1
    );
    assert_eq!(
        admit_signal_fixture(&mut conn, build("separate output", 1, 2))
            .await
            .admitted,
        1
    );
    let other_kind = Event::build(
        &WindowClosed {
            received_at: Timestamp::from_unix_secs(BASE).unwrap(),
            window: "fixture-window".into(),
        },
        "fixture.notes",
        Origin::Record {
            location,
            output_index: 0,
        },
        ReadingOrder(2),
        [31; 32],
        Class::Open,
    )
    .unwrap();
    assert!(other_kind.equivalence_key.is_none());
    let other_id = other_kind.id;
    assert_eq!(
        admit_signal_fixture(&mut conn, other_kind).await.admitted,
        1
    );
    let seq = current_seq(&mut conn).await.unwrap();
    let after = standing_query(
        &mut conn,
        "events where source = fixture.notes | sort by output, event_type | fields event_type",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert!(after.incomplete.is_none());
    assert_eq!(after.rows.len(), 3);
    assert_eq!(after.rows[0].identity, original);
    assert_ne!(after.rows[0].reference, before.rows[0].reference);
    assert_eq!(after.rows[1].event, Some(other_id));
    assert_eq!(
        after
            .rows
            .iter()
            .map(|row| &row.identity)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
}

#[devkit::test]
async fn rule_over_notifications_ignores_signal_origin_events(db: devkit::pg::TestDatabase) {
    use sinex_model::event_types::session::{CaptureProgram, NotificationShown};
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut notifications = Vec::new();
    for (index, product) in [None, Some("sinex"), Some("polylogue")]
        .into_iter()
        .enumerate()
    {
        let payload = NotificationShown {
            captured_by: CaptureProgram::Sinex,
            received_at: Timestamp::from_unix_secs(BASE + index as i64).unwrap(),
            app: "fixture".into(), summary: "Notice".into(), body: "Details".into(),
            icon: None, notification_id: Some(index as u32), replaces_id: None,
            actions: vec![], hints: Default::default(), expire_timeout_ms: -1,
            sender: ":1.2".into(),
            extra: product.map(|product| serde_json::json!({"signal_origin": {"product":product,"delivery":"delivery-1"}}).as_object().unwrap().clone()).unwrap_or_default(),
        };
        let event = Event::build(
            &payload,
            "desktop.notifications",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            [index as u8; 32],
            Class::Guarded,
        )
        .unwrap();
        notifications.push(event.id);
        assert_eq!(admit_signal_fixture(&mut conn, event).await.admitted, 1);
    }
    let anchor = EventId(admit_commands(&mut conn, &[("anchor", "/")]).await[0].0);
    let kept = [notifications[0]];
    let seq = current_seq(&mut conn).await.unwrap();
    let notices = "events where event_type = notification.shown";
    set_grants(&mut conn, "").await.unwrap();
    let visible = ask(&mut conn, &format!("{notices} | fields payload")).await;
    assert_eq!(visible.total, 3);
    let masked = json!({"payload":{"withheld":"guarded"}});
    assert!(visible.rows.iter().all(|row| row == &masked));
    let ordinary = standing_query(
        &mut conn,
        &format!("{notices} | fields payload"),
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(ordinary.class, Class::Guarded);
    assert_eq!(ordinary.rows.len(), 1);
    assert_eq!(ordinary.rows[0].parents, kept);
    assert_eq!(ordinary.rows[0].result, masked);

    // Removing rows after a limit, a temporal predicate or a group would
    // either lose the ordinary notification or retain the wrong evidence.
    let mut expected = vec![anchor, kept[0]];
    expected.sort_unstable();
    for query in [
        format!(
            "commands | join near ({notices} | sort by when desc | limit 1) within 5s | fields command"
        ),
        format!("commands where near ({notices}) within 5s | fields command"),
    ] {
        let answer = standing_query(&mut conn, &query, &ctx(), seq)
            .await
            .unwrap();
        assert_eq!(answer.rows.len(), 1, "{query}");
        let mut parents = answer.rows[0].parents.clone();
        parents.sort_unstable();
        assert_eq!(parents, expected, "{query}");
        assert_eq!(answer.rows[0].result, json!({"command":"anchor"}));
    }
    let grouped = standing_query(&mut conn, &format!("{notices} | count"), &ctx(), seq)
        .await
        .unwrap();
    assert_eq!(grouped.rows[0].result, json!({"count":1}));
    assert_eq!(grouped.rows[0].parents, kept);
    for id in notifications {
        let walk = standing_query(&mut conn, &format!("trace {id}"), &ctx(), seq)
            .await
            .unwrap();
        if id == kept[0] {
            assert_eq!(walk.rows.len(), 1);
            assert_eq!(walk.rows[0].parents, kept);
            assert_eq!(walk.rows[0].result["payload"], masked["payload"]);
        } else {
            assert!(walk.rows.is_empty());
        }
    }

    set_grants(&mut conn, "guarded").await.unwrap();
    let answer = standing_query(
        &mut conn,
        "events where event_type = notification.shown | fields payload.app as app",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(answer.rows.len(), 1);
    assert_eq!(answer.rows[0].parents, kept);
    assert_eq!(answer.rows[0].result["app"], "fixture");
    let grouped = standing_query(
        &mut conn,
        "events where event_type = notification.shown | group by payload.app | count",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(grouped.rows.len(), 1);
    assert_eq!(grouped.rows[0].result["count"], 1);
    assert_eq!(grouped.rows[0].parents, kept);
}

#[devkit::test]
async fn empty_answers_counts_and_missing_buckets_have_no_invented_readings(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let seq = current_seq(&mut conn).await.unwrap();
    let empty = "commands where when in 2026-08";
    let answer = standing_query(&mut conn, empty, &ctx(), seq).await.unwrap();
    assert!(answer.incomplete.is_none() && answer.rows.is_empty());
    let count = standing_query(&mut conn, &format!("{empty} | count"), &ctx(), seq)
        .await
        .unwrap();
    assert!(count.incomplete.is_none());
    assert_eq!(count.rows.len(), 1);
    assert_eq!(count.rows[0].result, json!({"count":0}));
    assert!(count.rows[0].parents.is_empty());
    assert_eq!(count.rows[0].observed, None);
    let filled = standing_query(
        &mut conn,
        "commands where when in 2026-09 | group by day(when) | count | fill",
        &ctx(),
        seq,
    )
    .await
    .unwrap();
    assert_eq!(filled.rows.len(), 30);
    let mut expected: Vec<_> = ids.into_iter().map(|(id, _)| EventId(id)).collect();
    expected.sort_unstable();
    for row in filled.rows {
        if row.result["day"] == "2026-09-14" {
            assert_eq!(row.parents, expected);
        } else {
            assert_eq!(row.result["coverage"], "no_data");
            assert!(row.result["count"].is_null());
            assert!(row.parents.is_empty());
            assert_eq!(row.observed, None);
        }
    }
}

#[devkit::test]
async fn standing_history_cannot_exceed_the_evaluation_position(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let first = admit_commands(&mut conn, &[("first", "/")]).await;
    let position = current_seq(&mut conn).await.unwrap();
    let later = admit_commands(&mut conn, &[("later", "/")]).await;
    let head = current_seq(&mut conn).await.unwrap();
    let persisted: time::OffsetDateTime =
        sqlx::query_scalar("SELECT ts_persisted FROM core.events WHERE id=$1")
            .bind(later[0].0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let at = persisted
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    let query = "commands | fields command";
    for cut in [format!("seq {head}"), at] {
        let text = format!("{query} | as of {cut}");
        let answer = standing_query(&mut conn, &text, &ctx(), head)
            .await
            .unwrap();
        assert_eq!(answer.rows.len(), 2, "{text}");
        let error = standing_query(&mut conn, &text, &ctx(), position)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::Invalid(reason) if reason.contains("exceeds the evaluation position")),
            "{text}: {error}"
        );
    }
    let earlier = format!("{query} | as of seq {position}");
    for (text, through) in [(query, position), (earlier.as_str(), head)] {
        let answer = standing_query(&mut conn, text, &ctx(), through)
            .await
            .unwrap();
        assert_eq!(answer.rows.len(), 1);
        assert_eq!(answer.rows[0].event, Some(EventId(first[0].0)));
    }
}

#[devkit::test]
async fn standing_and_paged_queries_validate_nested_vector_references(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("synthetic", "/")]).await;
    let seq = current_seq(&mut conn).await.unwrap();
    let text = format!(
        "commands | join (commands where similar:sinex:ev/{}) on id = id | fields id",
        ids[0].0
    );
    let paged = run(&mut conn, &text, None, &ctx(), &Page::default())
        .await
        .unwrap_err();
    let standing = standing_query(&mut conn, &text, &ctx(), seq)
        .await
        .unwrap_err();
    let authored = validate_standing(&mut conn, &text, &ctx(), SOURCE)
        .await
        .unwrap_err();
    for error in [paged, standing, authored] {
        assert!(
            matches!(&error, Error::Invalid(message) if message=="embedding_reference_unavailable"),
            "{error}"
        );
    }
}

#[devkit::test]
async fn standing_authoring_checks_references_and_sql_shape(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let missing = format!("trace sinex:ev/{}", Uuid::now_v7());
    assert!(matches!(
        validate_standing(&mut conn, &missing, &ctx(), SOURCE).await,
        Err(Error::NotFound(_))
    ));
    for (query, reason) in [
        (
            "events | as of seq 9223372036854775807",
            "outside the archive",
        ),
        ("runs | as of seq 0", "no commit history"),
        ("query:missing", "no saved query named"),
        ("recall mark 18446744073709551615", "mark number"),
    ] {
        let error = validate_standing(&mut conn, query, &ctx(), SOURCE)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(reason), "{query}: {error}");
    }
    // This role can bind against the registry but cannot read core.runs.
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("SET LOCAL ROLE sinex_reader")
        .execute(&mut *tx)
        .await
        .unwrap();
    let error = validate_standing(&mut tx, "runs", &ctx(), SOURCE)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Database(sqlx::Error::Database(db)) if db.code().as_deref() == Some("42501")),
        "{error}"
    );
}

#[devkit::test]
async fn standing_authoring_defers_row_expressions_and_calendar_inputs(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("synthetic", "/")]).await;
    let seq = current_seq(&mut conn).await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    let query = "commands | fields text(payload.members)";
    for text in [
        query,
        "recall last",
        "commands | group by day(when) | count",
    ] {
        assert!(
            !validate_standing(&mut tx, text, &ctx(), SOURCE)
                .await
                .unwrap(),
            "{text}"
        );
    }
    let days: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_temp.sinex_query_days")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(days, 0);
    // Members is an array. The same expression must fail on the actual row.
    let error = standing_query(&mut tx, query, &ctx(), seq)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Database(sqlx::Error::Database(db)) if db.code().as_deref() == Some("22023")),
        "{error}"
    );
}

#[devkit::test]
async fn standing_authoring_leaves_source_health_to_evaluation(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("synthetic", "/")]).await;
    let mut tx = conn.begin().await.unwrap();
    let query = "sources where state = stalled | count";
    let seq = current_seq(&mut tx).await.unwrap();
    let reads = "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables
                 WHERE relid = 'core.source_counts'::regclass";
    validate_standing(&mut tx, query, &ctx(), SOURCE)
        .await
        .unwrap();
    let before: i64 = sqlx::query_scalar(reads).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(before, 0, "neither matched rows nor source deadlines");
    standing_query(&mut tx, query, &ctx(), seq).await.unwrap();
    let after: i64 = sqlx::query_scalar(reads).fetch_one(&mut *tx).await.unwrap();
    assert!(after > 0);
}
