use super::*;
use serde_json::json;
use sinex_model::EventId;
use sinex_store::signals::Inputs;

fn config(desktop: bool) -> Config {
    serde_json::from_value(json!({
        "interrupt_budget_per_hour": 4,
        "quiet_hours": null,
        "notifications": if desktop { json!({"bus_address": null}) } else { json!(null) },
        "outlets":{"values": {"recorded": {"kind": "file", "path": "/synthetic/value.json"}},
        "actions": {"controlled": {"program": "/synthetic/controlled", "arguments": []}},
        "deadline_ms":1000}
    }))
    .unwrap()
}

fn rule(id: &str, deliver: &str) -> sinex_store::signals::Rule {
    sinex_store::signals::Rule {
        active: ::signals::ActiveRule {
            version: ::signals::RuleVersion {
                product: PRODUCT.into(),
                id: id.into(),
                revision: 1,
            },
            rule: serde_json::from_value(json!({
                "name": id,
                "query": "events",
                "deliver": deliver,
                "target": (deliver == "value").then_some("recorded"),
                "command": (deliver == "action").then_some("controlled"),
            }))
            .unwrap(),
            author: ::signals::Author::Operator,
            via: "api".into(),
            live: false,
            shipped: Default::default(),
        },
        event: EventId::new(),
        class: Class::Guarded,
    }
}

fn delivery(
    product: &str,
    rule: &str,
    occurrence: &str,
    channel: ::signals::Channel,
    decision: ::signals::Decision,
    current: bool,
) -> ::signals::Delivery {
    let trigger = ::signals::Trigger {
        rule: ::signals::RuleVersion {
            product: product.into(),
            id: rule.into(),
            revision: 1,
        },
        occurrence: ::signals::Occurrence {
            id: occurrence.into(),
            period: "native".into(),
        },
    };
    ::signals::Delivery {
        fired: ::signals::Fired {
            id: trigger.delivery_id(),
            rule_name: rule.into(),
            matched: 1,
            at: 1,
            basis: vec![::signals::Row {
                occurrence: trigger.occurrence.clone(),
                reference: "sinex:ev/0190a1b2-0000-7000-8000-000000000001".into(),
                observed: 1,
                start: Some(1),
                end: None,
                origin: ::signals::Origin::Source,
                evidence: if product == PRODUCT {
                    json!(Evidence {
                        result: json!({"text": "synthetic"}),
                        inputs: Some(Inputs {
                            parents: vec![],
                            read: mark()
                        }),
                    })
                } else {
                    json!({"text": "synthetic"})
                },
            }],
            trigger,
            channel,
            change: None,
            value: None,
            scope: None,
            to: vec![],
            author: ::signals::Author::Operator,
            quiet_hours: None,
            rate_limit: None,
            current,
            shipped: Default::default(),
        },
        at: 1,
        decision,
        held: vec![],
        attention: Default::default(),
    }
}

fn calendar() -> ::signals::DayCalendar {
    let day = query_language::time::DaySetting::new(
        jiff::tz::TimeZone::get("UTC").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    )
    .unwrap();
    ::signals::DayCalendar::new(day)
}

fn state() -> Checkpoint {
    Checkpoint {
        settings_identity: "synthetic".into(),
        evaluator: ::signals::Evaluator::new(0, vec![], &calendar()).unwrap(),
        host: ::signals::HostPolicy::new(config(true).host_settings(), Default::default()),
        notifications: Default::default(),
        rules: Default::default(),
        cancelled: Default::default(),
        open: Default::default(),
        outbox: Default::default(),
        forwarded: Default::default(),
        reports_seq: 0,
        observed_seq: 0,
    }
}

fn parents(event: &sinex_model::Event) -> Vec<EventId> {
    match &event.origin {
        sinex_model::Origin::Derived { parents } => parents.clone(),
        origin => panic!("a delivery is derived: {origin:?}"),
    }
}

fn mark() -> ReadMark {
    ReadMark::default()
}

fn output(deliveries: Vec<::signals::Delivery>) -> ::signals::AdvanceOutput {
    ::signals::AdvanceOutput {
        deliveries,
        ..Default::default()
    }
}

async fn signal_api(
    url: &str,
    dir: &std::path::Path,
    context: &crate::reader_context::ReaderContext,
    config: &Config,
) -> Api {
    let (_stop, stop) = watch::channel(false);
    Api {
        reads: sqlx::PgPool::connect(url).await.unwrap(),
        writer: Some(context.writer.clone()),
        changes: None,
        backup_copy: Default::default(),
        backup_producers: None,
        blobs: context.blobs.clone(),
        zone: jiff::tz::TimeZone::get("UTC").unwrap(),
        day_start: jiff::civil::Time::constant(4, 0, 0, 0),
        derivations: crate::derivation_runner::Catalog::new(&Default::default()).unwrap(),
        agent_grants: vec![],
        unlock: Default::default(),
        host: "synthetic".into(),
        source_config: Arc::new(crate::binding_runner::Config {
            signals: Some(config.clone()),
            ..Default::default()
        }),
        source_status: Default::default(),
        sampler: Default::default(),
        running_stages: Default::default(),
        stop,
        library_cache: dir.join("library-cache"),
        library_roots: vec![],
        sql_cursors: Default::default(),
    }
}

async fn pulse_event(
    conn: &mut sqlx::PgConnection,
    writer: &crate::writer::WriterHandle,
    source: &str,
    pulse: i64,
) -> EventId {
    telemetry_event(
        conn,
        writer,
        source,
        sinex_model::RunId::new(),
        sinex_store::telemetry::Sample {
            component: "source".into(),
            name: source.into(),
            sampled_at: timestamp(pulse).unwrap(),
            measures: Default::default(),
        },
    )
    .await
}

async fn telemetry_event(
    conn: &mut sqlx::PgConnection,
    writer: &crate::writer::WriterHandle,
    source: &str,
    run: sinex_model::RunId,
    sample: sinex_store::telemetry::Sample,
) -> EventId {
    use crate::writer::Priority;
    use sinex_model::{
        Batch, BatchKind, Event, MaterialId, Origin, ReadingOrder, RecordLocation, RecordOutcome,
    };

    let pulse = millis(sample.sampled_at).unwrap();
    let mut event = Event::build(
        &sample,
        source,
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
    event.id = EventId(uuid::Uuid::new_v7(uuid::Timestamp::from_unix(
        uuid::NoContext,
        u64::try_from(pulse / 1000).unwrap(),
        0,
    )));
    let id = event.id;
    crate::fixture_materials::register(conn, [&event])
        .await
        .unwrap();
    writer
        .submit(
            Priority::Live,
            Batch {
                run,
                kind: BatchKind::Api {
                    actor: "test".into(),
                },
                records: vec![RecordOutcome::Events {
                    location: None,
                    events: vec![event],
                }],
                archive: vec![],
            },
        )
        .await
        .unwrap();
    id
}

#[devkit::test]
async fn checkpoint_makes_progress_under_continuous_unrelated_writes(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let mut context = crate::reader_context::ReaderContext::open_with_keys(
        &db.url(None),
        dir.path(),
        crate::dirty_keys::Registered::new(
            &[],
            sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).unwrap(),
        ),
        false,
    )
    .await
    .unwrap();
    let writer = &context.writer;
    let conn = &mut context.read_conn;
    let mut revision = None;
    for pulse in 1..=8 {
        let observed_seq = sinex_store::query::current_seq(conn).await.unwrap();
        let checkpoint = || {
            Box::new(Commit {
                host: "synthetic".into(),
                class: Class::Guarded,
                deliveries: None,
                expected_revision: revision,
                checkpoint: Checkpoint {
                    observed_seq,
                    ..state()
                },
            })
        };
        // Make the competing commit win every time, including the first
        // checkpoint and every retry. A global head check could never pass.
        pulse_event(conn, writer, "test.load", pulse * 1_000).await;
        let (saved, _) = tokio::join!(
            writer.submit_signals(None, checkpoint(), None),
            pulse_event(conn, writer, "test.load", pulse * 1_000 + 500),
        );
        saved.unwrap();
        assert!(matches!(
            writer.submit_signals(None, checkpoint(), None).await,
            Err(WriteError::Stale(_))
        ));
        let saved = sinex_store::signals::load(conn, "synthetic")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.revision, pulse as u64);
        assert_eq!(saved.checkpoint.observed_seq, observed_seq);
        assert!(sinex_store::query::current_seq(conn).await.unwrap() > observed_seq);
        revision = Some(saved.revision);
    }
    // A real delivery may pass unrelated writes, but new contact from
    // the source invalidates the pending stall even if its parent is live.
    let run = sinex_store::runs::start(
        conn,
        &sinex_store::runs::Manifest {
            name: DELIVERIES,
            kind: "derivation",
            version: "1",
            build: "synthetic",
            emits: &[DeliveryRecorded::EVENT_TYPE],
        },
        "synthetic",
    )
    .await
    .unwrap();
    for (pulse, competing_source) in [(10_000, "test.input"), (30_000, "test.load")] {
        let mut state = state();
        let mut watch = source_watch();
        watch.event = pulse_event(conn, writer, &watch.name, pulse).await.0;
        tick_source(&mut state, &watch, pulse, &BTreeMap::new());
        let at = pulse + 10_000;
        watch.stalled = Some(timestamp(at).unwrap().0);
        let (notices, _) = tick_source(&mut state, &watch, at, &BTreeMap::new());
        assert_eq!(notices.len(), 1);
        let inputs = watch_inputs(&notices);
        let (events, _) = record_output(
            &config(false),
            &mut state,
            output(notices),
            mark(),
            timestamp(at).unwrap(),
        )
        .unwrap();
        state.observed_seq = sinex_store::query::current_seq(conn).await.unwrap();
        pulse_event(conn, writer, competing_source, at + 1_000).await;
        let commit = Box::new(Commit {
            host: "synthetic".into(),
            class: Class::Guarded,
            expected_revision: revision,
            checkpoint: state,
            deliveries: Some(Deliveries {
                run,
                inputs,
                events,
            }),
        });
        let result = writer.submit_signals(None, commit, None).await;
        if competing_source == watch.name {
            assert!(matches!(result, Err(WriteError::Stale(_))));
        } else {
            result.unwrap();
        }
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(count, i64::from(competing_source != watch.name));
    }
    context.close().await.unwrap();
}

#[devkit::test]
async fn source_health_watch_fires_again_after_recovery_without_a_commit_at_either_deadline(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::Expectation;
    use sinex_model::event_types::telemetry::SinexTelemetry;
    const SOURCE: &str = "test.silence";
    const FIRST: i64 = 1_800_000_000_000;
    const SILENT_AFTER: i64 = 10_000;
    let url = db.url(None);
    let dir = tempfile::tempdir().unwrap();
    let mut context = crate::reader_context::ReaderContext::open_with_keys(
        &url,
        dir.path(),
        crate::dirty_keys::Registered::new(
            &[],
            sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).unwrap(),
        ),
        false,
    )
    .await
    .unwrap();
    let conn = &mut context.read_conn;
    let mut sources = crate::catalog::registry_sources();
    sources.push(sinex_store::registry::Source {
        name: SOURCE.into(),
        shapes: vec!["live-stream".into()],
        version: 1,
        event_types: vec![SinexTelemetry::EVENT_TYPE.into()],
        purpose: "synthetic continuous source".into(),
        expect: Expectation::Continuous {
            silent_after: std::time::Duration::from_secs(10),
        },
        expires_after: None,
    });
    sinex_store::registry::write_sources(conn, &sources)
        .await
        .unwrap();

    let config = config(false);
    let api = signal_api(&url, dir.path(), &context, &config).await;
    let conn = &mut context.read_conn;
    let run = sinex_store::runs::start(
        conn,
        &sinex_store::runs::Manifest {
            name: DELIVERIES,
            kind: "derivation",
            version: "1",
            build: "synthetic",
            emits: &[DeliveryRecorded::EVENT_TYPE],
        },
        &api.host,
    )
    .await
    .unwrap();
    // Creating an ordinary watch while temporarily unlocked must not
    // give the background evaluator access to sealed data or depend on it.
    use age::secrecy::ExposeSecret;
    {
        let table = crate::api::operation_table(api.clone());
        let identity = sinex_sealing::Identity::generate().to_string();
        let watch = json!({
            "name": "capture-stalled-test.silence",
            "query": "sources where source = test.silence AND state = stalled | count",
            "fires": {"on_threshold": {"value": 0, "compare": ">"}},
        });
        for (operation, arguments) in [
            (
                "unlock",
                json!({"identity": identity.expose_secret(), "minutes": 5}),
            ),
            ("watch", json!({"action": "add", "rule": watch.to_string()})),
            ("lock", json!({})),
        ] {
            let mut request = command_surface::RunnableRequest::new(
                operation,
                arguments,
                sinex_model::OperationId::new().to_string(),
            );
            request.deadline = command_surface::Deadline::None;
            let answer = crate::admin::local_call(&api, &table, request).await;
            assert!(
                answer.value().is_some(),
                "{operation}: {:?}",
                answer.failure()
            );
        }
    }
    let calendar = calendar();
    let host = Host {
        api: &api,
        config: &config,
        calendar: &calendar,
        settings_identity: "synthetic",
        run,
    };
    let mut deadlines = BTreeMap::new();
    let mut held = None;
    for (index, pulse) in [FIRST, FIRST + 20_000].into_iter().enumerate() {
        pulse_event(conn, &context.writer, SOURCE, pulse).await;
        let cut = sinex_store::query::current_seq(conn).await.unwrap();
        assert!(matches!(
            step(&host, index > 0, false, &mut deadlines, &mut held, || {
                timestamp(pulse).unwrap()
            })
            .await
            .unwrap(),
            Step::Committed
        ));
        // The recovery is saved at once: a kill here loses nothing, and the
        // relapse below still gives its own notice.
        held = None;
        if index == 0 {
            // Restart at the same writer position, with an empty memory schedule.
            deadlines.clear();
            assert!(matches!(
                step(&host, false, true, &mut deadlines, &mut held, || {
                    timestamp(pulse + 1).unwrap()
                })
                .await
                .unwrap(),
                Step::Committed
            ));
        }
        let equal = pulse + SILENT_AFTER;
        assert!(matches!(
            step(&host, true, false, &mut deadlines, &mut held, || {
                timestamp(equal).unwrap()
            })
            .await
            .unwrap(),
            Step::Wait { due: Some(due), incomplete: false } if due == equal + 1
        ));
        assert_eq!(sinex_store::query::current_seq(conn).await.unwrap(), cut);
        assert!(matches!(
            step(&host, true, false, &mut deadlines, &mut held, || {
                timestamp(equal + 1).unwrap()
            })
            .await
            .unwrap(),
            Step::Committed
        ));
        let deliveries: Vec<i64> = sqlx::query_scalar(
            "SELECT (payload#>>'{delivery,fired,at}')::bigint FROM core.events
             WHERE event_type = 'signal.delivery' ORDER BY commit_seq",
        )
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        assert_eq!(deliveries, [FIRST + SILENT_AFTER + 1, equal + 1][..=index]);
    }
    // A commit no rule answers to is evaluated without a write.
    let later = FIRST + 40_000;
    pulse_event(conn, &context.writer, "test.load", later).await;
    let saved = sinex_store::signals::revision(conn, &api.host)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        step(&host, true, false, &mut deadlines, &mut held, || {
            timestamp(later).unwrap()
        })
        .await
        .unwrap(),
        Step::Held
    ));
    let revision = sinex_store::signals::revision(conn, &api.host)
        .await
        .unwrap();
    assert_eq!(revision, Some(saved));
    // A kill drops the state in memory. The restarted deliverer evaluates the
    // same commits again and repeats no delivery.
    held = None;
    assert!(matches!(
        step(&host, false, true, &mut BTreeMap::new(), &mut held, || {
            timestamp(later + 1).unwrap()
        })
        .await
        .unwrap(),
        Step::Committed
    ));
    let delivered: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type = 'signal.delivery'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(delivered, 2);
    // What is kept is saved later, as it stands.
    pulse_event(conn, &context.writer, "test.load", later + 2_000).await;
    let seq = sinex_store::query::current_seq(conn).await.unwrap();
    let saved = sinex_store::signals::revision(conn, &api.host)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        step(&host, true, false, &mut deadlines, &mut held, || {
            timestamp(later + 2_000).unwrap()
        })
        .await
        .unwrap(),
        Step::Held
    ));
    save_held(&host, &mut held).await.unwrap();
    let stored = sinex_store::signals::load(conn, &api.host)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.revision, saved + 1);
    assert_eq!(stored.checkpoint.observed_seq, seq);
    drop(api);
    context.close().await.unwrap();
}

/// A delivery is derived from the rule that fired and from every reading
/// its matched row was computed from, including a group's selected readings.
#[devkit::test]
fn a_delivery_cites_its_rule_and_the_readings_its_row_was_computed_from() {
    let mut state = state();
    let own = rule("grouped", "notice");
    let rule_event = own.event;
    state.rules.insert("grouped".into(), own);
    let selected = vec![EventId::new(), EventId::new()];
    // Overlapping rows can have different read marks. Use the oldest one.
    let read = ReadMark {
        changes: 3,
        tombstoned: 0,
    };
    let mut handed = delivery(
        PRODUCT,
        "grouped",
        "group-a",
        ::signals::Channel::Notice,
        ::signals::Decision::Passive {
            reason: ::signals::PassiveReason::RuleIsPassive,
        },
        false,
    );
    handed.fired.basis[0].evidence = json!(Evidence {
        result: json!({"count": 2}),
        inputs: Some(Inputs {
            parents: selected.clone(),
            read
        }),
    });
    let mut later = handed.fired.basis[0].clone();
    later.occurrence.id = "group-b".into();
    later.evidence = json!(Evidence {
        result: json!({"count": 1}),
        inputs: Some(Inputs {
            parents: vec![selected[1]],
            read: ReadMark {
                changes: 4,
                tombstoned: 0
            }
        }),
    });
    handed.fired.basis.insert(0, later);
    let (events, records) = record_output(
        &config(true),
        &mut state,
        output(vec![handed.clone()]),
        ReadMark {
            changes: 5,
            tombstoned: 0,
        },
        Timestamp::from_unix_secs(1_800_000_000).unwrap(),
    )
    .unwrap();
    assert!(records.is_empty());
    let mut expected = vec![rule_event, selected[0], selected[1]];
    expected.sort_unstable();
    assert_eq!(parents(&events[0].0), expected);
    assert_eq!(events[0].0.payload["delivery_id"], handed.fired.id);
    assert_eq!(events[0].0.class, Class::Guarded);
    assert_eq!(
        events[0].1, read,
        "admitted under the mark its row was read with"
    );
    assert_eq!(
        events[0].0.payload["delivery"]["fired"]["basis"][1]["evidence"],
        json!({"count":2})
    );
    assert!(state.outbox.is_empty());
}

/// A forwarded firing is derived from the report reading that carried it;
/// a delivery naming neither a rule here nor a forwarded report is refused.
#[devkit::test]
fn a_forwarded_delivery_cites_its_report_and_an_unknown_one_is_refused() {
    let mut state = state();
    let handed = delivery(
        "polylogue",
        "authored:watch",
        "session-a",
        ::signals::Channel::Notice,
        ::signals::Decision::Passive {
            reason: ::signals::PassiveReason::RuleIsPassive,
        },
        false,
    );
    let at = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    assert!(
        record_output(
            &config(true),
            &mut state,
            output(vec![handed.clone()]),
            mark(),
            at
        )
        .is_err()
    );
    let report = EventId::new();
    state.forwarded.insert(
        handed.fired.id.clone(),
        Forwarded {
            report,
            class: Class::Open,
        },
    );
    let (events, _) =
        record_output(&config(true), &mut state, output(vec![handed]), mark(), at).unwrap();
    assert_eq!(parents(&events[0].0), vec![report]);
    assert_eq!(events[0].0.class, Class::Open);
    assert!(state.forwarded.is_empty());
}

/// An interrupting decision owes a desktop notice when notifications are
/// configured; a run decision owes its rule's configured value or action; a
/// forwarded run decision is recorded not sent, since its outlet belongs to
/// its own product.
#[devkit::test]
fn each_decision_owes_the_outlet_it_names() {
    let mut state = state();
    state.rules.insert("shown".into(), rule("shown", "notice"));
    state
        .rules
        .insert("written".into(), rule("written", "value"));
    state.rules.insert("run".into(), rule("run", "action"));
    let shown = delivery(
        PRODUCT,
        "shown",
        "a",
        ::signals::Channel::Interrupt,
        ::signals::Decision::Show { send_away: false },
        false,
    );
    let mut written = delivery(
        PRODUCT,
        "written",
        "a",
        ::signals::Channel::Value,
        ::signals::Decision::Run,
        false,
    );
    let run = delivery(
        PRODUCT,
        "run",
        "a",
        ::signals::Channel::Action,
        ::signals::Decision::Run,
        false,
    );
    let forwarded = delivery(
        "polylogue",
        "authored:value",
        "a",
        ::signals::Channel::Value,
        ::signals::Decision::Run,
        false,
    );
    state.forwarded.insert(
        forwarded.fired.id.clone(),
        Forwarded {
            report: EventId::new(),
            class: Class::Open,
        },
    );
    let at = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    let (_, records) = record_output(
        &config(true),
        &mut state,
        output(vec![
            shown.clone(),
            written.clone(),
            run.clone(),
            forwarded.clone(),
        ]),
        mark(),
        at,
    )
    .unwrap();
    let Some(Pending::Notice { notice }) = state.outbox.get(shown.id()) else {
        panic!("an interrupting decision owes a notice: {:?}", state.outbox);
    };
    assert_eq!(notice.delivery_id, shown.fired.id);
    assert!(notice.outlets.desktop && !notice.outlets.command);
    written.fired.basis[0].evidence = json!({"text":"synthetic"});
    assert_eq!(
        state.outbox.get(written.id()),
        Some(&Pending::Value {
            target: "recorded".into(),
            delivery: Box::new(written.clone()),
        })
    );
    assert_eq!(
        state.outbox.get(run.id()),
        Some(&Pending::Action {
            command: "controlled".into(),
            reference: "sinex:ev/0190a1b2-0000-7000-8000-000000000001".into(),
        })
    );
    assert_eq!(state.outbox.len(), 3);
    assert_eq!(
        records,
        vec![outcome(
            forwarded.id(),
            ::signals::Outcome::Attempt {
                result: ::signals::AttemptResult::NotSent(
                    "outlet_not_configured_on_this_host".into()
                ),
            },
            at,
        )]
    );
    // Without desktop notifications, an interrupting decision owes nothing.
    let mut quiet = self::state();
    quiet.rules.insert("shown".into(), rule("shown", "notice"));
    record_output(&config(false), &mut quiet, output(vec![shown]), mark(), at).unwrap();
    assert!(quiet.outbox.is_empty());
}

/// A cleared current-state delivery that was shown is closed; one whose
/// notice was not begun yet is never shown on its own: its owed notice is
/// replaced by a clear.
#[devkit::test]
fn a_cleared_delivery_is_closed_once_shown_and_never_shown_otherwise() {
    let mut state = state();
    state.rules.insert("open".into(), rule("open", "notice"));
    let shown = delivery(
        PRODUCT,
        "open",
        "a",
        ::signals::Channel::Interrupt,
        ::signals::Decision::Show { send_away: false },
        true,
    );
    let unsent = delivery(
        PRODUCT,
        "open",
        "b",
        ::signals::Channel::Interrupt,
        ::signals::Decision::Show { send_away: false },
        true,
    );
    let at = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    record_output(
        &config(true),
        &mut state,
        output(vec![shown.clone(), unsent.clone()]),
        mark(),
        at,
    )
    .unwrap();
    assert_eq!(state.open.len(), 2);
    let Some(Pending::Notice { notice }) = state.outbox.get(shown.id()).cloned() else {
        panic!("shown delivery owes a notice");
    };
    // The desktop deliverer began the first notice; settling drops it.
    assert!(!state.notifications.begin(notice).is_empty());
    drop_begun_notices(&mut state);
    assert!(!state.outbox.contains_key(shown.id()));
    let cleared = |id: &str| ::signals::OutcomeRecord {
        delivery: id.into(),
        at: 2,
        outcome: ::signals::Outcome::Cleared,
    };
    let (_, records) = record_output(
        &config(true),
        &mut state,
        ::signals::AdvanceOutput {
            outcomes: vec![cleared(shown.id()), cleared(unsent.id())],
            ..Default::default()
        },
        mark(),
        at,
    )
    .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(state.outbox.get(shown.id()), Some(&Pending::Clear));
    // The unsent notice is never shown: its notice is replaced by a clear,
    // which closes it if it is already on the way to the deliverer.
    assert_eq!(state.outbox.get(unsent.id()), Some(&Pending::Clear));
    assert!(state.open.is_empty());
}

/// A delivery whose cited readings no longer stand is cancelled: no delivery
/// event, no outlet work, one outcome saying its basis changed, and a fresh
/// observation owed. The others in the same step are untouched.
#[devkit::test]
fn a_dispatch_whose_basis_changed_is_cancelled_and_the_rest_go_ahead() {
    let mut state = state();
    state
        .rules
        .insert("changed".into(), rule("changed", "notice"));
    state.rules.insert("kept".into(), rule("kept", "notice"));
    let show = ::signals::Decision::Show { send_away: false };
    let changed = delivery(
        PRODUCT,
        "changed",
        "a",
        ::signals::Channel::Interrupt,
        show.clone(),
        true,
    );
    let kept = delivery(
        PRODUCT,
        "kept",
        "a",
        ::signals::Channel::Interrupt,
        show,
        true,
    );
    let at = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    let (deliveries, mut records) = record_output(
        &config(true),
        &mut state,
        output(vec![changed.clone(), kept.clone()]),
        mark(),
        at,
    )
    .unwrap();
    assert_eq!(deliveries.len(), 2);
    assert!(state.outbox.contains_key(changed.id()));
    assert!(state.open.contains_key(changed.id()));
    assert!(state.cancelled.is_empty());
    state.cancelled.insert(changed.id().to_owned());
    let deliveries = cancel(&mut state, deliveries, &mut records, at).unwrap();
    assert_eq!(state.cancelled, BTreeSet::from([changed.id().to_owned()]));

    let ids: Vec<String> = deliveries
        .iter()
        .map(|(event, _)| delivery_id(event).unwrap())
        .collect();
    assert_eq!(ids, vec![kept.id().to_owned()]);
    assert!(!state.outbox.contains_key(changed.id()));
    assert!(!state.open.contains_key(changed.id()));
    assert!(state.outbox.contains_key(kept.id()));
    let outcomes: Vec<(&str, &::signals::Outcome)> = records
        .iter()
        .filter_map(|record| match record {
            SignalRecord::Outcome(recorded) => {
                Some((recorded.delivery_id.as_str(), &recorded.outcome))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        outcomes,
        vec![(
            changed.id(),
            &::signals::Outcome::Attempt {
                result: ::signals::AttemptResult::NotSent(BASIS_CHANGED.into()),
            }
        )]
    );
}

/// A row whose readings are unknown (the signal checkpoint upgrade could not
/// establish them) is cancelled; a row naming its readings or none is delivered.
#[test]
fn dispatch_cancels_rows_with_unknown_inputs_and_keeps_known_and_empty_bases() {
    let mut state = state();
    let own = rule("held", "notice");
    let rule_id = own.event;
    state.rules.insert("held".into(), own);
    let exact = EventId::new();
    let report = EventId::new();
    let read = ReadMark {
        changes: 2,
        tombstoned: 0,
    };
    let projected = json!({"result":"visible", "inputs":{"parents":["display only"]}});
    let known = json!({"result": projected, "inputs": {"parents": [exact], "read": read}});
    let unknown = json!({"result": projected, "inputs": null});
    let mut expected_cancelled = BTreeSet::new();
    for occurrence in ["native", "unknown", "empty", "forwarded"] {
        let forwarded = occurrence == "forwarded";
        let mut fired = delivery(
            if forwarded { "polylogue" } else { PRODUCT },
            "held",
            occurrence,
            ::signals::Channel::Notice,
            ::signals::Decision::Passive {
                reason: ::signals::PassiveReason::RuleIsPassive,
            },
            false,
        )
        .fired;
        fired.basis[0].evidence = known.clone();
        fired.basis[0].reference = format!("sinex:ev/{exact}");
        match occurrence {
            "unknown" => {
                fired.basis[0].evidence = unknown.clone();
                expected_cancelled.insert(fired.id.clone());
            }
            "empty" => fired.basis.clear(),
            "forwarded" => {
                fired.basis[0].evidence = projected.clone();
                state.forwarded.insert(
                    fired.id.clone(),
                    Forwarded {
                        report,
                        class: Class::Guarded,
                    },
                );
            }
            _ => {}
        }
        assert!(state.host.submit_fired(fired));
    }
    let released = state.host.advance(2, &calendar());
    let now = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    let (events, mut records) =
        record_output(&config(true), &mut state, released, mark(), now).unwrap();
    let kept = cancel(&mut state, events, &mut records, now).unwrap();
    assert_eq!(kept.len(), 3);
    for (event, used) in kept {
        let fired = &event.payload["delivery"]["fired"];
        let mut expected = match fired["trigger"]["occurrence"]["id"].as_str().unwrap() {
            "native" => {
                assert_eq!(used, read);
                assert_eq!(fired["basis"][0]["evidence"], projected);
                vec![rule_id, exact]
            }
            "forwarded" => {
                assert_eq!(fired["basis"][0]["evidence"], projected);
                vec![report]
            }
            "empty" => {
                assert_eq!(fired["basis"], json!([]));
                vec![rule_id]
            }
            other => panic!("unexpected delivery {other}"),
        };
        expected.sort_unstable();
        assert_eq!(parents(&event), expected);
    }
    assert_eq!(state.cancelled, expected_cancelled);
    assert_eq!(records.len(), 1);
    assert!(state.outbox.is_empty());
}

/// A checkpoint in the first stored format (a public result per row, matched
/// readings beside the evaluator, refusals as timed retractions) is rewritten
/// by schema upgrade 70, loads as the current checkpoint and dispatches: an exact
/// single-reading entry keeps its citation, an empty basis and a forwarded
/// firing are delivered, and a group crossing or a row without an entry is
/// cancelled rather than cited from a guess.
#[devkit::test]
async fn an_upgraded_first_format_checkpoint_loads_and_dispatches_certain_bases_only(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let mut state = state();
    let own = rule("held", "notice");
    let rule_id = own.event;
    state.rules.insert("held".into(), own);
    let exact = EventId::new();
    let report = EventId::new();
    let read = ReadMark {
        changes: 2,
        tombstoned: 0,
    };
    let forwarded_evidence = json!({"result": "visible", "inputs": {"parents": ["display only"]}});
    let mut expected_cancelled = BTreeSet::from(["refused-before-restart".to_owned()]);
    for occurrence in ["native", "group", "missing", "empty", "forwarded"] {
        let forwarded = occurrence == "forwarded";
        let mut fired = delivery(
            if forwarded { "polylogue" } else { PRODUCT },
            "held",
            occurrence,
            ::signals::Channel::Notice,
            ::signals::Decision::Passive {
                reason: ::signals::PassiveReason::RuleIsPassive,
            },
            false,
        )
        .fired;
        fired.basis[0].reference = format!("sinex:ev/{exact}");
        match occurrence {
            "group" => {
                fired.basis[0].reference = evaluate::rule_reference("held");
                expected_cancelled.insert(fired.id.clone());
            }
            "missing" => {
                expected_cancelled.insert(fired.id.clone());
            }
            "empty" => fired.basis.clear(),
            "forwarded" => {
                fired.basis[0].evidence = forwarded_evidence.clone();
                state.forwarded.insert(
                    fired.id.clone(),
                    Forwarded {
                        report,
                        class: Class::Guarded,
                    },
                );
            }
            _ => {}
        }
        assert!(state.host.submit_fired(fired));
    }
    // The first format: each Sinex row's evidence was only its public result.
    let mut legacy = json!(state);
    for held in legacy["host"]["pending"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        if held["fired"]["trigger"]["rule"]["product"] == PRODUCT {
            for row in held["fired"]["basis"].as_array_mut().unwrap() {
                row["evidence"] = json!("visible");
            }
        }
    }
    legacy.as_object_mut().unwrap().remove("withdrawn");
    legacy["rows"] = json!({});
    legacy["evaluator"]["retractions"] = json!([[0, "refused-before-restart"]]);
    legacy["inputs"] = json!({"held": {
        "native": {"parents": [exact], "read": read},
        "group": {"parents": [exact, EventId::new()], "read": read},
    }});
    sqlx::query(
        "INSERT INTO core.signal_checkpoints (host,revision,state) VALUES ('fixture',1,$1)",
    )
    .bind(legacy)
    .execute(&mut conn)
    .await
    .unwrap();
    sinex_schema::test_support::upgrade_signal_checkpoints(&mut conn).await;
    let mut state = sinex_store::signals::load(&mut conn, "fixture")
        .await
        .unwrap()
        .unwrap()
        .checkpoint;
    assert_eq!(state.observed_seq, -1);
    let released = state.host.advance(2, &calendar());
    let now = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    let (events, mut records) =
        record_output(&config(true), &mut state, released, mark(), now).unwrap();
    let kept = cancel(&mut state, events, &mut records, now).unwrap();
    let mut delivered = Vec::new();
    for (event, used) in kept {
        let fired = &event.payload["delivery"]["fired"];
        let occurrence = fired["trigger"]["occurrence"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut expected = match occurrence.as_str() {
            "native" => {
                assert_eq!(used, read);
                assert_eq!(fired["basis"][0]["evidence"], json!("visible"));
                vec![rule_id, exact]
            }
            "forwarded" => {
                assert_eq!(fired["basis"][0]["evidence"], forwarded_evidence);
                vec![report]
            }
            "empty" => {
                assert_eq!(fired["basis"], json!([]));
                vec![rule_id]
            }
            other => panic!("unexpected delivery {other}"),
        };
        expected.sort_unstable();
        assert_eq!(parents(&event), expected);
        delivered.push(occurrence);
    }
    delivered.sort_unstable();
    assert_eq!(delivered, ["empty", "forwarded", "native"]);
    assert_eq!(state.cancelled, expected_cancelled);
}

/// A snoozed historical notice has no open delivery; when the host policy
/// releases it, the notice shown before is owed again as a new showing.
#[devkit::test]
fn a_released_snoozed_historical_notice_is_shown_again() {
    let mut state = state();
    state.rules.insert("note".into(), rule("note", "notice"));
    let shown = delivery(
        PRODUCT,
        "note",
        "a",
        ::signals::Channel::Interrupt,
        ::signals::Decision::Show { send_away: false },
        false,
    );
    let at = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    record_output(
        &config(true),
        &mut state,
        output(vec![shown.clone()]),
        mark(),
        at,
    )
    .unwrap();
    let Some(Pending::Notice { notice }) = state.outbox.get(shown.id()).cloned() else {
        panic!("shown delivery owes a notice");
    };
    assert!(!state.notifications.begin(notice.clone()).is_empty());
    drop_begun_notices(&mut state);
    assert!(state.open.is_empty());
    let (_, records) = record_output(
        &config(true),
        &mut state,
        ::signals::AdvanceOutput {
            outcomes: vec![::signals::OutcomeRecord {
                delivery: shown.id().into(),
                at: 2,
                outcome: ::signals::Outcome::Released {
                    decision: ::signals::Decision::Show { send_away: false },
                },
            }],
            ..Default::default()
        },
        mark(),
        at,
    )
    .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        state.outbox.get(shown.id()),
        Some(&Pending::Notice {
            notice: ::signals::notifications::Notice {
                showing: 1,
                ..notice
            }
        })
    );
}

/// A value or action outlet runs only after its attempt is committed as
/// unknown and taken out of the outbox. A process that stops while the
/// outlet is in flight therefore leaves the attempt recorded and never runs
/// it a second time.
#[devkit::test]
async fn slow_outlet_does_not_hold_the_writer_and_unknown_attempt_is_not_resent_after_crash(
    db: devkit::pg::TestDatabase,
) {
    use axum::routing::post;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let url = db.url(None);
    let dir = tempfile::tempdir().unwrap();
    let mut context = crate::reader_context::ReaderContext::open_with_keys(
        &url,
        dir.path(),
        crate::dirty_keys::Registered::new(
            &[],
            sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).unwrap(),
        ),
        false,
    )
    .await
    .unwrap();
    sinex_store::registry::write_sources(
        &mut context.read_conn,
        &crate::catalog::registry_sources(),
    )
    .await
    .unwrap();

    // The outlet: counts requests and holds each one open.
    let requests = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let app = axum::Router::new().route(
        "/",
        post({
            let requests = requests.clone();
            let entered = entered.clone();
            move || async move {
                requests.fetch_add(1, Ordering::SeqCst);
                entered.notify_one();
                std::future::pending::<()>().await
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let outlet = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let config: Config = serde_json::from_value(json!({
        "interrupt_budget_per_hour": 4,
        "quiet_hours": null,
        "notifications": null,
        "outlets":{"values": {"recorded": {"kind": "loopback", "url": outlet}},
        "actions": {},
        "deadline_ms":1000}
    }))
    .unwrap();
    let api = signal_api(&url, dir.path(), &context, &config).await;
    let calendar = calendar();
    let host = Host {
        api: &api,
        config: &config,
        calendar: &calendar,
        settings_identity: "synthetic",
        run: sinex_model::RunId::new(),
    };

    // A committed checkpoint that owes one value.
    let owed = delivery(
        PRODUCT,
        "valued",
        "native",
        ::signals::Channel::Value,
        ::signals::Decision::Run,
        false,
    );
    let id = owed.id().to_owned();
    let mut checkpoint = state();
    checkpoint.outbox.insert(
        id.clone(),
        Pending::Value {
            target: "recorded".into(),
            delivery: Box::new(owed),
        },
    );
    {
        let mut conn = api.reads.acquire().await.unwrap();
        persist(
            &api,
            &mut conn,
            vec![],
            Commit {
                host: api.host.clone(),
                class: Class::Guarded,
                deliveries: None,
                expected_revision: None,
                checkpoint,
            },
            Timestamp::now(),
        )
        .await
        .unwrap();
    }
    let mut observer = sqlx::PgConnection::connect(&url).await.unwrap();
    assert!(attempts(&mut observer, &id).await.is_empty());

    let (notices, _) = mpsc::unbounded_channel();
    let mut requested = BTreeSet::new();
    {
        let dispatching = dispatch(&host, &notices, &mut requested);
        tokio::pin!(dispatching);
        tokio::select! {
            result = &mut dispatching => panic!("the held outlet cannot finish: {result:?}"),
            () = entered.notified() => {}
        }
        // While the outlet runs, the attempt is already durable and the
        // value is no longer owed.
        let saved = sinex_store::signals::load(&mut observer, "synthetic")
            .await
            .unwrap()
            .unwrap();
        assert!(!saved.checkpoint.outbox.contains_key(&id));
        assert_eq!(attempts(&mut observer, &id).await.len(), 1);
        // A second writer can commit a checkpoint even though the HTTP
        // request has no response and its dispatch future is still alive.
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            persist(
                &api,
                &mut observer,
                vec![],
                Commit {
                    host: api.host.clone(),
                    class: Class::Guarded,
                    deliveries: None,
                    expected_revision: Some(saved.revision),
                    checkpoint: saved.checkpoint,
                },
                Timestamp::now(),
            )
            .await
            .unwrap();
        })
        .await
        .expect("the outlet held the writer");
        // The deliverer stops here, with the outlet's answer unknown.
    }
    dispatch(&host, &notices, &mut requested).await.unwrap();
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "an attempted effect is not run again"
    );
    assert_eq!(attempts(&mut observer, &id).await.len(), 1);
    server.abort();
    restart_with_changed_away_command(&api, &mut observer).await;
}

/// The outcome records of delivery `id`.
async fn attempts(conn: &mut sqlx::PgConnection, id: &str) -> Vec<uuid::Uuid> {
    sqlx::query_scalar(
        "SELECT id FROM core.events WHERE event_type=$1 AND payload->>'delivery_id'=$2",
    )
    .bind(OutcomeRecorded::EVENT_TYPE)
    .bind(id)
    .fetch_all(conn)
    .await
    .unwrap()
}

async fn restart_with_changed_away_command(api: &Api, conn: &mut sqlx::PgConnection) {
    use ::signals::{AttentionInput, Channel, Decision, Presence};
    let calendar = calendar();
    for (offset, away) in [(1, true), (2, false)] {
        let config: Config = serde_json::from_value(json!({
            "interrupt_budget_per_hour":4,
            "notifications":{},
            "outlets":{"away_command":away.then(||json!({"program":"/synthetic/away"}))}
        }))
        .unwrap();
        let host = Host {
            api,
            config: &config,
            calendar: &calendar,
            settings_identity: "synthetic",
            run: sinex_model::RunId::new(),
        };
        let now = Timestamp(Timestamp::now().0 + time::Duration::seconds(offset));
        assert!(matches!(
            step(&host, false, false, &mut BTreeMap::new(), &mut None, || now)
                .await
                .unwrap(),
            Step::Committed
        ));
        let (_, mut saved) = load(&host, conn, now).await.unwrap();
        assert_eq!(saved.settings_identity, "synthetic");
        let at = millis(now).unwrap() + 1;
        saved
            .host
            .observe(
                at,
                AttentionInput::Presence {
                    presence: Presence::Away,
                },
            )
            .unwrap();
        let mut fired = delivery(
            PRODUCT,
            "test",
            "away",
            Channel::Interrupt,
            Decision::SendAway,
            false,
        )
        .fired;
        fired.at = at;
        assert!(saved.host.submit_fired(fired));
        let sent = saved.host.advance(at, &calendar);
        if away {
            assert_eq!(sent.deliveries.len(), 1);
            assert_eq!(sent.deliveries[0].decision, Decision::SendAway);
        } else {
            assert!(sent.deliveries.is_empty());
            assert_eq!(
                saved.host.held().next().unwrap().holds[0].reason,
                ::signals::HoldReason::Away
            );
        }
    }
}

#[devkit::test]
fn shared_host_conformance() {
    ::signals::conformance::check_host(|settings, budget| {
        let config: Config=serde_json::from_value(json!({
            "interrupt_budget_per_hour":budget.per_hour,
            "quiet_hours":settings.quiet_hours,
            "notifications":{},
            "outlets":{"away_command":settings.away_command.then(||json!({"program":"/synthetic/away"}))}
        })).unwrap();
        config.validate().unwrap();
        config.host_policy()
    });
}

#[devkit::test]
async fn unconfigured_outlet_is_refused() {
    let config = config(true);
    for (pending, reason) in [
        (
            Pending::Action {
                command: "missing".into(),
                reference: "record:1".into(),
            },
            "action_command_not_configured",
        ),
        (
            Pending::Value {
                target: "missing".into(),
                delivery: Box::new(delivery(
                    PRODUCT,
                    "value",
                    "one",
                    ::signals::Channel::Value,
                    ::signals::Decision::Run,
                    false,
                )),
            },
            "value_target_not_configured",
        ),
    ] {
        assert_eq!(
            outlets::effect(&config, &pending).await,
            ::signals::AttemptResult::NotSent(reason.into())
        );
    }
}

#[devkit::test]
fn local_and_forwarded_intents_share_quiet_hours_and_budget() {
    use ::signals::{Author, Channel, Decision, PassiveReason, QuietHours, RateLimit, Report};
    let mut config = config(true);
    config.interrupt_budget_per_hour = 1;
    config.quiet_hours = Some(QuietHours { from: 0, to: 1 });
    let calendar = calendar();
    let mut host = config.host_policy();
    let fire = |product, occurrence, at| {
        let mut fired = delivery(
            product,
            "watch",
            occurrence,
            Channel::Interrupt,
            Decision::Show { send_away: false },
            false,
        )
        .fired;
        fired.at = at;
        fired.author = Author::Agent("agent".into());
        fired.rate_limit = Some(RateLimit {
            count: 1,
            window: ::signals::Duration(3600000),
        });
        fired
    };
    assert!(host.submit_fired(fire(PRODUCT, "a", 1)));
    host.absorb([Report::Fired(Box::new(fire("polylogue", "b", 2)))]);
    assert!(host.advance(59999, &calendar).deliveries.is_empty());
    assert_eq!(host.held().count(), 2);
    let sent = host.advance(60000, &calendar).deliveries;
    assert_eq!(sent.len(), 2);
    assert_eq!(sent.iter().filter(|d| d.decision.interrupts()).count(), 1);
    assert!(sent.iter().any(|d| d.decision
        == Decision::Passive {
            reason: PassiveReason::BudgetSpent
        }));
    assert_eq!(host.budget.used(60000), 1);
    host.absorb([Report::Fired(Box::new(fire("polylogue", "c", 60001)))]);
    assert!(host.submit_fired(fire(PRODUCT, "d", 60001)));
    let limited = host.advance(60001, &calendar).deliveries;
    assert_eq!(limited.len(), 2);
    assert!(limited.iter().all(|d| d.decision
        == Decision::Passive {
            reason: PassiveReason::RateLimit
        }));
}

#[devkit::test]
fn storage_crossings_reach_the_host_once_and_rearm_on_recovery() {
    let mut state = state();
    let mut delivered = Vec::new();
    for (i, days) in [15, 14, 13, 12, 3, 2, 1, 16, 13].into_iter().enumerate() {
        // After the interruption the last sample ages out. A fresh reading
        // still below the threshold must not cause another interruption.
        if i == 6 {
            let open: Vec<_> = state.open.keys().cloned().collect();
            assert!(!open.is_empty());
            let sampler = crate::telemetry::SamplerStatus::default();
            sampler.update(|s| {
                s.observe_storage(
                    timestamp(600_000).unwrap(),
                    [("store".into(), Err("stat failed".into()))],
                )
            });
            let authored = BTreeMap::new();
            let mut selection = evaluate::Selection::new(None, &authored);
            selection.sampled_storage(&sampler);
            selection.finish(&mut state);
            let gap = state
                .evaluator
                .advance(600_000, &calendar(), &mut state.host)
                .unwrap();
            assert!(gap.deliveries.is_empty());
            record_output(
                &config(true),
                &mut state,
                gap,
                mark(),
                timestamp(600_000).unwrap(),
            )
            .unwrap();
            assert!(open.iter().all(|id| state.open.contains_key(id)));
        }
        let at = (i as i64 + 1) * 60_000 + if i >= 6 { 300_000 } else { 0 };
        let event = EventId::new();
        let sample = sinex_store::telemetry::Sample {
            component: "filesystem".into(),
            name: "7".into(),
            sampled_at: timestamp(at).unwrap(),
            measures: BTreeMap::from([("seconds_left".into(), f64::from(days) * 86400.)]),
        };
        evaluate::observe_storage(
            &mut state,
            &calendar(),
            (event, &sample),
            at,
            mark(),
            &evaluate::Selection::new(None, &BTreeMap::new()),
        )
        .unwrap();
        let output = state
            .evaluator
            .advance(at, &calendar(), &mut state.host)
            .unwrap();
        for delivery in &output.deliveries {
            let interrupt = match delivery.decision {
                ::signals::Decision::Show { .. } => true,
                ::signals::Decision::Passive { .. } => false,
                ref other => panic!("unexpected delivery {other:?}"),
            };
            delivered.push((i, interrupt));
        }
        let (events, _records) = record_output(
            &config(true),
            &mut state,
            output,
            mark(),
            timestamp(at).unwrap(),
        )
        .unwrap();
        for (emitted, _) in events {
            assert_eq!(parents(&emitted), vec![event]);
        }
    }
    assert_eq!(delivered, [(2, false), (5, true), (8, false)]);

    // Every sampled path is accounted for, now on another filesystem.
    let sampler = crate::telemetry::SamplerStatus::default();
    sampler.update(|s| {
        s.observe_storage(
            timestamp(900_000).unwrap(),
            [("store".into(), Ok((8, 1024)))],
        )
    });
    let authored = BTreeMap::new();
    let mut selection = evaluate::Selection::new(None, &authored);
    selection.sampled_storage(&sampler);
    selection.finish(&mut state);
    assert!(state.rules.is_empty());
    let output = state
        .evaluator
        .advance(900_000, &calendar(), &mut state.host)
        .unwrap();
    assert!(output.deliveries.is_empty());
    record_output(
        &config(true),
        &mut state,
        output,
        mark(),
        timestamp(900_000).unwrap(),
    )
    .unwrap();
    assert!(state.open.is_empty());
}

fn source_watch() -> sinex_store::query::SourceWatch {
    sinex_store::query::SourceWatch {
        name: "test.input".into(),
        event: EventId::new().0,
        stalled: None,
        reason: None,
        next_change: None,
        expiring: None,
        urgent: None,
    }
}

fn tick_source(
    state: &mut Checkpoint,
    watch: &sinex_store::query::SourceWatch,
    at: i64,
    authored: &BTreeMap<String, (EventId, sinex_model::event_types::signal::RuleWritten)>,
) -> (Vec<::signals::Delivery>, BTreeMap<String, i64>) {
    let mut selection = evaluate::Selection::new(None, authored);
    evaluate::observe_source(state, &calendar(), watch, at, mark(), &mut selection).unwrap();
    let deadlines = selection.finish(state);
    let output = state
        .evaluator
        .advance(at, &calendar(), &mut state.host)
        .unwrap();
    (output.deliveries, deadlines)
}

#[devkit::test]
async fn shipped_source_checkpoint_size_tracks_sources_not_observations(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let mut checkpoint = state();
    let authored = BTreeMap::new();
    let watches: Vec<_> = (0..100)
        .map(|i| sinex_store::query::SourceWatch {
            name: format!("synthetic.{i:03}"),
            ..source_watch()
        })
        .collect();
    let mut revision = None;
    let mut sizes = Vec::new();
    for at in 100..=102 {
        if at > 100 {
            let mut selection = evaluate::Selection::new(None, &authored);
            for watch in &watches {
                evaluate::observe_source(
                    &mut checkpoint,
                    &calendar(),
                    watch,
                    at,
                    mark(),
                    &mut selection,
                )
                .unwrap();
            }
            selection.finish(&mut checkpoint);
        }
        let output = checkpoint
            .evaluator
            .advance(at, &calendar(), &mut checkpoint.host)
            .unwrap();
        assert!(output.deliveries.is_empty());
        revision = Some(
            sinex_store::signals::save(&mut conn, "synthetic", revision, &checkpoint)
                .await
                .unwrap(),
        );
        let size: (i32,i32) = sqlx::query_as(
            "SELECT octet_length(state::text),pg_column_size(state) FROM core.signal_checkpoints WHERE host='synthetic'"
        ).fetch_one(&mut conn).await.unwrap();
        sizes.push(size);
        checkpoint = sinex_store::signals::load(&mut conn, "synthetic")
            .await
            .unwrap()
            .unwrap()
            .checkpoint;
    }
    eprintln!(
        "synthetic watch checkpoint bytes (JSON, PostgreSQL), zero sources, 100 sources, 100 repeated: {sizes:?}"
    );
    assert_eq!(checkpoint.rules.len(), watches.len());
    assert!(sizes[0].0 < sizes[1].0);
    assert_eq!(sizes[1].0, sizes[2].0);
}

#[devkit::test]
fn stall_notifies_once_and_again_after_recovery() {
    let mut state = state();
    let mut watch = source_watch();
    let mut delivered = Vec::new();
    for (at, start, reason) in [
        (1, None, None),
        (2, Some(2), Some("first input busy")),
        (3, Some(3), Some("first input unreadable")),
        (4, Some(4), Some("second input missing")),
        (5, Some(3), Some("first input unreadable")),
        (50, Some(42), Some("new failure while offline")),
        (51, None, None),
        (52, Some(52), Some("second input missing")),
    ] {
        watch.stalled = start.map(|t| timestamp(t).unwrap().0);
        watch.reason = reason.map(str::to_owned);
        watch.event = EventId::new().0;
        let (output, _) = tick_source(&mut state, &watch, at, &BTreeMap::new());
        assert_eq!(
            state.rules["source/capture-stalled-test.input"].event.0,
            watch.event
        );
        if at == 5 {
            // No healthy observation between saving the checkpoint
            // and resuming it, even if a recovery happened in between.
            state = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        }
        for delivery in output {
            assert_eq!(delivery.fired.rule_name, "capture-stalled-test.input");
            assert_eq!(
                delivery.fired.basis[0].reference,
                format!("sinex:ev/{}", watch.event)
            );
            delivered.push((at, delivery.id().to_owned()));
        }
    }
    assert_eq!(
        delivered.iter().map(|(at, _)| *at).collect::<Vec<_>>(),
        [2, 52]
    );
    assert_ne!(delivered[0].1, delivered[1].1);
}

#[devkit::test]
fn the_expiry_notice_fires_before_the_provider_drops_data() {
    let mut state = state();
    let mut watch = source_watch();
    watch.expiring = Some(timestamp(20).unwrap().0);
    watch.urgent = Some(timestamp(30).unwrap().0);
    let (first, deadlines) = tick_source(&mut state, &watch, 1, &BTreeMap::new());
    assert!(first.is_empty());
    assert_eq!(deadlines["source/source-expiring-test.input"], 20);
    assert_eq!(deadlines["source/expiring-now-test.input"], 30);
    let (warning, _) = tick_source(&mut state, &watch, 20, &BTreeMap::new());
    assert_eq!(warning.len(), 1);
    assert_eq!(warning[0].fired.channel, ::signals::Channel::Notice);
    let (urgent, _) = tick_source(&mut state, &watch, 30, &BTreeMap::new());
    assert_eq!(urgent.len(), 1);
    assert_eq!(urgent[0].fired.channel, ::signals::Channel::Interrupt);
}

#[devkit::test]
fn authored_rule_replaces_shipped_and_withdrawal_restores_it() {
    let mut state = state();
    let watch = source_watch();
    let name = "capture-stalled-test.input";
    let key = format!("source/{name}");
    let authored = rule(name, "notice");
    let active = BTreeMap::from([(
        name.to_owned(),
        (
            authored.event,
            sinex_model::event_types::signal::RuleWritten {
                name: name.into(),
                active: authored.active,
                withdrawn: false,
                grants: vec![],
                written_at: timestamp(2).unwrap(),
            },
        ),
    )]);
    tick_source(&mut state, &watch, 1, &BTreeMap::new());
    assert!(state.rules.contains_key(&key));
    tick_source(&mut state, &watch, 2, &active);
    assert!(!state.rules.contains_key(&key));
    tick_source(&mut state, &watch, 3, &BTreeMap::new());
    assert!(state.rules.contains_key(&key));
}

/// Drive the same snapshot reader, host policy and durable writer as the daemon.
/// A sample for the same filesystem on another host must not clear our warning.
#[devkit::test]
async fn committed_disk_warnings_follow_the_local_host_across_restart(
    db: devkit::pg::TestDatabase,
) {
    use sinex_store::{runs, telemetry::Sample};
    let url = db.url(None);
    let dir = tempfile::tempdir().unwrap();
    let mut context = crate::reader_context::ReaderContext::open_with_keys(
        &url,
        dir.path(),
        crate::dirty_keys::Registered::new(
            &[],
            sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).unwrap(),
        ),
        false,
    )
    .await
    .unwrap();
    let config = config(false);
    let api = signal_api(&url, dir.path(), &context, &config).await;
    let conn = &mut context.read_conn;
    sinex_store::registry::write_sources(conn, &crate::catalog::registry_sources())
        .await
        .unwrap();
    let capture = runs::Manifest {
        name: Sample::EVENT_TYPE,
        kind: "source",
        version: "1",
        build: "synthetic",
        emits: &[Sample::EVENT_TYPE],
    };
    let local = runs::start(conn, &capture, &api.host).await.unwrap();
    let other = runs::start(conn, &capture, "other").await.unwrap();
    let run = runs::start(
        conn,
        &runs::Manifest {
            name: DELIVERIES,
            kind: "derivation",
            version: "1",
            build: "synthetic",
            emits: &[DeliveryRecorded::EVENT_TYPE],
        },
        &api.host,
    )
    .await
    .unwrap();
    let calendar = calendar();
    let host = Host {
        api: &api,
        config: &config,
        calendar: &calendar,
        settings_identity: "synthetic",
        run,
    };
    let start = millis(Timestamp::now()).unwrap() - 10_000;
    let mut expected = Vec::new();
    for (i, (owner, days, decision)) in [
        (local, 15, None),
        (local, 13, Some("passive")),
        (other, 16, None),
        (local, 12, None),
        (local, 2, Some("show")),
        (local, 1, None),
        (local, 16, None),
        (local, 13, Some("passive")),
    ]
    .into_iter()
    .enumerate()
    {
        let at = start + i as i64 * 1000;
        let id = telemetry_event(
            conn,
            &context.writer,
            Sample::EVENT_TYPE,
            owner,
            Sample {
                component: "filesystem".into(),
                name: "7".into(),
                sampled_at: timestamp(at).unwrap(),
                measures: BTreeMap::from([("seconds_left".into(), f64::from(days) * 86400.)]),
            },
        )
        .await;
        // Forget all process state between samples, just as on restart.
        step(&host, false, false, &mut BTreeMap::new(), &mut None, || {
            timestamp(at).unwrap()
        })
        .await
        .unwrap();
        if let Some(decision) = decision {
            expected.push((decision.to_owned(), vec![id.0]));
        }
        let actual: Vec<(String, Vec<uuid::Uuid>)> = sqlx::query_as(
            "SELECT payload#>>'{delivery,decision,decision}', core.event_parent_ids(id)
             FROM core.events WHERE event_type='signal.delivery' ORDER BY commit_seq",
        )
        .fetch_all(&mut *conn)
        .await
        .unwrap();
        assert_eq!(actual, expected, "sample {i}");
    }
}
