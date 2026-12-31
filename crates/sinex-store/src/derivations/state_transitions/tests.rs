use super::*;
use sinex_model::state_transition::{Interruption, SubjectField};
use sinex_model::{Class, MaterialId, Origin, ReadingOrder};
const FOCUS: &[SubjectField] = &[
    SubjectField::Text {
        field: "window",
        prefix: "",
    },
    SubjectField::Text {
        field: "class",
        prefix: "class:",
    },
];
const WORKSPACE: &[SubjectField] = &[
    SubjectField::Scalar {
        field: "workspace_id",
        prefix: "workspace:",
    },
    SubjectField::Scalar {
        field: "workspace_name",
        prefix: "workspace:",
    },
];
use crate::{AdmissionContext, NoDerivations};
use sinex_model::event_types::{
    desktop::{WindowFocused, WorkspaceSwitched},
    operator::LogEntry,
};
use sinex_model::{Batch, BatchKind, EventPayload, RecordOutcome, RunId};

const DAY: i64 = 86_400;
fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000 + seconds).unwrap()
}
fn focus(seconds: i64, scope: Option<&str>, subject: Option<&str>, class: Option<&str>) -> Event {
    Event::build(
        &WindowFocused {
            scope: scope.map(str::to_owned),
            host: None,
            received_at: Timestamp(at(seconds)),
            window: subject.map(str::to_owned),
            class: class.map(str::to_owned),
            title: Some(format!("observation-{seconds}")),
        },
        "fixture.transition-bounds",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(seconds.max(0)),
        *blake3::hash(&seconds.to_le_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}
async fn admit(conn: &mut AdmissionContext, events: Vec<Event>) {
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(
        &Batch {
            run: RunId::new(),
            kind: BatchKind::Api {
                actor: "fixture".into(),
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
}
fn kinds(scope: Option<&str>) -> Vec<Kind> {
    vec![match scope {
        None => Kind::all(WindowFocused::EVENT_TYPE),
        Some(scope) => Kind::only(WindowFocused::EVENT_TYPE, &[("scope", scope)]),
    }]
}
fn rule(kinds: Vec<Kind>) -> Transitions {
    Transitions {
        kinds,
        subjects: FOCUS,
        display_fields: &[],
        interruptions: &[],
    }
}

// Measure the actual event tuples the database visits, independently of
// the returned events and the dependency spans reported to the writer.
// Measure through read_window so a second lookup after selection counts.
async fn measured_day(conn: &mut PgConnection, day: i64) -> (Selection, i64) {
    use sqlx::Connection;

    sqlx::query("ANALYZE core.events")
        .execute(&mut *conn)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    let visits = "SELECT sum(seq_tup_read + idx_tup_fetch)::bigint
                  FROM pg_stat_xact_user_tables WHERE relid IN (SELECT show_chunks('core.events'))";
    let before: i64 = sqlx::query_scalar(visits)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let rule = rule(kinds(None));
    let query = InputQuery::new(
        rule.inputs(),
        InputRange::StateTransitions {
            rule,
            start: Timestamp(at(day * DAY)),
            end: Timestamp(at((day + 1) * DAY)),
        },
    );
    let selected = read_window(&mut tx, &query).await.unwrap();
    let selection = Selection {
        inputs: selected.inputs,
        reads: selected.reads,
    };
    let after: i64 = sqlx::query_scalar(visits)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    (selection, after - before)
}

// A read past the boundary makes unrelated changes dirty this day.
fn depends_on(selection: &Selection, seconds: i64, scope: &str) -> bool {
    let event = focus(seconds, Some(scope), Some("changed"), None);
    selection.reads.iter().any(|read| {
        read.touches(
            WindowFocused::EVENT_TYPE,
            Some(Timestamp(at(seconds))),
            &event.payload,
        )
    })
}

async fn times(conn: &mut PgConnection, rule: Transitions, day: i64) -> Vec<i64> {
    let window = InputQuery::new(
        rule.inputs(),
        InputRange::StateTransitions {
            start: Timestamp(at(day * DAY)),
            end: Timestamp(at((day + 1) * DAY)),
            rule,
        },
    );
    read_window(conn, &window)
        .await
        .unwrap()
        .inputs
        .into_iter()
        .map(|row| (row.event.ts_orig.at.unwrap().0 - at(0)).whole_seconds())
        .collect()
}

#[devkit::test]
async fn only_day_openings_need_refreshes_and_live_closers(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let archived = focus(DAY + 1, Some("alpha"), Some("changed"), None);
    let retracted = focus(800, Some("retracted"), Some("a"), None);
    let archived_ids = vec![archived.id, retracted.id];
    let mut events = vec![
        focus(-10_000, Some("alpha"), Some("a"), None),
        focus(-10, Some("alpha"), Some("prior"), None),
        focus(100, Some("alpha"), Some("a"), None),
        archived,
        retracted,
        focus(30 * DAY, Some("alpha"), Some("b"), None),
        focus(-20, Some("beta"), Some("c"), None),
        focus(200, Some("beta"), Some("d"), None),
        focus(DAY + 20, Some("beta"), Some("d"), None),
        focus(DAY + 200, Some("beta"), Some("e"), None),
        focus(300, None, Some("unknown-scope"), None),
        focus(301, None, Some("unknown-scope"), None),
        focus(-100, Some("untouched"), Some("x"), None),
        focus(40 * DAY, Some("untouched"), Some("y"), None),
        focus(400, Some("no-subject"), None, None),
        focus(DAY + 50, Some("no-subject"), None, None),
        focus(500, Some("empty-window"), Some(""), Some("first")),
        focus(DAY + 60, Some("empty-window"), Some(""), Some("second")),
        focus(600, Some("class-only"), None, Some("first")),
        focus(DAY + 70, Some("class-only"), None, Some("second")),
    ];
    events.extend((1..=130).map(|n| focus(DAY + n, Some("alpha"), Some("a"), None)));
    admit(&mut conn, events).await;
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        archived_ids,
        &NoDerivations,
    )
    .await;
    // The recorded sequence wins over reversed commit order at one time.
    let mut a = focus(700, Some("tie"), Some("a"), None);
    a.reading_order = ReadingOrder(20);
    let mut b = focus(700, Some("tie"), Some("b"), None);
    b.reading_order = ReadingOrder(10);
    admit(&mut conn, vec![a]).await;
    admit(&mut conn, vec![b]).await;
    admit(
        &mut conn,
        vec![
            focus(DAY + 5, Some("tie"), Some("a"), None),
            focus(DAY + 15, Some("tie"), Some("b"), None),
        ],
    )
    .await;
    let mut alpha = vec![100];
    alpha.extend((1..=130).map(|n| DAY + n));
    alpha.push(30 * DAY);
    let mut all = Vec::new();
    for (scope, expected) in [
        ("alpha", alpha),
        ("beta", vec![200, DAY + 20, DAY + 200]),
        ("no-subject", vec![400, DAY + 50]),
        ("empty-window", vec![500, DAY + 60]),
        ("class-only", vec![600, DAY + 70]),
        ("tie", vec![700, DAY + 5, DAY + 15]),
        ("absent", vec![]),
        ("retracted", vec![]),
    ] {
        assert_eq!(
            times(&mut conn, rule(kinds(Some(scope))), 0).await,
            expected,
            "{scope}"
        );
        all.extend(expected);
    }
    all.sort_unstable();
    let mut selected = kinds(None);
    assert_eq!(times(&mut conn, rule(selected.clone()), 0).await, all);
    selected.push(selected[0].clone());
    assert_eq!(times(&mut conn, rule(selected), 0).await, all);
    assert!(times(&mut conn, rule(vec![]), 0).await.is_empty());
}

#[devkit::test]
async fn workspace_fallback_keeps_refreshes_and_excludes_unknown_event_time(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let mut events = Vec::new();
    for (seconds, id, name) in [
        (1, None, "first"),
        (DAY + 1, None, "first"),
        (DAY + 2, Some(2), "second"),
    ] {
        events.push(
            Event::build(
                &WorkspaceSwitched {
                    scope: Some("workspace".into()),
                    host: None,
                    received_at: Timestamp(at(seconds)),
                    workspace_id: id,
                    workspace_name: Some(name.into()),
                },
                "fixture.transition-bounds",
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(seconds),
                [1; 32],
                Class::Open,
            )
            .unwrap(),
        );
    }
    events.push(
        Event::build(
            &LogEntry {
                written_at: None,
                label: None,
                text: "unknown original time".into(),
            },
            "fixture.transition-bounds",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            [2; 32],
            Class::Open,
        )
        .unwrap(),
    );
    admit(&mut conn, events).await;
    let selected = vec![
        Kind::all(WorkspaceSwitched::EVENT_TYPE),
        Kind::all(LogEntry::EVENT_TYPE),
    ];
    let mut workspace = rule(selected);
    workspace.subjects = WORKSPACE;
    assert_eq!(times(&mut conn, workspace, 0).await, [1, DAY + 1, DAY + 2]);
}

#[devkit::test]
async fn many_refresh_only_scopes_need_no_future_read(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let mut events = Vec::new();
    for n in 0..128 {
        let scope = format!("scope-{n}");
        for (seconds, subject) in [(-1, "a"), (1, "a"), (DAY + 1, "b")] {
            events.push(focus(seconds, Some(&scope), Some(subject), None));
        }
        events.push(focus(2, None, Some("unknown-scope"), None));
    }
    // Supply enough unrelated history for a range probe to be selective.
    events.extend((1..=4096).map(|n| focus(4 * DAY + n, Some("remote"), Some("c"), None)));
    admit(&mut conn, events).await;
    let rule = rule(kinds(None));
    let (only_refreshes, visits) = measured_day(&mut conn, 0).await;
    assert_eq!(visits, 128 * 3, "day and predecessor rows only");
    assert!(only_refreshes.inputs.is_empty());
    for n in 0..128 {
        let scope = format!("scope-{n}");
        assert!(depends_on(&only_refreshes, -1, &scope));
        assert!(!depends_on(&only_refreshes, DAY + 1, &scope));
    }
    assert_eq!(times(&mut conn, rule.clone(), 1).await, vec![DAY + 1; 128]);
    assert!(times(&mut conn, rule, 2).await.is_empty());
}

#[devkit::test]
async fn transition_window_stops_at_a_suspend_for_the_same_host(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let on_host = |mut event: Event| {
        event.payload["host"] = serde_json::json!("box");
        event
    };
    let suspend = |seconds, host: &str| {
        let cursor = format!("sleep-{seconds}-{host}");
        Event::build(
            &sinex_model::event_types::system::SleepStarted {
                host: Some(host.into()),
                boot_id: None,
                cursor: cursor.clone(),
                logged_at: Some(Timestamp(at(seconds))),
                state: Some("suspend".into()),
            },
            "fixture.transition-bounds",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(seconds.max(0)),
            *blake3::hash(cursor.as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap()
    };
    let prior = on_host(focus(-20, Some("seat-a"), Some("first"), None));
    let prior_stop = suspend(-10, "box");
    let current = on_host(focus(100, Some("seat-a"), Some("current"), None));
    let other_stop = suspend(DAY + 5, "other-box");
    let current_stop = suspend(DAY + 10, "box");
    let later = on_host(focus(DAY + 20, Some("seat-a"), Some("later"), None));
    let expected = vec![current.id, current_stop.id];
    admit(
        &mut conn,
        vec![prior, prior_stop, current, other_stop, current_stop, later],
    )
    .await;
    let mut rule = rule(kinds(None));
    rule.interruptions = &[Interruption::Suspend];
    let window = InputQuery::new(
        rule.inputs(),
        InputRange::StateTransitions {
            start: Timestamp(at(0)),
            end: Timestamp(at(DAY)),
            rule,
        },
    );
    let selected = read_window(&mut conn, &window).await.unwrap();
    let covers = |time, host| {
        selected.reads.iter().any(|read| {
            read.touches(
                "sleep.started",
                Some(Timestamp(at(time))),
                &serde_json::json!({"host": host}),
            )
        })
    };
    for time in [-10, DAY + 10] {
        assert!(covers(time, "box"));
        assert!(!covers(time, "other-box"));
    }
    assert!(!covers(DAY + 11, "box"));
    assert_eq!(
        selected
            .inputs
            .into_iter()
            .map(|row| row.event.id)
            .collect::<Vec<_>>(),
        expected
    );
}

#[devkit::test]
async fn boundary_reads_skip_old_history_and_the_closed_tail(db: devkit::pg::TestDatabase) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let mut events: Vec<_> = (1..=4096)
        .map(|n| focus(-n, Some("hot"), Some("prior"), None))
        .collect();
    events.push(focus(1, Some("hot"), Some("a"), None));
    events.push(focus(DAY + 1, Some("hot"), Some("b"), None));
    events.extend((1..=4096).map(|n| focus(2 * DAY + n, Some("hot"), Some("c"), None)));
    admit(&mut conn, events).await;
    let (actual, visits) = measured_day(&mut conn, 0).await;
    assert_eq!(
        visits, 4,
        "day, predecessor, one row to check for ties, closer"
    );
    assert_eq!(actual.inputs.len(), 2);
    assert_eq!(times(&mut conn, rule(kinds(None)), 0).await, [1, DAY + 1]);
    assert!(depends_on(&actual, -1, "hot"));
    assert!(!depends_on(&actual, -2, "hot"));
    assert!(depends_on(&actual, DAY + 1, "hot"));
    assert!(!depends_on(&actual, DAY + 1, "other"));
    assert!(!depends_on(&actual, DAY + 2, "hot"));
    assert!(!depends_on(&actual, 2 * DAY + 1, "hot"));

    // Every refresh changes the title, so none may be elided. The only
    // extra event visits are the predecessor and the check for ties.
    let updates = (2..=257)
        .map(|n| focus(n, Some("hot"), Some("a"), None))
        .collect();
    admit(&mut conn, updates).await;
    let (dense, visits) = measured_day(&mut conn, 0).await;
    assert_eq!(dense.inputs.len(), 258);
    assert_eq!(visits, 260);
}

#[devkit::test]
async fn records_that_name_no_scope_do_not_extend_the_read_past_the_closers(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let mut events = vec![
        focus(-1, Some("hot"), Some("prior"), None),
        focus(1, Some("hot"), Some("a"), None),
        focus(DAY + 1, Some("hot"), Some("b"), None),
    ];
    // Nothing can close a record that names no scope: were each its own
    // scope, the forward read would look for their closers to the end of
    // the stored evidence.
    events.extend((2..=301).map(|n| focus(n, None, Some("unnamed"), None)));
    events.extend((1..=10).map(|n| focus(-3 * DAY + n, None, Some("unnamed"), None)));
    events.extend((1..=4096).map(|n| focus(2 * DAY + n, Some("hot"), Some("c"), None)));
    admit(&mut conn, events).await;
    let (actual, visits) = measured_day(&mut conn, 0).await;
    assert_eq!(visits, 303, "one day pass, predecessor and closer");
    assert_eq!(actual.inputs.len(), 2);
    assert_eq!(times(&mut conn, rule(kinds(None)), 0).await, [1, DAY + 1]);
    assert!(depends_on(&actual, DAY + 1, "hot"));
    assert!(!depends_on(&actual, 2 * DAY + 1, "hot"));
    // A day holding only such records selects no scope and reads no further.
    let (unnamed_day, visits) = measured_day(&mut conn, -3).await;
    assert_eq!(visits, 10, "only the unnamed day's rows");
    assert!(depends_on(&unnamed_day, -3 * DAY + 1, "hot"));
    assert!(!depends_on(&unnamed_day, -3 * DAY - 1, "hot"));
    assert!(!depends_on(&unnamed_day, -2 * DAY + 1, "hot"));
    assert!(unnamed_day.inputs.is_empty());
}

/// Independent full-history comparison for focus records with plain window
/// subjects. No time probes, candidate filters or continuation in the oracle.
async fn compare_history(conn: &mut PgConnection, day: i64) {
    let start = at(day * DAY);
    let end = at((day + 1) * DAY);
    let expected: Vec<Uuid> = sqlx::query_scalar(
        r#"WITH live AS MATERIALIZED (
               SELECT e.id, e.commit_seq, e.ts_orig AS t, e.material_id,
                      CASE WHEN jsonb_typeof(payload->'scope')='string' THEN payload->>'scope'
                           WHEN jsonb_typeof(payload->'bucket')='string' THEN payload->>'bucket'
                      END AS name, payload->>'window' AS subject
               FROM core.events e WHERE e.event_type=$1
                 AND NOT EXISTS (SELECT FROM audit.archived a WHERE a.event_id=e.id)
           ), instants AS (
               -- Ties in this fixture have one subject and reading order,
               -- with distinct keyless materials at offset zero.
               SELECT name, t, subject, array_agg(id ORDER BY material_id) AS ids,
                      lag(subject) OVER (PARTITION BY name ORDER BY t) AS previous
               FROM live WHERE name IS NOT NULL GROUP BY name, t, subject
           ), openings AS (
               SELECT *, lead(t) OVER (PARTITION BY name ORDER BY t) AS stop
               FROM instants WHERE subject IS DISTINCT FROM previous
           )
           SELECT id FROM live l
           WHERE EXISTS (
               SELECT FROM openings o JOIN instants i USING(name)
               WHERE o.t >= $2 AND o.t < $3 AND l.name=o.name AND l.t=i.t
                 AND ((i.t=o.t AND l.id=o.ids[cardinality(o.ids)])
                   OR (i.t>o.t AND (o.stop IS NULL OR i.t<o.stop))
                   OR (i.t=o.stop AND l.id=i.ids[1])))
           ORDER BY t, commit_seq"#,
    )
    .bind(WindowFocused::EVENT_TYPE)
    .bind(start)
    .bind(end)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let window = InputQuery::new(
        kinds(None),
        InputRange::StateTransitions {
            start: Timestamp(start),
            end: Timestamp(end),
            rule: rule(kinds(None)),
        },
    );
    let read = read_window(conn, &window).await.unwrap().inputs;
    assert_eq!(
        read.iter().map(|row| row.event.id.0).collect::<Vec<_>>(),
        expected,
        "day {day}"
    );
}

#[devkit::test]
async fn transitions_match_whole_history_across_ties_gaps_and_corrections(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let sparse = |seconds, subject| {
        let mut event = focus(seconds, None, Some(subject), None);
        event.payload["bucket"] = serde_json::json!("sparse");
        event
    };
    let changed = sparse(30 * DAY, "b");
    let mut correction = sparse(42 * DAY, "b");
    correction.origin = changed.origin.clone();
    let later = sparse(40 * DAY, "c");
    let mut events = vec![
        sparse(-90 * DAY, "x"),
        sparse(0, "a"),
        sparse(10 * DAY, "a"),
        changed,
        later,
        focus(-3600, Some(""), Some("x"), None),
        focus(1, Some(""), Some("x"), None),
        focus(DAY + 3600, Some(""), Some("z"), None),
        focus(2, Some("new"), Some("x"), None),
        focus(3, Some("busy"), Some("x"), None),
        focus(4, None, Some("unnamed"), None),
    ];
    // A secondary bucket can never override a string scope.
    for n in 1..=16 {
        let mut shadow = sparse(-n, "b");
        shadow.payload["scope"] = serde_json::json!("other");
        events.push(shadow);
    }
    for n in 1..=300 {
        events.push(focus(-1, Some("busy"), Some("old"), None));
        events.push(focus(DAY + n, Some("busy"), Some("x"), None));
        events.push(focus(DAY + 301, Some("busy"), Some("z"), None));
    }
    // A time tie can cross UUID chunks. Event time does not partition the table.
    for (i, event) in events.iter_mut().enumerate() {
        let millis = 1_700_000_000_000_u128 + (i as u128 % 3) * 86_400_000;
        event.id = EventId(Uuid::from_u128(
            (millis << 80) | (7 << 76) | (2 << 62) | i as u128,
        ));
    }
    let event_on = |day| {
        events
            .iter()
            .find(|e| e.ts_orig.at == Some(Timestamp(at(day * DAY))))
            .unwrap()
            .id
    };
    let (changed_id, later_id) = (event_on(30_i64), event_on(40_i64));
    admit(&mut conn, events).await;
    for day in [0, 1, 7, 10, 30, 40] {
        compare_history(&mut conn, day).await;
    }
    sqlx::query("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .unwrap();
    for day in [0, 1, 7, 10, 30, 40] {
        compare_history(&mut conn, day).await;
    }
    // Focus is repeat-only. Withdraw the original before reading the corrected
    // time at the same location, changing an earlier closer and a later prior.
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![changed_id],
        &NoDerivations,
    )
    .await;
    admit(&mut conn, vec![correction]).await;
    assert_eq!(
        times(&mut conn, rule(kinds(None)), 0).await.last(),
        Some(&(40 * DAY)),
        "the corrected record no longer closes the interval on day 30"
    );
    for day in [0, 30, 40, 42] {
        compare_history(&mut conn, day).await;
    }
    for act in [
        sinex_model::lifecycle::Act::Archive,
        sinex_model::lifecycle::Act::Restore,
    ] {
        let result =
            crate::lifecycle::tests::move_events(&mut conn, act, vec![later_id], &NoDerivations)
                .await;
        assert!(
            matches!(result, crate::lifecycle::Ended::Ok { .. }),
            "{result:?}"
        );
        compare_history(&mut conn, 0).await;
        compare_history(&mut conn, 42).await;
    }
}

/// The last transition before a day is usually hours old. Finding it must not
/// unpack and sort the compressed history behind it.
#[devkit::test]
async fn a_predecessor_hours_before_the_day_leaves_old_history_unsorted(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::{Connection, Executor};

    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let title = "x".repeat(1024);
    let old = (1..=2048)
        .map(|n| {
            let mut event = focus(-300 * DAY + n, Some("seat"), Some("old"), None);
            event.payload["title"] = title.as_str().into();
            event
        })
        .collect();
    admit(&mut conn, old).await;
    conn.execute("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .await
        .unwrap();
    let prior = focus(-5 * 3600, Some("seat"), Some("prior"), None);
    let opening = focus(100, Some("seat"), Some("a"), None);
    let expected = [opening.id.0];
    admit(&mut conn, vec![prior, opening]).await;

    let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
    // The planner may merge compressed batches in order or sort their rows,
    // by cost. Make it sort, and fail any statement whose sort spills.
    read.execute(
        "SET timescaledb.enable_decompression_sorted_merge = off;
         SET work_mem = '64kB';
         SET temp_file_limit = 0",
    )
    .await
    .unwrap();
    // Reading the old day itself must not spill either. Fold sorts the
    // selected steps together with their predecessors, after this stream.
    let mut day = rows(
        &mut read,
        &rule(kinds(None)).inputs(),
        at(-300 * DAY),
        Some(at(-299 * DAY)),
        None,
        &[],
        &[],
    );
    let mut count = 0;
    while day.try_next().await.unwrap().is_some() {
        count += 1;
    }
    drop(day);
    assert_eq!(count, 2048);
    let selection = resolve(&mut read, &rule(kinds(None)), at(0), at(DAY))
        .await
        .unwrap();
    assert_eq!(
        selection
            .inputs
            .iter()
            .map(|row| row.event.id.0)
            .collect::<Vec<_>>(),
        expected
    );
    assert!(depends_on(&selection, -5 * 3600, "seat"));
    assert!(!depends_on(&selection, -5 * 3600 - 1, "seat"));
}
