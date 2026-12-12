use super::*;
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
    vec![Kind {
        event_type: WindowFocused::EVENT_TYPE.into(),
        contains: scope.map_or_else(
            || serde_json::json!({}),
            |scope| serde_json::json!({"scope": scope}),
        ),
    }]
}
#[devkit::test]
async fn set_bounds_keep_prior_refreshes_late_closers_and_live_membership(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let archived = focus(DAY + 1, Some("alpha"), Some("changed"), None);
    let retracted = focus(800, Some("retracted"), Some("a"), None);
    let archived_ids = vec![archived.id, retracted.id];
    let mut events = vec![
        focus(-10_000, Some("alpha"), Some("a"), None),
        focus(-10, Some("alpha"), Some("a"), None),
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
    crate::lifecycle::move_events(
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
    for (scope, from, until) in [
        (Some("alpha"), -10, 30 * DAY),
        (Some("beta"), -20, DAY + 200),
        (Some("no-subject"), 0, DAY + 50),
        (Some("empty-window"), 0, DAY + 60),
        (Some("class-only"), 0, DAY + 70),
        (Some("tie"), 0, DAY + 15),
        (Some("absent"), 0, DAY),
        (Some("retracted"), 0, DAY),
        (None, -20, 30 * DAY),
    ] {
        let selected = kinds(scope);
        let expected = (at(from), at(until) + time::Duration::microseconds(1));
        assert_eq!(
            bounds(&mut conn, &selected, at(0), at(DAY), FOCUS, &[])
                .await
                .unwrap(),
            expected
        );
    }
    let mut selected = kinds(None);
    selected.push(selected[0].clone());
    assert_eq!(
        bounds(&mut conn, &selected, at(0), at(DAY), FOCUS, &[])
            .await
            .unwrap(),
        (at(-20), at(30 * DAY) + time::Duration::microseconds(1))
    );
    assert_eq!(
        bounds(&mut conn, &[], at(0), at(DAY), FOCUS, &[])
            .await
            .unwrap(),
        (at(0), at(DAY) + time::Duration::microseconds(1))
    );
}

#[devkit::test]
async fn set_bounds_keep_workspace_fallback_and_exclude_unknown_event_time(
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
        Kind {
            event_type: WorkspaceSwitched::EVENT_TYPE.into(),
            contains: serde_json::json!({}),
        },
        Kind {
            event_type: LogEntry::EVENT_TYPE.into(),
            contains: serde_json::json!({}),
        },
    ];
    let expected = (at(0), at(DAY + 2) + time::Duration::microseconds(1));
    assert_eq!(
        bounds(&mut conn, &selected, at(0), at(DAY), WORKSPACE, &[])
            .await
            .unwrap(),
        expected
    );
}

#[devkit::test]
async fn set_bounds_cover_many_scopes_and_leave_an_empty_day_unchanged(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let mut events = Vec::new();
    for n in 0..128 {
        let scope = format!("scope-{n}");
        for (seconds, subject) in [(-1, "a"), (1, "a"), (DAY + 1, "b")] {
            events.push(focus(seconds, Some(&scope), Some(subject), None));
        }
        events.push(focus(2, None, Some("unknown-scope"), None));
    }
    admit(&mut conn, events).await;
    let selected = kinds(None);
    for (start, end) in [(0, DAY), (2 * DAY, 3 * DAY)] {
        let expected = if start == 0 {
            (at(-1), at(DAY + 1) + time::Duration::microseconds(1))
        } else {
            (at(start), at(end) + time::Duration::microseconds(1))
        };
        assert_eq!(
            bounds(&mut conn, &selected, at(start), at(end), FOCUS, &[])
                .await
                .unwrap(),
            expected
        );
    }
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
    let expected = vec![prior_stop.id, current.id, other_stop.id, current_stop.id];
    admit(
        &mut conn,
        vec![prior, prior_stop, current, other_stop, current_stop, later],
    )
    .await;
    let mut selected = kinds(None);
    selected.push(Kind {
        event_type: "sleep.started".into(),
        contains: serde_json::json!({}),
    });
    let window = Window {
        range: Some(InputRange::StateTransitions {
            start: at(0),
            end: at(DAY),
            kinds: kinds(None),
            subjects: FOCUS,
            interruptions: vec![Nearest {
                kinds: vec![selected[1].clone()],
                per: Some("host"),
                count: 1,
                lifetime: None,
            }],
        }),
        unknown_times: false,
        kinds: selected,
        start: Some(at(0)),
        end: Some(at(DAY)),
        before: vec![],
        intervals: vec![],
        after: vec![],
    };
    let rows = read_window(&mut conn, &window).await.unwrap();
    assert_eq!(
        rows.into_iter().map(|row| row.event.id).collect::<Vec<_>>(),
        expected
    );
}

#[devkit::test]
async fn boundary_reads_visit_pages_instead_of_old_history_and_the_closed_tail(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let mut events: Vec<_> = (1..=4096)
        .map(|n| focus(-n, Some("hot"), Some("a"), None))
        .collect();
    events.push(focus(1, Some("hot"), Some("a"), None));
    events.push(focus(DAY + 1, Some("hot"), Some("b"), None));
    events.extend((1..=4096).map(|n| focus(2 * DAY + n, Some("hot"), Some("c"), None)));
    admit(&mut conn, events).await;
    let actual = resolve(&mut conn, &kinds(None), at(0), at(DAY), FOCUS, &[])
        .await
        .unwrap();
    assert_eq!(actual.from, at(-1));
    assert_eq!(actual.until, at(DAY + 1) + time::Duration::microseconds(1));
    assert_eq!(actual.prior.len(), 1);
    // Count rows delivered by the real SQL pages, including their read-ahead.
    // A whole-history stream visits all 8,194 records in this fixture.
    assert!(
        actual.visited <= 2 * usize::try_from(ROWS_PER_QUERY).unwrap() + 1,
        "visited {} metadata rows",
        actual.visited
    );
}

#[devkit::test]
async fn records_that_name_no_scope_do_not_extend_the_read_past_the_closers(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let mut events = vec![
        focus(-1, Some("hot"), Some("a"), None),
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
    let actual = resolve(&mut conn, &kinds(None), at(0), at(DAY), FOCUS, &[])
        .await
        .unwrap();
    assert_eq!(actual.from, at(-1));
    assert_eq!(actual.until, at(DAY + 1) + time::Duration::microseconds(1));
    assert_eq!(actual.prior.len(), 1);
    // The day's 301 records are read twice, to find the scopes and to fold
    // them, with the prior state and one page that reaches the closer.
    assert!(
        actual.visited <= 4 * usize::try_from(ROWS_PER_QUERY).unwrap(),
        "visited {} metadata rows",
        actual.visited
    );
    // A day holding only such records selects no scope and reads no further.
    let unnamed_day = resolve(
        &mut conn,
        &kinds(None),
        at(-3 * DAY),
        at(-2 * DAY),
        FOCUS,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(unnamed_day.visited, 10, "the day's own records, once");
    assert!(unnamed_day.prior.is_empty());
    assert_eq!(
        unnamed_day.until,
        at(-2 * DAY) + time::Duration::microseconds(1)
    );
}
