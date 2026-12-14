use super::*;
fn state_keys() -> Vec<Box<dyn AnyKeyed>> {
    vec![Box::new(sinex_derivations::state_interval::StateIntervals)]
}
#[devkit::test]
async fn state_closer_after_more_than_sixty_four_refreshes_is_not_lost(
    db: devkit::pg::TestDatabase,
) {
    let w = World::with_keys(db, state_keys()).await;
    let mut records = vec![focus("window-a", 0)];
    records.extend((0..130).map(|index| {
        let mut event = focus("window-a", 18 * 3600 + index);
        event.payload["title"] = json!(format!("refresh-{index}"));
        event.record_hash = *blake3::hash(event.payload.to_string().as_bytes()).as_bytes();
        event
    }));
    w.admit(records).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(4 * 86400));
    runner.catch_up().await.unwrap();
    let before = w.live::<StateInterval>().await;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].ended_at, None);
    w.admit(vec![focus("window-b", 3 * 86400)]).await;
    runner.catch_up().await.unwrap();
    let after = w.live::<StateInterval>().await;
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].ended_at, Some(at(3 * 86400)));
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let parents:i64=sqlx::query_scalar("SELECT cardinality(core.event_parent_ids(id))::bigint FROM core.events e WHERE event_type='state.interval' AND payload->>'interval_id'=$1 AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)")
        .bind(&after[0].interval_id).fetch_one(&mut conn).await.unwrap();
    assert_eq!(parents, 132);
    runner.end_runs().await.unwrap();
}

mod bounds;

#[devkit::test]
async fn a_focus_change_only_revisits_focus_intervals(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, state_keys()).await;
    let workspace = |id: i64, secs| {
        Event::build(
            &sinex_model::event_types::desktop::WorkspaceSwitched {
                scope: Some("synthetic-compositor".into()),
                host: Some("box".into()),
                received_at: at(secs),
                workspace_id: Some(id),
                workspace_name: None,
            },
            "wm.hyprland",
            location(0),
            ReadingOrder(0),
            *blake3::hash(&id.to_le_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap()
    };
    w.admit(vec![focus("a", 0), workspace(1, 1)]).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(4 * 86400));
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    // First both intervals are open. Then insert into the closed interval
    // from a later day. Both paths must find the earlier focus day.
    for (window, day) in [("c", 2), ("b", 1)] {
        runner.catch_up().await.unwrap();
        w.admit(vec![focus(window, day * 86400)]).await;
        let states: Vec<String> = sqlx::query_scalar(
            "SELECT key->>'state' FROM derivation.dirty WHERE derivation='state.intervals' ORDER BY key->>'day'"
        ).fetch_all(&mut conn).await.unwrap();
        // Inserting the middle transition also rechecks the next day.
        let days = if day == 2 { 2 } else { 3 };
        assert_eq!(states, vec!["desktop.focus"; days]);
        assert_eq!(
            runner.pass().await.unwrap(),
            days,
            "no open workspace refresh"
        );
        if day == 2 {
            w.admit(vec![workspace(2, 2 * 86400 + 1)]).await;
        }
    }
    runner.catch_up().await.unwrap();
    let intervals = w.live::<StateInterval>().await;
    assert_eq!(intervals.len(), 5);
    assert_eq!(intervals[0].ended_at, Some(at(86400)));
    assert_eq!(intervals[1].ended_at, Some(at(2 * 86400 + 1)));
    runner.end_runs().await.unwrap();
}

fn presence_span(start: i64, end: i64, status: &str) -> Event {
    Event::build(
        &sinex_model::event_types::desktop::PresenceSpan {
            scope: Some("synthetic-compositor".into()),
            host: Some("box".into()),
            bucket: "synthetic-afk".into(),
            row: start,
            started_at: at(start),
            ended_at: at(end),
            status: status.into(),
        },
        "desktop.activitywatch",
        location(0),
        ReadingOrder(0),
        *blake3::hash(status.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

#[devkit::test]
async fn only_afk_presence_revisits_an_earlier_focus_day(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, state_keys()).await;
    w.admit(vec![focus("window-a", 0)]).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(3 * 86400));
    runner.catch_up().await.unwrap();

    let present = presence_span(86400, 86430, "not-afk");
    let afk = presence_span(86450, 86480, "afk");
    let keys = Keys::new(
        &state_keys().into_iter().map(Arc::from).collect::<Vec<_>>(),
        TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let ranges = |span: &Event| {
        sinex_store::DirtyKeys::affected_ranges(
            &keys,
            &sinex_store::KeyInput {
                id: uuid::Uuid::nil(),
                event_type: &span.event_type,
                ts_orig: span.ts_orig.at.map(|t| t.0),
                payload: &span.payload,
            },
        )
    };
    assert!(ranges(&present).is_empty(), "no historical output lookup");
    assert_eq!(
        ranges(&afk)
            .into_iter()
            .map(|(_, r)| r.key_field)
            .collect::<Vec<_>>(),
        [
            Some(("state", "desktop.focus")),
            Some(("state", "desktop.workspace"))
        ]
    );

    w.admit(vec![present]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let dirty: Vec<Value> =
        sqlx::query_scalar("SELECT key FROM derivation.dirty WHERE derivation='state.intervals'")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        dirty,
        [json!({"state":"desktop.activitywatch.afk","day":"2024-06-16"})]
    );
    runner.catch_up().await.unwrap();
    let intervals = w.live::<StateInterval>().await;
    assert_eq!(intervals.len(), 2);
    assert_eq!(intervals[0].ended_at, None);
    assert_eq!(intervals[1].subject_id.as_deref(), Some("status:not-afk"));
    assert_eq!(intervals[1].ended_at, Some(at(86430)));

    w.admit(vec![afk.clone()]).await;
    let previous_day_dirty: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM derivation.dirty WHERE derivation='state.intervals' AND key=$1)",
    )
    .bind(json!({"state":"desktop.focus","day":"2024-06-15"}))
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(previous_day_dirty);
    runner.catch_up().await.unwrap();
    let closed = w.live::<StateInterval>().await;
    assert_eq!(closed[0].ended_at, Some(at(86450)));
    assert_eq!(closed[0].ended_at_evidence.as_ref().unwrap().parent, afk.id);

    w.moved(Act::Archive, vec![afk.id]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<StateInterval>().await, intervals);
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn interval_boundary_evidence_survives_derivation_admission_and_readback(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::TimeQuality;
    use sinex_model::event_types::{IntervalTimeBoundary, IntervalTimeEvidence};
    use sqlx::Row;

    let w = World::with_keys(db, state_keys()).await;
    let opening = focus("window-a", 0);
    let mut refresh = focus("window-a", 5);
    refresh.payload["title"] = json!("refreshed title");
    refresh.record_hash = *blake3::hash(refresh.payload.to_string().as_bytes()).as_bytes();
    w.admit(vec![opening.clone(), refresh.clone()]).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(30));
    runner.catch_up().await.unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let before = sqlx::query("SELECT id,ts_orig,ts_quality::text AS quality,payload FROM core.events e WHERE event_type='state.interval' AND payload->>'state_kind'='desktop.focus' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)")
        .fetch_one(&mut conn).await.unwrap();
    let old_id: uuid::Uuid = before.get("id");
    let open: StateInterval = serde_json::from_value(before.get("payload")).unwrap();
    assert_eq!(before.get::<time::OffsetDateTime, _>("ts_orig"), at(0).0);
    assert_eq!(before.get::<String, _>("quality"), "captured");
    assert_eq!(
        open.started_at_evidence,
        Some(IntervalTimeEvidence {
            parent: opening.id,
            boundary: IntervalTimeBoundary::Transition,
            quality: TimeQuality::Captured,
        })
    );
    assert_eq!(open.ended_at, None);
    assert_eq!(open.ended_at_evidence, None);

    // An intrinsic AFK timestamp closes the captured focus; a same-kind label
    // refresh is a parent but supplies neither boundary.
    let closing = presence_span(10, 20, "afk");
    let later = focus("window-b", 25);
    let mut later_refresh = focus("window-b", 27);
    later_refresh.payload["title"] = json!("another refresh");
    later_refresh.record_hash =
        *blake3::hash(later_refresh.payload.to_string().as_bytes()).as_bytes();
    let next = focus("window-c", 40);
    runner.clock = Some(at(60));
    w.admit(vec![
        closing.clone(),
        later.clone(),
        later_refresh.clone(),
        next.clone(),
    ])
    .await;
    runner.catch_up().await.unwrap();
    let rows = sqlx::query("SELECT id,ts_orig,ts_quality::text AS quality,payload,core.event_parent_ids(id) AS parents FROM core.events e WHERE event_type='state.interval' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id) ORDER BY ts_orig")
        .fetch_all(&mut conn).await.unwrap();
    let intervals: Vec<StateInterval> = rows
        .iter()
        .map(|row| serde_json::from_value(row.get("payload")).unwrap())
        .collect();
    let index = intervals
        .iter()
        .position(|interval| interval.interval_id == open.interval_id)
        .unwrap();
    let closed = &intervals[index];
    assert_eq!(closed.started_at, at(0));
    assert_eq!(closed.started_at_evidence, open.started_at_evidence);
    assert_eq!(closed.ended_at, Some(at(10)));
    assert_eq!(
        closed.ended_at_evidence,
        Some(IntervalTimeEvidence {
            parent: closing.id,
            boundary: IntervalTimeBoundary::Transition,
            quality: TimeQuality::Intrinsic,
        })
    );
    assert_eq!(closed.label.as_deref(), Some("kitty: refreshed title"));
    assert_eq!(rows[index].get::<String, _>("quality"), "captured");
    assert_eq!(
        rows[index].get::<time::OffsetDateTime, _>("ts_orig"),
        at(0).0
    );
    let parents: Vec<uuid::Uuid> = rows[index].get("parents");
    for parent in [opening.id, refresh.id, closing.id] {
        assert!(parents.contains(&parent.0));
    }
    assert_ne!(closed.ended_at_evidence.unwrap().parent, refresh.id);
    let archived: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM audit.archived WHERE event_id=$1)")
            .bind(old_id)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(
        archived,
        "closing replaces the same interval's earlier open reading"
    );

    let span = intervals
        .iter()
        .find(|interval| interval.state_kind == "desktop.activitywatch.afk")
        .unwrap();
    assert_eq!(span.ended_at, Some(at(20)));
    assert_eq!(
        span.ended_at_evidence,
        Some(IntervalTimeEvidence {
            parent: closing.id,
            boundary: IntervalTimeBoundary::ObservedEnd,
            quality: TimeQuality::Intrinsic,
        })
    );
    let next_closed = intervals
        .iter()
        .find(|interval| interval.subject_id.as_deref() == Some("window-b"))
        .unwrap();
    assert_eq!(next_closed.started_at_evidence.unwrap().parent, later.id);
    assert_eq!(
        next_closed.ended_at_evidence,
        Some(IntervalTimeEvidence {
            parent: next.id,
            boundary: IntervalTimeBoundary::Transition,
            quality: TimeQuality::Captured,
        })
    );
    assert_ne!(
        next_closed.ended_at_evidence.unwrap().parent,
        later_refresh.id
    );
    let still_open = intervals
        .iter()
        .find(|interval| interval.subject_id.as_deref() == Some("window-c"))
        .unwrap();
    assert_eq!(still_open.started_at_evidence.unwrap().parent, next.id);
    assert_eq!(still_open.ended_at, None);
    assert_eq!(still_open.ended_at_evidence, None);
    runner.end_runs().await.unwrap();
}

fn focus_without_scope(window: &str, secs: i64) -> Event {
    Event::build(
        &sinex_model::event_types::desktop::WindowFocused {
            scope: None,
            host: None,
            received_at: at(secs),
            window: Some(window.into()),
            class: Some("kitty".into()),
            title: Some(window.into()),
        },
        "wm.hyprland",
        location(0),
        ReadingOrder(0),
        *blake3::hash(format!("{window}{secs}").as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

/// A day key as an earlier fold left it: one open interval for each focus
/// record that named no scope, and waiting. Its next computation keeps none
/// of them, so the key stops waiting and no later window is handed them.
#[devkit::test]
async fn a_day_of_focus_records_without_a_scope_stops_waiting(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, state_keys()).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(4 * 86400));
    let unnamed: Vec<Event> = (1..=40)
        .map(|n| focus_without_scope(&format!("window-{n}"), n))
        .collect();
    let mut records = unnamed.clone();
    records.extend([focus("window-a", 50), focus("window-b", 100)]);
    w.admit(records).await;
    runner.catch_up().await.unwrap();
    let day = json!({"state":"desktop.focus","day":"2024-06-15"});
    let waiting = "SELECT count(*) FROM derivation.waiting WHERE derivation='state.intervals'";
    let open = "SELECT count(*) FROM core.live_intervals WHERE ended_at IS NULL";
    assert_eq!(w.live::<StateInterval>().await.len(), 2);
    assert_eq!(w.count(waiting).await, 1, "the named scope's last focus");
    assert_eq!(w.count(open).await, 1);

    let stored: Vec<Event> = unnamed
        .iter()
        .map(|record| {
            sinex_derivations::derived_event::derived(
                &StateInterval {
                    interval_id: format!("desktop.focus:{}", record.id.0),
                    state_kind: "desktop.focus".into(),
                    subject_id: record.payload["window"].as_str().map(str::to_owned),
                    label: None,
                    started_at: record.ts_orig.at.unwrap(),
                    ended_at: None,
                    started_at_evidence: Some(sinex_model::event_types::IntervalTimeEvidence {
                        parent: record.id,
                        boundary: sinex_model::event_types::IntervalTimeBoundary::Transition,
                        quality: record.ts_orig.quality,
                    }),
                    ended_at_evidence: None,
                    fenced_at: None,
                    start_event_type: "window.focused".into(),
                    end_event_type: None,
                    attributes: Default::default(),
                },
                "state.intervals",
                [record],
            )
            .unwrap()
        })
        .collect();
    let batch = Batch {
        run: runner.run_of("state.intervals").unwrap(),
        kind: BatchKind::Derived {
            derivation: "state.intervals".into(),
            scope: DerivedScope::Keys {
                position: 0,
                keys: vec![ComputedKey {
                    key: day.clone(),
                    dirty_seq: 0,
                    wait: Some(Default::default()),
                    reads: Vec::new(),
                }],
                read: Default::default(),
                replaces_at_most: None,
            }
            .to_value(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: stored,
        }],
        archive: vec![],
    };
    w.handle.submit(Priority::Derived, batch).await.unwrap();
    assert_eq!(w.live::<StateInterval>().await.len(), 40);
    assert_eq!(w.count(open).await, 40);
    assert_eq!(w.count(waiting).await, 1);

    // Any dirty key of the derivation recomputes a key that waits on nothing
    // named: here the next day's first focus, in the named scope.
    w.admit(vec![focus("window-c", 86400 + 10)]).await;
    runner.catch_up().await.unwrap();
    let intervals = w.live::<StateInterval>().await;
    assert_eq!(
        intervals
            .iter()
            .map(|interval| (interval.subject_id.as_deref().unwrap(), interval.ended_at))
            .collect::<Vec<_>>(),
        [
            ("window-a", Some(at(100))),
            ("window-b", Some(at(86400 + 10))),
            ("window-c", None),
        ]
    );
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let still_waiting: Vec<Value> =
        sqlx::query_scalar("SELECT key FROM derivation.waiting WHERE derivation='state.intervals'")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        still_waiting,
        [json!({"state":"desktop.focus","day":"2024-06-16"})],
        "the day of the records without a scope waits for nothing"
    );
    assert_eq!(w.count(open).await, 1);
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn a_span_waits_for_its_own_deadline_across_unrelated_and_late_input(
    db: devkit::pg::TestDatabase,
) {
    let w = World::with_keys(db, state_keys()).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    let first = presence_span(10, 200, "not-afk");
    // The deadline is finer than the PostgreSQL waiting column. Waking
    // one microsecond early would just enqueue the same deadline again.
    let late_end = Timestamp::from_unix_ns(at(100).unix_ns() - 1).unwrap();
    let mut late = presence_span(0, 100, "not-afk");
    late.payload["ended_at"] = json!(late_end);
    late.record_hash = *blake3::hash(late.payload.to_string().as_bytes()).as_bytes();
    w.admit(vec![first.clone()]).await;
    runner.clock = Some(at(30));
    runner.catch_up().await.unwrap();
    let clipped = w.live::<StateInterval>().await;
    assert_eq!(clipped[0].ended_at, Some(at(30)));
    w.admit(vec![focus("other", 40)]).await;
    runner.clock = Some(at(50));
    assert_eq!(runner.pass().await.unwrap(), 1, "only the focus day");
    assert_eq!(w.live::<StateInterval>().await[0], clipped[0]);
    runner.end_runs().await.unwrap();

    // Admission continues while the runner is off. Its next computation sees
    // both spans and the earlier of their outstanding deadlines.
    w.admit(vec![late.clone()]).await;
    let mut resumed = w.driver_with(state_keys(), vec![]).await;
    resumed.clock = Some(at(60));
    assert_eq!(resumed.pass().await.unwrap(), 1, "only the span day");
    for (now, deadline) in [(60, Some(100)), (100, Some(200)), (200, None)] {
        resumed.clock = Some(at(now));
        resumed.catch_up().await.unwrap();
        let rows = w.live::<StateInterval>().await;
        assert_eq!(rows.len(), 3);
        for (index, end, parent) in [(0, late_end, late.id), (1, at(200), first.id)] {
            assert_eq!(rows[index].ended_at, Some(at(now).min(end)));
            assert_eq!(
                rows[index].ended_at_evidence.as_ref().map(|e| e.parent),
                (at(now) >= end).then_some(parent)
            );
        }
        let mut conn = PgConnection::connect(&w.url).await.unwrap();
        let scheduled: Option<time::OffsetDateTime> = sqlx::query_scalar(
            "SELECT refresh_at FROM derivation.waiting WHERE key->>'state'='desktop.activitywatch.afk'"
        ).fetch_optional(&mut conn).await.unwrap();
        assert_eq!(scheduled, deadline.map(|t| at(t).0));
        assert_eq!(resumed.pass().await.unwrap(), 0);
    }
    let incremental = w.live::<StateInterval>().await;
    resumed
        .recompute_all("state.intervals", None)
        .await
        .unwrap();
    resumed.catch_up().await.unwrap();
    assert_eq!(w.live::<StateInterval>().await, incremental);
    resumed.end_runs().await.unwrap();
}
