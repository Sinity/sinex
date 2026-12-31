use super::*;
use sinex_model::event_types::input::KeyPressed;
use sinex_model::event_types::{ActivitySession, ActivitySpan, ActivityWindow};

pub(super) fn physical(start: i64) -> Event {
    input(start, false)
}

fn input(start: i64, virtual_input: bool) -> Event {
    let payload = KeyPressed {
        session: "test-input".into(),
        logged_at: at(start),
        kernel_at: None,
        key: "KEY_A".into(),
        code: Some(30),
        value: Some(1),
        changed: Some(true),
        clipboard: None,
        window: None,
        n: 0,
        extra: serde_json::from_value(
            json!({"host":"test","layer":"evdev","virtual":virtual_input}),
        )
        .unwrap(),
    };
    Event::build(
        &payload,
        "synthetic.input",
        location(0),
        ReadingOrder(0),
        *blake3::hash(&serde_json::to_vec(&payload).unwrap()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

#[devkit::test]
async fn physical_activity_crosses_days_and_replaces_outputs_after_hiding_a_bridge(
    db: devkit::pg::TestDatabase,
) {
    let world = World::new(db).await;
    let starts = [64_780, 64_800, 65_100, 65_120];
    let events: Vec<_> = starts.into_iter().map(physical).collect();
    let bridge = events[2].id;
    world.admit(events).await;
    let mut runner = world.runner().await;
    runner.clock = Some(at(86_400 * 5));
    runner.catch_up().await.unwrap();
    let sessions = world.live::<ActivitySession>().await;
    assert_eq!(sessions.len(), 1, "{sessions:#?}");
    assert_eq!(sessions[0].operator_present_s, 40.0);
    let spans = world.live::<ActivitySpan>().await;
    assert_eq!(
        spans
            .iter()
            .map(|span| span.operator_present_s)
            .sum::<f64>(),
        40.0
    );
    let windows = world.live::<ActivityWindow>().await;
    assert_eq!(
        windows
            .iter()
            .map(|window| window
                .counts
                .records
                .get("key.pressed")
                .copied()
                .unwrap_or(0))
            .sum::<u64>(),
        4
    );
    world.moved(Act::Archive, vec![bridge]).await;
    runner.catch_up().await.unwrap();
    let sessions = world.live::<ActivitySession>().await;
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].operator_present_s, 20.0);
    world.moved(Act::Restore, vec![bridge]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(
        world.live::<ActivitySession>().await[0].operator_present_s,
        40.0
    );
}

#[devkit::test]
async fn late_activity_bridges_and_first_member_removal_replace_complete_groups(
    db: devkit::pg::TestDatabase,
) {
    let world = World::new(db).await;
    let first = physical(0);
    let first_id = first.id;
    world.admit(vec![first, physical(400)]).await;
    let mut runner = world.runner().await;
    runner.clock = Some(at(86_400 * 5));
    runner.catch_up().await.unwrap();
    assert_eq!(world.live::<ActivityWindow>().await.len(), 2);
    world.admit(vec![physical(200)]).await;
    runner.catch_up().await.unwrap();
    let windows = world.live::<ActivityWindow>().await;
    assert_eq!(windows.len(), 1);
    assert_eq!(windows[0].counts.records["key.pressed"], 3);
    assert_eq!(windows[0].operator_present_s, 0.0);
    let old_window = windows[0].window_id.clone();
    world.moved(Act::Archive, vec![first_id]).await;
    runner.catch_up().await.unwrap();
    let windows = world.live::<ActivityWindow>().await;
    assert_eq!(windows.len(), 1);
    assert_ne!(windows[0].window_id, old_window);
    assert_eq!(windows[0].started_at, at(200));
    let session = world.live::<ActivitySession>().await;
    assert_eq!(session.len(), 1);
    assert_eq!(session[0].started_at, at(200));
}

#[devkit::test]
async fn changing_the_activity_break_profile_recomputes_existing_sessions(
    db: devkit::pg::TestDatabase,
) {
    let world = World::new(db).await;
    world.admit(vec![physical(0), physical(600)]).await;
    let mut runner = world.runner().await;
    runner.clock = Some(at(86_400 * 5));
    runner.catch_up().await.unwrap();
    assert_eq!(world.live::<ActivitySession>().await.len(), 1);
    runner.end_runs().await.unwrap();
    let configuration = sinex_derivations::Configuration {
        activity: sinex_derivations::activity::ActivityProfile { break_seconds: 300 },
        ..Default::default()
    };
    let mut changed = world
        .driver_with(sinex_derivations::keyed_with(&configuration), vec![])
        .await;
    changed.clock = Some(at(86_400 * 5));
    // Installing a profile preserves the selected producer until comparison.
    assert_eq!(world.live::<ActivitySession>().await.len(), 1);
    let comparison = changed
        .compare("activity.sessions", None, 10)
        .await
        .unwrap();
    changed
        .switch("activity.sessions", comparison.id.unwrap(), "test")
        .await
        .unwrap();
    changed.catch_up().await.unwrap();
    let sessions = world.live::<ActivitySession>().await;
    assert_eq!(sessions.len(), 2);
    assert!(sessions.iter().all(|session| session.break_seconds == 300));
}

#[devkit::test]
async fn sessions_select_connected_windows_and_split_after_removal(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    let middle = physical(800);
    w.admit(vec![
        physical(0),
        middle.clone(),
        physical(1600),
        physical(10_000_000),
    ])
    .await;
    let mut runner = w.runner().await;
    runner.clock = Some(at(11_000_000));
    runner.catch_up().await.unwrap();
    let sessions = w.live::<ActivitySession>().await;
    assert_eq!(sessions.len(), 2);
    let windows = w.live::<ActivityWindow>().await;
    let first = windows
        .iter()
        .find(|window| window.started_at == at(0))
        .unwrap();
    let env = Env::at(
        at(11_000_000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let query = AnyKeyed::inputs(
        &sinex_derivations::activity::ActivitySessions(Default::default()),
        &json!({"at":first.started_at,"scope":first.scope}),
        &env,
    )
    .unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let selected = derivations::read_window(&mut conn, &query)
        .await
        .unwrap()
        .inputs;
    let starts: Vec<_> = selected
        .iter()
        .filter_map(|row| row.event.payload_as::<ActivityWindow>())
        .map(|window| window.started_at)
        .collect();
    assert_eq!(starts, [at(0), at(800), at(1600)]);
    let largest_break = sinex_derivations::activity::ActivitySessions(
        sinex_derivations::activity::ActivityProfile {
            break_seconds: u64::MAX,
        },
    );
    let query = AnyKeyed::inputs(
        &largest_break,
        &json!({"at":first.started_at,"scope":first.scope}),
        &env,
    )
    .unwrap();
    let all = derivations::read_window(&mut conn, &query)
        .await
        .unwrap()
        .inputs;
    assert_eq!(
        all.iter()
            .filter_map(|row| row.event.payload_as::<ActivityWindow>())
            .count(),
        4,
        "a valid large break must not overflow a database interval"
    );

    w.moved(Act::Archive, vec![middle.id]).await;
    runner.catch_up().await.unwrap();
    let sessions = w.live::<ActivitySession>().await;
    assert_eq!(sessions.len(), 3);
    assert_eq!(
        sessions
            .iter()
            .map(|session| session.started_at)
            .collect::<Vec<_>>(),
        [at(0), at(1600), at(10_000_000)]
    );
}

#[devkit::test]
async fn quiet_windows_and_sessions_close_without_another_input(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![physical(0), physical(20)]).await;
    let mut runner = w.runner().await;
    runner.clock = Some(at(20));
    runner.catch_up().await.unwrap();
    assert!(w.live::<ActivityWindow>().await[0].provisional);
    runner.clock = Some(at(321));
    runner.catch_up().await.unwrap();
    assert!(!w.live::<ActivityWindow>().await[0].provisional);
    assert!(w.live::<ActivitySession>().await[0].provisional);
    runner.clock = Some(at(921));
    runner.catch_up().await.unwrap();
    let sessions = w.live::<ActivitySession>().await;
    assert!(!sessions[0].provisional);
    assert_eq!(sessions[0].close_reason.as_deref(), Some("gap"));
}

/// Comparing and switching the hour producers as one rollout must preserve
/// the supported time even when archiving a parent also hides its children.
#[devkit::test]
async fn switching_projects_returns_a_boundary_span_to_its_own_hour(db: devkit::pg::TestDatabase) {
    use sinex_model::event_types::work::ProjectSpan;

    const NAME: &str = "activity.projects";
    let world = World::new(db).await;
    world.admit(vec![physical(3580), physical(3600)]).await;
    let mut runner = world.runner().await;
    runner.clock = Some(at(86_400));
    runner.catch_up().await.unwrap();
    let original = world.live::<ProjectSpan>().await;
    assert_eq!(original.len(), 1);
    assert_eq!(
        (original[0].started_at, original[0].ended_at),
        (at(3580), at(3600))
    );

    // Reproduce both possible ownership shapes without keeping an old producer.
    // The following hour could claim the same output through inclusive overlap.
    let owner = json!({"hour":at(0)});
    let next = json!({"hour":at(3600)});
    sqlx::query("INSERT INTO derivation.outputs (derivation,key,event_id,selected)
                 SELECT derivation,$1,event_id,true FROM derivation.outputs WHERE derivation=$2 AND key=$3")
        .bind(&next).bind(NAME).bind(&owner).execute(&mut runner.read).await.unwrap();
    let trial = runner.compare(NAME, None, 1).await.unwrap();
    assert_eq!(
        (trial.same, trial.removed, trial.added),
        (1, 1, 0),
        "{trial}"
    );
    assert_eq!(trial.examples[0].key, next);

    // If the later write displaced the original, the very same span must
    // be added back under the owning key as it leaves the later one.
    sqlx::query("UPDATE derivation.outputs SET selected=false WHERE derivation=$1 AND key=$2")
        .bind(NAME)
        .bind(&owner)
        .execute(&mut runner.read)
        .await
        .unwrap();
    let pair = runner.compare(NAME, None, 1).await.unwrap();
    assert_eq!(
        (pair.added, pair.removed, pair.changed),
        (1, 1, 0),
        "{pair}"
    );
    for example in &pair.examples {
        let side = if example.key == owner {
            &example.new
        } else {
            &example.old
        };
        let payload = &side.as_ref().unwrap().payload;
        assert_eq!(payload["project_span"], original[0].project_span);
    }
    runner.switch(NAME, pair.id.unwrap(), "test").await.unwrap();
    runner.catch_up().await.unwrap();
    assert_eq!(world.live::<ProjectSpan>().await, original);
    let cmp = runner.compare(NAME, None, 1).await.unwrap();
    assert_eq!((cmp.same, cmp.behind, cmp.refused), (1, 0, 0), "{cmp}");
    assert_eq!((cmp.added, cmp.changed, cmp.removed), (0, 0, 0), "{cmp}");
}

#[devkit::test]
async fn only_in_window_context_invalidates_and_replaces_activity(db: devkit::pg::TestDatabase) {
    let world = World::new(db).await;
    let dirty_windows = "SELECT count(*) FROM derivation.dirty WHERE derivation='activity.windows'";
    let dirty_spans = "SELECT count(*) FROM derivation.dirty WHERE derivation='activity.spans'";
    world.admit(vec![input(800, true)]).await;
    assert_eq!(world.count(dirty_windows).await, 0);
    assert_eq!(world.count(dirty_spans).await, 0);
    world.admit(vec![physical(1000), physical(1010)]).await;
    let mut runner = world.runner().await;
    runner.clock = Some(at(86_400 * 5));
    runner.catch_up().await.unwrap();
    assert_eq!(
        world.live::<ActivityWindow>().await[0].counts.records["key.pressed"],
        2
    );
    world.admit(vec![input(1200, true)]).await;
    assert_eq!(world.count(dirty_windows).await, 0);
    assert_eq!(world.count(dirty_spans).await, 0);
    let context = input(1005, true);
    let id = context.id;
    world.admit(vec![context]).await;
    assert_eq!(world.count(dirty_windows).await, 1);
    assert_eq!(world.count(dirty_spans).await, 0);
    runner.catch_up().await.unwrap();
    assert_eq!(
        world.live::<ActivityWindow>().await[0].counts.records["key.pressed"],
        3
    );
    // A bounded comparison of just the context must still find its window.
    for (at_s, expected) in [(1005, 1), (1200, 0)] {
        let range = derivations::InputTimes::Between(at(at_s), at(at_s + 1));
        let (keys, inputs) = runner
            .find_keys("activity.windows", Some(range))
            .await
            .unwrap();
        assert_eq!(inputs, 1);
        assert_eq!(keys.len(), expected);
    }
    for (act, count) in [(Act::Archive, 2), (Act::Restore, 3)] {
        world.moved(act, vec![id]).await;
        runner.catch_up().await.unwrap();
        assert_eq!(
            world.live::<ActivityWindow>().await[0].counts.records["key.pressed"],
            count
        );
    }
}
