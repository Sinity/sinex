//! Work reads stay within one session or objective; stored parent chains move
//! out of the live set before any recomputation runs.
use super::*;
use sinex_derivations::work::{ActivityDays, ContextPacks, WorkActs, WorkEpisodes};
use sinex_model::event_types::work::{ContextPack, WorkAct, WorkEpisode};

fn record(kind: &str, payload: Value, record_offset: u64) -> Event {
    if kind.starts_with("polylogue.") {
        return external::record(kind, payload, location(record_offset));
    }
    (sinex_model::event_types::find(kind).unwrap().build)(
        &payload,
        "synthetic.work",
        location(record_offset),
        ReadingOrder(0),
        *blake3::hash(&serde_json::to_vec(&payload).unwrap()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}
/// A night as a sleep tracker recorded it.
fn sleep(start: i64, end: i64) -> Event {
    record(
        "health.record",
        json!({"provider":"sleep-as-android","category":"sleep","native_id":format!("{start}"),
            "start":at(start),"end":at(end),"offset_minutes":null,"values":{}}),
        start.unsigned_abs(),
    )
}
fn snapshot(id: &str, branch: &str, prompts: &[i64], position: i64) -> Event {
    record(
        "polylogue.work_snapshot",
        external::snapshot(
            id,
            branch,
            &prompts
                .iter()
                .map(|seconds| at(*seconds))
                .collect::<Vec<_>>(),
            position,
        ),
        position as u64,
    )
}
fn work_derivations() -> Vec<Box<dyn AnyKeyed>> {
    vec![
        Box::new(WorkActs),
        Box::new(WorkEpisodes),
        Box::new(ContextPacks),
        Box::new(ActivityDays),
    ]
}
async fn world(db: devkit::pg::TestDatabase) -> World {
    external::register(&db.url(None)).await;
    World::with_keys(db, work_derivations()).await
}
async fn runner(w: &World) -> DerivationRunner {
    let mut runner = w.driver_with(work_derivations(), vec![]).await;
    runner.clock = Some(at(2_000_000));
    runner
}
const LIVE_WITH_ARCHIVED_PARENT: &str = "SELECT count(*) FROM core.events e CROSS JOIN LATERAL core.event_parents_of(e.id) c
    JOIN audit.archived a ON a.event_id = c.parent WHERE NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)";

#[devkit::test]
async fn work_reads_the_objective_and_next_boundary_with_unknown_time_metadata(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    w.admit(vec![
        snapshot("a", "first", &[0, 1000], 1),
        snapshot("b", "second", &[300, 100_000, 100_001], 1),
    ])
    .await;
    let mut runner = runner(&w).await;
    runner.catch_up().await.unwrap();
    let episodes = w.live::<WorkEpisode>().await;
    assert_eq!(episodes.len(), 2);
    let first = episodes
        .iter()
        .find(|episode| episode.label == "first")
        .unwrap();
    assert_eq!(first.trail.len(), 2);
    assert_eq!(first.suspensions.len(), 2);
    let env = Env::at(
        at(2_000_000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let query = AnyKeyed::inputs(&WorkEpisodes, &json!({"episode": first.episode}), &env).unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let selected = derivations::read_window(&mut conn, &query)
        .await
        .unwrap()
        .inputs;
    assert_eq!(selected.len(), 4);
    assert!(
        selected
            .iter()
            .all(|event| event.event.event_type == "work.act"
                && event.event.ts_orig.at <= Some(at(100_000)))
    );
    let packs = w.live::<ContextPack>().await;
    assert_eq!(packs.len(), 2);
    assert!(packs.iter().all(|pack| {
        pack.trail
            .iter()
            .all(|entry| entry.event_type == "work.act")
    }));
    w.admit(vec![snapshot(
        "b",
        "second",
        &[300, 500, 100_000, 100_001],
        2,
    )])
    .await;
    let dirty: i64 = sqlx::query_scalar("SELECT count(*) FROM derivation.dirty WHERE derivation='work.acts' AND key->>'session'='b'")
        .fetch_one(&mut conn).await.unwrap();
    assert_eq!(
        dirty, 1,
        "the complete snapshot schedules its session's work reduction"
    );
    runner.catch_up().await.unwrap();
    assert_eq!(
        w.live::<WorkEpisode>()
            .await
            .iter()
            .find(|episode| episode.label == "first")
            .unwrap()
            .suspensions
            .len(),
        2
    );
}

#[devkit::test]
async fn archiving_a_parent_moves_all_stored_work_levels_before_recomputation(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let first = snapshot("a", "task", &[0, 1000], 1);
    w.admit(vec![first.clone()]).await;
    let mut runner = runner(&w).await;
    runner.catch_up().await.unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let old_pack: uuid::Uuid = sqlx::query_scalar(
        "SELECT event_id FROM core.live_equivalence WHERE event_type='context.pack'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    w.moved(Act::Archive, vec![first.id]).await;
    assert!(w.live::<ContextPack>().await.is_empty());
    assert!(w.live::<WorkEpisode>().await.is_empty());
    assert!(w.live::<WorkAct>().await.is_empty());
    assert_eq!(w.count(LIVE_WITH_ARCHIVED_PARENT).await, 0);
    let before: Value = sqlx::query_scalar("SELECT payload FROM core.events WHERE id=$1")
        .bind(old_pack)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    runner.catch_up().await.unwrap();
    assert!(w.live::<ContextPack>().await.is_empty());
    // A stored work level cannot come back while its parent is archived.
    let answer = w
        .lifecycle(Act::Restore, vec![sinex_model::EventId(old_pack)])
        .await;
    assert!(
        matches!(answer, crate::lifecycle::Answer::Refused(..)),
        "{answer:?}"
    );
    assert_eq!(w.count(LIVE_WITH_ARCHIVED_PARENT).await, 0);
    assert_eq!(
        w.count(&format!(
            "SELECT count(*) FROM audit.archived WHERE event_id='{old_pack}'"
        ))
        .await,
        1
    );
    runner.catch_up().await.unwrap();
    w.moved(Act::Restore, vec![first.id]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<ContextPack>().await[0].trail.len(), 2);
    assert_eq!(w.count(LIVE_WITH_ARCHIVED_PARENT).await, 0);
    let after: Value = sqlx::query_scalar("SELECT payload FROM core.events WHERE id=$1")
        .bind(old_pack)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        before, after,
        "archive keeps the stored interpretation unchanged"
    );
}

#[devkit::test]
async fn wake_day_reads_stop_at_the_next_recorded_wake(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    w.admit(vec![sleep(0, 100), sleep(900, 1000), sleep(1900, 2000)])
        .await;
    let env = Env::at(
        at(3000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let query = AnyKeyed::inputs(&ActivityDays, &json!({"start":at(100)}), &env).unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let mut early = env.clone();
    early.now = at(900);
    let open = AnyKeyed::inputs(&ActivityDays, &json!({"start":at(100)}), &early).unwrap();
    let requests = HashSet::from([open.clone(), query.clone()]);
    assert_eq!(requests.len(), 2, "the clock changes this read");
    let early_rows = derivations::read_window(&mut conn, &open)
        .await
        .unwrap()
        .inputs;
    assert_eq!(early_rows.len(), 1, "the next sleep is still in the future");
    assert_eq!(early_rows[0].event.ts_orig.at, Some(at(0)));
    assert_eq!(
        open.admits(&early_rows[0].event),
        None,
        "needs the live snapshot"
    );
    let selected = derivations::read_window(&mut conn, &query)
        .await
        .unwrap()
        .inputs;
    assert_eq!(selected.len(), 2);
    let input: Vec<_> = selected.into_iter().map(|event| event.event).collect();
    let output = AnyKeyed::compute(&ActivityDays, &json!({"start":at(100)}), &input, &env);
    assert_eq!(output.outputs.len(), 1);
    assert_eq!(output.outputs[0].payload["ended_at"], json!(at(1000)));
    assert_eq!(output.outputs[0].payload["provisional"], false);
}

/// Providers report the next night separately and overlapping: one ends at
/// 1000, another at 1300, and a third starts at 1200, after the first report's
/// end. The wake day reads the whole merged rest and ends at its latest end.
#[devkit::test]
async fn wake_day_reads_the_next_rest_through_its_overlapping_reports(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    w.admit(vec![
        sleep(0, 100),
        sleep(900, 1000),
        sleep(950, 1300),
        sleep(1200, 1400),
        sleep(1900, 2000),
    ])
    .await;
    let env = Env::at(
        at(3000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let key = json!({"start":at(100)});
    let query = AnyKeyed::inputs(&ActivityDays, &key, &env).unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let input: Vec<_> = derivations::read_window(&mut conn, &query)
        .await
        .unwrap()
        .inputs
        .into_iter()
        .map(|row| row.event)
        .collect();
    let starts: Vec<_> = input.iter().filter_map(|e| e.ts_orig.at).collect();
    for start in [900, 950, 1200] {
        assert!(
            starts.contains(&at(start)),
            "missing report at {start}: {starts:?}"
        );
    }
    let output = AnyKeyed::compute(&ActivityDays, &key, &input, &env);
    assert_eq!(output.outputs.len(), 1);
    assert_eq!(output.outputs[0].payload["ended_at"], json!(at(1400)));
}

#[devkit::test]
async fn an_episode_becomes_dormant_without_a_new_act(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    w.admit(vec![snapshot("a", "task", &[0], 1)]).await;
    let mut runner = w.driver_with(work_derivations(), vec![]).await;
    runner.clock = Some(at(0));
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<WorkEpisode>().await[0].state, "open");
    runner.clock = Some(at(14 * 86_400 + 1));
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<WorkEpisode>().await[0].state, "dormant");
    assert_eq!(
        w.count("SELECT count(*) FROM derivation.dirty WHERE derivation='work.episodes'")
            .await,
        0
    );
    assert_eq!(w.count(LIVE_WITH_ARCHIVED_PARENT).await, 0);
}

#[devkit::test]
async fn an_open_wake_day_updates_for_later_spans_without_dirtying_itself(
    db: devkit::pg::TestDatabase,
) {
    let w = World::new(db).await;
    let sleep = sleep(0, 100);
    w.admit(vec![
        sleep,
        super::activity::physical(150),
        super::activity::physical(170),
    ])
    .await;
    let mut runner = w.runner().await;
    runner.clock = Some(at(200));
    runner.catch_up().await.unwrap();
    let first = w
        .live::<sinex_model::event_types::work::ActivityDay>()
        .await;
    assert_eq!(first[0].ended_at, at(200));
    runner.clock = Some(at(500));
    w.admit(vec![
        super::activity::physical(400),
        super::activity::physical(420),
    ])
    .await;
    runner.catch_up().await.unwrap();
    assert_eq!(
        w.live::<sinex_model::event_types::work::ActivityDay>()
            .await[0]
            .ended_at,
        at(500)
    );
    assert_eq!(
        w.count("SELECT count(*) FROM derivation.dirty WHERE derivation='activity.days'")
            .await,
        0
    );
}

#[devkit::test]
async fn snapshot_replacement_archives_omitted_calls_and_turns(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut full = snapshot("a", "task", &[0], 1);
    full.payload["record"]["snapshot"]["calls"] = json!([{"entry_id":"fixture-entry:edit","call":"call:edit","physical_session":"a","session":"a","action":"file_edit","path":"/synthetic/repo/lib.rs","at":at(1),"at_evidence":{"quality":"intrinsic","precision":"instant"},"result_at":at(2),"result_at_evidence":{"quality":"intrinsic","precision":"instant"},"outcome":{"kind":"ok"}}]);
    full.payload["record"]["snapshot"]["turns"] = json!([{"turn":"turn:1","session":"a","start":at(0),"start_evidence":{"quality":"intrinsic","precision":"instant"},"end":at(3),"end_evidence":{"quality":"intrinsic","precision":"instant"},"errors":0}]);
    w.admit(vec![full.clone()]).await;
    let mut runner = runner(&w).await;
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<WorkAct>().await.len(), 3);
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let acts:Vec<Vec<uuid::Uuid>>=sqlx::query_scalar("SELECT core.event_parent_ids(id) FROM core.events WHERE event_type='work.act' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=core.events.id)").fetch_all(&mut conn).await.unwrap();
    assert!(acts.iter().all(|parents| parents == &[full.id.0]));
    w.admit(vec![snapshot("a", "task", &[0], 2)]).await;
    assert!(w.live::<WorkAct>().await.is_empty());
    assert!(w.live::<WorkEpisode>().await.is_empty());
    assert!(w.live::<ContextPack>().await.is_empty());
    assert_eq!(w.count(LIVE_WITH_ARCHIVED_PARENT).await, 0);
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<WorkAct>().await.len(), 1);
    assert_eq!(w.live::<ContextPack>().await[0].trail.len(), 1);
    w.admit(vec![snapshot("a", "task", &[], 3)]).await;
    runner.catch_up().await.unwrap();
    assert!(w.live::<WorkAct>().await.is_empty());
    assert!(w.live::<WorkEpisode>().await.is_empty());
    assert!(w.live::<ContextPack>().await.is_empty());
    let coverage = w
        .live::<sinex_model::event_types::work::WorkCoverage>()
        .await;
    assert_eq!(coverage.len(), 1);
    assert_eq!(
        coverage[0].state,
        sinex_model::event_types::work::WorkCoverageState::Complete
    );
    assert_eq!(coverage[0].eligible_entries, Some(0));
    assert_eq!(w.count(LIVE_WITH_ARCHIVED_PARENT).await, 0);
}

/// A state interval as a derivation stores it, from `start`, open.
fn open_state(state_kind: &str, label: &str, start: i64) -> Event {
    let payload = sinex_model::event_types::StateInterval {
        interval_id: format!("{state_kind}:{start}"),
        state_kind: state_kind.into(),
        subject_id: Some("box".into()),
        label: Some(label.into()),
        started_at: at(start),
        ended_at: None,
        started_at_evidence: Some(sinex_model::event_types::IntervalTimeEvidence {
            parent: sinex_model::EventId::new(),
            boundary: sinex_model::event_types::IntervalTimeBoundary::Transition,
            quality: sinex_model::TimeQuality::Captured,
        }),
        ended_at_evidence: None,
        fenced_at: None,
        start_event_type: "fixture.transition".into(),
        end_event_type: None,
        attributes: [("host".to_owned(), "box".to_owned())].into(),
    };
    record(
        "state.interval",
        serde_json::to_value(payload).unwrap(),
        // Each fixture has its own material. Its timestamp is not a byte offset.
        0,
    )
}

/// An episode reads the states that can mean the operator left, by overlap,
/// and no other state: a unit run is not among its inputs, whether it has
/// been open since before the episode or started inside it.
#[devkit::test]
async fn an_episode_reads_absence_states_and_no_unit_run(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    w.admit(vec![
        snapshot("a", "first", &[0, 1000], 1),
        open_state("machine.unit", "a.service", -500),
        open_state("machine.unit", "b.service", 500),
        open_state("desktop.focus", "editor", -450),
        open_state("machine.suspend", "suspended", -400),
        open_state("machine.suspend", "suspended", 400),
    ])
    .await;
    let mut runner = runner(&w).await;
    runner.catch_up().await.unwrap();
    let episodes = w.live::<WorkEpisode>().await;
    assert_eq!(episodes.len(), 1);
    let env = Env::at(
        at(2_000_000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let query = AnyKeyed::inputs(
        &WorkEpisodes,
        &json!({"episode": episodes[0].episode}),
        &env,
    )
    .unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let states: Vec<(String, Timestamp)> = derivations::read_window(&mut conn, &query)
        .await
        .unwrap()
        .inputs
        .into_iter()
        .filter(|input| input.event.event_type == "state.interval")
        .map(|input| {
            (
                input.event.payload["state_kind"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
                input.event.ts_orig.at.unwrap(),
            )
        })
        .collect();
    assert_eq!(
        states,
        [
            ("machine.suspend".to_owned(), at(-400)),
            ("machine.suspend".to_owned(), at(400)),
        ]
    );
    // A unit run or a focus admitted later marks no episode for recompute.
    runner.catch_up().await.unwrap();
    w.admit(vec![
        open_state("machine.unit", "c.service", 600),
        open_state("desktop.focus", "terminal", 650),
    ])
    .await;
    assert_eq!(
        w.count("SELECT count(*) FROM derivation.dirty WHERE derivation='work.episodes'")
            .await,
        0
    );
    w.admit(vec![open_state("machine.suspend", "suspended", 700)])
        .await;
    assert_eq!(
        w.count("SELECT count(*) FROM derivation.dirty WHERE derivation='work.episodes'")
            .await,
        1
    );
    runner.end_runs().await.unwrap();
}

/// Stop between the runner's snapshot and its submission to the real writer.
async fn pending(runner: &mut DerivationRunner, d: &dyn AnyKeyed, key: &Value) -> Segment {
    let env = runner.env();
    let mut tx = runner.read.begin().await.unwrap();
    sinex_store::query::read_one_snapshot(&mut tx)
        .await
        .unwrap();
    let seq = sqlx::query_scalar(
        "SELECT last_dirty_seq FROM derivation.dirty WHERE derivation=$1 AND key=$2",
    )
    .bind(d.name())
    .bind(key)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let segment = compute_segment(
        &mut tx,
        d,
        &mut Counts::default(),
        &[(key.clone(), seq)],
        &[0],
        &env,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    segment
}

async fn submit(runner: &mut DerivationRunner, d: &dyn AnyKeyed, segment: Segment) {
    let run = runner.run_of(d.name()).unwrap();
    KeyComputation {
        read: &mut runner.read,
        writer: &runner.writer,
        derivation: d,
        time_settings: runner.time_settings.clone(),
        run,
        counts: &mut Counts::default(),
    }
    .submit(segment, OUTPUTS_PER_BATCH, OUTPUT_BYTES_PER_BATCH)
    .await
    .unwrap();
}

async fn full_inputs(runner: &mut DerivationRunner, d: &dyn AnyKeyed) -> Vec<Event> {
    let all = InputQuery::all(d.inputs_types().iter().map(|t| Kind::all(t)).collect());
    derivations::read_window(&mut runner.read, &all)
        .await
        .unwrap()
        .inputs
        .into_iter()
        .map(|r| r.event)
        .collect()
}

async fn compare_full(runner: &mut DerivationRunner, d: &dyn AnyKeyed, key: &Value) -> Vec<Event> {
    let inputs = full_inputs(runner, d).await;
    let expected = d.compute(key, &inputs, &runner.env());
    assert!(expected.error.is_none());
    let stored = derivations::outputs(&mut runner.read, d.name(), key)
        .await
        .unwrap();
    assert_eq!(stored.len(), expected.outputs.len(), "{key}");
    for (actual, full) in stored.iter().zip(expected.outputs) {
        assert_eq!(actual.payload, full.payload);
        assert_eq!(actual.origin, full.origin);
    }
    stored
}

#[devkit::test]
async fn first_episode_loses_an_absorbed_excursion_before_submission(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let b = snapshot("b", "second", &[10], 1);
    w.admit(vec![snapshot("a", "first", &[0, 20], 1), b.clone()])
        .await;
    let mut runner = runner(&w).await;
    // Only the lowest rank, so the episode key stays dirty with its acts
    // written; a whole pass would also compute the episode.
    let env = runner.env();
    let lowest = *runner.ranks.values().min().unwrap();
    runner.rank_pass(lowest, &env).await.unwrap();
    let acts = full_inputs(&mut runner, &WorkEpisodes).await;
    assert_eq!(acts.len(), 3);
    let key = json!({"episode":acts[0].payload["episode"]});
    let segment = pending(&mut runner, &WorkEpisodes, &key).await;
    let RecordOutcome::Events { events, .. } = &segment.records[0] else {
        panic!()
    };
    assert_eq!(events[0].payload["absorbed_excursions"], 1);
    assert!(w.live::<WorkEpisode>().await.is_empty());
    w.moved(Act::Archive, vec![b.id]).await;
    w.moved(Act::Tombstone, vec![b.id]).await;
    assert_eq!(
        w.count(&format!(
            "SELECT count(*) FROM core.events WHERE id='{}'",
            acts[1].id.0
        ))
        .await,
        0
    );
    submit(&mut runner, &WorkEpisodes, segment).await;
    assert!(
        w.live::<WorkEpisode>().await.is_empty(),
        "stale first output admitted"
    );
    runner.catch_up().await.unwrap();
    let stored = compare_full(&mut runner, &WorkEpisodes, &key).await;
    assert_eq!(stored[0].payload["absorbed_excursions"], 0);
    w.admit(vec![snapshot("c", "third", &[10], 1)]).await;
    runner.catch_up().await.unwrap();
    let stored = compare_full(&mut runner, &WorkEpisodes, &key).await;
    assert_eq!(stored[0].payload["absorbed_excursions"], 1);
    let acts = full_inputs(&mut runner, &WorkEpisodes).await;
    assert_eq!(
        stored[0].origin,
        Origin::Derived {
            parents: vec![acts[0].id, acts[2].id, acts[1].id]
        }
    );
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn a_suppressed_wake_returns_when_the_covering_sleep_leaves(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = sleep(0, 10);
    let second = sleep(5, 20);
    w.admit(vec![first.clone(), second.clone()]).await;
    let mut runner = runner(&w).await;
    let early = json!({"start":at(10)});
    let late = json!({"start":at(20)});
    runner.catch_up().await.unwrap();
    let days = w
        .live::<sinex_model::event_types::work::ActivityDay>()
        .await;
    assert_eq!(days.len(), 1);
    assert_eq!(days[0].started_at, at(20));
    w.moved(Act::Archive, vec![second.id]).await;
    runner.catch_up().await.unwrap();
    let stored = compare_full(&mut runner, &ActivityDays, &early).await;
    assert_eq!(
        stored[0].origin,
        Origin::Derived {
            parents: vec![first.id]
        }
    );
    assert!(
        compare_full(&mut runner, &ActivityDays, &late)
            .await
            .is_empty()
    );
    w.moved(Act::Restore, vec![second.id]).await;
    runner.catch_up().await.unwrap();
    assert!(
        compare_full(&mut runner, &ActivityDays, &early)
            .await
            .is_empty()
    );
    let stored = compare_full(&mut runner, &ActivityDays, &late).await;
    assert_eq!(
        stored[0].origin,
        Origin::Derived {
            parents: vec![first.id, second.id]
        }
    );
    runner.end_runs().await.unwrap();
}

/// Both a suppressed key in flight and a day whose first sleep starts
/// before its wake must see later changes to the same connected group.
#[devkit::test]
async fn wake_dependencies_survive_an_empty_submission_and_late_bridge(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let first = sleep(0, 10);
    let middle = sleep(5, 20);
    let last = sleep(15, 30);
    let far = sleep(100, 110);
    w.admit(vec![
        first.clone(),
        middle.clone(),
        last.clone(),
        far.clone(),
    ])
    .await;
    let mut runner = runner(&w).await;
    let compressed: i64 =
        sqlx::query_scalar("SELECT count(compress_chunk(c)) FROM show_chunks('core.events') AS c")
            .fetch_one(&mut runner.read)
            .await
            .unwrap();
    assert!(compressed > 0);
    let key = |s| json!({"start":at(s)});
    let segment = pending(&mut runner, &ActivityDays, &key(10)).await;
    assert_eq!(segment.outputs, 0);
    w.moved(Act::Archive, vec![middle.id]).await;
    submit(&mut runner, &ActivityDays, segment).await;
    runner.catch_up().await.unwrap();
    for t in [10, 20, 30, 110] {
        compare_full(&mut runner, &ActivityDays, &key(t)).await;
    }
    let before = runner.counts["activity.days"].keys;
    // The bridge touches neither the winning wake nor the distant open day.
    w.moved(Act::Restore, vec![middle.id]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(runner.counts["activity.days"].keys - before, 3);
    for t in [10, 20, 110] {
        compare_full(&mut runner, &ActivityDays, &key(t)).await;
    }
    let stored = compare_full(&mut runner, &ActivityDays, &key(30)).await;
    assert_eq!(
        stored[0].origin,
        Origin::Derived {
            parents: vec![first.id, middle.id, last.id, far.id]
        }
    );
    // A preceding day must include every member of the next group too.
    let earlier = sleep(-20, -10);
    w.admit(vec![earlier.clone()]).await;
    runner.catch_up().await.unwrap();
    let stored = compare_full(&mut runner, &ActivityDays, &key(-10)).await;
    assert_eq!(stored[0].payload["ended_at"], json!(at(30)));
    assert_eq!(
        stored[0].origin,
        Origin::Derived {
            parents: vec![earlier.id, first.id, middle.id, last.id]
        }
    );
    runner.end_runs().await.unwrap();
}
