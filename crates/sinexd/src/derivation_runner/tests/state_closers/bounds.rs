//! The bounded reader must reproduce the complete fold with only the records
//! of runs opened on the requested day.
use super::*;
use sinex_derivations::state_interval::StateIntervals;

fn key(state: &str, env: &Env) -> Value {
    json!({"state":state,"day":env.time_settings.day(at(0)).unwrap().to_string()})
}
fn environment() -> Env {
    Env::at(at(1), TimeSettings::new("Europe/Warsaw", 4, 0).unwrap())
}
fn observation(scope: &str, window: &str, seconds: i64, order: i64, source: &str) -> Event {
    let mut event = focus(window, seconds.max(0));
    event.ts_orig = sinex_model::TsOrig::known(at(seconds), sinex_model::TimeQuality::Captured);
    event.payload["received_at"] = json!(at(seconds));
    event.source = source.into();
    event.reading_order = ReadingOrder(order);
    event.payload["scope"] = json!(scope);
    event.record_hash = *blake3::hash(event.payload.to_string().as_bytes()).as_bytes();
    event
}
type IntervalContents = (String, Value, Vec<sinex_model::EventId>, [u8; 32]);
fn contents(computed: &Computed) -> Vec<IntervalContents> {
    let mut result = computed
        .outputs
        .iter()
        .map(|event| {
            let Origin::Derived { parents } = &event.origin else {
                panic!("derived interval")
            };
            (
                event.payload["interval_id"].as_str().unwrap().to_owned(),
                event.payload.clone(),
                parents.clone(),
                event.record_hash,
            )
        })
        .collect::<Vec<_>>();
    result.sort_by(|a, b| a.0.cmp(&b.0));
    result
}
async fn compare_full(conn: &mut PgConnection, state: &str) -> Computed {
    compare_day(conn, state, 0).await
}
async fn compare_day(conn: &mut PgConnection, state: &str, day: i64) -> Computed {
    let mut env = environment();
    env.now = at((day + 1) * 86400);
    let key =
        json!({"state":state,"day":env.time_settings.day(at(day * 86400)).unwrap().to_string()});
    let query = AnyKeyed::inputs(&StateIntervals, &key, &env).unwrap();
    let bounded = sinex_store::derivations::read_window(conn, &query)
        .await
        .unwrap()
        .inputs;
    let full = InputQuery::new(
        query.kinds,
        InputRange::All {
            unknown_times: true,
        },
    );
    let full = sinex_store::derivations::read_window(conn, &full)
        .await
        .unwrap()
        .inputs;
    let expected = AnyKeyed::compute(
        &StateIntervals,
        &key,
        &full.into_iter().map(|r| r.event).collect::<Vec<_>>(),
        &env,
    );
    let actual = AnyKeyed::compute(
        &StateIntervals,
        &key,
        &bounded.into_iter().map(|r| r.event).collect::<Vec<_>>(),
        &env,
    );
    assert_eq!(
        contents(&actual),
        contents(&expected),
        "payloads, start identities and parents"
    );
    assert_eq!(actual.wait, expected.wait);
    actual
}
fn interval<'a>(computed: &'a Computed, subject: &str) -> &'a Event {
    computed
        .outputs
        .iter()
        .find(|event| event.payload["subject_id"] == subject)
        .unwrap()
}
fn has_parent(event: &Event, id: sinex_model::EventId) -> bool {
    let Origin::Derived { parents } = &event.origin else {
        return false;
    };
    parents.contains(&id)
}

#[devkit::test]
async fn focus_bounds_keep_recorded_ties_cross_source_scope_and_literal_fallback(
    db: devkit::pg::TestDatabase,
) {
    let w = World::with_keys(db, state_keys()).await;
    let a = observation("order", "order-a", 17 * 3600, 20, "fixture.order");
    let b = observation("order", "order-b", 17 * 3600, 10, "fixture.order");
    w.admit(vec![a.clone()]).await;
    w.admit(vec![b]).await;
    let mut refresh = observation("order", "order-a", 19 * 3600, 30, "fixture.order");
    refresh.payload["title"] = json!("later label");
    refresh.record_hash = *blake3::hash(refresh.payload.to_string().as_bytes()).as_bytes();
    let closer = observation("order", "order-b", 3 * 86400, 40, "fixture.order");
    let stable_a = observation("stable", "stable-a", 100, 1, "z-source");
    let stable_b = observation("stable", "stable-b", 100, 1, "a-source");
    w.admit(vec![stable_a.clone()]).await;
    w.admit(vec![stable_b]).await;
    let stable_refresh = observation("stable", "stable-a", 19 * 3600, 2, "a-source");
    let stable_close = observation("stable", "stable-b", 3 * 86400, 3, "z-source");
    let prefix = observation("prefix", "class:app", 200, 1, "fixture.prefix");
    let prefix_id = prefix.id;
    let mut prefix_refresh = observation("prefix", "", 19 * 3600, 2, "fixture.prefix");
    prefix_refresh.payload["window"] = Value::Null;
    prefix_refresh.payload["class"] = json!("app");
    prefix_refresh.record_hash =
        *blake3::hash(prefix_refresh.payload.to_string().as_bytes()).as_bytes();
    let prefix_close = observation("prefix", "other", 3 * 86400, 3, "fixture.prefix");
    w.admit(vec![
        refresh.clone(),
        closer.clone(),
        stable_refresh,
        stable_close.clone(),
        prefix,
        prefix_refresh.clone(),
        prefix_close.clone(),
    ])
    .await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let actual = compare_full(&mut conn, "desktop.focus").await;
    for (subject, start, closing, refreshed) in [
        ("order-a", a.id, closer.id, refresh.id),
        ("stable-a", stable_a.id, stable_close.id, stable_a.id),
        ("class:app", prefix_id, prefix_close.id, prefix_refresh.id),
    ] {
        let output = interval(&actual, subject);
        assert_eq!(output.payload["ended_at"], json!(at(3 * 86400)));
        assert!(has_parent(output, start));
        assert!(has_parent(output, closing));
        assert!(has_parent(output, refreshed));
    }
    assert!(
        !actual
            .outputs
            .iter()
            .any(|event| event.payload["subject_id"] == "order-b")
    );
}

/// Neutral older-format rows exercise preserved shapes that current typed sources no
/// longer emit. They are inserted, never patched through the immutable guard.
async fn older_format_row(
    conn: &mut PgConnection,
    template: &Event,
    seconds: Option<i64>,
    order: i64,
    payload: Value,
    source: &str,
    key: Option<&str>,
) -> sinex_model::EventId {
    let id = sinex_model::EventId::new();
    let hash = blake3::hash(payload.to_string().as_bytes());
    sqlx::query("INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,output_index,ts_orig,ts_quality,commit_seq,payload,equivalence_key,reading_order,record_hash,kind_version,validation,class,record_state)
        SELECT $1,e.event_type,$2,e.run_id,$3,0,e.output_index,$4,CASE WHEN $4::timestamptz IS NULL THEN 'unknown' ELSE 'captured' END,e.commit_seq+$5,$6,$7,$5,$8,e.kind_version,e.validation,e.class,e.record_state FROM core.events e WHERE e.id=$9")
        .bind(id.0).bind(source).bind(MaterialId::new().0).bind(seconds.map(|s| at(s).0)).bind(order).bind(&payload).bind(key)
        .bind(hash.as_bytes().as_slice()).bind(template.id.0).execute(conn).await.unwrap();
    id
}

fn older_focus_tie(scope: &str, seconds: i64) -> [Event; 2] {
    let material = MaterialId::new();
    let mut pair = [("a", "h"), ("b", "j")].map(|(window, host)| {
        let mut event = desktop(scope, window, seconds, Some(host));
        event.payload["native_id"] = json!("shared");
        event.record_hash = *blake3::hash(event.payload.to_string().as_bytes()).as_bytes();
        event
    });
    pair.sort_by_key(|event| event.record_hash);
    // Physical order opposes the order of the source fingerprints.
    for (event, offset) in pair.iter_mut().zip([256, 0]) {
        event.origin = Origin::Record {
            location: RecordLocation {
                material,
                record_offset: offset,
            },
            output_index: 0,
        };
    }
    pair
}

async fn admit_focus_tie(w: &World, pair: &[Event; 2], reverse: bool) {
    let mut offered = pair.clone();
    if reverse {
        offered.reverse();
    }
    w.admit(Vec::from(offered)).await;
}

#[devkit::test]
async fn older_focus_tie_keeps_the_distant_closer_in_both_insert_orders(
    db: devkit::pg::TestDatabase,
) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(75 * DAY));
    for (day, reverse) in [(0, false), (40, true)] {
        let start = day * DAY;
        let scope = format!("forward-{day}");
        let pair = older_focus_tie(&scope, start);
        admit_focus_tie(&w, &pair, reverse).await;
        let winner = &pair[1];
        let subject = winner.payload["window"].as_str().unwrap();
        let mut refresh = desktop(
            &scope,
            subject,
            start + 2 * DAY,
            winner.payload["host"].as_str(),
        );
        refresh.payload["title"] = json!("refreshed");
        refresh.record_hash = *blake3::hash(refresh.payload.to_string().as_bytes()).as_bytes();
        let close = desktop(&scope, "close", start + 30 * DAY, None);
        w.admit(vec![refresh.clone(), close.clone()]).await;

        let env = runner.env();
        let target =
            json!({"state":"desktop.focus","day":env.time_settings.day(at(start)).unwrap()});
        let query = AnyKeyed::inputs(&StateIntervals, &target, &env).unwrap();
        let selected = derivations::read_window(&mut conn, &query)
            .await
            .unwrap()
            .inputs;
        assert_eq!(
            selected.iter().map(|r| r.event.id).collect::<Vec<_>>(),
            [winner.id, refresh.id, close.id],
            "reverse={reverse}"
        );
        compare_day(&mut conn, "desktop.focus", day).await;
        runner.catch_up().await.unwrap();
        let stored = derivations::outputs(&mut conn, "state.intervals", &target)
            .await
            .unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(
            stored[0].origin,
            Origin::Derived {
                parents: vec![winner.id, refresh.id, close.id]
            }
        );
        let value = stored[0].payload_as::<StateInterval>().unwrap();
        assert_eq!(value.started_at_evidence.unwrap().parent, winner.id);
        assert_eq!(value.ended_at, close.ts_orig.at);
        assert_eq!(value.ended_at_evidence.unwrap().parent, close.id);
    }
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn older_focus_tie_routes_the_prior_suspend_in_both_insert_orders(
    db: devkit::pg::TestDatabase,
) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(15 * DAY));
    for (day, reverse) in [(0, false), (10, true)] {
        let start = day * DAY;
        let scope = format!("prior-{day}");
        let pair = older_focus_tie(&scope, start);
        admit_focus_tie(&w, &pair, reverse).await;
        let winner = &pair[1];
        let host = winner.payload["host"].as_str().unwrap();
        let stop = suspend(start + DAY, host);
        let renew = desktop(
            &scope,
            winner.payload["window"].as_str().unwrap(),
            start + 2 * DAY,
            Some(host),
        );
        let close = desktop(&scope, "close", start + 3 * DAY, None);
        w.admit(vec![stop.clone(), renew.clone(), close.clone()])
            .await;

        let env = runner.env();
        let target = json!({"state":"desktop.focus","day":env.time_settings.day(at(start + 2 * DAY)).unwrap()});
        let query = AnyKeyed::inputs(&StateIntervals, &target, &env).unwrap();
        let selected = derivations::read_window(&mut conn, &query)
            .await
            .unwrap()
            .inputs;
        assert_eq!(
            selected.iter().map(|r| r.event.id).collect::<Vec<_>>(),
            [renew.id, close.id],
            "reverse={reverse}"
        );
        compare_day(&mut conn, "desktop.focus", day + 2).await;
        runner.catch_up().await.unwrap();
        let stored = derivations::outputs(&mut conn, "state.intervals", &target)
            .await
            .unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(
            stored[0].origin,
            Origin::Derived {
                parents: vec![renew.id, close.id]
            }
        );
        let value = stored[0].payload_as::<StateInterval>().unwrap();
        assert_eq!(value.started_at_evidence.unwrap().parent, renew.id);
        assert_eq!(value.ended_at_evidence.unwrap().parent, close.id);
    }
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn distinct_presence_keys_at_one_location_keep_both_intervals(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, state_keys()).await;
    let first = presence_span(0, 30, "afk");
    let mut second = presence_span(1, 31, "afk");
    second.origin = first.origin.clone();
    w.admit(vec![first.clone(), second.clone()]).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(60));
    runner.catch_up().await.unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let target = key("desktop.activitywatch.afk", &runner.env());
    let stored = derivations::outputs(&mut conn, "state.intervals", &target)
        .await
        .unwrap();
    assert_eq!(stored.len(), 2);
    assert_ne!(
        stored[0].payload["interval_id"],
        stored[1].payload["interval_id"]
    );
    for span in [first, second] {
        let event = stored
            .iter()
            .find(|event| has_parent(event, span.id))
            .unwrap();
        assert_eq!(
            event.origin,
            Origin::Derived {
                parents: vec![span.id]
            }
        );
        let value = event.payload_as::<StateInterval>().unwrap();
        assert_eq!(value.started_at_evidence.unwrap().parent, span.id);
        assert_eq!(value.ended_at_evidence.unwrap().parent, span.id);
    }
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn scalar_bounds_keep_older_keys_unknown_times_and_afk(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, state_keys()).await;
    let template = focus("template", 0);
    w.admit(vec![template.clone()]).await;
    let workspace = Event::build(
        &sinex_model::event_types::desktop::WorkspaceSwitched {
            scope: Some("template-workspace".into()),
            host: None,
            received_at: at(0),
            workspace_id: Some(0),
            workspace_name: None,
        },
        "fixture.workspace",
        location(0),
        ReadingOrder(0),
        [1; 32],
        Class::Open,
    )
    .unwrap();
    w.admit(vec![workspace.clone()]).await;
    let stop_template = Event::build(
        &sinex_model::event_types::desktop::PresenceSpan {
            scope: None,
            host: None,
            database_generation: "fixture-generation".into(),
            bucket: "template".into(),
            row: 1,
            started_at: at(0),
            ended_at: at(1),
            status: Some("afk".into()),
        },
        "fixture.afk",
        location(0),
        ReadingOrder(0),
        [2; 32],
        Class::Open,
    )
    .unwrap();
    w.admit(vec![stop_template.clone()]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let base = json!({"window":"bucket-a","class":"app","title":"first","scope":false,"bucket":"older-bucket","received_at":at(0)});
    let opened = older_format_row(
        &mut conn,
        &template,
        Some(0),
        10,
        base.clone(),
        "fixture.bucket",
        None,
    )
    .await;
    let mut stopped = json!({"bucket":"older-bucket","scope":42,"status":"afk","started_at":at(2*86400),"ended_at":at(2*86400+1),"row":2});
    let afk = older_format_row(
        &mut conn,
        &stop_template,
        Some(2 * 86400),
        20,
        stopped.clone(),
        "other-source",
        None,
    )
    .await;
    // Arrays do not satisfy the interruption predicate.
    stopped["status"] = json!(["afk"]);
    older_format_row(
        &mut conn,
        &stop_template,
        Some(19 * 3600),
        15,
        stopped,
        "other-source",
        None,
    )
    .await;
    let mut unknown = base.clone();
    unknown["window"] = json!("unknown-clock");
    older_format_row(
        &mut conn,
        &template,
        None,
        12,
        unknown,
        "fixture.bucket",
        None,
    )
    .await;
    let identified = json!({"native_id":"captured","window":"identified-a","class":"app","title":"first","received_at":at(0)});
    older_format_row(
        &mut conn,
        &template,
        Some(0),
        30,
        identified.clone(),
        "fixture.identified",
        None,
    )
    .await;
    let mut next = identified;
    next["window"] = json!("identified-b");
    older_format_row(
        &mut conn,
        &template,
        Some(3 * 86400),
        40,
        next,
        "fixture.identified",
        None,
    )
    .await;
    let empty = json!({"scope":"","bucket":"first","window":"empty-a","class":"app","title":"first","received_at":at(0)});
    older_format_row(
        &mut conn,
        &template,
        Some(0),
        41,
        empty.clone(),
        "fixture.empty",
        None,
    )
    .await;
    let mut empty_close = empty;
    empty_close["bucket"] = json!("second");
    empty_close["window"] = json!("empty-b");
    let empty_close = older_format_row(
        &mut conn,
        &template,
        Some(2 * 86400),
        42,
        empty_close,
        "other-source",
        None,
    )
    .await;
    let unknown = json!({"scope":"unknown-subject","window":null,"class":null,"title":"unknown","received_at":at(0)});
    older_format_row(
        &mut conn,
        &template,
        Some(0),
        43,
        unknown.clone(),
        "fixture.unknown",
        None,
    )
    .await;
    let unknown_close = older_format_row(
        &mut conn,
        &template,
        Some(19 * 3600),
        44,
        unknown,
        "fixture.unknown",
        None,
    )
    .await;
    let one =
        json!({"scope":"scalar","workspace_id":1,"workspace_name":"first","received_at":at(0)});
    older_format_row(
        &mut conn,
        &workspace,
        Some(0),
        50,
        one.clone(),
        "fixture.workspace",
        None,
    )
    .await;
    let mut same = one.clone();
    same["workspace_id"] = json!("1");
    same["workspace_name"] = json!("refreshed");
    let scalar_refresh = older_format_row(
        &mut conn,
        &workspace,
        Some(19 * 3600),
        60,
        same,
        "fixture.workspace",
        None,
    )
    .await;
    let mut two = one;
    two["workspace_id"] = json!(2);
    let scalar_close = older_format_row(
        &mut conn,
        &workspace,
        Some(3 * 86400),
        70,
        two,
        "fixture.workspace",
        None,
    )
    .await;
    let complex = json!({"scope":"complex","workspace_id":[1,{"aa":true}],"workspace_name":"first","received_at":at(0)});
    older_format_row(
        &mut conn,
        &workspace,
        Some(0),
        80,
        complex.clone(),
        "fixture.workspace",
        None,
    )
    .await;
    let mut literal = complex.clone();
    literal["workspace_id"] = Value::Null;
    literal["workspace_name"] = json!("[1,{\"aa\":true}]");
    let complex_refresh = older_format_row(
        &mut conn,
        &workspace,
        Some(19 * 3600),
        90,
        literal,
        "fixture.workspace",
        None,
    )
    .await;
    let mut changed = complex;
    changed["workspace_id"] = json!(3);
    let complex_close = older_format_row(
        &mut conn,
        &workspace,
        Some(3 * 86400),
        100,
        changed,
        "fixture.workspace",
        None,
    )
    .await;
    let focus = compare_full(&mut conn, "desktop.focus").await;
    let bucket = interval(&focus, "bucket-a");
    assert_eq!(bucket.payload["ended_at"], json!(at(2 * 86400)));
    assert!(has_parent(bucket, opened) && has_parent(bucket, afk));
    // Records that name no scope open no interval, whatever else they share.
    assert!(focus.outputs.iter().all(|event| {
        !["identified-a", "identified-b"]
            .contains(&event.payload["subject_id"].as_str().unwrap_or_default())
    }));
    assert!(has_parent(interval(&focus, "empty-a"), empty_close));
    let unknown = focus
        .outputs
        .iter()
        .find(|event| event.payload["attributes"]["scope"] == "unknown-subject")
        .unwrap();
    assert_eq!(unknown.payload["ended_at"], json!(at(19 * 3600)));
    assert!(has_parent(unknown, unknown_close));
    let spaces = compare_full(&mut conn, "desktop.workspace").await;
    let scalar = interval(&spaces, "workspace:1");
    assert_eq!(scalar.payload["ended_at"], json!(at(3 * 86400)));
    assert!(has_parent(scalar, scalar_refresh) && has_parent(scalar, scalar_close));
    let complex = interval(&spaces, "workspace:[1,{\"aa\":true}]");
    assert_eq!(complex.payload["ended_at"], json!(at(3 * 86400)));
    assert!(has_parent(complex, complex_refresh) && has_parent(complex, complex_close));
}

/// A fold that omits a key's prior observation at the current derivation version.
/// Its closed historical output is left for an explicit key recomputation.
struct MissingPrior;
impl Keyed for MissingPrior {
    type Key = <StateIntervals as Keyed>::Key;
    const NAME: &'static str = "state.intervals";
    const VERSION: u32 = <StateIntervals as Keyed>::VERSION;
    const USES_TIME_SETTINGS: bool = true;
    const INPUTS: &'static [&'static str] = <StateIntervals as Keyed>::INPUTS;
    const OUTPUTS: &'static [&'static str] = <StateIntervals as Keyed>::OUTPUTS;
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Self::Key> {
        Keyed::keys_for(&StateIntervals, input, env)
    }
    fn inputs(&self, selected: &Self::Key, env: &Env) -> Option<InputQuery> {
        let mut query = Keyed::inputs(&StateIntervals, selected, env)?;
        if serde_json::to_value(selected).unwrap() == key("desktop.focus", env) {
            query.range = InputRange::Window {
                start: env
                    .time_settings
                    .day_start(env.time_settings.day(at(0)).ok()?)
                    .ok()?,
                end: Timestamp::from_unix_ns(at(19 * 3600).unix_ns() + 1_000).ok()?,
            };
        }
        Some(query)
    }
    fn compute(&self, selected: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        Keyed::compute(&StateIntervals, selected, inputs, env)
    }
    fn key_state(&self, selected: &Self::Key, env: &Env) -> KeyState {
        Keyed::key_state(&StateIntervals, selected, env)
    }
}

#[devkit::test]
async fn explicit_key_recompute_preserves_history_and_other_keys(db: devkit::pg::TestDatabase) {
    use sinex_model::batch::DerivedScope;
    let w = World::with_keys(db, vec![Box::new(MissingPrior)]).await;
    let prior = observation("history", "same", -7 * 3600, 1, "fixture.history");
    let current = observation("history", "same", 0, 2, "fixture.history");
    let closing = observation("history", "other", 19 * 3600, 3, "fixture.history");
    w.admit(vec![prior.clone(), current.clone(), closing.clone()])
        .await;
    let mut old = w.driver_with(vec![Box::new(MissingPrior)], vec![]).await;
    old.clock = Some(at(4 * 86400));
    old.catch_up().await.unwrap();
    old.end_runs().await.unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let target = key("desktop.focus", &environment());
    let wrong = sinex_store::derivations::outputs(&mut conn, "state.intervals", &target)
        .await
        .unwrap();
    assert_eq!(wrong.len(), 1);
    assert_eq!(wrong[0].payload["ended_at"], json!(at(19 * 3600)));
    let untouched: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT event_id FROM derivation.outputs WHERE derivation='state.intervals' AND key<>$1 ORDER BY event_id")
        .bind(&target).fetch_all(&mut conn).await.unwrap();
    let mut corrected = w.driver_with(state_keys(), vec![]).await;
    corrected.clock = Some(at(4 * 86400));
    corrected.catch_up().await.unwrap();
    assert_eq!(
        sinex_store::derivations::outputs(&mut conn, "state.intervals", &target)
            .await
            .unwrap()[0]
            .id,
        wrong[0].id,
        "startup does not silently archive or repair closed historical keys"
    );
    w.handle
        .submit(
            Priority::Derived,
            Batch {
                run: corrected.run_of("state.intervals").unwrap(),
                kind: BatchKind::Derived {
                    derivation: "state.intervals".into(),
                    scope: DerivedScope::Recompute {
                        keys: vec![target.clone()],
                        settles: None,
                    },
                },
                records: vec![],
                archive: vec![],
            },
        )
        .await
        .unwrap();
    corrected.catch_up().await.unwrap();
    assert!(
        sinex_store::derivations::outputs(&mut conn, "state.intervals", &target)
            .await
            .unwrap()
            .is_empty()
    );
    let after: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT event_id FROM derivation.outputs WHERE derivation='state.intervals' AND key<>$1 ORDER BY event_id")
        .bind(&target).fetch_all(&mut conn).await.unwrap();
    assert_eq!(after, untouched);
    let archived: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM audit.archived WHERE event_id=$1)")
            .bind(wrong[0].id.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(archived);
    let kept_payload: Value = sqlx::query_scalar("SELECT payload FROM core.events WHERE id=$1")
        .bind(wrong[0].id.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(kept_payload, wrong[0].payload);
    for input in [prior, current, closing] {
        let live: bool =
            sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM audit.archived WHERE event_id=$1)")
                .bind(input.id.0)
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert!(live);
    }
    assert_eq!(<StateIntervals as Keyed>::VERSION, 8);
    corrected.end_runs().await.unwrap();
}

#[devkit::test]
async fn bounded_days_match_full_history_after_late_correction_archive_and_restore(
    db: devkit::pg::TestDatabase,
) {
    let w = World::with_keys(db, state_keys()).await;
    let mut inputs = vec![observation("week", "a", 0, 0, "fixture.week")];
    for day in 1..10 {
        let mut refresh = observation("week", "a", day * 86400, day, "fixture.week");
        refresh.payload["title"] = json!(format!("label-{day}"));
        refresh.record_hash = *blake3::hash(refresh.payload.to_string().as_bytes()).as_bytes();
        inputs.push(refresh);
    }
    inputs.push(observation("week", "b", 10 * 86400, 10, "fixture.week"));
    let start = inputs[0].id;
    let refreshed = inputs[9].id;
    w.admit(inputs).await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(13 * 86400));
    runner.catch_up().await.unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    for day in 0..12 {
        compare_day(&mut conn, "desktop.focus", day).await;
    }
    let original = compare_day(&mut conn, "desktop.focus", 0).await;
    let original = interval(&original, "a");
    assert!(has_parent(original, start));
    assert!(has_parent(original, refreshed));
    assert_eq!(original.payload["attributes"]["title"], json!("label-9"));
    let late = observation("week", "late", 4 * 86400 + 3600, 20, "fixture.week");
    let late_id = late.id;
    w.admit(vec![late]).await;
    runner.catch_up().await.unwrap();
    for day in 0..12 {
        compare_day(&mut conn, "desktop.focus", day).await;
    }
    let corrected = compare_day(&mut conn, "desktop.focus", 0).await;
    assert_eq!(
        interval(&corrected, "a").payload["ended_at"],
        json!(at(4 * 86400 + 3600))
    );
    assert!(has_parent(interval(&corrected, "a"), start));
    assert!(has_parent(interval(&corrected, "a"), late_id));
    let reopened = compare_day(&mut conn, "desktop.focus", 5).await;
    let reopened = interval(&reopened, "a")
        .payload_as::<StateInterval>()
        .unwrap();
    assert!(w.live::<StateInterval>().await.contains(&reopened));
    for act in [Act::Archive, Act::Restore] {
        assert!(matches!(
            w.lifecycle(act, vec![late_id]).await,
            crate::lifecycle::Answer::Done(_)
        ));
        runner.catch_up().await.unwrap();
        for day in 0..12 {
            compare_day(&mut conn, "desktop.focus", day).await;
        }
        assert_eq!(
            w.live::<StateInterval>().await.contains(&reopened),
            matches!(act, Act::Restore)
        );
    }
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn late_interruptions_reopen_the_next_observed_day(db: devkit::pg::TestDatabase) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let open = focus("same", 0);
    let refresh = focus("same", 8 * DAY);
    let closing = focus("different", 9 * DAY);
    w.admit(vec![
        open.clone(),
        observation("elsewhere", "other", 2 * DAY, 0, "fixture.other"),
        refresh.clone(),
        closing.clone(),
    ])
    .await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(10 * DAY));
    runner.catch_up().await.unwrap();
    let original = w.live::<StateInterval>().await;
    assert_eq!(original[0].ended_at, Some(at(9 * DAY)));
    let late = presence_span(DAY, DAY + 30, "afk");
    w.admit(vec![late.clone()]).await;
    runner.catch_up().await.unwrap();
    let split = w.live::<StateInterval>().await;
    assert_eq!(split[0].ended_at, Some(at(DAY)));
    let renewed = split.iter().find(|r| r.started_at == at(8 * DAY)).unwrap();
    assert_eq!(
        renewed.started_at_evidence.as_ref().unwrap().parent,
        refresh.id
    );
    assert_eq!(
        renewed.ended_at_evidence.as_ref().unwrap().parent,
        closing.id
    );
    w.moved(Act::Archive, vec![late.id]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<StateInterval>().await, original);
    w.moved(Act::Restore, vec![late.id]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<StateInterval>().await, split);
    runner.end_runs().await.unwrap();
}

/// Pause after reading a newly extended interval. The old end has gone,
/// and the new end is not visible to admission yet.
#[devkit::test]
async fn a_late_transition_during_recomputation_meets_the_new_bounds(db: devkit::pg::TestDatabase) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let old = focus("old", DAY);
    w.admit(vec![focus("first", 0), old.clone(), focus("last", 4 * DAY)])
        .await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(6 * DAY));
    runner.catch_up().await.unwrap();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let compressed: i64 =
        sqlx::query_scalar("SELECT count(compress_chunk(c)) FROM show_chunks('core.events') AS c")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(compressed > 0);
    const MARK: &str = "SELECT last_dirty_seq FROM derivation.dirty
                        WHERE derivation='state.intervals' AND key=$1";
    let late = focus("middle", 2 * DAY);
    for (remove, restore) in [(old.id, false), (late.id, true)] {
        w.moved(Act::Archive, vec![remove]).await;

        let env = runner.env();
        let target = key("desktop.focus", &env);
        let seq = sqlx::query_scalar(MARK)
            .bind(&target)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        let mut counts = Counts::default();
        let mut snapshot = conn.begin().await.unwrap();
        sinex_store::query::read_one_snapshot(&mut snapshot)
            .await
            .unwrap();
        let segment = compute_segment(
            &mut snapshot,
            &StateIntervals,
            &mut counts,
            &[(target.clone(), seq)],
            &[0],
            &env,
        )
        .await
        .unwrap();
        snapshot.commit().await.unwrap();
        let RecordOutcome::Events { events, .. } = &segment.records[0] else {
            panic!()
        };
        assert_eq!(events[0].payload["ended_at"], json!(at(4 * DAY)));

        // A restore has an old event position and a new visibility position.
        if restore {
            w.moved(Act::Restore, vec![late.id]).await;
        } else {
            w.admit(vec![late.clone()]).await;
        }
        KeyComputation {
            read: &mut conn,
            writer: &w.handle,
            derivation: &StateIntervals,
            time_settings: env.time_settings,
            run: runner.run_of("state.intervals").unwrap(),
            counts: &mut counts,
        }
        .submit(segment, OUTPUTS_PER_BATCH, OUTPUT_BYTES_PER_BATCH)
        .await
        .unwrap();
        let retained: i64 = sqlx::query_scalar(MARK)
            .bind(&target)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert!(retained > seq);
        runner.catch_up().await.unwrap();
        let live = w.live::<StateInterval>().await;
        assert_eq!(live[0].ended_at, Some(at(2 * DAY)));
        assert_eq!(live[0].ended_at_evidence.as_ref().unwrap().parent, late.id);
        for day in 0..=4 {
            let mut day_key = target.clone();
            day_key["day"] = json!(runner.time_settings.day(at(day * DAY)).unwrap());
            let expected = compare_day(&mut conn, "desktop.focus", day).await;
            let stored = derivations::outputs(&mut conn, "state.intervals", &day_key)
                .await
                .unwrap();
            assert_eq!(stored.len(), expected.outputs.len());
            for (actual, expected) in stored.iter().zip(expected.outputs) {
                assert_eq!(actual.payload, expected.payload);
                assert_eq!(actual.origin, expected.origin);
            }
        }
    }
    runner.end_runs().await.unwrap();
}

fn desktop(scope: &str, window: &str, seconds: i64, host: Option<&str>) -> Event {
    let mut event = observation(scope, window, seconds, seconds, "fixture.desktop");
    event.payload["host"] = json!(host);
    event.record_hash = *blake3::hash(event.payload.to_string().as_bytes()).as_bytes();
    event
}

fn suspend(seconds: i64, host: &str) -> Event {
    let cursor = format!("sleep-{seconds}-{host}");
    Event::build(
        &sinex_model::event_types::system::SleepStarted {
            host: Some(host.into()),
            boot_id: None,
            cursor: cursor.clone(),
            logged_at: Some(at(seconds)),
            state: Some("suspend".into()),
        },
        "fixture.sleep",
        location(0),
        ReadingOrder(seconds),
        *blake3::hash(cursor.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

#[devkit::test]
async fn repeated_focus_keeps_every_changed_title_and_only_reopens_its_scope(
    db: devkit::pg::TestDatabase,
) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let mut rows = vec![desktop("long", "other", 0, None)];
    let mut parents = Vec::new();
    for n in 0..1024 {
        let mut event = desktop("seat", "term", 18 * 3600 + n - 512, Some("box"));
        // Include genuine changes that differ by just one animation glyph.
        event.payload["title"] = json!(["⠋ build", "⠙ build", "*draft", "draft"][n as usize / 256]);
        event.record_hash = *blake3::hash(event.payload.to_string().as_bytes()).as_bytes();
        if n % 256 == 0 {
            parents.push(event.id);
        }
        rows.push(event);
    }
    let closer = desktop("seat", "next", 2 * DAY, Some("box"));
    parents.push(closer.id);
    rows.push(closer.clone());
    rows.push(desktop("long", "last", 5 * DAY, None));
    w.admit(rows).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(6 * DAY));
    runner.catch_up().await.unwrap();
    let target = key("desktop.focus", &runner.env());
    let query = AnyKeyed::inputs(&StateIntervals, &target, &runner.env()).unwrap();
    let selected = derivations::read_window(&mut conn, &query).await.unwrap();
    assert_eq!(selected.inputs.len(), 7);
    let compared = compare_full(&mut conn, "desktop.focus").await;
    assert_eq!(
        interval(&compared, "term").origin,
        Origin::Derived { parents }
    );
    // The later closer of another scope must not widen the first one's reads.
    w.admit(vec![desktop("seat", "later", 3 * DAY, None)]).await;
    let dirty =
        "SELECT EXISTS(SELECT FROM derivation.dirty WHERE derivation='state.intervals' AND key=$1)";
    assert!(
        !sqlx::query_scalar::<_, bool>(dirty)
            .bind(&target)
            .fetch_one(&mut conn)
            .await
            .unwrap()
    );
    runner.catch_up().await.unwrap();
    for (act, end) in [(Act::Archive, 3 * DAY), (Act::Restore, 2 * DAY)] {
        w.moved(act, vec![closer.id]).await;
        assert!(
            sqlx::query_scalar::<_, bool>(dirty)
                .bind(&target)
                .fetch_one(&mut conn)
                .await
                .unwrap()
        );
        runner.catch_up().await.unwrap();
        let oracle = compare_full(&mut conn, "desktop.focus").await;
        let expected = interval(&oracle, "term");
        assert_eq!(expected.payload["ended_at"], json!(at(end)));
        let outputs = derivations::outputs(&mut conn, "state.intervals", &target)
            .await
            .unwrap();
        assert!(
            outputs
                .iter()
                .any(|e| e.origin == expected.origin && e.payload == expected.payload)
        );
    }
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn a_later_host_beyond_the_closer_cannot_change_focus(db: devkit::pg::TestDatabase) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let a = desktop("s", "a", 0, None);
    let stop = suspend(DAY, "h");
    let b = desktop("s", "b", 2 * DAY, None);
    let c = desktop("s", "c", 3 * DAY, Some("h"));
    let x = desktop("x", "x", 1, None);
    let y = desktop("x", "y", 4 * DAY, None);
    w.admit(vec![a.clone(), stop.clone(), b.clone(), c.clone()])
        .await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(5 * DAY));
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let target = key("desktop.focus", &runner.env());
    let query = AnyKeyed::inputs(&StateIntervals, &target, &runner.env()).unwrap();
    for wide in [false, true] {
        if wide {
            w.admit(vec![x.clone(), y.clone()]).await;
        }
        let selected = derivations::read_window(&mut conn, &query)
            .await
            .unwrap()
            .inputs;
        let expected = if wide {
            vec![a.id, x.id, b.id, y.id]
        } else {
            vec![a.id, b.id]
        };
        assert_eq!(
            selected.iter().map(|r| r.event.id).collect::<Vec<_>>(),
            expected
        );
        compare_full(&mut conn, "desktop.focus").await;
        runner.catch_up().await.unwrap();
        let stored = derivations::outputs(&mut conn, "state.intervals", &target)
            .await
            .unwrap();
        let output = stored
            .iter()
            .find(|e| e.payload["subject_id"] == "a")
            .unwrap();
        let interval = output.payload_as::<StateInterval>().unwrap();
        assert_eq!(interval.ended_at, Some(at(2 * DAY)), "wide={wide}");
        assert_eq!(interval.ended_at_evidence.unwrap().parent, b.id);
        assert_eq!(
            output.origin,
            Origin::Derived {
                parents: vec![a.id, b.id]
            }
        );
    }
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn host_refresh_changes_only_subsequent_suspends_and_the_next_opening(
    db: devkit::pg::TestDatabase,
) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let a = desktop("s", "a", 0, None);
    let before = suspend(DAY, "h");
    let refresh = desktop("s", "a", 2 * DAY, Some("h"));
    let after = suspend(3 * DAY, "h");
    let renewed = desktop("s", "a", 4 * DAY, None);
    let b = desktop("s", "b", 5 * DAY, None);
    w.admit(vec![
        a.clone(),
        before.clone(),
        after.clone(),
        renewed.clone(),
        b.clone(),
    ])
    .await;
    let mut runner = w.driver_with(state_keys(), vec![]).await;
    runner.clock = Some(at(6 * DAY));
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let env = runner.env();
    let day_key = |day: i64| json!({"state":"desktop.focus","day":env.time_settings.day(at(day * DAY)).unwrap().to_string()});
    for step in 0..4 {
        match step {
            0 => (),
            1 => w.admit(vec![refresh.clone()]).await,
            2 => w.moved(Act::Archive, vec![refresh.id]).await,
            _ => w.moved(Act::Restore, vec![refresh.id]).await,
        }
        let split = step % 2 == 1;
        runner.catch_up().await.unwrap();
        for day in [0, 2, 4] {
            let query = AnyKeyed::inputs(&StateIntervals, &day_key(day), &env).unwrap();
            let selected = derivations::read_window(&mut conn, &query)
                .await
                .unwrap()
                .inputs;
            let expected = match (day, split) {
                (0, true) => vec![a.id, refresh.id, after.id],
                // Without the intervening host change, renewed repeats the
                // opening exactly. It is still an opening when split.
                (0, false) => vec![a.id, b.id],
                (4, true) => vec![renewed.id, b.id],
                (2, _) | (4, false) => vec![],
                _ => unreachable!(),
            };
            assert_eq!(
                selected.iter().map(|r| r.event.id).collect::<Vec<_>>(),
                expected,
                "step {step}, day {day}"
            );
            let folded = compare_day(&mut conn, "desktop.focus", day).await;
            let stored = derivations::outputs(&mut conn, "state.intervals", &day_key(day))
                .await
                .unwrap();
            let (start, end, parents) = match (day, split) {
                (0, true) => (&a, &after, vec![a.id, refresh.id, after.id]),
                (0, false) => (&a, &b, vec![a.id, b.id]),
                (4, true) => (&renewed, &b, vec![renewed.id, b.id]),
                _ => {
                    assert!(stored.is_empty() && folded.outputs.is_empty());
                    continue;
                }
            };
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0].payload, interval(&folded, "a").payload);
            assert_eq!(stored[0].origin, Origin::Derived { parents });
            let value = stored[0].payload_as::<StateInterval>().unwrap();
            assert_eq!(value.started_at_evidence.unwrap().parent, start.id);
            assert_eq!(value.ended_at, end.ts_orig.at);
            assert_eq!(value.ended_at_evidence.unwrap().parent, end.id);
        }
    }
    runner.end_runs().await.unwrap();
}

#[devkit::test]
async fn tied_host_changes_use_recorded_order_on_both_sides_of_the_day(
    db: devkit::pg::TestDatabase,
) {
    const DAY: i64 = 86400;
    let w = World::with_keys(db, state_keys()).await;
    let mut start = desktop("s", "a", 0, Some("old"));
    start.reading_order = ReadingOrder(1);
    let displaced = desktop("s", "lost", 0, Some("lost"));
    let ignored = suspend(3600, "lost");
    let mut refresh = desktop("s", "a", DAY, Some("new"));
    refresh.reading_order = ReadingOrder(DAY - 1);
    let old = suspend(DAY, "old");
    let later = desktop("s", "a", 2 * DAY, Some("new"));
    let stop = suspend(3 * DAY, "new");
    let tail = desktop("s", "b", 4 * DAY, None);
    // Commit the suspend first. In recorded order the refresh has
    // already changed host, so the old host cannot end the interval.
    w.admit(vec![start.clone(), old.clone()]).await;
    w.admit(vec![
        displaced.clone(),
        ignored.clone(),
        refresh.clone(),
        later.clone(),
        stop.clone(),
        tail,
    ])
    .await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let env = environment();
    for day in 0..=2 {
        let target = json!({"state":"desktop.focus","day":env.time_settings.day(at(day * DAY)).unwrap().to_string()});
        let query = AnyKeyed::inputs(&StateIntervals, &target, &env).unwrap();
        let selected = derivations::read_window(&mut conn, &query)
            .await
            .unwrap()
            .inputs;
        let expected = if day == 0 {
            // The refresh changes hosts, later merely repeats that state.
            vec![start.id, refresh.id, stop.id]
        } else {
            vec![]
        };
        assert_eq!(
            selected.iter().map(|r| r.event.id).collect::<Vec<_>>(),
            expected
        );
        let result = compare_day(&mut conn, "desktop.focus", day).await;
        if day == 0 {
            let output = interval(&result, "a");
            assert_eq!(
                output.origin,
                Origin::Derived {
                    parents: vec![start.id, refresh.id, stop.id]
                }
            );
            assert_eq!(
                output
                    .payload_as::<StateInterval>()
                    .unwrap()
                    .ended_at_evidence
                    .unwrap()
                    .parent,
                stop.id
            );
        } else {
            assert!(result.outputs.is_empty());
        }
    }
}

#[devkit::test]
async fn tied_host_change_at_page_edge_keeps_exact_evidence_for_both_scopes(
    db: devkit::pg::TestDatabase,
) {
    const END: i64 = 18 * 3600;
    let w = World::with_keys(db, vec![]).await;
    let short = desktop("one", "short", 0, Some("old"));
    let long = desktop("two", "long", 1, Some("old"));
    let changed = desktop("one", "next", END + 1, None);
    let mut parents = vec![long.id];
    let mut expected = vec![short.id, long.id, changed.id];
    let mut records = vec![short.clone(), long, changed.clone()];
    // 255 candidates precede the tie. Commit the old host's suspend first,
    // but the refresh introducing the new host has the earlier reading.
    for n in 2..=1024 {
        let host = if n < 256 { "old" } else { "new" };
        let mut refresh = desktop("two", "long", END + n, Some(host));
        refresh.payload["title"] = json!(format!("title-{n}"));
        refresh.record_hash = *blake3::hash(refresh.payload.to_string().as_bytes()).as_bytes();
        if n == 256 {
            records.push(suspend(END + n, "old"));
            refresh.reading_order = ReadingOrder(1);
        }
        if n > 256 {
            records.push(desktop("one", "tail", END + n, Some("new")));
        }
        parents.push(refresh.id);
        expected.push(refresh.id);
        records.push(refresh);
    }
    let final_stop = suspend(30 * 86400, "new");
    expected.push(final_stop.id);
    parents.push(final_stop.id);
    records.push(final_stop);
    w.admit(records).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let env = environment();
    let query = AnyKeyed::inputs(&StateIntervals, &key("desktop.focus", &env), &env).unwrap();
    let read = derivations::read_window(&mut conn, &query)
        .await
        .unwrap()
        .inputs;
    assert_eq!(
        read.iter().map(|r| r.event.id).collect::<Vec<_>>(),
        expected
    );
    let result = compare_full(&mut conn, "desktop.focus").await;
    assert_eq!(result.outputs.len(), 2);
    assert_eq!(
        interval(&result, "short").origin,
        Origin::Derived {
            parents: vec![short.id, changed.id]
        }
    );
    let output = interval(&result, "long");
    assert_eq!(output.origin, Origin::Derived { parents });
    assert_eq!(output.payload["ended_at"], json!(at(30 * 86400)));
    assert_eq!(output.payload["attributes"]["title"], "title-1024");
}
