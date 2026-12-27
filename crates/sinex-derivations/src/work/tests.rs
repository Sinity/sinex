use super::*;
use sinex_model::{Class, MaterialId, Origin, ReadingOrder, RecordLocation, Timestamp};

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_unix_secs(1_700_000_000 + seconds).unwrap()
}
fn record(kind: &str, payload: Value, record_offset: u64) -> Event {
    let origin = Origin::Record {
        location: RecordLocation {
            material: MaterialId::new(),
            record_offset,
        },
        output_index: 0,
    };
    if let Some(kind) = sinex_model::event_types::find(kind) {
        return (kind.build)(
            &payload,
            "synthetic.work",
            origin,
            ReadingOrder(0),
            [0; 32],
            Class::Open,
        )
        .unwrap();
    }
    let at = ["at", "start", "started"].into_iter().find_map(|key| {
        payload
            .get(key)
            .and_then(|value| serde_json::from_value::<Timestamp>(value.clone()).ok())
    });
    let mut event = Event::submitted(
        sinex_model::KindRef {
            name: kind.into(),
            version: 1,
        },
        payload,
        "synthetic.work".into(),
        origin,
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    );
    event.ts_orig = sinex_model::TsOrig::maybe(at, sinex_model::TimeQuality::Intrinsic);
    event
}
fn session(id: &str, branch: Option<&str>) -> Event {
    let mut event = record(
        "polylogue.work_snapshot",
        json!({
        "session":id,"reducer_version":2,"source_position":1,"complete":true,
        "repo":"synthetic/repo","branch":branch,"machine":"box","kind":"main","mode":null,"cwd":["/synthetic/repo"],
        "objectives":[],"record":{"product":"work_snapshot","snapshot":{
            "reducer_version":2,"position":1,"session_id":id,"session":{"id":id},"retired":false,"unavailable":[],"messages":[],"calls":[],"turns":[],"sources":[],"native":[]}}}),
        0,
    );
    event.kind_version = 4;
    event
}
fn fixture_time_quality(at: &Value) -> Value {
    if at.is_null() {
        json!({"quality":"unknown","precision":null,"until":null})
    } else {
        json!({"quality":"intrinsic","precision":"instant","until":null})
    }
}
fn qualify_fixture_times(snapshot: &mut Event) {
    for (kind, fields) in [
        ("messages", vec![("at", "at_evidence")]),
        (
            "calls",
            vec![("at", "at_evidence"), ("result_at", "result_at_evidence")],
        ),
        (
            "turns",
            vec![("start", "start_evidence"), ("end", "end_evidence")],
        ),
    ] {
        for entry in snapshot.payload["record"]["snapshot"][kind]
            .as_array_mut()
            .unwrap()
        {
            if kind == "calls" {
                if entry.get("entry_id").is_none() {
                    entry["entry_id"] = json!(format!(
                        "fixture-entry:{}:{}",
                        entry["session"], entry["call"]
                    ));
                }
                if entry.get("physical_session").is_none() {
                    entry["physical_session"] = entry["session"].clone();
                }
            }
            for (field, quality_field) in &fields {
                if entry.get(*quality_field).is_none() {
                    entry[*quality_field] = fixture_time_quality(&entry[*field]);
                }
            }
        }
    }
}
fn prompt(id: &str, seconds: i64) -> Event {
    let mut snapshot = session(id, None);
    snapshot.payload["record"]["snapshot"]["messages"] = json!([{"message":format!("{id}/{seconds}"),"role":"user","written_by":"human","prompt_kind":"prose","at":at(seconds),"source_event":"synthetic-source"}]);
    qualify_fixture_times(&mut snapshot);
    snapshot
}
fn tool(payload: Value, record_offset: u64) -> Event {
    let id = payload["session"].as_str().unwrap().to_owned();
    let mut snapshot = session(&id, None);
    let mut call = payload;
    if call.get("call").is_none() {
        call["call"] = json!(format!("{id}/{record_offset}"));
    }
    if call.get("entry_id").is_none() {
        call["entry_id"] = json!(format!("fixture-entry:{id}:{record_offset}"));
    }
    if call.get("physical_session").is_none() {
        call["physical_session"] = json!(id);
    }
    if call.get("outcome").is_none() {
        call["outcome"] = json!({"kind":"no_result"});
    } else if call["outcome"].is_string() {
        call["outcome"] = json!({"kind":call["outcome"]});
    }
    snapshot.payload["record"]["snapshot"]["calls"] = json!([call]);
    qualify_fixture_times(&mut snapshot);
    snapshot
}
/// Assemble fixture parts before invoking the consumer. Every production
/// computation below receives only complete atomic snapshots, never per-entry events.
fn complete_snapshots(parts: &[Event]) -> Vec<Event> {
    let mut by_session = BTreeMap::<String, Vec<&Event>>::new();
    for part in parts
        .iter()
        .filter(|event| event.event_type == "polylogue.work_snapshot")
    {
        by_session
            .entry(part.payload["session"].as_str().unwrap().into())
            .or_default()
            .push(part);
    }
    let mut result = Vec::new();
    for parts in by_session.values() {
        let metadata: Vec<_> = parts
            .iter()
            .copied()
            .filter(|part| {
                ["messages", "calls", "turns"].iter().all(|kind| {
                    part.payload["record"]["snapshot"][*kind]
                        .as_array()
                        .unwrap()
                        .is_empty()
                })
            })
            .collect();
        if metadata.len() > 1 {
            result.extend(metadata.into_iter().cloned());
            continue;
        }
        let mut snapshot: Event = (*metadata.first().copied().unwrap_or(parts[0])).clone();
        for kind in ["messages", "calls", "turns"] {
            snapshot.payload["record"]["snapshot"][kind] = Value::Array(
                parts
                    .iter()
                    .flat_map(|part| {
                        part.payload["record"]["snapshot"][kind]
                            .as_array()
                            .unwrap()
                            .clone()
                    })
                    .collect(),
            );
        }
        result.push(snapshot);
    }
    result
}
fn work_acts(inputs: &[Event], env: &Env) -> Vec<Event> {
    complete_snapshots(inputs)
        .into_iter()
        .flat_map(|snapshot| {
            crate::AnyKeyed::compute(
                &WorkActs,
                &json!({"session":snapshot.payload["session"]}),
                &[snapshot],
                env,
            )
            .outputs
        })
        .filter(|event| event.event_type == "work.act")
        .collect()
}
fn compute(inputs: &[Event]) -> Vec<Event> {
    let env = work_environment(
        at(2_000_000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let mut acts = work_acts(inputs, &env);
    acts.extend(
        inputs
            .iter()
            .filter(|event| {
                matches!(
                    event.event_type.as_str(),
                    "health.record" | "state.interval"
                )
            })
            .cloned(),
    );
    let keys: BTreeSet<_> = acts
        .iter()
        .filter_map(|event| event.payload["episode"].as_str().map(str::to_owned))
        .collect();
    let mut outputs = Vec::new();
    for episode in keys {
        let mut result =
            crate::AnyKeyed::compute(&WorkEpisodes, &json!({"episode":episode}), &acts, &env)
                .outputs;
        let episode_event = result
            .iter()
            .find(|event| event.event_type == "work.episode")
            .unwrap()
            .clone();
        let mut selected: Vec<_> = acts
            .iter()
            .filter(|event| event.payload["episode"] == episode)
            .cloned()
            .collect();
        selected.push(episode_event);
        result.extend(
            crate::AnyKeyed::compute(&ContextPacks, &json!({"episode":episode}), &selected, &env)
                .outputs,
        );
        outputs.extend(result);
    }
    outputs
}

#[devkit::test]
fn branch_objectives_survive_days_and_keep_agent_work_separate() {
    let inputs = vec![
        session("a", Some("first")),
        session("b", Some("second")),
        prompt("a", 0),
        prompt("b", 300),
        prompt("a", 5 * 86_400),
    ];
    let output = compute(&inputs);
    let episodes: Vec<_> = output
        .iter()
        .filter_map(|event| event.payload_as::<WorkEpisode>())
        .collect();
    assert_eq!(episodes.len(), 2);
    let episode = episodes
        .iter()
        .find(|episode| episode.label == "first")
        .unwrap();
    assert_eq!(episode.trail.len(), 2);
    assert_eq!(episode.state, "dormant");
    assert_eq!(episode.operator_s, None);
    assert_eq!(episode.suspensions.len(), 1);
    let resume = output
        .iter()
        .find_map(|event| event.payload_as::<WorkResumption>())
        .unwrap();
    assert_eq!(resume.resumed_at, at(5 * 86_400));
    assert_eq!(resume.lag_s, None);
    let suspension = output
        .iter()
        .find_map(|event| event.payload_as::<WorkSuspension>())
        .unwrap();
    assert_eq!(suspension.suspended_at, at(300));
    assert_eq!(suspension.away_s, Some(5.0 * 86_400.0 - 300.0));
    assert_eq!(suspension.intervening_episodes.len(), 1);
    let mut reversed = inputs.clone();
    reversed.reverse();
    // Recomputing creates new readings; compare the stable record references.
    fn stable_references(value: &mut Value) {
        match value {
            Value::Object(fields) => {
                if fields.contains_key("record") && fields.contains_key("event_type") {
                    fields.remove("event");
                }
                fields.values_mut().for_each(stable_references);
            }
            Value::Array(values) => values.iter_mut().for_each(stable_references),
            _ => {}
        }
    }
    let payloads = |events: Vec<Event>| {
        events
            .into_iter()
            .map(|mut event| {
                stable_references(&mut event.payload);
                (event.event_type, event.payload)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(payloads(output), payloads(compute(&reversed)));
}

#[devkit::test]
fn missing_branch_and_dispatch_prompts_do_not_create_operator_episodes() {
    let mut background = session("bg", Some("build"));
    background.payload["mode"] = json!("bg");
    assert!(
        compute(&[
            session("unknown", None),
            prompt("unknown", 10),
            background,
            prompt("bg", 20)
        ])
        .is_empty()
    );
}

#[devkit::test]
fn removing_the_last_prompt_removes_all_outputs() {
    assert!(!compute(&[session("a", Some("task")), prompt("a", 20)]).is_empty());
    assert!(compute(&[session("a", Some("task"))]).is_empty());
}

#[devkit::test]
fn resume_trail_keeps_edit_locations_and_unresolved_failures() {
    let tool = tool(
        json!({"call":"tool:a#1","session":"a","message":"a/0","tool":"edit",
        "action":"file_edit","path":"/synthetic/repo/main.rs","outcome":"error","at":at(10)}),
        10,
    );
    let output = compute(&[session("a", Some("task")), prompt("a", 0), tool.clone()]);
    let card = output
        .iter()
        .find_map(|event| event.payload_as::<ContextPack>())
        .unwrap();
    assert_eq!(card.trail.len(), 2);
    assert_eq!(
        card.last_edit_path.as_deref(),
        Some("/synthetic/repo/main.rs")
    );
    assert_eq!(card.open_failures.len(), 1);
    assert_eq!(card.open_failures[0].event_type, "work.act");
    assert!(card.stated_goal.is_some());
}

/// Rest as a health provider recorded it.
fn sleep(provider: &str, category: &str, start: i64, end: i64) -> Event {
    Event::build(
        &sinex_model::event_types::health::HealthRecord::new(
            provider.into(),
            category.into(),
            format!("{provider}:{start}"),
            Some(at(start)),
            Some(at(end)),
            None,
            Default::default(),
            vec![],
        )
        .unwrap(),
        "synthetic.work",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: start as u64,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    )
    .unwrap()
}

#[devkit::test]
fn wake_days_follow_rest_while_calculation_days_stay_fixed() {
    let inputs = vec![
        sleep("sleep-as-android", "sleep", 0, 8 * 3600),
        // The same night as a second provider recorded it.
        sleep("samsung-health", "Sleep", 600, 7 * 3600),
        sleep("sleep-as-android", "sleep", 28 * 3600, 36 * 3600),
        // A nap is no wake.
        sleep(
            "samsung-health",
            "Shealth Vitality Nap Data",
            12 * 3600,
            13 * 3600,
        ),
    ];
    let output = [7 * 3600, 8 * 3600, 13 * 3600, 36 * 3600]
        .into_iter()
        .flat_map(|start| {
            crate::AnyKeyed::compute(
                &ActivityDays,
                &json!({"start":at(start)}),
                &inputs,
                &work_environment(
                    at(40 * 3600),
                    sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                        .expect("fixture day setting"),
                ),
            )
            .outputs
        })
        .collect::<Vec<_>>();
    let days: Vec<_> = output
        .iter()
        .map(|event| event.payload_as::<ActivityDay>().unwrap())
        .collect();
    assert_eq!(days.len(), 2);
    assert_eq!(
        (days[0].started_at, days[0].ended_at),
        (at(8 * 3600), at(36 * 3600))
    );
    assert!(!days[0].provisional);
    assert!(days[1].provisional);
    assert!(
        crate::AnyKeyed::compute(
            &ActivityDays,
            &json!({}),
            &[],
            &work_environment(
                at(40 * 3600),
                sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                    .expect("fixture day setting")
            )
        )
        .outputs
        .is_empty()
    );
}

#[devkit::test]
fn brief_excursions_are_counted_without_splitting_the_episode() {
    let output = compute(&[
        session("a", Some("first")),
        session("b", Some("second")),
        prompt("a", 0),
        prompt("b", 60),
        prompt("a", 80),
    ]);
    let episode = output
        .iter()
        .filter_map(|event| event.payload_as::<WorkEpisode>())
        .find(|episode| episode.label == "first")
        .unwrap();
    assert_eq!(episode.absorbed_excursions, 1);
    assert!(episode.suspensions.is_empty());
}

#[devkit::test]
fn work_queries_select_a_session_then_the_recorded_objective_range() {
    let env = work_environment(
        at(1000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let input = session("a", Some("task"));
    let query = crate::AnyKeyed::inputs(&WorkActs, &json!({"session":"a"}), &env).unwrap();
    assert!(query.admits(&input).unwrap());
    assert_eq!(query.admits(&session("b", Some("task"))), Some(false));
    let output = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"a"}),
        &complete_snapshots(&[input, prompt("a", 0)]),
        &env,
    );
    let key = crate::AnyKeyed::keys_for(
        &WorkEpisodes,
        &KeyView {
            event_type: "work.act",
            ts_orig: Some(at(0)),
            payload: &output.outputs[0].payload,
        },
        &env,
    )
    .remove(0);
    let query = crate::AnyKeyed::inputs(&WorkEpisodes, &key, &env).unwrap();
    let InputRange::Extent { kinds } = query.range else {
        panic!("objective range")
    };
    assert_eq!(
        kinds[0].equal,
        [("episode".into(), key.get("episode").cloned().unwrap())]
    );
    assert_eq!(
        crate::AnyKeyed::compute(&WorkEpisodes, &key, &output.outputs, &env).outputs[0].payload["agent_s"],
        Value::Null
    );
}

#[devkit::test]
fn conflicting_recorded_objectives_do_not_choose_by_arrival_order() {
    let inputs = [
        session("a", Some("first")),
        session("a", Some("second")),
        prompt("a", 0),
    ];
    assert!(
        crate::AnyKeyed::compute(
            &WorkActs,
            &json!({"session":"a"}),
            &inputs,
            &work_environment(at(100), sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).expect("fixture day setting"))
        )
        .outputs.iter().all(|event|event.event_type=="work.coverage"&&event.payload["state"]=="unavailable")
    );
}

#[devkit::test]
fn act_instants_without_duration_never_extend_into_later_hour_queries() {
    let env = work_environment(
        at(10_000),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let acts = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"a"}),
        &complete_snapshots(&[session("a", None), prompt("a", 0)]),
        &env,
    )
    .outputs
    .into_iter()
    .filter(|event| event.event_type == "work.act")
    .collect::<Vec<_>>();
    assert_eq!(
        acts.len(),
        1,
        "an objective is not needed to establish an act"
    );
    assert!(acts[0].payload["episode"].is_null());
    let hour = env.time_settings.hour_start(at(7200)).unwrap();
    let query =
        crate::AnyKeyed::inputs(&crate::activity::ActivitySpans, &json!({"hour":hour}), &env)
            .unwrap();
    assert!(!query.admits(&acts[0]).unwrap());
}

#[test]
fn a_recorded_objective_switch_stores_an_open_suspension_until_return() {
    let inputs = vec![
        session("a", Some("first")),
        session("b", Some("second")),
        prompt("a", 0),
        prompt("b", 100),
    ];
    let env = work_environment(
        at(200),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let acts = work_acts(&inputs, &env);
    let target = acts
        .iter()
        .find(|event| event.payload["session"] == "a")
        .unwrap()
        .payload["episode"]
        .clone();
    let key = json!({"episode":target});
    let initial = crate::AnyKeyed::compute(&WorkEpisodes, &key, &acts, &env);
    let suspension = initial
        .outputs
        .iter()
        .find_map(|event| event.payload_as::<WorkSuspension>())
        .unwrap();
    assert_eq!(suspension.suspended_at, at(100));
    assert_eq!((suspension.returned_at, suspension.away_s), (None, None));
    assert_eq!(
        initial
            .outputs
            .iter()
            .find_map(|event| event.payload_as::<WorkEpisode>())
            .unwrap()
            .state,
        "suspended"
    );
    assert!(
        !initial
            .outputs
            .iter()
            .any(|event| event.event_type == "work.resumption")
    );
    let mut returned = inputs;
    returned.push(prompt("a", 500));
    let result = crate::AnyKeyed::compute(
        &WorkEpisodes,
        &key,
        &work_acts(
            &returned,
            &work_environment(
                at(600),
                sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                    .expect("fixture day setting"),
            ),
        ),
        &work_environment(
            at(600),
            sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                .expect("fixture day setting"),
        ),
    );
    let closed = result
        .outputs
        .iter()
        .find_map(|event| event.payload_as::<WorkSuspension>())
        .unwrap();
    assert_eq!(
        closed.suspension, suspension.suspension,
        "a return completes the same interruption record"
    );
    assert_eq!(
        (closed.returned_at, closed.away_s),
        (Some(at(500)), Some(400.0))
    );
    assert_eq!(
        result
            .outputs
            .iter()
            .filter(|event| event.event_type == "work.resumption")
            .count(),
        1
    );
}

#[test]
fn an_act_with_no_objective_does_not_establish_an_objective_switch() {
    let output = compute(&[
        session("a", Some("first")),
        session("unknown", None),
        prompt("a", 0),
        prompt("unknown", 100),
        prompt("a", 500),
    ]);
    assert!(
        !output
            .iter()
            .any(|event| event.event_type == "work.suspension")
    );
}

#[test]
fn a_recorded_absence_interrupts_work_before_any_return() {
    let mut metadata = session("a", Some("first"));
    metadata.payload["machine"] = json!("box");
    let inputs = vec![metadata, prompt("a", 0)];
    let env = work_environment(
        at(200),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let mut acts = work_acts(&inputs, &env);
    let episode = acts[0].payload["episode"].clone();
    let suspend = record(
        "sleep.started",
        json!({"host":"box", "boot_id":"synthetic-boot", "cursor":"synthetic-suspend",
               "logged_at":at(100), "state":"suspend"}),
        100,
    );
    let absence = crate::AnyKeyed::compute(
        &crate::state_interval::StateIntervals,
        &json!({"state":"machine.suspend", "host":"box",
                "day":env.time_settings.day(at(100)).unwrap().to_string()}),
        std::slice::from_ref(&suspend),
        &env,
    )
    .outputs
    .into_iter()
    .next()
    .unwrap();
    let boundary = absence
        .payload_as::<sinex_model::event_types::StateInterval>()
        .unwrap();
    assert_eq!(boundary.started_at_evidence.unwrap().parent, suspend.id);
    assert_eq!(boundary.ended_at_evidence, None);
    acts.push(absence.clone());
    let result = crate::AnyKeyed::compute(&WorkEpisodes, &json!({"episode":episode}), &acts, &env);
    let interruption = result
        .outputs
        .iter()
        .find(|event| event.event_type == "work.suspension")
        .unwrap();
    let payload = interruption.payload_as::<WorkSuspension>().unwrap();
    assert_eq!(payload.interruption_source, "absence");
    assert_eq!(payload.suspended_at, at(100));
    assert_eq!(payload.returned_at, None);
    assert!(
        matches!(&interruption.origin,Origin::Derived {parents} if parents.contains(&absence.id))
    );
}

#[devkit::test]
fn explicit_task_then_pull_request_objectives_outrank_a_branch_without_reading_prose() {
    let mut metadata = session("a", Some("branch"));
    metadata.payload["objectives"] = json!([
        {"kind":"pull_request","repository":"synthetic/repo","reference":"https://forge.example/synthetic/repo/pull/7"},
        {"kind":"task","repository":"synthetic/repo","reference":"task-7"}]);
    let inputs = [metadata.clone(), prompt("a", 0)];
    let acts = work_acts(
        &inputs,
        &work_environment(
            at(10),
            sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                .expect("fixture day setting"),
        ),
    );
    assert_eq!(acts[0].payload["objective"]["kind"], "task");
    assert_eq!(acts[0].payload["objective"]["reference"], "task-7");
    metadata.payload["objectives"]
        .as_array_mut()
        .unwrap()
        .remove(1);
    let acts = work_acts(
        &[metadata, prompt("a", 0)],
        &work_environment(
            at(10),
            sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                .expect("fixture day setting"),
        ),
    );
    assert_eq!(acts[0].payload["objective"]["kind"], "pull_request");
    let mut prose = prompt("a", 0);
    prose.payload["record"]["snapshot"]["messages"][0]["text"] =
        json!("Task task-99. gh pr checkout 99");
    let acts = work_acts(
        &[session("a", None), prose],
        &work_environment(
            at(10),
            sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                .expect("fixture day setting"),
        ),
    );
    assert!(acts[0].payload["objective"].is_null());
}
#[devkit::test]
fn conflicting_task_links_do_not_fall_back_to_a_lower_priority_branch() {
    let mut metadata = session("a", Some("branch"));
    metadata.payload["objectives"] = json!([
        {"kind":"task","repository":"synthetic/repo","reference":"task-1"},
        {"kind":"task","repository":"synthetic/repo","reference":"task-2"}]);
    let acts = work_acts(
        &[metadata, prompt("a", 0)],
        &work_environment(
            at(10),
            sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                .expect("fixture day setting"),
        ),
    );
    assert!(acts[0].payload["objective"].is_null());
}
#[devkit::test]
fn acts_keep_terminal_repository_and_check_facts() {
    let mut metadata = session("a", Some("branch"));
    metadata.payload["git_identity"] = json!({"common_dir":"/captured/repo/.git","root_commits":["root"],"head":"rev-a","branch":"branch"});
    metadata.payload["terminal"] = json!({"host":"box","adapter":"test-terminal","process_id":11,"window_id":"window-7","parent_process_id":9});
    let tool = tool(
        json!({"session":"a","at":at(1),"action":"shell",
        "outcome":"error","revision":"rev-a","check_name":"compile","check_passed":false}),
        1,
    );
    let acts = work_acts(
        &[metadata, tool],
        &work_environment(
            at(10),
            sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                .expect("fixture day setting"),
        ),
    );
    let act = acts[0].payload_as::<WorkAct>().unwrap();
    assert_eq!(act.git_identity.unwrap().common_dir, "/captured/repo/.git");
    assert_eq!(act.terminal.unwrap().window_id, "window-7");
    assert_eq!(act.revision.as_deref(), Some("rev-a"));
    assert_eq!(act.check_name.as_deref(), Some("compile"));
    assert_eq!(act.check_passed, Some(false));
}

#[devkit::test]
fn what_was_i_doing_keeps_last_edit_and_only_resolves_checks_on_the_same_revision() {
    let mut metadata = session("a", Some("repair"));
    metadata.payload["objectives"] =
        json!([{"kind":"task","repository":"synthetic/repo","reference":"task-7"}]);
    let check = |seconds, revision, passed| {
        tool(
            json!({"session":"a","at":at(seconds),
        "action":"shell","revision":revision,"check_name":"compile","check_passed":passed}),
            seconds as u64,
        )
    };
    let edit = tool(
        json!({"session":"a","at":at(1),"action":"file_edit","path":"/synthetic/repo/lib.rs"}),
        1,
    );
    let mut inputs = vec![
        metadata,
        prompt("a", 0),
        edit,
        check(2, "rev-a", false),
        check(3, "rev-b", true),
    ];
    let card = |inputs: &[Event]| {
        compute(inputs)
            .iter()
            .find_map(|event| event.payload_as::<ContextPack>())
            .unwrap()
    };
    let before = card(&inputs);
    assert_eq!(
        before.last_edit_path.as_deref(),
        Some("/synthetic/repo/lib.rs")
    );
    assert_eq!(
        before.open_failures.len(),
        1,
        "a pass on another revision proves nothing about rev-a"
    );
    inputs.push(check(4, "rev-a", true));
    let after = card(&inputs);
    assert!(after.open_failures.is_empty());
    assert_eq!(after.trail.len(), 5);
    assert!(after.stated_goal.is_some());
    assert_eq!(
        before.pack, after.pack,
        "the prepared resume card keeps its identity"
    );
}

#[devkit::test]
fn atomic_snapshot_entries_cite_only_the_snapshot_and_unknown_times_are_visible() {
    let env = work_environment(
        at(100),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let mut snapshot = session("atomic", Some("task"));
    snapshot.payload["record"]["snapshot"]["messages"] = json!([
        {"message":"timed","role":"user","written_by":"human","prompt_kind":"prose","at":at(0)},
        {"message":"untimed","role":"user","written_by":"human","prompt_kind":"prose","at":null}]);
    snapshot.payload["record"]["snapshot"]["calls"] = json!([{"call":"call","session":"atomic","action":"file_edit","path":"/synthetic/repo/file.rs","at":at(1),"result_at":at(2),"outcome":{"kind":"error"},"check_passed":false}]);
    snapshot.payload["record"]["snapshot"]["turns"] =
        json!([{"turn":"turn","session":"atomic","start":at(0),"end":at(3),"errors":1}]);
    qualify_fixture_times(&mut snapshot);
    let computed = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"atomic"}),
        &[snapshot.clone()],
        &env,
    );
    let acts: Vec<_> = computed
        .outputs
        .iter()
        .filter(|event| event.event_type == "work.act")
        .collect();
    assert_eq!(acts.len(), 3);
    for event in &computed.outputs {
        assert_eq!(
            event.origin,
            Origin::Derived {
                parents: vec![snapshot.id]
            }
        );
    }
    assert!(
        acts.iter()
            .all(|event| event.payload["evidence"]["event_type"] == "polylogue.work_snapshot")
    );
    let coverage = computed
        .outputs
        .iter()
        .find_map(|event| event.payload_as::<WorkCoverage>())
        .unwrap();
    assert_eq!(coverage.state, WorkCoverageState::Partial);
    assert_eq!(
        (
            coverage.eligible_entries,
            coverage.timed_entries,
            coverage.untimed_entries
        ),
        (Some(4), Some(3), Some(1))
    );
    assert_eq!(coverage.reasons["entry_time_unknown"], 1);
    assert!(computed.outputs.last().unwrap().ts_orig.at.is_none());
    let failed = acts
        .iter()
        .find(|event| event.payload["action"] == "file_edit")
        .unwrap();
    assert_eq!(failed.payload["check_passed"], false);
}

#[devkit::test]
fn polylogue_work_snapshot_requires_message_role_for_attribution() {
    let env = work_environment(
        at(100),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let compute = |snapshot: Event| {
        crate::AnyKeyed::compute(&WorkActs, &json!({"session":"atomic"}), &[snapshot], &env).outputs
    };
    let mut snapshot = prompt("atomic", 0);
    let acts = compute(snapshot.clone());
    assert!(acts.iter().any(|event| event.event_type == "work.act"));

    let message = &mut snapshot.payload["record"]["snapshot"]["messages"][0];
    message.as_object_mut().unwrap().remove("role").unwrap();
    let outputs = compute(snapshot);
    assert_eq!(outputs.len(), 1, "polylogue.work_snapshot missing role");
    let coverage = outputs[0].payload_as::<WorkCoverage>().unwrap();
    assert_eq!(coverage.state, WorkCoverageState::Unavailable);
    assert_eq!(coverage.eligible_entries, None);
    assert_eq!(coverage.reasons["invalid_snapshot"], 1);
}

#[devkit::test]
fn empty_snapshot_and_newer_unsupported_reducer_do_not_fall_back_to_old_acts() {
    let env = work_environment(
        at(100),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let empty = session("atomic", Some("task"));
    let outputs = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"atomic"}),
        std::slice::from_ref(&empty),
        &env,
    )
    .outputs;
    assert_eq!(outputs.len(), 1);
    let coverage = outputs[0].payload_as::<WorkCoverage>().unwrap();
    assert_eq!(coverage.state, WorkCoverageState::Complete);
    assert_eq!(
        (
            coverage.eligible_entries,
            coverage.timed_entries,
            coverage.untimed_entries
        ),
        (Some(0), Some(0), Some(0))
    );
    let mut invalid = empty.clone();
    invalid.payload["source_position"] = json!(-1);
    invalid.payload["record"]["snapshot"]["position"] = json!(-1);
    let invalid =
        crate::AnyKeyed::compute(&WorkActs, &json!({"session":"atomic"}), &[invalid], &env).outputs;
    assert_eq!(invalid[0].payload["state"], "unavailable");
    let old = complete_snapshots(&[empty, prompt("atomic", 0)]).remove(0);
    let mut unsupported = old.clone();
    unsupported.id = sinex_model::EventId::new();
    unsupported.payload["reducer_version"] = json!(3);
    unsupported.payload["record"]["snapshot"]["reducer_version"] = json!(3);
    let outputs = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"atomic"}),
        &[old, unsupported],
        &env,
    )
    .outputs;
    assert_eq!(outputs.len(), 1);
    let coverage = outputs[0].payload_as::<WorkCoverage>().unwrap();
    assert_eq!(coverage.state, WorkCoverageState::Unavailable);
    assert_eq!(coverage.timed_entries, None);
    assert_eq!(coverage.reasons["unsupported_reducer_or_kind_version"], 1);
}

#[devkit::test]
fn time_quality_sparse_sources_and_removal_stay_explicit() {
    let env = work_environment(
        at(100),
        sinex_model::time_settings::TimeSettings::new("UTC", 0, 0).unwrap(),
    );
    let mut snapshot =
        complete_snapshots(&[session("a", Some("task")), prompt("a", 0), prompt("a", 10)])
            .remove(0);
    snapshot.payload["record"]["snapshot"]["messages"][0]["at_evidence"] =
        json!({"quality":"captured","precision":"instant"});
    snapshot.payload["record"]["snapshot"]["messages"][1]["at_evidence"] =
        json!({"quality":"intrinsic","precision":"day"});
    snapshot.payload["record"]["snapshot"]["sources"] =
        json!([{"selected":true,"projection":{"block_count":3,"block_ordinals":[0]}}]);
    let computed = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"a"}),
        &[snapshot.clone()],
        &env,
    );
    let acts: Vec<_> = computed
        .outputs
        .iter()
        .filter(|event| event.event_type == "work.act")
        .collect();
    assert_eq!(acts.len(), 1);
    assert_eq!(
        acts[0].ts_orig.accuracy.quality,
        sinex_model::TimeQuality::Captured
    );
    let coverage = computed
        .outputs
        .iter()
        .find_map(|event| event.payload_as::<WorkCoverage>())
        .unwrap();
    assert_eq!(coverage.state, WorkCoverageState::Partial);
    assert_eq!(coverage.reasons["entry_time_not_instant"], 1);
    assert_eq!(coverage.reasons["sparse_selected_source"], 1);
    snapshot.payload["record"]["snapshot"] = json!({"reducer_version":2,"position":1,"session_id":"a","session":null,"retired":true,"unavailable":[],"messages":[],"calls":[],"turns":[],"sources":[],"native":[]});
    for field in [
        "repo",
        "branch",
        "kind",
        "mode",
        "machine",
        "git_identity",
        "terminal",
        "boot_id",
    ] {
        snapshot.payload[field] = Value::Null;
    }
    snapshot.payload["objectives"] = json!([]);
    let removed =
        crate::AnyKeyed::compute(&WorkActs, &json!({"session":"a"}), &[snapshot], &env).outputs;
    assert_eq!(removed.len(), 1);
    let coverage = removed[0].payload_as::<WorkCoverage>().unwrap();
    assert_eq!(coverage.state, WorkCoverageState::Complete);
    assert_eq!(coverage.eligible_entries, Some(0));
    assert_eq!(coverage.reasons["retired"], 1);
}

#[devkit::test]
fn reused_provider_call_ids_stay_distinct_and_unknown() {
    let env = work_environment(
        at(100),
        sinex_model::time_settings::TimeSettings::new("UTC", 0, 0).unwrap(),
    );
    let mut snapshot = session("a", Some("task"));
    snapshot.payload["record"]["snapshot"]["calls"] = json!([
      {"entry_id":"redefinition:a:0","call":"display:same","session":"a","physical_session":"physical:one","native_call_id":"same","original_block":0,"unavailable":["ambiguous_native_call_id"],"action":"shell","at":at(1),"result_at":at(2),"outcome":null,"outcome_reason":"ambiguous_result_evidence"},
      {"entry_id":"redefinition:a:1","call":"display:same","session":"a","physical_session":"physical:one","native_call_id":"same","original_block":1,"unavailable":["ambiguous_native_call_id"],"action":"shell","at":at(3),"result_at":at(4),"outcome":null,"outcome_reason":"ambiguous_result_evidence"}]);
    qualify_fixture_times(&mut snapshot);
    let computed = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"a"}),
        &[snapshot.clone()],
        &env,
    );
    let acts: Vec<_> = computed
        .outputs
        .iter()
        .filter(|event| event.event_type == "work.act")
        .collect();
    assert_eq!(acts.len(), 2);
    assert_ne!(acts[0].payload["act"], acts[1].payload["act"]);
    for act in acts {
        assert!(act.payload["failed"].is_null());
        let record = act.payload["evidence"]["record"].as_str().unwrap();
        assert!(record.contains("display:same"));
        assert!(record.contains("physical:one"));
        assert!(record.contains("redefinition:"));
    }
    let coverage = computed
        .outputs
        .iter()
        .find_map(|event| event.payload_as::<WorkCoverage>())
        .unwrap();
    assert_eq!(coverage.state, WorkCoverageState::Partial);
    assert_eq!(coverage.reasons["tool_outcome_unknown"], 2);
    assert_eq!(coverage.reasons["tool_entry_unavailable"], 2);
    snapshot.payload["record"]["snapshot"]["calls"][1]["entry_id"] =
        snapshot.payload["record"]["snapshot"]["calls"][0]["entry_id"].clone();
    let invalid = crate::AnyKeyed::compute(&WorkActs, &json!({"session":"a"}), &[snapshot], &env);
    assert_eq!(invalid.outputs.len(), 1);
    assert_eq!(invalid.outputs[0].payload["state"], "unavailable");
}

#[devkit::test]
fn highest_reducer_decides_removal_older_stays_citable() {
    let env = work_environment(
        at(100),
        sinex_model::time_settings::TimeSettings::new("UTC", 0, 0).unwrap(),
    );
    let current = prompt("a", 1);
    let mut old = current.clone();
    old.id = sinex_model::EventId::new();
    old.kind_version = 3;
    old.payload["reducer_version"] = json!(1);
    old.payload["record"]["snapshot"]["reducer_version"] = json!(1);
    let only_old =
        crate::AnyKeyed::compute(&WorkActs, &json!({"session":"a"}), &[old.clone()], &env);
    assert_eq!(only_old.outputs[0].payload["state"], "unavailable");
    let selected = crate::AnyKeyed::compute(
        &WorkActs,
        &json!({"session":"a"}),
        &[old.clone(), current.clone()],
        &env,
    );
    let acts: Vec<_> = selected
        .outputs
        .iter()
        .filter(|event| event.event_type == "work.act")
        .collect();
    assert_eq!(acts.len(), 1);
    assert_eq!(
        acts[0].origin,
        Origin::Derived {
            parents: vec![current.id]
        }
    );
    let mut removed = current;
    removed.payload["record"]["snapshot"] = json!({"reducer_version":2,"position":1,"session_id":"a","session":null,"retired":true,"unavailable":[],"messages":[],"calls":[],"turns":[],"sources":[],"native":[]});
    for field in [
        "repo",
        "branch",
        "kind",
        "mode",
        "machine",
        "git_identity",
        "terminal",
        "boot_id",
    ] {
        removed.payload[field] = Value::Null;
    }
    removed.payload["objectives"] = json!([]);
    let cleared =
        crate::AnyKeyed::compute(&WorkActs, &json!({"session":"a"}), &[old, removed], &env);
    assert_eq!(cleared.outputs.len(), 1);
    assert_eq!(cleared.outputs[0].payload["eligible_entries"], 0);
    assert_eq!(cleared.outputs[0].payload["state"], "complete");
}

/// Session metadata a producer sent in a shape Sinex cannot read leaves the
/// act without it and says so in the coverage, never Complete.
#[devkit::test]
fn unreadable_git_identity_and_terminal_make_coverage_partial() {
    let mut snapshot = prompt("a", 1);
    snapshot.payload["git_identity"] = json!("synthetic-unreadable");
    snapshot.payload["terminal"] = json!(7);
    let env = work_environment(
        at(10),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let outputs =
        crate::AnyKeyed::compute(&WorkActs, &json!({"session":"a"}), &[snapshot], &env).outputs;
    let act = outputs
        .iter()
        .find_map(|event| event.payload_as::<WorkAct>())
        .expect("one act");
    assert!(act.git_identity.is_none() && act.terminal.is_none());
    let coverage = outputs
        .iter()
        .find_map(|event| event.payload_as::<WorkCoverage>())
        .expect("coverage");
    assert_eq!(coverage.state, WorkCoverageState::Partial);
    assert_eq!(coverage.reasons["git_identity_unreadable"], 1);
    assert_eq!(coverage.reasons["terminal_unreadable"], 1);
}

pub(crate) fn work_environment(
    now: Timestamp,
    settings: sinex_model::time_settings::TimeSettings,
) -> Env {
    let mut env = Env::at(now, settings);
    env.outside_classes.insert(
        sinex_model::KindRef {
            name: "polylogue.work_snapshot".into(),
            version: 4,
        },
        sinex_model::event_types::RecallClass::Act,
    );
    env
}

#[devkit::test]
fn work_attribution_requires_a_declared_act_even_with_a_prompt() {
    let mut env = Env::at(
        at(100),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    );
    let input = prompt("atomic", 0);
    let key = json!({"session":"atomic"});
    for role in [
        None,
        Some(sinex_model::event_types::RecallClass::Presentation),
        Some(sinex_model::event_types::RecallClass::Act),
    ] {
        if let Some(role) = role {
            env.outside_classes.insert(input.kind_ref(), role);
        }
        let outputs =
            crate::AnyKeyed::compute(&WorkActs, &key, std::slice::from_ref(&input), &env).outputs;
        assert_eq!(
            outputs.iter().any(|o| o.event_type == "work.act"),
            role == Some(sinex_model::event_types::RecallClass::Act)
        );
        if role != Some(sinex_model::event_types::RecallClass::Act) {
            assert_eq!(outputs.len(), 1);
            assert_eq!(
                outputs[0].payload_as::<WorkCoverage>().unwrap().state,
                WorkCoverageState::Unavailable
            );
        }
    }
}
