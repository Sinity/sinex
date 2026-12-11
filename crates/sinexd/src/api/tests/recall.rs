//! Recall through the public API, real writer and the shell derivation.
use super::*;
use sinex_derivations::{Env, Keyed, derived_event::derived, session::ShellSessions};
use sinex_model::EventId;
use sinex_model::event_types::{CommandFused, CommandImported};

fn facts(host: &str, rows: &[(i64, &str, Option<i64>)], class: Class) -> Vec<Event> {
    let mut events = Vec::new();
    let mut fused = Vec::new();
    for &(i, cwd, duration) in rows {
        let template = command(&format!("synthetic {host} command {i}"), i);
        let mut c = template.payload_as::<CommandExecuted>().unwrap();
        c.native_id = format!("{host}-{i}");
        c.cwd = cwd.into();
        c.hostname = host.into();
        c.duration_ns = duration;
        let hash = *blake3::hash(&serde_json::to_vec(&c).unwrap()).as_bytes();
        let raw = Event::build(
            &c,
            &template.source,
            template.origin,
            template.reading_order,
            hash,
            class,
        )
        .unwrap();
        let command = derived(
            &CommandFused {
                record: c.native_id,
                command: c.command,
                host: host.into(),
                started_at: c.started_at,
                cwd: Some(c.cwd),
                session: Some(c.session),
                duration_ns: c.duration_ns,
                exit_code: c.exit_code,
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
            "shell.fusion",
            [&raw],
        )
        .unwrap();
        events.push(raw);
        fused.push(command);
    }
    let env = Env::at(
        Timestamp::from_unix_secs(1_789_459_200).unwrap(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    );
    let sessions = ShellSessions
        .compute(
            &sinex_derivations::keys::HostDayKey {
                host: host.into(),
                day: "2026-09-14".parse().unwrap(),
            },
            &fused,
            &env,
        )
        .outputs;
    events.extend(fused);
    events.extend(sessions);
    events
}

fn ids(body: &Value) -> Vec<String> {
    body["result"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

#[devkit::test]
async fn recall_last_selects_recorded_groups_and_includes_the_observed_upper_point(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let first = facts(
        "box",
        &[
            (0, "/src/tide", Some(2_000_000_000)),
            (1, "/src/other", None),
            (2, "/src/tide/tools", None),
        ],
        Class::Open,
    );
    let mut expected: Vec<_> = first.iter().map(|e| e.id.to_string()).collect();
    expected.sort();
    let mut all = first;
    all.extend(facts("box", &[(20, "/src/tidepool", None)], Class::Open));
    admit_events(&w, all).await;
    let (_, listed) = query(&w, READ, "shell-sessions | sort by start", None, None).await;
    assert_eq!(listed["outcome"], "ok", "{listed}");
    let sessions = &listed["value"]["population"];
    assert_eq!(sessions["total"], 2);
    assert!(sessions["rows"][0]["end"].is_null());
    assert!(sessions["rows"][0]["open"].is_null());
    assert_eq!(
        sessions["rows"][0]["cwds"],
        json!(["/src/tide", "/src/other", "/src/tide/tools"])
    );
    let (_, latest) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"last"})).await;
    assert_eq!(
        latest["result"]["recall"]["session"]["row"]["cwds"],
        json!(["/src/tidepool"])
    );
    let (_, scoped) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last","cwd":"/src/tide"}),
    )
    .await;
    assert_eq!(scoped["outcome"], "ok", "{scoped}");
    let mut actual = ids(&scoped);
    actual.sort();
    assert_eq!(actual, expected);
    assert_eq!(
        scoped["result"]["recall"]["session"]["bounds"],
        "recorded_commands"
    );
    assert_eq!(scoped["result"]["recall"]["inclusive_end"], true);
    let by_source = scoped["result"]["recall"]["by_source"].as_array().unwrap();
    assert_eq!(
        by_source
            .iter()
            .map(|s| s["events"].as_u64().unwrap())
            .sum::<u64>(),
        expected.len() as u64
    );
    let (_, written) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last where cwds ^ /src/tide"}),
    )
    .await;
    assert_eq!(ids(&written), ids(&scoped));
    let (_, during) = query(
        &w,
        READ,
        "commands where during (shell-sessions where cwds ^ /src/tide) at match.when",
        None,
        None,
    )
    .await;
    assert_eq!(during["value"]["population"]["total"], 3, "{during}");
    let (_, containing) = query(
        &w,
        READ,
        "shell-sessions where containing (commands where cwd = /src/tide/tools) at match.when",
        None,
        None,
    )
    .await;
    assert_eq!(
        containing["value"]["population"]["total"], 1,
        "{containing}"
    );
}

#[devkit::test]
async fn recall_last_pages_keep_the_selected_commit_and_equal_start_ties_are_stable(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let mut events = facts(
        "first",
        &[(0, "/src/tide", None), (1, "/src/tide", None)],
        Class::Open,
    );
    events.extend(facts(
        "second",
        &[(0, "/src/other", None), (1, "/src/other", None)],
        Class::Open,
    ));
    let expected_session = events
        .iter()
        .filter(|e| e.event_type == "shell.session")
        .map(|e| e.id.to_string())
        .min()
        .unwrap();
    admit_events(&w, events).await;
    let (_, answer) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"last"})).await;
    assert_eq!(
        answer["result"]["recall"]["session"]["row"]["id"],
        expected_session
    );
    let expected = ids(&answer);
    let (_, first) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last","page-size":2}),
    )
    .await;
    let seq = first["result"]["resolved"]["commit_seq"].clone();
    let mut collected = ids(&first);
    let mut cursor = first["result"]["page"]["cursor"].clone();
    admit_events(&w, facts("later", &[(20, "/src/later", None)], Class::Open)).await;
    while let Some(c) = cursor.as_str() {
        let (_, page) = call_unbounded(
            &w,
            Some(READ),
            json!({"method":"recall","around":"last","page-size":2,"cursor":c}),
        )
        .await;
        assert_eq!(page["result"]["resolved"]["commit_seq"], seq);
        assert_eq!(
            page["result"]["recall"]["session"]["row"]["id"],
            expected_session
        );
        collected.extend(ids(&page));
        cursor = page["result"]["page"]["cursor"].clone();
    }
    assert_eq!(collected, expected);
    let (_, changed) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"last"})).await;
    assert_ne!(
        changed["result"]["recall"]["session"]["row"]["id"],
        expected_session
    );
}

#[devkit::test]
async fn recall_cwd_quotes_paths_and_rejects_incompatible_windows(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let path = "/src/tide (notes) \" where cwds = /else";
    admit_events(&w, facts("box", &[(0, path, None)], Class::Open)).await;
    let (_, answer) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last","cwd":path}),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(
        answer["result"]["recall"]["session"]["row"]["cwds"],
        json!([path])
    );
    for around in [None, Some("yesterday"), Some("2026-09-14T08:00:00Z")] {
        let (_, body) = call_unbounded(
            &w,
            Some(READ),
            json!({"method":"recall","around":around,"cwd":path}),
        )
        .await;
        assert_eq!(body["outcome"], "failed");
        assert!(
            body["failure"]["message"]
                .as_str()
                .unwrap()
                .contains("only to recall last")
        );
    }
    let (_, absent) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last","cwd":"/unmatched"}),
    )
    .await;
    assert_eq!(
        absent["result"]["recall"]["status"],
        "no_known_timed_shell_session"
    );
    assert!(absent["result"]["recall"]["no_data"].is_null());
    let (_, relative) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last","cwd":"relative"}),
    )
    .await;
    assert_eq!(relative["outcome"], "failed");
}

#[devkit::test]
async fn recall_last_never_spans_untimed_or_withheld_readings(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let untimed = Event::build(
        &CommandImported {
            command: "synthetic untimed".into(),
            hostname: "box".into(),
            started_at: None,
            header_elapsed: None,
            paths: vec![],
            n: 0,
        },
        "terminal.zsh",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [3; 32],
        Class::Open,
    )
    .unwrap();
    admit_events(&w, vec![untimed]).await;
    let (_, none) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"last"})).await;
    assert_eq!(
        none["result"]["recall"]["status"],
        "no_known_timed_shell_session"
    );
    assert!(none["result"]["recall"]["by_source"].is_null());
    let (_, counted) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last | count"}),
    )
    .await;
    assert_eq!(counted["result"]["total"], 1, "{counted}");
    assert_eq!(counted["result"]["rows"][0]["count"], 0, "{counted}");
    assert_eq!(
        counted["result"]["recall"]["status"],
        "no_known_timed_shell_session"
    );
    let (_, observations) = query(
        &w,
        READ,
        "events where event_type = command.imported",
        None,
        None,
    )
    .await;
    assert_eq!(observations["value"]["population"]["total"], 1);
    assert!(observations["value"]["population"]["rows"][0]["when"].is_null());
    admit_events(
        &w,
        facts("public", &[(0, "/src/public", None)], Class::Open),
    )
    .await;
    admit_events(
        &w,
        facts("private", &[(20, "/src/private", None)], Class::Guarded),
    )
    .await;
    let (_, hidden) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"last"})).await;
    assert_eq!(hidden["outcome"], "failed", "{hidden}");
    assert!(
        hidden["failure"]["message"]
            .as_str()
            .unwrap()
            .contains("unavailable")
    );
    assert!(!hidden.to_string().contains("/src/private"));
    let (_, visible) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"recall","around":"last"}),
    )
    .await;
    assert_eq!(visible["outcome"], "ok", "{visible}");
    assert_eq!(
        visible["result"]["recall"]["session"]["row"]["cwds"],
        json!(["/src/private"])
    );
}

#[devkit::test]
async fn recall_does_not_write(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit_events(
        &w,
        facts(
            "synthetic",
            &[(0, "/src/tide", None), (1, "/src/tide", Some(0))],
            Class::Open,
        ),
    )
    .await;
    let count = |w: &World| {
        let reads = w.reads.clone();
        async move {
            sqlx::query_as::<_, (i64, i64, i64)>(
                "SELECT (SELECT count(*) FROM core.events),
                        (SELECT count(*) FROM raw.materials),
                        (SELECT value FROM core.counters WHERE name = 'commit_seq')",
            )
            .fetch_one(&reads)
            .await
            .unwrap()
        }
    };
    let before = count(&w).await;
    for request in [
        json!({"method":"recall","around":"last","cwd":"/src/tide","page-size":1}),
        json!({"method":"recall"}),
        json!({"method":"recall","around":"2026-09-14T08:00:00Z"}),
    ] {
        let (_, recall) = call_unbounded(&w, Some(READ), request).await;
        assert_eq!(recall["outcome"], "ok", "{recall}");
        assert_eq!(
            recall["result"]["machine"]["read_as"], recall["result"]["resolved"]["commit_seq"],
            "{recall}"
        );
        assert!(recall["result"]["text"].is_string(), "{recall}");
        assert!(recall["result"]["presentation"]["sections"].is_array());
    }
    assert_eq!(
        count(&w).await,
        before,
        "a recall leaves the store unchanged"
    );
}

#[devkit::test]
async fn saved_recall_and_context_pages_keep_their_clock_and_grants(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let activity = facts(
        "synthetic",
        &[(0, "/src/tide", None), (1, "/src/tide", None)],
        Class::Open,
    );
    let activity_ids = activity.iter().map(|event| event.id).collect::<Vec<_>>();
    admit_events(&w, activity).await;
    save_question(
        &w,
        "remember-tide",
        "recall last where cwds ^ /src/tide",
        &[],
    )
    .await
    .unwrap();
    let (_, first) = query(&w, OPERATOR, "query:remember-tide", Some(1), None).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    let first = &first["value"]["population"];
    assert!(first["recall"].is_object(), "{first}");
    let cursor = first["page"]["cursor"].as_str().unwrap();
    let (_, next) = query(&w, OPERATOR, "query:remember-tide", Some(1), Some(cursor)).await;
    assert_eq!(next["outcome"], "ok", "{next}");
    assert_eq!(next["value"]["population"]["resolved"], first["resolved"]);
    // `recall` presents a saved recall question, page by page.
    let (_, presented) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"recall","around":"query:remember-tide","page-size":1}),
    )
    .await;
    assert_eq!(presented["outcome"], "ok", "{presented}");
    assert!(presented["result"]["text"].is_string(), "{presented}");
    let cursor = presented["result"]["page"]["cursor"].as_str().unwrap();
    let (_, next) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"recall","around":"query:remember-tide","page-size":1,"cursor":cursor}),
    )
    .await;
    assert_eq!(next["outcome"], "ok", "{next}");
    assert!(next["result"]["text"].is_string(), "{next}");
    assert_eq!(next["result"]["resolved"], presented["result"]["resolved"]);
    save_question(&w, "plain-rows", "events | fields id", &[])
        .await
        .unwrap();
    let (_, refused) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"recall","around":"query:plain-rows"}),
    )
    .await;
    assert_eq!(refused["outcome"], "failed", "{refused}");
    assert_eq!(
        refused["failure"]["message"],
        "query:plain-rows is not a recall question; read it with sinexctl 'query:plain-rows'"
    );
    let request = json!({"method":"context","since":"2026-09-14T00:00:00Z","page-size":1});
    let context = assert_activity_context(&w, READ, &request, &activity_ids).await;
    assert_eq!(
        context["result"]["recall"]["to"], context["result"]["resolved"]["now"],
        "an open-ended window and its cursor share one evaluation clock"
    );
    let cursor = context["result"]["page"]["cursor"].as_str().unwrap();
    // A different window is a different question; naming the cursor's own
    // end explicitly is the same window and continues.
    let (_, refused) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"context","since":"2026-09-14T00:00:01Z","page-size":1,"cursor":cursor}),
    )
    .await;
    assert_eq!(refused["outcome"], "failed", "{refused}");
    let (_, same) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"context","since":"2026-09-14T00:00:00Z","until":context["result"]["recall"]["to"],"page-size":1,"cursor":cursor}),
    )
    .await;
    assert_eq!(same["outcome"], "ok", "{same}");
    let (_, changed_grants) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"context","since":"2026-09-14T00:00:00Z","page-size":1,"cursor":cursor}),
    )
    .await;
    assert_eq!(changed_grants["outcome"], "failed", "{changed_grants}");
}

/// Read every page of a context request and check that its rows are exactly
/// the expected activity: saved definitions and presentation bookkeeping are
/// not activity. Returns the first page.
async fn assert_activity_context(
    w: &World,
    caller: &str,
    request: &Value,
    expected: &[EventId],
) -> Value {
    let (_, first) = call_unbounded(w, Some(caller), request.clone()).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    let mut actual = Vec::new();
    let mut page = first.clone();
    loop {
        assert_eq!(page["result"]["resolved"], first["result"]["resolved"]);
        actual.extend(
            page["result"]["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| EventId(uuid::Uuid::parse_str(row["id"].as_str().unwrap()).unwrap())),
        );
        let Some(cursor) = page["result"]["page"]["cursor"].as_str() else {
            break;
        };
        let mut next = request.clone();
        next["cursor"] = json!(cursor);
        page = call_unbounded(w, Some(caller), next).await.1;
        assert_eq!(page["outcome"], "ok", "{page}");
    }
    actual.sort_unstable();
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    assert_eq!(
        actual, expected,
        "activity rows exclude definitions and presentation bookkeeping"
    );
    let digest = &first["result"]["recall"];
    assert!(
        digest["by_source"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["source"] != "query.request"
                && row["source"] != "synthetic.query-definitions")
    );
    assert!(
        digest["latest_by_source"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["event_type"] != "query.saved")
    );
    assert!(
        digest["no_data"]
            .as_array()
            .unwrap()
            .iter()
            .all(|source| { source != "query.request" && source != "synthetic.query-definitions" })
    );
    first
}

#[devkit::test]
async fn recall_context_excludes_saved_definitions_but_inherits_selected_activity_classes(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let activity = facts(
        "public",
        &[(0, "/src/public", None), (1, "/src/public", None)],
        Class::Open,
    );
    let activity_ids = activity.iter().map(|event| event.id).collect::<Vec<_>>();
    admit_events(&w, activity).await;
    let mut definitions = vec![];
    for (index, class) in [Class::Open, Class::Guarded].into_iter().enumerate() {
        let definition = sinex_model::event_types::query::Saved {
            name: format!("synthetic-definition-{index}"),
            query: "events | fields id".into(),
            template: sinex_query::template::parse(
                "events | fields id",
                &sinex_query::Context::utc(jiff::Timestamp::UNIX_EPOCH),
            )
            .unwrap(),
            parameters: vec![],
            by: "synthetic".into(),
            written_at: Timestamp::from_unix_secs(1_789_372_800 + 120 + index as i64).unwrap(),
        };
        definitions.push(
            Event::build(
                &definition,
                "synthetic.query-definitions",
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                *blake3::hash(&serde_json::to_vec(&definition).unwrap()).as_bytes(),
                class,
            )
            .unwrap(),
        );
    }
    let definition_ids = definitions
        .iter()
        .map(|event| event.id.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    admit_events(&w, definitions).await;
    let (_, saved_rows) = query(
        &w,
        READ,
        "events where event_type = query.saved",
        None,
        None,
    )
    .await;
    assert_eq!(saved_rows["outcome"], "ok", "{saved_rows}");
    let saved_rows = saved_rows["value"]["population"]["rows"]
        .as_array()
        .unwrap();
    assert_eq!(
        saved_rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect::<std::collections::BTreeSet<_>>(),
        definition_ids
    );
    assert!(
        saved_rows
            .iter()
            .any(|row| row["payload"]["withheld"] == "guarded")
    );
    assert!(
        saved_rows
            .iter()
            .any(|row| row["payload"]["query"] == "events | fields id")
    );
    let request = json!({"method":"context","since":"2026-09-14T00:00:00Z","until":"2026-09-14T09:00:00Z","page-size":1});
    assert_activity_context(&w, READ, &request, &activity_ids).await;
    let private = facts(
        "private",
        &[(2, "/src/private-activity", None)],
        Class::Guarded,
    );
    let private_ids = private.iter().map(|event| event.id).collect::<Vec<_>>();
    admit_events(&w, private).await;
    // A reader sees that guarded activity exists without its content.
    let (_, hidden) = call_unbounded(&w, Some(READ), request.clone()).await;
    assert_eq!(hidden["outcome"], "ok", "{hidden}");
    assert!(!hidden.to_string().contains("/src/private-activity"));
    let mut expected = activity_ids.clone();
    expected.extend(private_ids);
    let permitted = assert_activity_context(&w, OPERATOR, &request, &expected).await;
    assert!(permitted.to_string().contains("private"));
}

#[devkit::test]
async fn a_stored_recall_cursor_keeps_the_callers_grants(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit_events(
        &w,
        facts(
            "synthetic-private",
            &[(0, "/src/private", None), (1, "/src/private", None)],
            Class::Guarded,
        ),
    )
    .await;
    let (_, first) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"recall","around":"last","page-size":1}),
    )
    .await;
    assert_eq!(first["outcome"], "ok", "{first}");
    let cursor = first["result"]["page"]["cursor"].as_str().unwrap();
    let (_, other) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"last","page-size":1,"cursor":cursor}),
    )
    .await;
    assert_eq!(other["outcome"], "failed", "{other}");
    assert!(!other.to_string().contains("synthetic-private"));
}

#[devkit::test]
async fn period_recall_reads_the_exact_latest_event_for_each_source(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let older = command("earlier timestamp", 0);
    let a = command("first tied timestamp", 1);
    let b = command("second tied timestamp", 1);
    let mut b = b.payload_as::<CommandExecuted>().unwrap();
    b.native_id = "independent-tied-reading".into();
    let b = Event::build(
        &b,
        &a.source,
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [1; 32],
        Class::Guarded,
    )
    .unwrap();
    let latest = a.id.max(b.id).to_string();
    let earlier = older.id.to_string();
    admit_events(&w, vec![older, a, b]).await;

    let (_, whole) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"2026-09-14","page-size":1}),
    )
    .await;
    assert_eq!(whole["outcome"], "ok", "{whole}");
    assert_eq!(whole["result"]["total"], 3);
    assert_eq!(whole["result"]["recall"]["by_source"][0]["events"], 3);
    let row = &whole["result"]["recall"]["latest_by_source"][0];
    assert_eq!(row["id"], latest);
    assert_eq!(row["payload"]["withheld"], "guarded");
    assert_eq!(row["payload"].as_object().unwrap().len(), 1);

    let (_, limited) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":"2026-09-14 | sort by when | limit 1 | fields id"}),
    )
    .await;
    assert_eq!(limited["outcome"], "ok", "{limited}");
    assert_eq!(limited["result"]["total"], 1);
    assert_eq!(limited["result"]["recall"]["by_source"][0]["events"], 1);
    let row = &limited["result"]["recall"]["latest_by_source"][0];
    assert_eq!(row["id"], earlier);
    assert_eq!(row["payload"]["command"], "earlier timestamp");
}

#[devkit::test]
async fn recall_census_keeps_the_cut_across_admission_and_archive(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut old = command("outside the window", -2 * 24 * 60);
    old.source = "synthetic.older".into();
    let old_id = old.id;
    let untimed = Event::build(
        &CommandImported {
            command: "event of unknown time".into(),
            hostname: "fixture".into(),
            started_at: None,
            header_elapsed: None,
            paths: vec![],
            n: 0,
        },
        "synthetic.untimed",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [1; 32],
        Class::Open,
    )
    .unwrap();
    let first = command("inside the window", 0);
    let second = command("also inside the window", 1);
    let mut expected = vec![first.id.to_string(), second.id.to_string()];
    expected.sort();
    admit_events(&w, vec![old, untimed, first, second]).await;
    let cut = sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
        .await
        .unwrap();
    let moment = "2026-09-14T08:00:00Z ±15m";
    let historical = format!("{moment} | as of seq {cut}");
    let request = json!({"method":"recall", "around":historical, "page-size":1});
    let (_, initial) = call_unbounded(&w, Some(READ), request.clone()).await;
    assert_eq!(initial["outcome"], "ok", "{initial}");
    let initial_account = &initial["result"]["recall"];
    let unknown = json!(["synthetic.older", "synthetic.untimed"]);
    assert_eq!(initial_account["no_data"], unknown);
    assert_eq!(initial_account["by_source"][0]["source"], "terminal.atuin");
    assert_eq!(initial_account["by_source"][0]["events"], 2);
    assert!(
        initial["result"]["text"]
            .as_str()
            .unwrap()
            .contains("coverage is unknown")
    );

    let mut late = command("first from a new source, backdated", 2);
    late.source = "synthetic.late".into();
    let late_id = late.id.to_string();
    let mut newer_old = command("newer reading from the old source", 3 * 24 * 60);
    newer_old.source = "synthetic.older".into();
    let newer_old_id = newer_old.id;
    admit_events(&w, vec![late, newer_old]).await;
    for id in [old_id, newer_old_id] {
        let (_, archive) = surface::rows_as(
            &w,
            OPERATOR,
            surface::lifecycle_request(format!("sinex:ev/{id}"), "archive"),
        )
        .await;
        assert_eq!(archive["outcome"], "ok", "{archive}");
    }

    let cursor = initial["result"]["page"]["cursor"].as_str().unwrap();
    let mut next_request = request.clone();
    next_request["cursor"] = json!(cursor);
    let (_, next) = call_unbounded(&w, Some(READ), next_request).await;
    assert_eq!(next["outcome"], "ok", "{next}");
    assert_eq!(next["result"]["resolved"], initial["result"]["resolved"]);
    assert_eq!(next["result"]["recall"], *initial_account);
    let mut paged = ids(&initial);
    paged.extend(ids(&next));
    paged.sort();
    assert_eq!(paged, expected);
    let (_, repeated) = call_unbounded(&w, Some(READ), request).await;
    assert_eq!(repeated["result"]["recall"], *initial_account);

    let (_, current) = call_unbounded(
        &w,
        Some(READ),
        json!({
            "method": "recall", "around": "2026-09-14"
        }),
    )
    .await;
    assert_eq!(current["outcome"], "ok", "{current}");
    assert_eq!(
        current["result"]["recall"]["no_data"],
        json!(["synthetic.untimed"])
    );
    expected.push(late_id);
    expected.sort();
    let mut current_ids = ids(&current);
    current_ids.sort();
    assert_eq!(current_ids, expected);

    let (_, restore) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(format!("sinex:ev/{old_id}"), "restore"),
    )
    .await;
    assert_eq!(restore["outcome"], "ok", "{restore}");
    let (_, restored) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":moment})).await;
    assert_eq!(restored["result"]["recall"]["no_data"], unknown);
}

#[devkit::test]
async fn archived_parent_recall_is_an_explicit_historical_preview(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let events = facts(
        "synthetic",
        &[(0, "/src/tide", None), (1, "/src/tide", None)],
        Class::Open,
    );
    let original = events
        .iter()
        .find(|event| event.event_type == "command.executed")
        .unwrap()
        .id;
    admit_events(&w, events).await;
    let before = sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
        .await
        .unwrap();
    let (_, live_recall) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"last"})).await;
    assert_eq!(live_recall["outcome"], "ok", "{live_recall}");
    assert!(live_recall["result"]["historical_preview"].is_null());
    let (_, archived) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(format!("sinex:ev/{original}"), "archive"),
    )
    .await;
    assert_eq!(archived["outcome"], "ok", "{archived}");
    let packs: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='context.pack'")
            .fetch_one(&w.reads)
            .await
            .unwrap();
    let (_, historical) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"recall","around":format!("last | as of seq {before}"),"page-size":1}),
    )
    .await;
    assert_eq!(historical["outcome"], "ok", "{historical}");
    assert_eq!(
        historical["result"]["historical_preview"]["materialized"],
        false
    );
    assert_eq!(historical["result"]["resolved"]["commit_seq"], before);
    assert_eq!(historical["result"]["machine"]["read_as"], before);
    assert_eq!(historical["result"]["machine"]["historical_preview"], true);
    assert!(
        historical["result"]["historical_preview"]["raw_citations"]
            .as_array()
            .unwrap()
            .contains(&json!(format!("sinex:ev/{original}")))
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM core.events WHERE event_type='context.pack'"
        )
        .fetch_one(&w.reads)
        .await
        .unwrap(),
        packs
    );
    let cursor = historical["result"]["page"]["cursor"].as_str().unwrap();
    let (_,next) = call_unbounded(&w,Some(READ),json!({"method":"recall","around":format!("last | as of seq {before}"),"page-size":1,"cursor":cursor})).await;
    assert_eq!(next["outcome"], "ok", "{next}");
    assert_eq!(next["result"]["resolved"], historical["result"]["resolved"]);
    let (_, current) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"last"})).await;
    assert_eq!(current["outcome"], "ok", "{current}");
    assert!(current["result"]["historical_preview"].is_null());
}

#[devkit::test]
async fn a_stored_work_resume_card_is_shared_by_brief_and_machine_without_recomputation(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::event_types::{activity::CitedReading, work::ContextPack};
    let w = world(db).await;
    let mut failed = command("synthetic failing check", 0);
    failed.payload["exit_code"] = json!(1);
    let reading = CitedReading {
        event: failed.id,
        record: "synthetic-check".into(),
        event_type: failed.event_type.clone(),
        source: failed.source.clone(),
    };
    admit_events(&w, vec![failed.clone()]).await;
    let position = sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
        .await
        .unwrap();
    let pack = derived(
        &ContextPack {
            evaluated_at: Some(Timestamp::now()),
            day_setting: Some("04:00:00 UTC".into()),
            producer_versions: None,
            read_as: Some(position),
            analysis: None,
            pack: "resume:synthetic-objective".into(),
            episode: "synthetic-objective".into(),
            at: failed.ts_orig.at.unwrap(),
            stated_goal: None,
            trail: vec![reading.clone()],
            last_edit: None,
            last_edit_path: None,
            open_failures: vec![reading],
            coverage: vec!["check revision and identity were not recorded".into()],
            profile: "resume/v1".into(),
        },
        "context.packs",
        [&failed],
    )
    .unwrap();
    let citation = format!("sinex:ev/{}", pack.id);
    admit_events(&w, vec![pack]).await;
    let (_, first) = call_unbounded(&w, Some(READ), json!({"method":"brief","day":citation})).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    assert_eq!(first["result"]["context_pack"], citation);
    assert_eq!(
        first["result"]["presentation"]["context"]["citation"],
        citation
    );
    assert_eq!(
        first["result"]["presentation"]["context"]["as_of"],
        position
    );
    assert!(
        first["result"]["text"]
            .as_str()
            .unwrap()
            .contains("Unresolved recorded check failure")
    );
    let (_, second) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"brief","day":citation,"bytes":10000}),
    )
    .await;
    assert_eq!(second["result"]["context_pack"], citation);
    let mut conn = w.reads.acquire().await.unwrap();
    assert_eq!(
        sinex_store::live::of_types(&mut conn, &["context.pack".into()])
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        sinex_store::live::of_types(&mut conn, &["analysis.request".into()])
            .await
            .unwrap()
            .is_empty()
    );
}
