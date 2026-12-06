use super::*;

#[devkit::test]
async fn moment_notes_are_authored_material_records_recalled_by_number_and_visibility(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(
        &w,
        &["synthetic marked command", "synthetic next command"],
        0,
    )
    .await;
    let (_, denied) = surface::rows_as(&w, READ, moment_request(json!({"text":"synthetic"}))).await;
    assert_eq!(denied["outcome"], "error");
    let (status, _) =
        surface::rows_as(&w, AGENT, moment_request(json!({"text":"synthetic"}))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let mut citations = Vec::new();
    for (at, note) in [
        ("2026-09-14T08:00:00Z", "synthetic first mark"),
        ("2026-09-14T08:01:00Z", "synthetic second mark"),
    ] {
        let (_, answer) = surface::rows_as(
            &w,
            OPERATOR,
            moment_request(json!({"text":note,"at":at,"cwd":"/src/tide"})),
        )
        .await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(
            answer["value"]["steps"][0]["outcome"]["status"], "done",
            "{answer}"
        );
        citations
            .push(answer["value"]["steps"][0]["outcome"]["reply"]["reply"]["citation"].clone());
    }
    let (_, shown) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"show","reference":citations[0]}),
    )
    .await;
    assert_eq!(shown["result"]["event"]["payload"]["by"], "operator");
    assert_eq!(shown["result"]["event"]["time_quality"], "operator");
    for (around, note) in [
        ("mark", "synthetic second mark"),
        ("mark 2", "synthetic first mark"),
    ] {
        let (_, answer) = call_unbounded(
            &w,
            Some(OPERATOR),
            json!({"method":"recall","around":around}),
        )
        .await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(answer["result"]["recall"]["mark"]["payload"]["text"], note);
    }
    let (_, archived) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(citations[1].as_str().unwrap(), "archive"),
    )
    .await;
    assert_eq!(archived["outcome"], "ok", "{archived}");
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"recall","around":"mark"}),
    )
    .await;
    assert_eq!(
        answer["result"]["recall"]["mark"]["payload"]["text"],
        "synthetic first mark"
    );
    let (_, ungranted) =
        call_unbounded(&w, Some(READ), json!({"method":"recall","around":"mark"})).await;
    assert_eq!(
        ungranted["result"]["recall"]["status"],
        "no_known_moment_mark"
    );
}

#[devkit::test]
async fn saved_queries_bind_parameters_and_replace_definitions_through_admission(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["synthetic first", "synthetic second"], 0).await;
    save_question(
        &w,
        "in-directory",
        "events where event_type = command.executed AND payload.cwd = $directory | count",
        &["directory:text"],
    )
    .await
    .unwrap();
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"query","query":"query:in-directory(directory=\"/src/tide\")"}),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(answer["result"]["rows"][0]["count"], 2);
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"query","query":"query:in-directory(directory=\"x or source exists\")"}),
    )
    .await;
    assert_eq!(answer["result"]["rows"][0]["count"], 0);
    let (_, answer) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"query","query":"query:in-directory(directory=x)"}),
    )
    .await;
    assert_eq!(answer["outcome"], "failed");
    save_question(
        &w,
        "in-directory",
        "events where source = $source | count",
        &["source:text"],
    )
    .await
    .unwrap();
    let (_, answer) = call_unbounded(&w, Some(OPERATOR), json!({"method":"query-list"})).await;
    assert_eq!(answer["result"]["queries"].as_array().unwrap().len(), 1);
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"query","query":"query:in-directory(source=terminal.atuin)"}),
    )
    .await;
    assert_eq!(answer["result"]["rows"][0]["count"], 2);
}

#[devkit::test]
async fn context_windows_count_back_from_the_end_and_timeline_uses_the_same_query_rows(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(
        &w,
        &["synthetic before", "synthetic within", "synthetic end"],
        0,
    )
    .await;
    for since in ["60s", "2026-09-14T08:01:00Z"] {
        let (_, answer) = call_unbounded(
            &w,
            Some(READ),
            json!({"method":"context","since":since,"until":"2026-09-14T08:02:00Z"}),
        )
        .await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(answer["result"]["total"], 1);
        assert_eq!(
            answer["result"]["rows"][0]["payload"]["command"],
            "synthetic within"
        );
        assert!(answer["result"]["recall"]["citation"].is_string());
        assert_eq!(
            answer["result"]["recall"]["latest_by_source"][0]["payload"]["command"],
            "synthetic within"
        );
    }
    let (_,a) = call_unbounded(&w,Some(READ),json!({"method":"timeline","query":"where source = terminal.atuin AND when >= 2026-09-14T08:01:00Z"})).await;
    let (_,b) = call_unbounded(&w,Some(READ),json!({"method":"query","query":"events where source = terminal.atuin AND when >= 2026-09-14T08:01:00Z"})).await;
    assert_eq!(a["result"]["rows"], b["result"]["rows"]);
    assert_eq!(a["result"]["total"], 2);
    let (_,completion) = call_unbounded(&w,Some(READ),json!({"method":"query-complete","query":"events where event_type = command.executed AND payload.dur"})).await;
    assert_eq!(
        completion["result"]["fields"][0]["name"],
        "payload.duration_ns"
    );
}

#[devkit::test]
async fn time_citations_follow_replaced_spans_and_recall_includes_states_already_holding(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let parent = command("synthetic spanning parent", 0);
    let start = Timestamp::from_unix_secs(1_789_372_800).unwrap();
    let end = Timestamp::from_unix_secs(1_789_376_400).unwrap();
    let mut session = sinex_model::Event::build(
        &sinex_model::event_types::ShellSession {
            host: "synthetic".into(),
            started_at: start,
            ended_at: end,
            end_is_lower_bound: false,
            day: "2026-09-14".into(),
            commands: 1,
            failed: 0,
            cwds: vec!["/src/tide".into()],
        },
        "synthetic.sessions",
        Origin::Derived {
            parents: vec![parent.id],
        },
        ReadingOrder(1),
        [1; 32],
        Class::Open,
    )
    .unwrap();
    let first_id = session.id;
    admit_events(&w, vec![parent, session.clone()]).await;
    let reference = "sinex:at/2026-09-14T08:30:00Z/shell.session";
    let (_, shown) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"show","reference":reference}),
    )
    .await;
    assert_eq!(shown["outcome"], "ok", "{shown}");
    assert_eq!(shown["result"]["event"]["id"], first_id.to_string());
    let (_, context) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"context","since":"2026-09-14T08:30:00Z","until":"2026-09-14T08:31:00Z"}),
    )
    .await;
    assert_eq!(context["outcome"], "ok", "{context}");
    assert_eq!(context["result"]["total"], 1);
    session.id = sinex_model::EventId::new();
    session.reading_order = ReadingOrder(2);
    session.record_hash = [2; 32];
    session.payload["ended_at"] = json!(Timestamp::from_unix_secs(1_789_380_000).unwrap());
    let second_id = session.id;
    admit_events(&w, vec![session]).await;
    let (_, shown) = call_unbounded(
        &w,
        Some(READ),
        json!({"method":"show","reference":reference}),
    )
    .await;
    assert_eq!(shown["outcome"], "ok", "{shown}");
    assert_eq!(shown["result"]["event"]["id"], second_id.to_string());
    let (_,window) = call_unbounded(&w,Some(READ),json!({"method":"show","reference":"sinex:window/2026-09-14T08:30:00Z/2026-09-14T08:31:00Z"})).await;
    assert_eq!(window["outcome"], "ok", "{window}");
    assert_eq!(window["result"]["total"], 1);
    assert_eq!(window["result"]["rows"][0]["id"], second_id.to_string());
}

#[devkit::test]
async fn replacing_a_saved_definition_invalidates_its_previous_continuation(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(
        &w,
        &["synthetic one", "synthetic two", "synthetic three"],
        0,
    )
    .await;
    save_question(
        &w,
        "paged",
        "events where event_type = command.executed AND payload.cwd = $directory | fields id",
        &["directory:text"],
    )
    .await
    .unwrap();
    let (_, page) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"query","query":"query:paged(directory=\"/src/tide\")","page-size":1}),
    )
    .await;
    assert_eq!(page["outcome"], "ok", "{page}");
    let cursor = page["result"]["page"]["cursor"].clone();
    assert!(cursor.is_string());
    save_question(&w,"paged","events where event_type = command.executed AND payload.cwd = $directory | sort by when desc | fields id",&["directory:text"]).await.unwrap();
    let (_,continued) = call_unbounded(&w,Some(OPERATOR),json!({"method":"query","query":"query:paged(directory=\"/src/tide\")","page-size":1,"cursor":cursor})).await;
    assert_eq!(continued["outcome"], "failed", "{continued}");
}

#[devkit::test]
async fn context_digest_keeps_the_latest_observation_of_each_source_beyond_the_page(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let first = command("synthetic busy first", 0);
    let mut other = command("synthetic other source", 1);
    other.source = "synthetic.other".into();
    let last = command("synthetic busy latest", 2);
    admit_events(&w, vec![first, other, last]).await;
    let (_,answer) = call_unbounded(&w,Some(READ),json!({"method":"context","since":"2026-09-14T08:00:00Z","until":"2026-09-14T08:03:00Z","page-size":1})).await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(answer["result"]["rows"].as_array().unwrap().len(), 1);
    assert_eq!(answer["result"]["total"], 3);
    let digest = answer["result"]["recall"]["latest_by_source"]
        .as_array()
        .unwrap();
    assert_eq!(digest.len(), 2);
    assert!(
        digest
            .iter()
            .any(|r| r["payload"]["command"] == "synthetic busy latest")
    );
    assert!(
        digest
            .iter()
            .any(|r| r["payload"]["command"] == "synthetic other source")
    );
}

#[devkit::test]
async fn recall_page_counts_groups_separately_from_source_rows(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut other = command("synthetic other source", 1);
    other.source = "synthetic.other".into();
    admit_events(
        &w,
        vec![
            command("synthetic first", 0),
            other,
            command("synthetic last", 2),
        ],
    )
    .await;
    let (_, answer) = call_unbounded(
        &w,
        Some(READ),
        json!({
            "method": "query",
            "query": "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z | group by source | agg count",
            "page-size": 1,
        }),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let result = &answer["result"];
    assert_eq!(result["rows"].as_array().unwrap().len(), 1);
    assert_eq!(result["total"], 2);
    let sources = result["recall"]["by_source"].as_array().unwrap();
    assert_eq!(
        sources
            .iter()
            .map(|s| s["events"].as_i64().unwrap())
            .sum::<i64>(),
        3,
    );
}

#[devkit::test]
async fn recall_digest_obeys_row_filters_and_limits(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = command("synthetic first", 0);
    let mut other = command("synthetic excluded", 1);
    other.source = "synthetic.other".into();
    let last = command("synthetic last", 2);
    admit_events(&w, vec![first, other, last]).await;
    for (suffix, count, command) in [
        ("", 2, "synthetic last"),
        (
            " | sort by when | limit 1 | fields id",
            1,
            "synthetic first",
        ),
        (" | count", 2, "synthetic last"),
    ] {
        let query = format!(
            "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z where source = terminal.atuin{suffix}"
        );
        let (_, answer) =
            call_unbounded(&w, Some(READ), json!({"method":"query","query":query})).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        let account = &answer["result"]["recall"];
        assert_eq!(account["by_source"].as_array().unwrap().len(), 1);
        assert_eq!(account["by_source"][0]["source"], "terminal.atuin");
        assert_eq!(account["by_source"][0]["events"], count);
        assert_eq!(account["latest_by_source"].as_array().unwrap().len(), 1);
        assert_eq!(
            account["latest_by_source"][0]["payload"]["command"],
            command
        );
    }
}

#[devkit::test]
async fn recall_digest_breaks_timestamp_ties_by_event_id(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = command("synthetic tied first", 1);
    let mut second = command("synthetic tied second", 2);
    second.ts_orig = first.ts_orig;
    second.payload["started_at"] = first.payload["started_at"].clone();
    let latest = first.id.0.max(second.id.0);
    admit_events(&w, vec![second, first]).await;
    let (_, answer) = call_unbounded(
        &w,
        Some(READ),
        json!({
            "method": "query",
            "query": "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z"
        }),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let account = &answer["result"]["recall"];
    assert_eq!(account["by_source"][0]["events"], 2);
    assert_eq!(account["latest_by_source"][0]["id"], json!(latest));
}

#[devkit::test]
async fn ambiguous_saved_names_do_not_block_other_saved_questions(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["synthetic command"], 0).await;
    let first = command("synthetic parent", 1);
    let record = sinex_model::Event::build(
        &sinex_model::event_types::query::Saved {
            name: "clash".into(),
            query: "events | count".into(),
            template: sinex_query::template::parse(
                "events | count",
                &sinex_query::Context::utc(jiff::Timestamp::UNIX_EPOCH),
            )
            .unwrap(),
            parameters: vec![],
            by: "synthetic other author".into(),
            written_at: Timestamp::now(),
        },
        "query.request",
        Origin::Record {
            location: sinex_model::RecordLocation {
                material: sinex_model::MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [7; 32],
        Class::Guarded,
    )
    .unwrap();
    admit_events(&w, vec![first, record]).await;
    for (name, query, parameters) in [
        ("clash", "events | count", vec![]),
        (
            "usable",
            "events where event_type = command.executed | count",
            vec![],
        ),
        (
            "by-source",
            "events where source = $source | count",
            vec!["source:text"],
        ),
        (
            "indirect",
            "query:by-source(source=$source)",
            vec!["source:text"],
        ),
    ] {
        save_question(&w, name, query, &parameters).await.unwrap();
    }
    for query in [
        "events where event_type = command.executed | count",
        "query:usable",
        " QUERY : usable ",
        "QUERY:usable",
        "query :usable",
        "query:indirect(source=terminal.atuin)",
    ] {
        let (_, answer) =
            call_unbounded(&w, Some(OPERATOR), json!({"method":"query","query":query})).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(answer["result"]["rows"][0]["count"], 2);
    }
    for query in [
        "query:clash@operator",
        "query:\"clash@synthetic other author\"",
    ] {
        let (_, answer) =
            call_unbounded(&w, Some(OPERATOR), json!({"method":"query", "query":query})).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
    }
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"query", "query":"query:clash@missing"}),
    )
    .await;
    assert_eq!(answer["outcome"], "failed", "{answer}");
    save_question(&w, "qualified", "query:clash@operator", &[])
        .await
        .unwrap();
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"query", "query":"query:qualified"}),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let (_, listed) = call_unbounded(&w, Some(OPERATOR), json!({"method":"query-list"})).await;
    assert_eq!(listed["outcome"], "ok", "{listed}");
    let clashes: Vec<_> = listed["result"]["queries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|q| q["name"] == "clash")
        .collect();
    assert_eq!(clashes.len(), 2);
    assert_ne!(clashes[0]["by"], clashes[1]["by"]);
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"query","query":"query:clash"}),
    )
    .await;
    assert_eq!(answer["outcome"], "failed");
    assert!(
        answer["failure"]["message"]
            .as_str()
            .unwrap()
            .contains("several authors")
    );
}

#[devkit::test]
async fn saving_parameterized_questions_refuses_invalid_fields_and_stages(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    for query in [
        "events where missing = $source",
        "events where source = $source | fields missing",
        "events where source = $source | group by source | count | where missing > 0",
    ] {
        let error = save_question(&w, "invalid", query, &["source:text"])
            .await
            .unwrap_err();
        assert_eq!(
            error.kind,
            command_surface::FailureKind::UnknownField,
            "{error:?}"
        );
    }
    let (_, listed) = call_unbounded(&w, Some(OPERATOR), json!({"method":"query-list"})).await;
    assert_eq!(listed["result"]["queries"], json!([]));
}

#[devkit::test]
async fn nested_saved_query_literals_are_validated_before_admission(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    save_question(
        &w,
        "by-class",
        "events where class = $class | count",
        &["class:text"],
    )
    .await
    .unwrap();
    for (query, kind) in [
        (
            "query:by-class(class=unknown)",
            command_surface::FailureKind::InvalidQuery,
        ),
        (
            r#"query:by-class(class="unknown")"#,
            command_surface::FailureKind::BadValue,
        ),
    ] {
        let error = save_question(&w, "invalid-literal", query, &[])
            .await
            .unwrap_err();
        assert_eq!(error.kind, kind, "{error:?}");
        let (_, listed) = call_unbounded(&w, Some(OPERATOR), json!({"method":"query-list"})).await;
        assert_eq!(listed["result"]["queries"].as_array().unwrap().len(), 1);
    }
    for query in [
        "query:by-class(class=guarded)",
        r#"query:by-class(class="guarded")"#,
    ] {
        save_question(&w, "valid-literal", query, &[])
            .await
            .unwrap();
        let (_, listed) = call_unbounded(&w, Some(OPERATOR), json!({"method":"query-list"})).await;
        assert_eq!(listed["result"]["queries"].as_array().unwrap().len(), 2);
    }
}

#[devkit::test]
async fn indexed_word_candidates_obey_each_api_callers_grants(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut guarded = command("apiwordneedle guarded", 1);
    guarded.class = Class::Guarded;
    admit_events(
        &w,
        vec![
            command("apiwordneedle open", 0),
            guarded,
            command("unrelated", 2),
        ],
    )
    .await;
    for (token, expected) in [(READ, 1), (AGENT, 1), (OPERATOR, 2)] {
        let (_, answer) = call_unbounded(
            &w,
            Some(token),
            json!({"method":"query","query":"apiwordneedle"}),
        )
        .await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(answer["result"]["total"], expected, "{answer}");
        assert_eq!(
            answer["result"]["rows"].as_array().unwrap().len(),
            expected as usize
        );
    }
}

#[devkit::test]
async fn moment_note_retry_preserves_original_context_and_committed_identity(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let body = moment_request(json!({
        "text":"", "at":"2026-09-14T08:00:00.123456789Z", "cwd":"/src/tide",
        "command":"printf synthetic", "app":"synthetic-terminal", "title":"synthetic title",
        "command_record":"synthetic-command", "focus_record":"synthetic-focus"
    }));
    let (status, first) = surface::rows_as(&w, OPERATOR, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let receipt = &first["value"]["steps"][0]["outcome"]["reply"]["reply"];
    assert!(receipt["event"].is_string(), "{first}");
    let (_, shown) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"show","reference":receipt["citation"]}),
    )
    .await;
    let event = &shown["result"]["event"];
    assert_eq!(event["event_type"], "operator.mark");
    assert_eq!(event["time_quality"], "operator");
    let payload = &event["payload"];
    for field in [
        "text",
        "at",
        "cwd",
        "command",
        "app",
        "title",
        "command_record",
        "focus_record",
    ] {
        assert_eq!(
            payload[field], body["arguments"]["steps"][0][field],
            "{field}: {shown}"
        );
    }
    assert_eq!(payload["by"], "operator");
    let (_, repeated) = surface::rows_as(&w, OPERATOR, body.clone()).await;
    assert_eq!(
        repeated["value"]["steps"], first["value"]["steps"],
        "{repeated}"
    );
    let mut conn = w.reads.acquire().await.unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='operator.mark'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(count, 1);
    let mut changed = body;
    changed["arguments"]["steps"][0]["text"] = json!("changed");
    let (_, conflict) = surface::rows_as(&w, OPERATOR, changed).await;
    assert_eq!(conflict["error"]["kind"], "conflict", "{conflict}");
}
