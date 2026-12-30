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
    let (_, shown) = read_event(&w, OPERATOR, citations[0].as_str().unwrap()).await;
    assert_eq!(event(&shown)["payload"]["by"], "operator");
    assert_eq!(event(&shown)["time_quality"], "operator");
    for (around, note) in [
        ("mark", "synthetic second mark"),
        ("mark 2", "synthetic first mark"),
    ] {
        let (_, answer) = recall(&w, OPERATOR, json!({"selection":around})).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(
            answer["value"]["population"]["recall"]["mark"]["payload"]["text"],
            note
        );
    }
    // No activity matches. The historical mark still anchors the selection,
    // but only for the reader who can see it.
    let cut = sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
        .await
        .unwrap();
    let marked = json!({"selection":format!("mark | where source = synthetic.missing | fields source | as of seq {cut}")});
    let (_, latest) = read_event(&w, OPERATOR, citations[1].as_str().unwrap()).await;
    let mark_id = event(&latest)["id"].as_str().unwrap();
    let (_, anchored) = recall(&w, OPERATOR, marked.clone()).await;
    assert_eq!(
        pack(&anchored)["historical_preview"]["raw_citations"],
        json!([format!("sinex:ev/{mark_id}")]),
        "{anchored}"
    );
    let (_, hidden) = recall(&w, READ, marked).await;
    assert_eq!(
        pack(&hidden)["historical_preview"]["raw_citations"],
        json!([]),
        "{hidden}"
    );
    assert_eq!(pack(&hidden)["producer_versions"], json!([]));
    let (_, archived) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(citations[1].as_str().unwrap(), "archive"),
    )
    .await;
    assert_eq!(archived["outcome"], "ok", "{archived}");
    let (_, answer) = recall(&w, OPERATOR, json!({"selection":"mark"})).await;
    assert_eq!(
        answer["value"]["population"]["recall"]["mark"]["payload"]["text"],
        "synthetic first mark"
    );
    let (_, ungranted) = recall(&w, READ, json!({"selection":"mark"})).await;
    assert_eq!(
        ungranted["value"]["population"]["recall"]["status"],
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
    let (_, answer) = query(
        &w,
        OPERATOR,
        "query:in-directory(directory=\"/src/tide\")",
        None,
        None,
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(answer["value"]["population"]["rows"][0]["count"], 2);
    let (_, answer) = query(
        &w,
        OPERATOR,
        "query:in-directory(directory=\"x or source exists\")",
        None,
        None,
    )
    .await;
    assert_eq!(answer["value"]["population"]["rows"][0]["count"], 0);
    let (_, answer) = query(&w, READ, "query:in-directory(directory=x)", None, None).await;
    assert_eq!(answer["outcome"], "error");
    save_question(
        &w,
        "in-directory",
        "events where source = $source | count",
        &["source:text"],
    )
    .await
    .unwrap();
    let (_, answer) = operation(&w, OPERATOR, "saved", json!({}), None).await;
    assert_eq!(answer["value"]["queries"].as_array().unwrap().len(), 1);
    let (_, answer) = query(
        &w,
        OPERATOR,
        "query:in-directory(source=terminal.atuin)",
        None,
        None,
    )
    .await;
    assert_eq!(answer["value"]["population"]["rows"][0]["count"], 2);
}

#[devkit::test]
async fn recall_windows_hold_their_bounds_and_completion_names_payload_fields(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(
        &w,
        &["synthetic before", "synthetic within", "synthetic end"],
        0,
    )
    .await;
    for window in [
        "sinex:window/2026-09-14T08:01:00Z/2026-09-14T08:02:00Z",
        "2026-09-14T08:01:30Z ±30s",
    ] {
        let (_, answer) = recall(&w, READ, json!({"selection":window})).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        let population = &answer["value"]["population"];
        assert_eq!(population["total"], 1, "{window}");
        assert_eq!(
            population["rows"][0]["payload"]["command"],
            "synthetic within"
        );
        assert!(population["recall"]["citation"].is_string());
        assert_eq!(
            population["recall"]["latest_by_source"][0]["payload"]["command"],
            "synthetic within"
        );
    }
    let (_, completion) = operation(
        &w,
        READ,
        "complete",
        json!({"query":"events where event_type = command.executed AND payload.dur"}),
        None,
    )
    .await;
    assert_eq!(
        completion["value"]["fields"][0]["name"],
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
            session: None,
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
    let (_, shown) = read_event(&w, READ, reference).await;
    assert_eq!(shown["outcome"], "ok", "{shown}");
    assert_eq!(event(&shown)["id"], first_id.to_string());
    let (_, context) = recall(
        &w,
        READ,
        json!({"selection":"sinex:window/2026-09-14T08:30:00Z/2026-09-14T08:31:00Z"}),
    )
    .await;
    assert_eq!(context["outcome"], "ok", "{context}");
    assert_eq!(context["value"]["population"]["total"], 1);
    session.id = sinex_model::EventId::new();
    session.reading_order = ReadingOrder(2);
    session.record_hash = [2; 32];
    session.payload["ended_at"] = json!(Timestamp::from_unix_secs(1_789_380_000).unwrap());
    let second_id = session.id;
    admit_events(&w, vec![session]).await;
    let (_, shown) = read_event(&w, READ, reference).await;
    assert_eq!(shown["outcome"], "ok", "{shown}");
    assert_eq!(event(&shown)["id"], second_id.to_string());
    let (_, window) = query(
        &w,
        READ,
        "sinex:window/2026-09-14T08:30:00Z/2026-09-14T08:31:00Z",
        None,
        None,
    )
    .await;
    assert_eq!(window["outcome"], "ok", "{window}");
    assert_eq!(window["value"]["population"]["total"], 1);
    assert_eq!(
        window["value"]["population"]["rows"][0]["id"],
        second_id.to_string()
    );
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
    let (_, page) = query(
        &w,
        OPERATOR,
        "query:paged(directory=\"/src/tide\")",
        Some(1),
        None,
    )
    .await;
    assert_eq!(page["outcome"], "ok", "{page}");
    let cursor = page["value"]["population"]["page"]["cursor"]
        .as_str()
        .unwrap();
    save_question(&w,"paged","events where event_type = command.executed AND payload.cwd = $directory | sort by when desc | fields id",&["directory:text"]).await.unwrap();
    let (_, continued) = query(
        &w,
        OPERATOR,
        "query:paged(directory=\"/src/tide\")",
        Some(1),
        Some(cursor),
    )
    .await;
    assert_eq!(continued["outcome"], "error", "{continued}");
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
    let (_, answer) = recall(
        &w,
        READ,
        json!({"selection":"sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z","page_size":1}),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(
        answer["value"]["population"]["rows"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(answer["value"]["population"]["total"], 3);
    let digest = answer["value"]["population"]["recall"]["latest_by_source"]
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
async fn recall_references_versions_and_counts_follow_subjects_across_projections(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let events = (0..4)
        .map(|i| {
            let mut event = command("synthetic recall", i);
            event.source = format!("synthetic.source{i}");
            event
        })
        .collect();
    admit_events(&w, events).await;
    let (_, full) = recall(&w, READ, json!({"selection":"2026-09-14","page_size":1})).await;
    let references = &full["value"]["references"];
    assert_eq!(references.as_array().unwrap().len(), 1);
    let versions = &pack(&full)["producer_versions"];
    assert_eq!(versions.as_array().unwrap().len(), 1);
    for fields in ["source", "source as id"] {
        let (_, projected) = recall(
            &w,
            READ,
            json!({"selection":format!("2026-09-14 | fields {fields}"),"page_size":1}),
        )
        .await;
        assert_eq!(&projected["value"]["references"], references, "{projected}");
        assert_eq!(&pack(&projected)["producer_versions"], versions);
    }
    let (_, grouped) = recall(
        &w,
        READ,
        json!({"selection":"2026-09-14 | group by source | count","page_size":1}),
    )
    .await;
    assert_eq!(grouped["value"]["references"], json!([]), "{grouped}");
    assert_eq!(pack(&grouped)["producer_versions"], json!([]));
    assert_eq!(grouped["value"]["population"]["total_exact"], false);
    assert_eq!(
        grouped["count"],
        json!({"value":2,"lower_bound":true}),
        "{grouped}"
    );
    let cut = full["value"]["population"]["resolved"]["commit_seq"]
        .as_i64()
        .unwrap();
    let (_, preview) = recall(
        &w,
        READ,
        json!({"selection":format!("2026-09-14 | fields source | as of seq {cut}"),"page_size":1}),
    )
    .await;
    assert_eq!(&preview["value"]["references"], references);
    assert_eq!(
        pack(&preview)["historical_preview"]["raw_citations"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        pack(&preview)["producer_versions"]
            .as_array()
            .unwrap()
            .len(),
        4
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
    let (_, answer) = query(
        &w,
        READ,
        "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z | group by source | agg count",
        Some(1),
        None,
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let result = &answer["value"]["population"];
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
        let text = format!(
            "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z where source = terminal.atuin{suffix}"
        );
        let (_, answer) = query(&w, READ, &text, None, None).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        let account = &answer["value"]["population"]["recall"];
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
    let (_, answer) = query(
        &w,
        READ,
        "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z",
        None,
        None,
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let account = &answer["value"]["population"]["recall"];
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
    for text in [
        "events where event_type = command.executed | count",
        "query:usable",
        " QUERY : usable ",
        "QUERY:usable",
        "query :usable",
        "query:indirect(source=terminal.atuin)",
    ] {
        let (_, answer) = query(&w, OPERATOR, text, None, None).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(answer["value"]["population"]["rows"][0]["count"], 2);
    }
    for text in [
        "query:clash@operator",
        "query:\"clash@synthetic other author\"",
    ] {
        let (_, answer) = query(&w, OPERATOR, text, None, None).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
    }
    let (_, answer) = query(&w, OPERATOR, "query:clash@missing", None, None).await;
    assert_eq!(answer["outcome"], "error", "{answer}");
    save_question(&w, "qualified", "query:clash@operator", &[])
        .await
        .unwrap();
    let (_, answer) = query(&w, OPERATOR, "query:qualified", None, None).await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let (_, listed) = operation(&w, OPERATOR, "saved", json!({}), None).await;
    assert_eq!(listed["outcome"], "ok", "{listed}");
    let clashes: Vec<_> = listed["value"]["queries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|q| q["name"] == "clash")
        .collect();
    assert_eq!(clashes.len(), 2);
    assert_ne!(clashes[0]["by"], clashes[1]["by"]);
    let (_, answer) = query(&w, OPERATOR, "query:clash", None, None).await;
    assert_eq!(answer["outcome"], "error");
    assert!(
        answer["error"]["message"]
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
    let (_, listed) = operation(&w, OPERATOR, "saved", json!({}), None).await;
    assert_eq!(listed["value"]["queries"], json!([]));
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
        let (_, listed) = operation(&w, OPERATOR, "saved", json!({}), None).await;
        assert_eq!(listed["value"]["queries"].as_array().unwrap().len(), 1);
    }
    for query in [
        "query:by-class(class=guarded)",
        r#"query:by-class(class="guarded")"#,
    ] {
        save_question(&w, "valid-literal", query, &[])
            .await
            .unwrap();
        let (_, listed) = operation(&w, OPERATOR, "saved", json!({}), None).await;
        assert_eq!(listed["value"]["queries"].as_array().unwrap().len(), 2);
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
        let (_, answer) = query(&w, token, "apiwordneedle", None, None).await;
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_eq!(answer["value"]["population"]["total"], expected, "{answer}");
        assert_eq!(
            answer["value"]["population"]["rows"]
                .as_array()
                .unwrap()
                .len(),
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
    let (_, shown) = read_event(&w, OPERATOR, receipt["citation"].as_str().unwrap()).await;
    let event = &event(&shown);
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

mod saved_resolution;

#[devkit::test]
async fn query_wait_returns_when_rule_matches(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let mut request = rows_request("events where uniqueincoming", None, None);
    request["arguments"]["steps"] = json!([{"verb":"read","wait":"10s","hold":"50ms"}]);
    let waiting = surface::rows_as(&w, READ, request.clone());
    let insertion = async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        admit(&w, &["uniqueincoming"], 0).await
    };
    let ((status, answer), _) = tokio::join!(waiting, insertion);
    assert_eq!(status, StatusCode::OK, "{answer}");
    let reply = &answer["value"]["steps"][0]["outcome"]["reply"]["reply"];
    assert_eq!(reply["end"], "fired", "{answer}");
    assert_eq!(reply["fired"]["basis"].as_array().unwrap().len(), 1);
    request["arguments"]["selection"] = json!("events where absentword");
    request["arguments"]["steps"] = json!([{"verb":"read","wait":"2s","until_empty":true}]);
    let (_, empty) = surface::rows_as(&w, READ, request).await;
    assert_eq!(
        empty["value"]["steps"][0]["outcome"]["reply"]["reply"]["end"], "empty",
        "{empty}"
    );
}
