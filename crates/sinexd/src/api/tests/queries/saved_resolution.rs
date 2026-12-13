use super::*;

const EVENTS: &str = "events where event_type = command.executed";
const PAIR: &str = "| sort by when | fields id";

async fn rows(w: &World, token: &str, text: &str) -> Value {
    let (_, answer) = query(w, token, text, None, None).await;
    assert_eq!(answer["outcome"], "ok", "{text}: {answer}");
    answer["value"]["population"]["rows"].clone()
}

#[devkit::test]
async fn pair_relations_bind_inline_distinct_and_reused_questions(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = command("synthetic first", 0);
    let second = command("synthetic second", 1);
    let expected = json!([
        {"id": first.id},
        {"id": second.id},
    ]);
    admit_events(&w, vec![first, second]).await;
    save_question(&w, "left", EVENTS, &[]).await.unwrap();
    save_question(
        &w,
        "right",
        "events where event_type = command.executed AND source = $source",
        &["source:text"],
    )
    .await
    .unwrap();
    let inline = format!("{EVENTS} | join ({EVENTS}) on id = id {PAIR}");
    assert_eq!(rows(&w, OPERATOR, &inline).await, expected);
    for invoked in ["left", "left@operator"] {
        let text = format!("query:left | join (query:{invoked}) on id = id {PAIR}");
        assert_eq!(rows(&w, OPERATOR, &text).await, expected);
    }

    let inner = "events where event_type = command.executed AND source = terminal.atuin | sort by when | limit 1";
    let first_only = json!([expected[0].clone()]);
    for text in [
        format!("{EVENTS} | join ({inner}) on id = id {PAIR}"),
        format!(
            "{EVENTS} | join (query:right(source=terminal.atuin) | sort by when | limit 1) on id = id {PAIR}"
        ),
        format!(
            "query:left | join (query:right(source=terminal.atuin) | sort by when | limit 1) on id = id {PAIR}"
        ),
    ] {
        assert_eq!(rows(&w, OPERATOR, &text).await, first_only);
    }
}

#[devkit::test]
async fn nested_temporal_conditions_resolve_during_authoring_and_reading(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let first = command("synthetic first", 0);
    let middle = command("synthetic middle", 1);
    let last = command("synthetic last", 2);
    let expected = json!([{"id":first.id}, {"id":last.id}]);
    let matched = json!([{"id": middle.id, "matched": middle.id}]);
    admit_events(&w, vec![first, middle, last]).await;
    let target = format!("{EVENTS} AND payload.command = \"synthetic middle\"");
    save_question(&w, "target", &target, &[]).await.unwrap();
    save_question(&w, "outer", EVENTS, &[]).await.unwrap();

    let projection =
        format!("{EVENTS} AND near (query:target) within 0s | fields id, match.id as matched");
    assert_eq!(rows(&w, OPERATOR, &projection).await, matched);
    save_question(&w, "projected", &projection, &[])
        .await
        .unwrap();
    assert_eq!(rows(&w, OPERATOR, "query:projected").await, matched);

    let tail = "| sort by when | fields id";
    let inline =
        format!("{EVENTS} AND NOT (near ({target}) within 0s OR source = synthetic.never) {tail}");
    assert_eq!(rows(&w, OPERATOR, &inline).await, expected);
    let nested =
        "query:outer where NOT (near (query:target) within 0s OR source = synthetic.never)";
    let invocation = format!("{nested} {tail}");
    assert_eq!(rows(&w, OPERATOR, &invocation).await, expected);
    save_question(&w, "authored", &invocation, &[])
        .await
        .unwrap();
    assert_eq!(rows(&w, OPERATOR, "query:authored").await, expected);
}

#[devkit::test]
async fn cycles_through_relations_are_refused_when_authoring(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let direct = format!("{EVENTS} | join (query:direct@operator) on id = id");
    let error = save_question(&w, "direct", &direct, &[]).await.unwrap_err();
    assert!(error.message.contains("saved query cycle"), "{error:?}");
    save_question(&w, "base", EVENTS, &[]).await.unwrap();
    save_question(&w, "middle", "query:base@operator", &[])
        .await
        .unwrap();
    let indirect = format!("{EVENTS} | where near (query:middle) within 0s");
    let error = save_question(&w, "base", &indirect, &[]).await.unwrap_err();
    assert!(error.message.contains("saved query cycle"), "{error:?}");
}

#[devkit::test]
async fn cursors_and_grants_follow_the_used_nested_definitions(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(
        &w,
        &["synthetic first", "synthetic second", "synthetic third"],
        0,
    )
    .await;
    save_question(&w, "leaf", EVENTS, &[]).await.unwrap();
    save_question(&w, "inner", "query:leaf", &[]).await.unwrap();
    save_question(&w, "unrelated", EVENTS, &[]).await.unwrap();
    let nested = format!("{EVENTS} | join (query:inner) on id = id {PAIR}");
    let (_, denied) = query(&w, READ, &nested, None, None).await;
    assert_eq!(denied["outcome"], "error", "{denied}");
    assert!(
        denied["error"]["message"]
            .as_str()
            .unwrap()
            .contains("no saved query named inner"),
        "{denied}"
    );

    let (_, first) = query(&w, OPERATOR, &nested, Some(1), None).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    let cursor = first["value"]["population"]["page"]["cursor"]
        .as_str()
        .unwrap();
    save_question(&w, "unrelated", "events | count", &[])
        .await
        .unwrap();
    let (_, next) = query(&w, OPERATOR, &nested, Some(1), Some(cursor)).await;
    assert_eq!(next["outcome"], "ok", "{next}");
    assert_ne!(
        next["value"]["population"]["rows"],
        first["value"]["population"]["rows"]
    );

    let replacement = format!("{EVENTS} AND source = terminal.atuin");
    save_question(&w, "leaf", &replacement, &[]).await.unwrap();
    let (_, stale) = query(&w, OPERATOR, &nested, Some(1), Some(cursor)).await;
    assert_eq!(stale["outcome"], "error", "{stale}");
    assert_eq!(
        stale["error"]["message"], "query cursor belongs to a different question or caller context",
        "{stale}"
    );
}

#[devkit::test]
async fn accepted_nested_question_keeps_only_the_used_definitions(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = command("synthetic first", 0);
    let second = command("synthetic second", 1);
    let expected = [json!([{"id": first.id}]), json!([{"id": second.id}])];
    admit_events(&w, vec![first, second]).await;
    save_question(&w, "base", EVENTS, &[]).await.unwrap();
    save_question(&w, "inner", "query:base@operator", &[])
        .await
        .unwrap();
    save_question(&w, "unrelated", "events | count", &[])
        .await
        .unwrap();
    let text = format!("{EVENTS} | join (query:inner) on id = id {PAIR}");
    let request = json!({
        "operation":"rows", "request_id":"keep-nested-question", "deadline":null,
        "arguments":{
            "selection":text, "page_size":1,
            "steps":[{"verb":"read"},{"verb":"save","name":"kept-copy"}]
        }
    });
    let (_, first_page) = surface::rows_as(&w, OPERATOR, request).await;
    assert_eq!(first_page["outcome"], "ok", "{first_page}");
    assert_eq!(
        first_page["value"]["steps"][1]["outcome"]["status"], "done",
        "{first_page}"
    );
    assert_eq!(first_page["value"]["population"]["rows"], expected[0]);

    let context: Value = sqlx::query_scalar(
        "SELECT question FROM core.operation_requests WHERE request_id = 'keep-nested-question'",
    )
    .fetch_one(&w.reads)
    .await
    .unwrap();
    let definitions = context["definitions"].as_object().unwrap();
    assert_eq!(definitions.len(), 2, "{definitions:?}");
    assert_eq!(definitions["base@operator"]["query"], EVENTS);
    assert_eq!(definitions["inner"]["query"], "query:base@operator");

    save_question(&w, "base", "events where source = synthetic.absent", &[])
        .await
        .unwrap();
    let (_, fresh) = query(&w, OPERATOR, &text, None, None).await;
    assert_eq!(fresh["outcome"], "empty", "{fresh}");
    let next = first_page["next"][0]["request"].clone();
    let (_, continued) = surface::rows_as(&w, OPERATOR, next).await;
    assert_eq!(continued["outcome"], "ok", "{continued}");
    assert_eq!(continued["value"]["population"]["rows"], expected[1]);
}

#[devkit::test]
async fn watch_authoring_resolves_named_relations_within_an_inline_query(
    db: devkit::pg::TestDatabase,
) {
    let signals = serde_json::from_value(json!({
        "interrupt_budget_per_hour": 0,
        "outlet_timeout_ms": 1000
    }))
    .unwrap();
    let w = world_with_config(
        db,
        crate::binding_runner::Config {
            signals: Some(signals),
            ..Default::default()
        },
    )
    .await;
    admit(&w, &["synthetic command"], 0).await;
    save_question(&w, "target", EVENTS, &[]).await.unwrap();
    let text = format!("{EVENTS} | where near (query:target) within 0s");
    let rule = json!({"name":"synthetic-watch", "query":text, "enabled":false});
    let (_, added) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"watch", "action":"add", "rule":rule.to_string()}),
    )
    .await;
    assert_eq!(added["outcome"], "ok", "{added}");
    let (_, shown) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method":"show", "reference":added["result"]["citation"]}),
    )
    .await;
    assert_eq!(shown["outcome"], "ok", "{shown}");
    assert_eq!(
        shown["result"]["event"]["payload"]["active"]["rule"]["query"],
        text
    );
}

#[devkit::test]
async fn continuation_tracks_search_in_a_saved_relation(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let search = "events where event_type = command.executed AND needle";
    save_question(&w, "matches", search, &[]).await.unwrap();
    let first = command("needle first", 0);
    let second = command("needle second", 1);
    let third = command("needle third", 2);
    let ids = [first.id, second.id, third.id];
    admit_events(&w, vec![first, second]).await;

    // Hold off the index writer while allowing both event admission and search reads.
    let mut lock = w.reads.begin().await.unwrap();
    sqlx::query("LOCK TABLE core.search_text IN SHARE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let mut advanced = w.read_models.subscribe();
    let head = submit_events(&w, vec![third]).await;
    let direct = format!("{search} {PAIR}");
    let nested = format!("{EVENTS} | join (query:matches) on id = id {PAIR}");
    let mut continuations = vec![];
    for text in [&direct, &nested] {
        let (_, answer) = query(&w, OPERATOR, text, Some(1), None).await;
        let page = &answer["value"]["population"];
        assert_eq!(page["total"], 2, "{answer}");
        assert_eq!(page["rows"], json!([{"id":ids[0]}]));
        continuations.push((text, page["page"]["cursor"].as_str().unwrap().to_owned()));
    }
    lock.rollback().await.unwrap();
    while sinex_store::query::follow_position(&mut w.reads.acquire().await.unwrap(), &text_reads())
        .await
        .unwrap()
        < head
    {
        advanced.changed().await.unwrap();
    }
    for (text, cursor) in continuations {
        assert_eq!(
            rows(&w, OPERATOR, text).await,
            json!([{"id":ids[0]},{"id":ids[1]},{"id":ids[2]}])
        );
        let (_, stale) = query(&w, OPERATOR, text, Some(1), Some(&cursor)).await;
        assert_eq!(stale["error"]["kind"], "stale_cursor", "{stale}");
    }
}

/// The reads of a query that uses the search read model.
fn text_reads() -> sinex_query::ReadDependencies {
    sinex_query::ReadDependencies {
        search_text: true,
        ..Default::default()
    }
}
