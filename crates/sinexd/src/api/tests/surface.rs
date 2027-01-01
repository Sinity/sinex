//! The declared surface uses the real authenticated HTTP and status handler.
use super::*;
use sqlx::Connection;

mod lifecycle;

pub(super) fn lifecycle_request(selection: impl Into<String>, verb: &str) -> Value {
    json!({
        "operation":"rows", "request_id":sinex_model::OperationId::new(), "deadline":null,
        "arguments":{"selection":selection.into(),"steps":[{"verb":verb,"all":true}]},
    })
}

pub(super) fn lifecycle_receipt(answer: &Value) -> &Value {
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let outcome = &answer["value"]["steps"][0]["outcome"];
    assert_eq!(outcome["status"], "done", "{answer}");
    &outcome["reply"]["reply"]
}

pub(super) async fn status_call(
    w: &World,
    token: Option<&str>,
    arguments: Value,
) -> (StatusCode, Value) {
    status_call_within(w, token, arguments, Value::Null).await
}

/// A status call under `deadline`: milliseconds, or null for none.
pub(super) async fn status_call_within(
    w: &World,
    token: Option<&str>,
    arguments: Value,
    deadline: Value,
) -> (StatusCode, Value) {
    post_json(
        w,
        "/v1/status",
        token,
        json!({
            "operation":"status", "arguments":arguments, "deadline":deadline,
        }),
    )
    .await
}

#[devkit::test]
async fn declared_status_keeps_real_progress_and_strict_arguments(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let (status, denied) = status_call(&w, None, json!({})).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(denied["outcome"], "error");
    assert_eq!(denied["error"]["kind"], "refused");

    let (status, refused) = status_call(&w, Some(READ), json!({"grant":"operator"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(refused["outcome"], "error");

    let (status, answer) = status_call(&w, Some(READ), json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer["outcome"], "ok");
    assert!(answer["value"]["sources"].is_array());
    assert!(answer["value"]["source_states"].is_object());
    assert!(answer["value"]["consumers"].is_array());
    assert_eq!(answer["value"]["verdict"]["state"], "unknown");
    assert!(
        answer["notes"]
            .as_array()
            .unwrap()
            .contains(&json!(sinex_protocol::DATA_NOTICE))
    );
    assert!(answer["value"]["commit_seq"].is_i64());
}

async fn rows_call(w: &World, body: Value) -> (StatusCode, Value) {
    rows_as(w, READ, body).await
}

pub(super) async fn rows_as(w: &World, token: &str, body: Value) -> (StatusCode, Value) {
    request_as(w, "/v1/rows", token, body).await
}

pub(super) async fn request_as(
    w: &World,
    route: &str,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    post_json(w, route, Some(token), body).await
}

#[devkit::test]
async fn declared_rows_read_steps_use_the_selected_identity_after_projection(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let event = command("echo projected identity", 1);
    let id = event.id.0;
    admit_events(&w, vec![event]).await;
    let (status, answer) = rows_call(&w, json!({
        "operation":"rows", "deadline":null, "format":"json",
        "arguments":{"selection":"events | fields text as id", "steps":[{"verb":"read","view":"trace"},{"verb":"read","view":"full"}]},
    })).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(
        answer["value"]["references"],
        json!([format!("sinex:ev/{id}")])
    );
    assert_eq!(
        answer["value"]["steps"][0]["outcome"]["status"], "done",
        "{answer}"
    );
    let full = &answer["value"]["steps"][1]["outcome"];
    assert_eq!(full["status"], "done", "{answer}");
    assert_eq!(full["reply"]["reply"][0]["id"], id.to_string());
    let graph = &answer["value"]["steps"][0]["outcome"]["reply"]["reply"][0];
    assert_eq!(graph["rows"][0]["id"], id.to_string());
    assert_eq!(
        graph["rows"][0]["payload"]["command"],
        "echo projected identity"
    );
}

/// Grouped rows are computed at the selection's own position; a full read
/// at another position is refused, as trace refuses grouped rows.
#[devkit::test]
async fn declared_rows_full_read_of_grouped_rows_refuses_another_position(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["first", "second"], 1).await;
    let (status, answer) = rows_call(&w, json!({
        "operation":"rows", "deadline":null, "format":"json",
        "arguments":{"selection":"events | group by source | count", "steps":[{"verb":"read","view":"full","at":"1"}]},
    })).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let outcome = &answer["value"]["steps"][0]["outcome"];
    assert_eq!(outcome["status"], "failed", "{answer}");
    assert!(
        outcome["error"].to_string().contains("grouped rows"),
        "{answer}"
    );
}

#[devkit::test]
async fn declared_rows_followup_keeps_options_and_advances_the_actual_page(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["first", "second", "third"], 1).await;
    let mut request = json!({
        "operation":"rows", "request_id":"synthetic-read", "deadline":null,
        "budget_tokens":300, "format":"json",
        "arguments":{"selection":"events | sort by id","page_size":1,"total":true},
    });
    let mut seen = std::collections::BTreeSet::new();
    let mut identities = std::collections::BTreeSet::new();
    loop {
        let (status, answer) = rows_call(&w, request).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["value"]["population"]["total"], 3);
        let rows = answer["value"]["population"]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert!(seen.insert(rows[0]["id"].as_str().unwrap().to_owned()));
        let Some(next) = answer["next"].as_array().and_then(|next| next.first()) else {
            break;
        };
        request = next["request"].clone();
        assert_eq!(request["deadline"], Value::Null);
        assert_eq!(request["budget_tokens"], 300);
        assert_eq!(request["format"], "json");
        let identity = request["request_id"].as_str().unwrap();
        assert!(identity.len() <= 80);
        assert!(
            identities.insert(identity.to_owned()),
            "a new page reused the preceding request identity"
        );
    }
    assert_eq!(seen.len(), 3);
    assert_eq!(identities.len(), 2);
}

#[devkit::test]
async fn declared_rows_keep_time_window_selection_and_explicit_empty_references_distinct(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["within-window", "also-within-window"], 1).await;
    let (status, answer) = rows_call(
        &w,
        json!({
            "operation":"rows", "deadline":null,
            "arguments":{"selection":"sinex:window/2026-09-14T08:00:00Z/2026-09-14T08:03:00Z"},
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["value"]["population"]["total"], 2, "{answer}");
    assert_eq!(answer["value"]["references"].as_array().unwrap().len(), 2);
    let (status, empty) = rows_call(
        &w,
        json!({
            "operation":"rows", "deadline":null,
            "arguments":{"references":[], "steps":[{"verb":"read"}]},
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{empty}");
    assert_eq!(empty["outcome"], "empty", "{empty}");
    assert_eq!(empty["value"]["references"], json!([]));
    assert_eq!(
        empty["value"]["steps"][0]["outcome"]["reply"]["reply"],
        json!([])
    );
}

#[devkit::test]
async fn named_rows_materialize_only_requested_views(db: devkit::pg::TestDatabase) {
    let w = world_with_reads(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(1),
    )
    .await;
    let mut parent = command("synthetic guarded parent", 0);
    parent.class = Class::Guarded;
    let parent_id = parent.id;
    let Origin::Record { location, .. } = &parent.origin else {
        unreachable!();
    };
    let record = format!("sinex:record/{}/0/command.executed/0", location.material);
    let at = parent.ts_orig.at.unwrap();
    let child = Event::build(
        &sinex_model::event_types::ShellSession {
            host: "synthetic".into(),
            session: None,
            started_at: at,
            ended_at: at,
            end_is_lower_bound: false,
            day: "2026-09-14".into(),
            commands: 1,
            failed: 0,
            cwds: vec![],
        },
        "synthetic.sessions",
        Origin::Derived {
            parents: vec![parent_id],
        },
        ReadingOrder(1),
        [1; 32],
        Class::Guarded,
    )
    .unwrap();
    let child_id = child.id;
    let parent_ref = format!("sinex:ev/{parent_id}");
    let child_ref = format!("sinex:ev/{child_id}");
    let cut = submit_events(&w, vec![parent, child]).await;

    // Count database evaluations of a field carried only by full records.
    // The HTTP API and the counter share one test pool backend.
    sqlx::raw_sql(
        "SET track_functions = 'pl';
         CREATE FUNCTION core.observe_record_hash(hash bytea) RETURNS bytea
           LANGUAGE plpgsql STABLE STRICT AS $$ BEGIN RETURN hash; END $$;
         DO $$ BEGIN
           EXECUTE 'CREATE OR REPLACE VIEW core.visible_events AS ' ||
             replace(pg_get_viewdef('core.visible_events'::regclass),
                     'record_hash,', 'core.observe_record_hash(record_hash) AS record_hash,');
         END $$;",
    )
    .execute(&w.reads)
    .await
    .unwrap();
    async fn full_projections(w: &World) -> i64 {
        let mut conn = w.reads.acquire().await.unwrap();
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query_scalar(
            "SELECT coalesce(pg_stat_get_function_calls('core.observe_record_hash(bytea)'::regprocedure), 0)",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap()
    }

    let (_, listed) = rows_call(&w, json!({
        "operation":"rows", "deadline":null, "arguments":{"references":[&child_ref, &record, &child_ref]},
    })).await;
    let expected_refs = json!([&child_ref, &parent_ref, &child_ref]);
    assert_eq!(listed["outcome"], "ok", "{listed}");
    assert_eq!(listed["value"]["references"], expected_refs);
    assert_eq!(listed["shown"], 3);
    assert_eq!(full_projections(&w).await, 0);

    // Count actual edge lookups. A trace of child, parent and child
    // again should expand each distinct event once, including the leaf.
    sqlx::raw_sql(
        "ALTER FUNCTION core.event_parents_of(uuid) RENAME TO original_event_parents_of;
         CREATE FUNCTION core.event_parents_of(event uuid) RETURNS TABLE(parent uuid)
         LANGUAGE plpgsql STABLE AS $$
         BEGIN RETURN QUERY SELECT p.parent FROM core.original_event_parents_of($1) p; END $$;",
    )
    .execute(&w.reads)
    .await
    .unwrap();
    let (_, trace) = rows_call(&w, json!({
        "operation":"rows", "deadline":null, "arguments":{"references":[&child_ref, &record, &child_ref],"steps":[{"verb":"read","view":"trace","page_size":1}]},
    })).await;
    assert_eq!(trace["outcome"], "ok", "{trace}");
    let pages = trace["value"]["steps"][0]["outcome"]["reply"]["reply"]
        .as_array()
        .unwrap();
    assert_eq!(pages.len(), 3);
    assert_eq!(pages[0], pages[2]);
    assert_eq!(pages[1]["rows"][0]["id"], parent_id.to_string());
    assert_eq!(pages[1]["rows"][0]["depth"], 0);
    assert_eq!(pages[1]["total"], 1);
    assert_eq!(full_projections(&w).await, 0);
    let lookups: i64 = sqlx::query_scalar("SELECT coalesce(pg_stat_get_function_calls('core.event_parents_of(uuid)'::regprocedure), 0)")
        .fetch_one(&w.reads).await.unwrap();
    assert_eq!(lookups, 2);
    let page = &trace["value"]["steps"][0]["outcome"]["reply"]["reply"][0];
    assert_eq!(page["rows"][0]["id"], child_id.to_string(), "{trace}");
    assert_eq!(page["rows"][0]["payload"], json!({"withheld":"guarded"}));
    assert_eq!(page["resolved"]["commit_seq"], cut);
    assert_eq!(full_projections(&w).await, 0);

    let (_, archived) = rows_as(&w, OPERATOR, lifecycle_request(&parent_ref, "archive")).await;
    lifecycle_receipt(&archived);
    let next = trace["next"][0]["request"].clone();
    assert_eq!(next["arguments"]["references"], json!([&child_ref]));
    let (_, continued) = rows_call(&w, next).await;
    let page = &continued["value"]["steps"][0]["outcome"]["reply"]["reply"][0];
    assert_eq!(page["rows"][0]["id"], parent_id.to_string(), "{continued}");
    assert_eq!(page["rows"][0]["state"], "live");
    assert_eq!(page["rows"][0]["payload"], json!({"withheld":"guarded"}));
    assert_eq!(page["resolved"]["commit_seq"], cut);
    assert_eq!(full_projections(&w).await, 0);

    let (_, full) = rows_call(
        &w,
        json!({
            "operation":"rows", "deadline":null, "arguments":{
                "references":[&child_ref, &parent_ref, &child_ref], "steps":[{"verb":"read"}],
            },
        }),
    )
    .await;
    let rows = full["value"]["steps"][0]["outcome"]["reply"]["reply"]
        .as_array()
        .unwrap();
    assert_eq!(full["value"]["references"], expected_refs);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["id"], child_id.to_string());
    assert_eq!(rows[1]["id"], parent_id.to_string());
    assert_eq!(rows[0], rows[2]);
    assert!(rows.iter().all(|row| row["state"] == "archived"));
    assert!(
        rows.iter()
            .all(|row| row["payload"] == json!({"withheld":"guarded"}))
    );
    assert_eq!(full_projections(&w).await, 2);
}

#[devkit::test]
async fn retry_keeps_accepted_selection_and_committed_steps(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["synthetic first", "synthetic second"], 0).await;
    save_question(
        &w,
        "original",
        "events where event_type = command.executed",
        &[],
    )
    .await
    .unwrap();
    let request = json!({"operation":"rows", "request_id":"keep-accepted", "arguments":{
        "selection":"query:original", "page_size":1, "steps":[{"verb":"read"},{"verb":"save","name":"copy"}]
    }, "deadline":null});
    let (status, first) = rows_as(&w, OPERATOR, request.clone()).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(
        first["value"]["steps"][1]["outcome"]["status"], "done",
        "{first}"
    );
    let written = first["value"]["steps"][1]["outcome"].clone();
    assert_eq!(written["reply"]["kind"], "written");
    assert!(written["reply"]["reply"]["event"].is_string());
    save_question(&w, "original", "events where source = absent", &[])
        .await
        .unwrap();
    admit(&w, &["synthetic newly matching"], 2).await;
    let mut conn = w.reads.acquire().await.unwrap();
    let before: (i64,i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM core.events),(SELECT count(*) FROM raw.materials),(SELECT count(*) FROM core.runs)").fetch_one(&mut *conn).await.unwrap();
    let (_, retry) = rows_as(&w, OPERATOR, request.clone()).await;
    assert_eq!(
        retry["value"]["population"], first["value"]["population"],
        "{retry}"
    );
    assert_eq!(retry["value"]["steps"][1]["outcome"], written);
    let after: (i64,i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM core.events),(SELECT count(*) FROM raw.materials),(SELECT count(*) FROM core.runs)").fetch_one(&mut *conn).await.unwrap();
    assert_eq!(
        before, after,
        "retry writes no event, material or request run"
    );
    let mut presentation = request.clone();
    presentation["deadline"] = json!(60000);
    presentation["budget_tokens"] = json!(600);
    presentation["format"] = json!("json");
    let (_, presentation_retry) = rows_as(&w, OPERATOR, presentation).await;
    assert_eq!(
        presentation_retry["value"]["steps"][1]["outcome"], written,
        "read metadata does not change mutation identity: {presentation_retry}"
    );
    let next = first["next"][0]["request"].clone();
    assert!(next["arguments"]["accepted"].is_string(), "{first}");
    assert_eq!(
        next["arguments"]["steps"],
        json!([{"verb":"read","view":"full"}])
    );
    let (_, continued) = rows_as(&w, OPERATOR, next.clone()).await;
    assert_eq!(continued["outcome"], "ok", "{continued}");
    assert_eq!(continued["value"]["population"]["total"], 2);
    assert_ne!(
        continued["value"]["references"],
        first["value"]["references"]
    );
    let (_, wrong_caller) = rows_as(&w, READ, next).await;
    assert_eq!(wrong_caller["error"]["kind"], "not_found", "{wrong_caller}");
    let mut changed_request = request;
    changed_request["arguments"]["steps"][1]["name"] = json!("different");
    let (_, conflict) = rows_as(&w, OPERATOR, changed_request).await;
    assert_eq!(conflict["error"]["kind"], "conflict", "{conflict}");
}

#[devkit::test]
async fn save_keeps_parameterized_future_question_without_executing_it(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let request = json!({"operation":"rows", "request_id":"save-question", "arguments":{
        "selection":"events where source = $source", "steps":[{"verb":"save","name":"future","parameter":["source:text"]}]
    }, "deadline":null});
    for token in [READ, AGENT] {
        let (_, denied) = rows_as(&w, token, request.clone()).await;
        assert_eq!(denied["error"]["kind"], "refused", "{denied}");
    }
    let (_, answer) = rows_as(&w, OPERATOR, request).await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert!(answer["value"]["population"].is_null());
    let (_, read) = query(&w, OPERATOR, "query:future(source=absent)", None, None).await;
    assert_eq!(read["outcome"], "empty", "{read}");
    assert_eq!(read["value"]["population"]["rows"], json!([]));
}

#[devkit::test]
async fn accepted_mutable_groups_keep_keys_when_values_change_and_new_groups_appear(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["synthetic archived later"], 0).await;
    let (_, original)=rows_as(&w,OPERATOR,json!({"operation":"rows","request_id":"groups-first","arguments":{"selection":"events","steps":[{"verb":"save","name":"first"}]},"deadline":null})).await;
    assert_eq!(original["outcome"], "ok", "{original}");
    let request = json!({"operation":"rows","request_id":"groups-selected","arguments":{"selection":"operations | group by kind | count | fields kind as id, count","steps":[{"verb":"read"},{"verb":"save","name":"grouped"}]},"deadline":null});
    let (_, first) = rows_as(&w, OPERATOR, request.clone()).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    assert_eq!(
        first["value"]["population"]["rows"],
        json!([{"id":"request","count":2}])
    );
    let (_, later)=rows_as(&w,OPERATOR,json!({"operation":"rows","request_id":"groups-later","arguments":{"selection":"events","steps":[{"verb":"save","name":"later"}]},"deadline":null})).await;
    assert_eq!(later["outcome"], "ok", "{later}");
    let (_, archived) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(
            original["value"]["steps"][0]["outcome"]["reply"]["reply"]["event"]
                .as_str()
                .unwrap(),
            "archive",
        ),
    )
    .await;
    assert_eq!(archived["outcome"], "ok", "{archived}");
    let (_, retry) = rows_as(&w, OPERATOR, request).await;
    assert_eq!(retry["outcome"], "ok", "{retry}");
    // The archive line adds an accepted request to the existing request group;
    // the new archive group is outside the original accepted group keys.
    assert_eq!(
        retry["value"]["population"]["rows"],
        json!([{"id":"request","count":4}])
    );
    assert_eq!(retry["value"]["population"]["total"], 1);
    assert_eq!(retry["value"]["steps"][1], first["value"]["steps"][1]);
    assert!(retry["notes"].as_array().unwrap().iter().any(|note| {
        note.as_str()
            .is_some_and(|note| note.contains("current state"))
    }));
}

#[devkit::test]
async fn retained_historical_source_read_and_lifecycle_boundary(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let position = submit_events(&w, vec![command("first source reading", 1)]).await;
    let source = "sources where source = terminal.atuin";
    let query = format!("{source} | fields source,events,state | as of seq {position}");
    let request = json!({
        "operation":"rows", "request_id":"retained-source-evidence", "deadline":null,
        "arguments":{"selection":query,"steps":[{"verb":"read"},{"verb":"save","name":"source-evidence"}]},
    });
    let (_, first) = rows_as(&w, OPERATOR, request.clone()).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    let expected = json!([{"source":"terminal.atuin","events":1,"state":null}]);
    assert_eq!(first["value"]["population"]["rows"], expected);

    submit_events(&w, vec![command("later source reading", 2)]).await;
    let (_, retry) = rows_as(&w, OPERATOR, request).await;
    assert_eq!(retry["outcome"], "ok", "{retry}");
    assert_eq!(retry["value"]["population"]["rows"], expected);
    assert_eq!(retry["value"]["steps"][1], first["value"]["steps"][1]);
    assert!(retry["notes"].as_array().unwrap().iter().any(|note| {
        note.as_str()
            .is_some_and(|note| note.contains("Source health is available in current reads"))
    }));

    let historical = format!("{source} | as of seq {position}");
    let (_, refused) = rows_as(&w, OPERATOR, lifecycle_request(historical, "archive")).await;
    assert_eq!(refused["outcome"], "error", "{refused}");
    assert!(
        refused["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("Historical source observations")),
        "{refused}"
    );

    let (_, current) = rows_as(&w, OPERATOR, lifecycle_request(source, "archive")).await;
    lifecycle_receipt(&current);
}

#[devkit::test]
async fn missing_accepted_subject_reports_failure_and_keeps_committed_write(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let missing = sinex_model::OperationId::new();
    w.writer
        .record_replay(missing, "operator".into(), json!({}), vec![], None)
        .await
        .unwrap();
    let request = json!({"operation":"rows","request_id":"missing-selected","arguments":{"selection":"operations where actor = operator","steps":[{"verb":"read"},{"verb":"save","name":"selected"}]},"deadline":null});
    let (_, first) = rows_as(&w, OPERATOR, request.clone()).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    // Remove one fixture operation after selection; the accepted identity
    // must be reported missing while the committed write remains.
    sqlx::query("DELETE FROM core.operations WHERE id=$1")
        .bind(missing.0)
        .execute(&w.reads)
        .await
        .unwrap();
    let (_, retry) = rows_as(&w, OPERATOR, request).await;
    assert_eq!(
        retry["value"]["steps"][0]["outcome"]["status"], "failed",
        "{retry}"
    );
    assert_eq!(
        retry["value"]["steps"][0]["outcome"]["error"]["kind"], "not_found",
        "{retry}"
    );
    assert_eq!(retry["value"]["steps"][1], first["value"]["steps"][1]);
    let result: Option<String> = sqlx::query_scalar(
        "SELECT o.result FROM core.operations o JOIN core.operation_requests r ON r.operation_id=o.id WHERE r.request_id='missing-selected'",
    )
    .fetch_one(&w.reads)
    .await
    .unwrap();
    assert_eq!(result.as_deref(), Some("ok"));
}

#[devkit::test]
async fn request_intent_is_private_while_public_operation_scope_stays_readable(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let question = "events where source = synthetic-guarded-question";
    let (_, saved)=rows_as(&w,OPERATOR,json!({"operation":"rows","request_id":"private-question","arguments":{"selection":question,"steps":[{"verb":"read"},{"verb":"save","name":"synthetic-private"}]},"deadline":null})).await;
    assert_eq!(saved["outcome"], "ok", "{saved}");
    let (_, listed) = rows_as(
        &w,
        READ,
        json!({"operation":"rows","arguments":{"selection":"operations"},"deadline":null}),
    )
    .await;
    assert_eq!(listed["outcome"], "ok", "{listed}");
    assert!(
        !listed.to_string().contains("synthetic-guarded-question"),
        "guarded input is not public metadata: {listed}"
    );
    assert!(
        !listed.to_string().contains("synthetic-private"),
        "guarded saved name is not public metadata: {listed}"
    );
    let operation = listed["value"]["population"]["rows"][0]["id"].clone();
    assert!(operation.is_string());
    let (_, refused)=rows_as(&w,READ,json!({"operation":"rows","arguments":{"selection":question,"accepted":operation},"deadline":null})).await;
    assert_eq!(refused["error"]["kind"], "not_found", "{refused}");
    let (_, continued)=rows_as(&w,OPERATOR,json!({"operation":"rows","arguments":{"selection":question,"accepted":operation},"deadline":null})).await;
    assert_eq!(
        continued["value"]["population"]["rows"],
        json!([]),
        "{continued}"
    );
    let input:Option<String>=sqlx::query_scalar("SELECT input->'arguments'->>'selection' FROM core.operation_requests WHERE request_id='private-question'").fetch_one(&w.reads).await.unwrap();
    assert_eq!(
        input.as_deref(),
        Some(question),
        "accepted intent is preserved privately"
    );
    let mut archive = lifecycle_request(question, "archive");
    archive["request_id"] = json!("private-archive-question");
    let (_, archived) = rows_as(&w, OPERATOR, archive).await;
    assert_eq!(lifecycle_receipt(&archived)["scope"]["by"], "events");
    let (_,listed) = rows_as(&w,READ,json!({
        "operation":"rows","arguments":{"selection":"operations | fields id, scope"},"deadline":null,
    })).await;
    assert_eq!(listed["outcome"], "ok", "{listed}");
    assert!(
        !listed.to_string().contains("synthetic-guarded-question"),
        "private lifecycle intent is not public scope: {listed}"
    );
    let input:Option<String>=sqlx::query_scalar("SELECT input->'arguments'->>'selection' FROM core.operation_requests WHERE request_id='private-archive-question'").fetch_one(&w.reads).await.unwrap();
    assert_eq!(
        input.as_deref(),
        Some(question),
        "lifecycle intent is preserved by its private request owner"
    );
}

#[devkit::test]
async fn selection_waiting_on_private_state_does_not_hold_event_admission(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let arguments = json!({"selection":"operations","steps":[{"verb":"read"},{"verb":"save","name":"fixture"}]});
    let accepted = w
        .writer
        .begin_request(
            "operator".into(),
            "separate-selection".into(),
            "operator".into(),
            json!({"operation":"rows","arguments":arguments}),
        )
        .await
        .unwrap();
    let mut blocking = w.reads.acquire().await.unwrap();
    let pid = sinex_store::query::backend_pid(&mut blocking)
        .await
        .unwrap();
    let mut hold = blocking.begin().await.unwrap();
    sqlx::query("SELECT question FROM core.operation_requests WHERE operation_id=$1 FOR UPDATE")
        .bind(accepted.operation.0)
        .fetch_one(&mut *hold)
        .await
        .unwrap();
    let request = json!({"operation":"rows","request_id":"separate-selection","arguments":arguments,"deadline":null});
    let (reply, ()) = tokio::join!(rows_as(&w, OPERATOR, request), async {
        loop {
            let blocked:bool=sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.datname=current_database() AND $1=ANY(pg_blocking_pids(a.pid)))").bind(pid).fetch_one(&w.reads).await.unwrap();
            if blocked {
                break;
            }
            tokio::task::yield_now().await;
        }
        admit(&w, &["synthetic live admission while selection waits"], 0).await;
        hold.rollback().await.unwrap();
    });
    assert_eq!(reply.1["outcome"], "ok", "{}", reply.1);
    assert_eq!(reply.1["value"]["steps"][1]["outcome"]["status"], "done");
}

#[devkit::test]
async fn explain_archive_does_not_accept_a_write_or_change_the_population(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let event = command("echo retained", 1);
    let id = event.id.0;
    admit_events(&w, vec![event]).await;
    let mut line = lifecycle_request("events", "archive");
    line["arguments"]["explain"] = json!(true);
    let (_, answer) = rows_as(&w, OPERATOR, line.clone()).await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert!(answer["value"]["population"].is_null());
    let result = &answer["value"]["steps"][0]["outcome"]["reply"];
    assert_eq!(result["kind"], "explain", "{answer}");
    assert_eq!(result["reply"]["steps"][0]["verb"], "archive");
    assert_eq!(result["reply"]["would_write"], true);
    assert_eq!(result["reply"]["plan"]["classification"], "query");
    let (_, read) = rows_call(&w, rows_request("events", None, None)).await;
    assert_eq!(
        read["value"]["population"]["rows"][0]["id"],
        id.to_string(),
        "{read}"
    );
    line["arguments"]["explain"] = json!(false);
    let (_, applied) = rows_as(&w, OPERATOR, line).await;
    assert_eq!(applied["outcome"], "ok", "{applied}");
}

#[devkit::test]
async fn raw_range_requires_every_reading_to_be_visible(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = command("synthetic public", 0);
    let material = first.location().unwrap().0.material;
    let mut second = command("synthetic guarded", 1);
    second.origin = Origin::Record {
        location: RecordLocation {
            material,
            record_offset: 1,
        },
        output_index: 0,
    };
    second.class = Class::Guarded;
    admit_events(&w, vec![first, second]).await;
    let range = sinex_protocol::FetchMaterial {
        material,
        offset: 0,
        end: Some(1),
        byte_budget: 1,
    };
    let (_,denied)=request_as(&w,"/v1/material-bytes",READ,json!({
        "operation":"material_bytes","arguments":range,"request_id":sinex_model::OperationId::new(),"deadline":null
    })).await;
    assert_eq!(denied["error"]["kind"], "refused", "{denied}");
    assert!(denied.get("value").is_none());
}

#[devkit::test]
async fn raw_range_checks_each_source_even_when_kind_and_class_agree(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let first = command("synthetic first", 0);
    let material = first.location().unwrap().0.material;
    let mut second = command("synthetic second", 1);
    second.source = "terminal.zsh-history".into();
    second.origin = Origin::Record {
        location: RecordLocation {
            material,
            record_offset: 1,
        },
        output_index: 0,
    };
    let restricted = second.source.clone();
    admit_events(&w, vec![first, second]).await;
    let mut conn = sqlx::PgConnection::connect(&w._db.url(None)).await.unwrap();
    let coverage = sinex_store::material_bytes::raw_coverage(&mut conn, material)
        .await
        .unwrap();
    coverage.authorize_raw(&mut conn).await.unwrap();
    sinex_store::privacy::add_rule(
        &mut conn,
        &sinex_store::privacy::NewRule {
            name: "hide-second-source".into(),
            source: restricted,
            event_type: None,
            field: Some("/command".into()),
            matcher: "all".into(),
            matcher_arg: None,
            class: Class::Guarded,
            action: sinex_store::privacy::Action::DropField,
            author: "operator".into(),
        },
    )
    .await
    .unwrap();
    let range = sinex_protocol::FetchMaterial {
        material,
        offset: 0,
        end: Some(1),
        byte_budget: 1,
    };
    let (_, denied) = request_as(&w, "/v1/material-bytes", OPERATOR, json!({
        "operation":"material_bytes","arguments":range,"request_id":sinex_model::OperationId::new(),"deadline":null
    })).await;
    assert_eq!(denied["error"]["kind"], "refused", "{denied}");
    assert!(
        denied["error"]["message"]
            .as_str()
            .unwrap()
            .contains("privacy rules"),
        "{denied}"
    );
    assert!(denied.get("value").is_none());
}

#[devkit::test]
async fn a_failed_read_keeps_the_first_write_and_never_starts_the_next(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["first"], 1).await;
    let request = json!({"operation":"rows","request_id":"stopped-line","deadline":null,
    "arguments":{"selection":"events","steps":[
        {"verb":"save","name":"kept"},
        {"verb":"read","at":"not-a-position"},
        {"verb":"save","name":"skipped"},
        {"verb":"read"}
    ]}});
    let (_, first) = rows_as(&w, OPERATOR, request.clone()).await;
    let steps = &first["value"]["steps"];
    assert_eq!(steps[0]["outcome"]["status"], "done", "{first}");
    assert_eq!(steps[1]["outcome"]["status"], "failed");
    assert!(
        steps[1]["outcome"]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("exact commit position")
    );
    assert_eq!(steps[2]["outcome"]["status"], "not_run");
    assert_eq!(steps[3]["outcome"]["status"], "not_run");
    let (_, retry) = rows_as(&w, OPERATOR, request).await;
    assert_eq!(retry["value"]["repeat"], true, "{retry}");
    assert_eq!(retry["value"]["steps"], *steps);
}
