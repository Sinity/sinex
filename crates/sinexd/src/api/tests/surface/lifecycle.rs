use super::*;

use super::lifecycle_receipt as receipt;

fn move_request(id: &str, selection: &str, verb: &str, preview: bool, all: bool) -> Value {
    let mut request = lifecycle_request(selection, verb);
    request["request_id"] = json!(id);
    request["format"] = json!("json");
    request["arguments"]["page_size"] = json!(1);
    request["arguments"]["steps"][0]["all"] = json!(all);
    request["arguments"]["steps"][0]["dry_run"] = json!(preview);
    request
}

fn repeated_value(first: &Value) -> Value {
    let mut value = first["value"].clone();
    assert!(value.get("repeat").is_none());
    value["repeat"] = true.into();
    value
}

async fn operation_count(w: &World) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM core.operations")
        .fetch_one(&w.reads)
        .await
        .unwrap()
}

async fn live_count(w: &World) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM core.live_equivalence WHERE source='terminal.atuin'")
        .fetch_one(&w.reads)
        .await
        .unwrap()
}

#[devkit::test]
async fn typed_lifecycle_previews_all_subjects_and_retries_the_same_operation(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["one", "two", "three"], 0).await;
    let before = operation_count(&w).await;
    let seq = sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
        .await
        .unwrap();
    let selection = "events | fields text as id";
    let (_, preview) = rows_as(
        &w,
        AGENT,
        move_request("preview", selection, "archive", true, true),
    )
    .await;
    assert_eq!(receipt(&preview)["compare_only"], true);
    assert_eq!(
        receipt(&preview)["cascade"]["archived"]["command.executed"],
        3
    );
    assert_eq!(
        operation_count(&w).await,
        before,
        "preview must not record even its request"
    );
    assert_eq!(
        sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
            .await
            .unwrap(),
        seq
    );
    assert_eq!(live_count(&w).await, 3);

    let request = move_request("archive-once", selection, "archive", false, true);
    let (_, first) = rows_as(&w, AGENT, request.clone()).await;
    let archived = receipt(&first).clone();
    assert_eq!(archived["cascade"], receipt(&preview)["cascade"]);
    assert_eq!(live_count(&w).await, 0);
    admit(&w, &["new match after acceptance"], 3).await;
    // Simulate a lost final response before the outer step snapshots its reply.
    let lost = sqlx::query("UPDATE core.operations o SET progress=o.progress-'steps' FROM core.operation_requests r WHERE o.id=r.operation_id AND r.request_id=$1")
        .bind("archive-once").execute(&w.reads).await.unwrap();
    assert_eq!(lost.rows_affected(), 1);
    let (_, repeated) = rows_as(&w, AGENT, request.clone()).await;
    assert_eq!(receipt(&repeated), &archived);
    assert_eq!(
        live_count(&w).await,
        1,
        "a retry must not select a new matching row"
    );
    let restore = format!("op:{}", archived["operation"].as_str().unwrap());
    let (_, restored) = rows_as(
        &w,
        AGENT,
        move_request("restore-once", &restore, "restore", false, false),
    )
    .await;
    assert_eq!(
        receipt(&restored)["cascade"]["restored"]["command.executed"],
        3
    );
    assert_eq!(live_count(&w).await, 4);
    let count = operation_count(&w).await;
    let (_, after_inverse) = rows_as(&w, AGENT, request).await;
    assert_eq!(receipt(&after_inverse), &archived);
    assert_eq!(
        live_count(&w).await,
        4,
        "the original receipt must survive a later inverse move"
    );
    assert_eq!(operation_count(&w).await, count);
}

#[devkit::test]
async fn lifecycle_sets_named_reading_state_with_fresh_or_omitted_ids(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    for route in ["/v1/rows", "/v1/lifecycle"] {
        let event = command(route, 0);
        let id = event.id;
        admit_events(&w, vec![event]).await;
        for (verb, request_id, moved) in [
            ("archive", Some("first"), true),
            ("archive", Some("second"), false),
            ("restore", Some("third"), true),
            ("restore", Some("fourth"), false),
            ("archive", None, true),
            ("restore", None, true),
            ("archive", None, true),
        ] {
            let mut request = if route == "/v1/rows" {
                lifecycle_request(format!("sinex:ev/{id}"), verb)
            } else {
                json!({
                    "operation": "lifecycle", "deadline": null,
                    "arguments": {"act": verb, "scope": {"by": "events", "events": [id]}},
                })
            };
            if let Some(key) = request_id {
                request["request_id"] = json!(format!("{id}-{key}"));
            } else {
                request.as_object_mut().unwrap().remove("request_id");
            }
            let (_, answer) = request_as(&w, route, AGENT, request).await;
            assert_eq!(answer["outcome"], "ok", "{answer}");
            let result = if route == "/v1/rows" {
                receipt(&answer)
            } else {
                &answer["value"]
            };
            let counts = &result["cascade"][if verb == "archive" {
                "archived"
            } else {
                "restored"
            }];
            assert_eq!(
                *counts,
                if moved {
                    json!({"command.executed": 1})
                } else {
                    json!({})
                },
                "{answer}"
            );
            assert_eq!(live_count(&w).await, i64::from(verb == "restore"));
        }
    }
}

#[devkit::test]
async fn retry_without_an_id_keeps_the_original_query_population(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["first", "next"], 0).await;
    let request = json!({
        "operation": "rows", "deadline": null,
        "arguments": {
            "selection": "events where source = terminal.atuin | sort by when | limit 1",
            "steps": [{"verb": "archive"}],
        }
    });
    let (_, first) = rows_as(&w, AGENT, request.clone()).await;
    assert_eq!(
        receipt(&first)["cascade"]["archived"]["command.executed"],
        1
    );
    let (_, retry) = rows_as(&w, AGENT, request).await;
    assert_eq!(receipt(&retry), receipt(&first));
    assert_eq!(live_count(&w).await, 1);
}

#[devkit::test]
async fn typed_lifecycle_requires_all_for_a_query_and_write_credentials(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["one", "two"], 0).await;
    let request = move_request("explicit-all", "events", "archive", false, false);
    let (_, refused) = rows_as(&w, AGENT, request.clone()).await;
    assert_eq!(
        refused["value"]["steps"][0]["outcome"]["status"], "failed",
        "{refused}"
    );
    assert_eq!(
        refused["value"]["steps"][0]["outcome"]["error"]["kind"],
        "refused"
    );
    assert!(
        refused["value"]["steps"][0]["outcome"]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("--all")
    );
    assert_eq!(live_count(&w).await, 2);
    let (status, denied) = rows_as(&w, READ, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert_eq!(denied["error"]["kind"], "refused");
    assert_eq!(live_count(&w).await, 2);
    let selection = "events where source = terminal.atuin AND when >= 2026-09-14T08:01:00Z AND when < 2026-09-14T08:02:00Z";
    let (_, bounded) = rows_as(
        &w,
        AGENT,
        move_request("source-time-range", selection, "archive", false, false),
    )
    .await;
    assert_eq!(
        receipt(&bounded)["cascade"]["archived"]["command.executed"],
        1
    );
    assert_eq!(
        live_count(&w).await,
        1,
        "the earlier reading is outside the selected source/time range"
    );
}

#[devkit::test]
async fn typed_lifecycle_moves_material_status_and_uses_hidden_run_identities(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let directory = tempfile::tempdir().unwrap();
    let history = directory.path().join("history.zsh");
    let original = ": 1600000000:0;synthetic material lifecycle\n";
    std::fs::write(&history, original).unwrap();
    let (_, staged) = domain(
        &w,
        Some(OPERATOR),
        "stage",
        json!({"path":[history],"parser":["zsh"],"follow":true,
        }),
    )
    .await;
    assert_eq!(staged["outcome"], "ok", "{staged}");
    let material: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM raw.materials WHERE parser='zsh-extended-history'")
            .fetch_one(&w.reads)
            .await
            .unwrap();
    let selection = format!("materials where id = {material} | fields parser as id");
    // Shell history is guarded: an agent without that grant is refused.
    let (_, refused) = rows_as(
        &w,
        AGENT,
        move_request("material-agent", &selection, "archive", true, false),
    )
    .await;
    assert!(
        refused.to_string().contains("current grants do not permit"),
        "{refused}"
    );
    let (_, preview) = rows_as(
        &w,
        OPERATOR,
        move_request("material-preview", &selection, "archive", true, false),
    )
    .await;
    assert_eq!(receipt(&preview)["cascade"]["materials"], 1);
    let (_, archived) = rows_as(
        &w,
        OPERATOR,
        move_request("material-archive", &selection, "archive", false, false),
    )
    .await;
    assert_eq!(receipt(&archived)["scope"]["materials"], json!([material]));
    let status: String = sqlx::query_scalar("SELECT status FROM raw.material_state WHERE id=$1")
        .bind(material)
        .fetch_one(&w.reads)
        .await
        .unwrap();
    assert_eq!(status, "archived");
    let (_, restored) = rows_as(
        &w,
        OPERATOR,
        move_request("material-restore", &selection, "restore", false, false),
    )
    .await;
    assert_eq!(receipt(&restored)["cascade"]["materials"], 1);
    let status: String = sqlx::query_scalar("SELECT status FROM raw.material_state WHERE id=$1")
        .bind(material)
        .fetch_one(&w.reads)
        .await
        .unwrap();
    assert_eq!(status, "live");
    assert_eq!(std::fs::read_to_string(&history).unwrap(), original);

    admit(&w, &["one run member", "second run member"], 1).await;
    let run: uuid::Uuid = sqlx::query_scalar(
        "SELECT run_id FROM core.events WHERE source='terminal.atuin' ORDER BY id DESC LIMIT 1",
    )
    .fetch_one(&w.reads)
    .await
    .unwrap();
    sqlx::query("INSERT INTO core.runs(id,name,host,events) VALUES($1,'synthetic-lifecycle','synthetic',2) ON CONFLICT(id) DO NOTHING")
        .bind(run).execute(&w.reads).await.unwrap();
    let selection = format!("runs where id = {run} | fields producer as id");
    let (_, archived) = rows_as(
        &w,
        AGENT,
        move_request("run-archive", &selection, "archive", false, false),
    )
    .await;
    assert_eq!(
        receipt(&archived)["cascade"]["archived"]["command.executed"],
        2
    );
    let operation = receipt(&archived)["operation"].as_str().unwrap();
    let (_, restored) = rows_as(
        &w,
        AGENT,
        move_request(
            "run-restore",
            &format!("op:{operation}"),
            "restore",
            false,
            false,
        ),
    )
    .await;
    assert_eq!(
        receipt(&restored)["cascade"]["restored"]["command.executed"],
        2
    );
}

#[devkit::test]
async fn typed_operation_undo_reverses_both_phases_and_retries_its_receipt(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    admit(&w, &["first undo subject", "second undo subject"], 0).await;
    let (_, archived) = rows_as(
        &w,
        AGENT,
        move_request("undo-archive", "events", "archive", false, true),
    )
    .await;
    let operation = receipt(&archived)["operation"].as_str().unwrap();
    assert_eq!(
        receipt(&archived)["undo"],
        format!("sinexctl op:{operation} undo")
    );
    assert_eq!(live_count(&w).await, 0);
    let selection = format!("op:{operation}");
    let before = operation_count(&w).await;
    let (_, preview) = rows_as(
        &w,
        AGENT,
        move_request("undo-preview", &selection, "undo", true, false),
    )
    .await;
    assert_eq!(
        receipt(&preview)["cascade"]["restored"]["command.executed"],
        2
    );
    assert_eq!(operation_count(&w).await, before);
    assert_eq!(live_count(&w).await, 0);
    let request = move_request("undo-once", &selection, "undo", false, false);
    let (_, undone) = rows_as(&w, AGENT, request.clone()).await;
    let undone = receipt(&undone).clone();
    assert_eq!(undone["cascade"]["restored"]["command.executed"], 2);
    assert_eq!(live_count(&w).await, 2);
    let before = operation_count(&w).await;
    let lost = sqlx::query("UPDATE core.operations o SET progress=o.progress-'steps' FROM core.operation_requests r WHERE o.id=r.operation_id AND r.request_id='undo-once'")
        .execute(&w.reads).await.unwrap();
    assert_eq!(lost.rows_affected(), 1);
    let (_, repeated) = rows_as(&w, AGENT, request).await;
    assert_eq!(receipt(&repeated), &undone);
    assert_eq!(operation_count(&w).await, before);
    assert_eq!(live_count(&w).await, 2);
    let (_, again) = rows_as(
        &w,
        AGENT,
        move_request("undo-same-target", &selection, "undo", false, false),
    )
    .await;
    assert_eq!(receipt(&again)["cascade"]["restored"], json!({}));
    assert_eq!(live_count(&w).await, 2);
    let selection = format!("op:{}", undone["operation"].as_str().unwrap());
    let (_, reversed) = rows_as(
        &w,
        AGENT,
        move_request("undo-the-undo", &selection, "undo", false, false),
    )
    .await;
    assert_eq!(
        receipt(&reversed)["cascade"]["archived"]["command.executed"],
        2
    );
    assert_eq!(live_count(&w).await, 0);
    let (_, again) = rows_as(
        &w,
        AGENT,
        move_request("repeat-undo-the-undo", &selection, "undo", false, false),
    )
    .await;
    assert_eq!(receipt(&again)["cascade"]["archived"], json!({}));
    assert_eq!(live_count(&w).await, 0);
}

#[devkit::test]
async fn typed_lifecycle_key_line_keeps_its_reading_and_rechecks_current_grants(
    db: devkit::pg::TestDatabase,
) {
    let mut revoked_api = None;
    let mut w = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(4),
        |api| {
            revoked_api = Some(api.clone());
            api.agent_grants = vec![Class::Guarded];
        },
    )
    .await;
    let mut original = command("synthetic protected reading", 0);
    original.class = Class::Guarded;
    let original_id = original.id;
    admit_events(&w, vec![original]).await;
    let key: String = sqlx::query_scalar("SELECT equivalence_key FROM core.events WHERE id=$1")
        .bind(original_id.0)
        .fetch_one(&w.reads)
        .await
        .unwrap();
    let selection = format!("sinex:key/terminal.atuin/command.executed/{key}");
    let mut composed = move_request(
        "key-read-archive-restore",
        &selection,
        "archive",
        false,
        false,
    );
    composed["arguments"]["steps"] = json!([{"verb":"read"},{"verb":"archive"},{"verb":"restore"}]);

    let (_, first) = rows_as(&w, AGENT, composed.clone()).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    assert_eq!(
        first["value"]["references"],
        json!([format!("sinex:ev/{original_id}")])
    );
    let steps = first["value"]["steps"].as_array().unwrap();
    assert_eq!(
        steps[0]["outcome"]["reply"]["reply"][0]["payload"]["command"],
        "synthetic protected reading"
    );
    assert_eq!(
        steps[1]["outcome"]["reply"]["reply"]["scope"]["events"],
        json!([original_id])
    );
    assert_eq!(
        steps[1]["outcome"]["reply"]["reply"]["cascade"]["archived"]["command.executed"],
        1
    );
    assert_eq!(
        steps[2]["outcome"]["reply"]["reply"]["scope"]["events"],
        json!([original_id])
    );
    assert_eq!(
        steps[2]["outcome"]["reply"]["reply"]["cascade"]["restored"]["command.executed"],
        1
    );
    assert_eq!(live_count(&w).await, 1);

    let mut archive = move_request("key-read-archive", &selection, "archive", false, false);
    archive["arguments"]["steps"] = json!([{"verb":"read"},{"verb":"archive"}]);
    let (_, archived) = rows_as(&w, AGENT, archive.clone()).await;
    assert_eq!(archived["outcome"], "ok", "{archived}");
    assert_eq!(live_count(&w).await, 0);
    let (_, missing) = rows_as(
        &w,
        AGENT,
        json!({"operation":"rows","arguments":{"selection":selection}}),
    )
    .await;
    assert!(missing.get("error").is_some(), "{missing}");
    // The accepted population survives a lost request reply even when the
    // live key has gone away.
    sqlx::query("UPDATE core.operations o SET progress=o.progress-'steps' FROM core.operation_requests r WHERE o.id=r.operation_id AND r.request_id='key-read-archive'")
        .execute(&w.reads).await.unwrap();
    let (_, archived_retry) = rows_as(&w, AGENT, archive.clone()).await;
    assert_eq!(archived_retry["value"], repeated_value(&archived));

    let replacement = command("synthetic open replacement", 0);
    let replacement_id = replacement.id;
    admit_events(&w, vec![replacement]).await;
    let (_, current) = rows_as(
        &w,
        AGENT,
        json!({"operation":"rows","arguments":{"selection":selection}}),
    )
    .await;
    assert_eq!(
        current["value"]["references"],
        json!([format!("sinex:ev/{replacement_id}")])
    );
    let before = operation_count(&w).await;
    let (_, relinked_retry) = rows_as(&w, AGENT, archive.clone()).await;
    assert_eq!(relinked_retry["value"], repeated_value(&archived));
    let (_, composed_retry) = rows_as(&w, AGENT, composed).await;
    assert_eq!(composed_retry["value"], repeated_value(&first));
    assert_eq!(operation_count(&w).await, before);
    assert_eq!(live_count(&w).await, 1);

    // Rebuild the route with the same token and actor, after its grant is revoked.
    let tokens = Tokens::new(Some(READ.into()), Some(AGENT.into()), Some(OPERATOR.into()));
    let revoked = revoked_api.unwrap();
    w.app = router(
        revoked.clone(),
        Arc::new(operation_table(revoked)),
        tokens,
        w.commits.subscribe(),
        w.read_models.subscribe(),
    );
    let (status, denied) = rows_as(&w, AGENT, archive).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert_eq!(denied["error"]["kind"], "refused", "{denied}");
    assert!(denied.get("value").is_none(), "{denied}");
    assert!(!denied.to_string().contains("synthetic protected reading"));
    assert_eq!(operation_count(&w).await, before);
    assert_eq!(live_count(&w).await, 1);

    let operation = &archived["value"]["steps"][1]["outcome"]["reply"]["reply"]["operation"];
    // A stopped run can have committed effects even if it still needs to finish.
    sqlx::query("UPDATE core.operations SET result='stopped_early' WHERE id=$1")
        .bind(operation.as_str().unwrap().parse::<uuid::Uuid>().unwrap())
        .execute(&w.reads)
        .await
        .unwrap();
    let (_, denied_resume) =
        domain(&w, Some(AGENT), "resume", json!({"operation":operation})).await;
    assert_eq!(denied_resume["error"]["kind"], "refused", "{denied_resume}");
    let (_, denied_restore) = rows_as(
        &w,
        AGENT,
        move_request(
            "exact-protected-restore",
            &format!("sinex:ev/{original_id}"),
            "restore",
            false,
            false,
        ),
    )
    .await;
    assert_eq!(
        denied_restore["error"]["kind"], "refused",
        "{denied_restore}"
    );
    assert_eq!(live_count(&w).await, 1);
}

#[devkit::test]
async fn typed_lifecycle_query_limit_and_order_survive_a_composed_move(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let oldest = command("oldest", 0);
    let newest = command("newest", 1);
    let outside = command("outside limit", 2);
    let ids = [oldest.id, newest.id];
    admit_events(&w, vec![oldest, newest, outside]).await;

    let request = json!({
        "operation":"rows", "request_id":"query-read-archive-restore", "deadline":null,
        "arguments":{
            "selection":"events | sort by when asc | limit 2 | fields text as id",
            "page_size":1,
            "steps":[{"verb":"read"},{"verb":"archive","all":true},{"verb":"restore","all":true}]
        }
    });
    let (_, first) = rows_as(&w, AGENT, request.clone()).await;
    let steps = first["value"]["steps"].as_array().unwrap();
    assert_eq!(
        first["value"]["references"],
        json!([format!("sinex:ev/{}", ids[0])])
    );
    assert_eq!(
        steps[1]["outcome"]["reply"]["reply"]["scope"]["events"],
        json!(ids)
    );
    assert_eq!(
        steps[2]["outcome"]["reply"]["reply"]["scope"]["events"],
        json!(ids)
    );
    assert_eq!(
        steps[2]["outcome"]["reply"]["reply"]["cascade"]["restored"]["command.executed"],
        2
    );
    assert_eq!(live_count(&w).await, 3);

    let next = first["next"][0]["request"].clone();
    let (_, continued) = rows_as(&w, AGENT, next).await;
    assert_eq!(
        continued["value"]["references"],
        json!([format!("sinex:ev/{}", ids[1])])
    );
    assert_eq!(continued["value"]["steps"].as_array().unwrap().len(), 1);
    let (_, repeat) = rows_as(&w, AGENT, request).await;
    assert_eq!(repeat["value"], repeated_value(&first));
}

#[devkit::test]
async fn typed_lifecycle_denies_a_protected_cascade_at_the_writer(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let root = command("synthetic open root", 0);
    let at = Timestamp::from_unix_secs(1_789_372_800).unwrap();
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
            parents: vec![root.id],
        },
        ReadingOrder(1),
        [1; 32],
        Class::Guarded,
    )
    .unwrap();
    let selection = format!("sinex:ev/{}", root.id);
    let before = submit_events(&w, vec![root, child]).await;
    let request = move_request("guarded-descendant", &selection, "archive", false, false);
    let (_, denied) = rows_as(&w, AGENT, request.clone()).await;
    assert_eq!(
        denied["value"]["steps"][0]["outcome"]["error"]["kind"], "refused",
        "{denied}"
    );
    assert_eq!(live_count(&w).await, 1);
    assert_eq!(
        sinex_store::query::current_seq(&mut w.reads.acquire().await.unwrap())
            .await
            .unwrap(),
        before
    );

    let (_, archived) = rows_as(&w, OPERATOR, request).await;
    assert_eq!(
        receipt(&archived)["cascade"]["archived"]["command.executed"],
        1
    );
    assert_eq!(
        receipt(&archived)["cascade"]["archived"]["shell.session"],
        1
    );
}

#[devkit::test]
async fn restore_checks_grants_for_a_competing_reading_and_retained_refusal(
    db: devkit::pg::TestDatabase,
) {
    let mut revoked_api = None;
    let mut w = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(4),
        |api| {
            revoked_api = Some(api.clone());
            api.agent_grants = vec![Class::Guarded];
        },
    )
    .await;
    let original = command("synthetic open subject", 0);
    let selection = format!("sinex:ev/{}", original.id);
    admit_events(&w, vec![original]).await;
    let (_, archived) = rows_as(
        &w,
        AGENT,
        move_request("archive-open", &selection, "archive", false, false),
    )
    .await;
    assert_eq!(archived["outcome"], "ok", "{archived}");

    let mut competing = command("synthetic private replacement", 0);
    competing.class = Class::Guarded;
    let competing_id = competing.id.to_string();
    admit_events(&w, vec![competing]).await;
    let restore = move_request("restore-open", &selection, "restore", false, false);
    let (_, accepted) = rows_as(&w, AGENT, restore.clone()).await;
    assert!(accepted.to_string().contains(&competing_id), "{accepted}");
    assert_eq!(live_count(&w).await, 1);
    let (_, preview) = rows_as(
        &w,
        AGENT,
        move_request("preview-open", &selection, "restore", true, false),
    )
    .await;
    let mut recorded_refusals = receipt(&preview)["refusals"].clone();
    assert_eq!(recorded_refusals[0]["related_event"], competing_id);
    // Model an older stopped operation whose result reached storage before
    // the request reply. Older receipts named the blocker only in the reason.
    recorded_refusals[0]
        .as_object_mut()
        .unwrap()
        .remove("related_event");
    sqlx::query(
        "INSERT INTO core.operations (id,kind,actor,scope,start_seq,progress,counts,result,refusals)
         SELECT (p->>'id')::uuid,'restore',p->>'actor',p->'scope',(p->>'start_seq')::bigint,
           '{\"phase\":0,\"batches\":1}'::jsonb,$1,'stopped_early',$2
         FROM core.operation_requests r JOIN core.operations o ON r.operation_id=o.id
         CROSS JOIN LATERAL (SELECT o.progress->'lifecycle'->'0' AS p) plan
         WHERE r.request_id='restore-open'",
    )
    .bind(serde_json::to_value(sinex_store::lifecycle::Counts::default()).unwrap())
    .bind(recorded_refusals)
    .execute(&w.reads)
    .await
    .unwrap();
    let (_, retained) = rows_as(&w, AGENT, restore.clone()).await;
    assert!(retained.to_string().contains(&competing_id), "{retained}");

    let revoked = revoked_api.unwrap();
    w.app = router(
        revoked.clone(),
        Arc::new(operation_table(revoked)),
        Tokens::new(Some(READ.into()), Some(AGENT.into()), Some(OPERATOR.into())),
        w.commits.subscribe(),
        w.read_models.subscribe(),
    );
    for request in [
        restore,
        move_request("preview-without-grant", &selection, "restore", true, false),
        move_request("restore-without-grant", &selection, "restore", false, false),
    ] {
        let (_, denied) = rows_as(&w, AGENT, request).await;
        let denied = denied.to_string();
        assert!(denied.contains("current grants"), "{denied}");
        assert!(!denied.contains(&competing_id), "{denied}");
        assert!(
            !denied.contains("another reading of the record"),
            "{denied}"
        );
    }
    assert_eq!(live_count(&w).await, 1);
}

#[devkit::test]
async fn an_archive_owned_by_the_writer_outlives_the_read_deadline(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["owned archive"], 0).await;
    let request = move_request("owned-archive", "events", "archive", false, true);
    blocked_archive(&w, "/v1/rows", request, receipt).await;
}

#[devkit::test]
async fn a_named_archive_owned_by_the_writer_outlives_the_read_deadline(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let event = command("named archive", 0);
    let request = json!({
        "operation": "lifecycle", "request_id": "named-archive",
        "arguments": {"act": "archive", "scope": {"by": "events", "events": [event.id]}},
    });
    admit_events(&w, vec![event]).await;
    blocked_archive(&w, "/v1/lifecycle", request, |answer| &answer["value"]).await;
}

/// Block the actual archive write past the read budget. The HTTP answer and
/// a retry must both report the one committed operation.
async fn blocked_archive(
    w: &World,
    route: &str,
    mut request: Value,
    receipt: fn(&Value) -> &Value,
) {
    let mut lock = w.reads.begin().await.unwrap();
    sqlx::query("LOCK TABLE audit.archive_changes IN SHARE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    request["deadline"] = json!(1000);
    let ((status, answer), ()) =
        tokio::join!(request_as(w, route, AGENT, request.clone()), async {
            tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
            lock.rollback().await.unwrap();
        });
    assert_eq!(status, StatusCode::OK, "{answer}");
    let applied = receipt(&answer);
    assert_eq!(
        applied["cascade"]["archived"]["command.executed"], 1,
        "{answer}"
    );
    request["deadline"] = Value::Null;
    let (status, retry) = request_as(w, route, AGENT, request).await;
    assert_eq!(status, StatusCode::OK, "{retry}");
    assert_eq!(receipt(&retry), applied);
    assert_eq!(live_count(w).await, 0);
}
