//! Public command discovery and implemented recall shapes.
use super::*;

#[devkit::test]
async fn a_command_cannot_borrow_another_route_or_accept_unrecognized_fields(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let (status, answer) = post_json(
        &w,
        "/v1/analysis-catalog",
        Some(OPERATOR),
        json!({"operation":"tombstone", "arguments":{"target":"x"}, "request_id":"mismatched-route"}),
    ).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
    assert_eq!(answer["error"]["kind"], "not_found");
    for arguments in [
        json!({"a":"sinex:ev/a"}),
        json!({"a":"sinex:ev/a", "b":"sinex:ev/b", "actor":"operator"}),
    ] {
        let (status, answer) = domain(&w, Some(OPERATOR), "same", arguments).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
        assert_eq!(answer["error"]["kind"], "bad_request", "{answer}");
    }
}

#[devkit::test]
async fn discovery_lists_implemented_commands_and_decisions_require_write_access(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let response = w
        .app
        .clone()
        .oneshot(
            HttpRequest::get("/v1/commands")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let catalog: Vec<command_surface::OperationDescription> =
        serde_json::from_slice(&bytes).unwrap();
    for (name, route, access) in [
        ("stage", "/v1/stage", command_surface::Access::Write),
        ("same", "/v1/same", command_surface::Access::Write),
        ("distinct", "/v1/distinct", command_surface::Access::Write),
        (
            "withdraw_decision",
            "/v1/withdraw-decision",
            command_surface::Access::Write,
        ),
        (
            "analysis_catalog",
            "/v1/analysis-catalog",
            command_surface::Access::Read,
        ),
        (
            "tombstone",
            "/v1/tombstone",
            command_surface::Access::Permanent,
        ),
    ] {
        let entry = catalog.iter().find(|row| row.spec.name == name).unwrap();
        assert_eq!(entry.spec.http_route.as_deref(), Some(route));
        assert_eq!(entry.spec.access, access);
        assert_eq!(entry.spec.command, [name.replace('_', "-")]);
    }
    for operation in ["same", "distinct", "withdraw_decision"] {
        let value = json!({"a":"sinex:ev/a", "b":"sinex:ev/b"});
        let (status, _) = domain(&w, Some(READ), operation, value.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, body) = domain(&w, Some(AGENT), operation, value).await;
        // Decisions cite guarded records, which this agent token is not granted.
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["outcome"], "error");
        assert_eq!(body["error"]["kind"], "refused", "{body}");
        assert!(!body["error"]["message"].as_str().unwrap().is_empty());
    }
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(&w.reads)
        .await
        .unwrap();
    assert_eq!(events, 0);
}

#[devkit::test]
async fn recall_time_and_day_work_and_a_missing_mark_is_reported(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit_events(
        &w,
        vec![
            command("synthetic recall first", 0),
            command("synthetic recall second", 1),
        ],
    )
    .await;
    for around in ["2026-09-14T08:00:00Z ±90s", "2026-09-14"] {
        let (status, body) = recall(&w, READ, json!({"selection":around})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["outcome"], "ok", "{body}");
        let population = &body["value"]["population"];
        assert_eq!(population["total"], 2, "{body}");
        assert_eq!(population["rows"].as_array().unwrap().len(), 2);
        assert!(population["recall"].is_object());
    }
    let (_, body) = recall(&w, READ, json!({"selection":"mark"})).await;
    // No mark selects no rows: an empty answer that still says why.
    assert_eq!(body["outcome"], "empty", "{body}");
    assert_eq!(
        body["value"]["population"]["recall"]["status"],
        "no_known_moment_mark"
    );
}
