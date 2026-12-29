//! A client naming another protocol is refused before its request is
//! decoded; one naming this daemon's, or none, is served.
use super::*;

async fn post(w: &World, route: &str, protocol: Option<&str>, body: Value) -> (StatusCode, Value) {
    let mut request = HttpRequest::post(route)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {READ}"));
    if let Some(protocol) = protocol {
        request = request
            .header(sinex_commands::PROTOCOL_HEADER, protocol)
            .header(sinex_commands::BUILD_HEADER, "synthetic-old-build");
    }
    let response = w
        .app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[devkit::test]
async fn another_protocol_is_refused_before_its_request_is_read(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let rows = json!({"operation": "rows", "arguments": {"selection": "events"}, "request_id": "r-1", "deadline": null});
    // A body no build would decode: the refusal comes before decoding.
    let undecodable = json!({"not": "a request"});
    for body in [rows.clone(), undecodable] {
        let (status, answer) = post(&w, "/v1/rows", Some("0000000000000000"), body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["outcome"], "error", "{answer}");
        assert_eq!(
            answer["error"]["code"], "daemon_protocol_mismatch",
            "{answer}"
        );
        let message = answer["error"]["message"].as_str().unwrap();
        assert!(message.contains("synthetic-old-build"), "{message}");
    }
    // A streaming client must be able to decode the same refusal before
    // opening the event stream, even if its query is invalid.
    let response = w
        .app
        .clone()
        .oneshot(
            HttpRequest::get("/v1/follow")
                .header(sinex_commands::PROTOCOL_HEADER, "0000000000000000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let answer: command_surface::Answer<Value> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        answer.failure().unwrap().code.as_deref(),
        Some("daemon_protocol_mismatch")
    );
    // This daemon's protocol, or none named, is served.
    for protocol in [Some(sinex_commands::protocol_identity()), None] {
        let (status, answer) = post(&w, "/v1/rows", protocol, rows.clone()).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_ne!(answer["outcome"], "error", "{answer}");
    }
}
