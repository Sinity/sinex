use super::*;

#[devkit::test]
async fn producer_requests_bind_identity_before_dispatch(db: devkit::pg::TestDatabase) {
    let grants = crate::ingress::fetch::ProducerGrants::from([(
        "allowed".into(),
        crate::ingress::fetch::Grants {
            public_context: true,
            ..Default::default()
        },
    )]);
    let harness = Harness::start_with_grants(db, grants).await;
    let call = async |producer: &str, operation: &str, arguments: serde_json::Value| {
        let request = command_surface::RunnableRequest::new(
            operation,
            arguments,
            sinex_model::OperationId::new().to_string(),
        );
        sinex_transport::replies::request_json::<command_surface::Answer<serde_json::Value>>(
            &harness.client,
            harness.subjects.request(producer),
            producer,
            &request,
            Duration::from_secs(5),
        )
        .await
        .unwrap()
    };
    // No policy is configured. Only the authorized reader learns this.
    let allowed = call("allowed", "public_context", json!({})).await;
    assert_eq!(allowed.value().unwrap()["state"], "unavailable");
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let socket = crate::api::router(
        harness.api.clone(),
        harness.requests.operations.clone(),
        crate::api::Tokens::new(Some("reader".into()), None, None),
        watch::channel(0).1,
        watch::channel(()).1,
    );
    let request = command_surface::RunnableRequest::new(
        "public_context",
        json!({}),
        sinex_model::OperationId::new().to_string(),
    );
    let reply = socket
        .oneshot(
            axum::http::Request::post("/v1/public-context")
                .header("authorization", "Bearer reader")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::to_vec(&request).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reply.status(), axum::http::StatusCode::OK);
    let bytes = reply.into_body().collect().await.unwrap().to_bytes();
    let socket_answer: command_surface::Answer<serde_json::Value> =
        serde_json::from_slice(&bytes).unwrap();
    assert_eq!(socket_answer.value(), allowed.value());
    let denied = call("denied", "public_context", json!({})).await;
    assert_eq!(
        denied.failure().unwrap().kind,
        command_surface::FailureKind::Refused
    );
    let forged = call("allowed", "public_context", json!({"producer":"denied"})).await;
    assert!(forged.failure().is_some());
    // Even an operation with no arguments must not inherit the host's read access.
    let status = call("allowed", "status", json!({})).await;
    assert_eq!(
        status.failure().unwrap().kind,
        command_surface::FailureKind::Refused
    );
}
