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
    // No policy is configured. Only the authorized reader learns this.
    let allowed = harness
        .operation::<Value>("allowed", "public_context", json!({}))
        .await;
    assert_eq!(allowed.value().unwrap()["state"], "unavailable");
    let socket_answer = harness
        .socket::<Value>("reader", "/v1/public-context", "public_context", json!({}))
        .await;
    assert_eq!(socket_answer.value(), allowed.value());
    let denied = harness
        .operation::<Value>("denied", "public_context", json!({}))
        .await;
    assert_eq!(
        denied.failure().unwrap().kind,
        command_surface::FailureKind::Refused
    );
    let forged = harness
        .operation::<Value>("allowed", "public_context", json!({"producer":"denied"}))
        .await;
    assert!(forged.failure().is_some());
    // Even an operation with no arguments must not inherit the host's read access.
    let status = harness
        .operation::<Value>("allowed", "status", json!({}))
        .await;
    assert_eq!(
        status.failure().unwrap().kind,
        command_surface::FailureKind::Refused
    );
}
