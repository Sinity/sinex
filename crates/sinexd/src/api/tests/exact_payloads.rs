use super::*;

fn follow_rows(seen: &str) -> Vec<Value> {
    seen.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|data| serde_json::from_str(data).ok())
        .collect()
}

#[devkit::test]
async fn no_rules_preserve_credential_shaped_payloads_for_equal_grant_callers(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let rules: i64 = sqlx::query_scalar("SELECT count(*) FROM privacy.rules")
        .fetch_one(&w.reads)
        .await
        .unwrap();
    assert_eq!(rules, 0);
    let token = format!("ghp_{}", "z".repeat(36));
    let texts = [
        format!("git clone https://synthetic:{token}@example.test/repository"),
        "--secret=\"unfinished --token=\"synthetic-output-value\" tail".into(),
        "-----BEGIN PRIVATE KEY-----\nsynthetic body\n-----END PRIVATE KEY-----".into(),
    ];
    let mut events: Vec<_> = texts
        .iter()
        .enumerate()
        .map(|(i, text)| command(text, i as i64))
        .collect();
    let key = format!("--secret={token}");
    events[1].payload["extra"] = json!({key: ["synthetic nested value", false, null]});
    let expected: Vec<_> = events.iter().map(|event| event.payload.clone()).collect();
    admit_events(&w, events).await;
    for token in [READ, AGENT, OPERATOR] {
        let (status, reply) = query(&w, token, "events | sort by when", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reply["outcome"], "ok", "{reply}");
        assert!(
            reply["notes"]
                .as_array()
                .unwrap()
                .contains(&json!(DATA_NOTICE)),
            "{reply}"
        );
        let rows = reply["value"]["population"]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), expected.len());
        for (row, payload) in rows.iter().zip(&expected) {
            assert_eq!(&row["payload"], payload);
            assert_eq!(
                row["payload"]["command"].as_str().unwrap().as_bytes(),
                payload["command"].as_str().unwrap().as_bytes()
            );
        }
    }
    let stored = sqlx::query_scalar::<_, Value>("SELECT payload FROM core.events ORDER BY ts_orig")
        .fetch_all(&w.reads)
        .await
        .unwrap();
    assert_eq!(stored, expected);
}

#[devkit::test]
async fn no_rules_preserve_nested_keys_in_follow_and_cursor_pages(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let request =
        HttpRequest::get("/v1/follow?deadline=none&query=events%20%7C%20sort%20by%20when")
            .header("authorization", format!("Bearer {READ}"))
            .body(Body::empty())
            .unwrap();
    let response = w.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body();
    let mut seen = String::new();
    read_until(&mut stream, &mut seen, "event: notice").await;
    let key = "--secret=\"unfinished --token=\"synthetic-key-value\" tail";
    let mut second = command("late-key-row", 1);
    second.payload["extra"] = json!({"nested":[{key:"kept", "ordinary":false}],"value":"--secret=synthetic-follow-value"});
    let expected = vec![command("safe-first-row", 0).payload, second.payload.clone()];
    admit_events(&w, vec![command("safe-first-row", 0), second]).await;
    read_until(&mut stream, &mut seen, "synthetic-key-value").await;
    read_until(&mut stream, &mut seen, "late-key-row").await;
    let rows = follow_rows(&seen);
    assert_eq!(rows.len(), 2, "{seen}");
    for (row, payload) in rows.iter().zip(&expected) {
        assert_eq!(&row["payload"], payload);
    }
    let (_, first) = query(&w, READ, "events | sort by when", Some(1), None).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    assert_eq!(
        first["value"]["population"]["rows"][0]["payload"],
        expected[0]
    );
    let cursor = first["value"]["population"]["page"]["cursor"]
        .as_str()
        .unwrap();
    for _ in 0..2 {
        let (_, reply) = query(&w, READ, "events | sort by when", Some(1), Some(cursor)).await;
        assert_eq!(reply["outcome"], "ok", "{reply}");
        assert_eq!(
            reply["value"]["population"]["rows"][0]["payload"],
            expected[1]
        );
        assert!(reply["value"]["population"]["page"]["cursor"].is_null());
    }
}

#[devkit::test]
async fn no_rules_preserve_credential_shaped_request_errors(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    for quote in ['"', '\''] {
        let text =
            format!("--secret={quote}unfinished --token={quote}synthetic-error-value{quote} tail");
        let (status, body) = call_unbounded(
            &w,
            Some(OPERATOR),
            json!({"method":"recompute","derivation":"synthetic","since":text}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["outcome"], "failed", "{body}");
        let reason = body["failure"]["message"].as_str().unwrap();
        assert!(reason.contains(&text), "{body}");
        assert!(reason.contains("not a time"), "{body}");
        // Every command reads its time arguments like `context --since`.
        for since in ["2h", "yesterday", "2026-09-14", "2026-09-14T10:00:00Z"] {
            let (_, body) = call_unbounded(
                &w,
                Some(OPERATOR),
                json!({"method":"recompute","derivation":"synthetic","since":since}),
            )
            .await;
            let reason = body["failure"]["message"].as_str().unwrap_or_default();
            assert!(!reason.contains("not a time"), "{since}: {body}");
        }
        let query = format!("events where {text}");
        let encoded: String = query.bytes().map(|byte| format!("%{byte:02X}")).collect();
        let request = HttpRequest::get(format!("/v1/follow?deadline=none&query={encoded}"))
            .header("authorization", format!("Bearer {READ}"))
            .body(Body::empty())
            .unwrap();
        let response = w.app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["outcome"], "failed", "{body}");
        // The query refusal shows the submitted line, unmasked, under its caret.
        // A double quote opens a string left unterminated; a single quote is
        // not a string delimiter, so that line parses and names a field
        // `events` does not have.
        let kind = if quote == '"' {
            "invalid_query"
        } else {
            "unknown_field"
        };
        assert_eq!(body["failure"]["kind"], kind, "{body}");
        assert!(
            body["failure"]["caret"].as_str().unwrap().contains(&text),
            "{body}"
        );
    }
}
