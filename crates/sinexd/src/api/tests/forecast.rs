use super::*;

fn forecast(probability: f64) -> Value {
    json!({
        "target": "synthetic completion",
        "probability": probability,
        "criteria": "synthetic command observed",
        "horizon": "2099-01-01T00:00:00Z",
        "cutoff": "2026-01-01T00:00:00Z",
    })
}

async fn issue(w: &World, p: f64) -> Value {
    let (_, body) = domain(w, Some(OPERATOR), "forecast_issue", forecast(p)).await;
    assert_eq!(body["outcome"], "ok", "{body}");
    body["value"].clone()
}
async fn score(w: &World, token: &str) -> Value {
    let (_, body) = domain(w, Some(token), "forecast_report", json!({})).await;
    assert_eq!(body["outcome"], "ok", "{body}");
    body["value"].clone()
}
#[devkit::test]
async fn forecast_public_workflow_withdraws_archived_and_tombstoned_inputs(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let empty = score(&w, OPERATOR).await;
    assert_eq!(empty["report"]["status"], "not_estimable");
    assert!(empty["report"]["brier"].is_null());
    let issued = issue(&w, 0.8).await;
    let issued_ref = issued["citation"].as_str().unwrap();
    let (_, shown) = read_event(&w, OPERATOR, issued_ref).await;
    assert_eq!(event(&shown)["payload"]["by"], "operator");
    assert!(event(&shown)["material"].is_string());
    assert_eq!(score(&w, READ).await["report"]["issued"], 0);
    let evidence = command("synthetic forecast evidence", 0);
    let evidence_id = evidence.id.0.to_string();
    admit_events(&w, vec![evidence]).await;
    let (_, unknown) = domain(
        &w,
        Some(OPERATOR),
        "forecast_resolve",
        json!({"forecast":issued_ref,"outcome":"unknown","evidence":[evidence_id]}),
    )
    .await;
    assert_eq!(unknown["outcome"], "ok", "{unknown}");
    assert!(score(&w, OPERATOR).await["report"]["brier"].is_null());
    let (_, resolved) = domain(
        &w,
        Some(OPERATOR),
        "forecast_resolve",
        json!({"forecast":issued_ref,"outcome":"true","evidence":[evidence_id]}),
    )
    .await;
    assert_eq!(resolved["outcome"], "ok", "{resolved}");
    let report = score(&w, OPERATOR).await;
    assert!((report["report"]["brier"].as_f64().unwrap() - 0.04).abs() < 1e-12);
    assert_eq!(report["report"]["calibration"][8]["outcome_frequency"], 1.0);
    let (_, duplicate) = domain(
        &w,
        Some(OPERATOR),
        "forecast_resolve",
        json!({"forecast":issued_ref,"outcome":"false","evidence":[evidence_id]}),
    )
    .await;
    assert_eq!(duplicate["outcome"], "error");
    let resolution = resolved["value"]["citation"].as_str().unwrap();
    let (_, archived) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(resolution.to_string(), "archive"),
    )
    .await;
    assert_eq!(archived["outcome"], "ok", "{archived}");
    assert!(score(&w, OPERATOR).await["report"]["brier"].is_null());
    let (_, restored) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(resolution.to_string(), "restore"),
    )
    .await;
    assert_eq!(restored["outcome"], "ok", "{restored}");
    let (_, archived_evidence) = surface::rows_as(
        &w,
        OPERATOR,
        surface::lifecycle_request(evidence_id.to_string(), "archive"),
    )
    .await;
    assert_eq!(archived_evidence["outcome"], "ok", "{archived_evidence}");
    assert!(score(&w, OPERATOR).await["report"]["brier"].is_null());
    for method in ["archive", "tombstone"] {
        let (_, removed) = if method == "archive" {
            surface::rows_as(&w, OPERATOR, surface::lifecycle_request(issued_ref, method)).await
        } else {
            domain(&w, Some(OPERATOR), method, json!({"target":issued_ref})).await
        };
        assert_eq!(removed["outcome"], "ok", "{removed}");
        assert_eq!(score(&w, OPERATOR).await["report"]["issued"], 0);
    }
}
#[devkit::test]
async fn forecast_public_commands_refuse_invalid_inputs_and_ungranted_authors(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    for p in [-0.1, 1.01] {
        let (_, body) = domain(&w, Some(OPERATOR), "forecast_issue", forecast(p)).await;
        assert_eq!(body["outcome"], "error", "{body}");
    }
    let (_, body) = domain(&w, Some(AGENT), "forecast_issue", forecast(0.5)).await;
    assert_eq!(body["outcome"], "error", "{body}");
}

#[devkit::test]
async fn forecast_new_authoring_continues_after_an_unrelated_forecast_is_tombstoned(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let first = issue(&w, 0.2).await;
    for method in ["archive", "tombstone"] {
        let (_, body) = if method == "archive" {
            surface::rows_as(
                &w,
                OPERATOR,
                surface::lifecycle_request(first["citation"].as_str().unwrap(), method),
            )
            .await
        } else {
            domain(
                &w,
                Some(OPERATOR),
                method,
                json!({"target":first["citation"]}),
            )
            .await
        };
        assert_eq!(body["outcome"], "ok", "{body}");
    }
    let second = issue(&w, 0.7).await;
    assert_ne!(first["forecast"], second["forecast"]);
    assert_eq!(score(&w, OPERATOR).await["report"]["issued"], 1);
}

#[devkit::test]
async fn forecast_commands_preserve_temporal_and_evidence_boundaries(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let evidence = command("synthetic cutoff evidence", 0);
    let evidence_id = evidence.id.0.to_string();
    admit_events(&w, vec![evidence]).await;
    for change in [
        json!({"target":""}),
        json!({"criteria":""}),
        json!({"horizon":"2000-01-01T00:00:00Z"}),
        json!({"cutoff":"2099-01-01T00:00:00Z"}),
        json!({"information":[evidence_id]}),
    ] {
        let mut request = forecast(0.5);
        request
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let (_, body) = domain(&w, Some(OPERATOR), "forecast_issue", request).await;
        assert_eq!(body["outcome"], "error", "{body}");
    }
    let issued = issue(&w, 0.8).await;
    for change in [
        json!({"outcome":"maybe"}),
        json!({"at":"2000-01-01T00:00:00Z"}),
        json!({"at":"2099-01-01T00:00:00Z"}),
        json!({"evidence":[]}),
        json!({"evidence":["00000000-0000-7000-8000-000000000000"]}),
    ] {
        let mut request =
            json!({"forecast":issued["citation"],"outcome":"true","evidence":[evidence_id]});
        request
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let (_, body) = domain(&w, Some(OPERATOR), "forecast_resolve", request).await;
        assert_eq!(body["outcome"], "error", "{body}");
    }
    assert_eq!(score(&w, OPERATOR).await["report"]["unresolved"], 1);
}

#[devkit::test]
async fn forecast_report_refuses_conflicting_visible_resolution_records(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let issued = issue(&w, 0.8).await;
    let evidence = command("synthetic evidence for conflicting resolutions", 0);
    let evidence_id = evidence.id.0.to_string();
    admit_events(&w, vec![evidence]).await;
    let mut events = Vec::new();
    for outcome in [true, false] {
        let payload = sinex_model::event_types::forecast::Resolved {
            forecast: issued["forecast"].as_str().unwrap().into(),
            outcome: Some(outcome),
            outcome_at: None,
            evidence: vec![evidence_id.clone()],
            by: "agent".into(),
            at: Timestamp::now(),
        };
        events.push(
            Event::build(
                &payload,
                "forecast.request",
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                *blake3::hash(format!("{outcome}").as_bytes()).as_bytes(),
                Class::Guarded,
            )
            .unwrap(),
        );
    }
    admit_events(&w, events).await;
    let (_, body) = domain(&w, Some(OPERATOR), "forecast_report", json!({})).await;
    assert_eq!(body["outcome"], "error", "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("multiple visible known resolutions")
    );
}

#[devkit::test]
async fn a_relative_horizon_counts_forward_and_a_relative_cutoff_back(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let mut request = forecast(0.5);
    request["horizon"] = json!("30d");
    request["cutoff"] = json!("2h");
    let (_, body) = domain(&w, Some(OPERATOR), "forecast_issue", request).await;
    assert_eq!(body["outcome"], "ok", "{body}");
}

/// A client that lost the answer sends the same request again. It gets the
/// first receipt, though time has passed and the forecast is now resolved.
#[devkit::test]
async fn a_retried_forecast_returns_its_first_receipt(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let evidence = command("synthetic forecast evidence", 0);
    let evidence_id = evidence.id.0.to_string();
    admit_events(&w, vec![evidence]).await;
    let send = async |token: &str, id: &str, operation: &str, arguments: Value| {
        let request = command_surface::RunnableRequest::new(operation, arguments, id.to_owned());
        declared(&w, Some(token), request).await.1
    };
    let count = async || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM core.events WHERE event_type LIKE 'forecast.%'",
        )
        .fetch_one(&w.reads)
        .await
        .unwrap()
    };
    let issued = send(OPERATOR, "issue-1", "forecast_issue", forecast(0.8)).await;
    assert_eq!(issued["outcome"], "ok", "{issued}");
    let resolution = |outcome: &str| json!({"forecast": issued["value"]["citation"], "outcome": outcome, "evidence": [evidence_id]});
    let unknown = send(
        OPERATOR,
        "unknown-1",
        "forecast_resolve",
        resolution("unknown"),
    )
    .await;
    let known = send(OPERATOR, "known-1", "forecast_resolve", resolution("true")).await;
    assert_eq!(known["outcome"], "ok", "{known}");
    assert_eq!(count().await, 3);
    for (id, operation, arguments, first) in [
        ("issue-1", "forecast_issue", forecast(0.8), &issued),
        (
            "unknown-1",
            "forecast_resolve",
            resolution("unknown"),
            &unknown,
        ),
        ("known-1", "forecast_resolve", resolution("true"), &known),
    ] {
        let again = send(OPERATOR, id, operation, arguments.clone()).await;
        assert_eq!(again["value"], first["value"], "{again}");
        // The receipt needs the grant the write needed.
        let refused = send(AGENT, id, operation, arguments).await;
        assert_eq!(refused["outcome"], "error", "{refused}");
    }
    let changed = send(OPERATOR, "issue-1", "forecast_issue", forecast(0.3)).await;
    assert_eq!(changed["error"]["kind"], "conflict", "{changed}");
    assert_eq!(count().await, 3);
    let distinct = send(OPERATOR, "issue-2", "forecast_issue", forecast(0.8)).await;
    assert_ne!(distinct["value"]["event"], issued["value"]["event"]);
    assert_eq!(count().await, 4);
}
