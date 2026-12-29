//! Version selection is a public operation, separate from comparison.
use super::*;

#[devkit::test]
async fn public_document_comparison_reports_unreadable_pdfs_and_continues(
    db: devkit::pg::TestDatabase,
) {
    crate::document_text::pdf_reader().expect("the development shell provides pdftotext");
    let w = world(db).await;
    let files = tempfile::tempdir().unwrap();
    for (name, bytes) in [
        (
            "missing-pages.pdf",
            b"%PDF-1.4\n1 0 obj\n<< /Type /Catalog >>\nendobj\n%%EOF\n".as_slice(),
        ),
        ("missing-catalog.pdf", b"%PDF-1.4\n%%EOF\n".as_slice()),
        ("readable.txt", b"synthetic document text\n".as_slice()),
    ] {
        let path = files.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        let (_, body) = domain(&w, Some(OPERATOR), "library_add", json!({"path":path})).await;
        assert_eq!(body["outcome"], "ok", "{body}");
        assert_eq!(body["value"]["copies_admitted"], 1, "{body}");
    }
    drop(files);

    let (status, body) = domain(
        &w,
        Some(AGENT),
        "recompute",
        json!({"derivation":"document.text","compare":true,"examples":0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "ok", "{body}");
    let id = body["value"]["comparison"].as_i64().unwrap();
    let summary = body["value"]["summary"].as_str().unwrap();
    assert!(summary.contains("refused 2"), "{summary}");
    assert!(summary.contains("input_unreadable"), "{summary}");
    assert!(!summary.contains(".pdf"), "{summary}");

    let (_, body) = domain(
        &w,
        Some(READ),
        "comparisons",
        json!({"derivation":"document.text"}),
    )
    .await;
    assert_eq!(body["outcome"], "ok", "{body}");
    let row = &body["value"]["rows"][0];
    assert_eq!(row["id"], id);
    assert_eq!(row["keys"], 3);
    assert_eq!(row["added"], 1);
    assert_eq!(row["removed"], 0);
    assert_eq!(row["context"]["refused"], 2);
    assert_eq!(
        row["context"]["refusal_reasons"],
        json!(["input_unreadable"])
    );
    assert_eq!(row["examples"], json!([]));
}

#[devkit::test]
async fn public_compare_and_switch_record_actor_refuse_reuse_and_accept_later_inputs(
    db: devkit::pg::TestDatabase,
) {
    let w = world_with_api(
        db,
        Default::default(),
        PgPoolOptions::new().max_connections(READ_CONNECTIONS),
        |api| {
            let tags = serde_json::from_value(json!([{
                "tag": "example", "event_type": "command.executed"
            }]))
            .unwrap();
            api.derivations =
                crate::derivation_runner::Catalog::new(&sinex_derivations::Configuration {
                    tags,
                    ..Default::default()
                })
                .unwrap();
        },
    )
    .await;
    admit(&w, &["pwd"], 0).await;
    let compare = || json!({"derivation":"tag.applier","compare":true});
    let (status, body) = domain(&w, Some(AGENT), "recompute", compare()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let comparison = body["value"]["comparison"]
        .as_i64()
        .unwrap_or_else(|| panic!("{body}"));
    let mut conn = w.reads.acquire().await.unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.operations WHERE kind='producer_switch'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(
        count, 0,
        "comparison must not select or archive producer history"
    );
    drop(conn);
    let switch = |id| json!({"derivation":"tag.applier","switch":id});
    let (_, body) = domain(&w, Some(AGENT), "recompute", switch(comparison)).await;
    assert_eq!(body["outcome"], "ok", "{body}");
    let (actor, scope): (String, Value) =
        sqlx::query_as("SELECT actor,scope FROM core.operations WHERE kind='producer_switch'")
            .fetch_one(&w.reads)
            .await
            .unwrap();
    assert_eq!(actor, "agent");
    assert_eq!(scope["comparison"], comparison);
    assert!(scope["settings"].is_string());
    let (_, body) = domain(&w, Some(AGENT), "recompute", switch(comparison)).await;
    assert_eq!(body["outcome"], "error", "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("already selected"),
        "{body}"
    );
    // An input committed after a comparison does not refuse its switch.
    let (_, body) = domain(&w, Some(AGENT), "recompute", compare()).await;
    let earlier = body["value"]["comparison"]
        .as_i64()
        .unwrap_or_else(|| panic!("{body}"));
    admit(&w, &["ls"], 1).await;
    let (_, body) = domain(&w, Some(AGENT), "recompute", switch(earlier)).await;
    assert_eq!(body["outcome"], "ok", "{body}");
    let switches: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.operations WHERE kind='producer_switch'")
            .fetch_one(&w.reads)
            .await
            .unwrap();
    assert_eq!(switches, 2);
}

/// Status names each derivation's selection by its version: none for one that
/// never ran, selected when the running version is the selected one, and a
/// pending switch only when another version is selected.
#[devkit::test]
async fn status_shows_a_pending_switch_only_for_another_version(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    async fn shell_sessions(w: &World) -> Value {
        let (_, body) = surface::status_call(w, Some(READ), json!({})).await;
        body["value"]["producer_versions"]
            .as_array()
            .unwrap_or_else(|| panic!("{body}"))
            .iter()
            .find(|producer| producer["name"] == "shell.sessions")
            .unwrap()
            .clone()
    }
    let never_run = shell_sessions(&w).await;
    assert_eq!(never_run["state"], "never_run", "{never_run}");
    assert!(never_run["selected_version"].is_null(), "{never_run}");
    let available = never_run["available_version"].as_i64().unwrap();
    sqlx::query(
        "INSERT INTO registry.derivations (name,kind,version,inputs,outputs)
         VALUES ('shell.sessions','keyed',$1,'{}','{}')",
    )
    .bind(available)
    .execute(&w.reads)
    .await
    .unwrap();
    let selected = shell_sessions(&w).await;
    assert_eq!(selected["state"], "selected", "{selected}");
    assert_eq!(selected["selected_version"], available);
    sqlx::query("UPDATE registry.derivations SET version = version - 1")
        .execute(&w.reads)
        .await
        .unwrap();
    let pending = shell_sessions(&w).await;
    assert_eq!(pending["state"], "pending_history_switch", "{pending}");
    // The pending version is refused a recompute until it is switched.
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "recompute",
        json!({"derivation":"shell.sessions"}),
    )
    .await;
    assert_eq!(body["outcome"], "error", "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("compare it and switch"),
        "{body}"
    );
}

/// A time range of a derivation is recomputed through the public command
/// with no comparison: no other version is selected, so the keys its inputs
/// touch in the range are marked.
#[devkit::test]
async fn public_recompute_marks_the_keys_of_a_time_range(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    // Admit the final boundary before either in-range row, then an older
    // command and finally the inclusive lower boundary.
    admit(&w, &["ls"], 60).await;
    admit(&w, &["pwd"], -3 * 24 * 60).await;
    admit(&w, &["git status", "git diff"], 0).await;
    let recompute = |since: &str, until: &str| json!({"derivation":"shell.sessions","since":since,"until":until});
    let (status, body) = domain(
        &w,
        Some(AGENT),
        "recompute",
        recompute("2026-09-14T08:00:00Z", "2026-09-14T09:00:00Z"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "ok", "{body}");
    assert_eq!(body["value"]["inputs_read"], 2, "{body}");
    let marked = body["value"]["keys_marked"].as_u64().unwrap();
    assert!(marked >= 1, "{body}");
    let dirty: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM derivation.dirty WHERE derivation = 'shell.sessions'",
    )
    .fetch_one(&w.reads)
    .await
    .unwrap();
    assert_eq!(u64::try_from(dirty).unwrap(), marked);
    let (_, body) = domain(
        &w,
        Some(AGENT),
        "recompute",
        recompute("2026-09-10T00:00:00Z", "2026-09-11T00:00:00Z"),
    )
    .await;
    assert_eq!(body["outcome"], "ok", "{body}");
    assert_eq!(body["value"]["keys_marked"], 0, "{body}");
    assert_eq!(body["value"]["inputs_read"], 0, "{body}");
}

#[devkit::test]
async fn one_sided_recomputes_do_not_assume_an_epoch_or_a_clock(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["old"], -30_000_000).await;
    admit(&w, &["today"], 0).await;
    admit(&w, &["future"], 40_000_000).await;
    for (bound, instant, absent) in [
        ("until", "1969-12-31T00:00:00Z", "since"),
        ("since", "2090-01-01T00:00:00Z", "until"),
    ] {
        let mut args = json!({"derivation":"shell.sessions", (bound):instant});
        let (_, body) = domain(&w, Some(AGENT), "recompute", args.clone()).await;
        assert_eq!(body["value"]["inputs_read"], 1, "{body}");
        assert_eq!(body["value"]["keys_marked"], 1, "{body}");
        args["compare"] = true.into();
        let (_, body) = domain(&w, Some(AGENT), "recompute", args).await;
        let id = body["value"]["comparison"].as_i64().unwrap();
        let (_, listed) = domain(
            &w,
            Some(READ),
            "comparisons",
            json!({"derivation":"shell.sessions"}),
        )
        .await;
        let row = &listed["value"]["rows"][0];
        assert_eq!(row["id"], id);
        assert_eq!(row["keys"], 1);
        assert_eq!(row[bound], instant);
        assert!(row[absent].is_null());
        let (_, switched) = domain(
            &w,
            Some(OPERATOR),
            "recompute",
            json!({"derivation":"shell.sessions","switch":id}),
        )
        .await;
        assert_ne!(switched["outcome"], "ok", "{switched}");
    }
}
