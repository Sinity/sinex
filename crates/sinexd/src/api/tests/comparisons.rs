use super::*;

#[devkit::test]
async fn comparisons_continue_from_the_last_row(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let mut expected = Vec::new();
    for _ in 0..3 {
        let (_, body) = domain(
            &world,
            Some(OPERATOR),
            "recompute",
            json!({"derivation":"shell.sessions","compare":true}),
        )
        .await;
        assert_eq!(body["outcome"], "ok", "{body}");
        expected.push(body["value"]["comparison"].as_i64().unwrap());
    }
    expected.reverse();
    let mut request = command_surface::RunnableRequest::new(
        "comparisons",
        json!({"derivation":"shell.sessions","page_size":1}),
        sinex_model::OperationId::new().to_string(),
    );
    let mut seen = Vec::new();
    loop {
        let (_, body) = declared(&world, Some(READ), request.clone()).await;
        assert_eq!(body["outcome"], "ok", "{body}");
        assert!(
            body["value"]["total"].is_null() || body["value"]["total"] == 3,
            "{body}"
        );
        let rows = body["value"]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "{body}");
        seen.push(rows[0]["id"].as_i64().unwrap());
        request.cursor = body["value"]["page"]["cursor"].as_str().map(str::to_owned);
        if let Some(cursor) = &request.cursor {
            assert_eq!(cursor, &seen.last().unwrap().to_string());
        } else {
            break;
        }
    }
    assert_eq!(seen, expected);
}

#[devkit::test]
async fn comparison_examples_do_not_disclose_a_host_key_or_unpublished_values(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let mut event = command("private-command", 0);
    // Shell sessions only consume commands from a declared fusion source.
    event.source = "terminal.atuin-history".into();
    event.class = Class::Guarded;
    let id = event.id.0;
    admit_events(&w, vec![event]).await;
    let (_, trial) = domain(
        &w,
        Some(OPERATOR),
        "recompute",
        json!({"derivation":"shell.sessions","compare":true}),
    )
    .await;
    assert_eq!(trial["outcome"], "ok", "{trial}");
    let summary = trial["value"]["summary"].as_str().unwrap();
    assert!(summary.contains("added 1"), "{summary}");
    assert!(!summary.contains("kestrel"), "{summary}");
    assert!(!summary.contains("/src/tide"), "{summary}");
    let comparison = trial["value"]["comparison"].as_i64().unwrap();
    let stored: Value =
        sqlx::query_scalar("SELECT examples FROM derivation.comparisons WHERE id=$1")
            .bind(comparison)
            .fetch_one(&w.reads)
            .await
            .unwrap();
    assert_eq!(stored[0]["kind"], "added");
    assert_eq!(stored[0]["event_type"], "shell.session");
    assert!(stored[0].get("key").is_none());
    assert!(stored[0]["new"].get("hash").is_none());

    // A retained trial can predate today's writer. Its old reference must
    // use today's grants, even if its JSON contains a stale payload copy.
    let retained = json!([{
        "kind":"changed", "key":{"host":"kestrel"},
        "event_type":"command.executed", "changed_fields":["command","private-map-key"],
        "old":{"event":id,"class":"guarded","hash":"private-hash","payload":"stale-copy"},
        "new":{"event":null,"class":"guarded","hash":"private-hash","payload":"stale-copy"}
    }]);
    sqlx::query("UPDATE derivation.comparisons SET examples=$1 WHERE id=$2")
        .bind(retained)
        .bind(comparison)
        .execute(&w.reads)
        .await
        .unwrap();
    for token in [READ, OPERATOR] {
        let (_, reply) = domain(
            &w,
            Some(token),
            "comparisons",
            json!({"derivation":"shell.sessions"}),
        )
        .await;
        assert_eq!(reply["outcome"], "ok", "{reply}");
        let example = &reply["value"]["rows"][0]["examples"][0];
        assert_eq!(example["kind"], "changed");
        assert_eq!(example["old"]["event"], json!(id));
        assert_eq!(example["changed_fields"], json!(["command"]));
        assert!(example.get("key").is_none());
        assert!(!example.to_string().contains("private-hash"));
        assert!(!example.to_string().contains("stale-copy"));
        if token == READ {
            assert_eq!(example["old"]["payload"], json!({"withheld":"guarded"}));
        } else {
            assert_eq!(example["old"]["payload"]["command"], "private-command");
        }
    }
}
