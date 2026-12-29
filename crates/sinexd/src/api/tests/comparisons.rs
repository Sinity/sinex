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
