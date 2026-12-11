use super::*;

async fn state(world: &World) -> Value {
    let seq = sinex_store::query::current_seq(&mut world.reads.acquire().await.unwrap())
        .await
        .unwrap();
    let mut tables = Vec::new();
    for table in ["events", "archive", "operations"] {
        let (_, body) = query(world, OPERATOR, &format!("{table} | count"), None, None).await;
        assert_eq!(body["outcome"], "ok", "{body}");
        tables.push(body["value"]["population"]["rows"].clone());
    }
    json!({"seq":seq,"tables":tables})
}

async fn preview(world: &World, mut request: Value) {
    let before = state(world).await;
    request["dry-run"] = json!(true);
    let (_, body) = call_unbounded(world, Some(OPERATOR), request).await;
    assert_eq!(body["outcome"], "ok", "{body}");
    assert_eq!(body["result"]["compare_only"], true, "{body}");
    assert_eq!(state(world).await, before, "{body}");
}

async fn archived(world: &World) -> String {
    admit(world, &["synthetic lifecycle target"], 0).await;
    let (_, body) = surface::rows_as(
        world,
        OPERATOR,
        surface::lifecycle_request("sources where source = terminal.atuin", "archive"),
    )
    .await;
    assert_eq!(body["outcome"], "ok", "{body}");
    surface::lifecycle_receipt(&body)["operation"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn preview_rows(world: &World, mut request: Value) {
    let before = state(world).await;
    request["arguments"]["steps"][0]["dry_run"] = json!(true);
    let (_, answer) = surface::rows_as(world, OPERATOR, request).await;
    assert_eq!(
        surface::lifecycle_receipt(&answer)["compare_only"],
        true,
        "{answer}"
    );
    assert_eq!(state(world).await, before, "{answer}");
}

#[devkit::test]
async fn archive_dry_run_changes_nothing(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    admit(&world, &["synthetic lifecycle target"], 0).await;
    preview_rows(
        &world,
        surface::lifecycle_request("sources where source = terminal.atuin", "archive"),
    )
    .await;
}

#[devkit::test]
async fn restore_dry_run_changes_nothing(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let operation = archived(&world).await;
    preview_rows(
        &world,
        surface::lifecycle_request(format!("op:{operation}"), "restore"),
    )
    .await;
}

#[devkit::test]
async fn tombstone_dry_run_changes_nothing(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let operation = archived(&world).await;
    preview(&world, json!({"method":"tombstone","operation":operation})).await;
}

#[devkit::test]
async fn tombstone_uses_the_selected_reading_even_when_a_projection_renames_id(
    db: devkit::pg::TestDatabase,
) {
    let world = world(db).await;
    let other = command("leave this reading archived", 1);
    let selected = command(&other.id.0.to_string(), 0);
    let ids = (selected.id.0, other.id.0);
    admit_events(&world, vec![selected, other]).await;
    let (_, archived) = surface::rows_as(
        &world,
        OPERATOR,
        surface::lifecycle_request("sources where source = terminal.atuin", "archive"),
    )
    .await;
    assert_eq!(archived["outcome"], "ok", "{archived}");
    let cut = sinex_store::query::current_seq(&mut world.reads.acquire().await.unwrap())
        .await
        .unwrap();
    admit(&world, &["later independent reading"], 2).await;
    let target = format!(
        "archive where id = {} | as of seq {cut} | fields text as id",
        ids.0
    );
    let request = json!({"method":"tombstone","target":target});
    let mut preview_request = request.clone();
    preview_request["dry-run"] = json!(true);
    let (_, compared) = call_unbounded(&world, Some(OPERATOR), preview_request).await;
    assert_eq!(compared["outcome"], "ok", "{compared}");
    assert_eq!(compared["result"]["scope"]["events"], json!([ids.0]));
    assert_eq!(
        compared["result"]["cascade"]["tombstoned"]["command.executed"],
        1
    );
    assert!(
        sqlx::query_scalar::<_, uuid::Uuid>("SELECT event_id FROM core.event_tombstones")
            .fetch_all(&world.reads)
            .await
            .unwrap()
            .is_empty(),
    );

    let (_, moved) = call_unbounded(&world, Some(OPERATOR), request).await;
    assert_eq!(moved["outcome"], "ok", "{moved}");
    let operation = moved["result"]["operation"].as_str().unwrap();
    let started_at: i64 = sqlx::query_scalar("SELECT start_seq FROM core.operations WHERE id = $1")
        .bind(operation.parse::<uuid::Uuid>().unwrap())
        .fetch_one(&world.reads)
        .await
        .unwrap();
    assert_eq!(started_at, cut);
    let tombstoned =
        sqlx::query_scalar::<_, uuid::Uuid>("SELECT event_id FROM core.event_tombstones")
            .fetch_all(&world.reads)
            .await
            .unwrap();
    assert_eq!(tombstoned, vec![ids.0]);
    let untouched: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM audit.archived WHERE event_id = $1)")
            .bind(ids.1)
            .fetch_one(&world.reads)
            .await
            .unwrap();
    assert!(untouched);
}

#[devkit::test]
async fn undo_dry_run_changes_nothing(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let operation = archived(&world).await;
    preview_rows(
        &world,
        surface::lifecycle_request(format!("op:{operation}"), "undo"),
    )
    .await;
}

#[devkit::test]
async fn replay_dry_run_changes_nothing(db: devkit::pg::TestDatabase) {
    let world = world(db).await;
    let dir = tempfile::tempdir().unwrap();
    let history = dir.path().join("history");
    std::fs::write(&history, ": 1600000000:0;synthetic replay target\n").unwrap();
    let (_, staged) = call_unbounded(
        &world,
        Some(OPERATOR),
        json!({"method":"stage","path":[history],"parser":["zsh"],"follow":true}),
    )
    .await;
    assert_eq!(staged["outcome"], "ok", "{staged}");
    let (_, materials) = query(
        &world,
        OPERATOR,
        "materials where parser = zsh-extended-history | fields id",
        None,
        None,
    )
    .await;
    assert_eq!(materials["outcome"], "ok", "{materials}");
    assert_eq!(materials["value"]["population"]["total"], 1, "{materials}");
    let material = materials["value"]["population"]["rows"][0]["id"]
        .as_str()
        .unwrap();
    preview(&world, json!({"method":"replay","material":[material]})).await;
}
