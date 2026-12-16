//! Staging through the API: an agent stages, a reader reads the stage.
use super::*;

/// A temporary directory spelled without links: an agent's roots must be
/// reached without any, and a test's temporary directory may sit under one.
fn real_tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .tempdir_in(std::fs::canonicalize(std::env::temp_dir()).unwrap())
        .unwrap()
}

/// A world whose operator lets agents stage from `root`.
async fn staging_from(db: devkit::pg::TestDatabase, root: &std::path::Path) -> World {
    let config = crate::binding_runner::Config {
        staging_roots: vec![root.to_path_buf()],
        ..Default::default()
    };
    world_with_config(db, config).await
}

#[devkit::test]
async fn stage_is_offered_through_the_api(db: devkit::pg::TestDatabase) {
    let dir = real_tempdir();
    let w = staging_from(db, dir.path()).await;
    let history = dir.path().join("history");
    std::fs::write(&history, ": 1600000000:0;synthetic staged command\n").unwrap();
    let staged = json!({"method": "stage", "path": [history], "follow": true});

    let (status, _) = call_unbounded(&w, Some(READ), staged.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = call_unbounded(&w, Some(AGENT), staged).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["outcome"], "ok", "{body}");
    let result = &body["result"];
    assert_eq!(result["result"], "ok");
    let file = &result["inventory"]["files"][0];
    assert_eq!(file["reading"], json!({"as": "parsed", "formats": ["zsh"]}));
    assert_eq!(
        file["products"]["terminal.zsh-history"]["accounting"]["new"], 1,
        "{file}"
    );
    let operation = result["operation"].as_str().unwrap().to_owned();

    let (_, shown) = call_unbounded(
        &w,
        Some(READ),
        json!({"method": "stage-show", "operation": operation}),
    )
    .await;
    assert_eq!(shown["outcome"], "ok", "{shown}");
    assert_eq!(shown["result"]["actor"], "agent");
    assert_eq!(shown["result"]["result"], "ok");
    assert_eq!(shown["result"]["inventory"], result["inventory"]);
    let (_, listed) = call_unbounded(&w, Some(READ), json!({"method": "stage-list"})).await;
    assert_eq!(listed["result"]["stages"][0]["operation"], operation);
    let (_, unfinished) = call_unbounded(
        &w,
        Some(READ),
        json!({"method": "stage-list", "active": true}),
    )
    .await;
    assert_eq!(unfinished["result"]["stages"], json!([]));
    // An ended stage does not resume.
    let (_, resumed) = call_unbounded(
        &w,
        Some(AGENT),
        json!({"method": "resume", "operation": operation}),
    )
    .await;
    assert_eq!(resumed["outcome"], "failed", "{resumed}");
}

#[devkit::test]
async fn a_stage_answers_with_its_inventory_before_it_reads(db: devkit::pg::TestDatabase) {
    let dir = real_tempdir();
    let w = staging_from(db, dir.path()).await;
    let unknown = dir.path().join("unknown.bin");
    std::fs::write(&unknown, b"synthetic bytes no parser declares").unwrap();
    let (_, body) = call_unbounded(
        &w,
        Some(AGENT),
        json!({"method": "stage", "path": [unknown]}),
    )
    .await;
    assert_eq!(body["outcome"], "ok", "{body}");
    assert_eq!(body["result"]["result"], Value::Null);
    let file = &body["result"]["inventory"]["files"][0];
    assert_eq!(file["reading"], json!({"as": "unparsed", "candidates": []}));
    assert_eq!(file["members"][0]["disposition"], "stored_not_interpreted");
    assert_eq!(file["material"], Value::Null, "answered before storing");
    // The stage reads on after the answer, to its end.
    let operation = body["result"]["operation"].clone();
    let mut shown = Value::Null;
    for _ in 0..600 {
        (_, shown) = call_unbounded(
            &w,
            Some(READ),
            json!({"method": "stage-show", "operation": operation}),
        )
        .await;
        if !shown["result"]["result"].is_null() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(shown["result"]["result"], "ok", "{shown}");
    let material = &shown["result"]["inventory"]["files"][0]["material"];
    assert!(material.is_string(), "{shown}");
    let parser: Option<String> =
        sqlx::query_scalar("SELECT parser FROM raw.materials WHERE id = $1::uuid")
            .bind(material.as_str().unwrap())
            .fetch_one(&w.reads)
            .await
            .unwrap();
    assert_eq!(parser, None);
}

#[devkit::test]
async fn a_stage_of_nothing_readable_is_refused(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    for (body, reason) in [
        (
            json!({"method": "stage", "path": ["/synthetic/absent"]}),
            "no such file",
        ),
        (json!({"method": "stage", "path": ["relative"]}), "absolute"),
        (
            json!({"method": "stage", "path": ["/a", "/b"], "parser": ["x", "y", "z"]}),
            "3 parsers for 2 paths",
        ),
    ] {
        let (_, answer) = call_unbounded(&w, Some(OPERATOR), body).await;
        assert_eq!(answer["outcome"], "failed", "{answer}");
        assert!(
            answer["failure"]["message"]
                .as_str()
                .unwrap()
                .contains(reason),
            "{answer}"
        );
    }
    let (_, missing) = call_unbounded(
        &w,
        Some(READ),
        json!({"method": "stage-show", "operation": uuid::Uuid::now_v7()}),
    )
    .await;
    assert_eq!(missing["outcome"], "failed");
}

/// An agent stages only under the declared source locations and the
/// operator's staging roots; the operator stages any path the daemon reads.
#[devkit::test]
async fn an_agent_stages_only_under_the_allowed_roots(db: devkit::pg::TestDatabase) {
    let dir = real_tempdir();
    let home = dir.path().join("home");
    let secret = home.join(".ssh/id_synthetic");
    std::fs::create_dir_all(secret.parent().unwrap()).unwrap();
    std::fs::write(&secret, b"synthetic key material").unwrap();
    let allowed = dir.path().join("exports");
    std::fs::create_dir(&allowed).unwrap();
    let export = allowed.join("unknown.bin");
    std::fs::write(&export, b"synthetic export bytes").unwrap();
    let mut config = crate::binding_runner::Config::default();
    config.discovery.home = Some(home.clone());
    config.staging_roots = vec![allowed.clone()];
    let w = world_with_config(db, config).await;

    for refused in [secret.clone(), home.join(".ssh")] {
        let (_, answer) = call_unbounded(
            &w,
            Some(AGENT),
            json!({"method": "stage", "path": [refused], "follow": true}),
        )
        .await;
        assert_eq!(answer["outcome"], "failed", "{answer}");
        let reason = answer["failure"]["message"].as_str().unwrap();
        assert!(reason.contains("needs the operator"), "{reason}");
        assert!(reason.contains(&allowed.display().to_string()), "{reason}");
    }
    let (_, answer) = call_unbounded(
        &w,
        Some(AGENT),
        json!({"method": "stage", "path": [export], "follow": true}),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let (_, answer) = call_unbounded(
        &w,
        Some(OPERATOR),
        json!({"method": "stage", "path": [secret], "follow": true}),
    )
    .await;
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(
        answer["result"]["inventory"]["files"][0]["reading"]["as"],
        "unparsed"
    );
}

#[devkit::test]
async fn library_add_outside_declared_roots_refused(db: devkit::pg::TestDatabase) {
    let dir = real_tempdir();
    let allowed = dir.path().join("allowed");
    let outside = dir.path().join("outside");
    std::fs::create_dir(&allowed).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let w = staging_from(db, &allowed).await;
    for method in ["library-add", "library-import"] {
        let (_, refused) =
            call_unbounded(&w, Some(AGENT), json!({"method": method, "path": outside})).await;
        assert_eq!(refused["outcome"], "failed", "{refused}");
        assert!(
            refused["failure"]["message"]
                .as_str()
                .unwrap()
                .contains("outside the places an agent may stage from"),
            "{refused}"
        );
        for (token, path) in [(AGENT, &allowed), (OPERATOR, &outside)] {
            let (_, accepted) =
                call_unbounded(&w, Some(token), json!({"method": method, "path": path})).await;
            assert_eq!(accepted["outcome"], "ok", "{accepted}");
        }
    }
}

#[devkit::test]
async fn background_stage_writer_failure_ends_stopped_early(db: devkit::pg::TestDatabase) {
    let dir = real_tempdir();
    let w = staging_from(db, dir.path()).await;
    let mut completed = sqlx::postgres::PgListener::connect_with(&w.reads)
        .await
        .unwrap();
    completed.listen("stage_finished").await.unwrap();
    for (name, condition, expected_materials) in [
        (
            "progress",
            "NEW.result IS NULL AND OLD.progress <> NEW.progress",
            0,
        ),
        ("end", "NEW.result = 'ok'", 1),
    ] {
        sqlx::raw_sql(&format!(
            r#"
            CREATE OR REPLACE FUNCTION reject_stage_write() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.kind = 'stage' THEN
                    IF {condition} THEN
                        RAISE EXCEPTION 'synthetic {name} write failure';
                    END IF;
                    IF NEW.result IS NOT NULL THEN
                        PERFORM pg_notify('stage_finished', NEW.id::text);
                    END IF;
                END IF;
                RETURN NEW;
            END $$;
            DROP TRIGGER IF EXISTS reject_stage_write ON core.operations;
            CREATE TRIGGER reject_stage_write BEFORE UPDATE ON core.operations
                FOR EACH ROW EXECUTE FUNCTION reject_stage_write();
        "#
        ))
        .execute(&w.reads)
        .await
        .unwrap();
        let input = dir.path().join(format!("{name}.bin"));
        std::fs::write(&input, b"synthetic bytes with no parser").unwrap();
        let (_, started) =
            call_unbounded(&w, Some(AGENT), json!({"method": "stage", "path": [input]})).await;
        assert_eq!(started["outcome"], "ok", "{started}");
        let operation = started["result"]["operation"].as_str().unwrap();
        let notification =
            tokio::time::timeout(std::time::Duration::from_secs(10), completed.recv())
                .await
                .expect("background stage records its terminal failure")
                .unwrap();
        assert_eq!(notification.payload(), operation);
        let (_, shown) = call_unbounded(
            &w,
            Some(READ),
            json!({"method": "stage-show", "operation": operation}),
        )
        .await;
        assert_eq!(shown["result"]["result"], "stopped_early", "{shown}");
        let failures = shown["result"]["failures"].as_array().unwrap();
        assert_eq!(
            failures,
            &vec![json!("database operation failed (P0001)")],
            "{shown}"
        );
        assert_eq!(
            shown["result"]["counts"]["stored_without_parser"],
            expected_materials,
        );
        assert_eq!(
            shown["result"]["inventory"]["files"][0]["material"].is_string(),
            expected_materials != 0,
        );
        let material_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM raw.materials m JOIN raw.inputs i ON i.id=m.input_id WHERE i.locator=$1",
        )
        .bind(input.display().to_string())
        .fetch_one(&w.reads)
        .await
        .unwrap();
        assert_eq!(material_rows, expected_materials);
    }
}
