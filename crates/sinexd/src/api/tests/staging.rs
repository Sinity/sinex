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
async fn a_stage_answers_with_its_inventory_before_it_reads(db: devkit::pg::TestDatabase) {
    let dir = real_tempdir();
    let w = staging_from(db, dir.path()).await;
    let unknown = dir.path().join("unknown.bin");
    std::fs::write(&unknown, b"synthetic bytes no parser declares").unwrap();
    let (_, body) = domain(&w, Some(AGENT), "stage", json!({"path": [unknown]})).await;
    assert_eq!(body["outcome"], "ok", "{body}");
    assert_eq!(body["value"]["result"], Value::Null);
    let file = &body["value"]["inventory"]["files"][0];
    assert_eq!(file["reading"], json!({"as": "unparsed", "candidates": []}));
    assert_eq!(file["members"][0]["disposition"], "stored_not_interpreted");
    assert_eq!(file["material"], Value::Null, "answered before storing");
    // The stage reads on after the answer, to its end.
    let operation = body["value"]["operation"].clone();
    let mut shown = Value::Null;
    for _ in 0..600 {
        (_, shown) = domain(
            &w,
            Some(READ),
            "stage_show",
            json!({"operation": operation}),
        )
        .await;
        if !shown["value"]["result"].is_null() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(shown["value"]["result"], "ok", "{shown}");
    let material = &shown["value"]["inventory"]["files"][0]["material"];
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
        let (_, started) = domain(&w, Some(AGENT), "stage", json!({"path": [input]})).await;
        assert_eq!(started["outcome"], "ok", "{started}");
        let operation = started["value"]["operation"].as_str().unwrap();
        let notification =
            tokio::time::timeout(std::time::Duration::from_secs(10), completed.recv())
                .await
                .expect("background stage records its terminal failure")
                .unwrap();
        assert_eq!(notification.payload(), operation);
        let (_, shown) = domain(
            &w,
            Some(OPERATOR),
            "stage_show",
            json!({"operation": operation}),
        )
        .await;
        assert_eq!(shown["value"]["result"], "stopped_early", "{shown}");
        let failures = shown["value"]["failures"].as_array().unwrap();
        assert_eq!(
            failures,
            &vec![json!("database operation failed (P0001)")],
            "{shown}"
        );
        assert_eq!(
            shown["value"]["counts"]["stored_without_parser"],
            expected_materials,
        );
        assert_eq!(
            shown["value"]["inventory"]["files"][0]["material"].is_string(),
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
        if name == "end" {
            // The input has left the staging area after the material committed.
            // Retrying finalization needs only the operation's saved inventory.
            std::fs::remove_file(&input).unwrap();
            sqlx::query("DROP TRIGGER reject_stage_write ON core.operations")
                .execute(&w.reads)
                .await
                .unwrap();
            let (_, resumed) =
                domain(&w, Some(OPERATOR), "resume", json!({"operation":operation})).await;
            assert_eq!(resumed["outcome"], "ok", "{resumed}");
            assert_eq!(resumed["value"]["inventory"], shown["value"]["inventory"]);
        }
    }
}
