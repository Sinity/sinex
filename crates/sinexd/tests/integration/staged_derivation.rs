//! Stored source positions and derived outputs across actual daemon requests.
use crate::support::daemon::{Daemon, OPERATOR};
use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;

fn stage(daemon: &Daemon, path: &Path, parser: &str) -> Value {
    let report = daemon.call(
        OPERATOR,
        json!({
            "method": "stage", "path": [path], "parser": [parser],
            "follow": true, "batch_events": 1
        }),
    );
    assert_eq!(report["result"], "ok", "{report}");
    report
}

#[devkit::test]
async fn restarted_directory_reader_observes_files_removed_after_its_committed_capture() {
    let mut daemon = Daemon::new(&[]);
    let vault = daemon.root().join("vault");
    std::fs::create_dir(&vault).unwrap();
    std::fs::write(vault.join("a.md"), "alpha").unwrap();
    std::fs::write(vault.join("b.md"), "beta").unwrap();
    daemon.start().await;
    let staged = stage(&daemon, &vault, "notes");
    assert_eq!(
        staged["sources"]["knowledge.notes-vault"]["accounting"]["new"], 2,
        "{staged}"
    );
    let notes = |daemon: &Daemon| {
        let page = daemon.rows(OPERATOR,
            "events where event_type = note.document | sort by payload.path | fields id, state, material, offset, payload");
        assert_eq!(page["total"], 2, "{page}");
        page["rows"].clone()
    };
    let before = notes(&daemon);
    for (i, (name, text)) in [("a.md", "alpha"), ("b.md", "beta")]
        .into_iter()
        .enumerate()
    {
        assert_eq!(before[i]["state"], "present");
        assert_eq!(before[i]["payload"]["path"], name);
        assert_eq!(before[i]["payload"]["text"], text);
    }
    let material = before[0]["material"].as_str().unwrap();
    assert_eq!(before[1]["material"], material);
    let first = before[0]["offset"].as_u64().unwrap();
    let second = before[1]["offset"].as_u64().unwrap();
    assert!(first < second);
    // The acquisition cursor is private. It must cover the committed bytes
    // of both records, even though they were admitted in separate batches.
    let cursor: Value =
        sqlx::query_scalar("SELECT cursor FROM raw.positions WHERE cursor->>'material' = $1")
            .bind(material)
            .fetch_one(&mut daemon.inspect().await)
            .await
            .unwrap();
    assert_eq!(cursor["through"], second + 4, "{cursor}");
    daemon.stop().await;

    std::fs::remove_file(vault.join("a.md")).unwrap();
    daemon.start().await;
    stage(&daemon, &vault, "notes");
    let after = notes(&daemon);
    assert_eq!(after[0]["payload"]["path"], "a.md");
    assert_eq!(after[0]["state"], "removed");
    assert_eq!(after[1], before[1], "the unchanged reading survives intact");
    let parts = daemon.rows(
        OPERATOR,
        "materials where parser = notes-vault | sort by part | fields id, hash, previous_part",
    );
    assert_eq!(parts["total"], 2, "{parts}");
    assert_eq!(parts["rows"][0]["id"], material);
    assert_eq!(parts["rows"][1]["previous_part"], material);
    // Both the removal and the surviving reading still cite the original
    // bytes, not the later bundle recording the absence.
    for (i, offset) in [first, second].into_iter().enumerate() {
        let id = after[i]["id"].as_str().unwrap();
        let trace = daemon.rows(OPERATOR, &format!("trace sinex:ev/{id}"));
        let record = &trace["rows"][0];
        assert_eq!(record["material"], material, "{trace}");
        assert_eq!(record["offset"], offset, "{trace}");
        assert_eq!(record["bytes"], parts["rows"][0]["hash"], "{trace}");
    }
    daemon.stop().await;
}

// Keyed derivations have no stream cursor. Admission marks their inputs
// synchronously, and only a result covering the mark retires it.
async fn pending_fusion(conn: &mut sqlx::PgConnection) -> Option<i64> {
    sqlx::query_scalar(
        "SELECT min(last_dirty_seq) FROM derivation.dirty WHERE derivation = 'command.fusion'",
    )
    .fetch_one(conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn a_changed_input_replaces_outputs_downstream() {
    let mut daemon = Daemon::new(&[]);
    let path = daemon.root().join("history.db");
    let history = rusqlite::Connection::open(&path).unwrap();
    history.execute_batch(
        "CREATE TABLE history(id TEXT PRIMARY KEY, timestamp INTEGER, duration INTEGER,
            exit INTEGER, command TEXT, cwd TEXT, session TEXT, hostname TEXT, deleted_at INTEGER);
         INSERT INTO history VALUES ('1', 1718438400000000000, 2000000000, 0, 'make', '/p', 's', 'box:u', NULL);"
    ).unwrap();
    // Pause fusion so even a fast runner cannot retire the marks before
    // we see which command positions it must cover.
    daemon.config["derivations"]["command.fusion"] = json!(false);
    daemon.start().await;
    let mut inspector = daemon.inspect().await;
    let mut confirmed = daemon.confirmed().await;
    let mut previous = None;
    for (exit, failed) in [(0, 0), (2, 1)] {
        if exit != 0 {
            // The provider corrects the same row after it has been read.
            assert_eq!(
                history
                    .execute("UPDATE history SET exit = ? WHERE id = '1'", [exit])
                    .unwrap(),
                1
            );
        }
        stage(&daemon, &path, "atuin");
        let command = confirmed.event("command.executed").await;
        let pending = pending_fusion(&mut inspector).await;
        assert!(
            pending.is_some_and(|seq| seq >= command.commit_seq),
            "fusion must cover {command:?}, oldest pending mark: {pending:?}"
        );
        let session = confirmed.event("shell.session").await;
        assert!(session.commit_seq > command.commit_seq);
        let sessions = daemon.rows(
            OPERATOR,
            "events where event_type = shell.session | fields id, payload, parents",
        );
        assert_eq!(sessions["total"], 1, "{sessions}");
        let row = &sessions["rows"][0];
        assert_eq!(row["id"], session.event.to_string());
        assert_eq!(row["payload"]["commands"], 1, "{row}");
        assert_eq!(row["payload"]["failed"], failed, "{row}");
        assert_eq!(row["parents"], json!([command.event]), "{row}");
        let trace = daemon.rows(OPERATOR, &format!("trace sinex:ev/{}", session.event));
        let reading = &trace["rows"][1];
        assert_eq!(reading["id"], command.event.to_string(), "{trace}");
        assert_eq!(reading["payload"]["native_id"], "1");
        assert_eq!(reading["payload"]["exit_code"], exit);
        assert_eq!(reading["offset"], 0);
        let mut bytes = json!({"_rowid":1,"id":"1","timestamp":1718438400000000000i64,
            "duration":2000000000,"exit":exit,"command":"make","cwd":"/p","session":"s",
            "hostname":"box:u","deleted_at":null})
        .to_string();
        bytes.push('\n');
        assert_eq!(
            reading["bytes"],
            format!("blake3:{}", blake3::hash(bytes.as_bytes()).to_hex())
        );
        if let Some(old) = previous.replace(session.event) {
            assert_ne!(session.event, old);
        }
    }
    daemon.stop().await;
    daemon.config["derivations"]["command.fusion"] = json!(true);
    daemon.start().await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while pending_fusion(&mut inspector).await.is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "fusion did not consume the pending commands: {}",
            daemon.log()
        )
    });
    let fused = daemon.rows(OPERATOR, "events where event_type = command.fused");
    assert_eq!(fused["total"], 0, "one shell saw it: {fused}");
    daemon.stop().await;
}
