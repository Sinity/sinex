//! The real-daemon fixture: a staged source read back through the public
//! surfaces, startup progress for a stalled or failed daemon, reaping, and
//! the read-only inspection role.
use crate::support::daemon::{AGENT, Daemon, OPERATOR, READ};
use serde_json::json;

/// An agent stages a synthetic history through the API; the committed
/// reading is published, read back with its source bytes' identity, and the
/// stage is shown to readers.
#[devkit::test]
async fn an_agent_stages_a_source_and_readers_see_the_committed_reading() {
    let mut daemon = Daemon::new(&[]);
    let inputs = daemon.staging_root();
    daemon.start().await;
    let mut confirmed = daemon.confirmed().await;
    let history = inputs.join("history");
    let bytes = b": 1600000000:0;synthetic staged command\n";
    std::fs::write(&history, bytes).unwrap();
    let staged = json!({"method": "stage", "path": [history], "follow": true});

    let (status, _) = daemon.reply(Some(READ), staged.clone());
    assert_eq!(status, 403, "a reader cannot stage");
    let result = daemon.call(AGENT, staged);
    assert_eq!(result["result"], "ok", "{result}");
    let file = &result["inventory"]["files"][0];
    assert_eq!(file["reading"], json!({"as": "parsed", "formats": ["zsh"]}));
    assert_eq!(
        file["products"]["terminal.zsh-history"]["accounting"]["new"], 1,
        "{file}"
    );
    let operation = result["operation"].as_str().unwrap().to_owned();

    let committed = confirmed.event("command.imported").await;
    let rows = daemon.rows(READ, "events where event_type = command.imported");
    assert_eq!(rows["total"], 1, "{rows}");
    assert_eq!(rows["rows"][0]["id"], committed.event.to_string(), "{rows}");
    let trace = daemon.rows(OPERATOR, &format!("trace sinex:ev/{}", committed.event));
    let shown = &trace["rows"][0];
    assert_eq!(shown["id"], committed.event.to_string(), "{trace}");
    assert_eq!(shown["payload"]["command"], "synthetic staged command");
    assert_eq!(shown["offset"], 0, "the record starts the file");
    assert_eq!(
        shown["bytes"],
        format!("blake3:{}", blake3::hash(bytes).to_hex()),
        "the material is the staged file's bytes"
    );

    let shown = daemon.call(
        READ,
        json!({"method": "stage-show", "operation": operation}),
    );
    assert_eq!(shown["actor"], "agent");
    assert_eq!(shown["result"], "ok");
    assert_eq!(shown["inventory"], result["inventory"]);
    let listed = daemon.call(READ, json!({"method": "stage-list"}));
    assert_eq!(listed["stages"][0]["operation"], operation);
    let unfinished = daemon.call(READ, json!({"method": "stage-list", "active": true}));
    assert_eq!(unfinished["stages"], json!([]));
    // An ended stage does not resume.
    let (_, resumed) = daemon.reply(
        Some(AGENT),
        json!({"method": "resume", "operation": operation}),
    );
    assert_eq!(resumed["outcome"], "failed", "{resumed}");
    daemon.stop().await;
}

/// A daemon whose broker accepts the connection and never answers stalls
/// in its NATS phase; the fixture reports that phase and reaps the daemon.
#[devkit::test]
async fn a_stalled_daemon_reports_its_last_phase_and_is_reaped() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut daemon = Daemon::new(&[]);
    daemon.nats_url = Some(format!("nats://{}", silent.local_addr().unwrap()));
    daemon.spawn();
    // The daemon announces its phase before it connects.
    let (_held, _) = tokio::time::timeout(std::time::Duration::from_secs(30), silent.accept())
        .await
        .expect("daemon connects to test broker")
        .unwrap();
    let progress = daemon
        .wait_for(Some("connecting to the broker"))
        .await
        .unwrap();
    assert_eq!(progress.phase.as_deref(), Some("connecting to the broker"));
    assert!(!progress.ready);
    daemon.stop().await;
}

/// A daemon refusing its configuration exits with the phase it reached, and
/// dropping the fixture reaps the process, its database, its streams and its
/// files.
#[devkit::test]
async fn a_failed_daemon_and_its_services_are_reaped() {
    for refused in [false, true] {
        let mut daemon = Daemon::new(&[]);
        if refused {
            daemon.config["derivations"]["no.such.derivation"] = json!(true);
        }
        daemon.spawn();
        let ready = daemon.wait_for(None).await.map(|_| ());
        let (mut server, oid) = daemon.database_identity().await;
        let (url, prefix, root) = (
            daemon.nats.url().to_owned(),
            daemon.nats.prefix().to_owned(),
            daemon.root().to_owned(),
        );
        if refused {
            let not_ready = ready.unwrap_err();
            assert_eq!(
                not_ready.phase.as_deref(),
                Some("claiming and recovering the writer")
            );
            assert!(!not_ready.status.unwrap().success());
            assert!(
                not_ready.log.contains("no.such.derivation"),
                "{}",
                not_ready.log
            );
        } else {
            ready.unwrap();
            assert!(
                streams(&url, &prefix).await > 0,
                "the daemon made its streams"
            );
        }
        drop(daemon);
        assert_eq!(streams(&url, &prefix).await, 0);
        assert!(!root.exists());
        // A later test may take the same slot name; the fixture's own
        // database is gone.
        let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_database WHERE oid = $1")
            .bind(oid)
            .fetch_one(&mut server)
            .await
            .unwrap();
        assert_eq!(remaining, 0);
    }
}

/// Inspection reads product tables but cannot write them, while the daemon
/// admits through its own connection.
#[devkit::test]
async fn inspection_cannot_write_while_the_daemon_admits() {
    let mut daemon = Daemon::new(&[]);
    let inputs = daemon.staging_root();
    daemon.start().await;
    let mut inspect = daemon.inspect().await;
    let refused = sqlx::query("INSERT INTO core.counters(name, value) VALUES ('inspection', 1)")
        .execute(&mut inspect)
        .await
        .unwrap_err();
    assert_eq!(
        refused.as_database_error().unwrap().code().as_deref(),
        Some("42501"),
        "insufficient privilege"
    );
    let history = inputs.join("history");
    std::fs::write(&history, b": 1600000000:0;synthetic admitted command\n").unwrap();
    let mut confirmed = daemon.confirmed().await;
    let staged = daemon.call(AGENT, json!({"method": "stage", "path": [history]}));
    assert!(staged["operation"].is_string(), "{staged}");
    let committed = confirmed.event("command.imported").await;
    let stored: i64 = sqlx::query_scalar("SELECT commit_seq FROM core.events WHERE id = $1")
        .bind(uuid::Uuid::parse_str(&committed.event.to_string()).unwrap())
        .fetch_one(&mut inspect)
        .await
        .unwrap();
    assert_eq!(stored, committed.commit_seq);
    daemon.stop().await;
}

async fn streams(url: &str, prefix: &str) -> usize {
    use futures::TryStreamExt;
    let js = async_nats::jetstream::new(async_nats::connect(url).await.unwrap());
    let named = format!("{}_", prefix.to_ascii_uppercase());
    js.stream_names()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .iter()
        .filter(|name| name.starts_with(&named))
        .count()
}
