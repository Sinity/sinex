//! A keyed derivation the configuration turns off is paused: admission still
//! marks its keys, and it computes them when it is turned on again.
use crate::support::daemon::{Daemon, OPERATOR};
use serde_json::json;
use sqlx::PgConnection;

async fn count(conn: &mut PgConnection, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(conn).await.unwrap()
}

const SESSIONS: &str = "SELECT count(*) FROM core.events e WHERE e.event_type = 'shell.session'
     AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)";
const WAITING: &str = "SELECT count(*) FROM derivation.dirty WHERE derivation = 'shell.sessions'";

#[devkit::test]
async fn a_derivation_turned_off_computes_what_arrived_once_it_is_on_again() {
    let mut daemon = Daemon::new(&[]);
    daemon.args.extend(["--day-start".into(), "04:00".into()]);
    daemon.config["derivations"]["shell.sessions"] = json!(false);
    let history = daemon.root().join("history");
    std::fs::write(&history, ": 1600000000:0;synthetic paused command\n").unwrap();
    daemon.start().await;
    let mut conn = daemon.inspect().await;

    // Off: the daemon admits the command and computes no session for it.
    let staged = daemon.call(
        OPERATOR,
        json!({"method": "stage", "path": [history], "parser": ["zsh"], "follow": true}),
    );
    assert_eq!(staged["result"], "ok", "{staged}");
    assert_eq!(
        daemon.rows(OPERATOR, "events where event_type = command.imported")["total"],
        1
    );
    daemon.stop().await;
    assert!(
        !daemon.store().join("telemetry").exists(),
        "the excluded telemetry source must not create a spool"
    );
    assert_eq!(count(&mut conn, SESSIONS).await, 0);
    assert!(
        count(&mut conn, WAITING).await > 0,
        "the paused derivation's key waits as a dirty key"
    );

    // On again, with no new input: the waiting key is computed.
    daemon.config["derivations"]["shell.sessions"] = json!(true);
    daemon.start().await;
    daemon.confirmed().await.event("shell.session").await;
    assert_eq!(count(&mut conn, WAITING).await, 0);
    let sessions = daemon.rows(
        OPERATOR,
        "events where event_type = shell.session | fields payload",
    );
    assert_eq!(sessions["total"], 1, "{sessions}");
    assert_eq!(sessions["rows"][0]["payload"]["commands"], 1, "{sessions}");
    daemon.stop().await;
}
