//! Isolated real-daemon deliveries and their outlets, through the
//! public commands.
use crate::support::daemon::{Daemon, OPERATOR};
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};
use std::{
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};

fn moment_note(daemon: &Daemon, text: &str) -> Value {
    let request = json!({"operation":"rows", "request_id":sinex_model::OperationId::new().to_string(),
        "deadline":null,"arguments":{"steps":[{"verb":"note","text":text}]}});
    let answer = daemon.line(OPERATOR, request);
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(
        answer["value"]["steps"][0]["outcome"]["status"], "done",
        "{answer}"
    );
    assert_eq!(
        answer["value"]["steps"][0]["outcome"]["reply"]["kind"], "written",
        "{answer}"
    );
    answer["value"]["steps"][0]["outcome"]["reply"]["reply"].clone()
}
async fn wait_scalar(conn: &mut PgConnection, sql: &str, minimum: i64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let count: i64 = sqlx::query_scalar(sql).fetch_one(&mut *conn).await.unwrap();
        if count >= minimum {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected {minimum}: {sql}, got {count}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
/// Automatic storage watches can already be present before the fixture
/// adds its rules. Only API watches establish the baseline for these inputs.
const ADOPTED: &str = "SELECT count(*) FROM core.signal_checkpoints,
    jsonb_each(state->'rules') AS rule WHERE rule.value #>> '{active,via}' = 'api'";
/// Outlet attempts with a result, for deliveries on one channel.
fn attempts(channel: &str, result: &str) -> String {
    format!(
        "SELECT count(*) FROM core.events o JOIN core.events d ON d.event_type='signal.delivery' AND d.payload->>'delivery_id'=o.payload->>'delivery_id' WHERE o.event_type='signal.outcome' AND o.payload->'outcome'->>'outcome'='attempt' AND o.payload->'outcome'->'result'->>'outcome'='{result}' AND d.payload->'delivery'->'fired'->>'channel'='{channel}'"
    )
}
async fn start_signals(daemon: &mut Daemon) -> PgConnection {
    daemon.start().await;
    let mut conn = daemon.inspect().await;
    wait_scalar(&mut conn, "SELECT count(*) FROM core.signal_checkpoints", 1).await;
    conn
}

/// A derived event would wake watches independently of the read models.
async fn quiet_daemon(allowed: &[&str]) -> (Daemon, PgConnection) {
    let mut daemon = Daemon::new(allowed);
    crate::support::daemon::disable_derivations(&mut daemon.config);
    daemon.config["signals"] = json!({"interrupt_budget_per_hour":4,"quiet_hours":null,"notifications":null,"outlets":{"values":{},"actions":{},"deadline_ms":1000}});
    let conn = start_signals(&mut daemon).await;
    (daemon, conn)
}

fn rule(name: &str, deliver: &str) -> Value {
    json!({"name":name,"query":"events where event_type = operator.mark","fires":"on_new","for":0,"min_change":1,"deliver":deliver,"target":if deliver=="value"{Some("recorded")}else{None},"command":if deliver=="action"{Some("controlled")}else{None},"interrupt":false,"quiet_hours":null,"rate_limit":null,"scope":null,"enabled":true})
}

fn stage_history(daemon: &Daemon, history: &Path, contents: &str) {
    std::fs::write(history, contents).unwrap();
    let staged = daemon.call(
        OPERATOR,
        "stage",
        json!({"path":[history],"parser":["zsh"],"follow":true}),
    );
    assert_eq!(staged["result"], "ok", "{staged}");
}

#[devkit::test]
async fn signal_start_stays_unknown_for_plain_history_after_reevaluation() {
    let (mut daemon, mut conn) = quiet_daemon(&["sinex.signals"]).await;
    let mut watch = rule("history", "notice");
    watch["query"] = json!("events where event_type = command.imported | fields id");
    daemon.call(
        OPERATOR,
        "watch",
        json!({"action":"add","name":"history","rule":watch.to_string()}),
    );
    wait_scalar(&mut conn, ADOPTED, 1).await;

    stage_history(
        &daemon,
        &daemon.root().join("history"),
        "plain command\n: 1600000000:0;timed command\n",
    );
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'",
        2,
    )
    .await;

    // A later commit forces a fresh query of both occurrences. Compare its
    // checkpoint with the original deliveries and the readings they cited.
    moment_note(&daemon, "reevaluate history");
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.signal_checkpoints WHERE (state->>'observed_seq')::bigint >=
         (SELECT max(commit_seq) FROM core.events WHERE event_type='operator.mark')",
        1,
    )
    .await;
    daemon.stop().await;
    let saved = sinex_store::signals::load(&mut conn, "fixture")
        .await
        .unwrap()
        .unwrap();
    let deliveries: Vec<(Value, i64)> = sqlx::query_as(
        "SELECT d.payload->'delivery'->'fired', trunc(extract(epoch FROM p.ts_coided)*1000)::bigint
         FROM core.events d JOIN core.events p ON p.id = ANY(core.event_parent_ids(d.id))
         WHERE d.event_type='signal.delivery' AND p.event_type='command.imported'
         ORDER BY p.record_offset",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(deliveries.len(), 2);
    for ((payload, observed), start) in deliveries.into_iter().zip([None, Some(1_600_000_000_000)])
    {
        let fired: ::signals::Fired = serde_json::from_value(payload).unwrap();
        let row = &fired.basis[0];
        assert_eq!((row.start, row.observed), (start, observed));
        let evaluator = &saved.checkpoint.evaluator;
        assert!(evaluator.now() > fired.matched);
        let again = evaluator
            .observed_row(&fired.trigger.rule, &row.occurrence)
            .unwrap();
        assert_eq!((again.start, again.observed), (start, observed));
    }
}

/// An action is recorded unknown and committed before its command starts; an
/// unknown attempt is never run again after a restart, and the writer is never
/// held while a command runs.
#[devkit::test]
async fn real_daemon_checkpoints_precede_effects_and_unknown_actions_survive_restart() {
    let mut daemon = Daemon::new(&["sinex.telemetry", "sinex.signals"]);
    let root = daemon.root().to_owned();
    let script = root.join("controlled");
    let action_log = root.join("actions");
    let entered = root.join("entered");
    let release = root.join("release");
    let value = root.join("value.json");
    std::fs::write(&script,b"#!/usr/bin/env bash\nowner=$PPID\nprintf '%s\\n' \"${@: -1}\" >> \"$1\"\ntouch \"$2\"\nwhile kill -0 \"$owner\" 2>/dev/null && [[ ! -e \"$3\" ]]; do sleep 0.01; done\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    daemon.config["signals"] = json!({"interrupt_budget_per_hour":1,"quiet_hours":null,"notifications":null,"outlets":{"values":{"recorded":{"kind":"file","path":value}},"actions":{"controlled":{"program":script,"arguments":[action_log,entered,release]}},"deadline_ms":10000}});
    let mut conn = start_signals(&mut daemon).await;
    let mut invalid = rule("unconfigured", "action");
    invalid["command"] = json!("missing");
    assert_eq!(
        daemon
            .reply(
                OPERATOR,
                "watch",
                json!({"action":"add","name":"unconfigured","rule":invalid.to_string()})
            )
            .1["outcome"],
        "error"
    );
    for (name, deliver) in [("file", "value"), ("controlled", "action")] {
        daemon.call(
            OPERATOR,
            "watch",
            json!({"action":"add","name":name,"rule":rule(name,deliver).to_string()}),
        );
    }
    // Both rules are adopted, with their empty baseline, before the input.
    wait_scalar(&mut conn, ADOPTED, 2).await;
    let first = moment_note(&daemon, "synthetic first occurrence");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !entered.exists() {
        daemon.assert_running();
        assert!(Instant::now() < deadline, "{}", daemon.log());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let unknown: i64 = sqlx::query_scalar(&attempts("action", "unknown"))
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        unknown, 1,
        "unknown is committed before the controlled child starts"
    );
    // The blocked outside command does not own the writer. The public moment note
    // returns a committed source record while that process is still waiting.
    let second = moment_note(&daemon, "synthetic writer independence");
    assert_ne!(first["event"], second["event"]);
    assert!(!release.exists());
    daemon.crash();
    // The configured child stops when its owning daemon disappears.
    std::fs::write(&release, b"released").unwrap();
    let before = std::fs::read_to_string(&action_log).unwrap();
    assert_eq!(before.lines().count(), 1);
    std::fs::rename(
        root.join("daemon.log"),
        root.join("daemon-before-restart.log"),
    )
    .unwrap();
    daemon.start().await;
    // The second, genuinely unseen occurrence executes; the unknown first
    // attempt remains terminal instead of being retried on process restart.
    wait_scalar(&mut conn, &attempts("action", "delivered"), 1).await;
    let lines = std::fs::read_to_string(&action_log).unwrap();
    assert_eq!(
        lines.lines().count(),
        2,
        "one line per original occurrence: {lines}"
    );
    let refs = lines.lines().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(refs.len(), 2, "unknown occurrence was not executed twice");
    // Action and value outlets finish independently. The action outcome does
    // not establish that either value delivery has reached its file yet.
    wait_scalar(&mut conn, &attempts("value", "delivered"), 2).await;
    // The value target receives the whole delivery (common signals: a value
    // delivery is written to its configured target).
    let value: Value = serde_json::from_slice(&std::fs::read(&value).unwrap()).unwrap();
    assert_eq!(value["fired"]["channel"], "value");
    assert_eq!(value["decision"]["decision"], "run");
    assert!(
        value["fired"]["basis"][0]["reference"]
            .as_str()
            .unwrap()
            .starts_with("sinex:ev/")
    );
    let answer = daemon.rows_page(OPERATOR, "events where event_type = signal.delivery", 100);
    assert_eq!(
        answer["total"], 4,
        "only two rules times two source occurrences: {answer}"
    );
    // Rules and outcomes are request records with real run
    // provenance: two rules, and per value delivery an unknown and a
    // delivered attempt, per action an unknown, and one delivered.
    let owned:i64=sqlx::query_scalar("SELECT count(*) FROM core.events e JOIN raw.materials m ON m.id=e.material_id JOIN core.runs r ON r.id=e.run_id JOIN core.manifests manifest ON manifest.id=r.manifest_id WHERE e.event_type IN ('signal.rule','signal.outcome') AND manifest.build <> ''").fetch_one(&mut conn).await.unwrap();
    assert_eq!(owned, 2 + 2 * 2 + 2 + 1);
    let copied_sources:i64=sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='signal.delivery' AND material_id IS NOT NULL").fetch_one(&mut conn).await.unwrap();
    assert_eq!(
        copied_sources, 0,
        "deliveries cite their parents, never an independent source copy"
    );
    // Each delivery cites its rule and the mark it matched.
    let cited:i64=sqlx::query_scalar("SELECT count(*) FROM core.events d WHERE d.event_type='signal.delivery' AND core.event_parent_ids(d.id) && ARRAY(SELECT id FROM core.events WHERE event_type='signal.rule') AND core.event_parent_ids(d.id) && ARRAY(SELECT id FROM core.events WHERE event_type='operator.mark')").fetch_one(&mut conn).await.unwrap();
    assert_eq!(cited, 4);
    daemon.stop().await;
}

mod conflicts;
mod desktop;
mod forwarded;
mod watch_queries;
