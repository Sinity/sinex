//! A private freedesktop service observes the desktop outlet.
use super::*;
use crate::support::bus::Bus;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use zbus::zvariant::OwnedValue;
struct Server {
    calls: Arc<AtomicUsize>,
    entered: Arc<tokio::sync::Notify>,
}
#[zbus::interface(name = "org.freedesktop.Notifications")]
impl Server {
    fn get_capabilities(&self) -> Vec<String> {
        vec!["actions".into()]
    }
    #[allow(clippy::too_many_arguments)]
    async fn notify(
        &self,
        _app: String,
        _replaces: u32,
        _icon: String,
        _summary: String,
        _body: String,
        _actions: Vec<String>,
        _hints: HashMap<String, OwnedValue>,
        _expire: i32,
    ) -> zbus::fdo::Result<u32> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        std::future::pending().await
    }
    fn close_notification(&self, _id: u32) {}
}

async fn desktop(bus: &Bus) -> (Daemon, PgConnection) {
    let mut daemon = Daemon::new(&["sinex.telemetry", "sinex.signals"]);
    daemon.config["signals"] = json!({"interrupt_budget_per_hour":1,"quiet_hours":null,"notifications":{"bus_address":bus.address},"outlets":{"values":{},"actions":{},"deadline_ms":1500}});
    let conn = start_signals(&mut daemon).await;
    (daemon, conn)
}

/// A notification call that never answers leaves its attempt unknown;
/// admission goes on while it waits.
#[devkit::test]
async fn an_unanswered_notification_stays_unknown_and_never_holds_admission() {
    let bus = Bus::start();
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let _service = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at(
            "/org/freedesktop/Notifications",
            Server {
                calls: calls.clone(),
                entered: entered.clone(),
            },
        )
        .unwrap()
        .build()
        .await
        .unwrap();
    let (mut daemon, mut conn) = desktop(&bus).await;
    let mut rule = rule("desktop-guard", "notice");
    rule["interrupt"] = json!(true);
    daemon.call(
        OPERATOR,
        json!({"method":"watch","action":"add","name":"desktop-guard","rule":rule.to_string()}),
    );
    wait_scalar(&mut conn, ADOPTED, 1).await;
    moment_note(&daemon, "synthetic controlled desktop delivery");
    if let Err(elapsed) = tokio::time::timeout(Duration::from_secs(30), entered.notified()).await {
        panic!(
            "first desktop Notify: {elapsed}; observed calls: {}; daemon log:\n{}",
            calls.load(Ordering::SeqCst),
            daemon.log()
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // The issued platform call shares no admission lock.
    let another = moment_note(&daemon, "synthetic admission during desktop timeout");
    assert!(another["event"].as_str().is_some());
    let mut policy_conn = daemon.fault_connection().await;
    let policy = tokio::spawn(async move {
        sinex_store::privacy::set_source_class(
            &mut policy_conn,
            "query.request",
            sinex_model::Class::Sealed,
            "synthetic-operator",
        )
        .await
        .unwrap()
    });
    tokio::time::timeout(Duration::from_millis(1000), policy)
        .await
        .expect("an unanswered Notify must not block an operator policy change")
        .unwrap();
    let shown:i64=sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='signal.delivery' AND payload->'delivery'->'decision'->>'decision'='show'").fetch_one(&mut conn).await.unwrap();
    assert!(shown >= 1, "the first mark was dispatched to be shown");
    // The unknown is recorded before the call, and again when the call's
    // deadline passes without an answer.
    wait_scalar(&mut conn, &attempts("interrupt", "unknown"), 2).await;
    let delivered: i64 = sqlx::query_scalar(&attempts("interrupt", "delivered"))
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(delivered, 0, "timeout remains unknown");
    let unknown: i64 = sqlx::query_scalar(&attempts("interrupt", "unknown"))
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        unknown, 2,
        "one attempt, recorded before and after its call"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "an unknown attempt is terminal and never sent again"
    );
    daemon.stop().await;
}

struct ImmediateServer {
    calls: Arc<AtomicUsize>,
}
#[zbus::interface(name = "org.freedesktop.Notifications")]
impl ImmediateServer {
    fn get_capabilities(&self) -> Vec<String> {
        vec!["actions".into()]
    }
    #[allow(clippy::too_many_arguments)]
    fn notify(
        &self,
        _app: String,
        _replaces: u32,
        _icon: String,
        _summary: String,
        _body: String,
        _actions: Vec<String>,
        _hints: HashMap<String, OwnedValue>,
        _expire: i32,
    ) -> u32 {
        self.calls.fetch_add(1, Ordering::SeqCst);
        17
    }
    fn close_notification(&self, _id: u32) {}
}

/// With no notification server, an attempt is not sent; when a server
/// appears it is retried once under its identity, and a restart sends it
/// no further. A grouped rule's delivery cites the readings its group
/// selected.
#[devkit::test]
async fn a_missing_server_is_retried_once_when_it_appears() {
    let bus = Bus::start();
    let (mut daemon, mut conn) = desktop(&bus).await;
    let mut watched = rule("held-group", "notice");
    watched["interrupt"] = json!(true);
    watched["query"] = json!(
        "events where event_type = operator.mark AND payload.text = \"synthetic watched input\" | group by event_type | count"
    );
    daemon.call(
        OPERATOR,
        json!({"method":"watch","action":"add","name":"held-group","rule":watched.to_string()}),
    );
    wait_scalar(&mut conn, ADOPTED, 1).await;
    let original = moment_note(&daemon, "synthetic watched input");
    let matched = daemon.rows_page(OPERATOR, watched["query"].as_str().unwrap(), 50);
    assert_eq!(
        matched["total"], 1,
        "the watched payload creates one group: {matched}"
    );
    wait_scalar(&mut conn, "SELECT count(*) FROM core.events WHERE event_type='signal.outcome' AND payload->'outcome'->'result'->>'reason'='no_notification_server'", 1).await;
    let delivery: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM core.events WHERE event_type='signal.delivery'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let parent: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM core.event_parents_of($1) WHERE parent=$2)",
    )
    .bind(delivery)
    .bind(
        original["event"]
            .as_str()
            .unwrap()
            .parse::<uuid::Uuid>()
            .unwrap(),
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(parent, "the delivery cites the reading its group selected");
    let calls = Arc::new(AtomicUsize::new(0));
    let _service = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at(
            "/org/freedesktop/Notifications",
            ImmediateServer {
                calls: calls.clone(),
            },
        )
        .unwrap()
        .build()
        .await
        .unwrap();
    wait_scalar(&mut conn, &attempts("interrupt", "delivered"), 1).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let shown: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events WHERE event_type='signal.outcome' AND payload->'outcome'->>'outcome'='shown'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(shown, 1);
    let deliveries: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='signal.delivery'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        deliveries, 1,
        "server appearance retries the original delivery"
    );
    daemon.stop().await;
    daemon.start().await;
    moment_note(&daemon, "synthetic unrelated input");
    wait_scalar(&mut conn, "SELECT count(*) FROM core.signal_checkpoints WHERE (state->>'observed_seq')::bigint >= (SELECT max(commit_seq) FROM core.events WHERE event_type='operator.mark')", 1).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "restart keeps the delivered notice terminal"
    );
    daemon.stop().await;
}
