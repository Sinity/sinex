//! Watch queries through the writer, reader and host deliverer.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

const DELIVERIES: &str = "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'";
const OBSERVED_HISTORY: &str =
    "SELECT count(*) FROM core.signal_checkpoints WHERE (state->>'observed_seq')::bigint >=
     (SELECT max(commit_seq) FROM core.events WHERE event_type='command.imported')";

async fn after_history(conn: &mut PgConnection) -> sinex_store::signals::Checkpoint {
    wait_scalar(conn, OBSERVED_HISTORY, 1).await;
    sinex_store::signals::load(conn, "fixture")
        .await
        .unwrap()
        .unwrap()
        .checkpoint
}

fn watch(socket: &Path, name: &str, query: &str) -> String {
    let mut notice = rule(name, "notice");
    notice["query"] = json!(query);
    let added = ok(
        socket,
        json!({"method":"watch","action":"add","rule":notice.to_string()}),
    );
    added["event"].as_str().unwrap().to_owned()
}

fn rows(socket: &Path, selection: &str) -> Vec<Value> {
    let mut answer = daemon::rows(socket, TOKEN, selection, 10);
    let rows = std::mem::take(answer["rows"].as_array_mut().unwrap());
    assert_eq!(answer["total"], rows.len(), "{selection}");
    rows
}

fn parents(socket: &Path, delivery: &Value) -> BTreeSet<String> {
    let id = delivery["id"].as_str().unwrap();
    let trace = rows(socket, &format!("trace sinex:ev/{id}"));
    let child = trace.iter().find(|row| row["id"] == id).unwrap();
    serde_json::from_value(child["parents"].clone()).unwrap()
}

#[devkit::test]
async fn a_text_watch_delivers_on_search_progress_alone(db: devkit::pg::TestDatabase) {
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (process, socket, mut conn) =
        quiet_daemon(&db.url(None), root.path(), &nats, &["sinex.signals"]).await;
    let query = "events where event_type = command.imported AND marigold | fields id";
    let rule = watch(&socket, "search", query);
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.signal_checkpoints,
         LATERAL jsonb_each(state#>'{evaluator,rules}') r WHERE r.value->>'incomplete'='false'",
        1,
    )
    .await;

    // SHARE excludes index writes but allows the evaluator to read the old read-model rows.
    let mut hold = conn.begin().await.unwrap();
    sqlx::query("LOCK TABLE core.search_text IN SHARE MODE")
        .execute(&mut *hold)
        .await
        .unwrap();
    stage_history(&socket, &root.path().join("history"), "echo marigold\n");
    let stalled = after_history(&mut hold).await;
    let active = stalled.rules.into_values().next().unwrap().active;
    assert_eq!(stalled.evaluator.incomplete(), [active.version]);
    assert!(rows(&socket, "events where event_type = signal.delivery").is_empty());
    hold.rollback().await.unwrap();

    wait_scalar(&mut conn, DELIVERIES, 1).await;
    let delivered = rows(&socket, "events where event_type = signal.delivery");
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    let matched = rows(&socket, query);
    assert_eq!(matched.len(), 1);
    let fired = &delivered[0]["payload"]["delivery"]["fired"];
    assert_eq!(fired["basis"][0]["evidence"], matched[0]);
    assert_eq!(
        parents(&socket, &delivered[0]),
        BTreeSet::from([rule, matched[0]["id"].as_str().unwrap().to_owned()])
    );
    // The staged read commits the binding's coverage reading after the
    // history, and the evaluation may observe the history before it.
    let written: Vec<String> = sqlx::query_scalar(
        "SELECT event_type FROM core.events WHERE commit_seq > $1 AND event_type <> 'source.coverage'",
    )
    .bind(stalled.observed_seq)
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        written,
        ["signal.delivery"],
        "only the delivery may follow the stalled evaluation"
    );
    process.stop().await;
}

#[devkit::test]
async fn pairs_and_temporal_matches_keep_their_inputs_and_survive_replay(
    db: devkit::pg::TestDatabase,
) {
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (process, socket, mut conn) =
        quiet_daemon(&db.url(None), root.path(), &nats, &["sinex.signals"]).await;
    let outer = "events where event_type = command.imported AND payload.command = anchor";
    let inner = "events where event_type = command.imported AND payload.command = partner";
    // The anchor predates both rules. Each starts with an empty match set.
    stage_history(
        &socket,
        &root.path().join("anchor"),
        ": 1600000002:0;anchor\n",
    );
    let initial = rows(&socket, &format!("{outer} | fields id"));
    assert_eq!(initial.len(), 1);
    let pair = watch(
        &socket,
        "pair",
        &format!("{outer} | join ({inner}) on source = source | fields id"),
    );
    let near = watch(
        &socket,
        "near",
        &format!("{outer} AND near ({inner}) within 5s | fields id"),
    );
    wait_scalar(&mut conn, ADOPTED, 2).await;
    stage_history(
        &socket,
        &root.path().join("partners"),
        ": 1600000000:0;partner\n: 1600000001:0;partner\n",
    );
    wait_scalar(&mut conn, DELIVERIES, 3).await;
    let inputs = rows(
        &socket,
        "events where event_type = command.imported | sort by when | fields id",
    );
    let [first, second, anchor] = inputs.as_slice() else {
        panic!("{inputs:?}")
    };
    assert_eq!(*anchor, initial[0]);
    let id = |row: &Value| row["id"].as_str().unwrap().to_owned();
    // The public projection is identical for both pairs. Only the cited
    // inner reading and the occurrence distinguish them.
    let mut expected = BTreeMap::from([
        (
            BTreeSet::from([pair.clone(), id(anchor), id(first)]),
            "pair",
        ),
        (BTreeSet::from([pair, id(anchor), id(second)]), "pair"),
        (
            BTreeSet::from([near, id(anchor), id(first), id(second)]),
            "near",
        ),
    ]);
    let mut triggers = BTreeSet::new();
    for mut delivery in rows(&socket, "events where event_type = signal.delivery") {
        let fired: ::signals::Fired =
            serde_json::from_value(delivery["payload"]["delivery"]["fired"].take()).unwrap();
        assert_eq!(fired.basis.len(), 1);
        assert_eq!(fired.basis[0].evidence, *anchor);
        let cited = parents(&socket, &delivery);
        let observed = [first, second]
            .into_iter()
            .map(id)
            .filter(|partner| cited.contains(partner))
            .map(|partner| sinex_model::uuid7_millisecond(&partner).unwrap())
            .max()
            .unwrap();
        assert_eq!(fired.basis[0].observed, observed);
        assert_eq!(fired.basis[0].start, Some(1_600_000_002_000));
        assert_eq!(fired.basis[0].end, None);
        assert_eq!(
            expected.remove(&cited),
            Some(fired.rule_name.as_str()),
            "{fired:?} cites {cited:?}"
        );
        assert!(triggers.insert(fired.trigger), "duplicate occurrence");
    }
    assert!(expected.is_empty(), "missing {expected:?}");

    // Replay replaces reading IDs and archives their descendants. Count all
    // deliveries, including archived ones, after the evaluator sees the replacements.
    let replay = ok(
        &socket,
        json!({"method":"replay","kind":["command.imported"]}),
    );
    assert_eq!(replay["unchanged"], 3, "{replay}");
    assert_eq!(replay["admitted"], 3, "{replay}");
    let evaluator = after_history(&mut conn).await.evaluator;
    let replacement = rows(&socket, &format!("{outer} | fields id"));
    assert_eq!(replacement.len(), 1);
    assert_ne!(replacement[0], *anchor);
    assert!(evaluator.incomplete().is_empty());
    for trigger in triggers {
        let row = evaluator
            .observed_row(&trigger.rule, &trigger.occurrence)
            .unwrap();
        assert_eq!(row.evidence["result"], replacement[0]);
    }
    let count: i64 = sqlx::query_scalar(DELIVERIES)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(count, 3);
    process.stop().await;
}
