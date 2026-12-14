use super::*;
use serde_json::{Value, json};

const EXACT: &str = "01800000-0000-7000-8000-000000000001";
const OTHER: &str = "01800000-0000-7000-8000-000000000002";

fn row(occurrence: &str, reference: &str) -> Value {
    json!({"occurrence": {"id": occurrence}, "reference": reference, "evidence": "shown"})
}

fn firing(product: &str, rows: Vec<Value>) -> Value {
    json!({"trigger": {"rule": {"product": product, "id": "held"}}, "basis": rows})
}

/// A matched row keeps its old entry only when the entry named exactly the
/// reading the row cites; any other row's readings become unknown. Refused
/// refused deliveries become withdrawals and the rules are evaluated again.
#[devkit::test]
async fn checkpoint_rows_take_their_certain_inputs_and_refusals_become_withdrawals(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let before = upgrades::LANDED_VERSION
        + upgrades::STEPS
            .iter()
            .position(|step| matches!(step, upgrades::Step::SignalCheckpoints))
            .unwrap() as i32;
    let read = json!({"changes": 2, "tombstoned": 0});
    let exact = format!("sinex:ev/{EXACT}");
    let old = json!({
        "rows": {},
        "inputs": {"held": {
            "native": {"parents": [EXACT], "read": read},
            "group": {"parents": [EXACT, OTHER], "read": read},
        }},
        "observed_seq": 9,
        "evaluator": {
            "rules": {"held": {
                "active": {"version": {"id": "held"}},
                "rows": {"a": row("native", &exact)},
                "baseline": {"rows": [row("group", &exact)]},
                "latest": null,
            }},
            "pending": {"p": firing("sinex", vec![row("native", &exact), row("missing", &exact)])},
            "retractions": [[0, "refused-before-restart"]],
        },
        "host": {"pending": {"h": {"fired": firing("polylogue", vec![row("native", &exact)])}}},
    });
    // The version this step upgrades from; later steps run after it.
    let before = version_before(|step| matches!(step, upgrades::Step::SignalCheckpoints));
    before_player_report_intervals(&mut conn).await;
    sqlx::query("UPDATE sinex_schema.applied SET version = $1, declaration_hash = NULL")
        .bind(before)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO core.signal_checkpoints (host,revision,state) VALUES ('fixture',3,$1)",
    )
    .bind(&old)
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: before,
            to: VERSION
        }
    );
    let (revision, state): (i64, Value) =
        sqlx::query_as("SELECT revision,state FROM core.signal_checkpoints WHERE host='fixture'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let known = json!({"result": "shown", "inputs": {"parents": [EXACT], "read": read}});
    let unknown = json!({"result": "shown", "inputs": null});
    let with = |occurrence: &str, evidence: &Value| json!({"occurrence": {"id": occurrence}, "reference": exact, "evidence": evidence});
    assert_eq!(revision, 3);
    assert_eq!(
        state,
        json!({
            "observed_seq": -1,
            "withdrawn": ["refused-before-restart"],
            "evaluator": {
                "rules": {"held": {
                    "active": {"version": {"id": "held"}},
                    "rows": {"a": with("native", &known)},
                    "baseline": {"rows": [with("group", &unknown)]},
                    "latest": null,
                }},
                "pending": {"p": firing("sinex", vec![with("native", &known), with("missing", &unknown)])},
            },
            // Another product's evidence is opaque and left as it was.
            "host": {"pending": {"h": {"fired": firing("polylogue", vec![row("native", &exact)])}}},
        })
    );
}
