//! Signal checkpoints once kept each rule's matched readings beside the
//! evaluator, keyed by occurrence, and the evaluator's refused deliveries as
//! timed retractions. The current checkpoint keeps each matched row's
//! readings inside the row (`evidence.inputs`) and refused deliveries as
//! `withdrawn` delivery identities. This step rewrites every stored
//! checkpoint in that shape once.
use serde_json::Value;
use sqlx::PgConnection;

pub(crate) async fn upgrade(conn: &mut PgConnection) -> Result<(), crate::Error> {
    let rows: Vec<(String, Value)> =
        sqlx::query_as("SELECT host,state FROM core.signal_checkpoints FOR UPDATE")
            .fetch_all(&mut *conn)
            .await?;
    let mut changed = 0;
    for (host, mut state) in rows {
        if state.get("rows").is_none() && state.get("inputs").is_none() {
            continue;
        }
        rewrite(&mut state).map_err(|error| {
            crate::Error::Declaration(format!("watch checkpoint {host}: {error}"))
        })?;
        sqlx::query("UPDATE core.signal_checkpoints SET state=$2 WHERE host=$1")
            .bind(&host)
            .bind(&state)
            .execute(&mut *conn)
            .await?;
        changed += 1;
    }
    eprintln!("sinex schema upgrade: {changed} watch checkpoints rewritten");
    Ok(())
}

/// Rewrite one checkpoint. A matched row keeps its old entry only when that
/// entry certainly describes it: the entry named exactly one reading and the
/// row cites that reading. A group's entry covered the whole first answer and
/// cannot name a row's contributors, so such a row gets `inputs: null`, which
/// the daemon withdraws instead of delivering.
fn rewrite(state: &mut Value) -> Result<(), String> {
    let object = state.as_object_mut().ok_or("not an object")?;
    object.remove("rows");
    let inputs = object.remove("inputs").unwrap_or(Value::Null);
    let row = |rule: &str, row: &mut Value| {
        let exact = row["occurrence"]["id"]
            .as_str()
            .and_then(|occurrence| inputs.get(rule)?.get(occurrence))
            .filter(
                |entry| match entry["parents"].as_array().map(Vec::as_slice) {
                    Some([Value::String(id)]) => row["reference"] == format!("sinex:ev/{id}"),
                    _ => false,
                },
            )
            .cloned()
            .unwrap_or(Value::Null);
        row["evidence"] = serde_json::json!({"result": row["evidence"].take(), "inputs": exact});
    };
    let evaluator = &mut state["evaluator"];
    for rule in entries(&mut evaluator["rules"]) {
        let id = rule["active"]["version"]["id"]
            .as_str()
            .ok_or("rule without a version identity")?
            .to_owned();
        for matched in entries(&mut rule["rows"]) {
            row(&id, matched);
        }
        for snapshot in ["baseline", "latest"] {
            if let Some(rows) = rule[snapshot].get_mut("rows").and_then(Value::as_array_mut) {
                for matched in rows {
                    row(&id, matched);
                }
            }
        }
    }
    // Open deliveries had already been dispatched; only pending firings and
    // firings the host policy holds can still be delivered.
    for pending in entries(&mut evaluator["pending"]) {
        basis(pending, &row)?;
    }
    // A refused delivery was queued at the old checkpoint instant. It becomes
    // a withdrawal applied at the next fresh observation, so the evaluator
    // cannot fire again from rows read before the refusal.
    let refused = evaluator
        .as_object_mut()
        .and_then(|object| object.remove("retractions"))
        .unwrap_or(Value::Null);
    for held in entries(&mut state["host"]["pending"]) {
        basis(&mut held["fired"], &row)?;
    }
    // Evaluate again at the next step even without a new commit.
    state["observed_seq"] = Value::from(-1);
    state["withdrawn"] = refused
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|queued| queued.get(1).cloned())
        .collect();
    Ok(())
}

fn entries(value: &mut Value) -> impl Iterator<Item = &mut Value> {
    value
        .as_object_mut()
        .into_iter()
        .flat_map(|map| map.values_mut())
}

fn basis(fired: &mut Value, row: &impl Fn(&str, &mut Value)) -> Result<(), String> {
    let rule = &fired["trigger"]["rule"];
    if rule["product"] == "sinex" {
        let id = rule["id"]
            .as_str()
            .ok_or("firing without a rule identity")?
            .to_owned();
        for matched in fired["basis"].as_array_mut().into_iter().flatten() {
            row(&id, matched);
        }
    }
    Ok(())
}
