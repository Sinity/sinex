//! Checkpoint v1 kept inputs by occurrence. Upgrade only the private rows
//! that can still participate in a firing. The next transactional save
//! writes the current format, leaving attempts and public deliveries intact.
use super::{Checkpoint, Evidence, Inputs};
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) fn decode(mut state: Value) -> serde_json::Result<Checkpoint> {
    if state.get("rows").is_some() || state.get("inputs").is_some() {
        upgrade_v1(&mut state)?;
    }
    serde_json::from_value(state)
}

fn upgrade_v1(state: &mut Value) -> serde_json::Result<()> {
    let inputs: BTreeMap<String, BTreeMap<String, Inputs>> = state
        .as_object_mut()
        .and_then(|object| object.remove("inputs"))
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let upgrade = |rule: &str, row: &mut Value| -> serde_json::Result<()> {
        // An immutable event reference can confirm the old entry. A group
        // only named its rule and its entry covered the whole first answer,
        // which cannot establish the contributors at match time.
        let exact = inputs
            .get(rule)
            .and_then(|entries| entries.get(row["occurrence"]["id"].as_str()?))
            .filter(|entry| match entry.parents.as_slice() {
                [id] => row["reference"] == format!("sinex:ev/{id}"),
                _ => false,
            });
        row["evidence"] = serde_json::to_value(Evidence {
            result: row["evidence"].take(),
            inputs: exact.cloned(),
        })?;
        Ok(())
    };
    let evaluator = &mut state["evaluator"];
    for rule in entries(&mut evaluator["rules"]) {
        let id: String = serde_json::from_value(rule["active"]["version"]["id"].clone())?;
        for row in entries(&mut rule["rows"]) {
            upgrade(&id, row)?;
        }
        for snapshot in ["baseline", "latest"] {
            if let Some(rows) = rule[snapshot].get_mut("rows").and_then(Value::as_array_mut) {
                for row in rows {
                    upgrade(&id, row)?;
                }
            }
        }
    }
    // Sinex commits after advancing, with observations and reports drained.
    // Open deliveries have already handed off. Only pending bases can fire.
    for pending in entries(&mut evaluator["pending"]) {
        upgrade_basis(pending, &upgrade)?;
    }
    // A refused handoff was queued at the old checkpoint instant. Defer it
    // to the fresh observation so the evaluator cannot refire stale rows.
    let retractions: Vec<(i64, String)> = evaluator
        .as_object_mut()
        .and_then(|object| object.remove("retractions"))
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    for held in entries(&mut state["host"]["pending"]) {
        upgrade_basis(&mut held["fired"], &upgrade)?;
    }
    // Refresh current answers, even without a new store commit. An unknown
    // frozen row still takes the normal withdrawal path at handoff.
    state["observed_seq"] = Value::from(-1);
    state["withdrawn"] = retractions
        .into_iter()
        .map(|(_, id)| Value::String(id))
        .collect();
    Ok(())
}

fn entries(value: &mut Value) -> impl Iterator<Item = &mut Value> {
    value
        .as_object_mut()
        .into_iter()
        .flat_map(|map| map.values_mut())
}

fn upgrade_basis(
    firing: &mut Value,
    upgrade: &impl Fn(&str, &mut Value) -> serde_json::Result<()>,
) -> serde_json::Result<()> {
    let rule = &firing["trigger"]["rule"];
    if rule["product"] == "sinex" {
        let id: String = serde_json::from_value(rule["id"].clone())?;
        for row in firing["basis"].as_array_mut().into_iter().flatten() {
            upgrade(&id, row)?;
        }
    }
    Ok(())
}
