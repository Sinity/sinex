//! An exact change between two JSON values, small when they mostly agree.
//!
//! A change is one of:
//! - `{"object": {"set": {k: v}, "edit": {k: change}, "remove": [k]}}`: keys
//!   added or replaced, keys changed in place, keys removed;
//! - `{"array": [op]}`: the new array as a sequence of
//!   `{"copy": [start, len]}` ranges of the old array and
//!   `{"insert": [values]}`;
//! - `{"replace": value}`.
//!
//! `apply(old, diff(old, new)) == new` for every pair; the digest of the
//! canonical form lets a reader check a reconstruction.
use serde_json::{Map, Value, json};
use std::collections::HashMap;

/// How often a part of a cursor-read input records its cursor whole rather
/// than as a change from the previous part's: the first part of an input and
/// every part whose index is a multiple of this. It bounds how far back a
/// reader walks the parts to rebuild one cursor.
pub const FULL_CURSOR_EVERY: u32 = 256;

/// Whether the part at `part_index`, following a part whose cursor is known,
/// records its cursor as a change.
pub fn records_change(part_index: u32) -> bool {
    !part_index.is_multiple_of(FULL_CURSOR_EVERY)
}

pub fn diff(old: &Value, new: &Value) -> Value {
    match (old, new) {
        (Value::Object(old), Value::Object(new)) => {
            let mut set = Map::new();
            let mut edit = Map::new();
            for (key, value) in new {
                match old.get(key) {
                    Some(previous) if previous == value => {}
                    Some(previous) if both_containers(previous, value) => {
                        edit.insert(key.clone(), diff(previous, value));
                    }
                    _ => {
                        set.insert(key.clone(), value.clone());
                    }
                }
            }
            let remove: Vec<Value> = old
                .keys()
                .filter(|key| !new.contains_key(*key))
                .map(|key| json!(key))
                .collect();
            json!({"object": {"set": set, "edit": edit, "remove": remove}})
        }
        (Value::Array(old), Value::Array(new)) => json!({"array": array_ops(old, new)}),
        _ => json!({"replace": new}),
    }
}

fn both_containers(a: &Value, b: &Value) -> bool {
    matches!(
        (a, b),
        (Value::Object(_), Value::Object(_)) | (Value::Array(_), Value::Array(_))
    )
}

/// The new array as copied ranges of the old one and inserted values. Each
/// element continues the current copy when it equals the next old element,
/// else starts a copy at the first old position holding it, else is inserted.
fn array_ops(old: &[Value], new: &[Value]) -> Vec<Value> {
    let mut first_at: HashMap<String, usize> = HashMap::new();
    for (i, value) in old.iter().enumerate().rev() {
        first_at.insert(value.to_string(), i);
    }
    let mut ops = Vec::new();
    let mut copy: Option<(usize, usize)> = None;
    let mut inserted: Vec<Value> = Vec::new();
    let flush_copy = |ops: &mut Vec<Value>, copy: &mut Option<(usize, usize)>| {
        if let Some((start, len)) = copy.take() {
            ops.push(json!({"copy": [start, len]}));
        }
    };
    for value in new {
        if let Some((start, len)) = copy
            && old.get(start + len) == Some(value)
        {
            copy = Some((start, len + 1));
            continue;
        }
        match first_at.get(&value.to_string()) {
            Some(&at) => {
                flush_copy(&mut ops, &mut copy);
                if !inserted.is_empty() {
                    ops.push(json!({"insert": std::mem::take(&mut inserted)}));
                }
                copy = Some((at, 1));
            }
            None => {
                flush_copy(&mut ops, &mut copy);
                inserted.push(value.clone());
            }
        }
    }
    flush_copy(&mut ops, &mut copy);
    if !inserted.is_empty() {
        ops.push(json!({"insert": inserted}));
    }
    ops
}

#[derive(Debug, thiserror::Error)]
#[error("malformed cursor change: {0}")]
pub struct Malformed(&'static str);

pub fn apply(old: &Value, change: &Value) -> Result<Value, Malformed> {
    if let Some(value) = change.get("replace") {
        return Ok(value.clone());
    }
    if let Some(change) = change.get("object") {
        let Value::Object(old) = old else {
            return Err(Malformed("object change on a non-object"));
        };
        let mut out = old.clone();
        for key in change["remove"].as_array().ok_or(Malformed("remove"))? {
            out.remove(key.as_str().ok_or(Malformed("removed key"))?);
        }
        for (key, inner) in change["edit"].as_object().ok_or(Malformed("edit"))? {
            let previous = old.get(key).ok_or(Malformed("edited key is absent"))?;
            out.insert(key.clone(), apply(previous, inner)?);
        }
        for (key, value) in change["set"].as_object().ok_or(Malformed("set"))? {
            out.insert(key.clone(), value.clone());
        }
        return Ok(Value::Object(out));
    }
    if let Some(ops) = change.get("array") {
        let Value::Array(old) = old else {
            return Err(Malformed("array change on a non-array"));
        };
        let mut out = Vec::new();
        for op in ops.as_array().ok_or(Malformed("array"))? {
            if let Some(range) = op.get("copy") {
                let start = range[0].as_u64().ok_or(Malformed("copy start"))? as usize;
                let len = range[1].as_u64().ok_or(Malformed("copy length"))? as usize;
                let slice = old.get(start..start + len).ok_or(Malformed("copy range"))?;
                out.extend_from_slice(slice);
            } else if let Some(values) = op.get("insert").and_then(Value::as_array) {
                out.extend(values.iter().cloned());
            } else {
                return Err(Malformed("array op"));
            }
        }
        return Ok(Value::Array(out));
    }
    Err(Malformed("unknown change"))
}

/// BLAKE3 of the value's JSON with object keys sorted, so it does not depend
/// on the key order a store keeps.
pub fn digest(value: &Value) -> String {
    let mut hasher = blake3::Hasher::new();
    canonical(value, &mut hasher);
    hasher.finalize().to_hex().to_string()
}

fn canonical(value: &Value, out: &mut blake3::Hasher) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.update(b"{");
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.update(b",");
                }
                out.update(Value::String(key.clone()).to_string().as_bytes());
                out.update(b":");
                canonical(&map[key], out);
            }
            out.update(b"}");
        }
        Value::Array(items) => {
            out.update(b"[");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.update(b",");
                }
                canonical(item, out);
            }
            out.update(b"]");
        }
        scalar => {
            out.update(scalar.to_string().as_bytes());
        }
    }
}

#[cfg(test)]
mod tests;
