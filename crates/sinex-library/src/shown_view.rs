//! Shown values as rows: for every target and tag or property, the value
//! [`crate::shown`] chooses from the current curation records. Reads compute
//! them from the records they load; nothing stores them.
use crate::curation::target_text;
use crate::shown::{Shown, Values};
use serde_json::{Value, json};

/// One shown tag or property of one target.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub item: String,
    /// The target's citation text.
    pub target: String,
    /// `tag` or `property`.
    pub kind: String,
    pub key: String,
    pub state: String,
    pub level: String,
    pub value: Option<Value>,
    pub supporting_records: Value,
}

/// The rows of these values: one per tag and per property.
pub fn rows(values: &[Values]) -> Vec<Row> {
    let mut out = Vec::new();
    for v in values {
        let target = target_text(&v.target);
        for tag in &v.tags {
            out.push(Row {
                item: v.target.item.clone(),
                target: target.clone(),
                kind: "tag".into(),
                key: tag.tag.clone(),
                state: text(&tag.state),
                level: text(&tag.level),
                value: None,
                supporting_records: json!({ "applied_by": tag.applied_by, "rejected_by": tag.rejected_by }),
            });
        }
        for (name, shown) in &v.properties {
            let (state, level, value, supporting_records) = match shown {
                Shown::Unknown => continue,
                Shown::Empty {
                    level,
                    supporting_records,
                } => ("empty", text(level), None, json!(supporting_records)),
                Shown::Value {
                    value,
                    level,
                    supporting_records,
                } => (
                    "value",
                    text(level),
                    Some(value.clone()),
                    json!(supporting_records),
                ),
                Shown::Conflict { level, values } => ("conflict", text(level), None, json!(values)),
            };
            out.push(Row {
                item: v.target.item.clone(),
                target: target.clone(),
                kind: "property".into(),
                key: name.clone(),
                state: state.into(),
                level,
                value,
                supporting_records,
            });
        }
    }
    out
}

fn text<T: serde::Serialize>(value: &T) -> String {
    match serde_json::to_value(value).expect("states serialize") {
        Value::String(s) => s,
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests;
