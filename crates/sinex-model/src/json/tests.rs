use super::JsonExt;
use serde_json::{Value, json};

/// The seven lookups of one field, in the order of the trait.
type Found = (
    Option<String>,
    Option<i64>,
    Option<u64>,
    Option<f64>,
    Option<bool>,
    Option<Value>,
    Option<Value>,
);

fn lookups(fields: &dyn JsonExt, key: &str) -> Found {
    (
        fields.str(key).map(str::to_owned),
        fields.i64(key),
        fields.u64(key),
        fields.f64(key),
        fields.bool(key),
        fields.array(key).cloned().map(Value::Array),
        fields.object(key).cloned().map(Value::Object),
    )
}

/// An object and its map answer each lookup of each field the same.
#[test]
fn both_receivers_answer_every_lookup_the_same() {
    const NONE: Found = (None, None, None, None, None, None, None);
    let past_i64 = i64::MAX as u64 + 1;
    let mixed = json!([1, "two", null, {"three": 3}]);
    let nested = json!({"key": "value"});
    let table: [(&str, Value, Found); 11] = [
        (
            "text",
            json!("track"),
            (Some("track".into()), None, None, None, None, None, None),
        ),
        (
            "digits",
            json!("4"),
            (Some("4".into()), None, None, None, None, None, None),
        ),
        (
            "count",
            json!(4),
            (None, Some(4), Some(4), Some(4.0), None, None, None),
        ),
        (
            "negative",
            json!(-2),
            (None, Some(-2), None, Some(-2.0), None, None, None),
        ),
        // 2^63 fits only the unsigned lookup and is exact as a float.
        (
            "past i64",
            json!(past_i64),
            (
                None,
                None,
                Some(past_i64),
                Some(9_223_372_036_854_775_808.0),
                None,
                None,
                None,
            ),
        ),
        (
            "fraction",
            json!(1.5),
            (None, None, None, Some(1.5), None, None, None),
        ),
        (
            "whole fraction",
            json!(2.0),
            (None, None, None, Some(2.0), None, None, None),
        ),
        (
            "flag",
            json!(false),
            (None, None, None, None, Some(false), None, None),
        ),
        (
            "mixed",
            mixed.clone(),
            (None, None, None, None, None, Some(mixed), None),
        ),
        (
            "nested",
            nested.clone(),
            (None, None, None, None, None, None, Some(nested)),
        ),
        ("null", Value::Null, NONE),
    ];
    let value: Value = table
        .iter()
        .map(|(key, value, _)| ((*key).to_owned(), value.clone()))
        .collect();
    let map = value.as_object().unwrap();
    for (key, _, expected) in &table {
        assert_eq!(&lookups(&value, key), expected, "value: {key}");
        assert_eq!(&lookups(map, key), expected, "map: {key}");
    }
    assert_eq!(lookups(&value, "missing"), NONE);
    assert_eq!(lookups(map, "missing"), NONE);
    // Only a value can be something other than an object.
    for other in [Value::Null, json!(["text"]), json!("text")] {
        assert_eq!(lookups(&other, "text"), NONE);
    }
}
