use super::*;
use proptest::prelude::*;

fn value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        (0u8..6).prop_map(Value::from),
        "[a-c]{0,2}".prop_map(Value::from),
    ];
    leaf.prop_recursive(3, 24, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..6).prop_map(Value::Array),
            prop::collection::btree_map("[a-d]", inner, 0..5)
                .prop_map(|m| Value::Object(m.into_iter().collect())),
        ]
    })
}

proptest! {
    #[test]
    fn applying_the_change_gives_the_new_value(old in value(), new in value()) {
        let change = diff(&old, &new);
        prop_assert_eq!(apply(&old, &change).unwrap(), new);
    }
}

#[devkit::test]
fn a_repository_cursor_with_one_moved_ref_changes_by_little() {
    let tips: Vec<String> = (0..2000).map(|i| format!("{i:040x}")).collect();
    let refs: Map<String, Value> = (0..2000)
        .map(|i| (format!("refs/heads/b{i}"), json!(format!("{i:040x}"))))
        .collect();
    let old = json!({"tips": tips, "refs": refs});
    let mut new = old.clone();
    new["refs"]["refs/heads/b7"] = json!("f".repeat(40));
    new["tips"]
        .as_array_mut()
        .unwrap()
        .insert(500, json!("e".repeat(40)));
    let change = diff(&old, &new);
    assert!(change.to_string().len() < 300, "{change}");
    assert_eq!(apply(&old, &change).unwrap(), new);
}

#[devkit::test]
fn the_digest_ignores_key_order() {
    let a: Value = serde_json::from_str(r#"{"x":1,"y":{"b":[1,2],"a":null}}"#).unwrap();
    let b: Value = serde_json::from_str(r#"{"y":{"a":null,"b":[1,2]},"x":1}"#).unwrap();
    assert_eq!(digest(&a), digest(&b));
    assert_ne!(digest(&a), digest(&json!({"x": 1})));
}
