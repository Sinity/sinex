use super::*;
use crate::MaterialId;
use serde_json::json;
use uuid::Uuid;

#[test]
fn record_order_breaks_equal_native_keys_without_changing_distinct_keys() {
    let order = |source, fingerprint, material, record_offset, index| {
        RecordOrder::of(
            "window.focused",
            source,
            &json!({"native_id":"shared"}),
            Some((
                RecordLocation {
                    material: MaterialId(Uuid::from_u128(material)),
                    record_offset,
                },
                index,
            )),
            None,
            [fingerprint; 32],
        )
        .unwrap()
    };
    let ordered = [
        order("a", 2, 2, 0, 0),
        order("b", 0, 2, 0, 0),
        order("b", 1, 1, 2, 2),
        order("b", 1, 2, 0, 2),
        order("b", 1, 2, 1, 0),
        order("b", 1, 2, 1, 1),
    ];
    assert!(ordered.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn subjects_keep_literal_fallback_and_json_scalar_meaning() {
    let focus = [
        SubjectField::Text {
            field: "window",
            prefix: "",
        },
        SubjectField::Text {
            field: "class",
            prefix: "class:",
        },
    ];
    assert_eq!(
        subject(&focus, &json!({"window":"", "class":"app"})),
        Some("class:app".into())
    );
    assert_eq!(
        subject(&focus, &json!({"window":"class:app", "class":"other"})),
        Some("class:app".into())
    );
    assert_eq!(
        subject(&focus, &json!({"window":false, "class":null})),
        None
    );
    let workspace = [
        SubjectField::Scalar {
            field: "id",
            prefix: "workspace:",
        },
        SubjectField::Scalar {
            field: "name",
            prefix: "workspace:",
        },
    ];
    for (payload, expected) in [
        (json!({"id":null,"name":""}), "workspace:"),
        (json!({"id":2}), "workspace:2"),
        (json!({"id":false}), "workspace:false"),
        (json!({"id":[1,{"aa":true}]}), "workspace:[1,{\"aa\":true}]"),
    ] {
        assert_eq!(subject(&workspace, &payload).as_deref(), Some(expected));
    }
}
#[test]
fn a_scope_is_the_first_string_scope_field_and_absent_without_one() {
    for (payload, expected) in [
        (json!({"scope":"","bucket":"b"}), Some("")),
        (json!({"scope":false,"bucket":"b"}), Some("b")),
        (json!({"scope":null,"bucket":3}), None),
        (json!({"window":"w"}), None),
    ] {
        assert_eq!(scope(&payload).as_deref(), expected);
    }
}
