use super::*;
use serde_json::json;

#[devkit::test]
fn points_are_records_of_their_data_source() {
    let manifest = sinex_model::Manifest::from_json(
        json!({"path": "Takeout/Fit/All Data/derived_com.google.active_minutes_x.json"}),
    );
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let point = json!({"fitValue": [{"value": {"intVal": 1}}],
        "startTimeNanos": 1_627_859_880_000_000_000_i64, "endTimeNanos": 1_627_859_940_000_000_000_i64,
        "dataTypeName": "com.google.active_minutes", "modifiedTimeMillis": 1});
    let out = FitParser
        .parse(point.as_object().unwrap(), &context)
        .unwrap();
    let r = &out[0];
    assert_eq!(r.category(), "com.google.active_minutes");
    assert_eq!(
        r.native_id,
        "derived_com.google.active_minutes_x:1627859880000000000:1627859940000000000"
    );
    assert_eq!(
        serde_json::to_value(r.values()).unwrap()["fitValue"][0]["value"]["intVal"],
        json!(1)
    );
    assert!(
        !serde_json::to_value(r.values())
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("startTimeNanos")
    );
}

#[devkit::test]
fn direct_fit_values_keep_large_integers_and_extensions() {
    let manifest =
        sinex_model::Manifest::from_json(json!({"path":"Takeout/Fit/All Data/synthetic.json"}));
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let point = json!({"dataTypeName":"synthetic.steps","fitValue":[{"intVal":9007199254740993_i64,"extra":null}],"new_column":false});
    let out = FitParser
        .parse(point.as_object().unwrap(), &context)
        .unwrap();
    assert_eq!(out[0].native_id, "synthetic:0:0");
    let wire = serde_json::to_value(&out[0]).unwrap();
    assert_eq!(wire["values"]["fitValue"], point["fitValue"]);
    assert_eq!(
        wire["unknown_fields"],
        json!(["/values/fitValue/0/extra", "/values/new_column"])
    );
}

/// Each point's outcome by its byte offset in `file`: the reading's native
/// ID, or the failure's reason.
fn outcomes(file: &[u8]) -> Vec<(usize, Result<String, String>)> {
    use sinex_model::{MaterialId, ReadingOrder, RecordOutcome};
    let manifest =
        sinex_model::Manifest::from_json(json!({"path":"Takeout/Fit/All Data/synthetic.json"}));
    let (records, covered) = SPEC.framer.frame(file);
    assert_eq!(covered, file.len());
    let chunks = sinex_source_core::drain(
        &sinex_source_core::Stateless(FitParser),
        sinex_source_core::DrainInput {
            manifest: &manifest,
            source: SPEC.name,
            class: sinex_model::Class::Open,
            material: MaterialId(uuid::Uuid::nil()),
            bytes: file.into(),
            records: &records,
            carry: serde_json::Value::Null,
            reading_order: &|offset| ReadingOrder(offset as i64),
            limits: sinex_source_core::Limits::default(),
        },
    )
    .unwrap();
    chunks
        .iter()
        .flat_map(|chunk| &chunk.outcomes)
        .map(|outcome| match outcome {
            RecordOutcome::Events { location, events } => (
                location.unwrap().record_offset as usize,
                Ok(events[0].payload["native_id"].as_str().unwrap().to_owned()),
            ),
            RecordOutcome::Failure { location, reason } => {
                (location.record_offset as usize, Err(reason.clone()))
            }
        })
        .collect()
}

#[devkit::test]
fn an_unreadable_bound_fails_its_own_point_and_the_next_point_is_read() {
    let file = br#"{"Data Source":"synthetic","Data Points":[
{"dataTypeName":"synthetic.steps","startTimeNanos":"yesterday","endTimeNanos":1627859940000000000,"fitValue":[{"value":{"intVal":1}}]},
{"dataTypeName":"synthetic.steps","startTimeNanos":1627859880000000000,"endTimeNanos":{"nanos":5},"fitValue":[{"value":{"intVal":2}}]},
{"dataTypeName":"synthetic.steps","startTimeNanos":1627859880000000000,"endTimeNanos":"1627859940000000000","fitValue":[{"value":{"intVal":3}}]}
]}"#;
    let text = std::str::from_utf8(file).unwrap();
    let starts: Vec<usize> = text
        .match_indices("{\"dataTypeName\"")
        .map(|(at, _)| at)
        .collect();
    let read = outcomes(file);
    assert_eq!(
        read,
        vec![
            (
                starts[0],
                Err("startTimeNanos is not whole nanoseconds: \"yesterday\"".to_owned())
            ),
            (
                starts[1],
                Err("endTimeNanos is not whole nanoseconds: {\"nanos\":5}".to_owned())
            ),
            (
                starts[2],
                Ok("synthetic:1627859880000000000:1627859940000000000".to_owned())
            ),
        ]
    );
    // The stored bytes read the same way again: same locations and outcomes.
    assert_eq!(outcomes(file), read);
}
