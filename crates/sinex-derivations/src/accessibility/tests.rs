use super::*;
use serde_json::{Value, json};
use sinex_model::time_settings::TimeSettings;
use sinex_model::{MaterialId, Origin, ReadingOrder, RecordLocation, Timestamp};
use sinex_model::{kinds::Search, search_text};

fn observation(payload: Value) -> Event {
    Event::build(
        &LakeObservation {
            observed_at: Timestamp::from_unix_secs(12).unwrap(),
            lane: "a11y".into(),
            host: "host".into(),
            seq: 8,
            payload,
            raw_ref: None,
        },
        "desktop.a11y",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 19,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [4; 32],
        Class::Open,
    )
    .unwrap()
}

fn read(event: &Event) -> Result<Vec<Event>, ComputationError> {
    Accessibility.derive(
        Input { event, bytes: None },
        &Env::at(
            Timestamp::from_unix_secs(50).unwrap(),
            TimeSettings::new("UTC", 0, 0).unwrap(),
        ),
    )
}

#[test]
fn stored_window_text_is_searchable_in_tree_order_and_cites_the_observation() {
    let source = observation(
        json!({"kind":"subtree","app":"Editor","window":"Draft","tree":{
            "role":"frame","name":"Never infer this label","children":[
                {"text":"  λ\n","children":[{"text":"second"}]},
                {"text":"third","truncated":"max_depth"}
            ]
        }}),
    );
    let [output]: [Event; 1] = read(&source).unwrap().try_into().unwrap();
    assert_eq!(output.event_type, "accessibility.text");
    assert_eq!(output.payload["text"], "  λ\n\nsecond\nthird");
    assert_eq!(output.payload["window"], "Draft");
    let fields = search_text::fields(&output.event_type, Search::None).unwrap();
    assert_eq!(
        search_text::text(&output.payload, fields.fields),
        "λ second third"
    );
    assert_eq!(output.payload["truncated"], true);
    assert_eq!(output.class, Class::Guarded);
    assert_eq!(
        output.origin,
        Origin::Derived {
            parents: vec![source.id]
        }
    );
    assert_eq!(output.payload, read(&source).unwrap()[0].payload);
}

#[test]
fn focus_is_not_content_and_missing_differs_from_observed_empty() {
    assert!(
        read(&observation(json!({"kind":"focus","name":"title"})))
            .unwrap()
            .is_empty()
    );
    for (tree, count) in [(json!({"name":"label"}), 0), (json!({"text":""}), 1)] {
        let source =
            observation(json!({"kind":"subtree","app":"Editor","window":null,"tree":tree}));
        let output = read(&source).unwrap();
        assert_eq!(output[0].payload["text"], "");
        assert_eq!(output[0].payload["text_nodes"], count);
    }
    assert!(
        read(&observation(
            json!({"kind":"subtree","tree":{"children":false}})
        ))
        .is_err()
    );
}
