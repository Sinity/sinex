use super::*;

fn context() -> Context {
    Context::utc("2026-09-14T12:00:00Z".parse().unwrap())
}

#[devkit::test]
fn recall_subjects_bind_outside_the_shared_grammar() {
    let ctx = context();
    let template = parse(
        "recall latest where cwds ^ \"/src/tide (notes)\" | limit 2",
        &ctx,
    )
    .unwrap();
    let bound = crate::template::bind(&template, &ctx).unwrap();
    assert!(matches!(
        bound.source,
        Source::RecallLast { filter: Some(_) }
    ));
    assert!(matches!(bound.stages.as_slice(), [Stage::Limit(2)]));
    assert!(super::super::bind("recall latest", &ctx).is_err());
    let mark = crate::template::bind(&parse("recall mark 2 ±5m", &ctx).unwrap(), &ctx).unwrap();
    assert!(matches!(
        mark.source,
        Source::RecallMark {
            number: 2,
            window: 300.0
        }
    ));
    let day = crate::template::bind(&parse("recall yesterday", &ctx).unwrap(), &ctx).unwrap();
    let Source::Recall { from, to } = day.source else {
        panic!("expected window")
    };
    // The explicit fixture clock starts logical days at 04:00 UTC.
    assert_eq!(from.to_string(), "2026-09-13T04:00:00Z");
    assert_eq!(to.to_string(), "2026-09-14T04:00:00Z");
}

#[devkit::test]
fn saved_query_runs_its_template_and_keeps_its_text() {
    let ctx = context();
    let mut saved =
        saved::from_text("remember".into(), "recall latest".into(), vec![], &ctx).unwrap();
    saved.query = "The authored text is kept independently".into();
    let definitions = std::collections::BTreeMap::from([("remember".into(), saved)]);
    let bound = saved::bind_saved("query:remember", &ctx, &definitions).unwrap();
    assert!(matches!(bound.source, Source::RecallLast { .. }));
}

#[devkit::test]
fn template_serialization_keeps_parameter_values_out_of_query_structure() {
    let ctx = context();
    let saved = saved::from_text(
        "remember".into(),
        "recall latest where cwds ^ $root".into(),
        vec![saved::Parameter {
            name: "root".into(),
            field_type: saved::ParameterType::Text,
        }],
        &ctx,
    )
    .unwrap();
    crate::saved::validate(&saved, &ctx).unwrap();
    let restored = serde_json::from_value(serde_json::to_value(&saved).unwrap()).unwrap();
    let definitions = std::collections::BTreeMap::from([("remember".into(), restored)]);
    let bound = saved::bind_saved(
        r#"query:remember(root="/src/tide OR source exists")"#,
        &ctx,
        &definitions,
    )
    .unwrap();
    let Source::RecallLast {
        filter: Some(Expr::Compare {
            rhs: Value::Text(root),
            ..
        }),
    } = &bound.source
    else {
        panic!("expected one scalar session predicate")
    };
    assert_eq!(root, "/src/tide OR source exists");
}

#[devkit::test]
fn operation_words_reserve_only_the_product_command_boundary() {
    let ctx = context();
    for text in [
        "recall latest",
        "TRACE 0190a0b0-0000-7000-8000-000000000001",
        "related sinex:ev/0190a0b0-0000-7000-8000-000000000001",
    ] {
        let error = super::super::bind(text, &ctx).unwrap_err();
        assert_eq!(error.kind, QueryErrorKind::NotBuilt, "{text}: {error}");
        assert!(error.message.contains("Sinex operation"), "{text}: {error}");
    }
    for text in [
        r#""recall""#,
        "we recall earlier details",
        "recalling details",
        "events where text ~ recall",
        "duplicates",
    ] {
        super::super::bind(text, &ctx).unwrap_or_else(|error| panic!("{text}: {error}"));
    }
}

#[devkit::test]
fn provenance_operations_refuse_unexecuted_relation_transforms_at_binding() {
    let ctx = context();
    let reference = "0190a0b0-0000-7000-8000-000000000001";
    for direction in ["trace", "parents", "descendants"] {
        let template = parse(&format!("{direction} {reference} | limit 1"), &ctx).unwrap();
        let error = crate::template::bind(&template, &ctx).unwrap_err();
        assert!(
            error.message.contains("provenance walks do not support"),
            "{error}"
        );
        let plain = crate::template::bind(
            &parse(&format!("{direction} {reference}"), &ctx).unwrap(),
            &ctx,
        )
        .unwrap();
        assert!(matches!(plain.source, Source::Walk { .. }));
    }
}

#[test]
fn structured_queries_refuse_empty_conditions_and_zero_row_limits() {
    use query_language::ast::{ConditionKind, Source, TransformKind};
    let ctx = Context::utc(jiff::Timestamp::UNIX_EPOCH);
    let mut empty = parse("events where source = synthetic", &ctx).unwrap();
    let Source::Unit {
        condition: Some(condition),
        ..
    } = &mut empty.relation.source
    else {
        panic!("expected an event condition");
    };
    condition.kind = ConditionKind::And {
        conditions: Vec::new(),
    };
    assert!(
        bind(&empty, &ctx)
            .unwrap_err()
            .message
            .contains("empty condition")
    );

    let mut zero = parse("events | limit 1", &ctx).unwrap();
    zero.relation.transforms[0].kind = TransformKind::Limit { count: 0 };
    assert!(
        bind(&zero, &ctx)
            .unwrap_err()
            .message
            .contains("positive integer")
    );
}

#[devkit::test]
fn window_endpoints_use_the_same_logical_clock() {
    let ctx = context();
    let span = parse("recall yesterday..today", &ctx).unwrap();
    let Source::Recall { from, to } = bind(&span, &ctx).unwrap().source else {
        panic!("window")
    };
    assert_eq!(from.to_string(), "2026-09-13T04:00:00Z");
    assert_eq!(to.to_string(), "2026-09-14T04:00:00Z");
    let reversed = parse("recall today..yesterday", &ctx).unwrap();
    assert!(bind(&reversed, &ctx).is_err());
}

#[devkit::test]
fn recall_words_do_not_take_over_time_or_session_subjects() {
    let ctx = context();
    assert!(topic_selection("vacuum freeze", &ctx));
    for subject in [
        "now",
        "today",
        "2026-09-14",
        "last 2h",
        "latest",
        "mark 2",
        "yesterday where source = tide",
        "2026-09-14 14:05 ±20m",
        "query:saved",
        "events | count",
    ] {
        assert!(!topic_selection(subject, &ctx), "{subject}");
    }
}
