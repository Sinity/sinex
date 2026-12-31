use super::*;
use serde_json::json;

fn at(second: i64) -> Timestamp {
    Timestamp::from_unix_secs(1_700_000_000 + second).unwrap()
}

fn read(kind: Kind, from: Option<i64>, until: Option<i64>, overlap: bool) -> Read {
    Read {
        kind,
        span: Span::Between {
            from: from.map(at),
            until: until.map(at),
            overlap,
        },
    }
}

/// A read is touched by an event of its kind and narrowing whose time lies
/// in its inclusive span, or, read by overlap, whose reach meets it.
#[test]
fn a_read_is_touched_by_what_it_could_have_returned() {
    let scoped = read(
        Kind::only("x", &[("scope", "a")]),
        Some(10),
        Some(20),
        false,
    );
    let a = json!({"scope": "a"});
    assert!(scoped.touches("x", Some(at(10)), &a));
    assert!(scoped.touches("x", Some(at(20)), &a));
    assert!(!scoped.touches("x", Some(at(21)), &a));
    assert!(!scoped.touches("x", Some(at(15)), &json!({"scope": "b"})));
    assert!(!scoped.touches("x", Some(at(15)), &json!({})));
    assert!(!scoped.touches("y", Some(at(15)), &a));
    assert!(!scoped.touches("x", None, &a), "an unknown time is no time");

    let open_ended = read(Kind::all("x"), Some(10), None, false);
    assert!(open_ended.touches("x", Some(at(1_000_000)), &a));

    // A declared interval kind read by overlap reaches to its end; with
    // none recorded it is open and reaches every later span.
    let overlap = read(Kind::all("activity.window"), Some(30), Some(40), true);
    assert!(overlap.touches("activity.window", Some(at(0)), &json!({"ended_at": at(30)})));
    assert!(!overlap.touches("activity.window", Some(at(0)), &json!({"ended_at": at(29)})));
    assert!(overlap.touches("activity.window", Some(at(0)), &json!({})));
    assert!(!overlap.touches("activity.window", Some(at(41)), &json!({})));
    let by_start = read(Kind::all("activity.window"), Some(30), Some(40), false);
    assert!(!by_start.touches("activity.window", Some(at(0)), &json!({})));

    let unknown = Read {
        kind: Kind::all("x"),
        span: Span::UnknownTime,
    };
    assert!(unknown.touches("x", None, &a));
    assert!(!unknown.touches("x", Some(at(0)), &a));
}

#[test]
fn nested_read_fields_are_separate_from_literal_names() {
    let literal = Kind::only("x", &[("/extra/layer", "evdev")]);
    let mut nested = Kind::all("x");
    nested
        .nested
        .push((vec!["extra".into(), "virtual".into()], json!(false)));
    let fields = json!({"extra":{"virtual":false,"host":"box","layer":"evdev"}});
    assert_eq!(literal.narrowing(), json!({"/extra/layer":"evdev"}));
    assert!(!literal.admits("x", &fields));
    assert!(literal.admits("x", &literal.narrowing()));
    assert_eq!(nested.narrowing(), json!([[["extra", "virtual"], false]]));
    let dependency = read(nested, None, None, false);
    assert!(dependency.touches("x", Some(at(1)), &fields));
    for payload in [
        json!({"extra":{"virtual":"false"}}),
        json!({"extra":{"virtual":true}}),
        json!({}),
    ] {
        assert!(!dependency.touches("x", Some(at(1)), &payload));
    }
}
