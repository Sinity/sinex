use super::*;
use serde_json::json;

const AT_NS: i64 = 1_789_372_800_123_456_789;

fn at() -> Timestamp {
    Timestamp::from_unix_ns(i128::from(AT_NS)).unwrap()
}

/// Everything a request material says, except its generated ID.
fn check(acquired: Acquired, input: [&str; 3], text: &str, manifest: Value) {
    let [kind, locator, host] = input;
    assert_eq!(
        acquired.input,
        InputRef {
            kind: kind.into(),
            locator: locator.into(),
            host: host.into(),
        }
    );
    assert_eq!(
        acquired.observation,
        ObservationFacts {
            observed_at: Some(at()),
            changed: true,
            ..Default::default()
        }
    );
    assert_eq!(acquired.revision, RevisionChange::Appended);
    assert_eq!(acquired.cursor_without_material, Value::Null);
    assert!(acquired.memory.is_none());
    let material = acquired.material.unwrap();
    assert_eq!(std::str::from_utf8(&material.bytes).unwrap(), text);
    let mut start = 0;
    let lines: Vec<(usize, usize)> = text
        .split_inclusive('\n')
        .map(|line| {
            let span = (start, start + line.len());
            start = span.1;
            span
        })
        .collect();
    assert_eq!(material.records, lines);
    assert_eq!(material.manifest, Manifest::from_json(manifest));
    for offset in [0, text.len()] {
        assert_eq!((material.reading_order)(offset), ReadingOrder(AT_NS));
        assert_eq!((material.cursor_at)(offset).unwrap(), Value::Null);
    }
    assert!(material.stored.is_none() && !material.aligned);
    assert!(material.removed.is_empty() && material.owned_files.is_empty());
    assert_eq!((material.part_index, material.previous_part), (0, None));
}

#[devkit::test]
fn every_line_ends_in_a_newline_and_is_one_record() {
    let input = InputRef {
        kind: "synthetic".into(),
        locator: "requests".into(),
        host: "h".into(),
    };
    check(
        material(
            input,
            at(),
            json!({"path": "synthetic", "host": "h"}),
            [json!({"text": "zażółć\nline"}), json!([1, null])],
        ),
        ["synthetic", "requests", "h"],
        "{\"text\":\"zażółć\\nline\"}\n[1,null]\n",
        json!({"path": "synthetic", "host": "h"}),
    );
}

#[cfg(feature = "full")]
/// The manifest fields every authored request shares.
fn authored(path: &str, media: &str) -> Value {
    json!({
        "path": path, "host": "h", "actor": "agent",
        "written_at_ns": "1789372800123456789", "read_at_ns": AT_NS,
        "media_type": format!("application/x-sinex-{media}-request"),
    })
}

#[cfg(feature = "full")]
fn with(mut manifest: Value, fields: Value) -> Value {
    for (name, value) in fields.as_object().unwrap() {
        manifest[name] = value.clone();
    }
    manifest
}

#[cfg(feature = "full")]
#[devkit::test]
fn query_forecast_and_analysis_requests_name_their_author_and_time() {
    use crate::sources::{analysis, forecast, query};
    use sinex_model::event_types::analysis::AnalysisRequest;
    use sinex_model::event_types::forecast::{ForecastRecord, Resolved};
    use sinex_model::event_types::query::{Mark, QueryRecord};

    let mark = Mark {
        host: "m".into(),
        at: at(),
        text: Some("note".into()),
        cwd: None,
        command: None,
        app: None,
        title: None,
        by: "x".into(),
        written_at: at(),
        command_record: None,
        focus_record: None,
    };
    check(
        query::request_material(QueryRecord::Mark(mark), "agent", "h", at()),
        ["query", "requests", "h"],
        concat!(
            r#"{"record":"mark","host":"m","at":"2026-09-14T08:00:00.123456789Z","#,
            r#""text":"note","cwd":null,"command":null,"app":null,"title":null,"#,
            r#""by":"x","written_at":"2026-09-14T08:00:00.123456789Z"}"#,
            "\n"
        ),
        authored("query", "query"),
    );

    let resolved = Resolved {
        forecast: "f".into(),
        outcome: None,
        outcome_at: None,
        evidence: vec!["e".into()],
        by: "x".into(),
        at: at(),
    };
    check(
        forecast::request_material(ForecastRecord::Resolved(resolved), "agent", "h", at()),
        ["forecast", "requests", "h"],
        concat!(
            r#"{"record":"resolved","forecast":"f","outcome":null,"outcome_at":null,"#,
            r#""evidence":["e"],"by":"x","at":"2026-09-14T08:00:00.123456789Z"}"#,
            "\n"
        ),
        authored("forecast", "forecast"),
    );

    let asked = AnalysisRequest {
        selection: None,
        request: "r".into(),
        operation: "panel".into(),
        recipe: None,
        from: "a".into(),
        to: "b".into(),
        metrics: vec![],
        min_observed_fraction: None,
        zone: "UTC".into(),
        day_start: "04:00".into(),
        grants: vec![],
        started_at: at(),
        ended_at: at(),
        by: "x".into(),
        requested_at: at(),
    };
    check(
        analysis::request_material(asked, "agent", "h", at()),
        ["analysis", "requests", "h"],
        concat!(
            r#"{"request":"r","operation":"panel","recipe":null,"from":"a","to":"b","#,
            r#""metrics":[],"min_observed_fraction":null,"zone":"UTC","day_start":"04:00","#,
            r#""grants":[],"started_at":"2026-09-14T08:00:00.123456789Z","#,
            r#""ended_at":"2026-09-14T08:00:00.123456789Z","by":"x","#,
            r#""requested_at":"2026-09-14T08:00:00.123456789Z"}"#,
            "\n"
        ),
        authored("analysis", "analysis"),
    );
}

#[cfg(feature = "full")]
#[devkit::test]
fn duplicate_library_and_signal_requests_also_name_their_channel() {
    use crate::sources::{duplicate_decision, library, signals};
    use sinex_model::event_types::duplicate::Duplicate;
    use sinex_model::event_types::library::{LibraryRecord, Target, View};

    // The line leaves out who, through what and when: the manifest says it.
    let decision = Duplicate {
        root: "d".into(),
        rev: "d".into(),
        author: "x".into(),
        via: "x".into(),
        at: 1,
        revises: vec![],
        withdraws: vec![],
        pair: vec!["a".into(), "b".into()],
        decision: None,
        pair_at: None,
        family: None,
        family_key: None,
    };
    let acquired = duplicate_decision::request_material(&decision, "agent", "mcp", "h", at());
    let bytes = &acquired.material.as_ref().unwrap().bytes;
    assert_eq!(
        serde_json::from_slice::<Value>(bytes).unwrap(),
        json!({
            "root": "d", "rev": "d", "revises": [], "withdraws": [], "pair": ["a", "b"],
            "decision": null, "pair_at": null, "family": null, "family_key": null,
        })
    );
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert!(text.ends_with("}\n") && text.lines().count() == 1);
    check(
        acquired,
        ["duplicate", "decisions", "h"],
        &text,
        with(authored("duplicate", "duplicate"), json!({"via": "mcp"})),
    );

    let view = |name: &str| {
        LibraryRecord::View(View {
            view: name.into(),
            target: Target {
                item: "i".into(),
                ..Default::default()
            },
            player: "p".into(),
            started_at: at(),
            seconds: None,
            count: 1,
            by: "x".into(),
        })
    };
    let writer = library::RequestWriter {
        author: "agent",
        via: "mcp",
    };
    check(
        library::request_material(&[view("one"), view("two")], writer, "h", "curate", at()),
        ["operator", "library", "h"],
        concat!(
            r#"{"record":"view","view":"one","target":{"item":"i","revision":null,"rendition":null,"part":null},"player":"p","#,
            r#""started_at":"2026-09-14T08:00:00.123456789Z","seconds":null,"count":1,"by":"x"}"#,
            "\n",
            r#"{"record":"view","view":"two","target":{"item":"i","revision":null,"rendition":null,"part":null},"player":"p","#,
            r#""started_at":"2026-09-14T08:00:00.123456789Z","seconds":null,"count":1,"by":"x"}"#,
            "\n"
        ),
        with(
            authored("library", "library"),
            json!({"via": "mcp", "action": "curate"}),
        ),
    );

    // Signals keep their times in the records, not in the manifest.
    check(
        signals::material(&[], "agent", "mcp", "h", at()),
        ["signal", "host", "h"],
        "",
        json!({
            "path": "signals", "host": "h", "actor": "agent", "via": "mcp",
            "media_type": "application/x-sinex-signals",
        }),
    );
}

#[cfg(feature = "full")]
#[devkit::test]
fn a_source_observation_is_read_at_the_end_of_its_attempt() {
    use sinex_model::event_types::coverage::{CoverageCompleteness, CoverageState, SourceCoverage};

    let observation = SourceCoverage {
        observed_run: None,
        observed_class: None,
        observed_source: "terminal.synthetic".into(),
        binding: "b".into(),
        host: "h".into(),
        started_at: Timestamp::from_unix_secs(10).unwrap(),
        ended_at: at(),
        state: CoverageState::RecordedUnknownCoverage,
        reason: None,
        completeness: CoverageCompleteness::Unknown,
        bounded_by: "read attempt".into(),
        events: 0,
        failures: 0,
    };
    check(
        crate::sources::coverage::observation_material(observation),
        ["source-observation", "b", "h"],
        concat!(
            r#"{"observed_source":"terminal.synthetic","binding":"b","host":"h","#,
            r#""started_at":"1970-01-01T00:00:10Z","ended_at":"2026-09-14T08:00:00.123456789Z","#,
            r#""state":"recorded_unknown_coverage","reason":null,"completeness":"unknown","#,
            r#""bounded_by":"read attempt","events":0,"failures":0}"#,
            "\n"
        ),
        json!({
            "path": "source-observation", "host": "h", "read_at_ns": AT_NS,
            "media_type": "application/x-sinex-source-observation",
        }),
    );
}
