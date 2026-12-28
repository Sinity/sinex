//! The recipe an application computes outside the daemon, against the answer
//! the daemon stores for the same question over the same evidence.
use super::*;
use sinex_analyze::{Answer, Question};
use sinex_model::event_types::MetricFigure;
use sinex_model::event_types::coverage::{CoverageCompleteness, CoverageState, SourceCoverage};
use sinex_model::time_settings::TimeSettings;
use std::collections::BTreeSet;

const METRIC: &str = "input.key_presses";

fn day(offset: i64) -> jiff::civil::Date {
    jiff::civil::date(2026, 7, 1)
        .checked_add(jiff::Span::new().days(offset))
        .unwrap()
}

/// The day setting of `world`.
fn setting(start_hour: u8) -> TimeSettings {
    TimeSettings::new("UTC", start_hour, 0).unwrap()
}

fn evidence<P: sinex_model::EventPayload>(payload: &P, seed: &str, class: Class) -> Event {
    Event::build(
        payload,
        "synthetic",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(seed.as_bytes()).as_bytes(),
        class,
    )
    .unwrap()
}

fn figure(offset: i64, value: f64, start_hour: u8, class: Class) -> Event {
    let (day, setting) = (day(offset), setting(start_hour));
    evidence(
        &MetricFigure {
            metric: METRIC.into(),
            grain: "day".into(),
            period_start: setting.day_start(day).unwrap(),
            period_end: setting.day_end(day).unwrap(),
            day: day.to_string(),
            dimension: String::new(),
            dimension_value: String::new(),
            value: Some(value),
            numerator: None,
            denominator: None,
            rows: 1,
        },
        &format!("figure {offset}"),
        class,
    )
}

/// Coverage by a binding of its own: a later observation of the same binding
/// and host replaces the earlier one.
fn observed(from: i64, to: i64) -> Event {
    evidence(
        &SourceCoverage {
            observed_run: None,
            observed_class: None,
            observed_source: "desktop.input-log".into(),
            binding: format!("synthetic-{from}"),
            host: "kestrel".into(),
            started_at: setting(4).day_start(day(from)).unwrap(),
            ended_at: setting(4).day_end(day(to)).unwrap(),
            state: CoverageState::Observed,
            reason: None,
            completeness: CoverageCompleteness::Sample,
            bounded_by: "declared synthetic interval".into(),
            events: 1,
            failures: 0,
        },
        &format!("coverage {from}"),
        Class::Open,
    )
}

/// `w` served on a socket, and a client of it holding `token`.
fn serve(w: &World, token: &str) -> (tempfile::TempDir, sinex_client::Client) {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("s");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    tokio::spawn(axum::serve(listener, w.app.clone()).into_future());
    let client = sinex_client::Client {
        endpoint: sinex_client::Endpoint::Unix(socket),
        token: token.into(),
        deadline: command_surface::Deadline::None,
    };
    (directory, client)
}

/// The daemon's stored answer and the outside one at its position.
async fn both(w: &World, token: &str, last: i64) -> (Value, Value, Answer) {
    let (first, last) = (day(0).to_string(), day(last).to_string());
    let (status, run) = call_unbounded(
        w,
        Some(token),
        json!({"method": "analysis-run", "recipe": "deviations", "first": first, "last": last}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let tracked: Vec<_> = sinex_analysis::recipes::tracked()
        .iter()
        .map(|m| m.name)
        .collect();
    let (status, panel) = call_unbounded(
        w,
        Some(token),
        json!({"method": "analysis-panel", "first": first, "last": last, "metric": tracked}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{panel}");
    let (_directory, client) = serve(w, token);
    let outside = sinex_analyze::ask(
        &client,
        Question {
            recipe: sinex_analysis::Recipe::Deviations,
            from: first.parse().unwrap(),
            to: last.parse().unwrap(),
            min_observed_fraction: None,
            at: Some(run["result"]["as_of"].as_i64().unwrap()),
        },
    )
    .await
    .unwrap();
    (run["result"].clone(), panel["result"].clone(), outside)
}

/// Cells by metric and day, whatever order the metrics were asked in.
fn sorted(cells: Value) -> Vec<String> {
    let mut cells: Vec<_> = cells
        .as_array()
        .unwrap()
        .iter()
        .map(ToString::to_string)
        .collect();
    cells.sort();
    cells
}

#[devkit::test]
async fn a_recipe_computed_outside_equals_the_stored_answer(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    // Seventy days: more figures than one page holds. Day 60 departs from the
    // level, day 30 was computed under another day setting, day 40 is
    // guarded, days 50 and 51 were not observed.
    let mut events: Vec<_> = (0..70)
        .filter(|offset| ![30, 40, 50, 51].contains(offset))
        .map(|offset| {
            let value = if offset == 60 {
                400.0
            } else {
                5.0 + (offset % 3) as f64
            };
            figure(offset, value, 4, Class::Open)
        })
        .collect();
    let shifted = figure(30, 6.0, 5, Class::Open);
    let guarded = figure(40, 6.0, 4, Class::Guarded);
    let beyond = figure(75, 6.0, 4, Class::Open);
    let ids = [&shifted, &guarded, &beyond].map(|e| format!("sinex:ev/{}", e.id));
    events.extend([shifted, guarded, beyond, observed(0, 49), observed(52, 69)]);
    admit_events(&w, events).await;

    for (token, sees_guarded) in [(READ, false), (OPERATOR, true)] {
        let (run, panel, outside) = both(&w, token, 69).await;
        assert_eq!(outside.as_of, run["as_of"].as_i64().unwrap());
        assert_eq!(json!(outside.day_setting), run["day_setting"]);
        assert_eq!(outside.tables, run["tables"], "{token}");
        assert_eq!(
            sorted(json!(outside.cells)),
            sorted(panel["cells"].clone()),
            "{token}"
        );

        let [shifted, guarded, beyond] = &ids;
        assert!(outside.inputs.contains(shifted));
        assert_eq!(outside.inputs.contains(guarded), sees_guarded, "{token}");
        assert!(!outside.inputs.contains(beyond), "only the days asked for");
        let state = |offset: i64| {
            let cell = outside
                .cells
                .iter()
                .find(|c| c.metric == METRIC && c.unit.label == day(offset).to_string())
                .unwrap();
            json!(cell.cell)
        };
        assert_eq!(state(30)["reason"], "incomparable_period");
        assert_eq!(state(50)["reason"], "no_coverage");
        assert_eq!(state(60), json!({"state": "observed", "value": 400.0}));

        // The same findings from the same events; the stored one also cites
        // the question the daemon admitted for it.
        let stored = run["findings"].as_array().unwrap();
        assert!(
            !stored.is_empty(),
            "day 60 departs from its baseline: {run}"
        );
        assert_eq!(stored.len(), outside.findings.len());
        for (stored, finding) in stored.iter().zip(&outside.findings) {
            assert_eq!(stored["text"], finding.markdown());
            let cited: BTreeSet<String> =
                serde_json::from_value(stored["finding"]["evidence"].clone()).unwrap();
            let own: BTreeSet<String> = finding.evidence.iter().cloned().collect();
            assert!(own.is_subset(&cited));
            assert_eq!(cited.difference(&own).count(), 1, "{cited:?} {own:?}");
        }
    }
}

#[devkit::test]
async fn an_outside_question_keeps_the_position_it_names(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let events = (0..3).map(|offset| figure(offset, 5.0, 4, Class::Open));
    let position = submit_events(&w, events.chain([observed(0, 3)]).collect()).await;
    let (_directory, client) = serve(&w, READ);
    let question = Question {
        recipe: sinex_analysis::Recipe::Trends,
        from: day(0),
        to: day(3),
        min_observed_fraction: None,
        at: Some(position),
    };
    let before = sinex_analyze::ask(&client, question).await.unwrap();
    submit_events(&w, vec![figure(3, 9.0, 4, Class::Open)]).await;
    let again = sinex_analyze::ask(&client, question).await.unwrap();
    assert_eq!(json!(before), json!(again));
    let now = sinex_analyze::ask(
        &client,
        Question {
            at: None,
            ..question
        },
    )
    .await
    .unwrap();
    assert!(now.as_of > position);
    assert_eq!(now.inputs.len(), before.inputs.len() + 1);

    let reversed = Question {
        from: day(3),
        to: day(0),
        ..question
    };
    let refused = sinex_analyze::ask(&client, reversed).await.unwrap_err();
    assert_eq!(refused.kind, command_surface::FailureKind::BadRequest);
}
