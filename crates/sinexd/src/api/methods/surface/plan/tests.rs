use super::*;

fn plan(arguments: Value) -> Plan {
    Plan::of(serde_json::from_value(arguments).unwrap()).unwrap()
}

/// `[writes, lifecycle, authors, reads]`.
fn does(plan: &Plan) -> [bool; 4] {
    [plan.writes, plan.lifecycle, plan.authors, plan.reads]
}

#[devkit::test]
fn a_listing_and_a_time_window_only_read() {
    let listing = plan(json!({"selection": "commands where since:7d"}));
    assert_eq!(does(&listing), [false, false, false, true]);
    assert_eq!(listing.time_query, None);
    assert_eq!(listing.fixed_question, None);
    assert!(listing.request.steps.is_empty());

    let day = plan(json!({"selection": "yesterday"}));
    assert_eq!(does(&day), [false, false, false, true]);
    assert_eq!(
        day.time_query.as_deref(),
        Some("recall yesterday | sort by when | fields id,source,event_type,when")
    );
    let [Step::Read(read)] = day.request.steps.as_slice() else {
        panic!("a time selection is read as a timeline")
    };
    assert_eq!(read.view, ReadView::Timeline);
}

#[devkit::test]
fn a_moving_step_fixes_its_question_even_as_a_dry_run() {
    let preview = plan(json!({
        "selection": "commands", "steps": [{"verb": "archive", "all": true, "dry_run": true}],
    }));
    assert_eq!(does(&preview), [false, true, false, false]);
    assert_eq!(preview.fixed_question.as_deref(), Some("commands"));

    let archive = plan(json!({
        "selection": "commands", "steps": [{"verb": "archive", "all": true}],
    }));
    assert_eq!(does(&archive), [true, true, false, false]);
    assert_eq!(archive.fixed_question.as_deref(), Some("commands"));
}

#[devkit::test]
fn explaining_a_write_still_reports_that_it_would_write() {
    let explained = plan(json!({
        "selection": "commands", "explain": true, "steps": [{"verb": "archive", "all": true}],
    }));
    assert!(explained.request.explain);
    assert_eq!(does(&explained), [true, true, false, false]);
}

#[devkit::test]
fn a_read_after_a_write_keeps_the_question_the_write_saw() {
    let save = json!({"verb": "save", "name": "synthetic"});
    let saved = plan(json!({"selection": "commands", "steps": [save]}));
    assert_eq!(does(&saved), [true, false, true, false]);
    assert_eq!(saved.fixed_question, None);

    let mixed = plan(json!({"selection": "commands", "steps": [save, {"verb": "read"}]}));
    assert_eq!(does(&mixed), [true, false, true, true]);
    assert_eq!(mixed.fixed_question.as_deref(), Some("commands"));
}

#[devkit::test]
fn references_and_operations_name_their_own_subjects() {
    let id = "019b0000-0000-7000-8000-000000000001";
    for selection in [id.to_owned(), format!("sinex:ev/{id}")] {
        let named = plan(json!({
            "selection": selection, "steps": [{"verb": "archive", "all": true}],
        }));
        assert!(matches!(named.reference, Some(query::Reference::Event(_))));
        assert_eq!(named.fixed_question, None);
    }
    let undo = plan(json!({
        "selection": format!("op:{id}"), "steps": [{"verb": "undo", "all": true}],
    }));
    assert_eq!(does(&undo), [true, true, false, false]);
    assert_eq!(undo.fixed_question, None);
}

#[devkit::test]
fn waiting_and_recalling_write_nothing() {
    let wait = plan(json!({
        "selection": "commands", "steps": [{"verb": "read", "wait": "5s"}],
    }));
    assert_eq!(does(&wait), [false, false, false, true]);
    let recall = plan(json!({"steps": [{"verb": "recall"}]}));
    assert_eq!(does(&recall), [false, false, false, false]);
    assert_eq!(recall.fixed_question, None);
}
