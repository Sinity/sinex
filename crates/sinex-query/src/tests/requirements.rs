use super::*;

fn projected(plan: &Plan) -> Vec<Vec<String>> {
    plan.stages
        .iter()
        .filter_map(|stage| match stage {
            Stage::Fields(columns) => Some(columns.iter().map(Operand::column).collect()),
            _ => None,
        })
        .collect()
}

#[devkit::test]
fn discarded_values_leave_the_plan_and_both_dependency_walks() {
    let plan = q("events | fields id, text | fields id");
    assert_eq!(projected(&plan), [vec!["id"], vec!["id"]]);
    let mut inputs = Vec::new();
    plan.visit_fields(&mut |field| inputs.push(field.name()));
    assert_eq!(inputs, ["id", "id"]);
    assert_eq!(plan.read_dependencies(true), ReadDependencies::default());
    assert_eq!(
        plan.retained_dependencies(true),
        ReadDependencies::default()
    );

    let plan = q("events | fields text as x | fields x");
    assert!(plan.read_dependencies(true).search_text);
    assert!(plan.retained_dependencies(true).search_text);

    let plan = q(
        "events | fields id, len(text) as width, host | fields id as width, width as id | fields width",
    );
    assert_eq!(projected(&plan), [vec!["id"], vec!["width"], vec!["width"]]);
    assert_eq!(plan.read_dependencies(true), ReadDependencies::default());
}

#[devkit::test]
fn later_consumers_keep_their_inputs_across_projections() {
    for tail in [
        "where x:known | fields id",
        "sort by x | limit 1 | fields id",
        "group by x | first 1 | fields id",
        "group by x | fields count",
        "agg count(x) as n",
        "join (events | fields text as y) on x = y | fields id",
        "fields len(x) | fields len",
    ] {
        let text = format!("events | fields id, text as x, host | {tail}");
        let plan = q(&text);
        let reads = plan.read_dependencies(true);
        assert!(reads.search_text && !reads.metadata, "{text}");
        assert!(projected(&plan)[0].iter().any(|name| name == "x"), "{text}");
    }

    let plan = q("events | sort by when | limit 2 | fields text | count");
    assert!(matches!(plan.stages.as_slice(),
        [Stage::Sort(_), Stage::Limit(2), Stage::Fields(columns), Stage::Group(_)] if columns.is_empty()));
    assert!(!plan.read_dependencies(true).search_text);
}

#[devkit::test]
fn matched_values_follow_their_producer_and_its_own_scope() {
    let base = "events | join (events | fields id as key, text as x) on id = key";
    let plan =
        q("events | join (events | fields id as key, text | fields key) on id = key | fields id");
    let Stage::Join(join) = &plan.stages[0] else {
        panic!()
    };
    assert_eq!(projected(&join.inner), [vec!["key"], vec!["key"]]);
    assert!(!plan.read_dependencies(true).search_text);
    assert_eq!(join.required, ["key"]);
    for text in [
        base.to_owned(),
        format!("{base} | sort by match.x | fields id"),
        "events where near (events | fields text) within 5m".into(),
        "events where near (events | fields text) within 5m | fields id, match.text".into(),
        format!("{base} | fields match.x as saved | fields saved"),
        "events where near (events) within 5m pick first by text | fields id".into(),
        "events | join (events) on id = id | fields match.text as saved | fields saved".into(),
    ] {
        assert!(q(&text).read_dependencies(true).search_text, "{text}");
    }
    for text in [
        "events | join (events) on id = id | fields id, match.text as saved | fields id",
        "events | join (events | fields id, text) on id = id | fields id",
        "events | join (events | fields id, text) on id = id | count",
        "events where near (events | fields text) within 5m | fields id",
        "events where NOT near (events | fields text) within 5m",
        "events | join (events) on id = id | join (events | fields id, source as text) on id = id | fields match.text",
    ] {
        assert!(!q(text).read_dependencies(true).search_text, "{text}");
    }
}

#[devkit::test]
fn discarded_outputs_are_still_checked() {
    err("events | fields id, nonexistent | fields id");
    err("commands | fields id, abs(when) | fields id");
    err("events | fields id | fields text");
    err("events | join (commands | fields command) on id = id | fields id");
    let plan = q("commands | fields command as text, text as unused | fields text");
    assert!(!plan.read_dependencies(true).search_text);
    let mut inputs = Vec::new();
    plan.visit_fields(&mut |field| inputs.push(field.name()));
    assert_eq!(inputs, ["command", "text"]);
    let plan = q("commands | fields id, len(text(payload.members)) as checked | fields id");
    assert_eq!(projected(&plan), [vec!["id", "checked"], vec!["id"]]);
}

/// A run's host, producer and manifest never change after the run is
/// inserted, before any of its events, so the event cut bounds them.
#[devkit::test]
fn event_fields_read_through_their_run_need_no_metadata_epoch() {
    let plan = q("events | fields host, producer, producer_version | sort by host");
    assert!(!plan.read_dependencies(true).metadata);
    assert!(q("runs | fields host").read_dependencies(true).metadata);
}
