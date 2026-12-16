use super::*;

fn q(text: &str) -> Plan {
    let ctx = Context::new(
        "2026-09-14T10:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::UTC,
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    bind(text, &ctx).unwrap_or_else(|e| panic!("{text}: {e:?}"))
}

fn kinds(names: &[&str]) -> Option<BTreeSet<String>> {
    Some(names.iter().map(|name| (*name).to_owned()).collect())
}

#[devkit::test]
fn a_timed_events_query_reads_its_span_kinds_and_sources() {
    let scope = q("events where when > 2026-09-01 AND when < 2026-09-10 AND event_type = command.executed AND source = shell")
        .coverage_scope()
        .unwrap();
    assert_eq!(scope.kinds, kinds(&["command.executed"]));
    assert_eq!(scope.sources, kinds(&["shell"]));
    assert!(scope.from < scope.to);
}

#[devkit::test]
fn an_alias_limits_the_scope_to_its_kinds() {
    let scope = q("commands where when in last 7d")
        .coverage_scope()
        .unwrap();
    assert_eq!(
        scope.kinds,
        Some(
            crate::ALIASES
                .iter()
                .find(|alias| alias.name == "commands")
                .unwrap()
                .kinds
                .iter()
                .map(|kind| (*kind).to_owned())
                .collect()
        )
    );
    assert_eq!(scope.sources, None);
}

/// A count over a span is the case whose total is a lower bound, so a
/// grouped answer keeps the span of the rows it counts.
#[devkit::test]
fn a_grouped_answer_keeps_the_span_of_its_rows() {
    let scope = q("commands where when in last 7d | count")
        .coverage_scope()
        .unwrap();
    assert_eq!(
        scope.to.duration_since(scope.from),
        jiff::SignedDuration::from_hours(7 * 24)
    );
}

/// An OR names no limit that holds for every row, so the facet keeps every
/// source; an answer without a finite span has no facet.
#[devkit::test]
fn only_limits_that_hold_for_every_row_narrow_the_scope() {
    let scope = q("events where when in last 7d AND (source = a OR source = b)")
        .coverage_scope()
        .unwrap();
    assert_eq!(scope.sources, None);
    assert!(q("events where source = a").coverage_scope().is_none());
    assert!(
        q("events where when >= 2026-09-14")
            .coverage_scope()
            .is_none()
    );
}
