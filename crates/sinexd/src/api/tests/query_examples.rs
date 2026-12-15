//! The query examples the read tool and `sinexctl help query` print are
//! valid selections of this build and remain in the query reference.

#[devkit::test]
fn published_query_examples_bind_and_stay_in_the_reference() {
    let reference = include_str!("../../../../../docs/query.md");
    let context = sinex_query::Context::new(
        "2026-09-14T10:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::UTC,
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    for (selection, _) in sinex_commands::QUERY_EXAMPLES {
        sinex_query::bind(selection, &context)
            .unwrap_or_else(|error| panic!("{selection}: {error}"));
        assert!(
            reference.contains(selection),
            "docs/query.md no longer shows {selection}"
        );
    }
}
