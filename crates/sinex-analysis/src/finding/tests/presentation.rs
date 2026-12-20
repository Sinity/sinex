//! The presentation compiler over analysis findings.
use crate::finding::{Caveat, Finding, Template};
use sinex_model::presentation::{Context, Section, compile};

fn finding(value: f64, caveat: bool) -> Finding {
    Finding {
        template: Template::MetricValue {
            metric: "m".into(),
            unit: "d".into(),
            value,
            state: "observed".into(),
            description: "Thing".into(),
        },
        caveats: if caveat {
            vec![Caveat::LowerBound]
        } else {
            vec![]
        },
        evidence: vec![],
    }
}

fn ctx() -> Context {
    Context {
        citation: None,
        producer_versions: None,
        title: "Brief".into(),
        evaluated_at: "now".into(),
        as_of: 1,
        day_setting: "04:00".into(),
    }
}

// The byte limit includes the context, headings, citations and omission notices.
const HEADER: &str = "# Brief\n\nAs of commit 1 (now), days 04:00.\n";

#[devkit::test]
fn the_budget_drops_whole_findings_and_says_so() {
    let sections = vec![Section {
        title: "S".into(),
        findings: vec![finding(1.0, true), finding(2.0, false)],
        absent: None,
    }];
    let expected = format!(
        "{HEADER}\n## S\n\n- Thing (m) on d: 2\n(1 more finding(s) left out to fit the budget.)\n"
    );
    let short = compile(ctx(), sections.clone(), expected.len() - 1);
    assert!(short.markdown.len() < expected.len());
    assert_eq!(short.sections[0].dropped, 2);
    let p = compile(ctx(), sections, expected.len());
    assert_eq!(p.markdown, expected);
    // The observed finding ranks first; the lower bound does not fit
    // and is dropped whole, caveat included.
    assert_eq!(p.sections[0].lines, ["- Thing (m) on d: 2"]);
    assert_eq!(p.sections[0].dropped, 1);
    assert!(
        p.markdown
            .contains("(1 more finding(s) left out to fit the budget.)")
    );
    assert!(!p.markdown.contains("Thing (m) on d: 1"));
}

#[devkit::test]
fn absent_sections_are_shown_with_their_reason() {
    let p = compile(
        ctx(),
        vec![Section::<Finding> {
            title: "Rest".into(),
            findings: vec![],
            absent: Some("no rest source observed this window".into()),
        }],
        1000,
    );
    assert!(
        p.markdown
            .contains("## Rest\n\nAbsent: no rest source observed this window.")
    );
}

#[devkit::test]
fn presentations_disclose_mixed_producer_versions_from_the_stored_context() {
    let mut context = ctx();
    context.producer_versions = Some(serde_json::json!([
        {"producer":"synthetic.source","version":"1","build":"a","events":2},
        {"producer":"synthetic.source","version":"2","build":"b","events":1}
    ]));
    let expected =
        format!("{HEADER}\nIncludes several producer versions: synthetic.source: 1 (a), 2 (b).\n");
    let presentation = compile::<Finding>(context, vec![], expected.len());
    assert_eq!(presentation.markdown, expected);
}

#[devkit::test]
fn a_large_quality_section_does_not_consume_the_whole_presentation() {
    let quality = Section {
        title: "Data quality".into(),
        findings: vec![finding(1.0, false); 20],
        absent: None,
    };
    let activity = Section {
        title: "The day".into(),
        findings: vec![finding(2.0, false)],
        absent: None,
    };
    let mut context = ctx();
    context.citation = Some("sinex:ev/synthetic-pack".into());
    let expected = format!(
        "{HEADER}\n## Data quality\n\n- Thing (m) on d: 1 (sinex:ev/synthetic-pack)\n\
         (19 more finding(s) left out to fit the budget.)\n\
         \n## The day\n\n- Thing (m) on d: 2 (sinex:ev/synthetic-pack)\n"
    );
    let presentation = compile(context, vec![quality, activity], expected.len());
    assert_eq!(presentation.markdown, expected);
    assert_eq!(presentation.sections[1].shown, 1);
    assert!(presentation.sections[1].lines[0].contains("sinex:ev/synthetic-pack"));
    assert_eq!(presentation.sections[0].dropped, 19);
}

#[devkit::test]
fn mixed_material_parser_versions_are_disclosed_when_run_metadata_is_missing() {
    let mut context = ctx();
    context.producer_versions = Some(serde_json::json!([
        {"producer":"synthetic","version":null,"build":null,"parser":"synthetic-parser","parser_version":1},
        {"producer":"synthetic","version":null,"build":null,"parser":"synthetic-parser","parser_version":2}
    ]));
    let expected = format!("{HEADER}\nIncludes several parser versions: synthetic-parser: 1, 2.\n");
    let presentation = compile::<Finding>(context, vec![], expected.len());
    assert_eq!(presentation.markdown, expected);
}
