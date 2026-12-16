use super::*;
use serde_json::json;

#[devkit::test]
fn tables_align_and_times_turn_local() {
    let local = Local::new(Some("Europe/Warsaw"));
    let rows = vec![
        json!({"command": "cargo test", "when": "2026-09-14T08:00:00+00:00"}),
        json!({"command": "ls", "when": null}),
    ];
    let t = table(&["command".into(), "when".into()], &rows, &local);
    assert_eq!(
        t,
        "command     when\ncargo test  2026-09-14 10:00:00+02:00\nls          —\n"
    );
}

#[devkit::test]
fn long_cells_end_with_an_ellipsis() {
    let local = Local::new(Some("UTC"));
    let long = "x".repeat(100);
    let c = cell(&local, &json!(long));
    assert_eq!(c.chars().count(), CELL);
    assert!(c.ends_with('…'));
}

#[devkit::test]
fn footer_zone_matches_row_conversion() {
    for zone in [None, Some("invalid/zone"), Some("UTC")] {
        let result = json!({
            "rows":[{"when":"2026-09-14T08:00:00Z"}],
            "columns":["when"], "total":1, "resolved":{"zone":zone}
        });
        let rendered = answer(&result, &Local::new(zone), None);
        assert!(rendered.contains("2026-09-14 08:00:00+00:00"), "{rendered}");
        assert!(
            rendered.ends_with("1 of 1 rows; times in UTC\n"),
            "{rendered}"
        );
    }
}

#[devkit::test]
fn zone_keeps_repeated_hour_offsets() {
    let local = Local::new(Some("Europe/Warsaw"));
    assert_eq!(
        local.time("2026-10-25T00:30:00Z").unwrap(),
        "2026-10-25 02:30:00+02:00"
    );
    assert_eq!(
        local.time("2026-10-25T01:30:00Z").unwrap(),
        "2026-10-25 02:30:00+01:00"
    );
}

/// An answer over an hour nobody observed says so beside its rows, and a
/// recorded gap is shown with its reason.
#[devkit::test]
fn coverage_follows_the_footer() {
    let result = json!({
        "rows": [], "columns": [], "total": 0, "page": {"cursor": null},
        "coverage": {
            "from": "2026-09-14T08:00:00Z", "to": "2026-09-14T12:00:00Z",
            "through": 9, "lower_bound": true,
            "sources": [
                {"source": "terminal.atuin", "hours": 4, "captured_hours": 1, "gap_hours": 2,
                 "complete_hours": 0, "unknown_hours": 1, "complete_fraction": 0.0,
                 "gaps": [{"from": "2026-09-14T09:30:00Z", "to": null, "reason": "restarted"}]},
                {"source": "shell.history", "hours": 4, "captured_hours": 0, "gap_hours": 0,
                 "complete_hours": 0, "unknown_hours": 4, "complete_fraction": 0.0, "gaps": []}
            ]
        }
    });
    let rendered = answer(&result, &Local::new(Some("UTC")), None);
    assert_eq!(
        rendered.lines().skip(1).collect::<Vec<_>>(),
        [
            "coverage terminal.atuin: 1 of 4 UTC hours captured, 2 gap, 0 complete, 1 unknown; gap 2026-09-14T09:30:00Z..unknown restarted",
            "coverage unknown: shell.history",
            "counts over this span are lower bounds: not every source is known complete",
        ]
    );
}
