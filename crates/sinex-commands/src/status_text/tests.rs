use super::render;
use serde_json::json;

#[test]
fn summary_names_the_verdict_unmeasured_consumers_and_counts() {
    let status = json!({
        "verdict": {"state": "unknown", "reason": "1 of 2 consumers have unmeasured progress: derivation synthetic.keyed"},
        "reasons": ["1 of 2 consumers have unmeasured progress: derivation synthetic.keyed"],
        "consumers": [
            {"name": "search index", "state": "catching_up", "behind": 300, "rate": 1.0,
             "estimate_seconds": 300.0, "last_advanced": "2026-01-01T00:00:00Z"},
            {"name": "derivation synthetic.keyed", "state": "unknown", "behind": null}
        ],
        "source_states": {"capturing": 3, "excluded": 1, "stalled": 2},
        "commit_seq": 42, "schema_version": 7, "writer": true, "failures_24h": 0,
        "producer_versions": [{"name": "synthetic.keyed", "state": "pending_history_switch"}],
    });
    let text = render(&status, false, 80);
    assert!(text.starts_with("verdict: unknown\n"));
    assert_eq!(text.matches("unmeasured progress").count(), 1);
    assert!(text.contains("sources: 2 stalled, 3 capturing, 1 excluded"));
    assert!(text.contains("commit position 42, schema 7, writer running, 0 failures in 24h"));
    assert!(text.contains("search index: 300 behind"));
    assert!(text.contains("derivations awaiting a version switch: synthetic.keyed"));
    let details = render(&status, true, 120);
    assert!(
        details.contains(
            "search index: catching_up, 300 behind, reducing 1.0/s, about 300s to catch up"
        )
    );
    assert!(
        details
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains("last advanced 2026-01-01T00:00:00Z")
    );
    assert!(details.contains("derivation synthetic.keyed: unknown"));
}

#[test]
fn unreachable_daemon_keeps_the_local_capture_backlog() {
    let status = json!({
        "daemon": {"unavailable": "synthetic stall"},
        "local_capture": {"spools": [{"unpublished": {"frames": 2}}, {"unpublished": {"frames": 3}}]},
    });
    let text = render(&status, false, 80);
    assert!(text.contains("daemon: unavailable\n  synthetic stall"));
    assert!(text.contains("local capture: 5 frames not yet published"));
}

#[test]
fn a_late_answer_is_a_timeout_not_an_unavailable_daemon() {
    let status = json!({"daemon": {"timed_out": "deadline passed during status reads (6 of 7 parts read; waiting for sources) for status after 6 rows scanned"}});
    let text = render(&status, false, 80);
    assert!(text.starts_with("status: timed out"));
    assert!(text.contains("6 of 7 parts read"));
    assert!(text.contains("after 6 rows scanned"));
    assert!(text.contains("--deadline"));
    assert!(!text.contains("unavailable"));
}

#[test]
fn summary_lists_problems_beside_a_healthy_verdict_and_turned_off_derivations() {
    let status = json!({
        "verdict": {"state": "healthy"},
        "reasons": ["ingress: 2 frames refused in 24h from synthetic"],
        "consumers": [
            {"name": "search index", "state": "keeping_up", "behind": 40, "rate": -0.5},
            {"name": "derivation synthetic.keyed", "state": "off", "held_keys": 6}
        ],
        "producer_versions": [{"name": "synthetic.keyed", "state": "turned_off"}],
        "telemetry": {"newest_sample_age_seconds": 42.4},
    });
    let text = render(&status, false, 80);
    assert!(text.starts_with("verdict: healthy"));
    assert!(text.contains("ingress: 2 frames refused in 24h from synthetic"));
    assert!(text.contains("derivations turned off: 1"));
    assert!(text.contains("newest telemetry sample 42s old"));
    let details = render(&status, true, 120);
    assert!(details.contains("search index: keeping_up, 40 behind, growing 0.5/s"));
    assert!(details.contains("derivation synthetic.keyed: off, holding 6 keys"));
    assert!(details.contains("derivations turned off: synthetic.keyed"));
}

#[test]
fn storage_names_shared_paths_and_unmeasured_estimates() {
    let output = render(
        &json!({"storage":{"filesystems":[
            {"components":["broker","store"],"available_bytes":8640,"lowest_available_bytes":4096,"seconds_left":259200,"net_growth_bytes":1440,"window_seconds":43200},
            {"components":["database"],"reason":"permission denied"}
        ]}}),
        true,
        120,
    );
    assert_eq!(output.matches("8.4 KiB available").count(), 1);
    assert!(
        output
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains("history low 4.0 KiB, net growth 1.4 KiB in 12.0 h")
    );
    assert!(output.contains("broker, store") && output.contains("3.00 days to full"));
    assert!(
        output.contains("database") && output.contains("time to full unknown (permission denied)")
    );
}

#[test]
fn status_keeps_the_error_after_a_long_location_and_bounds_inventory() {
    use unicode_width::UnicodeWidthStr;
    let reason = format!("source: /{}/record: access denied", "資料".repeat(300));
    let versions = (0..60)
        .map(|i| json!({"state":"turned_off","name":format!("synthetic.reader.{i}")}))
        .collect::<Vec<_>>();
    let status = json!({
        "verdict":{"state":"degraded","reason":reason},
        "reasons":[reason,"source unavailable","source unavailable","disk warning","publisher stalled","waiting for history","derivation refused","seventh reason"],
        "source_states":{"capturing":60},
        "sources":[{"binding":"synthetic.good","state":"capturing","last_event":"2026-01-01T00:00:00Z"}],
        "producer_versions":versions,
        "read_failures":[{"binding":"source","error":"access denied"}],
        "consumers":[{"name":"small","behind":1},{"name":"medium","behind":10},{"name":"large","behind":99,"behind_at_least":true},{"name":"next","behind":2}]
    });
    for width in [80, 120] {
        let summary = render(&status, false, width);
        assert!(
            summary.lines().all(|line| line.width() <= width),
            "{summary}"
        );
        assert_eq!(
            summary
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .matches("access denied")
                .count(),
            1,
            "{summary}"
        );
        assert_eq!(summary.matches("source unavailable").count(), 1);
        assert!(summary.contains("1 more reason"));
        assert_eq!(summary.matches("--details").count(), 1);
        assert!(summary.contains("derivation refused"));
        assert!(!summary.contains("seventh reason"));
        assert!(summary.contains("derivations turned off: 60"));
        assert!(!summary.contains("synthetic.reader.") && !summary.contains("synthetic.good"));
        assert!(summary.contains("large: at least 99 behind") && !summary.contains("small:"));
        assert!(summary.contains("read_failures"));
        assert!(!summary.contains("read permissions"));
        let details = render(&status, true, width);
        assert!(details.contains("publisher stalled"));
        assert!(details.contains("seventh reason"));
        assert!(!details.contains("--details"));
        assert_eq!(details.matches("資").count(), 300);
        assert!(details.contains("synthetic.good"));
        assert!(
            details
                .split_whitespace()
                .collect::<String>()
                .contains("synthetic.reader.59")
        );
    }
}
