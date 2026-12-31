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
    let text = render(&status);
    assert_eq!(
        text,
        "verdict: unknown: 1 of 2 consumers have unmeasured progress: derivation synthetic.keyed\n\
         consumers:\n  search index: catching_up, 300 behind, reducing 1.0/s, about 300s to catch up, last advanced 2026-01-01T00:00:00Z\n\
         \x20 derivation synthetic.keyed: unknown\n\
         sources: 2 stalled, 3 capturing, 1 excluded\n\
         commit position 42, schema 7, writer running, 0 failures in 24h\n\
         derivations awaiting a version switch: synthetic.keyed\n\
         (--json prints the complete report)\n"
    );
}

#[test]
fn unreachable_daemon_keeps_the_local_capture_backlog() {
    let status = json!({
        "daemon": {"unavailable": "synthetic stall"},
        "local_capture": {"spools": [{"unpublished": {"frames": 2}}, {"unpublished": {"frames": 3}}]},
    });
    assert_eq!(
        render(&status),
        "daemon: unavailable: synthetic stall\nlocal capture: 5 frames not yet published\n(--json prints the complete report)\n"
    );
}

#[test]
fn a_late_answer_is_a_timeout_not_an_unavailable_daemon() {
    let status = json!({"daemon": {"timed_out": "deadline passed during status reads (6 of 7 parts read; waiting for sources) for status after 6 rows scanned"}});
    assert_eq!(
        render(&status),
        "status: timed out: deadline passed during status reads (6 of 7 parts read; waiting for sources) for status after 6 rows scanned\n(--json prints the complete report)\n"
    );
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
    assert_eq!(
        render(&status),
        "verdict: healthy\n\
         reasons:\n  ingress: 2 frames refused in 24h from synthetic\n\
         consumers:\n  search index: keeping_up, 40 behind, growing 0.5/s\n\
         \x20 derivation synthetic.keyed: off, holding 6 keys\n\
         derivations turned off: synthetic.keyed\n\
         newest telemetry sample 42s old\n\
         (--json prints the complete report)\n"
    );
}

#[test]
fn storage_names_shared_paths_and_unmeasured_estimates() {
    let output = render(&json!({"storage":{"filesystems":[
        {"components":["broker","store"],"available_bytes":8640,"lowest_available_bytes":4096,"seconds_left":259200,"net_growth_bytes":1440,"window_seconds":43200},
        {"components":["database"],"reason":"permission denied"}
    ]}}));
    assert_eq!(output.matches("8640 bytes available").count(), 1);
    assert!(output.contains("window low 4096 bytes, net growth 1440 bytes in 12.0 h"));
    assert!(output.contains("broker, store") && output.contains("3.00 days to full"));
    assert!(
        output.contains("database") && output.contains("time to full unknown (permission denied)")
    );
}
