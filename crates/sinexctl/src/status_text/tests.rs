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
        "source_states": {"capturing": 3, "excluded": 1},
        "commit_seq": 42, "schema_version": 7, "writer": true, "failures_24h": 0,
        "producer_versions": [{"name": "synthetic.keyed", "state": "pending_history_switch"}],
    });
    let text = render(&status);
    assert_eq!(
        text,
        "verdict: unknown: 1 of 2 consumers have unmeasured progress: derivation synthetic.keyed\n\
         consumers:\n  search index: catching_up, 300 behind, 1.0/s, about 300s to catch up, last advanced 2026-01-01T00:00:00Z\n\
         \x20 derivation synthetic.keyed: unknown\n\
         sources: 3 capturing, 1 excluded\n\
         commit 42, schema 7, writer running, 0 failures in 24h\n\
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
