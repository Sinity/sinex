use super::*;

#[devkit::test]
fn ledger_counts_plans_and_waits_without_releasing_literals() {
    let log = b"123 LOG:  duration: 62.5 ms  plan:\n  \"Query Text\": \"SELECT 'private'\",\n  \"Node Type\": \"Index Scan\",\n345 LOG:  process 345 still waiting for ShareLock after 50.1 ms\n345 LOG:  process 345 acquired ShareLock after 70 ms\n";
    assert_eq!(
        log_summary(&log[..]).unwrap(),
        json!({"plans":1,"nodes":{"Index Scan":1},"lock_waits_over_50ms":1})
    );
}

#[devkit::test]
fn deployed_reads_require_the_upgraded_writer_and_real_metrics() {
    let status = json!({"schema_version":42,"writer":true});
    validate_read("status", &status, 42).unwrap();
    assert!(validate_read("status", &status, 43).is_err());
    assert!(validate_read("status", &json!({"schema_version":42,"writer":false}), 42).is_err());
    assert!(validate_read("status", &json!({"daemon":{"timed_out":"busy"}}), 42).is_err());
    assert!(
        validate_read(
            "analysis-catalog",
            &json!({"outcome":"ok","value":{"metrics":[]}}),
            42
        )
        .is_err()
    );
    validate_read(
        "analysis-catalog",
        &json!({"outcome":"ok","value":{"metrics":[{"id":"sample"}]}}),
        42,
    )
    .unwrap();
}

#[devkit::test]
fn only_a_server_refusal_can_require_a_client_restart() {
    let failure = |code: &str, message: &str| {
        json!({"daemon":{"error":{
            "kind":"not_running", "code":code, "message":message
        }}})
    };
    let refusal = "this client (build old) speaks another protocol than the daemon (build new); start the client again from the installed build";
    assert!(protocol_refusal(&failure(
        "daemon_protocol_mismatch",
        refusal
    )));
    assert!(!protocol_refusal(&failure("daemon_unreachable", refusal)));
    assert!(!protocol_refusal(&failure(
        "daemon_protocol_mismatch",
        "the daemon answered status in a shape this build does not read"
    )));
}
