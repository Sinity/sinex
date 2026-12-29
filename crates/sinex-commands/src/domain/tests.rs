use crate::declarations;
use command_surface::{Access, Deadline, RunnableRequest};
use serde_json::json;

fn cli(words: &[&str]) -> RunnableRequest {
    declarations()
        .parse_cli(
            &words
                .iter()
                .map(|word| (*word).to_owned())
                .collect::<Vec<_>>(),
            "sample",
        )
        .unwrap()
        .request
}

#[test]
fn command_words_bind_in_declaration_order_and_preserve_commas() {
    let request = cli(&[
        "forecast-issue",
        "the result",
        "0.75",
        "release",
        "30d",
        "2h",
        "--information",
        "one,two",
        "--information",
        "three",
    ]);
    assert_eq!(request.operation, "forecast_issue");
    assert_eq!(
        request.arguments,
        json!({
            "target":"the result","probability":0.75,"criteria":"release","horizon":"30d",
            "cutoff":"2h","information":["one,two","three"]
        })
    );
    assert_eq!(
        cli(&["analysis-why", "shell.commands", "2026-09-14"]).arguments,
        json!({"metric":"shell.commands","day":"2026-09-14"})
    );
    assert_eq!(
        cli(&["stage", "/data/a,b", "--follow", "/data/c"]).arguments,
        json!({"path":["/data/a,b","/data/c"],"follow":true})
    );
}

#[test]
fn curation_and_paging_use_the_same_envelope_on_cli_and_mcp() {
    let act = json!({"act":"note", "target":{"item":"film"}, "text":"a,b"});
    let request = cli(&[
        "library-curate",
        "--writes",
        &act.to_string(),
        "--request-id",
        "retry",
    ]);
    assert_eq!(request.arguments, json!({"writes":[act]}));
    assert_eq!(request.request_id, "retry");
    assert_eq!(
        declarations()
            .parse_mcp_call(
                "sinex_write",
                json!({
                    "operation":"library_curate","arguments":{"writes":[act]},"request_id":"retry"
                })
            )
            .unwrap(),
        request
    );
    let request = cli(&["watch", "list", "--cursor", "second", "--page-size", "5"]);
    assert_eq!(request.cursor.as_deref(), Some("second"));
    assert_eq!(request.arguments, json!({"action":"list","page_size":5}));
    assert_eq!(
        declarations()
            .parse_mcp_call(
                "sinex_write",
                json!({
                    "operation":"watch","arguments":{"action":"list","page_size":5},
                    "cursor":"second","request_id":"sample"
                })
            )
            .unwrap(),
        request
    );
}

#[test]
fn decisions_require_write_access_and_operator_commands_stay_out_of_tools() {
    for command in ["same", "distinct", "withdraw-decision"] {
        let request = cli(&[command, "a", "b"]);
        assert_eq!(declarations().request_access(&request), Some(Access::Write));
        let call = json!({"operation":request.operation,"arguments":{"a":"a","b":"b"}});
        assert!(
            declarations()
                .parse_mcp_call("sinex_read", call.clone())
                .is_err()
        );
        assert!(declarations().parse_mcp_call("sinex_write", call).is_ok());
    }
    let request = cli(&["tombstone", "--dry-run", "--material", "m"]);
    assert_eq!(
        declarations().request_access(&request),
        Some(Access::Permanent)
    );
    assert_eq!(request.arguments, json!({"dry_run":true,"material":["m"]}));
    for operation in ["tombstone", "unlock", "replay", "library_open"] {
        let call = json!({"operation":operation,"arguments":{}});
        assert!(declarations().parse_mcp_call("sinex_act", call).is_err());
    }
}

#[test]
fn operation_deadline_distinguishes_omission_null_and_milliseconds() {
    let mut call = json!({"operation":"forecast_report","arguments":{}});
    let parse = |call| declarations().parse_mcp_call("sinex_read", call);
    assert_eq!(parse(call.clone()).unwrap().deadline, Deadline::Default);
    for (wire, expected) in [
        (json!(null), Deadline::None),
        (json!(0), Deadline::Milliseconds(0)),
        (json!(u64::MAX), Deadline::Milliseconds(u64::MAX)),
    ] {
        call["deadline"] = wire;
        assert_eq!(parse(call.clone()).unwrap().deadline, expected);
    }
    for invalid in [json!(-1), json!(1.5), json!("none"), json!(true)] {
        call["deadline"] = invalid;
        assert!(parse(call.clone()).is_err());
    }
}

#[test]
fn only_independent_curation_assignments_can_take_a_fresh_identity() {
    let a = json!({"act":"set","target":{"item":"a"},"property":"colour","value":"red"});
    let b = json!({"act":"set","target":{"item":"b"},"property":"colour","value":"blue"});
    assert!(super::sets_state(&json!({"writes":[a,b]})));
    for conflict in [
        json!({"act":"set","target":{"item":"a","part":null},"property":" colour ","value":"black"}),
        json!({"act":"tag","target":{"item":"b"},"tag":"x","expects":"root@rev"}),
        json!({"act":"note","target":{"item":"b"},"text":"more"}),
    ] {
        assert!(!super::sets_state(&json!({"writes":[a,conflict]})));
    }
    assert!(!super::sets_state(&json!({"writes":[
        {"act":"tag","target":{"item":"a"},"tag":"blue"},
        {"act":"untag","target":{"item":"a"},"tag":"blue"}
    ]})));
}
