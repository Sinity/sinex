//! Staging policy and durable public requests through the daemon socket.
use crate::support::daemon::{AGENT, Daemon, OPERATOR, READ};
use serde_json::json;

#[devkit::test]
async fn a_stage_of_nothing_readable_is_refused() {
    let mut w = Daemon::new(&[]);
    w.start().await;
    for (body, reason) in [
        (json!({"path": ["/synthetic/absent"]}), "no such file"),
        (json!({"path": ["relative"]}), "absolute"),
        (
            json!({"path": ["/a", "/b"], "parser": ["x", "y", "z"]}),
            "3 parsers for 2 paths",
        ),
    ] {
        let (_, answer) = w.reply(OPERATOR, "stage", body);
        assert_eq!(answer["outcome"], "error", "{answer}");
        assert!(
            answer["error"]["message"]
                .as_str()
                .unwrap()
                .contains(reason),
            "{answer}"
        );
    }
    let (_, missing) = w.reply(
        READ,
        "stage_show",
        json!({"operation": uuid::Uuid::now_v7()}),
    );
    assert_eq!(missing["outcome"], "error");
}

/// An agent stages only under the declared source locations and the
/// operator's staging roots; the operator stages any path the daemon reads.
#[devkit::test]
async fn an_agent_stages_only_under_the_allowed_roots() {
    let mut w = Daemon::new(&[]);
    let root = w.root();
    let home = root.join("home");
    let secret = home.join(".ssh/id_synthetic");
    std::fs::create_dir_all(secret.parent().unwrap()).unwrap();
    std::fs::write(&secret, b"synthetic key material").unwrap();
    let allowed = root.join("exports");
    std::fs::create_dir(&allowed).unwrap();
    let export = allowed.join("unknown.bin");
    std::fs::write(&export, b"synthetic export bytes").unwrap();

    w.config["discovery"]["home"] = json!(home);
    w.config["staging_roots"] = json!([allowed]);
    w.start().await;

    for refused in [secret.clone(), home.join(".ssh")] {
        let (_, answer) = w.reply(AGENT, "stage", json!({"path": [refused], "follow": true}));
        assert_eq!(answer["outcome"], "error", "{answer}");
        let reason = answer["error"]["message"].as_str().unwrap();
        assert!(reason.contains("needs the operator"), "{reason}");
        assert!(reason.contains(&allowed.display().to_string()), "{reason}");
    }
    let (_, answer) = w.reply(AGENT, "stage", json!({"path": [export], "follow": true}));
    assert_eq!(answer["outcome"], "ok", "{answer}");
    let (_, answer) = w.reply(OPERATOR, "stage", json!({"path": [secret], "follow": true}));
    assert_eq!(answer["outcome"], "ok", "{answer}");
    assert_eq!(
        answer["value"]["inventory"]["files"][0]["reading"]["as"],
        "unparsed"
    );
}

#[devkit::test]
async fn library_add_outside_declared_roots_refused() {
    let mut w = Daemon::new(&[]);
    let root = w.root();
    let allowed = root.join("allowed");
    let outside = root.join("outside");
    std::fs::create_dir(&allowed).unwrap();
    std::fs::create_dir(&outside).unwrap();
    w.config["staging_roots"] = json!([allowed]);
    w.start().await;
    for operation in ["library_add", "library_import"] {
        let (_, refused) = w.reply(AGENT, operation, json!({"path": outside}));
        assert_eq!(refused["outcome"], "error", "{refused}");
        assert!(
            refused["error"]["message"]
                .as_str()
                .unwrap()
                .contains("outside the places an agent may stage from"),
            "{refused}"
        );
        for (token, path) in [(AGENT, &allowed), (OPERATOR, &outside)] {
            let (_, accepted) = w.reply(token, operation, json!({"path": path}));
            assert_eq!(accepted["outcome"], "ok", "{accepted}");
        }
    }
}

#[devkit::test]
async fn retry_keeps_accepted_mutable_unit_population() {
    let mut w = Daemon::new(&[]);
    w.start().await;
    let first_write = json!({"operation":"rows","request_id":"metadata-first","arguments":{"selection":"events","steps":[{"verb":"save","name":"first"}]},"deadline":null});
    let first = w.line(OPERATOR, first_write);
    assert_eq!(first["outcome"], "ok", "{first}");
    let request = json!({"operation":"rows","request_id":"metadata-selection","arguments":{"selection":"operations where actor = operator","page_size":1,"steps":[{"verb":"read"},{"verb":"save","name":"operations"}]},"deadline":null});
    let first = w.line(OPERATOR, request.clone());
    assert_eq!(first["outcome"], "ok", "{first}");
    let another = w.line(OPERATOR, json!({"operation":"rows","request_id":"metadata-later","arguments":{"selection":"events","steps":[{"verb":"save","name":"later"}]},"deadline":null}));
    assert_eq!(another["outcome"], "ok", "{another}");
    let retry = w.line(OPERATOR, request);
    let next = first["next"][0]["request"].clone();
    assert!(next["arguments"]["accepted"].is_string(), "{first}");
    assert!(
        next["arguments"]["steps"]
            .as_array()
            .unwrap()
            .iter()
            .all(|step| step["verb"] == "read")
    );
    let continued = w.line(OPERATOR, next);
    assert_eq!(continued["outcome"], "ok", "{continued}");
    assert_eq!(
        continued["value"]["population"]["total"],
        first["value"]["population"]["total"]
    );
    assert_ne!(
        continued["value"]["population"]["rows"],
        first["value"]["population"]["rows"]
    );
    assert!(
        continued["next"]
            .as_array()
            .is_none_or(|next| next.is_empty())
    );
    assert_eq!(
        retry["value"]["population"]["rows"], first["value"]["population"]["rows"],
        "a later matching operation must not retarget the accepted page: {retry}"
    );
    assert_eq!(
        retry["value"]["population"]["total"],
        first["value"]["population"]["total"]
    );
    assert_eq!(retry["value"]["steps"][1], first["value"]["steps"][1]);
}
