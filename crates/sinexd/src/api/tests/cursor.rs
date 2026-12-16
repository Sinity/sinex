use super::*;

async fn first(w: &World, token: &str, selection: &str) -> Value {
    let (_, page) = query(w, token, selection, Some(1), None).await;
    assert_eq!(page["outcome"], "ok", "{page}");
    assert!(cursor(&page).is_some(), "{page}");
    page
}

fn cursor(page: &Value) -> Option<&str> {
    page["value"]["population"]["page"]["cursor"].as_str()
}

#[devkit::test]
async fn a_public_cursor_cannot_skip_rows_in_a_different_question(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["alpha", "beta", "gamma"], 0).await;
    let page = first(&w, READ, "events | sort by when").await;
    let (_, next) = query(&w, READ, "events where beta", Some(1), cursor(&page)).await;
    assert_eq!(
        next["outcome"], "error",
        "a different one-row answer was silently skipped: {next}"
    );
    assert!(
        next["error"]["message"]
            .as_str()
            .unwrap()
            .contains("cursor")
    );
}

#[devkit::test]
async fn a_public_cursor_does_not_transfer_the_operators_guarded_visibility(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    let (_, set) = call_unbounded(
        &w,
        Some(AGENT),
        json!({"method":"privacy-class", "source":"terminal.atuin", "class":"guarded"}),
    )
    .await;
    assert_eq!(set["outcome"], "ok");
    admit(&w, &["guarded alpha", "guarded beta"], 0).await;
    let page = first(&w, OPERATOR, "events | sort by when").await;
    let (_, next) = query(&w, READ, "events | sort by when", Some(1), cursor(&page)).await;
    assert_eq!(next["outcome"], "error", "{next}");
    assert!(!next.to_string().contains("guarded beta"));
    let (_, fresh) = query(&w, READ, "events | sort by when", None, None).await;
    assert_eq!(fresh["outcome"], "ok");
    assert!(
        !fresh["value"]["population"]["rows"]
            .to_string()
            .contains("guarded beta")
    );
}

#[devkit::test]
async fn public_continuation_refuses_permanent_removal_instead_of_skipping_the_next_row(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::event_types::CommandFused;
    let w = world(db).await;
    let parents: Vec<_> = ["alpha", "beta", "gamma"]
        .iter()
        .enumerate()
        .map(|(i, text)| command(text, i as i64))
        .collect();
    let removed_id = parents[0].id;
    let derived: Vec<_> = parents
        .iter()
        .map(|parent| {
            Event::build(
                &CommandFused {
                    record: format!("command.executed:{}", parent.id),
                    command: "synthetic derived command".into(),
                    host: "synthetic".into(),
                    started_at: Timestamp::from_unix_secs(1_789_372_800).unwrap(),
                    cwd: None,
                    session: None,
                    duration_ns: None,
                    exit_code: None,
                    execution: None,
                    members: vec![sinex_model::event_types::fused::Member {
                        record: format!("fixture:{}", "terminal.atuin"),
                        source: "terminal.atuin".into(),
                        event_type: "command.executed".into(),
                        joined: sinex_model::event_types::fused::Joined::Lead,
                    }],
                    basis: sinex_model::event_types::fused::Basis::Rule,
                    ambiguous: 1,
                    competitors: vec![],
                    rule_version: 1,
                },
                "derive.cursor-test",
                Origin::Derived {
                    parents: vec![parent.id],
                },
                ReadingOrder(1),
                *blake3::hash(parent.id.to_string().as_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap()
        })
        .collect();
    admit_events(&w, parents).await;
    admit_events(&w, derived).await;
    let page = first(&w, READ, "commands | sort by when").await;
    for method in ["archive", "tombstone"] {
        let (_, removed) = if method == "archive" {
            surface::rows_as(
                &w,
                OPERATOR,
                surface::lifecycle_request(removed_id.to_string(), method),
            )
            .await
        } else {
            call_unbounded(
                &w,
                Some(OPERATOR),
                json!({"method":method, "target":removed_id.to_string()}),
            )
            .await
        };
        assert_eq!(removed["outcome"], "ok", "{removed}");
    }
    let (_, next) = query(&w, READ, "commands | sort by when", Some(1), cursor(&page)).await;
    assert_eq!(
        next["outcome"], "error",
        "a permanent removal silently changed page positions: {next}"
    );
    assert!(
        next["error"]["message"]
            .as_str()
            .unwrap()
            .contains("result changed")
    );
}

async fn start_runs(w: &World) -> RunId {
    let mut started = Vec::new();
    for name in ["cursor-a", "cursor-b", "cursor-c"] {
        started.push(
            sinex_store::runs::start(
                &mut w.reads.acquire().await.unwrap(),
                &sinex_store::runs::Manifest {
                    name,
                    kind: "source",
                    version: "1",
                    build: "synthetic",
                    emits: &[],
                },
                "synthetic",
            )
            .await
            .unwrap(),
        );
    }
    started[0]
}

#[devkit::test]
async fn mixed_request_can_continue_its_own_run_and_event_pages(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    let run = start_runs(&w).await;
    let commands = vec![command("alpha", 0), command("beta", 1), command("gamma", 2)];
    submit_for_run(&w, commands, Some(run)).await;
    let mut continuations = Vec::new();
    for (name, selection) in [
        ("recent_runs", "runs | fields id, status"),
        (
            "event_hosts",
            "events where source = terminal.atuin | fields id, host",
        ),
        (
            "event_runs",
            "events where source = terminal.atuin | join (runs) on run = id | fields id, match.status",
        ),
    ] {
        continuations.push((name, continue_saved_page(&w, name, selection).await));
    }
    // Ending one run changes both the retained row and the join, but leaves
    // the projected host and the seek order of every event untouched.
    sinex_store::runs::end(&mut w.reads.acquire().await.unwrap(), run)
        .await
        .unwrap();
    for (name, next) in continuations {
        let (_, reply) = surface::rows_as(&w, OPERATOR, next).await;
        if name == "event_hosts" {
            assert_eq!(reply["outcome"], "ok", "{name}: {reply}");
        } else {
            assert_eq!(reply["outcome"], "error", "{name}: {reply}");
            assert!(
                reply["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("result changed"),
                "{name}: {reply}"
            );
        }
    }
}

async fn continue_saved_page(w: &World, name: &str, selection: &str) -> serde_json::Value {
    let request = json!({
        "operation":"rows", "request_id":name, "deadline":null,
        "arguments":{
            "selection":selection, "page_size":1, "total":true,
            "steps":[{"verb":"read"},{"verb":"save","name":name}]
        }
    });
    let (_, first) = surface::rows_as(w, OPERATOR, request).await;
    assert_eq!(first["outcome"], "ok", "{first}");
    assert_eq!(
        first["value"]["steps"][1]["outcome"]["status"], "done",
        "{first}"
    );
    let next = first["next"][0]["request"].clone();
    assert!(next["arguments"]["accepted"].is_string(), "{first}");
    let (_, continued) = surface::rows_as(w, OPERATOR, next.clone()).await;
    assert_eq!(continued["outcome"], "ok", "{name}: {continued}");
    for page in [&first, &continued] {
        let row = &page["value"]["population"]["rows"][0];
        match name {
            "event_hosts" => assert_eq!(row["host"], "synthetic", "{row}"),
            "event_runs" => assert_eq!(row["match.status"], "running", "{row}"),
            _ => {}
        }
    }
    assert_eq!(
        continued["value"]["population"]["total"],
        first["value"]["population"]["total"]
    );
    assert_ne!(
        continued["value"]["population"]["rows"],
        first["value"]["population"]["rows"]
    );
    next
}

#[devkit::test]
async fn public_run_metadata_changes_invalidate_a_question_without_new_event_commits(
    db: devkit::pg::TestDatabase,
) {
    let w = world(db).await;
    start_runs(&w).await;
    let selection = "runs | sort by started | fields id,ended";
    let page = first(&w, READ, selection).await;
    let id = uuid::Uuid::parse_str(
        page["value"]["population"]["rows"][0]["id"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    sinex_store::runs::end(&mut w.reads.acquire().await.unwrap(), RunId(id))
        .await
        .unwrap();
    let (_, next) = query(&w, READ, selection, Some(1), cursor(&page)).await;
    assert_eq!(next["outcome"], "error", "{next}");
    assert!(
        next["error"]["message"]
            .as_str()
            .unwrap()
            .contains("result changed")
    );
}

#[devkit::test]
async fn public_cursor_refuses_obsolete_and_overflow_values(db: devkit::pg::TestDatabase) {
    let w = world(db).await;
    admit(&w, &["one", "two"], 0).await;
    let page = first(&w, READ, "events | sort by when").await;
    let raw = cursor(&page).unwrap();
    let mut tokens = vec!["1.1".to_owned(), "broken".to_owned()];
    for index in [0, raw.len() / 2, raw.len() - 1] {
        let mut bytes = raw.as_bytes().to_vec();
        bytes[index] = if bytes[index] == b'0' { b'1' } else { b'0' };
        tokens.push(String::from_utf8(bytes).unwrap());
    }
    for token in tokens {
        let (_, answer) = query(&w, READ, "events | sort by when", None, Some(&token)).await;
        assert_eq!(answer["outcome"], "error", "{answer}");
    }
    let (_, oversized) = query(&w, READ, "events", Some(u64::MAX), None).await;
    assert_eq!(oversized["outcome"], "error");
}
