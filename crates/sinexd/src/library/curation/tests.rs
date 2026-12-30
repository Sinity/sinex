//! Curation against a real database and the real writer: requests
//! are planned, stored as request material and admitted like every write.
use super::super::Stored;
use super::super::tests::{World, move_event, world};
use super::{STALE_PLAN, match_sidecars, plan_request};
use authored::{History, RootState};
use command_surface::FailureKind;
use proptest::strategy::{Strategy, ValueTree};
use serde_json::{Value, json};
use sinex_library::curation::{Snapshot, header};
use sinex_library::plan::{self, Caller, Outcome, Planned};
use sinex_library::shown;
use sinex_model::event_types::library::Act as LibraryAct;
use sinex_model::event_types::library::{
    Curation, CurationKind, LibraryRecord, Target, ValueOrigin,
};
use sinex_model::{Class, Timestamp};
use sqlx::Connection;

async fn item(w: &mut World, name: &str, text: &str) -> String {
    let path = w.root.join(name);
    std::fs::write(&path, text).unwrap();
    w.add(&path, false).await;
    w.item_at(&path).await
}

fn t(item: &str) -> Value {
    json!({ "item": item })
}

async fn view(w: &mut World, item: &str) -> Value {
    crate::library::item_view(&mut w.conn, item).await.unwrap()
}

fn tag_state(view: &Value, tag: &str) -> Option<String> {
    view["tags"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["tag"] == tag)
        .map(|t| t["state"].as_str().unwrap().to_owned())
}

/// The first record a request wrote, as `<root>@<rev>`.
fn written(answer: &Value, n: usize) -> String {
    answer["written"][n]["record"].as_str().unwrap().to_owned()
}

fn root(record: &str) -> String {
    record.split_once('@').unwrap().0.to_owned()
}

async fn entries(w: &mut World, collection: &str) -> Vec<Value> {
    crate::library::collection_view(&mut w.conn, Some(collection))
        .await
        .unwrap()["entries"]
        .as_array()
        .unwrap()
        .clone()
}

#[devkit::test]
async fn untag_uncollect_and_undo_keep_history_and_withdrawing_them_restores(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;

    w.curate(json!([{"act": "tag", "target": t(&a), "tag": "kept"}]))
        .await;
    let untag = w
        .curate(json!([{"act": "untag", "target": t(&a), "tag": "kept"}]))
        .await;
    let v = view(&mut w, &a).await;
    assert_eq!(tag_state(&v, "kept"), None, "the view excludes it");
    let withdrawn: Vec<&Value> = v["history"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["kind"] == "tag" && r["key"] == "kept")
        .collect();
    assert_eq!(withdrawn.len(), 1, "the record stays live as history");
    assert_eq!(withdrawn[0]["withdrawn"], true);
    w.curate(json!([{"act": "withdraw", "record": root(&written(&untag, 0))}]))
        .await;
    assert_eq!(
        tag_state(&view(&mut w, &a).await, "kept").as_deref(),
        Some("applies")
    );

    w.curate(json!([{"act": "collect", "target": t(&a), "collection": "c"}]))
        .await;
    let entry = entries(&mut w, "c").await[0]["entry"]
        .as_str()
        .unwrap()
        .to_owned();
    let uncollect = w
        .curate(json!([{"act": "uncollect", "entry": entry}]))
        .await;
    assert!(entries(&mut w, "c").await.is_empty());
    w.curate(json!([{"act": "withdraw", "record": root(&written(&uncollect, 0))}]))
        .await;
    assert_eq!(entries(&mut w, "c").await[0]["entry"], json!(entry));

    let note = w
        .curate(json!([{"act": "note", "target": t(&a), "text": "synthetic note"}]))
        .await;
    let undo = w
        .curate(json!([{"act": "undo", "request": note["request"]}]))
        .await;
    assert!(
        view(&mut w, &a).await["notes"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    w.curate(json!([{"act": "undo", "request": undo["request"]}]))
        .await;
    assert_eq!(view(&mut w, &a).await["notes"][0]["text"], "synthetic note");
}

#[devkit::test]
async fn undo_with_a_later_dependent_record_is_refused_and_changes_nothing(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let first = w
        .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "one"}]))
        .await;
    let second = w
        .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "two"}]))
        .await;
    assert_eq!(second["writes"][0]["revised"][0], json!(written(&first, 0)));
    let refused = w
        .curate_as(
            "operator",
            json!([{"act": "undo", "request": first["request"]}]),
        )
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains(&written(&second, 0)),
        "{refused}"
    );
    assert_eq!(
        view(&mut w, &a).await["properties"]["medium"]["value"],
        "two"
    );
    w.curate(json!([{"act": "undo", "request": second["request"]}]))
        .await;
    assert_eq!(
        view(&mut w, &a).await["properties"]["medium"]["value"],
        "one"
    );
}

#[devkit::test]
async fn two_replacements_from_one_revision_give_one_success_and_one_conflict(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let base = w
        .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "one"}]))
        .await;
    let seen = written(&base, 0);
    let won = w
        .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "two", "expects": seen}]))
        .await;
    let current = written(&won, 0);
    for late in [
        json!({"act": "set", "target": t(&a), "property": "medium", "value": "three", "expects": seen}),
        json!({"act": "set", "target": t(&a), "property": "medium", "value": null, "expects": seen}),
        json!({"act": "withdraw", "record": root(&seen), "expects": seen}),
    ] {
        let refused = w
            .curate_as("operator", json!([late.clone()]))
            .await
            .unwrap_err();
        assert!(refused.to_string().contains(&current), "{late}: {refused}");
    }
    assert_eq!(
        view(&mut w, &a).await["properties"]["medium"]["value"],
        "two"
    );
}

#[devkit::test]
async fn a_failed_part_of_a_request_leaves_none_of_its_records(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let first = w
        .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "one"}]))
        .await;
    let seen = written(&first, 0);
    w.curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "two"}]))
        .await;
    let before: i64 = count(&mut w.conn).await;
    for refused in [
        // Invalid: rating on an undefined scale.
        json!([
            {"act": "tag", "target": t(&a), "tag": "x"},
            {"act": "collect", "target": t(&a), "collection": "c"},
            {"act": "rate", "target": t(&a), "scale": "undefined", "value": 1},
        ]),
        // Refused by the planner: the third write's base is stale.
        json!([
            {"act": "tag", "target": t(&a), "tag": "x"},
            {"act": "collect", "target": t(&a), "collection": "c"},
            {"act": "set", "target": t(&a), "property": "medium", "value": "z", "expects": seen},
        ]),
    ] {
        assert!(w.curate_as("operator", refused).await.is_err());
        assert_eq!(count(&mut w.conn).await, before);
    }
    let v = view(&mut w, &a).await;
    assert_eq!(tag_state(&v, "x"), None);
    assert!(v["collections"].as_array().unwrap().is_empty());
}

async fn count(conn: &mut sqlx::PgConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type = 'library.curation'")
        .fetch_one(conn)
        .await
        .unwrap()
}

#[devkit::test]
async fn authorship_comes_from_the_caller_and_decides_precedence(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let set = |value: &str| json!([{"act": "set", "target": t(&a), "property": "medium", "value": value}]);
    let one = w.curate_as("agent:one", set("agent value")).await.unwrap();
    let two = w
        .curate_as("agent:two", set("other agent value"))
        .await
        .unwrap();
    // Check each value with its own supporting revision, including order.
    let conflict = json!({
        "state":"conflict", "level":"agent", "values":[
            ["agent value", [{"record":written(&one, 0), "level":"agent", "author":"agent:one", "cites":null}]],
            ["other agent value", [{"record":written(&two, 0), "level":"agent", "author":"agent:two", "cites":null}]]
        ]
    });
    assert_eq!(view(&mut w, &a).await["properties"]["medium"], conflict);
    // The operator's value ranks above every agent's.
    let operator = w.curate(set("operator value")).await;
    let v = view(&mut w, &a).await;
    assert_eq!(v["properties"]["medium"]["value"], "operator value");
    assert_eq!(v["properties"]["medium"]["level"], "operator");
    // Each record carries the author the daemon computed, never a field of
    // the request.
    for record in v["history"].as_array().unwrap() {
        assert!(
            ["operator", "agent:one", "agent:two"].contains(&record["author"].as_str().unwrap()),
            "{record}"
        );
    }
    assert!(
        serde_json::from_value::<Vec<sinex_model::event_types::library::Act>>(json!([
            {"act": "set", "target": t(&a), "property": "medium", "value": "x", "author": "operator"}
        ]))
        .is_err(),
        "no request names an author"
    );
    // Withdrawing the operator's value shows the agents' conflict again.
    w.curate(json!([{"act": "withdraw", "record": root(&written(&operator, 0))}]))
        .await;
    assert_eq!(view(&mut w, &a).await["properties"]["medium"], conflict);
}

#[devkit::test]
async fn entries_pin_their_revision_and_removal_addresses_one_entry(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "first bytes").await;
    let b = item(&mut w, "b.txt", "b").await;
    w.curate(json!([
        {"act": "collect", "target": t(&a), "collection": "c"},
        {"act": "collect", "target": t(&b), "collection": "c"},
        {"act": "collect", "target": t(&a), "collection": "c"},
    ]))
    .await;
    let listed = entries(&mut w, "c").await;
    let items: Vec<&str> = listed.iter().map(|e| e["item"].as_str().unwrap()).collect();
    assert_eq!(items, [a.as_str(), b.as_str(), a.as_str()]);
    let pinned = listed[0]["revision"].clone();
    w.curate(json!([{"act": "uncollect", "entry": listed[2]["entry"]}]))
        .await;
    let left = entries(&mut w, "c").await;
    assert_eq!(left.len(), 2);
    assert_eq!(left[0]["entry"], listed[0]["entry"], "the first A remains");
    // Editing A gives it a new revision; the entry still opens the old one.
    std::fs::write(w.root.join("a.txt"), "second bytes").unwrap();
    w.add(&w.root.join("a.txt"), false).await;
    assert_ne!(view(&mut w, &a).await["revision"], pinned);
    assert_eq!(entries(&mut w, "c").await[0]["revision"], pinned);
    // Moving an entry is a revision of that entry only.
    let moved = w
        .curate(json!([{"act": "move", "entry": left[0]["entry"], "after": left[1]["entry"]}]))
        .await;
    assert_eq!(moved["writes"][0]["revised"].as_array().unwrap().len(), 1);
    let order: Vec<Value> = entries(&mut w, "c")
        .await
        .iter()
        .map(|e| e["entry"].clone())
        .collect();
    assert_eq!(order, [left[1]["entry"].clone(), left[0]["entry"].clone()]);
}

#[devkit::test]
async fn repeated_current_targets_use_one_cut_and_refuse_a_changed_item(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "first bytes").await;
    let b = item(&mut w, "b.txt", "unrelated bytes").await;
    let revision = |bytes| format!("blake3:{}", blake3::hash(bytes));
    let old = revision(b"first bytes");
    let new = revision(b"second bytes");
    let acts: Vec<_> = serde_json::from_value(json!([
        {"act": "collect", "target": t(&a), "collection": "c"},
        {"act": "collect", "target": t(&a), "collection": "c"},
    ]))
    .unwrap();
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    let at = Timestamp::now();
    let pins = |plan: &Planned| {
        plan.records
            .iter()
            .filter(|record| record.kind == CurationKind::Entry)
            .map(|record| record.target.as_ref().unwrap().revision.clone().unwrap())
            .collect::<Vec<_>>()
    };

    let mut reader = w.connect().await;
    let mut cut = reader.begin().await.unwrap();
    sinex_store::query::read_one_snapshot(&mut cut)
        .await
        .unwrap();
    let Outcome::Written(first) = plan::plan(
        &mut cut,
        plan::Request::new(None, &acts[..1]).unwrap(),
        &caller,
        at,
    )
    .await
    .unwrap() else {
        panic!("new request")
    };
    assert_eq!(pins(&first), std::slice::from_ref(&old));
    assert_eq!(item(&mut w, "a.txt", "second bytes").await, a);
    assert_eq!(view(&mut w, &a).await["revision"], new);
    let Outcome::Written(stale) = plan::plan(
        &mut cut,
        plan::Request::new(None, &acts).unwrap(),
        &caller,
        at,
    )
    .await
    .unwrap() else {
        panic!("new request")
    };
    assert_eq!(pins(&stale), [old.clone(), old.clone()]);
    cut.commit().await.unwrap();

    let request_id = "consistent-entries".to_owned();
    let Outcome::Written(fresh) =
        plan_request(&mut reader, Some(request_id.clone()), &acts, &caller, at)
            .await
            .unwrap()
    else {
        panic!("new request")
    };
    assert_eq!(pins(&fresh), [new.clone(), new.clone()]);
    assert_eq!(item(&mut w, "b.txt", "unrelated update").await, b);

    let before = count(&mut w.conn).await;
    let (library, conn) = w.library();
    let refusal = library
        .store_planned(&mut reader, stale)
        .await
        .unwrap_err()
        .failure();
    assert_eq!(refusal.kind, FailureKind::Conflict);
    assert_eq!(refusal.message, format!("{STALE_PLAN}; evaluate again"));
    assert_eq!(count(conn).await, before);

    let admitted = library.store_planned(&mut reader, fresh).await.unwrap();
    assert_eq!(count(&mut w.conn).await, before + 3);
    let listed = entries(&mut w, "c").await;
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0]["entry"], "consistent-entries.2");
    assert_eq!(listed[1]["entry"], "consistent-entries.3");
    for entry in &listed {
        assert_eq!(entry["item"], a);
        assert_eq!(entry["revision"], new);
    }
    assert_eq!(item(&mut w, "a.txt", "third bytes").await, a);
    assert_eq!(view(&mut w, &a).await["revision"], revision(b"third bytes"));
    let repeated = w.named(&request_id, &acts).await.unwrap();
    assert_eq!(repeated["repeat"], true);
    assert_eq!(repeated["written"], admitted["written"]);
    assert_eq!(count(&mut w.conn).await, before + 3);
    assert_eq!(entries(&mut w, "c").await, listed);

    w.curate(json!([
        {"act": "collect", "target": {"item": a, "revision": old}, "collection": "explicit"},
        {"act": "collect", "target": {"item": a, "revision": new}, "collection": "explicit"},
    ]))
    .await;
    let listed = entries(&mut w, "explicit").await;
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0]["revision"], old);
    assert_eq!(listed[1]["revision"], new);
}

#[devkit::test]
async fn punctuation_labels_are_written_and_shown_as_plain_tags(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    w.curate(json!([
        {"act": "tag", "target": t(&a), "tag": "-"},
        {"act": "tag", "target": t(&a), "tag": "!x"},
    ]))
    .await;
    let v = view(&mut w, &a).await;
    assert_eq!(tag_state(&v, "-").as_deref(), Some("applies"));
    assert_eq!(tag_state(&v, "!x").as_deref(), Some("applies"));
    // Tagging again writes nothing.
    let again = w
        .curate(json!([{"act": "tag", "target": t(&a), "tag": "-"}]))
        .await;
    assert!(again["written"].as_array().unwrap().is_empty());
    assert!(again["writes"][0]["already"].is_array());
}

#[devkit::test]
async fn a_retried_request_is_answered_without_writing_and_other_content_is_refused(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let writes: Vec<sinex_model::event_types::library::Act> =
        serde_json::from_value(json!([{"act": "note", "target": t(&a), "text": "once"}])).unwrap();
    let first = w.named("retry-1", &writes).await.unwrap();
    let before = count(&mut w.conn).await;
    let again = w.named("retry-1", &writes).await.unwrap();
    assert_eq!(again["repeat"], true);
    assert_eq!(again["written"], first["written"]);
    assert_eq!(count(&mut w.conn).await, before);
    let other: Vec<LibraryAct> =
        serde_json::from_value(json!([{"act": "note", "target": t(&a), "text": "twice"}])).unwrap();
    assert!(w.named("retry-1", &other).await.is_err());
}

/// Matching requests share the winner's immutable answer. A different
/// request ID can still race for a slot, as exercised below.
#[devkit::test]
async fn simultaneous_retries_return_one_receipt_and_one_source_run(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let writes = acts(json!([{"act":"note", "target":t(&a), "text":"once"}]));
    async fn runs(conn: &mut sqlx::PgConnection) -> i64 {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.runs WHERE name='library.request'")
            .fetch_one(conn)
            .await
            .unwrap()
    }
    let before = runs(&mut w.conn).await;
    let mut other = w.connect().await;
    let (library, conn) = w.library();
    let (left, right) = tokio::join!(
        library.curate(conn, Some("same".into()), &writes, "operator"),
        library.curate(&mut other, Some("same".into()), &writes, "operator"),
    );
    let (a, b) = (left.unwrap(), right.unwrap());
    let (first, retry) = if a["repeat"] == true { (b, a) } else { (a, b) };
    assert!(first.get("repeat").is_none());
    assert_eq!(retry["repeat"], true);
    assert_eq!(retry["states"], json!(["live"]));
    assert!(first["material"].is_string());
    for key in ["request", "material", "writes", "written"] {
        assert_eq!(retry[key], first[key], "{key}");
    }
    assert_eq!(runs(&mut w.conn).await, before + 1);
    assert_eq!(count(&mut w.conn).await, 1);
}

/// Records imported from an older store can predate durable receipts.
/// A matching digest alone does not identify their author.
#[devkit::test]
async fn a_request_without_a_receipt_still_belongs_to_its_author(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let writes = acts(json!([{"act":"note", "target":t(&a), "text":"original"}]));
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    let Outcome::Written(plan) = plan_request(
        &mut w.conn,
        Some("original".into()),
        &writes,
        &caller,
        Timestamp::now(),
    )
    .await
    .unwrap() else {
        panic!("new request")
    };
    let expected = plan::written(&plan.records);
    store_raw(&mut w, plan.records).await;
    let before = count(&mut w.conn).await;
    let again = w.named("original", &writes).await.unwrap();
    assert_eq!(again["repeat"], true);
    assert_eq!(again["written"], json!(expected));
    let (library, conn) = w.library();
    let refused = library
        .curate(conn, Some("original".into()), &writes, "agent")
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("already written"), "{refused}");
    assert_eq!(count(&mut w.conn).await, before);
}

#[devkit::test]
async fn a_plan_is_not_admitted_after_curation_changed_since_read_it(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let acts =
        serde_json::from_value::<Vec<_>>(json!([{"act": "tag", "target": t(&a), "tag": "x"}]))
            .unwrap();
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    let at = Timestamp::now();
    let Outcome::Written(stale) = plan_request(&mut w.conn, None, &acts, &caller, at)
        .await
        .unwrap()
    else {
        panic!("a new request")
    };
    // Another request commits a curation record after the plan read.
    w.curate(json!([{"act": "tag", "target": t(&a), "tag": "x"}]))
        .await;
    let (library, conn) = w.library();
    let refused = library.store_planned(conn, stale).await.unwrap_err();
    assert!(refused.to_string().contains(STALE_PLAN), "{refused}");
    let applied = view(&mut w, &a).await["tags"][0]["applied_by"]
        .as_array()
        .unwrap()
        .len();
    assert_eq!(applied, 1, "only the request that planned on current state");
}

/// Two requests planned against the same records and sent to the writer
/// together: the one admitted first commits; the other finds the slot taken
/// inside its own transaction and commits nothing.
#[devkit::test]
async fn requests_planned_against_the_same_records_commit_once(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    let mut plans = Vec::new();
    for value in ["left", "right"] {
        let acts = serde_json::from_value::<Vec<_>>(
            json!([{"act": "set", "target": t(&a), "property": "medium", "value": value}]),
        )
        .unwrap();
        let at = Timestamp::now();
        let Outcome::Written(planned) = plan_request(&mut w.conn, None, &acts, &caller, at)
            .await
            .unwrap()
        else {
            panic!("a new request")
        };
        plans.push(planned);
    }
    let mut other = w.connect().await;
    let (library, conn) = w.library();
    let (right, left) = (plans.pop().unwrap(), plans.pop().unwrap());
    let (first, second) = tokio::join!(
        library.store_planned(conn, left),
        library.store_planned(&mut other, right),
    );
    let refused = match (first, second) {
        (Ok(_), Err(refused)) | (Err(refused), Ok(_)) => refused,
        (first, second) => panic!("exactly one commits: {first:?} {second:?}"),
    };
    assert!(refused.to_string().contains(STALE_PLAN), "{refused}");
    let shown = view(&mut w, &a).await;
    assert_eq!(shown["history"].as_array().unwrap().len(), 1, "{shown}");
    assert_eq!(shown["properties"]["medium"]["state"], "value");
}

#[devkit::test]
async fn a_stale_base_or_withdrawal_expectation_is_refused_inside_admission(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let first = w
        .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "one"}]))
        .await;
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    // The statement's current revision when each stale request is planned.
    let mut current = written(&first, 0);
    for withdrawal in [false, true] {
        let acts = if withdrawal {
            json!([{"act": "withdraw", "record": root(&current), "expects": current}])
        } else {
            json!([{"act": "set", "target": t(&a), "property": "medium", "value": "late"}])
        };
        let acts = serde_json::from_value::<Vec<_>>(acts).unwrap();
        let at = Timestamp::now();
        let Outcome::Written(stale) = plan_request(&mut w.conn, None, &acts, &caller, at)
            .await
            .unwrap()
        else {
            panic!("a new request")
        };
        // Another request revises the record after the plan read it.
        let value = if withdrawal { "later" } else { "between" };
        let between = w
            .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": value}]))
            .await;
        current = written(&between, 0);
        let (library, conn) = w.library();
        let refused = library.store_planned(conn, stale).await.unwrap_err();
        assert!(refused.to_string().contains(STALE_PLAN), "{refused}");
    }
    assert_eq!(
        view(&mut w, &a).await["properties"]["medium"]["value"],
        "later"
    );
}

/// A record the operator archives and then tombstones after a plan read it
/// leaves no reading to compare, yet a revision of it or a withdrawal of it
/// planned before is refused, never committed against a deleted record.
#[devkit::test]
async fn a_plan_over_a_record_archived_and_tombstoned_since_is_refused(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    for withdrawal in [false, true] {
        let property = if withdrawal { "kept" } else { "medium" };
        let first = w
            .curate(json!([{"act": "set", "target": t(&a), "property": property, "value": "one"}]))
            .await;
        let current = written(&first, 0);
        let acts = if withdrawal {
            json!([{"act": "withdraw", "record": root(&current), "expects": current}])
        } else {
            json!([{"act": "set", "target": t(&a), "property": property, "value": "two"}])
        };
        let acts = serde_json::from_value::<Vec<_>>(acts).unwrap();
        let at = Timestamp::now();
        let Outcome::Written(planned) = plan_request(&mut w.conn, None, &acts, &caller, at)
            .await
            .unwrap()
        else {
            panic!("a new request")
        };
        let record: uuid::Uuid = sqlx::query_scalar(
            "SELECT id FROM core.events WHERE event_type = 'library.curation' AND payload->>'root' = $1",
        )
        .bind(root(&current))
        .fetch_one(&mut w.conn)
        .await
        .unwrap();
        for act in [
            sinex_model::lifecycle::Act::Archive,
            sinex_model::lifecycle::Act::Tombstone,
        ] {
            let scope = sinex_model::lifecycle::Scope::Events {
                events: vec![sinex_model::EventId(record)],
                query: None,
            };
            let answer =
                crate::lifecycle::run(&mut w.conn, &w.writer, act, "operator", scope, false)
                    .await
                    .unwrap();
            assert!(
                matches!(answer, crate::lifecycle::Answer::Done(_)),
                "{answer:?}"
            );
        }
        let (library, conn) = w.library();
        let refused = library.store_planned(conn, planned).await.unwrap_err();
        assert!(
            refused.to_string().contains(STALE_PLAN),
            "withdrawal {withdrawal}: {refused}"
        );
    }
}

#[devkit::test]
async fn expects_names_only_a_revision_of_the_callers_own_statement(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let operator = w
        .curate(json!([{"act": "set", "target": t(&a), "property": "medium", "value": "one"}]))
        .await;
    let tag = w
        .curate(json!([{"act": "tag", "target": t(&a), "tag": "x"}]))
        .await;
    for (author, expects) in [
        ("agent", written(&operator, 0)),
        ("operator", written(&tag, 0)),
    ] {
        let refused = w
            .curate_as(
                author,
                json!([{"act": "set", "target": t(&a), "property": "medium", "value": "two", "expects": expects}]),
            )
            .await
            .unwrap_err();
        assert!(
            refused.to_string().contains("is not a revision of your"),
            "{refused}"
        );
    }
    let v = view(&mut w, &a).await;
    assert_eq!(v["properties"]["medium"]["value"], "one");
    assert_eq!(tag_state(&v, "x").as_deref(), Some("applies"));
}

#[devkit::test]
async fn untagging_after_a_rejection_leaves_no_statement(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    w.curate(json!([{"act": "reject", "target": t(&a), "tag": "x"}]))
        .await;
    w.curate(json!([{"act": "tag", "target": t(&a), "tag": "x"}]))
        .await;
    assert_eq!(
        tag_state(&view(&mut w, &a).await, "x").as_deref(),
        Some("applies")
    );
    w.curate(json!([{"act": "untag", "target": t(&a), "tag": "x"}]))
        .await;
    assert_eq!(tag_state(&view(&mut w, &a).await, "x"), None);
}

/// Stored curation records written as they are, without planning, for
/// rules about reading them back.
async fn store_raw(w: &mut World, records: Vec<Curation>) {
    let (library, conn) = w.library();
    library
        .write(
            conn,
            records.into_iter().map(LibraryRecord::Curation).collect(),
            "operator",
            Stored {
                action: "test",
                via: "test",
                at: Timestamp::now(),
                cited: Vec::new(),
                planned: None,
            },
        )
        .await
        .unwrap();
}

fn stored(header: &authored::Header, case: usize) -> Curation {
    let name = |id: &str| format!("c{case}{id}");
    Curation {
        root: name(&header.root),
        rev: name(&header.rev),
        revises: header
            .revises
            .iter()
            .map(|r| format!("{}@{}", name(&r.root), name(&r.rev)))
            .collect(),
        withdraws: header
            .withdraws
            .iter()
            .map(|t| match t {
                authored::Target::Root(root) => name(root),
                authored::Target::Revision(r) => format!("{}@{}", name(&r.root), name(&r.rev)),
            })
            .collect(),
        kind: if header.kind == authored_generator::WITHDRAWAL {
            CurationKind::Withdrawal
        } else {
            CurationKind::Note
        },
        target: None,
        key: None,
        value: None,
        origin: ValueOrigin::Authored,
        cites: None,
        author: header.author.clone(),
        via: header.via.clone(),
        at: Timestamp::now(),
        request: name(&header.rev),
        request_digest: String::new(),
        slots: Vec::new(),
    }
}

#[devkit::test]
async fn stored_currency_equals_the_shared_function_on_generated_histories(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let strategy = authored_generator::history(24);
    for case in 0..12 {
        let mut history = strategy.new_tree(&mut runner).unwrap().current();
        let reference: Vec<RootState> = history.states().unwrap();
        // Arrive in reverse order, split over two requests.
        let mut records: Vec<Curation> = history
            .records()
            .iter()
            .map(|header| stored(header, case))
            .collect();
        records.reverse();
        let later = records.split_off(records.len() / 2);
        for part in [records, later] {
            if !part.is_empty() {
                store_raw(&mut w, part).await;
            }
        }
        for expected in reference {
            // Each record read on its own loads what deciding its current revisions needs.
            let mut snapshot = Snapshot::new();
            let root = format!("c{case}{}", expected.root);
            snapshot
                .load_roots(&mut w.conn, [root.clone()])
                .await
                .unwrap();
            let state = snapshot.state(&root).unwrap();
            let heads: Vec<String> = state
                .heads()
                .iter()
                .map(|r| r.rev.trim_start_matches(&format!("c{case}")).to_owned())
                .collect();
            let want: Vec<String> = expected.heads().iter().map(|r| r.rev.clone()).collect();
            assert_eq!(heads, want, "case {case}, record {}", expected.root);
            assert_eq!(state.revisions.len(), expected.revisions.len());
        }
    }

    // The hand-stated case through API requests: R1 <- R2 <- R3.
    let a = item(&mut w, "a.txt", "a").await;
    let set = |value: &str| json!([{"act": "set", "target": t(&a), "property": "medium", "value": value}]);
    let r1 = written(&w.curate(set("one")).await, 0);
    let r2 = written(&w.curate(set("two")).await, 0);
    let r3 = written(&w.curate(set("three")).await, 0);
    let shown = |v: Value| v["properties"]["medium"]["value"].clone();
    let withdraw_r2 = w.curate(json!([{"act": "withdraw", "record": r2}])).await;
    assert_eq!(shown(view(&mut w, &a).await), "three", "R3 stays current");
    assert_eq!(
        view(&mut w, &a).await["properties"]["medium"]["state"],
        "value"
    );
    let withdraw_r3 = w.curate(json!([{"act": "withdraw", "record": r3}])).await;
    assert_eq!(
        shown(view(&mut w, &a).await),
        "one",
        "R1 with R2 and R3 withdrawn"
    );
    w.curate(json!([{"act": "withdraw", "record": root(&written(&withdraw_r2, 0))}]))
        .await;
    assert_eq!(shown(view(&mut w, &a).await), "two");
    w.curate(json!([{"act": "withdraw", "record": root(&written(&withdraw_r3, 0))}]))
        .await;
    assert_eq!(shown(view(&mut w, &a).await), "three");
    let _ = r1;
}

/// The shown values the function gives over every live curation record,
/// computed from the whole live set held in memory, independent of the
/// loading the item view does.
async fn expected_shown_values(w: &mut World) -> Vec<shown::Values> {
    let rows = sinex_store::payloads::live_all(
        &mut w.conn,
        "library.curation",
        sinex_store::payloads::RecordStates::Any,
    )
    .await
    .unwrap();
    let all: Vec<Curation> = rows
        .into_iter()
        .map(|row| serde_json::from_value(row).unwrap())
        .collect();
    let mut history = History::new();
    for record in &all {
        history.push(header(record).unwrap(), Vec::new());
    }
    let current = history.current().unwrap();
    let current: Vec<Curation> = all
        .into_iter()
        .filter(|r| current.contains(&authored::Revision::new(&r.root, &r.rev).unwrap()))
        .collect();
    shown::values(&current)
}

/// The tags, properties and parts an item view shows.
fn shown_parts(view: &Value) -> Value {
    json!({"tags": view["tags"], "properties": view["properties"], "parts": view["parts"]})
}

#[devkit::test]
async fn item_shows_statements_with_support_in_citation_order(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let part = |name: &str| json!({"item":a,"revision":null,"rendition":null,"part":name});
    let receipt = w
        .curate(json!([
            {"act":"tag","target":t(&a),"tag":"cat"},
            {"act":"set","target":t(&a),"property":"medium","value":"ink"},
            {"act":"set","target":t(&a),"property":"empty","value":null},
            {"act":"reject","target":part("t=2-3"),"tag":"cat"},
            {"act":"tag","target":part("t=1-2"),"tag":"cat"},
            {"act":"note","target":part("t=3-4"),"text":"note only"}
        ]))
        .await;
    let support = |index| {
        json!([{
            "record": written(&receipt,index), "level":"operator", "author":"operator", "cites":null
        }])
    };
    let applied = |index| {
        json!([{
            "tag":"cat", "state":"applies", "level":"operator", "applied_by":support(index), "rejected_by":[]
        }])
    };
    assert_eq!(
        shown_parts(&view(&mut w, &a).await),
        json!({
            "tags":applied(0),
            "properties":{
                "medium":{"state":"value","level":"operator","value":"ink","supporting_records":support(1)},
                "empty":{"state":"empty","level":"operator","supporting_records":support(2)}
            },
            "parts":[
                {"target":part("t=1-2"),"properties":{},"tags":applied(4)},
                {"target":part("t=2-3"),"properties":{},"tags":[{
                    "tag":"cat","state":"rejected","level":"operator","applied_by":[],"rejected_by":support(3)
                }]}
            ]
        })
    );
}

async fn curation_events(w: &mut World, archived: bool) -> Vec<uuid::Uuid> {
    sqlx::query_scalar(
        "SELECT e.id FROM core.events e
         WHERE e.event_type = 'library.curation'
           AND EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id) = $1
         ORDER BY e.commit_seq",
    )
    .bind(archived)
    .fetch_all(&mut w.conn)
    .await
    .unwrap()
}

async fn replay_curation(w: &mut World) {
    let report = crate::replay::run(
        &mut w.conn,
        &w.blobs,
        &w.writer,
        crate::replay::Options {
            scope: crate::replay::Scope {
                event_types: Some(vec!["library.curation".into()]),
                ..Default::default()
            },
            compare: false,
            resume: None,
            actor: "operator".into(),
            unlock: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(report.failures, 0);
}

#[devkit::test]
async fn shown_values_match_function_after_generated_history(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let items = [
        item(&mut w, "a.txt", "a").await,
        item(&mut w, "b.txt", "b").await,
    ];
    let authors = ["operator", "agent:one", "agent:two"];
    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let steps = proptest::collection::vec(proptest::arbitrary::any::<(u8, u8, u8, u8)>(), 12..20);
    let mut shown_seen = false;
    for case in 0..6 {
        for (kind, a, b, c) in steps.new_tree(&mut runner).unwrap().current() {
            let target = t(&items[usize::from(a) % items.len()]);
            let author = authors[usize::from(b) % authors.len()];
            let tag = format!("t{}", c % 3);
            let property = format!("p{}", c % 2);
            let value = match b % 3 {
                0 => Value::Null,
                n => json!(format!("v{n}")),
            };
            let act = match kind % 9 {
                0 | 1 => Some(json!({"act": "tag", "target": target, "tag": tag})),
                2 => Some(json!({"act": "untag", "target": target, "tag": tag})),
                3 => Some(json!({"act": "reject", "target": target, "tag": tag})),
                4 | 5 => Some(
                    json!({"act": "set", "target": target, "property": property, "value": value}),
                ),
                6 => {
                    let records: Vec<String> = sqlx::query_scalar(
                        "SELECT payload->>'root' FROM core.events WHERE event_type = 'library.curation' ORDER BY commit_seq",
                    )
                    .fetch_all(&mut w.conn)
                    .await
                    .unwrap();
                    records
                        .get(usize::from(c) % records.len().max(1))
                        .map(|root| json!({"act": "withdraw", "record": root}))
                }
                7 => {
                    let (live, archived) = (
                        curation_events(&mut w, false).await,
                        curation_events(&mut w, true).await,
                    );
                    let (act, pool) = if c % 2 == 0 {
                        (sinex_model::lifecycle::Act::Archive, live)
                    } else {
                        (sinex_model::lifecycle::Act::Restore, archived)
                    };
                    if !pool.is_empty() {
                        // A restore that would collide with a newer live
                        // reading (after a replay) is refused and moves
                        // nothing; that is part of the sequence too.
                        let scope = sinex_model::lifecycle::Scope::Events {
                            events: vec![sinex_model::EventId(pool[usize::from(a) % pool.len()])],
                            query: None,
                        };
                        crate::lifecycle::run(
                            &mut w.conn,
                            &w.writer,
                            act,
                            "operator",
                            scope,
                            false,
                        )
                        .await
                        .unwrap();
                    }
                    None
                }
                _ => {
                    replay_curation(&mut w).await;
                    None
                }
            };
            if let Some(act) = act {
                // Refusals (nothing to untag, a slot already held) are part
                // of the sequence; they write nothing.
                w.curate_as(author, json!([act])).await.ok();
            }
            let expected = expected_shown_values(&mut w).await;
            for item in &items {
                // These generated acts all refer to whole items.
                let whole = Target {
                    item: item.clone(),
                    ..Target::default()
                };
                let expected = expected.iter().find(|v| v.target == whole);
                shown_seen |= expected.is_some();
                let (tags, properties) = expected
                    .map(|v| (json!(v.tags), json!(v.properties)))
                    .unwrap_or_else(|| (json!([]), json!({})));
                assert_eq!(
                    shown_parts(&view(&mut w, item).await),
                    json!({"tags": tags, "properties": properties, "parts": []}),
                    "case {case}, item {item}"
                );
            }
        }
    }
    assert!(shown_seen, "the sequences left shown values to compare");
}

/// A view whose duration reaches before the earliest representable instant
/// has no start time Sinex can record; it is refused, never started now.
#[devkit::test]
async fn a_view_longer_than_representable_time_is_refused(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let it = item(&mut w, "viewed.txt", "a viewed item\n").await;
    let (library, conn) = w.library();
    let refused = library
        .viewed(conn, &it, Some(1e15), "synthetic-player", "operator")
        .await;
    assert!(refused.is_err(), "{refused:?}");
}

#[devkit::test]
async fn sidecar_import_conflicts_opaquely_when_a_guarded_item_joins_its_digest(
    db: devkit::pg::TestDatabase,
) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.png", "shared bytes").await;
    let export = tempfile::tempdir().unwrap();
    let file = export.path().join("export.png");
    let tags = export.path().join("export.png.txt");
    std::fs::write(&file, "shared bytes").unwrap();
    std::fs::write(&tags, "synthetic-tag\n").unwrap();
    let sidecar = sinex_library::import::read(&tags, sinex_library::import::Format::TagLines)
        .unwrap()
        .unwrap();
    let content = format!("blake3:{}", blake3::hash(b"shared bytes"));
    let mut agent = w.connect().await;
    sinex_store::query::set_grants(&mut agent, "")
        .await
        .unwrap();
    let matched = match_sidecars(&mut agent, vec![(file, content, vec![sidecar])])
        .await
        .unwrap();
    assert_eq!(matched.drafts.len(), 1);
    assert_eq!(matched.drafts[0].target.as_ref().unwrap().item, a);

    sinex_store::privacy::set_source_class(
        &mut w.conn,
        "library.items",
        Class::Guarded,
        "operator",
    )
    .await
    .unwrap();
    sinex_store::query::set_grants(&mut w.conn, "guarded")
        .await
        .unwrap();
    let b = item(&mut w, "b.png", "shared bytes").await;
    assert_ne!(a, b);
    assert_eq!(view(&mut w, &b).await["item"], b);
    let class: String = sqlx::query_scalar(
        "SELECT class FROM core.events WHERE event_type = 'library.item' AND payload->>'item' = $1",
    )
    .bind(&b)
    .fetch_one(&mut w.conn)
    .await
    .unwrap();
    assert_eq!(class, "guarded");
    let (library, _) = w.library();
    let refused = library
        .import_found(&mut agent, "agent", matched)
        .await
        .unwrap_err()
        .failure();
    assert_eq!(refused.kind, FailureKind::Conflict);
    assert_eq!(refused.code.as_deref(), Some("stale"));
    assert_eq!(refused.message, format!("{STALE_PLAN}; evaluate again"));
    assert_eq!(count(&mut w.conn).await, 0);

    sinex_store::query::set_grants(&mut w.conn, "")
        .await
        .unwrap();
    let tag = json!([{"act": "tag", "target": t(&b), "tag": "guarded-tag"}]);
    assert_eq!(
        w.curate_as("agent", tag.clone())
            .await
            .unwrap_err()
            .failure()
            .kind,
        FailureKind::BadValue
    );
    let imported = w.import(export.path(), "agent").await.unwrap();
    assert_eq!(imported["files_with_sidecars_matched"], 1);
    assert_eq!(imported["values_imported"], 1);
    let repeated = w.import(export.path(), "agent").await.unwrap();
    assert_eq!(repeated["values_imported"], 0);
    assert_eq!(repeated["values_already_imported"], 1);
    assert_eq!(count(&mut w.conn).await, 1);
    assert_eq!(
        tag_state(&view(&mut w, &a).await, "synthetic-tag").as_deref(),
        Some("applies")
    );

    sinex_store::query::set_grants(&mut w.conn, "guarded")
        .await
        .unwrap();
    assert_eq!(tag_state(&view(&mut w, &b).await, "synthetic-tag"), None);
    let granted = w.curate_as("agent", tag).await.unwrap();
    assert_eq!(granted["written"].as_array().unwrap().len(), 1);
    assert_eq!(
        tag_state(&view(&mut w, &b).await, "guarded-tag").as_deref(),
        Some("applies")
    );
}

/// A media file with a sidecar that cannot be read for its digest is named
/// in a refusal instead of dropping its sidecars from both counts.
#[devkit::test]
async fn an_import_names_a_media_file_it_cannot_digest(db: devkit::pg::TestDatabase) {
    use std::os::unix::fs::PermissionsExt;
    let mut w = world(db).await;
    let media = w.root.join("unreadable.png");
    std::fs::write(&media, b"synthetic bytes").unwrap();
    std::fs::write(
        w.root.join("unreadable.png.json"),
        json!({"category": "synthetic", "id": 1, "tags": ["red"]}).to_string(),
    )
    .unwrap();
    std::fs::set_permissions(&media, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&media).is_ok() {
        // A privileged test user reads any file; the case cannot arise.
        return;
    }
    let answer = w.import(&w.root.clone(), "operator").await;
    std::fs::set_permissions(&media, std::fs::Permissions::from_mode(0o600)).unwrap();
    let error = answer.expect_err("an unreadable media file is refused");
    assert!(error.to_string().contains("unreadable.png"), "{error}");
}

fn acts(writes: Value) -> Vec<LibraryAct> {
    serde_json::from_value(writes).unwrap()
}

fn implies(tag: &str, other: &str) -> Value {
    json!([{"act": "relate", "relation": "implies", "tag": tag, "other": other}])
}

/// The implications that hold now, read from the stored records.
async fn implications(w: &mut World) -> Vec<Value> {
    let mut snapshot = Snapshot::new();
    snapshot
        .load_kind(&mut w.conn, CurationKind::TagRelation)
        .await
        .unwrap();
    let mut held: Vec<Value> = snapshot
        .current()
        .unwrap()
        .into_iter()
        .filter_map(|record| record.value)
        .collect();
    held.sort_by_key(ToString::to_string);
    held
}

/// The receipt outlives the records: a retry after archiving one and
/// tombstoning the other names both, says where they are, and writes nothing.
#[devkit::test]
async fn a_retried_request_names_its_records_after_they_left(db: devkit::pg::TestDatabase) {
    use sinex_model::lifecycle::Act;
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let send = |text: &str| {
        acts(json!([
            {"act": "note", "target": t(&a), "text": text},
            {"act": "tag", "target": t(&a), "tag": "x"},
        ]))
    };
    let first = w.named("two-notes", &send("private words")).await.unwrap();
    assert_eq!(root(&written(&first, 0)), "two-notes.1");
    let events: Vec<uuid::Uuid> = [0, 1]
        .iter()
        .map(|&n: &usize| serde_json::from_value(first["written"][n]["event"].clone()).unwrap())
        .collect();
    let before = count(&mut w.conn).await;
    for (act, event, states) in [
        (Act::Archive, events[0], ["archived", "live"]),
        (Act::Archive, events[1], ["archived", "archived"]),
        (Act::Tombstone, events[0], ["tombstoned", "archived"]),
    ] {
        move_event(&mut w, act, event).await;
        let again = w.named("two-notes", &send("private words")).await.unwrap();
        assert_eq!(again["repeat"], true);
        assert_eq!(again["writes"], first["writes"]);
        assert_eq!(again["written"], first["written"]);
        assert_eq!(again["states"], json!(states));
    }
    assert_eq!(count(&mut w.conn).await, before - 1, "only the deletion");
    assert!(w.named("two-notes", &send("other words")).await.is_err());
    let kept: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM core.operations o LEFT JOIN core.operation_requests r
           ON r.operation_id = o.id
         WHERE concat(o.scope, o.progress, r.input) LIKE '%private words%')",
    )
    .fetch_one(&mut w.conn)
    .await
    .unwrap();
    assert!(
        !kept,
        "a deleted note's text stays nowhere in the request log"
    );
}

/// Resending a single state change after losing the reply may create a
/// fresh receipt, but must not add another revision.
#[devkit::test]
async fn repeated_assignments_write_only_changes(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    w.curate(json!([{"act":"collect","collection":"list","target":t(&a)}]))
        .await;
    let set = |value: Value| json!({"act":"set","target":t(&a),"property":"medium","value":value});
    let rate = |value: i32| json!({"act":"rate","target":t(&a),"scale":"stars","value":value});
    for act in [
        json!({"act":"define_scale","name":"stars","question":"How good?","range":[0,5]}),
        json!({"act":"define_property","name":"medium","value_type":"text"}),
        json!({"act":"define_tag","tag":"blue","description":"Blue shade"}),
        json!({"act":"relate","tag":"blue","relation":"implies","other":"colour"}),
        json!({"act":"dismiss","collection":"list","target":t(&a),"query":"q"}),
        set(json!("paper")),
        set(Value::Null),
        set(json!("paper")),
        rate(3),
        rate(5),
        rate(3),
    ] {
        let request = json!([act]);
        let first = w.curate(request.clone()).await;
        assert_eq!(
            first["written"].as_array().unwrap().len(),
            1,
            "{act}: {first}"
        );
        let before = count(&mut w.conn).await;
        let retry = w.curate(request).await;
        assert_ne!(retry["request"], first["request"]);
        assert_eq!(retry["written"], json!([]), "{act}: {retry}");
        assert_eq!(retry["writes"], json!([{"already":[written(&first,0)]}]));
        assert_eq!(count(&mut w.conn).await, before);
    }
    // Definition names are shared. A second author making the same
    // declaration is a new revision with its own provenance.
    let definition = json!([{"act":"define_tag","tag":"blue","description":"Blue shade"}]);
    let other = w.curate_as("agent:one", definition.clone()).await.unwrap();
    assert_eq!(other["written"][0]["revises"].as_array().unwrap().len(), 1);
    let same = w.curate_as("agent:one", definition).await.unwrap();
    assert_eq!(same["written"], json!([]));

    let current = w.curate(json!([set(json!("paper"))])).await;
    let mut conditional = set(json!("paper"));
    conditional["expects"] = current["writes"][0]["already"][0].clone();
    let next = w.curate(json!([conditional])).await;
    assert_eq!(
        next["written"][0]["revises"],
        json!([conditional["expects"]])
    );
    assert!(w.curate_as("operator", json!([conditional])).await.is_err());
}

/// A repeated untag depends on both the original application and the
/// withdrawal. Undoing that withdrawal before admission invalidates the plan.
#[devkit::test]
async fn repeated_untag_observes_the_authors_withdrawal(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let tag = json!([{"act":"tag","target":t(&a),"tag":"x"}]);
    let untag = json!([{"act":"untag","target":t(&a),"tag":"x"}]);
    w.curate(tag).await;
    let removed = w.curate(untag.clone()).await;
    let rejected = json!([{"act":"reject","target":t(&a),"tag":"x"}]);
    w.curate_as("agent:one", rejected).await.unwrap();
    assert!(w.curate_as("agent:one", untag.clone()).await.is_err());
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    let at = Timestamp::now();
    let writes = acts(untag);
    let Outcome::Written(stale) =
        plan_request(&mut w.conn, Some("race".into()), &writes, &caller, at)
            .await
            .unwrap()
    else {
        panic!("a new request")
    };
    assert!(stale.records.is_empty());
    w.curate(json!([{"act":"withdraw","record":root(&written(&removed,0))}]))
        .await;
    let (library, conn) = w.library();
    let refused = library
        .store_planned(conn, stale)
        .await
        .unwrap_err()
        .failure();
    assert_eq!(refused.kind, FailureKind::Conflict);
    assert_eq!(refused.code.as_deref(), Some("stale"));
    let fresh = w.named("race", &writes).await.unwrap();
    assert_eq!(fresh["written"].as_array().unwrap().len(), 1);
    let retry = w
        .curate(json!([{"act":"untag","target":t(&a),"tag":"x"}]))
        .await;
    assert_eq!(retry["written"], json!([]));
}

/// A request that found everything already said stays answered so, also from
/// a new session after others changed what it had found.
#[devkit::test]
async fn a_request_that_changed_nothing_stays_answered(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let tag = json!([{"act": "tag", "target": t(&a), "tag": "x"}]);
    let tagged = w.curate(tag.clone()).await;
    let first = w.named("no-op", &acts(tag.clone())).await.unwrap();
    assert_eq!(first["written"], json!([]));
    assert_eq!(first["writes"], json!([{"already": [written(&tagged, 0)]}]));
    w.curate(json!([{"act": "untag", "target": t(&a), "tag": "x"}]))
        .await;
    let before = count(&mut w.conn).await;
    w.conn = w.connect().await;
    let again = w.named("no-op", &acts(tag)).await.unwrap();
    assert_eq!(again["repeat"], true);
    assert_eq!(again["writes"], first["writes"]);
    assert_eq!(count(&mut w.conn).await, before);
    assert_eq!(tag_state(&view(&mut w, &a).await, "x"), None);
}

/// A no-op is still a decision based on a specific revision. If another
/// writer removes the tag before admission, the stale answer cannot be saved.
#[devkit::test]
async fn a_stale_no_op_leaves_its_request_id_free(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let tag = json!([{"act": "tag", "target": t(&a), "tag": "x"}]);
    w.curate(tag.clone()).await;
    let writes = acts(tag);
    let at = Timestamp::now();
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    let Outcome::Written(stale) =
        plan_request(&mut w.conn, Some("race".into()), &writes, &caller, at)
            .await
            .unwrap()
    else {
        panic!("a new request")
    };
    assert!(stale.records.is_empty());
    w.curate(json!([{"act": "untag", "target": t(&a), "tag": "x"}]))
        .await;
    let before = count(&mut w.conn).await;
    let (library, conn) = w.library();
    let refused = library
        .store_planned(conn, stale)
        .await
        .unwrap_err()
        .failure();
    assert_eq!(refused.kind, FailureKind::Conflict);
    assert_eq!(refused.code.as_deref(), Some("stale"));
    w.conn = w.connect().await;
    let accepted = w.named("race", &writes).await.unwrap();
    assert_eq!(accepted["written"].as_array().unwrap().len(), 1);
    let repeated = w.named("race", &writes).await.unwrap();
    assert_eq!(repeated["repeat"], true);
    assert_eq!(repeated["written"], accepted["written"]);
    assert_eq!(count(&mut w.conn).await, before + 1);
}

/// A refused request leaves its ID free for the corrected one.
#[devkit::test]
async fn a_refused_request_does_not_take_its_id(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let a = item(&mut w, "a.txt", "a").await;
    let to = |target: &str| json!([{"act": "tag", "target": t(target), "tag": "x"}]);
    assert!(w.named("again", &acts(to("no-such-item"))).await.is_err());
    let done = w.named("again", &acts(to(&a))).await.unwrap();
    assert_eq!(done["written"].as_array().unwrap().len(), 1);
}

#[devkit::test]
async fn bringing_an_implication_back_may_not_close_a_cycle(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let withdraw = |record: &str| json!([{"act": "withdraw", "record": root(record)}]);
    let forward = written(&w.curate(implies("a", "b")).await, 0);
    let gone = written(&w.curate(withdraw(&forward)).await, 0);
    let back = written(&w.curate(implies("b", "a")).await, 0);
    let refused = w
        .curate_as("operator", withdraw(&gone))
        .await
        .unwrap_err()
        .failure();
    assert_eq!(refused.kind, FailureKind::Conflict, "{refused}");
    assert!(refused.to_string().contains("cycle"), "{refused}");
    assert_eq!(implications(&mut w).await, [json!(["b", "a"])]);
    // Without the inverse the same withdrawal brings the first one back.
    w.curate(withdraw(&back)).await;
    w.curate(withdraw(&gone)).await;
    assert_eq!(implications(&mut w).await, [json!(["a", "b"])]);
}

/// Each request is valid on what it read, and together they would close a
/// cycle: a withdrawal that brings `a` implies `b` back, and `b` implies `a`.
#[devkit::test]
async fn two_valid_requests_that_close_a_cycle_together_commit_once(db: devkit::pg::TestDatabase) {
    let mut w = world(db).await;
    let caller = Caller {
        author: "operator".into(),
        via: "api".into(),
    };
    let forward = written(&w.curate(implies("a", "b")).await, 0);
    let gone = written(
        &w.curate(json!([{"act": "withdraw", "record": root(&forward)}]))
            .await,
        0,
    );
    let mut plans = Vec::new();
    for acts in [
        implies("b", "a"),
        json!([{"act": "withdraw", "record": root(&gone)}]),
    ] {
        let acts = serde_json::from_value::<Vec<_>>(acts).unwrap();
        let at = Timestamp::now();
        let Outcome::Written(planned) = plan_request(&mut w.conn, None, &acts, &caller, at)
            .await
            .unwrap()
        else {
            panic!("a new request")
        };
        plans.push(planned);
    }
    let mut other = w.connect().await;
    let (library, conn) = w.library();
    let (restored, inverse) = (plans.pop().unwrap(), plans.pop().unwrap());
    let (first, second) = tokio::join!(
        library.store_planned(conn, inverse),
        library.store_planned(&mut other, restored),
    );
    let refused = match (first, second) {
        (Ok(_), Err(refused)) | (Err(refused), Ok(_)) => refused,
        (first, second) => panic!("exactly one commits: {first:?} {second:?}"),
    };
    assert!(refused.to_string().contains(STALE_PLAN), "{refused}");
    assert_eq!(implications(&mut w).await.len(), 1);
}
