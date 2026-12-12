//! The same input selection in memory, read alone and read in a batch.
use super::*;
use sinex_model::derivation::Neighbour;
use sinex_model::{EventId, TokenLifetime};

async fn check_reads(conn: &mut PgConnection, cases: Vec<(InputQuery, Vec<EventId>)>) {
    let ids = |rows: &[derivations::Committed]| rows.iter().map(|r| r.event.id).collect::<Vec<_>>();
    for (query, expected) in &cases {
        let rows = derivations::read_window(conn, query).await.unwrap();
        assert_eq!(ids(&rows), *expected, "{query:?}");
    }
    let (queries, expected): (Vec<_>, Vec<_>) = cases.into_iter().unzip();
    let mut reader = derivations::Windows::new(queries, 1, 1);
    let mut actual = vec![None; expected.len()];
    while let Some(batch) = reader.next(conn).await.unwrap() {
        for (index, rows) in batch {
            assert!(actual[index].replace(ids(&rows)).is_none());
        }
    }
    assert_eq!(actual, expected.into_iter().map(Some).collect::<Vec<_>>());
}

#[devkit::test]
async fn window_selectors_require_every_field_and_its_whole_value(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, vec![]).await;
    let mut event = atuin("a", "selected", 0, 1, 1);
    event.payload["extra"] = json!({"items":[1,2,1],"flag":true});
    w.admit(vec![event.clone()]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let query = InputQuery::window(&["command.executed"], at(-1), at(1));
    let selected = query.clone().only("command", json!("selected"));
    let cases = [
        selected.clone().only("command", json!("selected")),
        query
            .clone()
            .only("command", json!("other"))
            .only("command", json!("selected")),
        query.clone().only("extra", json!({"flag":true})),
        query
            .clone()
            .only("extra", json!({"flag":true, "items":[1,1,2]})),
        query
            .clone()
            .only("extra", json!({"flag":true, "items":[1,2,1]})),
        query.clone().only("exit_code", json!(1.0)),
        query.clone().only("author", Value::Null),
        query.only("absent", Value::Null),
    ];
    let expected = [true, false, false, false, true, false, true, false];
    let unique: HashSet<_> = cases.iter().collect();
    assert!(
        unique.contains(
            &InputQuery::window(&["command.executed"], at(-1), at(1))
                .only("extra", json!({"items":[1,2,1],"flag":true}))
        )
    );
    assert_eq!(unique.len(), cases.len());
    assert_eq!(
        cases.each_ref().map(|q| q.admits(&event).unwrap()),
        expected
    );
    check_reads(
        &mut conn,
        cases
            .into_iter()
            .zip(expected)
            .map(|(q, selected)| (q, selected.then_some(event.id).into_iter().collect()))
            .collect(),
    )
    .await;
}

#[devkit::test]
async fn window_edges_between_stored_instants_keep_half_open_membership(
    db: devkit::pg::TestDatabase,
) {
    let w = World::with_keys(db, vec![]).await;
    let first = atuin("a", "before", 0, 1, 1);
    let last = atuin("b", "inside", 1, 1, 1);
    w.admit(vec![first.clone(), last.clone()]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let just_after = |t: i64| Timestamp::from_unix_ns(at(t).unix_ns() + 1).unwrap();
    let q = InputQuery::window(&["command.executed"], just_after(0), just_after(1));
    assert!(!q.admits(&first).unwrap() && q.admits(&last).unwrap());
    let following = |from| {
        InputQuery::new(
            q.kinds.clone(),
            InputRange::FollowingTransitions { from, scope: None },
        )
    };
    check_reads(
        &mut conn,
        vec![
            (following(just_after(0)), vec![last.id]),
            (
                following(at(0)).only("command", json!("inside")),
                vec![last.id],
            ),
            (following(just_after(1)), vec![]),
            (q.clone(), vec![last.id]),
            (q.only("command", json!("inside")), vec![last.id]),
            (
                InputQuery::window(&["command.executed"], at(0), just_after(0)),
                vec![first.id],
            ),
        ],
    )
    .await;
}

#[devkit::test]
async fn nearest_applies_whole_field_equality_before_the_limit_and_includes_the_lifetime_end(
    db: devkit::pg::TestDatabase,
) {
    let w = World::with_keys(db, vec![]).await;
    let mut earlier = atuin("before", "partial match", -1, 0, 1);
    let mut anchor = atuin("a", "anchor", 0, 0, 1);
    let mut closer = atuin("b", "partial match", 1, 0, 1);
    let mut exact = atuin("c", "exact", 2, 0, 1);
    anchor.payload["extra"] = json!({"item":1});
    closer.payload["extra"] = json!({"item":1, "other":true});
    exact.payload["extra"] = json!({"item":1});
    earlier.payload["extra"] = closer.payload["extra"].clone();
    let (anchor_id, closer_id, exact_id) = (anchor.id, closer.id, exact.id);
    w.admit(vec![earlier, anchor, closer, exact]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let mut query =
        InputQuery::window(&["command.executed"], at(0), at(1)).only("extra", json!({"item":1}));
    query.after.push(Neighbour {
        kinds: query.kinds.clone(),
        count: 1,
        per: None,
        lifetime: None,
    });
    // The range depends on matching anchors, but includes every command between them.
    let extent = InputQuery::new(
        vec![Kind::all("command.executed")],
        InputRange::Extent {
            kinds: query.kinds.clone(),
        },
    );
    let mut per = query.clone();
    per.after[0].per = Some("session");
    per.after[0].lifetime = Some(TokenLifetime {
        length: Some("duration_ns"),
        slack_ns: 0,
    });
    let mut by_object = query.clone();
    by_object.after[0].per = Some("extra");
    let mut short = per.clone();
    short.after[0].lifetime = Some(TokenLifetime {
        length: None,
        slack_ns: 1_999_999_999,
    });
    check_reads(
        &mut conn,
        vec![
            (query, vec![anchor_id, exact_id]),
            (per, vec![anchor_id, exact_id]),
            (by_object, vec![anchor_id, exact_id]),
            (short, vec![anchor_id]),
            (extent, vec![anchor_id, closer_id, exact_id]),
        ],
    )
    .await;
}

#[devkit::test]
async fn next_boundary_is_strict_and_resolved_again_after_liveness_changes(
    db: devkit::pg::TestDatabase,
) {
    // The first microsecond strictly after -1 ns is the Unix epoch.
    let w = World::with_keys(db, vec![]).await;
    let first = atuin("a", "inside", -T - 1, 0, 1);
    let cut = atuin("b", "cut", -T, 0, 1);
    let last = atuin("c", "later", -T + 1, 0, 1);
    let (first_id, cut_id, last_id) = (first.id, cut.id, last.id);
    w.admit(vec![first, cut, last]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let until = |after| {
        InputQuery::new(
            vec![Kind::all("command.executed")],
            InputRange::UntilNext {
                start: at(-T - 1),
                after: Some(Timestamp::from_unix_ns(after).unwrap()),
                now: at(-T + 2),
                kinds: vec![Kind::only("command.executed", &[("command", "cut")])],
                field: "started_at",
            },
        )
    };
    let query = until(-1);
    check_reads(
        &mut conn,
        vec![
            (query.clone(), vec![first_id]),
            (until(0), vec![first_id, cut_id, last_id]),
        ],
    )
    .await;
    w.moved(Act::Archive, vec![cut_id]).await;
    check_reads(&mut conn, vec![(query.clone(), vec![first_id, last_id])]).await;
    w.moved(Act::Restore, vec![cut_id]).await;
    check_reads(&mut conn, vec![(query, vec![first_id])]).await;
}
