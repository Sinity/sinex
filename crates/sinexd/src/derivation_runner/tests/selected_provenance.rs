use super::*;

#[devkit::test]
async fn stored_product_versions_follow_output_parents(db: devkit::pg::TestDatabase) {
    let world = World::with_keys(db, vec![]).await;
    let selected = zsh("selected fixture", 0, 0);
    let mut unused = zsh("unused fixture", 1, 1);
    unused.source = "unselected.reader".into();
    world.admit(vec![selected.clone(), unused.clone()]).await;
    let payload: CommandImported = serde_json::from_value(selected.payload.clone()).unwrap();
    let output =
        sinex_derivations::derived_event::derived(&payload, "analysis.products", [&selected])
            .unwrap();
    let mut outputs = [output];
    let mut conn = PgConnection::connect(&world.url).await.unwrap();
    provenance::stamp(&mut conn, &[], 7, &mut outputs)
        .await
        .unwrap();
    let versions = outputs[0].payload["producer_versions"].as_array().unwrap();
    assert!(
        versions
            .iter()
            .any(|row| row["producer"] == "terminal.zsh-history")
    );
    assert!(
        versions
            .iter()
            .all(|row| row["producer"] != "unselected.reader")
    );
}

const WIDE_PARENTS: i64 = 4096;
const SIBLINGS: usize = 8;

struct WidePacks {
    reverse_and_repeat: bool,
    omit_one: bool,
}

impl Keyed for WidePacks {
    type Key = String;
    const NAME: &'static str = "context.packs";
    const VERSION: u32 = 3;
    const INPUTS: &'static [&'static str] = &["command.imported"];
    const OUTPUTS: &'static [&'static str] = &["context.pack"];

    fn keys_for(&self, _: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        vec!["wide".into()]
    }

    fn inputs(&self, _: &Self::Key, _: &Env) -> Option<InputQuery> {
        Some(InputQuery::window(Self::INPUTS, at(0), at(WIDE_PARENTS)))
    }

    fn compute(&self, _: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        use sinex_model::event_types::work::ContextPack;

        let mut parents: Vec<_> = inputs.iter().collect();
        if self.omit_one {
            parents.pop();
        }
        if self.reverse_and_repeat {
            parents.reverse();
        }
        let outputs = (0..SIBLINGS)
            .map(|slot| {
                let payload = ContextPack {
                    evaluated_at: Some(env.now),
                    day_setting: None,
                    producer_versions: None,
                    read_as: None,
                    analysis: None,
                    pack: format!("fixture:{slot}"),
                    episode: "fixture".into(),
                    at: at(0),
                    stated_goal: None,
                    trail: vec![],
                    last_edit: None,
                    last_edit_path: None,
                    open_failures: vec![],
                    coverage: vec![],
                    profile: "fixture".into(),
                };
                let mut output = sinex_derivations::derived_event::derived(
                    &payload,
                    Self::NAME,
                    parents.iter().copied(),
                )
                .unwrap();
                if self.reverse_and_repeat
                    && let Origin::Derived { parents } = &mut output.origin
                {
                    parents.push(parents[0]);
                }
                output
            })
            .collect();
        Computed {
            outputs,
            ..Computed::default()
        }
    }
}

#[devkit::test]
async fn wide_previous_products_keep_read_context_by_membership(db: devkit::pg::TestDatabase) {
    let make = |reverse_and_repeat, omit_one| -> Box<dyn AnyKeyed> {
        Box::new(WidePacks {
            reverse_and_repeat,
            omit_one,
        })
    };
    let world = World::with_keys(db, vec![make(false, false)]).await;
    let inputs: Vec<_> = (0..WIDE_PARENTS)
        .map(|i| zsh(&format!("fixture-{i}"), i, i as u64))
        .collect();
    let mut expected: Vec<_> = inputs.iter().map(|e| e.id).collect();
    world.admit(inputs).await;
    let key = json!("wide");
    let name = WidePacks::NAME;
    let mut first = world.driver_with(vec![make(false, false)], vec![]).await;
    first.clock = Some(at(WIDE_PARENTS));
    first.catch_up().await.unwrap();
    first.end_runs().await.unwrap();
    let mut conn = PgConnection::connect(&world.url).await.unwrap();
    let prior = derivations::key_output_values(&mut conn, name, &key)
        .await
        .unwrap();
    assert_eq!(prior.len(), SIBLINGS);
    let old_stamp = prior[0].payload["read_as"].clone();
    let old_versions = json!([{
        "producer": "terminal.zsh-history", "manifest": null, "version": null,
        "build": null, "parser": "synthetic", "parser_version": 1, "events": WIDE_PARENTS,
    }]);
    assert_eq!(prior[0].payload["producer_versions"], old_versions);

    let prior_ids: Vec<_> = prior.iter().map(|row| row.id).collect();
    let (per_output, shared): (i64, i64) = sqlx::query_as(
        "SELECT sum(cardinality(b.members)),
                (SELECT sum(cardinality(members)) FROM core.parent_block
                 WHERE id IN (SELECT block FROM core.event_parent_block WHERE child=ANY($1)))
         FROM core.event_parent_block l JOIN core.parent_block b ON b.id=l.block
         WHERE l.child=ANY($1)",
    )
    .bind(prior_ids.iter().map(|id| id.0).collect::<Vec<_>>())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        (per_output, shared),
        (SIBLINGS as i64 * WIDE_PARENTS, WIDE_PARENTS)
    );
    let closure = derivations::producer_versions(&mut conn, &prior_ids)
        .await
        .unwrap();
    assert_eq!(closure[0]["producer"], name);
    assert_eq!(closure[0]["events"], json!(SIBLINGS));
    assert_eq!(closure[1], old_versions[0]);

    world
        .admit(vec![zsh("outside the window", WIDE_PARENTS, 0)])
        .await;
    let mut reordered = world.driver_with(vec![make(true, false)], vec![]).await;
    reordered.clock = Some(at(WIDE_PARENTS + 10));
    let reported = reordered.compare(name, None, 1).await.unwrap();
    assert_eq!(
        (
            reported.same,
            reported.changed,
            reported.added,
            reported.removed
        ),
        (SIBLINGS, 0, 0, 0)
    );
    reordered.catch_up().await.unwrap();
    reordered.end_runs().await.unwrap();

    expected.reverse();
    expected.push(expected[0]);
    let stored = derivations::outputs(&mut conn, name, &key).await.unwrap();
    assert_eq!(stored.len(), SIBLINGS);
    for event in &stored {
        assert_eq!(event.payload["read_as"], old_stamp);
        assert_eq!(event.payload["evaluated_at"], json!(at(WIDE_PARENTS)));
        assert_eq!(event.payload["producer_versions"], old_versions);
        assert!(matches!(&event.origin, Origin::Derived { parents } if parents == &expected));
    }

    world
        .admit(vec![zsh("later outside the window", WIDE_PARENTS + 1, 0)])
        .await;
    let mut changed = world.driver_with(vec![make(true, true)], vec![]).await;
    changed.clock = Some(at(WIDE_PARENTS + 20));
    let reported = changed.compare(name, None, 1).await.unwrap();
    assert_eq!((reported.same, reported.changed), (0, SIBLINGS));
    let [
        comparison::Example {
            change: Change::Changed,
            key: example_key,
            old: Some(comparison::Side { payload: old, .. }),
            new: Some(comparison::Side { payload: new, .. }),
            ..
        },
    ] = reported.examples.as_slice()
    else {
        panic!("expected one example with both payloads");
    };
    assert_eq!(example_key, &key);
    assert_eq!(old["read_as"], old_stamp);
    assert_eq!(new["producer_versions"][0]["events"], WIDE_PARENTS - 1);
    changed.catch_up().await.unwrap();
    changed.end_runs().await.unwrap();
    let stored = derivations::key_output_values(&mut conn, name, &key)
        .await
        .unwrap();
    assert_eq!(stored.len(), SIBLINGS);
    for event in stored {
        assert!(event.payload["read_as"].as_i64() > old_stamp.as_i64());
        assert_eq!(event.payload["evaluated_at"], json!(at(WIDE_PARENTS + 20)));
        assert_eq!(
            event.payload["producer_versions"][0]["events"],
            WIDE_PARENTS - 1
        );
    }
}
