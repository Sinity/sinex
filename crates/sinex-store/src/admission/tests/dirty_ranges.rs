//! The stored outputs an input's range touches are found from the range each
//! live output covers, kept when it is admitted and dropped when it is
//! archived, independently of how much a derivation has stored.
use super::*;
use sinex_model::derivation::OutputRange;
use std::collections::BTreeSet;

const NAME: &str = "fixture.dirty_ranges";
const OTHER: &str = "fixture.other_ranges";
const KIND: &str = "synthetic.interval";

fn at(second: i64) -> Timestamp {
    Timestamp::from_unix_secs(1_700_000_000 + second).unwrap()
}

/// `NAME`'s outputs of `KIND` cover `start` to `end`, and stay open while
/// `open` is true; an input asks about 12 to 15, twice.
struct Ranges;
impl DirtyKeys for Ranges {
    fn input_types(&self, _: &str) -> &'static [&'static str] {
        &["synthetic.other_interval"]
    }
    fn keys(&self, _: &KeyInput<'_>) -> Vec<(String, Value)> {
        vec![]
    }
    fn output_ranges(&self, derivation: &str) -> &'static [OutputRange] {
        match derivation {
            NAME => &[OutputRange {
                output_type: KIND,
                start_field: "start",
                end_field: "end",
                open_field: Some("open"),
                fence_field: Some("fence"),
            }],
            _ => &[],
        }
    }
    fn affected_ranges(&self, input: &KeyInput<'_>) -> Vec<(&'static str, AffectedRange)> {
        let (start, end) = match input.payload.get("asked") {
            Some(asked) => (
                at(asked[0].as_i64().unwrap()),
                at(asked[1].as_i64().unwrap()),
            ),
            None => (at(12), at(15)),
        };
        let range = AffectedRange {
            key_field: None,
            output_type: KIND,
            start,
            end,
        };
        vec![(NAME, range.clone()), (NAME, range)]
    }
}

fn event(kind: &str, payload: Value) -> Event {
    Event::submitted(
        sinex_model::KindRef {
            name: kind.into(),
            version: 1,
        },
        payload.clone(),
        "synthetic".into(),
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(&serde_json::to_vec(&payload).unwrap()).as_bytes(),
        Class::Open,
    )
}

/// A batch of `derivation` that computes each key to its outputs.
fn computed(derivation: &str, keys: Vec<(Value, Vec<Event>)>) -> Batch {
    let (scopes, records) = keys
        .into_iter()
        .map(|(key, events)| {
            (
                ComputedKey {
                    key,
                    dirty_seq: 0,
                    wait: None,
                    reads: Vec::new(),
                },
                RecordOutcome::Events {
                    location: None,
                    events,
                },
            )
        })
        .unzip();
    Batch {
        run: RunId::new(),
        kind: BatchKind::Derived {
            derivation: derivation.into(),
            scope: DerivedScope::Keys {
                position: 0,
                keys: scopes,
                read: ReadMark::default(),
                replaces_at_most: None,
            }
            .to_value(),
        },
        records,
        archive: vec![],
    }
}

async fn admit_computed(conn: &mut crate::AdmissionContext, batch: &Batch) -> Outcome {
    let mut tx = conn.begin().await.unwrap();
    let out = tx.admit_fixture(batch, &Ranges).await.unwrap();
    tx.commit().await.unwrap();
    out
}

async fn declare_kinds(conn: &mut crate::AdmissionContext) {
    let declarations: Vec<_> = [KIND, "synthetic.other_interval"]
        .into_iter()
        .map(|name| {
            sinex_model::KindDeclaration::schemaless(
                sinex_model::KindRef {
                    name: name.into(),
                    version: 1,
                },
                "synthetic".into(),
            )
        })
        .collect();
    sinex_schema::kinds::register(conn, "synthetic", &declarations)
        .await
        .unwrap();
}

/// The labels of `NAME`'s keys an input asking about `asked` marks dirty.
async fn dirtied(conn: &mut PgConnection, asked: Option<(i64, i64)>) -> BTreeSet<String> {
    let mut tx = conn.begin().await.unwrap();
    // Marks left by the fixture's own writes are not the input's.
    sqlx::query("DELETE FROM derivation.dirty")
        .execute(&mut *tx)
        .await
        .unwrap();
    let position = crate::query::current_seq(&mut tx).await.unwrap();
    let payload = match asked {
        Some((start, end)) => json!({"asked": [start, end]}),
        None => json!({}),
    };
    let marked = derived::mark_inputs_dirty(
        &mut tx,
        &[KeyInput {
            id: uuid::Uuid::nil(),
            event_type: "synthetic.trigger",
            ts_orig: None,
            payload: &payload,
        }],
        position,
        &Ranges,
    )
    .await
    .unwrap();
    let dirty: Vec<String> =
        sqlx::query_scalar("SELECT key->>'label' FROM derivation.dirty WHERE derivation=$1")
            .bind(NAME)
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(marked, dirty.len(), "each affected key is offered once");
    dirty.into_iter().collect()
}

fn labels(labels: &[&str]) -> BTreeSet<String> {
    labels.iter().map(|label| (*label).to_owned()).collect()
}

#[devkit::test]
async fn dirty_output_ranges_mark_overlapping_keys_and_their_boundaries(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    // Events of the kind that are no key's output never reach the lookup.
    let unrelated: Vec<_> = (0..64)
        .map(|n| event(KIND, json!({"n":n,"start":at(0),"end":at(30),"open":false})))
        .collect();
    admit_one(&mut conn, &batch(unrelated)).await;
    let mut keys: BTreeMap<&str, Vec<Event>> = BTreeMap::new();
    let mut archived = None;
    for (label, start, end, open) in [
        ("overlap", 10, Some(20), false),
        ("before", 0, Some(5), false),
        ("after", 30, Some(40), false),
        ("no_end", 11, None, false),
        ("open", 0, Some(1), true),
        ("closed", 0, Some(1), false),
        ("archived", 11, Some(13), false),
        ("wrong_kind", 11, Some(13), false),
        ("start_boundary", 15, Some(20), false),
        ("end_boundary", 0, Some(12), false),
        ("future_open", 20, Some(21), true),
        ("overlap", 11, Some(14), false),
    ] {
        let reading = event(
            if label == "wrong_kind" {
                "synthetic.other_interval"
            } else {
                KIND
            },
            json!({"label":label,"start":at(start),"end":end.map(at),"open":open}),
        );
        if label == "archived" {
            archived = Some(reading.id);
        }
        keys.entry(label).or_default().push(reading);
    }
    let outputs = keys
        .into_iter()
        .map(|(label, events)| (json!({"label": label}), events))
        .collect();
    admit_computed(&mut conn, &computed(NAME, outputs)).await;
    // Another derivation's output of the same kind covers nothing asked of this one.
    let other = event(
        KIND,
        json!({"label":"other_derivation","start":at(11),"end":at(13),"open":false}),
    );
    let other = vec![(json!({"label":"other_derivation"}), vec![other])];
    admit_computed(&mut conn, &computed(OTHER, other)).await;
    crate::lifecycle::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![archived.unwrap()],
        &NoDerivations,
    )
    .await;

    let mut probe = PgConnection::connect(&db.url(None)).await.unwrap();
    assert_eq!(
        dirtied(&mut probe, None).await,
        labels(&[
            "overlap",
            "no_end",
            "open",
            "start_boundary",
            "end_boundary"
        ])
    );
    // A batch can mix unrestricted lookups and touching requests for
    // different keys. The last stretch must not extend the earlier ones.
    let ask = |label: Option<&'static str>, start, end| {
        (
            NAME,
            AffectedRange {
                output_type: KIND,
                key_field: label.map(|value| ("label", value)),
                start: at(start),
                end: at(end),
            },
        )
    };
    let found = crate::output_ranges::affected_keys(
        &mut probe,
        vec![
            ask(None, 3, 3),
            ask(Some("no_end"), 10, 13),
            ask(Some("start_boundary"), 12, 13),
            ask(Some("future_open"), 12, 13),
            ask(Some("after"), 13, 36),
        ],
    )
    .await
    .unwrap();
    let names = found
        .into_iter()
        .map(|(_, key)| key["label"].as_str().unwrap().to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        names,
        labels(&["after", "before", "end_boundary", "no_end", "open"])
    );
}

/// What bounds an output with no end, and bounds recorded or asked in the
/// wrong order: a fence stands for a missing end, an end wins over a fence,
/// an unreadable end is no end, and an output or a question that ends before
/// it starts is compared by the bounds it states.
#[devkit::test]
async fn fences_and_reversed_bounds_keep_their_meaning(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    let outputs = [
        ("fenced_before", json!({"start":at(0),"fence":at(5)})),
        ("fenced_across", json!({"start":at(0),"fence":at(12)})),
        (
            "ended_before_fence",
            json!({"start":at(0),"end":at(5),"fence":at(40)}),
        ),
        ("unreadable_end", json!({"start":at(0),"end":"soon"})),
        ("unreadable_start", json!({"start":"soon","end":at(40)})),
        ("reversed", json!({"start":at(14),"end":at(13)})),
        ("reversed_outside", json!({"start":at(40),"end":at(13)})),
    ]
    .into_iter()
    .map(|(label, mut payload)| {
        payload["label"] = json!(label);
        (json!({"label": label}), vec![event(KIND, payload)])
    })
    .collect();
    admit_computed(&mut conn, &computed(NAME, outputs)).await;
    let mut probe = PgConnection::connect(&db.url(None)).await.unwrap();
    assert_eq!(
        dirtied(&mut probe, None).await,
        labels(&["fenced_across", "unreadable_end", "reversed"])
    );
    // Asked from 20 back to 10: an output must start by 10 and end at or
    // after 20, as the bounds state.
    assert_eq!(
        dirtied(&mut probe, Some((20, 10))).await,
        labels(&["unreadable_end"])
    );
    assert_eq!(
        dirtied(&mut probe, Some((60, 0))).await,
        labels(&["unreadable_end"])
    );
}

/// A range is kept per key and live output: written when the output joins a
/// key, copied when an output already stored joins another key, unchanged
/// when a recompute repeats it, and dropped for every key when the output is
/// archived.
#[devkit::test]
async fn ranges_follow_membership_and_liveness(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    let output = event(KIND, json!({"label":"shared","start":at(10),"end":at(20)}));
    let rows = "SELECT key->>'label', extract(epoch FROM coverage_end - coverage_start)::bigint
                FROM derivation.outputs WHERE derivation = $1 AND coverage_start IS NOT NULL ORDER BY 1";
    let first = vec![(json!({"label":"first"}), vec![output.clone()])];
    assert_eq!(
        admit_computed(&mut conn, &computed(NAME, first.clone()))
            .await
            .admitted,
        1
    );
    let stored: Vec<(String, i64)> = sqlx::query_as(rows)
        .bind(NAME)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    assert_eq!(stored, [("first".to_owned(), 10)]);

    // The same reading again, under its key and then under another.
    for label in ["first", "second"] {
        let again = vec![(json!({"label": label}), vec![output.clone()])];
        let repeated = admit_computed(&mut conn, &computed(NAME, again)).await;
        assert_eq!((repeated.admitted, repeated.repeats), (0, 1));
    }
    let stored: Vec<(String, i64)> = sqlx::query_as(rows)
        .bind(NAME)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    assert_eq!(
        stored,
        [("first".to_owned(), 10), ("second".to_owned(), 10)]
    );
    let mut probe = PgConnection::connect(&db.url(None)).await.unwrap();
    assert_eq!(
        dirtied(&mut probe, None).await,
        labels(&["first", "second"])
    );

    crate::lifecycle::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![output.id],
        &NoDerivations,
    )
    .await;
    let (members, covered): (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(coverage_start) FROM derivation.outputs WHERE derivation = $1",
    )
    .bind(NAME)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!((members, covered), (2, 0));
    assert!(dirtied(&mut probe, None).await.is_empty());
    // Archival made both selections unavailable. A subsequent empty
    // computation must still withdraw its own accepted selection.
    admit_computed(
        &mut conn,
        &computed(NAME, vec![(json!({"label":"first"}), vec![])]),
    )
    .await;
    let selections: Vec<bool> = sqlx::query_scalar(
        "SELECT selected FROM derivation.outputs WHERE event_id = $1 ORDER BY key",
    )
    .bind(output.id.0)
    .fetch_all(&mut probe)
    .await
    .unwrap();
    assert_eq!(selections, [false, true]);
}

#[devkit::test]
async fn a_shared_output_retires_only_after_its_last_key_leaves(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    let mut probe = PgConnection::connect(&db.url(None)).await.unwrap();
    let a = json!({"label":"a"});
    let b = json!({"label":"b"});
    // Both plans compute the same original reading. Their offered event IDs
    // are independent, as they are when a runner computes each key.
    let selected = |key: &Value, original: &Event| {
        let mut result = original.clone();
        result.id = sinex_model::EventId::new();
        (key.clone(), vec![result])
    };
    let gone = |key: &Value| (key.clone(), Vec::new());
    for separate in [false, true] {
        let mut output = event(KIND, json!({"case":separate,"start":at(10),"end":at(20)}));
        output.source = NAME.into();
        let offered = if separate {
            vec![selected(&a, &output)]
        } else {
            vec![selected(&a, &output), selected(&b, &output)]
        };
        let first = admit_computed(&mut conn, &computed(NAME, offered)).await;
        let &[reading] = first.admitted_ids.as_slice() else {
            panic!("the plans admit one physical reading");
        };
        if separate {
            let repeated =
                admit_computed(&mut conn, &computed(NAME, vec![selected(&b, &output)])).await;
            assert_eq!((repeated.admitted, repeated.repeats), (0, 1));
        }
        for key in [&a, &b] {
            let rows = crate::derivations::outputs(&mut probe, NAME, key)
                .await
                .unwrap();
            assert_eq!(
                rows.iter().map(|event| event.id).collect::<Vec<_>>(),
                [reading]
            );
        }
        assert_eq!(dirtied(&mut probe, None).await, labels(&["a", "b"]));

        admit_computed(&mut conn, &computed(NAME, vec![gone(&a)])).await;
        assert!(
            crate::derivations::outputs(&mut probe, NAME, &a)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            crate::derivations::outputs(&mut probe, NAME, &b)
                .await
                .unwrap()[0]
                .id,
            reading
        );
        assert_eq!(dirtied(&mut probe, None).await, labels(&["b"]));

        // Re-selecting the historical link recovers coverage from B without
        // creating a second physical reading.
        admit_computed(&mut conn, &computed(NAME, vec![selected(&a, &output)])).await;
        assert_eq!(dirtied(&mut probe, None).await, labels(&["a", "b"]));
        if separate {
            admit_computed(&mut conn, &computed(NAME, vec![gone(&a)])).await;
            let mut empty_b = computed(NAME, vec![gone(&b)]);
            let BatchKind::Derived { scope, .. } = &mut empty_b.kind else {
                unreachable!();
            };
            scope["keys"]["replaces_at_most"] = json!(0);
            let mut tx = conn.begin().await.unwrap();
            let refused = tx.admit(&empty_b, &Ranges).await.unwrap_err();
            assert!(matches!(refused, crate::Error::ArchiveFirst(ids) if ids == [reading.0]));
            tx.rollback().await.unwrap();

            // Another key selects the reading before the bounded archive
            // transaction can apply the original candidate list.
            admit_computed(&mut conn, &computed(NAME, vec![selected(&a, &output)])).await;
            let bounded = Batch {
                run: empty_b.run,
                kind: BatchKind::Derived {
                    derivation: NAME.into(),
                    scope: DerivedScope::Archive {
                        outputs: vec![reading.0],
                        replacing: vec![(b.clone(), 0)],
                        switch: None,
                    }
                    .to_value(),
                },
                records: vec![],
                archive: vec![],
            };
            admit_computed(&mut conn, &bounded).await;
            assert_eq!(dirtied(&mut probe, None).await, labels(&["a"]));
        }
        admit_computed(&mut conn, &computed(NAME, vec![gone(&a), gone(&b)])).await;
        let (retained_memberships, archived): (i64, bool) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM derivation.outputs WHERE event_id = $1),
                    EXISTS (SELECT 1 FROM audit.archived WHERE event_id = $1)",
        )
        .bind(reading.0)
        .fetch_one(&mut probe)
        .await
        .unwrap();
        assert_eq!((retained_memberships, archived), (2, true));
        assert!(dirtied(&mut probe, None).await.is_empty());
    }
}

/// Rows the two lookup statements read from the range table, from their plans.
async fn rows_read(conn: &mut PgConnection) -> (f64, f64) {
    fn read(node: &Value) -> f64 {
        let own = if node["Relation Name"] == "outputs" {
            (node["Actual Rows"].as_f64().unwrap()
                + node["Rows Removed by Filter"].as_f64().unwrap_or(0.0)
                + node["Rows Removed by Index Recheck"]
                    .as_f64()
                    .unwrap_or(0.0))
                * node["Actual Loops"].as_f64().unwrap()
        } else {
            0.0
        };
        own + node["Plans"]
            .as_array()
            .map_or(0.0, |plans| plans.iter().map(read).sum())
    }
    let overlapping: Value = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) {}",
        include_str!("../../output_ranges/affected_keys.sql")
    ))
    .bind(vec![NAME.to_owned()])
    .bind(vec![KIND.to_owned()])
    .bind(vec![at(1_000).0])
    .bind(vec![at(1_025).0])
    .bind(vec![None::<Value>])
    .persistent(false)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    let open: Value = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE,FORMAT JSON,TIMING OFF) {}",
        include_str!("../../output_ranges/open_keys.sql")
    ))
    .bind(NAME)
    .bind(KIND)
    .bind(at(1_025).0)
    .bind(None::<Value>)
    .persistent(false)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    (read(&overlapping[0]["Plan"]), read(&open[0]["Plan"]))
}

/// The lookup reads the ended outputs that overlap the asked range and one
/// open output per key that has any, the same number whether the derivation
/// has stored a few thousand outputs or sixteen times as many.
#[devkit::test]
async fn the_lookup_reads_what_overlaps_however_much_is_stored(db: devkit::pg::TestDatabase) {
    use sqlx::Executor;
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    // Output `n` is one of sixteen keys' outputs. The odd ones cover ten
    // seconds from second `10 n`, so three or fewer overlap any 25 seconds;
    // the even ones are open.
    let store = "INSERT INTO derivation.outputs (derivation, key, event_id, coverage_type, coverage_start, coverage_end)
        SELECT $1, jsonb_build_object('label', n % 16), uuidv7(), $2,
               $3::timestamptz + n * interval '10 seconds',
               CASE WHEN n % 2 = 1 THEN $3::timestamptz + n * interval '10 seconds' + interval '10 seconds' END
        FROM generate_series($4::bigint, $5::bigint) n";
    let mut read = Vec::new();
    for (from, through) in [(1, 4_096), (4_097, 65_536)] {
        sqlx::query(store)
            .bind(NAME)
            .bind(KIND)
            .bind(at(0).0)
            .bind(from)
            .bind(through)
            .execute(&mut conn)
            .await
            .unwrap();
        conn.execute("VACUUM (ANALYZE) derivation.outputs")
            .await
            .unwrap();
        read.push(rows_read(&mut conn).await);
    }
    let (overlapping, open) = read[0];
    assert!(
        (1.0..=3.0).contains(&overlapping),
        "{overlapping} ended outputs read for 25 seconds"
    );
    assert!(
        (8.0..=9.0).contains(&open),
        "{open} open outputs read for the eight keys that have one"
    );
    assert_eq!(read[1], read[0], "sixteen times the stored outputs");

    let mut tx = conn.begin().await.unwrap();
    let payload = json!({"asked": [1_000, 1_025]});
    derived::mark_inputs_dirty(
        &mut tx,
        &[KeyInput {
            id: uuid::Uuid::nil(),
            event_type: "synthetic.trigger",
            ts_orig: None,
            payload: &payload,
        }],
        2,
        &Ranges,
    )
    .await
    .unwrap();
    let dirty: i64 =
        sqlx::query_scalar("SELECT count(*) FROM derivation.dirty WHERE derivation=$1")
            .bind(NAME)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    // The eight even keys by an open output that started by second 1025, and
    // the keys of outputs 99 and 101, which cover 990 to 1000 and 1010 to 1020.
    assert_eq!(dirty, 8 + 2);
    tx.rollback().await.unwrap();
}

/// An interval predicate can depend on a reading without citing it, e.g.
/// evidence that disqualifies a candidate. Its range cannot be recovered
/// from a skeleton. Retain only the offered keys that acquired coverage.
#[devkit::test]
async fn a_concurrent_tombstone_cannot_hide_a_range_change(db: devkit::pg::TestDatabase) {
    use sinex_model::lifecycle::Act;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    let input = event("synthetic.other_interval", json!({"asked":[12,15]}));
    let position = admit_one(&mut conn, &batch(vec![input.clone()]))
        .await
        .commit_seq
        .unwrap()
        .1;
    for act in [Act::Archive, Act::Tombstone] {
        assert!(matches!(
            crate::lifecycle::move_events(&mut conn, act, vec![input.id], &NoDerivations).await,
            crate::lifecycle::Ended::Ok { .. }
        ));
    }
    let head = crate::query::current_seq(&mut conn).await.unwrap();
    let mut offer = computed(
        NAME,
        vec![
            (
                json!("new"),
                vec![event(KIND, json!({"start":at(10),"end":at(20)}))],
            ),
            (json!("empty"), vec![]),
        ],
    );
    let BatchKind::Derived { scope, .. } = &mut offer.kind else {
        unreachable!()
    };
    scope["keys"]["position"] = json!(position);
    admit_computed(&mut conn, &offer).await;
    let dirty: Vec<(Value, i64)> =
        sqlx::query_as("SELECT key,last_dirty_seq FROM derivation.dirty WHERE derivation=$1")
            .bind(NAME)
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(dirty, vec![(json!("new"), head)]);
}
