//! Admission rules: one live reading per location and key; newer replaces, older
//! suppresses; events and progress commit together. Run against a real
//! database. The lifecycle tests are in `crate::lifecycle`.
use super::*;
use proptest::prelude::*;
use serde_json::json;
use sinex_model::event_types::{CommandExecuted, CommandImported};
use sinex_model::{
    Class, InputRef, MaterialId, ObservationFacts, OperationId, Origin, ReadingOrder,
    RecordLocation, RunId,
};
use sinex_model::{RecordOutcome, RevisionChange, SourceProgress, Timestamp};
use sqlx::Connection;
use std::collections::BTreeMap;

fn keyed(source: &str, key: u8, content: u8, order: i64) -> Event {
    let command = format!("cmd-{content}");
    Event::build(
        &CommandExecuted {
            native_id: format!("k{key}"),
            command: command.clone(),
            cwd: "/".into(),
            session: "s".into(),
            hostname: "h".into(),
            started_at: Timestamp::from_unix_secs(1_700_000_000 + i64::from(key)).unwrap(),
            duration_ns: Some(1),
            exit_code: Some(0),
            deleted_at: None,
            author: None,
            intent: None,
            shell: None,
            extra: Default::default(),
        },
        source,
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(order),
        *blake3::hash(command.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn batch(events: Vec<Event>) -> Batch {
    Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    }
}

async fn admit_one(conn: &mut crate::AdmissionContext, b: &Batch) -> Outcome {
    let mut tx = conn.begin().await.unwrap();
    let out = match b.kind {
        BatchKind::Source(_) | BatchKind::Ingress(_) => tx.admit(b, &NoDerivations).await,
        _ => tx.admit_fixture(b, &NoDerivations).await,
    }
    .unwrap();
    tx.commit().await.unwrap();
    out
}

async fn live(conn: &mut PgConnection, source: &str) -> BTreeMap<String, String> {
    sqlx::query!(
        r#"SELECT e.payload->>'native_id' AS "k!", e.payload->>'command' AS "c!"
           FROM core.live_equivalence l JOIN core.events e ON e.id = l.event_id WHERE l.source = $1"#,
        source
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap()
    .into_iter()
    .map(|r| (r.k, r.c))
    .collect()
}

/// The content hash `keyed` gives a reading.
fn content_hash(c: u8) -> [u8; 32] {
    *blake3::hash(format!("cmd-{c}").as_bytes()).as_bytes()
}

/// The admission rules, written plainly, as the oracle: per key, the reading
/// with the greatest (reading order, content hash) wins, within a batch and
/// against the live reading; equal content is a repeat.
fn model(batches: &[Vec<(u8, u8, i64)>]) -> BTreeMap<String, (u8, i64)> {
    let mut live: BTreeMap<String, (u8, i64)> = BTreeMap::new();
    // A confirmation can change the winning order without changing the
    // reading. The final content is independent of transaction boundaries.
    for &(k, c, o) in batches.iter().flatten() {
        let best = live.entry(format!("k{k}")).or_insert((c, o));
        if (o, content_hash(c)) > (best.1, content_hash(best.0)) {
            *best = (c, o);
        }
    }
    live
}

fn reading() -> impl Strategy<Value = (u8, u8, i64)> {
    (0u8..4, 0u8..3, 0i64..8)
}

#[devkit::test(multi_thread)]
async fn newer_replaces_older_suppresses_one_live_per_key() {
    // Property cases block on this runtime from proptest's thread, so the
    // test needs a multi-threaded runtime and takes its database directly.
    let db = devkit::pg::test_database().unwrap();
    let conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let conn = tokio::sync::Mutex::new(conn);
    let cases = std::sync::Mutex::new(0u32);
    let rt = tokio::runtime::Handle::current();
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases: 48,
        ..Default::default()
    });
    runner
        .run(
            &prop::collection::vec(prop::collection::vec(reading(), 1..6), 1..5),
            |batches| {
                let n = {
                    let mut g = cases.lock().unwrap();
                    *g += 1;
                    *g
                };
                let source = format!("source-{n}");
                let got = tokio::task::block_in_place(|| {
                    rt.block_on(async {
                        let mut conn = conn.lock().await;
                        for b in &batches {
                            let events = b
                                .iter()
                                .map(|(k, c, o)| keyed(&source, *k, *c, *o))
                                .collect();
                            admit_one(&mut conn, &batch(events)).await;
                        }
                        live(&mut conn, &source).await
                    })
                });
                let want: BTreeMap<String, String> = model(&batches)
                    .into_iter()
                    .map(|(k, (c, _))| (k, format!("cmd-{c}")))
                    .collect();
                prop_assert_eq!(got, want);
                Ok(())
            },
        )
        .unwrap();
}

/// Ties on reading order are decided by content, never by arrival: the same
/// readings admitted one batch each in either order, or together in either
/// order, leave the same live readings.
#[devkit::test]
async fn equal_reading_orders_are_decided_by_content_not_arrival(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let readings = [(0u8, 1u8, 5i64), (0, 2, 5), (1, 0, 3), (1, 2, 3), (1, 1, 3)];
    let mut outcomes = Vec::new();
    for (n, plan) in [
        "separate",
        "separate-reversed",
        "together",
        "together-reversed",
    ]
    .iter()
    .enumerate()
    {
        let source = format!("tie-{n}");
        let mut ordered: Vec<_> = readings.to_vec();
        if plan.ends_with("reversed") {
            ordered.reverse();
        }
        let events: Vec<Event> = ordered
            .iter()
            .map(|(k, c, o)| keyed(&source, *k, *c, *o))
            .collect();
        if plan.starts_with("separate") {
            for e in events {
                admit_one(&mut conn, &batch(vec![e])).await;
            }
        } else {
            admit_one(&mut conn, &batch(events)).await;
        }
        outcomes.push(live(&mut conn, &source).await);
    }
    assert!(
        outcomes.windows(2).all(|w| w[0] == w[1]),
        "arrival decided a tie: {outcomes:#?}"
    );
    let want: BTreeMap<String, String> = model(&[readings.to_vec()])
        .into_iter()
        .map(|(k, (c, _))| (k, format!("cmd-{c}")))
        .collect();
    assert_eq!(outcomes[0], want);
}

#[devkit::test]
async fn replaced_readings_are_archived_with_their_successor(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let first = keyed("s", 1, 1, 1);
    admit_one(&mut conn, &batch(vec![first.clone()])).await;
    let second = keyed("s", 1, 2, 2);
    let out = admit_one(&mut conn, &batch(vec![second.clone()])).await;
    assert_eq!((out.admitted, out.replaced), (1, 1));
    let archived = sqlx::query!(
        r#"SELECT reason AS "reason!", replaced_by FROM audit.archived WHERE event_id = $1"#,
        first.id.0
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(archived.reason, "newer_reading");
    assert_eq!(archived.replaced_by, Some(second.id.0));
    let repeat = admit_one(&mut conn, &batch(vec![keyed("s", 1, 2, 3)])).await;
    assert_eq!((repeat.admitted, repeat.repeats), (0, 1));
    let older = admit_one(&mut conn, &batch(vec![keyed("s", 1, 3, 0)])).await;
    assert_eq!((older.admitted, older.older), (0, 1));
}

fn watched(title: Option<&str>, order: i64) -> Event {
    let payload = sinex_model::event_types::account::VideoWatched {
        service: "youtube".into(),
        video_id: Some("v1".into()),
        watched_at: Timestamp::from_unix_secs(1_700_000_000).unwrap(),
        url: Some("https://www.youtube.com/watch?v=v1".into()),
        title: title.map(str::to_owned),
        channel: title.map(|_| "Chan".to_owned()),
        channel_url: None,
        products: vec![],
        details: vec![order.to_string()],
    };
    Event::build(
        &payload,
        "youtube",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(order),
        *blake3::hash(format!("{title:?}{order}").as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

#[devkit::test]
async fn a_newer_reading_keeps_known_fields_it_leaves_unknown(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_one(&mut conn, &batch(vec![watched(Some("A talk"), 1)])).await;
    // The later export dropped the title and channel of a deleted video.
    let out = admit_one(&mut conn, &batch(vec![watched(None, 2)])).await;
    assert_eq!((out.admitted, out.replaced), (1, 1));
    let live = sqlx::query!(
        r#"SELECT e.payload->>'title' AS title, e.payload->>'channel' AS channel,
                  e.payload->'details'->>0 AS details
           FROM core.live_equivalence l JOIN core.events e ON e.id = l.event_id
           WHERE l.source = 'youtube'"#
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(live.title.as_deref(), Some("A talk"));
    assert_eq!(live.channel.as_deref(), Some("Chan"));
    assert_eq!(
        live.details.as_deref(),
        Some("2"),
        "the rest is the newer reading"
    );
}

#[devkit::test]
async fn location_keyed_records_are_one_live_reading_and_never_replaced(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let material = MaterialId::new();
    let at = |record_offset: u64, change: &str, order: i64| {
        Event::build(
            &sinex_model::event_types::machine::FileChanged {
                received_at: Timestamp::from_unix_secs(1).unwrap(),
                change: change.into(),
                path: Some("/p".into()),
                path_hex: None,
                to: None,
                is_dir: None,
                note: None,
            },
            "file-watch",
            Origin::Record {
                location: RecordLocation {
                    material,
                    record_offset,
                },
                output_index: 0,
            },
            ReadingOrder(order),
            *blake3::hash(change.as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap()
    };
    let out = admit_one(&mut conn, &batch(vec![at(0, "a", 0), at(10, "a", 10)])).await;
    assert_eq!(
        out.admitted, 2,
        "the same change at two locations is two records"
    );
    let again = admit_one(&mut conn, &batch(vec![at(0, "a", 0), at(0, "changed", 5)])).await;
    assert_eq!(again.admitted, 0);
    let live: i64 = sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM core.live_locations"#)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(live, 2);
}

#[devkit::test]
async fn a_dropped_record_gets_a_removed_reading_once(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let location = RecordLocation {
        material: MaterialId::new(),
        record_offset: 2,
    };
    let read = Event::build(
        &CommandImported {
            command: "b".into(),
            hostname: "h".into(),
            started_at: Some(Timestamp::from_unix_secs(1_700_000_000).unwrap()),
            header_elapsed: Some(0),
            paths: vec![],
            n: 0,
        },
        "terminal.zsh",
        Origin::Record {
            location,
            output_index: 0,
        },
        ReadingOrder(2),
        *blake3::hash(b"b").as_bytes(),
        Class::Open,
    )
    .unwrap();
    admit_one(&mut conn, &batch(vec![read.clone()])).await;

    let mut dropped = batch(vec![]);
    dropped.archive.push(ArchiveRequest::RemovedAtSource {
        locations: vec![location],
    });
    let out = admit_one(&mut conn, &dropped).await;
    assert_eq!(out.replaced, 1, "{out:?}");
    let state: (String, String) = sqlx::query_as(
        "SELECT e.record_state, e.payload->>'command' FROM core.live_equivalence q
         JOIN core.events e ON e.id = q.event_id WHERE e.record_offset = 2",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(state, ("removed".into(), "b".into()));
    let archived: i64 =
        sqlx::query_scalar("SELECT count(*) FROM audit.archived WHERE event_id = $1")
            .bind(read.id.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(archived, 1, "the earlier reading is archived, not deleted");

    // Reported again: already removed, nothing new.
    let again = admit_one(&mut conn, &dropped).await;
    assert_eq!((again.admitted, again.replaced), (0, 0));
}

fn progress(cursor: i64) -> SourceProgress {
    SourceProgress {
        source: None,
        host: None,
        data_keys: Vec::new(),
        binding: "b".into(),
        input: InputRef {
            kind: "file".into(),
            locator: "/x".into(),
            host: "h".into(),
        },
        observation: ObservationFacts {
            changed: true,
            ..Default::default()
        },
        revision: RevisionChange::Appended,
        material: None,
        cursor: json!(cursor),
        carry: json!({}),
        memory: None,
    }
}

#[devkit::test]
async fn unchanged_position_fields_keep_their_external_storage(db: devkit::pg::TestDatabase) {
    async fn chunks(conn: &mut PgConnection) -> (i64, i64, i64) {
        sqlx::query_as(
            "SELECT pg_column_toast_chunk_id(cursor)::bigint, pg_column_toast_chunk_id(carry)::bigint,
                    committed_seq FROM raw.positions WHERE binding = 'b'",
        )
        .fetch_one(conn)
        .await
        .unwrap()
    }

    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut p = progress(0);
    let values: Vec<_> = (0..8192).collect();
    p.cursor = json!({"refs": values, "offset": 1.0});
    p.carry = json!({"pending": values});
    write::save_position(&mut conn, &p).await.unwrap();
    let (cursor, carry, seq) = chunks(&mut conn).await;

    let out = admit_one(&mut conn, &batch(vec![keyed("s", 1, 1, 1)])).await;
    let head = out.commit_seq.unwrap().1;
    assert!(head > seq);
    write::save_position(&mut conn, &p).await.unwrap();
    assert_eq!(chunks(&mut conn).await, (cursor, carry, head));

    p.cursor["offset"] = json!(1);
    write::save_position(&mut conn, &p).await.unwrap();
    let (next, kept, _) = chunks(&mut conn).await;
    assert_ne!(cursor, next);
    assert_eq!(carry, kept);

    p.carry = json!({});
    write::save_position(&mut conn, &p).await.unwrap();
    assert_eq!(
        crate::positions::load(&mut conn, "b").await.unwrap(),
        Some((p.cursor, p.carry))
    );
}

#[devkit::test]
async fn events_and_progress_commit_together(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut good = batch(vec![keyed("s", 1, 1, 1)]);
    good.kind = BatchKind::Source(Box::new(progress(10)));
    crate::fixtures::register(&mut conn, good.events())
        .await
        .unwrap();
    admit_one(&mut conn, &good).await;

    // A payload the database refuses (NUL inside jsonb) fails the whole batch:
    // neither its events nor its cursor are stored.
    let mut bad_event = keyed("s", 2, 1, 1);
    bad_event.payload["command"] = json!("a\u{0}b");
    let mut bad = batch(vec![keyed("s", 3, 1, 1), bad_event]);
    bad.kind = BatchKind::Source(Box::new(progress(20)));
    let mut tx = conn.begin().await.unwrap();
    assert!(tx.admit_fixture(&bad, &NoDerivations).await.is_err());
    tx.rollback().await.unwrap();

    let cursor = crate::positions::load(&mut conn, "b")
        .await
        .unwrap()
        .unwrap()
        .0;
    assert_eq!(cursor, json!(10));
    assert_eq!(live(&mut conn, "s").await.len(), 1);
}

#[devkit::test]
async fn commit_seq_is_dense_and_in_batch_order(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let events: Vec<Event> = (0..5).map(|k| keyed("s", k, 1, 1)).collect();
    let out = admit_one(&mut conn, &batch(events.clone())).await;
    assert_eq!(out.commit_seq, Some((1, 5)));
    let seqs = sqlx::query!("SELECT id, commit_seq FROM core.events ORDER BY commit_seq")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    let ids: Vec<_> = seqs.iter().map(|r| r.id).collect();
    assert_eq!(ids, events.iter().map(|e| e.id.0).collect::<Vec<_>>());
    let positions: Vec<_> = seqs.iter().map(|r| r.commit_seq).collect();
    assert_eq!(positions, (1..=5).collect::<Vec<i64>>());
}

struct ByDay;
impl DirtyKeys for ByDay {
    fn keys(&self, e: &KeyInput<'_>) -> Vec<(String, Value)> {
        e.ts_orig
            .map(|t| vec![("daily".to_string(), json!(t.date().to_string()))])
            .unwrap_or_default()
    }
}

#[devkit::test]
async fn admitted_and_archived_readings_mark_dirty_keys(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let events = vec![keyed("s", 1, 1, 1), keyed("s", 2, 1, 1)];
    let target = events[0].id;
    let mut tx = conn.begin().await.unwrap();
    let out = tx.admit_fixture(&batch(events), &ByDay).await.unwrap();
    tx.commit().await.unwrap();
    // One stored payload per event, so one key per event (docs/privacy.md:
    // "Stored payloads stay raw"; there is no second, transformed payload).
    assert_eq!(out.dirty_keys, 2, "each event marks its one input key");
    let n: i64 = sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM derivation.dirty WHERE derivation = 'daily'"#
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(n, 1, "both events fall on the same day");
    let (first, last): (i64, i64) = sqlx::query_as(
        "SELECT first_dirty_seq,last_dirty_seq FROM derivation.dirty WHERE derivation='daily'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let (_, last_position) = out.commit_seq.unwrap();
    assert_eq!(
        (first, last),
        (last_position, last_position),
        "the atomic batch first marks its key at the last completed position of every original and derived input"
    );
    let op = crate::lifecycle::begin(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        "test",
        sinex_model::lifecycle::Scope::Events {
            events: vec![target],
            query: None,
        },
    )
    .await
    .unwrap();
    let ended = crate::lifecycle::drive_on(&mut conn, &op, Default::default(), 16, &ByDay)
        .await
        .unwrap();
    assert!(
        matches!(ended, crate::lifecycle::Ended::Ok { .. }),
        "{ended:?}"
    );
    let changed: (i64, i64) = sqlx::query_as(
        "SELECT first_dirty_seq,last_dirty_seq FROM derivation.dirty WHERE derivation='daily'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let (archived_at, end_seq): (i64, Option<i64>) = sqlx::query_as(
        "SELECT a.archived_seq, o.end_seq FROM audit.archived a
         JOIN core.operations o ON o.id = a.operation_id WHERE a.event_id = $1",
    )
    .bind(target.0)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        (archived_at, end_seq),
        (last_position + 1, Some(last_position + 1)),
        "the one-batch archive takes the next position and ends there"
    );
    assert_eq!(changed.0, first, "archival preserves the first dirty mark");
    assert_eq!(
        changed.1, archived_at,
        "and advances the last one to its lifecycle position"
    );
}
#[devkit::test]
async fn dirty_keys_keep_each_derivation_and_advance_existing_keys(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let first = json!({"day": "2026-01-01"});
    let second = json!({"day": "2026-01-02"});
    let mut tx = conn.begin().await.unwrap();
    let offered = derived::mark_dirty(
        &mut tx,
        vec![
            ("daily".to_string(), first.clone()),
            ("daily".to_string(), first.clone()),
            ("hourly".to_string(), first.clone()),
            ("daily".to_string(), second.clone()),
        ],
        3,
    )
    .await
    .unwrap();
    assert_eq!(offered, 4);
    let offered = derived::mark_dirty(
        &mut tx,
        vec![
            ("daily".to_string(), first.clone()),
            ("daily".to_string(), first.clone()),
        ],
        7,
    )
    .await
    .unwrap();
    assert_eq!(offered, 2);
    let rows = sqlx::query!(
        "SELECT derivation, key, first_dirty_seq, last_dirty_seq FROM derivation.dirty ORDER BY derivation, key"
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    let actual: Vec<_> = rows
        .into_iter()
        .map(|r| (r.derivation, r.key, r.first_dirty_seq, r.last_dirty_seq))
        .collect();
    assert_eq!(
        actual,
        vec![
            ("daily".to_owned(), first.clone(), 3, 7),
            ("daily".to_owned(), second, 3, 3),
            ("hourly".to_owned(), first, 3, 3),
        ]
    );
    tx.rollback().await.unwrap();
    let count = sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM derivation.dirty"#)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

mod privacy;

#[devkit::test]
async fn untimed_zsh_occurrences_coexist_and_only_same_locations_repeat(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let first = MaterialId::new();
    let second = MaterialId::new();
    let make = |material, record_offset, timed: bool| {
        Event::build(
            &CommandImported {
                command: "pwd".into(),
                hostname: "h".into(),
                started_at: timed.then(|| Timestamp::from_unix_secs(10).unwrap()),
                header_elapsed: timed.then_some(0),
                paths: vec![],
                n: 0,
            },
            "zsh",
            Origin::Record {
                location: RecordLocation {
                    material,
                    record_offset,
                },
                output_index: 0,
            },
            ReadingOrder(record_offset as i64),
            [1; 32],
            Class::Open,
        )
        .unwrap()
    };
    let events = vec![
        make(first, 0, false),
        make(first, 4, false),
        make(second, 0, false),
        make(first, 8, true),
    ];
    assert!(
        events[..3]
            .iter()
            .all(|e| e.ts_orig.at.is_none() && e.equivalence_key.is_none())
    );
    assert!(events[3].equivalence_key.is_some());
    assert_eq!(admit_one(&mut conn, &batch(events)).await.admitted, 4);
    let repeated = admit_one(
        &mut conn,
        &batch(vec![
            make(first, 0, false),
            make(second, 0, false),
            make(second, 4, true),
        ]),
    )
    .await;
    assert_eq!(repeated.admitted, 0);
    assert_eq!(repeated.repeats, 3);
    let live: i64 = sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM core.live_locations"#)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(live, 3);
    let timed: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.live_equivalence WHERE source = 'zsh'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(timed, 1);
}

mod archive_history;
mod commit_order;
mod compressed;
mod delivery_order;
mod source_counts;

#[devkit::test]
async fn derived_outputs_require_committed_live_parents(db: devkit::pg::TestDatabase) {
    use sinex_model::{EventId, Origin};
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let parent = keyed("source", 1, 1, 1);
    admit_one(&mut conn, &batch(vec![parent.clone()])).await;
    for id in [EventId::new(), parent.id] {
        if id == parent.id {
            let op = crate::lifecycle::begin(
                &mut conn,
                sinex_model::lifecycle::Act::Archive,
                "test",
                sinex_model::lifecycle::Scope::Events {
                    events: vec![id],
                    query: None,
                },
            )
            .await
            .unwrap();
            crate::lifecycle::drive_on(&mut conn, &op, Default::default(), 16, &NoDerivations)
                .await
                .unwrap();
        }
        let mut child = keyed("derived", 2, 2, 1);
        child.origin = Origin::Derived { parents: vec![id] };
        let mut tx = conn.begin().await.unwrap();
        let result = tx.admit(&batch(vec![child]), &crate::NoDerivations).await;
        assert!(
            matches!(result, Err(crate::Error::Invalid(_))),
            "{result:?}"
        );
        tx.rollback().await.unwrap();
    }
}

/// Historical answers can cite readings that have already been replaced.
#[devkit::test]
async fn replacement_ends_the_liveness_of_the_old_reading(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let first = keyed("source", 1, 1, 1);
    admit_one(&mut conn, &batch(vec![first.clone()])).await;
    assert!(readings_live(&mut conn, &[first.id.0]).await.unwrap());

    let second = keyed("source", 1, 2, 2);
    admit_one(&mut conn, &batch(vec![second.clone()])).await;
    assert!(
        !readings_live(&mut conn, &[first.id.0]).await.unwrap(),
        "the replaced reading is archived"
    );
    assert!(readings_live(&mut conn, &[second.id.0]).await.unwrap());
}

mod kinds;

mod cache;
mod equivalence;
mod known_fields;
mod reads;

#[devkit::test]
fn outcomes_add_all_counts_positions_and_ids() {
    let first_id = sinex_model::EventId::new();
    let second_id = sinex_model::EventId::new();
    let mut total = Outcome::default();
    for (position, id) in [((5, 6), first_id), ((9, 12), second_id)] {
        total += Outcome {
            admitted: 2,
            repeats: 3,
            replaced: 4,
            older: 5,
            superseded: 7,
            superseded_input: 0,
            failures: 8,
            dirty_keys: 9,
            replay_archived: 10,
            removed_at_source: 11,
            commit_seq: Some(position),
            admitted_ids: vec![id],
            registered_kinds: vec![],
            timings: [("stage", std::time::Duration::from_millis(1))].into(),
        };
    }
    total += Outcome::default();
    assert_eq!(
        total,
        Outcome {
            admitted: 4,
            repeats: 6,
            replaced: 8,
            older: 10,
            superseded: 14,
            superseded_input: 0,
            failures: 16,
            dirty_keys: 18,
            replay_archived: 20,
            removed_at_source: 22,
            commit_seq: Some((5, 12)),
            admitted_ids: vec![first_id, second_id],
            registered_kinds: vec![],
            timings: [("stage", std::time::Duration::from_millis(2))].into(),
        }
    );
}

mod citations;
#[path = "../../tests/support/source.rs"]
mod synthetic;

fn producer_offer(name: &str, event: Event, assign: bool) -> Batch {
    let producer = event.source.clone();
    let assign_orders = if assign { vec![event.id] } else { vec![] };
    let material = synthetic::progress(event.location().unwrap().0.material, b"synthetic");
    let mut batch = batch(vec![event]);
    batch.kind = BatchKind::Ingress(Box::new(sinex_model::IngressFrame {
        body: Default::default(),
        built_in_source: None,
        source_fingerprint: None,
        host: None,
        family: None,
        write_kind_prefixes: vec![],
        assign_orders,
        producer,
        frame: name.into(),
        material: Some(material),
        refusal: None,
        declarations: vec![],
        source: None,
        event_types: vec![],
        replace: None,
    }));
    batch
}

#[devkit::test]
async fn assigned_order_retry_and_rollback_share_the_admission_transaction(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ingress =
        |name: &str, content: u8| producer_offer(name, keyed("atuin", 1, content, 0), true);
    let first = ingress("first", 1);
    let mut tx = conn.begin().await.unwrap();
    let admitted = tx.admit(&first, &NoDerivations).await.unwrap();
    let duplicate = tx.admit(&first, &NoDerivations).await.unwrap();
    assert_eq!(admitted.admitted_ids, duplicate.admitted_ids);
    assert_eq!(admitted.commit_seq, duplicate.commit_seq);
    tx.commit().await.unwrap();
    let rolled_back = ingress("rolled-back", 2);
    let mut tx = conn.begin().await.unwrap();
    tx.admit(&rolled_back, &NoDerivations).await.unwrap();
    drop(tx);
    let final_batch = ingress("final", 3);
    admit_one(&mut conn, &final_batch).await;
    let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
    let orders = sqlx::query_scalar!(
        "SELECT reading_order FROM core.events WHERE source='atuin' ORDER BY commit_seq"
    )
    .fetch_all(&mut read)
    .await
    .unwrap();
    assert_eq!(orders, vec![0, 1]);
    let frames =
        sqlx::query_scalar!("SELECT count(*) FROM core.ingress_frames WHERE frame='rolled-back'")
            .fetch_one(&mut read)
            .await
            .unwrap();
    assert_eq!(frames, Some(0));
}

/// Admitted and refused frames are recorded as typed outcomes that decode
/// from their real rows, and an identical retry answers from the stored counts.
#[devkit::test]
async fn stored_frame_outcome_decodes(db: devkit::pg::TestDatabase) {
    use crate::commit_log::{FrameOutcome, FrameResult};
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let frame = |name: &str, refusal: Option<(sinex_model::FrameRefusal, String)>| {
        let event = keyed("atuin", 1, 1, 0);
        let mut batch = batch(if refusal.is_some() {
            vec![]
        } else {
            vec![event.clone()]
        });
        batch.kind = BatchKind::Ingress(Box::new(sinex_model::IngressFrame {
            body: sinex_model::FrameBody {
                hash: Some(format!("blake3:{name}")),
                length: Some(20),
            },
            built_in_source: None,
            source_fingerprint: None,
            host: None,
            family: None,
            write_kind_prefixes: vec![],
            assign_orders: vec![event.id],
            producer: "atuin".into(),
            frame: name.into(),
            material: refusal
                .is_none()
                .then(|| synthetic::progress(event.location().unwrap().0.material, b"synthetic")),
            refusal,
            declarations: vec![],
            source: Some("atuin".into()),
            event_types: vec!["shell.command".into()],
            replace: None,
        }));
        batch
    };
    let admitted = frame("admitted", None);
    let first = admit_one(&mut conn, &admitted).await;
    let refused = frame(
        "refused",
        Some((sinex_model::FrameRefusal::Content, "bad reading".into())),
    );
    admit_one(&mut conn, &refused).await;
    let mut tx = conn.begin().await.unwrap();
    let retried = tx.admit(&admitted, &NoDerivations).await.unwrap();
    drop(tx);
    assert_eq!(retried.counts(), first.counts());
    assert_eq!(retried.commit_seq, first.commit_seq);
    assert_eq!(retried.admitted_ids, first.admitted_ids);
    let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
    let stored = crate::commit_log::frames(
        &mut read,
        "atuin",
        &["admitted".to_owned(), "refused".to_owned()],
    )
    .await
    .unwrap();
    let outcomes: Vec<_> = stored
        .iter()
        .map(|row| {
            (
                row.frame.as_str(),
                row.outcome.0.clone(),
                row.refusal.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        vec![
            (
                "admitted",
                FrameOutcome {
                    body: sinex_model::FrameBody {
                        hash: Some("blake3:admitted".into()),
                        length: Some(20)
                    },
                    result: FrameResult::Admitted {
                        counts: first.counts(),
                        commit_range: first.commit_seq,
                    },
                },
                None,
            ),
            (
                "refused",
                FrameOutcome {
                    body: sinex_model::FrameBody {
                        hash: Some("blake3:refused".into()),
                        length: Some(20)
                    },
                    result: FrameResult::Refused {
                        kind: sinex_model::FrameRefusal::Content,
                        failures: 0,
                        source: Some("atuin".into()),
                        event_types: vec!["shell.command".into()],
                    },
                },
                Some("bad reading"),
            ),
        ]
    );
    assert_eq!(first.counts().admitted, 1);
}

mod output_ordinals;
mod registration;

#[devkit::test]
async fn built_in_sources_keep_labels_and_transport_provenance_on_first_insert(
    db: devkit::pg::TestDatabase,
) {
    let mut catalog = PgConnection::connect(&db.url(None)).await.unwrap();
    let kind = sinex_model::event_types::declarations()
        .iter()
        .find(|kind| kind.kind.name == "command.executed")
        .unwrap();
    let declarations =
        ["machine.first", "machine.second"].map(|name| sinex_model::SourceDeclaration {
            source: sinex_model::SourceRef {
                name: name.into(),
                version: 7,
            },
            family: "sinex".into(),
            kinds: vec![kind.clone()],
        });
    crate::source_declarations::register(&mut catalog, &declarations)
        .await
        .unwrap();
    crate::source_declarations::register(&mut catalog, &declarations)
        .await
        .unwrap();
    let mut conflicting = declarations[0].clone();
    conflicting.kinds[0].kind.version += 1;
    assert!(
        crate::source_declarations::register(&mut catalog, &[conflicting])
            .await
            .is_err()
    );
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut offered = Vec::new();
    for (index, declaration) in declarations.iter().enumerate() {
        let mut b = batch(vec![keyed(&declaration.source.name, 1, 1, 0)]);
        let material_id = match &b.events().next().unwrap().origin {
            Origin::Record { location, .. } => location.material,
            _ => unreachable!(),
        };
        b.kind = BatchKind::Ingress(Box::new(sinex_model::IngressFrame {
            body: Default::default(),
            built_in_source: Some(declaration.source.clone()),
            source_fingerprint: Some(declaration.fingerprint()),
            host: Some("attested-host".into()),
            family: Some("sinex".into()),
            write_kind_prefixes: vec!["command".into()],
            assign_orders: vec![],
            producer: "one-credential".into(),
            frame: format!("source-{index}"),
            material: Some(SourceProgress {
                source: Some(declaration.source.clone()),
                host: Some("attested-host".into()),
                binding: declaration.source.name.clone(),
                data_keys: vec![],
                input: InputRef {
                    kind: "file".into(),
                    locator: format!("/synthetic/{index}"),
                    host: "declared-host".into(),
                },
                observation: ObservationFacts {
                    changed: true,
                    ..Default::default()
                },
                revision: RevisionChange::Snapshot,
                material: Some(sinex_model::MaterialRef {
                    id: material_id,
                    input: None,
                    blob: format!("blake3:{}", blake3::hash(b"synthetic").to_hex()),
                    length: 9,
                    part_index: 0,
                    previous_part: None,
                    parser: "synthetic".into(),
                    parser_version: 7,
                    manifest: Default::default(),
                }),
                cursor: Value::Null,
                carry: Value::Null,
                memory: None,
            }),
            refusal: None,
            declarations: vec![],
            source: Some(declaration.source.name.clone()),
            event_types: vec!["command.executed".into()],
            replace: None,
        }));
        let first = admit_one(&mut writer, &b).await;
        let retry = admit_one(&mut writer, &b).await;
        assert_eq!(first.admitted_ids, retry.admitted_ids);
        assert_eq!(first.admitted, 1);
        offered.push(b);
    }
    type AdmissionRow = (
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<String>,
        Option<i64>,
    );
    let rows:Vec<AdmissionRow>=sqlx::query_as("SELECT source,producer_family,producer_identity,producer_host,source_version,source_fingerprint,producer_frame FROM core.events ORDER BY source").fetch_all(&mut catalog).await.unwrap();
    assert_eq!(rows.len(), 2);
    for (row, declaration) in rows.iter().zip(&declarations) {
        assert_eq!(row.0, declaration.source.name);
        assert_eq!(row.1.as_deref(), Some("sinex"));
        assert_eq!(row.2.as_deref(), Some("one-credential"));
        assert_eq!(row.3.as_deref(), Some("attested-host"));
        assert_eq!(row.4, Some(7));
        assert_eq!(row.5.as_deref(), Some(declaration.fingerprint().as_str()));
        let number = row.6.unwrap();
        let matching:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM core.ingress_frames WHERE number=$1 AND source_name=$2 AND producer_host='attested-host')").bind(number).bind(&declaration.source.name).fetch_one(&mut catalog).await.unwrap();
        assert!(matching);
    }
    let mut false_label = offered[0].clone();
    let BatchKind::Ingress(frame) = &mut false_label.kind else {
        unreachable!()
    };
    frame.frame = "false-label".into();
    frame.built_in_source = Some(declarations[1].source.clone());
    frame.source_fingerprint = Some(declarations[1].fingerprint());
    let mut tx = writer.begin().await.unwrap();
    assert!(tx.admit(&false_label, &NoDerivations).await.is_err());
    drop(tx);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.ingress_frames")
            .fetch_one(&mut catalog)
            .await
            .unwrap(),
        2
    );
    assert!(
        sqlx::query("UPDATE core.events SET producer_host='forged'")
            .execute(&mut catalog)
            .await
            .is_err(),
        "provenance never needs an event update exception"
    );
}

mod classification;

#[devkit::test]
async fn private_stage_discards_payloads_at_commit_and_reopens_from_template(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut writer = crate::AdmissionContext::connect(&url).await.unwrap();
    let first = keyed("private-stage", 1, 1, 1);
    let mut tx = writer.begin().await.unwrap();
    assert_eq!(
        tx.admit_fixture(&batch(vec![first]), &NoDerivations)
            .await
            .unwrap()
            .admitted,
        1
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_temp.admission_stage")
        .fetch_one(tx.connection())
        .await
        .unwrap();
    assert_eq!(count, 1);
    tx.commit().await.unwrap();
    for table in ["pg_temp.admission_stage", "core.admission_stage"] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
            .fetch_one(&mut *writer)
            .await
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
    writer.close().await.unwrap();
    let mut next = crate::AdmissionContext::connect(&url).await.unwrap();

    assert_eq!(
        admit_one(&mut next, &batch(vec![keyed("private-stage", 2, 1, 1)]))
            .await
            .admitted,
        1
    );
}

mod reading_orders;

impl crate::AdmissionTransaction<'_> {
    /// Tests of later processing supply synthetic readings without an
    /// acquisition. Register their inputs before using normal admission.
    pub(crate) async fn admit_fixture(
        &mut self,
        batch: &Batch,
        keys: &dyn DirtyKeys,
    ) -> Result<Outcome> {
        crate::fixtures::register(self.connection(), batch.events()).await?;
        self.admit(batch, keys).await
    }
}
