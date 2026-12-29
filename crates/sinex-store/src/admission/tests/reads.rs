//! A key's recorded reads are replaced with its outputs, and a changed input
//! marks the keys whose spans it touches: by start, or by the time an
//! interval reaches, narrowed by payload fields, or among unknown times.
use super::*;
use sinex_model::EventPayload;
use sinex_model::batch::{ComputedKey, ReadMark};
use sinex_model::derivation::{Kind, Read, Span};
use std::collections::BTreeSet;
use uuid::Uuid;

const NAME: &str = "fixture.reads";
/// An instant read by its event time, which its payload's start records.
const KIND: &str = CommandExecuted::EVENT_TYPE;
/// The schemaless type of outputs whose selection the membership test follows.
const OUTPUT: &str = "synthetic.output";
/// A declared interval kind: it reaches to its `ended_at`, or stays open.
const INTERVAL: &str = "activity.window";

fn at(second: i64) -> Timestamp {
    Timestamp::from_unix_secs(1_700_000_000 + second).unwrap()
}

/// Admission reads every kind; no key function names a key.
struct Reads;
impl DirtyKeys for Reads {
    fn input_types(&self, _: &str) -> &'static [&'static str] {
        &[KIND]
    }
    fn keys(&self, _: &KeyInput<'_>) -> Vec<(String, Value)> {
        vec![]
    }
}

fn between(kind: Kind, from: Option<i64>, until: Option<i64>, overlap: bool) -> Read {
    Read {
        kind,
        span: Span::Between {
            from: from.map(at),
            until: until.map(at),
            overlap,
        },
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

/// A command of `scope` (its session) started at `second`.
fn instant(second: i64, scope: &str) -> Event {
    let mut e = keyed("synthetic", (second.rem_euclid(200)) as u8, 0, 1);
    let mut payload: CommandExecuted = e.payload_as().unwrap();
    payload.native_id = format!("{scope}-{second}");
    payload.session = scope.into();
    payload.started_at = at(second);
    payload.duration_ns = None;
    e = Event::build(
        &payload,
        "synthetic",
        e.origin,
        ReadingOrder(1),
        *blake3::hash(payload.native_id.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap();
    e
}

/// A batch of `derivation` that computes each key to its outputs and reads.
fn computed(derivation: &str, keys: Vec<(Value, Vec<Event>, Vec<Read>)>) -> Batch {
    computed_at(derivation, keys, 0, None)
}

fn computed_at(
    derivation: &str,
    keys: Vec<(Value, Vec<Event>, Vec<Read>)>,
    position: i64,
    replaces_at_most: Option<usize>,
) -> Batch {
    let (scopes, records) = keys
        .into_iter()
        .map(|(key, events, reads)| {
            (
                ComputedKey {
                    key,
                    dirty_seq: 0,
                    wait: None,
                    reads,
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
                position,
                keys: scopes,
                read: ReadMark::default(),
                replaces_at_most,
            },
        },
        records,
        archive: vec![],
    }
}

async fn admit(conn: &mut crate::AdmissionContext, batch: &Batch) -> Outcome {
    let mut tx = conn.begin().await.unwrap();
    let out = tx.admit_fixture(batch, &Reads).await.unwrap();
    tx.commit().await.unwrap();
    out
}

async fn declare_kinds(conn: &mut crate::AdmissionContext) {
    let declarations = vec![sinex_model::KindDeclaration::schemaless(
        sinex_model::KindRef {
            name: OUTPUT.into(),
            version: 1,
        },
        "synthetic".into(),
        Some(sinex_model::event_types::RecallClass::Act),
    )];
    sinex_schema::kinds::register(conn, "synthetic", &declarations)
        .await
        .unwrap();
}

async fn dirty(conn: &mut PgConnection) -> BTreeSet<String> {
    let keys: Vec<Value> =
        sqlx::query_scalar("SELECT key FROM derivation.dirty WHERE derivation = $1")
            .bind(NAME)
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    sqlx::query("DELETE FROM derivation.dirty")
        .execute(&mut *conn)
        .await
        .unwrap();
    keys.into_iter()
        .map(|key| key.as_str().unwrap().to_owned())
        .collect()
}

fn labels(labels: &[&str]) -> BTreeSet<String> {
    labels.iter().map(|l| (*l).to_owned()).collect()
}

/// The span index finds candidates; narrowing fields, inclusive bounds at
/// stored microseconds, overlap by reach, open intervals and unknown times
/// decide which keys an input touches.
#[devkit::test]
async fn an_input_touches_the_spans_that_contain_or_meet_it(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let scoped = Kind::only(KIND, &[("session", "a")]);
    let reads: Vec<(Value, Vec<Read>)> = vec![
        (
            json!("window"),
            vec![between(scoped.clone(), Some(10), Some(20), false)],
        ),
        (
            json!("after"),
            vec![between(Kind::all(KIND), Some(50), None, false)],
        ),
        (
            json!("before"),
            vec![between(Kind::all(KIND), None, Some(-50), false)],
        ),
        (
            json!("overlap"),
            vec![between(Kind::all(INTERVAL), Some(30), Some(40), true)],
        ),
        (
            json!("start only"),
            vec![between(Kind::all(INTERVAL), Some(30), Some(40), false)],
        ),
        (
            json!("unknown"),
            vec![Read {
                kind: Kind::all(KIND),
                span: Span::UnknownTime,
            }],
        ),
    ];
    let keyed: Vec<_> = reads.iter().map(|(k, r)| (k, r.as_slice())).collect();
    crate::reads::replace(&mut conn, NAME, &keyed)
        .await
        .unwrap();
    let touched = |event_type: &'static str, second: Option<i64>, payload: Value| {
        let url = db.url(None);
        async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            let input = KeyInput {
                id: Uuid::nil(),
                event_type,
                ts_orig: second.map(|s| at(s).0),
                payload: &payload,
            };
            crate::reads::touched(&mut conn, std::slice::from_ref(&input))
                .await
                .unwrap()
                .into_iter()
                .map(|(_, key)| key.as_str().unwrap().to_owned())
                .collect::<BTreeSet<_>>()
        }
    };
    let a = json!({"session": "a"});
    assert_eq!(
        touched(KIND, Some(10), a.clone()).await,
        labels(&["window"])
    );
    assert_eq!(
        touched(KIND, Some(20), a.clone()).await,
        labels(&["window"])
    );
    assert!(touched(KIND, Some(21), a.clone()).await.is_empty());
    assert!(
        touched(KIND, Some(15), json!({"session": "b"}))
            .await
            .is_empty(),
        "another scope"
    );
    assert!(
        touched(KIND, Some(15), json!({})).await.is_empty(),
        "no field"
    );
    assert_eq!(
        touched(KIND, Some(9_999), a.clone()).await,
        labels(&["after"])
    );
    assert_eq!(
        touched(KIND, Some(-9_999), a.clone()).await,
        labels(&["before"])
    );
    assert_eq!(touched(KIND, None, a.clone()).await, labels(&["unknown"]));
    // An interval that starts before the span and reaches into it.
    let reaching = json!({"ended_at": at(30)});
    assert_eq!(
        touched(INTERVAL, Some(0), reaching).await,
        labels(&["overlap"])
    );
    assert!(
        touched(INTERVAL, Some(0), json!({"ended_at": at(29)}))
            .await
            .is_empty()
    );
    // With no end it is open and reaches every later span.
    assert_eq!(
        touched(INTERVAL, Some(-1_000), json!({})).await,
        labels(&["overlap"])
    );
    assert_eq!(
        touched(INTERVAL, Some(35), json!({})).await,
        labels(&["overlap", "start only"])
    );

    // A replacement leaves only the reads given.
    let replaced = [(&json!("window"), &[][..])];
    crate::reads::replace(&mut conn, NAME, &replaced)
        .await
        .unwrap();
    assert!(touched(KIND, Some(15), a).await.is_empty());
}

/// Admission records a computed key's reads; admitting, archiving and
/// restoring an input inside them marks the key, one outside does not.
#[devkit::test]
async fn admitted_archived_and_restored_inputs_mark_the_keys_that_read_them(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::lifecycle::Act;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    let mut probe = PgConnection::connect(&db.url(None)).await.unwrap();
    admit(
        &mut conn,
        &computed(
            NAME,
            vec![
                (
                    json!("day"),
                    vec![],
                    vec![between(Kind::all(KIND), Some(0), Some(100), false)],
                ),
                (
                    json!("later"),
                    vec![],
                    vec![between(Kind::all(KIND), Some(200), None, false)],
                ),
            ],
        ),
    )
    .await;
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM derivation.reads WHERE derivation=$1")
        .bind(NAME)
        .fetch_one(&mut probe)
        .await
        .unwrap();
    assert_eq!(rows, 2, "keys without outputs record their reads too");
    let inside = instant(50, "a");
    let outside = instant(150, "a");
    admit(&mut conn, &batch(vec![inside.clone(), outside.clone()])).await;
    assert_eq!(dirty(&mut probe).await, labels(&["day"]));
    for act in [Act::Archive, Act::Restore] {
        assert!(matches!(
            crate::lifecycle::tests::move_events(&mut conn, act, vec![inside.id], &Reads).await,
            crate::lifecycle::Ended::Ok { .. }
        ));
        assert_eq!(dirty(&mut probe).await, labels(&["day"]), "{act:?}");
    }
    admit(&mut conn, &batch(vec![instant(300, "a")])).await;
    assert_eq!(dirty(&mut probe).await, labels(&["later"]));
}

/// An input committed between a computation's snapshot and its admission
/// was matched against the key's previous reads. The new reads it touches
/// mark the key again; a key whose new reads it misses is cleared.
#[devkit::test]
async fn a_concurrent_input_is_checked_against_the_new_reads(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    let position = crate::query::current_seq(&mut conn).await.unwrap();
    admit(&mut conn, &batch(vec![instant(50, "a")])).await;
    let head = crate::query::current_seq(&mut conn).await.unwrap();
    let offer = computed_at(
        NAME,
        vec![
            (
                json!("reads it"),
                vec![],
                vec![between(Kind::all(KIND), Some(0), Some(100), false)],
            ),
            (
                json!("misses it"),
                vec![],
                vec![between(Kind::all(KIND), Some(60), Some(100), false)],
            ),
        ],
        position,
        None,
    );
    admit(&mut conn, &offer).await;
    let marked: Vec<(Value, i64)> =
        sqlx::query_as("SELECT key, last_dirty_seq FROM derivation.dirty WHERE derivation=$1")
            .bind(NAME)
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(marked, vec![(json!("reads it"), head)]);
}

/// A tombstone erases the payload a narrowed read would be checked against;
/// every key of the batch then stays dirty.
#[devkit::test]
async fn a_concurrent_tombstone_cannot_hide_a_read(db: devkit::pg::TestDatabase) {
    use sinex_model::lifecycle::Act;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    declare_kinds(&mut conn).await;
    let input = instant(50, "a");
    let position = admit_one(&mut conn, &batch(vec![input.clone()]))
        .await
        .commit_seq
        .unwrap()
        .1;
    for act in [Act::Archive, Act::Tombstone] {
        assert!(matches!(
            crate::lifecycle::tests::move_events(&mut conn, act, vec![input.id], &NoDerivations)
                .await,
            crate::lifecycle::Ended::Ok { .. }
        ));
    }
    let head = crate::query::current_seq(&mut conn).await.unwrap();
    let offer = computed_at(
        NAME,
        vec![
            (
                json!("new"),
                vec![],
                vec![between(
                    Kind::only(KIND, &[("session", "a")]),
                    Some(0),
                    Some(100),
                    false,
                )],
            ),
            (
                json!("empty"),
                vec![],
                vec![between(Kind::all(KIND), Some(500), Some(600), false)],
            ),
        ],
        position,
        None,
    );
    admit(&mut conn, &offer).await;
    let dirty: BTreeSet<(String, i64)> = sqlx::query_as::<_, (Value, i64)>(
        "SELECT key,last_dirty_seq FROM derivation.dirty WHERE derivation=$1",
    )
    .bind(NAME)
    .fetch_all(&mut *conn)
    .await
    .unwrap()
    .into_iter()
    .map(|(key, seq)| (key.as_str().unwrap().to_owned(), seq))
    .collect();
    assert_eq!(
        dirty,
        BTreeSet::from([("new".into(), head), ("empty".into(), head)])
    );
}

/// Two keys can select one reading; it retires only after its last key
/// leaves, and membership history survives.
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
        (key.clone(), vec![result], vec![])
    };
    let gone = |key: &Value| (key.clone(), Vec::new(), Vec::new());
    let outputs = |key: &Value| {
        let url = db.url(None);
        let key = key.clone();
        async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            crate::derivations::outputs(&mut conn, NAME, &key)
                .await
                .unwrap()
                .into_iter()
                .map(|event| event.id)
                .collect::<Vec<_>>()
        }
    };
    for separate in [false, true] {
        let mut output = event(OUTPUT, json!({"case":separate}));
        output.source = NAME.into();
        let offered = if separate {
            vec![selected(&a, &output)]
        } else {
            vec![selected(&a, &output), selected(&b, &output)]
        };
        let first = admit(&mut conn, &computed(NAME, offered)).await;
        let &[reading] = first.admitted_ids.as_slice() else {
            panic!("the plans admit one physical reading");
        };
        if separate {
            let repeated = admit(&mut conn, &computed(NAME, vec![selected(&b, &output)])).await;
            assert_eq!((repeated.admitted, repeated.repeats), (0, 1));
        }
        assert_eq!(outputs(&a).await, [reading]);
        assert_eq!(outputs(&b).await, [reading]);

        admit(&mut conn, &computed(NAME, vec![gone(&a)])).await;
        assert!(outputs(&a).await.is_empty());
        assert_eq!(outputs(&b).await, [reading]);

        // Re-selecting the historical link creates no second reading.
        admit(&mut conn, &computed(NAME, vec![selected(&a, &output)])).await;
        assert_eq!(outputs(&a).await, [reading]);
        if separate {
            admit(&mut conn, &computed(NAME, vec![gone(&a)])).await;
            let empty_b = computed_at(NAME, vec![gone(&b)], 0, Some(0));
            let mut tx = conn.begin().await.unwrap();
            let refused = tx.admit(&empty_b, &Reads).await.unwrap_err();
            assert!(matches!(refused, crate::Error::ArchiveFirst(ids) if ids == [reading.0]));
            tx.rollback().await.unwrap();

            // Another key selects the reading before the bounded archive
            // transaction can apply the original candidate list.
            admit(&mut conn, &computed(NAME, vec![selected(&a, &output)])).await;
            let bounded = Batch {
                run: empty_b.run,
                kind: BatchKind::Derived {
                    derivation: NAME.into(),
                    scope: DerivedScope::Archive {
                        outputs: vec![reading.0],
                        replacing: vec![(b.clone(), 0)],
                        switch: None,
                    },
                },
                records: vec![],
                archive: vec![],
            };
            admit(&mut conn, &bounded).await;
            assert_eq!(outputs(&a).await, [reading]);
        }
        admit(&mut conn, &computed(NAME, vec![gone(&a), gone(&b)])).await;
        let (retained_memberships, archived): (i64, bool) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM derivation.outputs WHERE event_id = $1),
                    EXISTS (SELECT 1 FROM audit.archived WHERE event_id = $1)",
        )
        .bind(reading.0)
        .fetch_one(&mut probe)
        .await
        .unwrap();
        assert_eq!((retained_memberships, archived), (2, true));
    }
}

/// Recomputing a key that reads the same spans leaves its rows alone, the
/// read of unknown times with its null span included.
#[devkit::test]
async fn replacing_reads_writes_only_the_rows_that_differ(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let (kept, other) = (json!("kept"), json!("other"));
    let same = [
        between(Kind::all(KIND), Some(10), Some(20), false),
        between(Kind::all(KIND), None, Some(5), false),
        Read {
            kind: Kind::all(KIND),
            span: Span::UnknownTime,
        },
    ];
    let first = between(Kind::all(KIND), Some(30), Some(40), false);
    let second = between(Kind::all(KIND), Some(30), Some(50), false);
    let rows = async |conn: &mut PgConnection| {
        sqlx::query_as::<_, (Value, Option<String>, String)>(
            "SELECT key, span::text, ctid::text FROM derivation.reads WHERE derivation = $1
             ORDER BY key, span",
        )
        .bind(NAME)
        .fetch_all(conn)
        .await
        .unwrap()
    };
    let all = [same.as_slice(), std::slice::from_ref(&first)].concat();
    for reads in [&all, &all] {
        crate::reads::replace(&mut conn, NAME, &[(&kept, reads), (&other, &same)])
            .await
            .unwrap();
    }
    let before = rows(&mut conn).await;
    assert_eq!(before.len(), 7);
    let changed = [same.as_slice(), std::slice::from_ref(&second)].concat();
    crate::reads::replace(&mut conn, NAME, &[(&kept, &changed)])
        .await
        .unwrap();
    let after = rows(&mut conn).await;
    assert_eq!(after.len(), 7);
    assert_eq!(after.iter().filter(|row| before.contains(row)).count(), 6);
    // Only the first replacement and the changed one wrote rows.
    let inserted: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT xmin::text) FROM derivation.reads WHERE derivation = $1",
    )
    .bind(NAME)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(inserted, 2);
}
