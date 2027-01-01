//! The lifecycle against a real database: whole chains move, no
//! event's state is earlier than its parents', restore refuses while another
//! reading of the record is live and derives keyed aggregates again, refusal
//! is per batch and resuming reaches the uninterrupted result, replay archives
//! exactly what it replaces, tombstones are reached only from the archive,
//! clear every copy and stop no new readings, undo swaps forever, material
//! status cascades, and as-of reads return the live set of each position.
use super::*;
use crate::admission::{KeyInput, NoDerivations};
use crate::{AdmissionContext, Outcome};
use serde_json::{Value, json};
use sinex_model::batch::{ComputedKey, DerivedScope, ReadMark};
use sinex_model::event_types::CommandExecuted;
use sinex_model::lifecycle::{Act, MaterialStatus, Scope};
use sinex_model::{
    ArchiveRequest, Batch, BatchKind, Class, Event, InputRef, MaterialId, MaterialRef,
    ObservationFacts, Origin, ReadingOrder, RecordLocation, RecordOutcome, ReplayScope,
    RevisionChange, RunId, SourceProgress, Timestamp,
};
use std::collections::{BTreeMap, BTreeSet};

fn reading(source: &str, key: u8, content: u8, material: MaterialId, record_offset: u64) -> Event {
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
                material,
                record_offset,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(command.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn derived(source: &str, key: u8, parents: &[&Event]) -> Event {
    let mut event = reading(source, key, key, MaterialId::new(), 0);
    event.origin = Origin::Derived {
        parents: parents.iter().map(|p| p.id).collect(),
    };
    event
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

async fn context(db: &devkit::pg::TestDatabase) -> AdmissionContext {
    AdmissionContext::connect(&db.url(None)).await.unwrap()
}

async fn admit(conn: &mut AdmissionContext, b: &Batch) -> Outcome {
    let mut tx = conn.begin().await.unwrap();
    let outcome = match b.kind {
        BatchKind::Source(_) | BatchKind::Ingress(_) => tx.admit(b, &NoDerivations).await,
        _ => tx.admit_fixture(b, &NoDerivations).await,
    }
    .unwrap();
    tx.commit().await.unwrap();
    outcome
}

/// A source batch that stages `blob` as the new material `material` and
/// admits `event`, read from it.
fn stage(material: MaterialId, blob: &str, event: Event) -> Batch {
    let mut staged = batch(vec![event]);
    staged.kind = BatchKind::Source(Box::new(SourceProgress {
        source: None,
        host: None,
        binding: "staged".into(),
        data_keys: vec![],
        input: InputRef {
            kind: "file".into(),
            locator: "/staged".into(),
            host: "h".into(),
        },
        observation: ObservationFacts {
            changed: true,
            ..Default::default()
        },
        revision: RevisionChange::Snapshot,
        material: Some(MaterialRef {
            id: material,
            input: None,
            blob: blob.into(),
            length: 3,
            part_index: 0,
            previous_part: None,
            parser: "test".into(),
            parser_version: 1,
            manifest: Default::default(),
        }),
        cursor: Value::Null,
        carry: Value::Null,
        memory: None,
    }));
    staged
}

/// A keyed derivation's complete output for one key, computed after the
/// key's dirty mark at `dirty_seq`.
fn aggregate(derivation: &str, key: Value, dirty_seq: i64, output: Event) -> Batch {
    Batch {
        run: RunId::new(),
        kind: BatchKind::Derived {
            derivation: derivation.into(),
            scope: DerivedScope::Keys {
                position: 0,
                keys: vec![ComputedKey {
                    key,
                    dirty_seq,
                    wait: None,
                    reads: Vec::new(),
                }],
                read: ReadMark::default(),
                replaces_at_most: None,
            },
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![output],
        }],
        archive: vec![],
    }
}

/// A stored material holding `blob`, with no readings yet.
async fn material(conn: &mut PgConnection, blob: &str) -> MaterialId {
    let id = MaterialId::new();
    sqlx::query("INSERT INTO core.blobs (hash, size, status) VALUES ($1, 3, 'present') ON CONFLICT DO NOTHING")
        .bind(blob)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO raw.materials (id, blob, length, manifest, parser, parser_version) VALUES ($1, $2, 3, '{}', 'test', 1)")
        .bind(id.0)
        .bind(blob)
        .execute(&mut *conn)
        .await
        .unwrap();
    id
}

fn blob(n: u8) -> String {
    format!("blake3:{}", format!("{n:02x}").repeat(32))
}

#[devkit::test]
async fn release_matches_the_exact_record_kind_and_digest_in_a_mixed_batch(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    let id = material(&mut conn, &blob(1)).await;
    for (kind, digest) in [("example.first", blob(2)), ("example.second", blob(3))] {
        sqlx::query!(
            "INSERT INTO core.blobs(hash,size,status) VALUES ($1,3,'removed')",
            digest
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query!(
            "WITH op AS (
                INSERT INTO core.operations(id,kind,actor,scope)
                VALUES ($1,'release','test','{}') RETURNING id
             )
             INSERT INTO raw.owned_blob_releases(material_id,record_offset,output_index,event_type,blob,operation_id)
             SELECT $2,0,0,$3,$4,id FROM op",
            OperationId::new().0, id.0, kind, digest,
        ).execute(&mut *conn).await.unwrap();
    }
    let offer = |kind: &str, offset| {
        let mut event = reading("example", 1, 1, id, offset);
        event.event_type = kind.into();
        event.owned_blobs = [blob(2), blob(3)]
            .into_iter()
            .map(|blob| sinex_model::OwnedBlob { blob, size: 3 })
            .collect();
        event
    };
    let mut events = [
        offer("example.second", 0),
        offer("example.first", 0),
        offer("example.first", 1),
    ];
    let original = events[0].owned_blobs.clone();
    respect_released_blobs(&mut conn, &mut events)
        .await
        .unwrap();
    assert_eq!(events[0].owned_blobs, original[..1]);
    assert_eq!(events[1].owned_blobs, original[1..]);
    assert_eq!(events[2].owned_blobs, original);
}

async fn operate(conn: &mut PgConnection, act: Act, scope: Scope, roots: i64) -> Ended {
    let op = begin(conn, act, "agent:test", scope).await.unwrap();
    drive_on(conn, &op, roots, &NoDerivations).await.unwrap()
}

fn events(list: &[&Event]) -> Scope {
    Scope::Events {
        events: list.iter().map(|e| e.id).collect(),
        query: None,
    }
}

fn operation(ended: &Ended) -> OperationId {
    match ended {
        Ended::Ok { operation, .. } | Ended::StoppedEarly { operation, .. } => *operation,
        Ended::Refused(refusals) => panic!("refused: {refusals:?}"),
    }
}

async fn state(conn: &mut PgConnection, event: &Event) -> &'static str {
    let row: (bool, bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM core.live_equivalence WHERE event_id = $1)
                OR EXISTS (SELECT 1 FROM core.live_locations WHERE event_id = $1),
              EXISTS (SELECT 1 FROM audit.archived WHERE event_id = $1),
              EXISTS (SELECT 1 FROM core.event_tombstones WHERE event_id = $1)",
    )
    .bind(event.id.0)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    match row {
        (true, false, false) => "live",
        (false, true, false) => "archived",
        (false, false, true) => "tombstoned",
        other => panic!("event {} is in no single state: {other:?}", event.id),
    }
}

/// The state order, checked over the whole store: every event's state
/// is at least each parent's (live < archived < tombstoned).
async fn assert_state_order(conn: &mut PgConnection) {
    let violations: Vec<(uuid::Uuid, uuid::Uuid)> = sqlx::query_as(
        r#"WITH state AS (
             SELECT e.id, CASE
               WHEN EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id) THEN 1
               ELSE 0 END AS rank FROM core.events e
             UNION ALL SELECT t.event_id, 2 FROM core.event_tombstones t)
           SELECT s.id, c.parent FROM state s CROSS JOIN LATERAL core.event_parents_of(s.id) c
           JOIN state p ON p.id = c.parent
           WHERE s.rank < p.rank"#,
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert!(violations.is_empty(), "state order broken: {violations:?}");
}

async fn count(conn: &mut PgConnection, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(&mut *conn).await.unwrap()
}

#[devkit::test]
async fn overlapping_large_parent_lists_keep_order_through_replacement_and_cascades(
    db: devkit::pg::TestDatabase,
) {
    use crate::commit_log::{Change, ChangeCursor, changes_page};
    use sinex_model::EventId;
    use sinex_query::Reference;

    let mut conn = context(&db).await;
    let shared: Vec<_> = (1..=32_768)
        .map(|n| Uuid::from_u128(0x0180_0000_0000_7000_8000_0000_0000_0000 | n))
        .rev()
        .collect();
    let mut tx = conn.begin().await.unwrap();
    sqlx::query(
        "WITH seeded AS (
           INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
           SELECT id,'command.executed','wide.input',uuidv7(),uuidv7(),0,'unknown',ord,'{}',1,decode(repeat('01',32),'hex')
           FROM unnest($1::uuid[]) WITH ORDINALITY r(id,ord)
           RETURNING material_id,record_offset,event_type,output_index,id,reading_order,record_hash
         )
         INSERT INTO core.live_locations(material_id,record_offset,event_type,output_index,event_id,reading_order,record_hash)
         SELECT * FROM seeded",
    )
    .bind(&shared)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("UPDATE core.counters SET value=$1 WHERE name='commit_seq'")
        .bind(i64::try_from(shared.len()).unwrap())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let old_only = reading("wide.input", 0, 0, MaterialId::new(), 0);
    let new_only = reading("wide.input", 1, 0, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![old_only.clone(), new_only.clone()])).await;

    let mut first = vec![old_only.id.0];
    first.extend_from_slice(&shared);
    first.extend([shared[16_384], shared[0], shared[16_384]]);
    let mut second = first.clone();
    second[0] = new_only.id.0;
    second.insert(1, shared[16_384]);
    let origin = |ids: &[Uuid]| Origin::Derived {
        parents: ids.iter().copied().map(EventId).collect(),
    };
    let mut old = reading("wide.output", 0, 0, MaterialId::new(), 0);
    old.origin = origin(&first);
    let mut peer = reading("wide.output", 1, 1, MaterialId::new(), 0);
    peer.origin = origin(&first);
    let outcome = admit(&mut conn, &batch(vec![old.clone(), peer.clone()])).await;
    assert_eq!(outcome.admitted, 2);
    let (start, _) = outcome.commit_seq.unwrap();
    let page = changes_page(&mut conn, ChangeCursor::after(start - 1), 8, 100_000)
        .await
        .unwrap();
    assert_eq!(
        page.entries.len(),
        1,
        "parent references count toward the byte bound"
    );
    let Change::Event(read) = &page.entries[0].change else {
        panic!("expected the first wide reading");
    };
    assert_eq!(read.row.id, old.id.0);
    assert_eq!(read.row.parents.as_deref(), Some(first.as_slice()));

    let old_child = derived("wide.leaf", 0, &[&old]);
    admit(&mut conn, &batch(vec![old_child.clone()])).await;
    let mut replacement = reading("wide.output", 0, 2, MaterialId::new(), 0);
    replacement.reading_order = ReadingOrder(2);
    replacement.origin = origin(&second);
    let outcome = admit(&mut conn, &batch(vec![replacement.clone()])).await;
    assert_eq!((outcome.admitted, outcome.replaced), (1, 1));
    let repeat = admit(&mut conn, &batch(vec![replacement.clone()])).await;
    assert_eq!((repeat.admitted, repeat.repeats), (0, 1));
    let stored = crate::confirmed::rows(&mut conn, &[replacement.id.0, old.id.0])
        .await
        .unwrap();
    assert_eq!(
        stored.iter().map(|row| row.id).collect::<Vec<_>>(),
        [replacement.id.0, old.id.0]
    );
    for (row, expected) in stored.into_iter().zip([&second, &first]) {
        assert_eq!(row.parents.as_deref(), Some(expected.as_slice()));
    }
    assert_eq!(state(&mut conn, &old).await, "archived");
    assert_eq!(state(&mut conn, &old_child).await, "archived");
    assert_eq!(state(&mut conn, &peer).await, "live");
    let row = crate::query::show(&mut conn, &Reference::Event(replacement.id.0))
        .await
        .unwrap();
    assert_eq!(row["parents"], json!(second));

    let replacement_child = derived("wide.leaf", 1, &[&replacement]);
    admit(&mut conn, &batch(vec![replacement_child.clone()])).await;
    for (root, archived, untouched) in [
        (&old_only, &peer, Some(&replacement)),
        (&new_only, &replacement, None),
    ] {
        let moved = move_events(&mut conn, Act::Archive, vec![root.id], &NoDerivations).await;
        assert!(matches!(moved, Ended::Ok { .. }), "{moved:?}");
        assert_eq!(state(&mut conn, archived).await, "archived");
        if let Some(untouched) = untouched {
            assert_eq!(state(&mut conn, untouched).await, "live");
        }
    }
    assert_eq!(state(&mut conn, &replacement_child).await, "archived");
}

#[devkit::test]
async fn lifecycle_members_are_the_whole_chain_among_unrelated_history(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    let unrelated_root = reading("unrelated.root", 0, 0, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![unrelated_root.clone()])).await;
    let unrelated: Vec<_> = (0..8192)
        .map(|index| {
            let mut payload: CommandExecuted = serde_json::from_value(
                reading("unrelated", 0, 0, MaterialId::new(), index).payload,
            )
            .unwrap();
            payload.native_id = format!("unrelated-{index}");
            payload.command = format!("synthetic-{index}");
            Event::build(
                &payload,
                "unrelated",
                Origin::Derived {
                    parents: vec![unrelated_root.id],
                },
                ReadingOrder(1),
                *blake3::hash(&index.to_le_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap()
        })
        .collect();
    admit(&mut conn, &batch(unrelated)).await;
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM core.events WHERE source='unrelated'"
        )
        .await,
        8192
    );
    let children: i64 = sqlx::query_scalar("SELECT count(*) FROM core.event_children_of($1)")
        .bind(unrelated_root.id.0)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(children, 8192);
    let mut roots: Vec<_> = (0..=255)
        .map(|key| reading("roots", key, key, MaterialId::new(), 0))
        .collect();
    // Exercise location membership as well as field-key membership, with a
    // different type so the returned lifecycle metadata is checked too.
    roots[0] = Event::build(
        &sinex_model::event_types::operator::LogEntry {
            written_at: None,
            label: None,
            text: "synthetic location reading".into(),
        },
        "roots.location",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        [42; 32],
        Class::Open,
    )
    .unwrap();
    admit(&mut conn, &batch(roots.clone())).await;
    let children: Vec<_> = roots
        .iter()
        .enumerate()
        .map(|(key, root)| derived("children", key as u8, &[root]))
        .collect();
    admit(&mut conn, &batch(children.clone())).await;
    let grandchildren: Vec<_> = children
        .iter()
        .enumerate()
        .map(|(key, child)| derived("grandchildren", key as u8, &[child]))
        .collect();
    admit(&mut conn, &batch(grandchildren.clone())).await;
    let expected: BTreeSet<_> = roots
        .iter()
        .chain(&children)
        .chain(&grandchildren)
        .map(|event| event.id.0)
        .collect();
    let ids: Vec<_> = roots.iter().map(|event| event.id.0).collect();
    let expected_types: BTreeMap<_, _> = roots
        .iter()
        .chain(&children)
        .chain(&grandchildren)
        .map(|event| (event.id.0, event.event_type.as_str()))
        .collect();
    let op = begin_at(
        Act::Archive,
        "agent:test",
        events(&roots.iter().collect::<Vec<_>>()),
        0,
    )
    .unwrap();
    let none = HashSet::new();
    let mut tx = conn.begin().await.unwrap();
    for phase in [Phase::Archive, Phase::ArchiveMadeLive, Phase::Tombstone] {
        let planned = plan(&mut tx, &op, phase, &ids, &none, &none, false)
            .await
            .unwrap();
        assert_eq!(
            planned
                .members
                .iter()
                .map(|member| member.id)
                .collect::<BTreeSet<_>>(),
            expected
        );
        assert_eq!(
            planned
                .members
                .iter()
                .map(|member| (member.id, member.event_type.as_str()))
                .collect::<BTreeMap<_, _>>(),
            expected_types
        );
        if phase == Phase::Tombstone {
            assert_eq!(
                planned.refusals.len(),
                expected.len(),
                "live members refuse tombstoning"
            );
        } else {
            assert!(planned.refusals.is_empty());
        }
    }
    tx.rollback().await.unwrap();
    let archived = operate(
        &mut conn,
        Act::Archive,
        events(&roots.iter().collect::<Vec<_>>()),
        256,
    )
    .await;
    assert!(matches!(archived, Ended::Ok { .. }));
    let mut tx = conn.begin().await.unwrap();
    let restored = plan(&mut tx, &op, Phase::Restore, &ids, &none, &none, false)
        .await
        .unwrap();
    assert_eq!(
        restored
            .members
            .iter()
            .map(|member| member.id)
            .collect::<BTreeSet<_>>(),
        expected
    );
    assert!(restored.refusals.is_empty());
    assert_eq!(
        restored
            .members
            .iter()
            .map(|member| (member.id, member.event_type.as_str()))
            .collect::<BTreeMap<_, _>>(),
        expected_types
    );
    assert!(restored.derived_again.is_empty());
    tx.rollback().await.unwrap();
}

#[devkit::test]
async fn archive_moves_whole_chains(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let m = MaterialId::new();
    let root = reading("chain", 1, 1, m, 0);
    let other = reading("chain", 2, 2, m, 1);
    admit(&mut conn, &batch(vec![root.clone(), other.clone()])).await;
    let child = derived("chain.derived", 3, &[&root]);
    admit(&mut conn, &batch(vec![child.clone()])).await;
    let grandchild = derived("chain.derived", 4, &[&child, &other]);
    admit(&mut conn, &batch(vec![grandchild.clone()])).await;

    let before = (
        count(&mut conn, "SELECT count(*) FROM audit.archive_changes").await,
        count(&mut conn, "SELECT count(*) FROM core.operations").await,
        count(
            &mut conn,
            "SELECT value FROM core.counters WHERE name = 'commit_seq'",
        )
        .await,
    );
    let op = begin(&mut conn, Act::Archive, "agent:test", events(&[&root]))
        .await
        .unwrap();
    let compared = compare(&mut conn, &op, 16).await.unwrap();
    assert_eq!(
        before,
        (
            count(&mut conn, "SELECT count(*) FROM audit.archive_changes").await,
            count(&mut conn, "SELECT count(*) FROM core.operations").await,
            count(
                &mut conn,
                "SELECT value FROM core.counters WHERE name = 'commit_seq'"
            )
            .await,
        ),
        "a comparison writes nothing"
    );
    let Ended::Ok {
        counts, operation, ..
    } = drive_on(&mut conn, &op, 16, &NoDerivations).await.unwrap()
    else {
        panic!("archive refused");
    };
    assert_eq!(
        counts, compared.counts,
        "the cascade equals the comparison's"
    );
    assert_eq!(
        counts.archived,
        [("command.executed".to_owned(), 3)].into(),
        "the root, its child and the grandchild the child shares with a live parent"
    );
    for (event, expected) in [
        (&root, "archived"),
        (&child, "archived"),
        (&grandchild, "archived"),
        (&other, "live"),
    ] {
        assert_eq!(state(&mut conn, event).await, expected);
    }
    let reasons: Vec<(String, Option<uuid::Uuid>)> =
        sqlx::query_as("SELECT reason, operation_id FROM audit.archived WHERE event_id = ANY($1)")
            .bind(vec![root.id.0, child.id.0, grandchild.id.0])
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert!(
        reasons
            .iter()
            .all(|r| *r == ("archive".to_owned(), Some(operation.0))),
        "cascade members carry the move's reason and operation: {reasons:?}"
    );
    assert_state_order(&mut conn).await;
}

#[devkit::test]
async fn operations_recorded_with_actor(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let e = reading("ops", 1, 1, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![e.clone()])).await;
    let ended = operate(&mut conn, Act::Archive, events(&[&e]), 16).await;
    let row: (String, String, Value, Option<i64>, Option<i64>, Option<String>, Value) =
        sqlx::query_as(
            "SELECT kind, actor, scope, start_seq, end_seq, result, counts FROM core.operations WHERE id = $1",
        )
        .bind(operation(&ended).0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(row.0, "archive");
    assert_eq!(row.1, "agent:test");
    assert_eq!(row.2, json!({"by": "events", "events": [e.id]}));
    assert!(row.3.is_some() && row.4 >= row.3, "{row:?}");
    assert_eq!(row.5.as_deref(), Some("ok"));
    assert_eq!(row.6["archived"], json!({"command.executed": 1}));
}

#[devkit::test]
async fn restore_refused_while_other_reading_live(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let first = reading("records", 7, 1, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![first.clone()])).await;
    operate(&mut conn, Act::Archive, events(&[&first]), 16).await;
    // Archive is not hiding: the record read again is admitted.
    let second = reading("records", 7, 2, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![second.clone()])).await;
    assert_eq!(state(&mut conn, &second).await, "live");

    let refused = operate(&mut conn, Act::Restore, events(&[&first]), 16).await;
    let Ended::Refused(refusals) = refused else {
        panic!("restore over a live reading: {refused:?}");
    };
    assert_eq!(refusals[0].member, first.id.0);
    assert!(refusals[0].reason.contains(&second.id.0.to_string()));
    assert_eq!(state(&mut conn, &first).await, "archived");

    operate(&mut conn, Act::Archive, events(&[&second]), 16).await;
    let together = operate(&mut conn, Act::Restore, events(&[&second, &first]), 16).await;
    assert!(
        matches!(together, Ended::Refused(ref r) if r.len() == 1),
        "{together:?}"
    );
    operation(&operate(&mut conn, Act::Restore, events(&[&first]), 16).await);
    assert_eq!(state(&mut conn, &first).await, "live");
    assert_eq!(state(&mut conn, &second).await, "archived");
    assert_state_order(&mut conn).await;
}

#[devkit::test]
async fn restore_brings_back_the_chain_that_left_together(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let root = reading("chain", 1, 1, MaterialId::new(), 0);
    let other = reading("chain", 2, 2, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![root.clone(), other.clone()])).await;
    let child = derived("chain", 3, &[&root, &other]);
    admit(&mut conn, &batch(vec![child.clone()])).await;
    let grandchild = derived("chain", 4, &[&child]);
    admit(&mut conn, &batch(vec![grandchild.clone()])).await;

    // The chain leaves with the root; the other parent leaves on its own.
    operate(&mut conn, Act::Archive, events(&[&root]), 16).await;
    operate(&mut conn, Act::Archive, events(&[&other]), 16).await;
    let refused = operate(&mut conn, Act::Restore, events(&[&root]), 16).await;
    assert!(
        matches!(&refused, Ended::Refused(r) if r.iter().any(|r| r.member == child.id.0 && r.reason.contains("parent"))),
        "{refused:?}"
    );
    for event in [&root, &child, &grandchild] {
        assert_eq!(state(&mut conn, event).await, "archived");
    }
    operate(&mut conn, Act::Restore, events(&[&other]), 16).await;
    operate(&mut conn, Act::Restore, events(&[&root]), 16).await;
    for event in [&root, &other, &child, &grandchild] {
        assert_eq!(state(&mut conn, event).await, "live");
    }
    assert_eq!(
        count(
            &mut conn,
            "SELECT events FROM core.source_counts WHERE source = 'chain'"
        )
        .await,
        4
    );
    assert_state_order(&mut conn).await;
}

/// Parents that left in one operation restore with it whatever batches its
/// roots fall into: a child of both waits for the batch that brings back the
/// later parent instead of refusing, and a comparison agrees with the run.
#[devkit::test]
async fn an_operation_restores_children_of_parents_in_different_batches(
    db: devkit::pg::TestDatabase,
) {
    for roots in [1, 2, 16] {
        let db = devkit::pg::test_database().unwrap();
        let mut conn = context(&db).await;
        let a = reading("parents", 1, 1, MaterialId::new(), 0);
        let b = reading("parents", 2, 2, MaterialId::new(), 0);
        admit(&mut conn, &batch(vec![a.clone(), b.clone()])).await;
        let child = derived("parents", 3, &[&a, &b]);
        admit(&mut conn, &batch(vec![child.clone()])).await;
        let grandchild = derived("parents", 4, &[&child]);
        admit(&mut conn, &batch(vec![grandchild.clone()])).await;
        let archive = operation(&operate(&mut conn, Act::Archive, events(&[&a, &b]), 16).await);
        let scope = Scope::Operation { operation: archive };
        let op = begin(&mut conn, Act::Restore, "agent:test", scope.clone())
            .await
            .unwrap();
        let compared = compare(&mut conn, &op, roots).await.unwrap();
        assert!(
            compared.refusals.is_empty(),
            "{roots}: {:?}",
            compared.refusals
        );
        let ended = operate(&mut conn, Act::Restore, scope, roots).await;
        assert!(matches!(ended, Ended::Ok { .. }), "{roots}: {ended:?}");
        for event in [&a, &b, &child, &grandchild] {
            assert_eq!(state(&mut conn, event).await, "live", "{roots}");
        }
        assert_state_order(&mut conn).await;
    }
    drop(db);
}

#[devkit::test]
async fn refusal_per_batch(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let readings: Vec<Event> = (1..=3)
        .map(|k| reading("batches", k, k, MaterialId::new(), 0))
        .collect();
    for r in &readings {
        admit(&mut conn, &batch(vec![r.clone()])).await;
    }
    let archived = operation(
        &operate(
            &mut conn,
            Act::Archive,
            Scope::Source {
                source: "batches".into(),
                after: None,
                before: None,
            },
            1,
        )
        .await,
    );
    let by_operation = Scope::Operation {
        operation: archived,
    };

    // A refusal in the first batch changes and records nothing.
    let blocker = reading("batches", 1, 9, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![blocker.clone()])).await;
    let operations = count(&mut conn, "SELECT count(*) FROM core.operations").await;
    assert!(matches!(
        operate(&mut conn, Act::Restore, by_operation.clone(), 1).await,
        Ended::Refused(_)
    ));
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.operations").await,
        operations
    );
    operate(&mut conn, Act::Archive, events(&[&blocker]), 1).await;

    // A refusal in the second batch keeps the first and stops early.
    let blocker = reading("batches", 2, 9, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![blocker.clone()])).await;
    let stopped = operate(&mut conn, Act::Restore, by_operation.clone(), 1).await;
    let Ended::StoppedEarly {
        operation: restore,
        counts,
        refusals,
        ..
    } = stopped
    else {
        panic!("expected a stop after one batch: {stopped:?}");
    };
    assert_eq!(counts.restored, [("command.executed".to_owned(), 1)].into());
    assert_eq!(refusals[0].member, readings[1].id.0);
    let result: Option<String> =
        sqlx::query_scalar("SELECT result FROM core.operations WHERE id = $1")
            .bind(restore.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(result.as_deref(), Some("stopped_early"));
    assert_eq!(state(&mut conn, &readings[0]).await, "live");
    assert_eq!(state(&mut conn, &readings[1]).await, "archived");
    assert_state_order(&mut conn).await;

    // Once the cause is cleared, resuming reaches the uninterrupted result.
    operate(&mut conn, Act::Archive, events(&[&blocker]), 1).await;
    let (op, progress) = stored(&mut conn, restore).await.unwrap();
    assert_eq!(progress.batches, 1);
    let ended = drive_on(&mut conn, &op, 1, &NoDerivations).await.unwrap();
    assert!(matches!(ended, Ended::Ok { .. }), "{ended:?}");
    for r in &readings {
        assert_eq!(state(&mut conn, r).await, "live");
    }
    let total: Value = sqlx::query_scalar("SELECT counts FROM core.operations WHERE id = $1")
        .bind(restore.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(total["restored"], json!({"command.executed": 3}));
}

#[devkit::test]
async fn tombstone_only_archived(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let m = MaterialId::new();
    let e = reading("graves", 1, 1, m, 4);
    admit(&mut conn, &batch(vec![e.clone()])).await;
    let child = derived("graves", 2, &[&e]);
    admit(&mut conn, &batch(vec![child.clone()])).await;
    assert!(matches!(
        operate(&mut conn, Act::Tombstone, events(&[&e]), 16).await,
        Ended::Refused(_)
    ));
    assert_eq!(state(&mut conn, &e).await, "live");

    let stale_page = crate::commit_log::tests::after(&mut conn, 0, 2_000, i64::MAX)
        .await
        .unwrap();
    let mut search = sqlx::Connection::begin(&mut *conn).await.unwrap();
    crate::read_models::apply_search_text(&mut search, &stale_page.events)
        .await
        .unwrap();
    search.commit().await.unwrap();
    assert!(count(&mut conn, "SELECT count(*) FROM core.search_text").await > 0);

    operate(&mut conn, Act::Archive, events(&[&e]), 16).await;
    let tombstone = operation(&operate(&mut conn, Act::Tombstone, events(&[&e]), 16).await);
    for event in [&e, &child] {
        assert_eq!(state(&mut conn, event).await, "tombstoned");
    }
    type SkeletonRow = (
        String,
        String,
        bool,
        String,
        Option<uuid::Uuid>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    );
    let skeleton: SkeletonRow =
        sqlx::query_as(
            "SELECT source, event_type, ts_quality IS NOT NULL AND key_hash IS NOT NULL, operation_id::text,
               material_id, record_offset, output_index, reason
             FROM core.event_tombstones WHERE event_id = $1",
        )
        .bind(e.id.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        skeleton,
        (
            "graves".into(),
            "command.executed".into(),
            true,
            tombstone.0.to_string(),
            Some(m.0),
            Some(4),
            Some(0),
            Some("archive".into()),
        )
    );
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM core.events WHERE source = 'graves'"
        )
        .await,
        0,
        "no payload is kept"
    );
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.search_text").await,
        0
    );
    let mut search = sqlx::Connection::begin(&mut *conn).await.unwrap();
    crate::read_models::apply_search_text(&mut search, &stale_page.events)
        .await
        .unwrap();
    search.commit().await.unwrap();
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.search_text").await,
        0,
        "a page read before the tombstone cannot reinsert deleted text"
    );
    let refused = operate(&mut conn, Act::Restore, events(&[&e]), 16).await;
    assert!(
        matches!(&refused, Ended::Refused(r) if r[0].reason.contains("tombstoned")),
        "{refused:?}"
    );
    assert!(matches!(
        operate(
            &mut conn,
            Act::Undo,
            Scope::Operation {
                operation: tombstone
            },
            16
        )
        .await,
        Ended::Refused(_)
    ));
    assert_state_order(&mut conn).await;
}

#[devkit::test]
async fn tombstone_allows_new_readings(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    // One record read from a material that stays live, to replay it.
    let kept = material(&mut conn, &blob(5)).await;
    let replayed = reading("again", 1, 1, kept, 0);
    admit(&mut conn, &batch(vec![replayed.clone()])).await;
    // Another staged from bytes, to stage the same bytes again.
    let bytes = blob(6);
    let first_stage = MaterialId::new();
    let staged = reading("again", 2, 2, first_stage, 0);
    admit(&mut conn, &stage(first_stage, &bytes, staged.clone())).await;
    operation(&operate(&mut conn, Act::Archive, events(&[&replayed, &staged]), 16).await);
    operation(&operate(&mut conn, Act::Tombstone, events(&[&replayed, &staged]), 16).await);
    for event in [&replayed, &staged] {
        assert_eq!(state(&mut conn, event).await, "tombstoned");
    }

    // A replay of the live material reads the record again.
    let read_again = reading("again", 1, 1, kept, 0);
    let (_, replay_outcome) = replay(&mut conn, kept, std::slice::from_ref(&read_again)).await;
    assert_eq!(
        (replay_outcome.admitted, replay_outcome.replay_archived),
        (1, 0),
        "the tombstoned reading is gone; the new one is admitted"
    );
    assert_ne!(read_again.id, replayed.id);
    assert_eq!(state(&mut conn, &read_again).await, "live");

    // A new stage of identical bytes is a new material, and its reading of
    // the record is admitted.
    let second_stage = MaterialId::new();
    let staged_again = reading("again", 2, 2, second_stage, 0);
    let stage_outcome = admit(
        &mut conn,
        &stage(second_stage, &bytes, staged_again.clone()),
    )
    .await;
    assert_eq!(stage_outcome.admitted, 1, "{stage_outcome:?}");
    assert_ne!(staged_again.id, staged.id);
    assert_eq!(state(&mut conn, &staged_again).await, "live");
    let materials: Vec<uuid::Uuid> =
        sqlx::query_scalar("SELECT id FROM raw.materials WHERE blob = $1 ORDER BY id")
            .bind(&bytes)
            .fetch_all(&mut conn)
            .await
            .unwrap();
    let mut expected = vec![first_stage.0, second_stage.0];
    expected.sort();
    assert_eq!(
        materials, expected,
        "identical bytes are staged as a second material"
    );
    assert_state_order(&mut conn).await;
}

/// Why admission refuses an output of `parent`.
async fn child_refusal(conn: &mut AdmissionContext, parent: &Event) -> String {
    let child = derived("dead.derived", 2, &[parent]);
    let mut tx = conn.begin().await.unwrap();
    let result = tx.admit(&batch(vec![child]), &NoDerivations).await;
    tx.rollback().await.unwrap();
    match result {
        Err(crate::Error::Invalid(reason)) => reason,
        other => panic!("an output of a parent that is not live: {other:?}"),
    }
}

#[devkit::test]
async fn no_dead_parents(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let parent = reading("dead", 1, 1, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![parent.clone()])).await;
    operate(&mut conn, Act::Archive, events(&[&parent]), 16).await;
    assert_eq!(
        child_refusal(&mut conn, &parent).await,
        format!("derived parent {} is not live", parent.id.0)
    );
    operate(&mut conn, Act::Tombstone, events(&[&parent]), 16).await;
    assert_eq!(
        child_refusal(&mut conn, &parent).await,
        format!("derived parent {} is not a committed reading", parent.id.0),
        "no admitted event names a tombstoned parent"
    );

    // An output whose input was archived after the derivation read it is
    // dropped and counted, not refused; the other output is admitted.
    let input = reading("dead", 3, 3, MaterialId::new(), 0);
    let other = reading("dead", 4, 4, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![input.clone(), other.clone()])).await;
    let position = crate::query::current_seq(&mut conn).await.unwrap();
    let read = crate::admission::read_mark(&mut conn).await.unwrap();
    operate(&mut conn, Act::Archive, events(&[&input]), 16).await;
    let dropped = derived("dead.derived", 5, &[&input]);
    let kept = derived("dead.derived", 6, &[&other]);
    let outcome = admit(
        &mut conn,
        &Batch {
            run: RunId::new(),
            kind: BatchKind::Derived {
                derivation: "dead.derived".into(),
                scope: DerivedScope::Position {
                    inputs: vec![input.id.0, other.id.0],
                    position,
                    after: None,
                    read,
                },
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events: vec![dropped.clone(), kept.clone()],
            }],
            archive: vec![],
        },
    )
    .await;
    assert_eq!(
        (outcome.admitted, outcome.superseded_input),
        (1, 1),
        "{outcome:?}"
    );
    assert_eq!(state(&mut conn, &kept).await, "live");
    assert_eq!(
        count(
            &mut conn,
            &format!(
                "SELECT count(*) FROM core.events WHERE id = '{}'",
                dropped.id.0
            )
        )
        .await,
        0
    );
    assert_state_order(&mut conn).await;
}

#[devkit::test]
async fn archive_material_archives_readings(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let m = material(&mut conn, &blob(1)).await;
    let a = reading("mat", 1, 1, m, 0);
    let b = reading("mat", 2, 2, m, 1);
    admit(&mut conn, &batch(vec![a.clone(), b.clone()])).await;
    let child = derived("mat", 3, &[&a]);
    admit(&mut conn, &batch(vec![child.clone()])).await;

    let scope = Scope::Materials { materials: vec![m] };
    let ended = operate(&mut conn, Act::Archive, scope.clone(), 1).await;
    let Ended::Ok {
        counts, operation, ..
    } = ended
    else {
        panic!("{ended:?}");
    };
    assert_eq!(counts.materials, 1);
    assert!(matches!(
        operate(&mut conn, Act::Archive, scope.clone(), 1).await,
        Ended::Ok { counts, .. } if counts == Counts::default()
    ));
    for event in [&a, &b, &child] {
        assert_eq!(state(&mut conn, event).await, "archived");
    }
    let status: (String, uuid::Uuid) =
        sqlx::query_as("SELECT status, status_operation FROM raw.material_state WHERE id = $1")
            .bind(m.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        status,
        (MaterialStatus::Archived.as_db().into(), operation.0)
    );

    // A new stage of the same bytes is a new material, admitted live.
    let again = material(&mut conn, &blob(1)).await;
    let fresh = reading("mat", 1, 1, again, 0);
    admit(&mut conn, &batch(vec![fresh.clone()])).await;
    assert_eq!(state(&mut conn, &fresh).await, "live");

    // Undo of the archive brings the material back with its readings, but
    // not the record that is live again under the new material.
    let refused = operate(&mut conn, Act::Undo, Scope::Operation { operation }, 16).await;
    assert!(matches!(refused, Ended::Refused(_)), "{refused:?}");
    operate(&mut conn, Act::Archive, events(&[&fresh]), 16).await;
    operation_ok(operate(&mut conn, Act::Undo, Scope::Operation { operation }, 16).await);
    for event in [&a, &b, &child] {
        assert_eq!(state(&mut conn, event).await, "live");
    }
    let status: String = sqlx::query_scalar("SELECT status FROM raw.material_state WHERE id = $1")
        .bind(m.0)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(status, "live");
    assert!(matches!(
        operate(&mut conn, Act::Restore, scope, 1).await,
        Ended::Ok { counts, .. } if counts == Counts::default()
    ));
    assert_state_order(&mut conn).await;
}

fn operation_ok(ended: Ended) -> OperationId {
    match ended {
        Ended::Ok { operation, .. } => operation,
        other => panic!("expected ok: {other:?}"),
    }
}

#[devkit::test]
async fn material_tombstone_spares_shared_bytes(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let shared = blob(2);
    let first = material(&mut conn, &shared).await;
    let second = material(&mut conn, &shared).await;
    let unrelated = material(&mut conn, &blob(3)).await;
    for (m, key) in [(first, 1), (second, 2), (unrelated, 3)] {
        admit(&mut conn, &batch(vec![reading("bytes", key, key, m, 0)])).await;
    }
    let before: Vec<(uuid::Uuid, String, i64)> =
        sqlx::query_as("SELECT id, blob, length FROM raw.materials WHERE id = $1")
            .bind(unrelated.0)
            .fetch_all(&mut conn)
            .await
            .unwrap();

    let first_scope = Scope::Materials {
        materials: vec![first],
    };
    assert!(matches!(
        operate(&mut conn, Act::Tombstone, first_scope.clone(), 16).await,
        Ended::Refused(_)
    ));
    operate(&mut conn, Act::Archive, first_scope.clone(), 16).await;
    let Ended::Ok { counts, .. } = operate(&mut conn, Act::Tombstone, first_scope, 16).await else {
        panic!("tombstone refused");
    };
    assert_eq!(counts.bytes_removed, 0);
    assert_eq!(counts.bytes_kept, vec![first.0]);
    let status: String = sqlx::query_scalar("SELECT status FROM core.blobs WHERE hash = $1")
        .bind(&shared)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(status, "present", "another material still holds the bytes");

    let second_scope = Scope::Materials {
        materials: vec![second],
    };
    operate(&mut conn, Act::Archive, second_scope.clone(), 16).await;
    let Ended::Ok { counts, .. } = operate(&mut conn, Act::Tombstone, second_scope, 16).await
    else {
        panic!("tombstone refused");
    };
    assert_eq!(counts.bytes_removed, 1);
    let status: String = sqlx::query_scalar("SELECT status FROM core.blobs WHERE hash = $1")
        .bind(&shared)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(status, "deleting");
    let after: Vec<(uuid::Uuid, String, i64)> =
        sqlx::query_as("SELECT id, blob, length FROM raw.materials WHERE id = $1")
            .bind(unrelated.0)
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(before, after, "unrelated materials are untouched");
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM core.blobs WHERE hash = $1")
            .bind(blob(3))
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        "present"
    );
}

/// A replay of `material` whose new readings are `readings`.
async fn replay(
    conn: &mut AdmissionContext,
    material: MaterialId,
    readings: &[Event],
) -> (OperationId, Outcome) {
    let operation = OperationId::new();
    let mut tx = conn.begin().await.unwrap();
    crate::replay::begin(
        &mut tx,
        operation,
        "agent:test",
        &json!({"selected_materials": [material]}),
    )
    .await
    .unwrap();
    let b = Batch {
        run: RunId(operation.0),
        kind: BatchKind::Replay {
            operation,
            source: None,
            host: None,
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: readings.to_vec(),
        }],
        archive: vec![ArchiveRequest::Replay {
            offsets: None..None,
            failed_records: vec![],
            scope: ReplayScope {
                materials: vec![material],
                ..ReplayScope::default()
            },
            operation,
        }],
    };
    let outcome = tx.admit(&b, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
    (operation, outcome)
}

#[devkit::test]
async fn undo_of_operation_with_unreadable_scope_is_refused(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let m = material(&mut conn, &blob(31)).await;
    let old = reading("replayed", 1, 1, m, 0);
    admit(&mut conn, &batch(vec![old.clone()])).await;
    let new = reading("replayed", 1, 2, m, 0);
    let (replayed, _) = replay(&mut conn, m, std::slice::from_ref(&new)).await;
    for scope in [
        json!({}),
        json!({"selected_materials": "unreadable"}),
        json!({"selected_materials": ["invalid-id"]}),
    ] {
        sqlx::query("UPDATE core.operations SET scope = $2 WHERE id = $1")
            .bind(replayed.0)
            .bind(scope)
            .execute(&mut *conn)
            .await
            .unwrap();
        let Ended::Refused(refusals) = operate(
            &mut conn,
            Act::Undo,
            Scope::Operation {
                operation: replayed,
            },
            16,
        )
        .await
        else {
            panic!("undo must refuse an unreadable replay selection")
        };
        assert_eq!(refusals.len(), 1);
        assert_eq!(refusals[0].member, replayed.0);
        assert!(refusals[0].reason.contains("scope"), "{:?}", refusals);
        assert_eq!(state(&mut conn, &old).await, "archived");
        assert_eq!(state(&mut conn, &new).await, "live");
    }
}

#[devkit::test]
async fn undo_swaps_forever(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let m = material(&mut conn, &blob(4)).await;
    let old = reading("replayed", 1, 1, m, 0);
    admit(&mut conn, &batch(vec![old.clone()])).await;
    let child = derived("replayed.derived", 2, &[&old]);
    admit(&mut conn, &batch(vec![child.clone()])).await;

    let new = reading("replayed", 1, 2, m, 0);
    let (replayed, _) = replay(&mut conn, m, std::slice::from_ref(&new)).await;
    assert_eq!(state(&mut conn, &old).await, "archived");
    assert_eq!(state(&mut conn, &child).await, "archived");
    assert_eq!(state(&mut conn, &new).await, "live");
    let reason: (String, uuid::Uuid) =
        sqlx::query_as("SELECT reason, operation_id FROM audit.archived WHERE event_id = $1")
            .bind(child.id.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(reason, ("replay".into(), replayed.0));

    let mut target = replayed;
    for round in 0..4 {
        target = operation_ok(
            operate(
                &mut conn,
                Act::Undo,
                Scope::Operation { operation: target },
                1,
            )
            .await,
        );
        let (live, archived) = if round % 2 == 0 {
            (&old, &new)
        } else {
            (&new, &old)
        };
        assert_eq!(state(&mut conn, live).await, "live", "round {round}");
        assert_eq!(
            state(&mut conn, archived).await,
            "archived",
            "round {round}"
        );
        assert_eq!(
            state(&mut conn, &child).await,
            if round % 2 == 0 { "live" } else { "archived" },
            "round {round}"
        );
        assert_state_order(&mut conn).await;
    }
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM core.events WHERE source = 'replayed'"
        )
        .await,
        2,
        "the archive holds every reading"
    );
}

/// An undone archive never brings an old aggregate back beside the one
/// recomputed from what is live (docs/lifecycle.md: "Keyed aggregates are
/// not restored as rows").
#[devkit::test]
async fn an_undone_archive_leaves_keyed_aggregates_archived_and_dirties_their_keys(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    let root = reading("removed.fusion", 1, 1, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![root.clone()])).await;
    let figure = derived("metric.hourly", 2, &[&root]);
    admit(&mut conn, &batch(vec![figure.clone()])).await;
    sqlx::query(
        "INSERT INTO derivation.outputs (derivation, key, event_id) VALUES ('metric.hourly', '{\"hour\": 1}', $1)",
    )
    .bind(figure.id.0)
    .execute(&mut *conn)
    .await
    .unwrap();
    let archived = operation_ok(
        operate(
            &mut conn,
            Act::Archive,
            Scope::Source {
                source: "removed.fusion".into(),
                after: None,
                before: None,
            },
            16,
        )
        .await,
    );
    assert_eq!(state(&mut conn, &figure).await, "archived");
    sqlx::query("DELETE FROM derivation.dirty")
        .execute(&mut *conn)
        .await
        .unwrap();
    operate(
        &mut conn,
        Act::Undo,
        Scope::Operation {
            operation: archived,
        },
        16,
    )
    .await;
    assert_eq!(state(&mut conn, &root).await, "live");
    assert_eq!(state(&mut conn, &figure).await, "archived");
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM derivation.dirty WHERE derivation = 'metric.hourly' AND key = '{\"hour\": 1}'"
        )
        .await,
        1,
        "the aggregate is derived again from what is live"
    );
    assert_state_order(&mut conn).await;
}

/// Keys of one keyed derivation, one per event type.
struct OneKey;

impl crate::admission::DirtyKeys for OneKey {
    fn keys(&self, event: &KeyInput<'_>) -> Vec<(String, Value)> {
        vec![("by.type".into(), json!({"type": event.event_type}))]
    }
}

/// Three records of one source, and an archive of the
/// source whose first batch of one root has committed.
async fn archive_after_its_first_batch(conn: &mut AdmissionContext) -> (Operation, Progress) {
    let a = reading("held", 1, 1, MaterialId::new(), 0);
    let b = reading("held", 2, 2, MaterialId::new(), 0);
    let c = reading("held", 3, 3, MaterialId::new(), 0);
    admit(conn, &batch(vec![a, b, c])).await;
    sqlx::query("DELETE FROM derivation.dirty")
        .execute(&mut **conn)
        .await
        .unwrap();
    let op = begin(
        conn,
        Act::Archive,
        "agent:test",
        Scope::Source {
            source: "held".into(),
            after: None,
            before: None,
        },
    )
    .await
    .unwrap();
    let mut tx = conn.begin().await.unwrap();
    let Step::Moved { progress, done, .. } = tx
        .lifecycle_step(&op, Progress::default(), Roots::Query(1), &OneKey, None)
        .await
        .unwrap()
    else {
        panic!("refused");
    };
    tx.commit().await.unwrap();
    assert!(!done);
    (op, progress)
}

async fn dirty_keys(conn: &mut PgConnection, held: &crate::HeldKeys) -> usize {
    crate::derivations::dirty(conn, &["by.type".into()], held, 10)
        .await
        .unwrap()
        .len()
}

#[devkit::test]
async fn dirty_keys_wait_for_operation(db: devkit::pg::TestDatabase) {
    let held = crate::HeldKeys::default();
    let mut conn = context(&db).await.with_held_keys(held.clone());
    let (op, mut progress) = archive_after_its_first_batch(&mut conn).await;
    assert_eq!(
        dirty_keys(&mut conn, &held).await,
        0,
        "no derivation runs over a key the running operation dirtied"
    );

    // A batch that does not commit holds nothing.
    let before = held.now();
    let mut tx = conn.begin().await.unwrap();
    tx.lifecycle_step(&op, progress, Roots::Query(1), &OneKey, None)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(held.now(), before);

    loop {
        let mut tx = conn.begin().await.unwrap();
        let Step::Moved {
            progress: saved,
            done,
            ..
        } = tx
            .lifecycle_step(&op, progress, Roots::Query(1), &OneKey, None)
            .await
            .unwrap()
        else {
            panic!("refused");
        };
        tx.commit().await.unwrap();
        progress = saved;
        if done {
            break;
        }
    }
    assert_eq!(held.now(), crate::Holds::default(), "released at its end");
    assert_eq!(dirty_keys(&mut conn, &held).await, 1);
}

#[devkit::test]
async fn resumed_lifecycle_progress_clears_the_previous_end_position(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let (op, progress) = archive_after_its_first_batch(&mut conn).await;
    let mut tx = conn.begin().await.unwrap();
    tx.end_operation(op.id, OperationResult::StoppedEarly, &[])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    let step = tx
        .lifecycle_step(&op, progress, Roots::Query(1), &OneKey, None)
        .await
        .unwrap();
    assert!(matches!(step, Step::Moved { done: false, .. }));
    tx.commit().await.unwrap();
    let state: (Option<String>, Option<i64>) =
        sqlx::query_as("SELECT result, end_seq FROM core.operations WHERE id = $1")
            .bind(op.id.0)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(state, (None, None));
}

/// An operation stopped early releases what it held with its end.
#[devkit::test]
async fn an_operation_stopped_early_holds_nothing(db: devkit::pg::TestDatabase) {
    let held = crate::HeldKeys::default();
    let mut conn = context(&db).await.with_held_keys(held.clone());
    let (op, _) = archive_after_its_first_batch(&mut conn).await;
    assert_eq!(dirty_keys(&mut conn, &held).await, 0);
    let mut tx = conn.begin().await.unwrap();
    tx.end_operation(op.id, OperationResult::StoppedEarly, &[])
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(dirty_keys(&mut conn, &held).await, 1);
}

/// Holds live in the writer's memory, so a writer that starts after a stop
/// finds the keys of an unfinished operation dirty and free, with nothing to
/// clear first.
#[devkit::test]
async fn keys_held_by_a_stopped_operation_are_free_at_start(db: devkit::pg::TestDatabase) {
    let held = crate::HeldKeys::default();
    let mut stopped = context(&db).await.with_held_keys(held.clone());
    archive_after_its_first_batch(&mut stopped).await;
    assert_eq!(dirty_keys(&mut stopped, &held).await, 0);
    stopped.close().await.unwrap();

    let held = crate::HeldKeys::default();
    let mut started = context(&db).await.with_held_keys(held.clone());
    assert_eq!(dirty_keys(&mut started, &held).await, 1);
}

#[devkit::test]
async fn archive_by_run(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let first = batch(vec![reading("runs", 1, 1, MaterialId::new(), 0)]);
    let run = first.run;
    let kept = reading("runs", 2, 2, MaterialId::new(), 0);
    admit(&mut conn, &first).await;
    admit(&mut conn, &batch(vec![kept.clone()])).await;
    let Ended::Ok { counts, .. } = operate(&mut conn, Act::Archive, Scope::Run { run }, 16).await
    else {
        panic!("refused");
    };
    assert_eq!(counts.archived, [("command.executed".to_owned(), 1)].into());
    assert_eq!(state(&mut conn, &kept).await, "live");
}

#[devkit::test]
async fn restore_rederives_aggregates(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let a = reading("inputs", 1, 1, MaterialId::new(), 0);
    let b = reading("inputs", 2, 2, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![a.clone(), b.clone()])).await;
    let key = json!({"day": "2023-11-14"});
    let old = derived("test.sum", 3, &[&a, &b]);
    admit(
        &mut conn,
        &aggregate("test.sum", key.clone(), 0, old.clone()),
    )
    .await;

    // A key that withdrew the aggregate keeps its membership as history; the
    // restore must not schedule that key again.
    sqlx::query(
        r#"INSERT INTO derivation.outputs (derivation, key, event_id, selected)
           VALUES ('test.sum', '{"day": "withdrawn"}', $1, false)"#,
    )
    .bind(old.id.0)
    .execute(&mut *conn)
    .await
    .unwrap();
    operation(&operate(&mut conn, Act::Archive, events(&[&a]), 16).await);
    assert_eq!(
        state(&mut conn, &old).await,
        "archived",
        "archiving one input archives the aggregate"
    );
    let Ended::Ok {
        counts,
        operation: restore,
        ..
    } = operate(&mut conn, Act::Restore, events(&[&a]), 16).await
    else {
        panic!("restore refused");
    };
    assert_eq!(counts.restored, [("command.executed".to_owned(), 1)].into());
    assert_eq!(counts.derived_again, 1);
    for (event, expected) in [(&a, "live"), (&b, "live"), (&old, "archived")] {
        assert_eq!(state(&mut conn, event).await, expected);
    }
    assert_eq!(
        count(
            &mut conn,
            r#"SELECT count(*) FROM derivation.dirty WHERE key = '{"day": "withdrawn"}'"#
        )
        .await,
        0,
        "a withdrawn membership is not dirtied by the restore"
    );
    let (dirty_seq, end_seq): (i64, Option<i64>) = sqlx::query_as(
        "SELECT d.last_dirty_seq, o.end_seq FROM derivation.dirty d, core.operations o
         WHERE d.derivation = 'test.sum' AND d.key = $1 AND o.id = $2",
    )
    .bind(&key)
    .bind(restore.0)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        Some(dirty_seq),
        end_seq,
        "the restore marks the aggregate's key dirty at its own position"
    );

    // The derivation computes the key again from what is live: a new reading,
    // while the old aggregate row stays archived.
    let new = derived("test.sum", 3, &[&a, &b]);
    let outcome = admit(
        &mut conn,
        &aggregate("test.sum", key, dirty_seq, new.clone()),
    )
    .await;
    assert_eq!(outcome.admitted, 1, "{outcome:?}");
    assert_ne!(new.id, old.id);
    assert_eq!(state(&mut conn, &new).await, "live");
    assert_eq!(state(&mut conn, &old).await, "archived");
    assert_eq!(
        count(
            &mut conn,
            "SELECT count(*) FROM derivation.dirty WHERE derivation = 'test.sum'"
        )
        .await,
        0
    );
    assert_state_order(&mut conn).await;

    // A restore of an operation that moved in several batches brings back
    // exactly the chains that operation moved.
    let moved: Vec<Event> = (4..=6)
        .map(|k| reading("several", k, k, MaterialId::new(), 0))
        .collect();
    let apart = reading("several", 7, 7, MaterialId::new(), 0);
    for event in moved.iter().chain([&apart]) {
        admit(&mut conn, &batch(vec![event.clone()])).await;
    }
    operation(&operate(&mut conn, Act::Archive, events(&[&apart]), 16).await);
    let archived = operation(
        &operate(
            &mut conn,
            Act::Archive,
            Scope::Source {
                source: "several".into(),
                after: None,
                before: None,
            },
            1,
        )
        .await,
    );
    let batches: i64 = sqlx::query_scalar(
        "SELECT (progress->>'batches')::bigint FROM core.operations WHERE id = $1",
    )
    .bind(archived.0)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(batches, 3);
    let Ended::Ok { counts, .. } = operate(
        &mut conn,
        Act::Restore,
        Scope::Operation {
            operation: archived,
        },
        1,
    )
    .await
    else {
        panic!("restore refused");
    };
    assert_eq!(counts.restored, [("command.executed".to_owned(), 3)].into());
    for event in &moved {
        assert_eq!(state(&mut conn, event).await, "live");
    }
    assert_eq!(state(&mut conn, &apart).await, "archived");
}

/// The readings archived by `operation`, each with its reason.
async fn archived_by(
    conn: &mut PgConnection,
    operation: OperationId,
) -> BTreeSet<(uuid::Uuid, String)> {
    sqlx::query_as("SELECT event_id, reason FROM audit.archived WHERE operation_id = $1")
        .bind(operation.0)
        .fetch_all(&mut *conn)
        .await
        .unwrap()
        .into_iter()
        .collect()
}

#[devkit::test]
async fn replay_archives_replaced_readings_of_a_material(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let m = material(&mut conn, &blob(7)).await;
    let n = material(&mut conn, &blob(8)).await;
    let first = reading("replayed", 1, 1, m, 0);
    let second = reading("replayed", 2, 2, m, 1);
    let elsewhere = reading("replayed", 3, 3, n, 0);
    admit(
        &mut conn,
        &batch(vec![first.clone(), second.clone(), elsewhere.clone()]),
    )
    .await;
    let child = derived("replayed.derived", 4, &[&first]);
    admit(&mut conn, &batch(vec![child.clone()])).await;

    let once = [
        reading("replayed", 1, 1, m, 0),
        reading("replayed", 2, 5, m, 1),
    ];
    let (replayed, outcome) = replay(&mut conn, m, &once).await;
    assert_eq!(
        (outcome.replay_archived, outcome.admitted),
        (3, 2),
        "{outcome:?}"
    );
    let reason = "replay".to_owned();
    assert_eq!(
        archived_by(&mut conn, replayed).await,
        [
            (first.id.0, reason.clone()),
            (second.id.0, reason.clone()),
            (child.id.0, reason.clone()),
        ]
        .into(),
        "exactly the replaced readings and their chains, reason replay"
    );
    for event in &once {
        assert!(![first.id, second.id].contains(&event.id));
        assert_eq!(state(&mut conn, event).await, "live");
    }
    assert_eq!(state(&mut conn, &elsewhere).await, "live");

    let twice = [
        reading("replayed", 1, 1, m, 0),
        reading("replayed", 2, 5, m, 1),
    ];
    let (replayed_again, outcome) = replay(&mut conn, m, &twice).await;
    assert_eq!(
        (outcome.replay_archived, outcome.admitted),
        (2, 2),
        "{outcome:?}"
    );
    assert_eq!(
        archived_by(&mut conn, replayed_again).await,
        [(once[0].id.0, reason.clone()), (once[1].id.0, reason)].into()
    );
    // Each record: the original and the first replay's reading archived, the
    // second replay's live.
    for (original, first_replay, second_replay) in [
        (&first, &once[0], &twice[0]),
        (&second, &once[1], &twice[1]),
    ] {
        assert_eq!(state(&mut conn, original).await, "archived");
        assert_eq!(state(&mut conn, first_replay).await, "archived");
        assert_eq!(state(&mut conn, second_replay).await, "live");
    }
    assert_eq!(state(&mut conn, &elsewhere).await, "live");
    assert_state_order(&mut conn).await;
}

/// How many index, embedding and keyed output rows hold `events`.
async fn copies(conn: &mut PgConnection, events: &[uuid::Uuid]) -> (i64, i64, i64, i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT count(*) FROM core.search_text WHERE event_id = ANY($1)),
                (SELECT count(*) FROM core.search_text WHERE event_id = ANY($1) AND trigram),
                (SELECT count(*) FROM core.embedding_vectors WHERE target_id = ANY($1)),
                (SELECT count(*) FROM derivation.outputs WHERE event_id = ANY($1)),
                (SELECT count(*) FROM core.library_copy_fields WHERE event_id = ANY($1))",
    )
    .bind(events)
    .fetch_one(&mut *conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn tombstone_clears_copies(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let e = reading("copies", 1, 1, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![e.clone()])).await;
    let summary = derived("copies.sum", 2, &[&e]);
    admit(
        &mut conn,
        &aggregate("copies.sum", json!({"all": true}), 0, summary.clone()),
    )
    .await;
    crate::read_models::tests::catch_up_search_text(&mut conn)
        .await
        .unwrap();
    let ids = [e.id.0, summary.id.0];
    for id in ids {
        sqlx::query(
            "INSERT INTO core.embedding_vectors (embedding_id, target_id, coverage) VALUES ($1, $2, 'unavailable')",
        )
        .bind(uuid::Uuid::now_v7())
        .bind(id)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    sqlx::query("INSERT INTO core.library_copy_fields (event_id) VALUES ($1)")
        .bind(e.id.0)
        .execute(&mut *conn)
        .await
        .unwrap();
    assert_eq!(copies(&mut conn, &ids).await, (2, 2, 2, 1, 1));

    operation(&operate(&mut conn, Act::Archive, events(&[&e]), 16).await);
    operation(&operate(&mut conn, Act::Tombstone, events(&[&e]), 16).await);
    for event in [&e, &summary] {
        assert_eq!(state(&mut conn, event).await, "tombstoned");
    }
    assert_eq!(copies(&mut conn, &ids).await, (0, 0, 0, 0, 0));
}

#[devkit::test]
async fn as_of_reads_match_the_live_set_at_each_position(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let m = material(&mut conn, &blob(9)).await;
    let a = reading("history", 1, 1, MaterialId::new(), 0);
    let b = reading("history", 2, 2, m, 0);
    let b_again = reading("history", 2, 3, m, 0);
    let start = crate::query::current_seq(&mut conn).await.unwrap();
    // The live set at each commit position from `start` on, as the script
    // makes it; every step but the replay takes one position.
    let mut expected: Vec<BTreeSet<String>> = vec![BTreeSet::new()];
    let live = |events: &[&Event]| -> BTreeSet<String> {
        events.iter().map(|e| e.id.0.to_string()).collect()
    };
    admit(&mut conn, &batch(vec![a.clone()])).await;
    expected.push(live(&[&a]));
    admit(&mut conn, &batch(vec![b.clone()])).await;
    expected.push(live(&[&a, &b]));
    operation(&operate(&mut conn, Act::Archive, events(&[&a]), 16).await);
    expected.push(live(&[&b]));
    // A replay archives at one position and admits at the next.
    replay(&mut conn, m, std::slice::from_ref(&b_again)).await;
    expected.push(live(&[]));
    expected.push(live(&[&b_again]));
    operation(&operate(&mut conn, Act::Restore, events(&[&a]), 16).await);
    expected.push(live(&[&a, &b_again]));
    operation(&operate(&mut conn, Act::Archive, events(&[&b_again]), 16).await);
    expected.push(live(&[&a]));
    let end = crate::query::current_seq(&mut conn).await.unwrap();
    assert_eq!(
        end - start,
        i64::try_from(expected.len()).unwrap() - 1,
        "commit positions are dense"
    );

    let at = sinex_query::Context::utc("2023-11-15T00:00:00Z".parse().unwrap());
    for (position, live) in (start..=end).zip(&expected) {
        let answer = crate::query::run(
            &mut conn,
            &format!("events where source = history | fields id | as of seq {position}"),
            None,
            &at,
            &crate::query::Page::default(),
        )
        .await
        .unwrap();
        let read: BTreeSet<String> = answer
            .rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(&read, live, "as of seq {position}");
        let selection = crate::snapshot::Selection {
            position,
            kinds: &["command.executed".into()],
            classes: &["open".into()],
        };
        let snapshot = crate::snapshot::readings(&mut conn, &selection, None, 10)
            .await
            .unwrap();
        assert!(snapshot.iter().all(|row| !row.history_unknown));
        let ids: Vec<_> = snapshot.iter().map(|row| row.id).collect();
        let details = crate::query::read_events(&mut conn, &ids, Some(position))
            .await
            .unwrap();
        let visible: BTreeSet<_> = snapshot
            .iter()
            .filter(|row| !row.archived)
            .map(|row| row.id.to_string())
            .collect();
        assert_eq!(&visible, live, "snapshot at {position}");
        assert_eq!(details.len(), ids.len());
        for (id, detail) in ids.iter().zip(details) {
            assert_eq!(
                detail["state"],
                if live.contains(&id.to_string()) {
                    "live"
                } else {
                    "archived"
                }
            );
        }
    }
}

#[devkit::test]
async fn deletion_marker_is_atomic_with_catalog_transition_and_material_readmission(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    let dir = tempfile::tempdir().unwrap();
    let blobs = crate::Blobs::open(dir.path()).unwrap();
    let name = blobs.put(b"abc").unwrap();
    material(&mut conn, &name).await;
    crate::blobs::commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&name))
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    bytes::mark_removing(&mut tx, std::slice::from_ref(&name))
        .await
        .unwrap();
    let marked: bool = sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
        .bind(&name)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert!(marked, "marking does not wait for another extent commit");
    tx.rollback().await.unwrap();
    let marked: bool = sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
        .bind(&name)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(!marked);
    let mut tx = conn.begin().await.unwrap();
    bytes::mark_removing(&mut tx, std::slice::from_ref(&name))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let (removed, left) = remove_unreferenced(&mut conn, &blobs).await.unwrap();
    assert!(
        removed.is_empty() && left.is_empty(),
        "a material still holds these bytes"
    );
    let marked: bool = sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
        .bind(&name)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(!marked, "cancelling deletion clears its marker immediately");
    let mut tx = conn.begin().await.unwrap();
    bytes::mark_removing(&mut tx, std::slice::from_ref(&name))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    // Admission restores an existing descriptor even when no new bytes were prepared.
    let id = MaterialId::new();
    admit(
        &mut conn,
        &stage(id, &name, reading("staged", 42, 42, id, 0)),
    )
    .await;
    let marked: bool = sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
        .bind(&name)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(!marked);
    drop(blobs);
    let reopened = crate::Blobs::open(dir.path()).unwrap();
    reopened.recover(&mut conn).await.unwrap();
    assert_eq!(
        reopened
            .read(&reopened.locate(&mut conn, &name).await.unwrap())
            .unwrap(),
        b"abc"
    );
}

#[devkit::test]
async fn deleting_a_direct_blob_preserves_its_bytes_as_a_held_chunk_then_reclaims_them(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    let dir = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let blobs = crate::Blobs::open(dir.path()).unwrap();
    let direct = blobs.put(b"abc").unwrap();
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,3,'present')")
        .bind(&direct)
        .execute(&mut *conn)
        .await
        .unwrap();
    crate::blobs::commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&direct))
        .await
        .unwrap();
    let direct_bytes = blobs.locate(&mut conn, &direct).await.unwrap();
    // First mark the directly stored blob. Later admission of the chunked blob
    // must clear the marker without appending those bytes again.
    let mut tx = conn.begin().await.unwrap();
    bytes::mark_removing(&mut tx, std::slice::from_ref(&direct))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let parent = format!("blake3:{}", blake3::hash(b"abcxyz").to_hex());
    let other = hashed_blobs::Preparation::new(scratch.path())
        .unwrap()
        .plain_checked(b"xyz".as_slice(), 3, || Ok::<_, hashed_blobs::Error>(()))
        .unwrap();
    blobs
        .put_chunks(
            &parent,
            6,
            vec![
                (
                    direct.clone(),
                    crate::blobs::ChunkBytes::Located(direct_bytes),
                ),
                (
                    other.hash().to_string(),
                    crate::blobs::ChunkBytes::Prepared(other),
                ),
            ],
        )
        .unwrap();
    let (removed, left) = remove_unreferenced(&mut conn, &blobs).await.unwrap();
    assert!(
        !owned_blob_removed(&mut conn, &direct).await.unwrap(),
        "pending chunk still holds the direct extent"
    );
    assert_eq!(removed, std::slice::from_ref(&direct));
    assert!(left.is_empty());
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &parent).await.unwrap())
            .unwrap(),
        b"abcxyz",
        "pending chunk references survive direct removal"
    );
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,6,'present')")
        .bind(&parent)
        .execute(&mut *conn)
        .await
        .unwrap();
    crate::blobs::commit_pending_extents(&mut conn, &blobs, std::slice::from_ref(&parent))
        .await
        .unwrap();
    let marked: bool = sqlx::query_scalar("SELECT deleting FROM core.blob_extents WHERE hash=$1")
        .bind(&direct)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(!marked);
    // Repeating the lifecycle transition with an existing blob sharing the
    // extent also keeps that extent readable.
    sqlx::query("UPDATE core.blobs SET status='present' WHERE hash=$1")
        .bind(&direct)
        .execute(&mut *conn)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    bytes::mark_removing(&mut tx, std::slice::from_ref(&direct))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    drop(blobs);
    let blobs = crate::Blobs::open(dir.path()).unwrap();
    blobs.recover(&mut conn).await.unwrap();
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &parent).await.unwrap())
            .unwrap(),
        b"abcxyz"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM core.blobs WHERE hash=$1")
        .bind(&direct)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(status, "removed");
    drop(blobs);
    let blobs = crate::Blobs::open(dir.path()).unwrap();
    blobs.recover(&mut conn).await.unwrap();
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &parent).await.unwrap())
            .unwrap(),
        b"abcxyz"
    );
    let mut tx = conn.begin().await.unwrap();
    bytes::mark_removing(&mut tx, std::slice::from_ref(&parent))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let (removed, left) = remove_unreferenced(&mut conn, &blobs).await.unwrap();
    assert!(owned_blob_removed(&mut conn, &direct).await.unwrap());
    assert_eq!(removed, [parent]);
    assert!(left.is_empty());
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM core.blob_extents")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(
        remaining, 0,
        "removing the last blob citing them reclaims every chunk"
    );
}

mod compressed;
mod source;
mod status_readings;

/// One restore batch gives every restored reading one position. A per-event
/// page that ends inside that position must resume inside it, not after it.
#[devkit::test]
async fn per_event_paging_resumes_inside_one_restore_position(db: devkit::pg::TestDatabase) {
    use crate::derivations::{Cursor, InputStream, behind};
    let mut conn = context(&db).await;
    let readings: Vec<Event> = (1..=5)
        .map(|key| reading("restored", key, key, MaterialId::new(), 0))
        .collect();
    admit(&mut conn, &batch(readings.clone())).await;
    let all: Vec<&Event> = readings.iter().collect();
    operation(&operate(&mut conn, Act::Archive, events(&all), 16).await);
    let before_restore = crate::query::current_seq(&mut conn).await.unwrap();
    operation(&operate(&mut conn, Act::Restore, events(&all), 16).await);
    let restored: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT commit_seq) FROM audit.archive_changes WHERE NOT archived",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(restored, 1, "the restore is one position");

    let kinds = vec!["command.executed".to_owned()];
    let expected: BTreeSet<_> = readings.iter().map(|e| e.id.0).collect();
    // A trial enumerates admissions once. Progress inside a restore still
    // distinguishes the restored inputs production has yet to visit.
    let live = InputStream::Admissions
        .page(&mut conn, &kinds, Cursor::default(), 100, i64::MAX)
        .await
        .unwrap();
    assert_eq!(live.len(), expected.len());
    assert_eq!(
        live.iter()
            .map(|row| row.event.id.0)
            .collect::<BTreeSet<_>>(),
        expected
    );
    // A page ends at its row limit or, with a one-byte budget, after each row.
    for (rows, bytes) in [(2, i64::MAX), (1000, 1)] {
        let mut cursor = Cursor::through(before_restore);
        let mut seen = BTreeSet::new();
        loop {
            let page = InputStream::Changes
                .page(&mut conn, &kinds, cursor, rows, bytes)
                .await
                .unwrap();
            let Some(last) = page.last() else { break };
            cursor = Cursor::past(last);
            for row in &page {
                assert!(
                    seen.insert(row.event.id.0),
                    "read twice: {}",
                    row.event.id.0
                );
            }
            let remaining = behind(&mut conn, cursor, &live).await.unwrap();
            assert_eq!(
                remaining,
                expected
                    .difference(&seen)
                    .copied()
                    .collect::<std::collections::HashSet<_>>()
            );
        }
        assert_eq!(seen, expected, "rows {rows}, bytes {bytes}");
    }
}

/// The saved cursor moves only forward, and a batch that covers part of a
/// position leaves the rest of it to be read again after a restart.
#[devkit::test]
async fn per_event_cursor_saves_inside_a_position(db: devkit::pg::TestDatabase) {
    use crate::derivations::{Cursor, cursor};
    let mut conn = context(&db).await;
    let input = reading("cursor", 1, 1, MaterialId::new(), 0);
    admit(&mut conn, &batch(vec![input.clone()])).await;
    let position = crate::query::current_seq(&mut conn).await.unwrap();
    let low = uuid::Uuid::from_u128(1);
    let high = uuid::Uuid::from_u128(2);
    let save = |after: Option<uuid::Uuid>| Batch {
        run: RunId::new(),
        kind: BatchKind::Derived {
            derivation: "cursor.derived".into(),
            scope: DerivedScope::Position {
                inputs: vec![],
                position,
                after,
                read: ReadMark::default(),
            },
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![],
        }],
        archive: vec![],
    };
    admit(&mut conn, &save(Some(high))).await;
    assert_eq!(
        cursor(&mut conn, "cursor.derived").await.unwrap(),
        Cursor {
            seq: position,
            after: Some(high)
        }
    );
    admit(&mut conn, &save(Some(low))).await;
    assert_eq!(
        cursor(&mut conn, "cursor.derived").await.unwrap(),
        Cursor {
            seq: position,
            after: Some(high)
        },
        "an earlier input does not move the cursor back"
    );
    admit(&mut conn, &save(None)).await;
    assert_eq!(
        cursor(&mut conn, "cursor.derived").await.unwrap(),
        Cursor::through(position)
    );
}

/// A stored comparison names its old outputs; their payloads are read through
/// the reader's grants and are gone once the output is tombstoned.
#[devkit::test]
async fn stored_comparisons_show_old_outputs_through_visibility(db: devkit::pg::TestDatabase) {
    use crate::derivations::{StoredComparison, comparisons, store_comparison};
    let mut conn = context(&db).await;
    let mut old = reading("compared", 1, 1, MaterialId::new(), 0);
    old.class = Class::Guarded;
    admit(&mut conn, &batch(vec![old.clone()])).await;
    store_comparison(
        &mut conn,
        &StoredComparison {
            id: 0,
            derivation: "compared".into(),
            version: 2,
            range: None,
            made_at: Timestamp::from_unix_secs(1_700_000_000).unwrap(),
            keys: 1,
            unchanged: 0,
            added: 0,
            changed: 1,
            removed: 0,
            examples: json!([{
                "kind": "changed", "key": "k",
                "old": {"event": old.id.0, "class": "guarded", "hash": "h"},
                "new": {"event": null, "class": "guarded", "hash": "g"},
            }]),
            context: json!({}),
        },
    )
    .await
    .unwrap();
    let shown = |kept: Vec<StoredComparison>| kept[0].examples[0]["old"].clone();

    crate::query::set_grants(&mut conn, "").await.unwrap();
    let ungranted = shown(
        comparisons(&mut conn, Some("compared"), 1, None)
            .await
            .unwrap(),
    );
    assert_eq!(ungranted["payload"], json!({"withheld": "guarded"}));
    crate::query::set_grants(&mut conn, "guarded")
        .await
        .unwrap();
    let granted = shown(
        comparisons(&mut conn, Some("compared"), 1, None)
            .await
            .unwrap(),
    );
    assert_eq!(granted["payload"], old.payload);

    operation(&operate(&mut conn, Act::Archive, events(&[&old]), 16).await);
    operation(&operate(&mut conn, Act::Tombstone, events(&[&old]), 16).await);
    let erased = shown(
        comparisons(&mut conn, Some("compared"), 1, None)
            .await
            .unwrap(),
    );
    assert!(erased.get("payload").is_none(), "{erased}");
    let stored: Value = sqlx::query_scalar("SELECT examples FROM derivation.comparisons")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(
        !stored.to_string().contains("cmd-1"),
        "no payload copy is stored: {stored}"
    );
}

pub(crate) async fn move_events(
    conn: &mut PgConnection,
    act: Act,
    events: Vec<sinex_model::EventId>,
    keys: &dyn DirtyKeys,
) -> Ended {
    let op = begin(
        conn,
        act,
        "test",
        Scope::Events {
            events,
            query: None,
        },
    )
    .await
    .unwrap();
    drive_on(conn, &op, 64, keys).await.unwrap()
}
#[devkit::test]
async fn preview_releases_event_and_material_claims_together(db: devkit::pg::TestDatabase) {
    for with_material in [false, true] {
        let mut conn = context(&db).await;
        let base = if with_material { 10 } else { 20 };
        let joint = blob(base);
        let selected = material(&mut conn, &joint).await;
        let outside = material(&mut conn, &blob(base + 1)).await;
        let event = reading("preview", base, base, selected, 0);
        let other = reading("preview", base + 1, base + 1, outside, 0);
        admit(&mut conn, &batch(vec![event.clone(), other.clone()])).await;
        let sole = blob(base + 2);
        let shared = blob(base + 3);
        sqlx::query(
            "INSERT INTO core.blobs(hash,size,status) VALUES ($1,3,'present'),($2,3,'present')",
        )
        .bind(&sole)
        .bind(&shared)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO core.event_blobs(event_id,blob) VALUES ($1,$2),($1,$3),($1,$4),($5,$4)",
        )
        .bind(event.id.0)
        .bind(&sole)
        .bind(&joint)
        .bind(&shared)
        .bind(other.id.0)
        .execute(&mut conn)
        .await
        .unwrap();
        let scope = if with_material {
            Scope::Materials {
                materials: vec![selected],
            }
        } else {
            events(&[&event])
        };
        operation(&operate(&mut conn, Act::Archive, scope.clone(), 1).await);
        let op = begin(&mut conn, Act::Tombstone, "agent:test", scope)
            .await
            .unwrap();
        let operations = count(&mut conn, "SELECT count(*) FROM core.operations").await;
        let mut tx = conn.begin().await.unwrap();
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *tx)
            .await
            .unwrap();
        let preview = compare(&mut tx, &op, 1).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            count(&mut conn, "SELECT count(*) FROM core.operations").await,
            operations
        );
        assert!(preview.refusals.is_empty());
        assert_eq!(
            preview.counts.bytes_removed,
            if with_material { 2 } else { 1 }
        );
        assert!(preview.counts.bytes_kept.is_empty());
        let Ended::Ok { counts, .. } = drive_on(&mut conn, &op, 1, &NoDerivations).await.unwrap()
        else {
            panic!("tombstone refused")
        };
        assert_eq!(counts.bytes_removed, preview.counts.bytes_removed);
        assert_eq!(counts.bytes_kept, preview.counts.bytes_kept);
        let surviving: String = sqlx::query_scalar("SELECT status FROM core.blobs WHERE hash=$1")
            .bind(&shared)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(surviving, "present");
    }
}
