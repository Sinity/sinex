use super::*;
use crate::commit_log::{Change, ChangeCursor, changes_page};
use sinex_model::lifecycle::Act;
use sinex_model::{
    Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
    RecordOutcome, RunId, Timestamp,
};

fn event(command: &str, order: i64) -> Event {
    let payload = sinex_model::event_types::CommandExecuted {
        native_id: "fixture-command".into(),
        command: command.into(),
        cwd: "/fixture".into(),
        session: "fixture-shell".into(),
        hostname: "fixture-host".into(),
        started_at: Timestamp::from_unix_secs(100).unwrap(),
        duration_ns: None,
        exit_code: Some(0),
        deleted_at: None,
        author: None,
        intent: None,
        shell: None,
        extra: Default::default(),
    };
    Event::build(
        &payload,
        "fixture.commands",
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
async fn admit(conn: &mut crate::AdmissionContext, events: Vec<Event>) {
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "fixture".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &crate::NoDerivations)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}
fn tuple(entry: &crate::commit_log::CommittedChange) -> Option<(i64, Uuid, &'static str)> {
    match &entry.change {
        Change::Event(event) => Some((entry.position, event.row.id, "event")),
        Change::Archive(change) => Some((
            entry.position,
            change.archive.event_id,
            if change.archive.archived {
                "archived"
            } else {
                "restored"
            },
        )),
        Change::Tombstoned(change) => Some((entry.position, change.event_id, "tombstoned")),
        Change::PositionComplete => None,
    }
}
#[devkit::test]
async fn changes_reader_preserves_event_and_visibility_order_across_tiny_pages(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let first = event("first", 1);
    let first_id = first.id;
    admit(&mut conn, vec![first]).await;
    let second = event("second", 2);
    let second_id = second.id;
    admit(&mut conn, vec![second]).await;
    for act in [Act::Archive, Act::Restore] {
        let ended = crate::lifecycle::tests::move_events(
            &mut conn,
            act,
            vec![second_id],
            &crate::NoDerivations,
        )
        .await;
        assert!(
            matches!(ended, crate::lifecycle::Ended::Ok { .. }),
            "{ended:?}"
        );
    }
    let mut cursor = ChangeCursor::after(0);
    let mut tuples = vec![];
    let mut completed = vec![];
    loop {
        let page = changes_page(&mut conn, cursor, 1, 1).await.unwrap();
        assert!(page.gap.is_none());
        if page.entries.is_empty() {
            break;
        }
        assert_eq!(page.entries.len(), 1);
        let entry = &page.entries[0];
        if let Some(tuple) = tuple(entry) {
            tuples.push(tuple)
        } else {
            completed.push(entry.position)
        }
        cursor = page.next.unwrap();
    }
    assert_eq!(
        tuples,
        [
            (1, first_id.0, "event"),
            (2, second_id.0, "event"),
            (2, first_id.0, "archived"),
            (3, second_id.0, "archived"),
            (4, second_id.0, "restored")
        ]
    );
    assert_eq!(completed, [1, 2, 3, 4]);
}
async fn tombstone_fixture(conn: &mut PgConnection, n: i64) {
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("UPDATE core.counters SET value=$1 WHERE name='commit_seq'")
        .bind(n + 2)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO core.event_tombstones(event_id,source,event_type,operation_id,commit_seq,original_commit_seq,class) SELECT md5(i::text)::uuid,'fixture','command.executed',$2,$1+2,i,'open' FROM generate_series(1,$1) i")
        .bind(n).bind(Uuid::now_v7()).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO audit.archive_changes(change_seq,event_id,commit_seq,archived,reason) OVERRIDING SYSTEM VALUE SELECT i,md5(i::text)::uuid,$1+1,true,'archive' FROM generate_series(1,$1) i")
        .bind(n).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
}
#[devkit::test]
async fn tombstone_order_needs_no_position_log_and_unknown_history_is_a_named_gap(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    tombstone_fixture(&mut conn, 1).await;
    let page = changes_page(&mut conn, ChangeCursor::after(0), 100, 100000)
        .await
        .unwrap();
    assert!(page.gap.is_none());
    let id = Uuid::parse_str("c4ca4238-a0b9-2382-0dcc-509a6f75849b").unwrap();
    assert_eq!(
        page.entries.iter().filter_map(tuple).collect::<Vec<_>>(),
        [(2, id, "archived"), (3, id, "tombstoned")]
    );
    assert_eq!(
        page.entries
            .iter()
            .filter(|entry| matches!(entry.change, Change::PositionComplete))
            .map(|entry| entry.position)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    sqlx::query("ALTER TABLE core.event_tombstones DROP CONSTRAINT tombstone_history_complete")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE core.event_tombstones SET original_commit_seq=NULL")
        .execute(&mut conn)
        .await
        .unwrap();
    let page = changes_page(&mut conn, ChangeCursor::after(0), 100, 100000)
        .await
        .unwrap();
    assert!(page.entries.is_empty());
    assert!(
        page.gap
            .unwrap()
            .reason
            .starts_with("commit_history_position_unknown:")
    );
}
/// Positions that hold no change (transactions that admitted nothing) leave
/// no row. Runs of them longer than a page cost no pages: completion is
/// cumulative, and the snapshot's head marker covers every position up to it.
#[devkit::test]
async fn runs_of_empty_positions_longer_than_a_page_reach_the_head(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut positions = PgConnection::connect(&db.url(None)).await.unwrap();
    async fn empty_run(positions: &mut PgConnection) {
        for _ in 0..10 {
            let mut tx = positions.begin().await.unwrap();
            crate::commit_log::allocate_position(&mut tx).await.unwrap();
            tx.commit().await.unwrap();
        }
    }
    let first = event("before the empty run", 1);
    let first_id = first.id;
    admit(&mut conn, vec![first]).await;
    empty_run(&mut positions).await;
    let second = event("between empty runs", 2);
    let second_id = second.id;
    admit(&mut conn, vec![second]).await;
    empty_run(&mut positions).await;
    let head = crate::commit_log::latest(&mut positions).await.unwrap();
    assert_eq!(head, 22);
    let mut cursor = ChangeCursor::after(0);
    let (mut tuples, mut completed, mut pages) = (vec![], vec![], 0);
    loop {
        let page = changes_page(&mut conn, cursor, 3, i64::MAX).await.unwrap();
        assert!(page.gap.is_none());
        if page.entries.is_empty() {
            break;
        }
        pages += 1;
        for entry in &page.entries {
            match tuple(entry) {
                Some(tuple) => tuples.push(tuple),
                None => completed.push(entry.position),
            }
        }
        cursor = page.next.unwrap();
    }
    assert_eq!(
        tuples,
        [
            (1, first_id.0, "event"),
            (12, second_id.0, "event"),
            (12, first_id.0, "archived")
        ]
    );
    assert_eq!(completed, [1, 12, head]);
    assert_eq!(pages, 2);

    let (mut events, mut reached) = (vec![], 0);
    loop {
        let page = crate::commit_log::tests::after(&mut conn, reached, 3, i64::MAX)
            .await
            .unwrap();
        let Some(up_to) = page.up_to else { break };
        assert!(up_to > reached);
        events.extend(page.events.iter().map(|e| (e.row.commit_seq, e.row.id)));
        reached = up_to;
    }
    assert_eq!(events, [(1, first_id.0), (12, second_id.0)]);
    assert_eq!(reached, head);
}

#[devkit::test]
async fn one_hundred_thousand_sibling_changes_do_not_form_a_page_or_checkpoint_cap(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    const N: i64 = 100_000;
    tombstone_fixture(&mut conn, N).await;
    let mut cursor = ChangeCursor::after(N);
    let mut seen = 0;
    let mut pages = 0;
    loop {
        let page = changes_page(&mut conn, cursor, 8192, 8 * 1024 * 1024)
            .await
            .unwrap();
        assert!(page.gap.is_none());
        assert!(!page.entries.is_empty());
        pages += 1;
        let mut complete = false;
        for entry in &page.entries {
            if complete {
                break;
            }
            assert_eq!(entry.position, N + 1);
            match &entry.change {
                Change::Archive(_) => seen += 1,
                Change::PositionComplete => {
                    assert_eq!(seen, N);
                    complete = true
                }
                _ => panic!("only archive siblings before their completion marker"),
            }
        }
        cursor = page.next.unwrap();
        if complete {
            break;
        }
    }
    assert!(pages > 1);
    assert_eq!(seen, N);
}

#[devkit::test]
async fn reference_pages_preserve_partial_positions_and_at_head_checks(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let start = crate::commit_log::StreamStart::establish(&mut conn)
        .await
        .unwrap();
    let mut first = event("first reference", 1);
    first.id =
        sinex_model::EventId(Uuid::parse_str("01800000-0000-7000-8000-000000000010").unwrap());
    admit(&mut conn, vec![first]).await;
    sqlx::query("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .execute(&mut *conn)
        .await
        .unwrap();
    // A later admission can have an old UUID and land in an old compressed
    // time chunk. Commit position, rather than UUID age, defines this suffix.
    let mut later = event("second reference", 2);
    later.id =
        sinex_model::EventId(Uuid::parse_str("01800000-0000-7000-8000-000000000001").unwrap());
    admit(&mut conn, vec![later]).await;
    let complete = changes_page(&mut conn, ChangeCursor::after(0), 100, i64::MAX)
        .await
        .unwrap();
    let expected: Vec<_> = complete.entries.iter().filter_map(tuple).collect();
    let mut cursor = ChangeCursor::after(0);
    let mut actual = Vec::new();
    let mut last = 0;
    loop {
        let page = crate::commit_log::stream_changes_after_start(&mut conn, cursor, &start, 1, 1)
            .await
            .unwrap();
        assert!(page.gap.is_none());
        if page.entries.is_empty() {
            break;
        }
        assert_eq!(page.entries.len(), 1);
        let entry = &page.entries[0];
        match &entry.change {
            Change::Event(e) => actual.push((entry.position, e.id, "event")),
            Change::PositionComplete => last = entry.position,
            Change::Archive(change) => actual.push((
                entry.position,
                change.archive.event_id,
                if change.archive.archived {
                    "archived"
                } else {
                    "restored"
                },
            )),
            Change::Tombstoned(change) => {
                actual.push((entry.position, change.event_id, "tombstoned"))
            }
        }
        cursor = entry.cursor();
    }
    assert_eq!(actual, expected);
    assert_eq!(last, complete.entries.last().unwrap().position);
    // An exclusive history lock proves the complete-at-head path does not even
    // acquire a relation lock on events. A partial cursor still reads its marker.
    let mut blocker = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut lock = blocker.begin().await.unwrap();
    sqlx::query("LOCK TABLE core.events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    sqlx::query("SET statement_timeout='500ms'")
        .execute(&mut *conn)
        .await
        .unwrap();
    let page = crate::commit_log::stream_changes_after_start(
        &mut conn,
        ChangeCursor::after(last),
        &start,
        10,
        4096,
    )
    .await
    .unwrap();
    assert!(page.entries.is_empty());
    let mut wrong = start.clone();
    wrong.store = "other synthetic store".into();
    assert!(
        crate::commit_log::stream_changes_after_start(
            &mut conn,
            ChangeCursor::after(last),
            &wrong,
            10,
            4096
        )
        .await
        .is_err()
    );
    lock.rollback().await.unwrap();
    sqlx::query("RESET statement_timeout")
        .execute(&mut *conn)
        .await
        .unwrap();
    // Generic readers keep their historical-gap refusal even at the head.
    sqlx::raw_sql(
        "ALTER TABLE core.event_tombstones DROP CONSTRAINT tombstone_history_complete;
      INSERT INTO core.event_tombstones(event_id,source,event_type,operation_id)
      VALUES(uuidv7(),'synthetic','example.event',uuidv7())",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    assert!(
        changes_page(&mut conn, ChangeCursor::after(last), 10, 4096)
            .await
            .unwrap()
            .gap
            .is_some()
    );
}
