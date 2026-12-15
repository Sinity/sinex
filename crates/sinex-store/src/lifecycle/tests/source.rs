use super::*;
use futures::TryStreamExt;
use sinex_model::{EventPayload, event_types::operator::LogEntry};
use sqlx::Connection;

fn source_reading(source: &str, n: u64, prefix: &str) -> Event {
    let mut event = Event::build(
        &LogEntry {
            written_at: None,
            label: None,
            text: format!("synthetic source {n}"),
        },
        source,
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: n,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(&n.to_le_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap();
    event.id = sinex_model::EventId(Uuid::parse_str(&format!("{prefix}{n:012x}")).unwrap());
    event
}

async fn prepared_step(
    conn: &mut AdmissionContext,
    op: &Operation,
    progress: Progress,
    ids: Vec<Uuid>,
    complete: bool,
) -> (Progress, bool) {
    let mut tx = conn.begin().await.unwrap();
    let Step::Moved { progress, done, .. } = step(
        &mut tx,
        op,
        progress,
        Roots::Source {
            operation: op.id,
            ids,
            complete,
        },
        &NoDerivations,
    )
    .await
    .unwrap() else {
        panic!("source batch refused")
    };
    tx.commit().await.unwrap();
    (progress, done)
}

#[devkit::test]
async fn compressed_source_stream_resumes_and_observes_restored_roots(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = context(&db).await;
    let roots: Vec<_> = (1..=96)
        .map(|n| source_reading("removed-source", n, "01800000-0000-7000-8000-"))
        .collect();
    let unrelated: Vec<_> = (1..=8192)
        .map(|n| source_reading("unrelated-source", n, "017f0000-0000-7000-8000-"))
        .collect();
    admit(&mut writer, &batch(unrelated)).await;
    admit(&mut writer, &batch(roots.clone())).await;
    let child = derived("other-child-source", 1, &[&roots[0]]);
    let child_id = child.id.0;
    admit(&mut writer, &batch(vec![child])).await;
    let archived = roots[64].id.0;
    assert!(matches!(
        operate(&mut writer, Act::Archive, events(&[&roots[64]]), 16).await,
        Ended::Ok { .. }
    ));
    sqlx::query("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunks(chunk)")
        .execute(&mut *writer)
        .await
        .unwrap();
    let op = begin(
        &mut writer,
        Act::Archive,
        "agent:test",
        Scope::Source {
            source: "removed-source".into(),
            after: None,
            before: None,
        },
    )
    .await
    .unwrap();
    let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut stream = source_roots(&mut read, &op, None).unwrap();
    let mut first = Vec::new();
    for _ in 0..16 {
        first.push(stream.try_next().await.unwrap().unwrap());
    }
    let (saved, done) = prepared_step(&mut writer, &op, Progress::default(), first, false).await;
    assert!(!done);
    assert_eq!(saved.after, Some(roots[15].id.0));
    drop(stream);
    // Dropping an interrupted read leaves no separate task or saved selection.
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&mut read)
            .await
            .unwrap(),
        1
    );
    let (reopened, mut progress) = stored(&mut writer, op.id).await.unwrap();
    assert_eq!(reopened.id, op.id);
    assert_eq!(reopened.start_seq, op.start_seq);
    assert_eq!(progress, saved);
    // This same-source reading is newer than the operation's fixed position.
    let new = source_reading("removed-source", 100, "01800000-0000-7000-8000-");
    let new_id = new.id.0;
    admit(&mut writer, &batch(vec![new])).await;
    let mut read_tx = read.begin().await.unwrap();
    let mut stream = source_roots(&mut read_tx, &reopened, progress.after).unwrap();
    let mut prepared = Vec::new();
    while let Some(id) = stream.try_next().await.unwrap() {
        prepared.push(id);
    }
    drop(stream);
    assert_eq!(prepared.len(), 80);
    assert!(
        prepared.contains(&archived),
        "initially archived roots remain in immutable selection"
    );
    assert!(
        !prepared.contains(&new_id),
        "admissions after the fixed position stay outside the operation"
    );
    // Restore after the selection snapshot, before this root's writer batch.
    assert!(matches!(
        operate(&mut writer, Act::Restore, events(&[&roots[64]]), 16).await,
        Ended::Ok { .. }
    ));
    // Erasure after selection removes current membership; the source batch
    // must skip it without trying to reconstruct its old immutable headers.
    let erased = roots[80].id.0;
    assert!(matches!(
        operate(&mut writer, Act::Archive, events(&[&roots[80]]), 16).await,
        Ended::Ok { .. }
    ));
    assert!(matches!(
        operate(&mut writer, Act::Tombstone, events(&[&roots[80]]), 16).await,
        Ended::Ok { .. }
    ));
    for chunk in prepared.chunks(8) {
        let complete = chunk.last() == prepared.last();
        let (next, done) =
            prepared_step(&mut writer, &reopened, progress, chunk.to_vec(), complete).await;
        progress = next;
        assert_eq!(done, complete);
    }
    assert_eq!(count(&mut writer,"SELECT count(*) FROM audit.archived WHERE event_id IN(SELECT id FROM core.events WHERE source='removed-source')").await,95);
    assert_eq!(
        count(
            &mut writer,
            &format!("SELECT count(*) FROM audit.archived WHERE event_id='{child_id}'")
        )
        .await,
        1
    );
    assert_eq!(count(&mut writer,"SELECT count(*) FROM core.live_locations l JOIN core.events e ON e.id=l.event_id WHERE e.source='unrelated-source'").await,8192);
    assert_eq!(
        count(
            &mut writer,
            &format!("SELECT count(*) FROM core.live_locations WHERE event_id='{new_id}'")
        )
        .await,
        1
    );
    read_tx.rollback().await.unwrap();
    assert_eq!(
        count(
            &mut writer,
            &format!("SELECT count(*) FROM core.event_tombstones WHERE event_id='{erased}'")
        )
        .await,
        1
    );
    assert_state_order(&mut writer).await;
}

#[devkit::test]
async fn archive_of_a_source_moves_only_its_chain_among_archived_history(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = context(&db).await;
    // This fixture compresses its history explicitly after loading it.
    // A scheduled compressor must not race the same historical chunk.
    sqlx::query("SELECT remove_compression_policy('core.events')")
        .execute(&mut *writer)
        .await
        .unwrap();
    let parent = source_reading("history-parent", 1, "017f0000-0000-7000-8000-");
    admit(&mut writer, &batch(vec![parent.clone()])).await;
    let mut history: Vec<_> = (1u64..=8192)
        .map(|n| {
            let mut e = derived("history", 1, &[&parent]);
            e.id = sinex_model::EventId(
                Uuid::parse_str(&format!("017f0001-0000-7000-8000-{n:012x}")).unwrap(),
            );
            let mut payload: CommandExecuted = serde_json::from_value(e.payload.clone()).unwrap();
            payload.native_id = format!("history-{n}");
            let id = e.id;
            e = Event::build(
                &payload,
                "history",
                e.origin,
                ReadingOrder(1),
                *blake3::hash(&n.to_le_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap();
            e.id = id;
            e
        })
        .collect();
    let history_ids: Vec<_> = history.iter().map(|e| e.id.0).collect();
    admit(&mut writer, &batch(std::mem::take(&mut history))).await;
    let seq = position(&mut writer).await.unwrap();
    archive_at(
        &mut writer,
        &history_ids,
        seq,
        ArchiveReason::Archive,
        None,
        None,
    )
    .await
    .unwrap();
    remove_live(&mut writer, &history_ids).await.unwrap();
    let mut root = derived("selected-source", 2, &[&parent]);
    root.id =
        sinex_model::EventId(Uuid::parse_str("01800000-0000-7000-8000-000000000001").unwrap());
    admit(&mut writer, &batch(vec![root.clone()])).await;
    let child = derived("selected-child", 1, &[&root]);
    let child_id = child.id.0;
    admit(&mut writer, &batch(vec![child])).await;
    sqlx::query("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunks(chunk)")
        .execute(&mut *writer)
        .await
        .unwrap();
    let op = begin(
        &mut writer,
        Act::Archive,
        "agent:test",
        Scope::Source {
            source: "selected-source".into(),
            after: None,
            before: None,
        },
    )
    .await
    .unwrap();
    let mut tx = writer.begin().await.unwrap();
    let Step::Moved { counts, .. } = step(
        &mut tx,
        &op,
        Progress::default(),
        Roots::Source {
            operation: op.id,
            ids: vec![root.id.0],
            complete: true,
        },
        &NoDerivations,
    )
    .await
    .unwrap() else {
        panic!("archive refused")
    };
    assert_eq!(counts.archived.values().sum::<u64>(), 2);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT events FROM core.source_counts WHERE source='selected-child'"
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap(),
        0
    );
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM audit.archived WHERE event_id=$1)"
        )
        .bind(child_id)
        .fetch_one(&mut *tx)
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();
    assert_state_order(&mut writer).await;
}

struct TextKeys;
impl crate::admission::DirtyKeys for TextKeys {
    fn reads_type(&self, kind: &str) -> bool {
        kind == LogEntry::EVENT_TYPE
    }
    fn keys(&self, event: &KeyInput<'_>) -> Vec<(String, Value)> {
        assert_eq!(event.event_type, LogEntry::EVENT_TYPE);
        vec![(
            "text-consumer".into(),
            json!({"text": event.payload["text"]}),
        )]
    }
}

#[devkit::test]
async fn archive_reads_consumed_payloads_and_marks_unconsumed_output_keys(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = context(&db).await;
    sqlx::query("SELECT remove_compression_policy('core.events')")
        .execute(&mut *writer)
        .await
        .unwrap();
    let root = source_reading("selected-input", 1, "01800000-0000-7000-8000-");
    admit(&mut writer, &batch(vec![root.clone()])).await;
    let child = derived("selected-output", 1, &[&root]);
    admit(&mut writer, &batch(vec![child.clone()])).await;
    sqlx::query("INSERT INTO derivation.outputs(derivation,key,event_id) VALUES('idle-derivation','{\"scope\":1}',$1)")
        .bind(child.id.0).execute(&mut *writer).await.unwrap();
    sqlx::query("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunks(chunk)")
        .execute(&mut *writer)
        .await
        .unwrap();
    let op = begin(&mut writer, Act::Archive, "agent:test", events(&[&root]))
        .await
        .unwrap();
    assert!(matches!(
        drive_on(&mut writer, &op, Progress::default(), 16, &TextKeys)
            .await
            .unwrap(),
        Ended::Ok { .. }
    ));
    let dirty: Vec<(String, Value)> =
        sqlx::query_as("SELECT derivation,key FROM derivation.dirty ORDER BY derivation")
            .fetch_all(&mut *writer)
            .await
            .unwrap();
    assert_eq!(
        dirty,
        vec![
            ("idle-derivation".into(), json!({"scope":1})),
            ("text-consumer".into(), json!({"text":"synthetic source 1"}))
        ]
    );
    assert_eq!(state(&mut writer, &child).await, "archived");
}

/// Every restored input names its own key. A key that read a window by
/// overlap starting just after the last input began finds it again only
/// through its restored interval.
#[derive(Default)]
struct Overlap(std::sync::atomic::AtomicUsize);

impl DirtyKeys for Overlap {
    fn reads_type(&self, kind: &str) -> bool {
        kind == CommandExecuted::EVENT_TYPE
    }

    fn keys(&self, input: &KeyInput<'_>) -> Vec<(String, Value)> {
        assert_eq!(input.event_type, CommandExecuted::EVENT_TYPE);
        if input.payload["native_id"] == "k2" {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        vec![("overlap".into(), input.payload["native_id"].clone())]
    }

    fn stores_inputs(&self, _: &str, _: &Value) -> bool {
        true
    }
}

#[devkit::test]
async fn restore_crosses_a_read_group_with_one_position_and_complete_neighbours(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    sqlx::query("SELECT remove_compression_policy('core.events')")
        .execute(&mut *conn)
        .await
        .unwrap();
    let mut root = reading("commands", 1, 1, MaterialId::new(), 0);
    root.id =
        sinex_model::EventId(Uuid::parse_str("017f0000-0000-7000-8000-000000000001").unwrap());
    let mut roots: Vec<_> = (1..=1023)
        .map(|n| source_reading("locations", n, "01800000-0000-7000-8000-"))
        .collect();
    roots.push(root.clone());
    admit(&mut conn, &batch(roots.clone())).await;
    let mut child = derived("commands", 2, &[&root]);
    child.id =
        sinex_model::EventId(Uuid::parse_str("01810000-0000-7000-8000-000000000001").unwrap());
    admit(&mut conn, &batch(vec![child.clone()])).await;
    sqlx::query("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunks(chunk)")
        .execute(&mut *conn)
        .await
        .unwrap();

    let scope = events(&roots.iter().collect::<Vec<_>>());
    let archived = operate(&mut conn, Act::Archive, scope.clone(), 1024).await;
    assert!(matches!(archived, Ended::Ok { .. }));
    sqlx::query(
        r#"INSERT INTO derivation.reads (derivation, key, event_type, narrowing, span, overlap)
           VALUES ('overlap', '"reader"', $1, '{"native_id": "k2"}',
                   tstzrange(to_timestamp(1700000002) + interval '1 microsecond',
                             to_timestamp(1700000003), '[]'), true)"#,
    )
    .bind(CommandExecuted::EVENT_TYPE)
    .execute(&mut *conn)
    .await
    .unwrap();
    let op = begin(&mut conn, Act::Restore, "test", scope).await.unwrap();
    let keys = Overlap::default();
    let Ended::Ok {
        operation, counts, ..
    } = drive_on(&mut conn, &op, Progress::default(), 1024, &keys)
        .await
        .unwrap()
    else {
        panic!("restore refused")
    };
    assert_eq!(operation, op.id);
    assert_eq!(
        counts.restored,
        [
            (LogEntry::EVENT_TYPE.into(), 1023),
            (CommandExecuted::EVENT_TYPE.into(), 2)
        ]
        .into()
    );
    let seq = op.start_seq + 1;
    assert_eq!(crate::commit_log::latest(&mut conn).await.unwrap(), seq);
    let moved: (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*), count(DISTINCT event_id), max(change_seq)-min(change_seq)+1
         FROM audit.archive_changes WHERE operation_id=$1 AND commit_seq=$2 AND NOT archived",
    )
    .bind(operation.0)
    .bind(seq)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(moved, (1025, 1025, 1025));
    let sources: Vec<(String, i64)> =
        sqlx::query_as("SELECT source,events FROM core.source_counts ORDER BY source")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(
        sources,
        [("commands".into(), 2), ("locations".into(), 1023)]
    );
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.live_locations").await,
        1023
    );
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.live_equivalence").await,
        2
    );
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM core.live_intervals").await,
        2
    );
    assert_eq!(keys.0.into_inner(), 1, "one direct input");
    let reader: Option<i64> = sqlx::query_scalar(
        r#"SELECT last_dirty_seq FROM derivation.dirty WHERE derivation='overlap' AND key='"reader"'"#,
    )
    .fetch_optional(&mut *conn)
    .await
    .unwrap();
    assert_eq!(reader, Some(seq), "the key that read the restored interval");
    let marked: Vec<(Value, i64, Uuid)> = sqlx::query_as(
        "SELECT d.key,d.last_dirty_seq,i.event_id FROM derivation.dirty d
         JOIN derivation.inputs i ON i.derivation=d.derivation AND i.key_hash=md5(d.key::text)::uuid
         ORDER BY d.key",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        marked,
        [
            (json!("k1"), seq, root.id.0),
            (json!("k2"), seq, child.id.0)
        ]
    );
    assert_state_order(&mut conn).await;
}

#[devkit::test]
async fn restore_applies_only_returned_ids_even_on_retry(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let [archived, live, erased] =
        [1, 2, 3].map(|n| source_reading("mixed", n, "01800000-0000-7000-8000-"));
    admit(
        &mut conn,
        &batch(vec![archived.clone(), live.clone(), erased.clone()]),
    )
    .await;
    operate(&mut conn, Act::Archive, events(&[&archived, &erased]), 16).await;
    operate(&mut conn, Act::Tombstone, events(&[&erased]), 16).await;
    let selected = [&live, &archived, &erased, &archived].map(|e| (e.id.0, e.event_type.as_str()));
    let mut tx = conn.begin().await.unwrap();
    let seq = position(&mut tx).await.unwrap();
    let op = OperationId::new();
    for expected in [[(LogEntry::EVENT_TYPE.into(), 1)].into(), BTreeMap::new()] {
        assert_eq!(
            restore_at(&mut tx, &selected, seq, op.0, &TextKeys)
                .await
                .unwrap(),
            expected
        );
    }
    tx.commit().await.unwrap();
    assert_eq!(state(&mut conn, &archived).await, "live");
    assert_eq!(state(&mut conn, &live).await, "live");
    assert_eq!(state(&mut conn, &erased).await, "tombstoned");
    assert_eq!(
        count(
            &mut conn,
            "SELECT events FROM core.source_counts WHERE source='mixed'"
        )
        .await,
        2
    );
    let dirty: Vec<(Value, i64)> =
        sqlx::query_as("SELECT key,last_dirty_seq FROM derivation.dirty")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(dirty, [(json!({"text":"synthetic source 1"}), seq)]);
    let restored: Vec<(Uuid, Uuid, i64)> = sqlx::query_as(
        "SELECT event_id,operation_id,commit_seq FROM audit.archive_changes WHERE NOT archived",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(restored, [(archived.id.0, op.0, seq)]);
}

#[devkit::test]
async fn restore_refuses_two_readings_of_one_physical_slot_across_sources(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = context(&db).await;
    let first = source_reading("first", 1, "01800000-0000-7000-8000-");
    let mut second = source_reading("second", 2, "01800000-0000-7000-8000-");
    second.origin = first.origin.clone();
    for event in [&first, &second] {
        admit(&mut conn, &batch(vec![event.clone()])).await;
        operation(&operate(&mut conn, Act::Archive, events(&[event]), 16).await);
    }
    let before = crate::commit_log::latest(&mut conn).await.unwrap();
    let both = events(&[&first, &second]);
    let op = begin(&mut conn, Act::Restore, "test", both).await.unwrap();
    let preview = compare(&mut conn, &op, 16).await.unwrap();
    assert_eq!(preview.counts.restored[LogEntry::EVENT_TYPE], 2);
    assert_eq!(preview.refusals.len(), 1);
    assert_eq!(preview.refusals[0].related_event, Some(second.id.0));
    let ended = drive_on(&mut conn, &op, Progress::default(), 16, &NoDerivations)
        .await
        .unwrap();
    assert!(matches!(ended, Ended::Refused(r) if r == preview.refusals));
    assert_eq!(crate::commit_log::latest(&mut conn).await.unwrap(), before);
}

/// Archival keeps a reading's input memberships for its restore; a
/// tombstone removes the reading for good, and its memberships with it.
#[devkit::test]
async fn tombstone_removes_input_memberships(db: devkit::pg::TestDatabase) {
    let mut conn = context(&db).await;
    let [erased, kept] = [1, 2].map(|n| source_reading("inputs", n, "01800000-0000-7000-8000-"));
    admit(&mut conn, &batch(vec![erased.clone(), kept.clone()])).await;
    for reading in [&erased, &kept] {
        sqlx::query(
            "INSERT INTO derivation.inputs (derivation, key_hash, event_id)
             VALUES ('fixture', md5('\"k\"')::uuid, $1)",
        )
        .bind(reading.id.0)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    operate(&mut conn, Act::Archive, events(&[&erased]), 16).await;
    let memberships = "SELECT count(*) FROM derivation.inputs WHERE derivation = 'fixture'";
    assert_eq!(
        count(&mut conn, memberships).await,
        2,
        "archival keeps them"
    );
    operate(&mut conn, Act::Tombstone, events(&[&erased]), 16).await;
    let left: Vec<Uuid> =
        sqlx::query_scalar("SELECT event_id FROM derivation.inputs WHERE derivation = 'fixture'")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(left, [kept.id.0]);
}
