use super::*;
use crate::{AdmissionContext, NoDerivations};
use sinex_model::{
    Batch, BatchKind, EventPayload, RecordOutcome, RunId,
    event_types::{CommandExecuted, operator::LogEntry},
};

async fn fixture(conn: &mut AdmissionContext) -> Vec<EventId> {
    fixture_with_time(conn, None).await
}

async fn fixture_with_time(
    conn: &mut AdmissionContext,
    override_ts: Option<(u64, Timestamp)>,
) -> Vec<EventId> {
    let mut ids = Vec::new();
    for index in 0..6_u64 {
        let written_at = match override_ts {
            Some((target, ts)) if index == target => Some(ts),
            _ => (index != 5)
                .then(|| Timestamp::from_unix_secs(1_800_000_000 + index as i64).unwrap()),
        };
        let mut event = Event::build(
            &LogEntry {
                written_at,
                label: Some(if index % 2 == 0 { "selected" } else { "other" }.into()),
                text: format!("payload-{index}"),
            },
            "fixture.page-fetch",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: index,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            [index as u8; 32],
            Class::Open,
        )
        .unwrap();
        let millis = 1_800_000_000_000_u128 + u128::from(index / 2) * 86_400_000;
        event.id = EventId(Uuid::from_u128(
            (millis << 80) | (7 << 76) | (2 << 62) | u128::from(index + 1),
        ));
        ids.push(event.id);
        let mut tx = conn.begin().await.unwrap();
        tx.admit_fixture(
            &Batch {
                run: RunId::new(),
                kind: BatchKind::Api {
                    actor: "fixture".into(),
                },
                records: vec![RecordOutcome::Events {
                    location: None,
                    events: vec![event],
                }],
                archive: vec![],
            },
            &NoDerivations,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    crate::lifecycle::tests::move_events(
        conn,
        sinex_model::lifecycle::Act::Archive,
        vec![ids[2]],
        &NoDerivations,
    )
    .await;
    ids
}
fn window() -> InputQuery {
    InputQuery::window(
        &[LogEntry::EVENT_TYPE],
        Timestamp(OffsetDateTime::UNIX_EPOCH),
        Timestamp(OffsetDateTime::UNIX_EPOCH + time::Duration::days(100_000)),
    )
    .only("label", Value::from("selected"))
}
fn identities(rows: &[Committed]) -> Vec<(EventId, Value)> {
    rows.iter()
        .map(|row| (row.event.id, row.event.payload.clone()))
        .collect()
}

#[devkit::test]
async fn bounded_payload_pages_equal_window_and_keep_exact_membership(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let ids = fixture(&mut conn).await;
    sqlx::query("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .execute(&mut *conn)
        .await
        .unwrap();
    // Dense and sparse pages agree with the existing whole-window query,
    // including when several selected IDs share a compressed chunk.
    for kind in [
        Kind::all(LogEntry::EVENT_TYPE),
        Kind::only(LogEntry::EVENT_TYPE, &[("label", "selected")]),
    ] {
        let mut w = window();
        w.kinds[0] = kind;
        let expected = read_window(&mut conn, &w).await.unwrap().inputs;
        let mut actual = Vec::new();
        let mut after = None;
        loop {
            let (rows, _) = window_page(
                &mut conn,
                &w.kinds,
                paged_bounds(&w).unwrap(),
                after,
                3,
                i64::MAX,
            )
            .await
            .unwrap();
            if rows.is_empty() {
                break;
            }
            let last = rows.last().unwrap();
            after = Some((last.event.ts_orig.at.unwrap().0, last.commit_seq));
            actual.extend(rows);
        }
        assert_eq!(identities(&actual), identities(&expected));
    }
    let mut w = window();
    // Overlapping predicates are membership tests, not duplicate-producing joins.
    w.kinds.push(w.kinds[0].clone());
    let expected = read_window(&mut conn, &w).await.unwrap().inputs;
    assert_eq!(
        expected.iter().map(|r| r.event.id).collect::<Vec<_>>(),
        vec![ids[0], ids[4]]
    );
    let mut actual = Vec::new();
    let mut after = None;
    loop {
        let (rows, _) = window_page(&mut conn, &w.kinds, paged_bounds(&w).unwrap(), after, 2, 1)
            .await
            .unwrap();
        if rows.is_empty() {
            break;
        }
        assert_eq!(rows.len(), 1, "the oversized first payload travels alone");
        let last = rows.last().unwrap();
        after = Some((last.event.ts_orig.at.unwrap().0, last.commit_seq));
        actual.extend(rows);
    }
    assert_eq!(identities(&actual), identities(&expected));
    let mut grouped = Windows::new(vec![w], 2, 1);
    let result = grouped.next(&mut conn).await.unwrap().unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(identities(&result[0].1.inputs), identities(&expected));
    assert!(grouped.next(&mut conn).await.unwrap().is_none());
    let mut listed =
        ListedInputs::new(vec![ids[4], ids[0], ids[0], ids[2], EventId::new()], 2, 1).unwrap();
    let mut listed_rows = Vec::new();
    while let Some(rows) = listed.next(&mut conn).await.unwrap() {
        listed_rows.extend(rows);
    }
    assert_eq!(identities(&listed_rows), identities(&expected));
    let feed = InputStream::Changes
        .page(
            &mut conn,
            &[LogEntry::EVENT_TYPE.into()],
            Cursor::through(0),
            10,
            i64::MAX,
        )
        .await
        .unwrap();
    assert_eq!(
        feed.iter().map(|r| r.event.id).collect::<Vec<_>>(),
        vec![ids[0], ids[1], ids[3], ids[4], ids[5]]
    );
    for (unknown_times, expected) in [
        (false, vec![ids[0], ids[1], ids[3], ids[4]]),
        (true, vec![ids[5], ids[0], ids[1], ids[3], ids[4]]),
    ] {
        let request = InputQuery::new(
            vec![Kind::all(LogEntry::EVENT_TYPE)],
            InputRange::All { unknown_times },
        );
        let mut reader = Windows::new(vec![request], 2, 1);
        let read = reader.next(&mut conn).await.unwrap().unwrap();
        assert_eq!(
            read[0]
                .1
                .inputs
                .iter()
                .map(|row| row.event.id)
                .collect::<Vec<_>>(),
            expected
        );
    }
    // Inclusive/exclusive request bounds fall between stored microseconds.
    // With a one-byte budget the second result must be read on a later page.
    let bound = |secs| {
        Timestamp(Timestamp::from_unix_secs(secs).unwrap().0 + time::Duration::nanoseconds(1))
    };
    let mut ids_in_range = Vec::new();
    let mut after = None;
    loop {
        let rows = inputs_in_time_range(
            &mut conn,
            &[LogEntry::EVENT_TYPE.into()],
            InputTimes::Between(bound(1_800_000_001), bound(1_800_000_004)),
            after,
            3,
            1,
        )
        .await
        .unwrap();
        let Some(last) = rows.last() else { break };
        assert_eq!(rows.len(), 1);
        after = Some((last.event.ts_orig.at.unwrap(), last.commit_seq));
        ids_in_range.push(last.event.id);
    }
    assert_eq!(ids_in_range, [ids[3], ids[4]]);
    let page = crate::commit_log::tests::after(&mut conn, 0, 100, i64::MAX)
        .await
        .unwrap();
    assert_eq!(
        page.events
            .iter()
            .map(|r| EventId(r.row.id))
            .collect::<Vec<_>>(),
        ids
    );
    let marker = crate::commit_log::tests::after(&mut conn, 6, 1, i64::MAX)
        .await
        .unwrap();
    assert!(marker.events.is_empty());
    assert_eq!(
        marker.up_to,
        Some(7),
        "an all-NULL event-ID page still advances"
    );
}

/// Selected rows share a compressed chunk with many later rows of the same
/// kind; the bounded fetches still return exactly the selected rows.
#[devkit::test]
async fn bounded_payload_fetches_return_selected_rows_beside_many_compressed_rows(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let ids = fixture(&mut conn).await;
    sqlx::query(
        "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,commit_seq,payload,reading_order,record_hash,kind_version,validation)
         SELECT overlay(e.id::text placing lpad(to_hex(1000+n),12,'0') from 25 for 12)::uuid,
           e.event_type,e.source,e.run_id,uuidv7(),0,e.ts_orig,e.ts_quality,1000+n,e.payload,1,e.record_hash,e.kind_version,e.validation
         FROM core.events e CROSS JOIN generate_series(1,12000) n WHERE e.id=$1",
    )
    .bind(ids[5].0)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .execute(&mut *conn)
        .await
        .unwrap();
    let feed = InputStream::Changes
        .page(
            &mut conn,
            &[LogEntry::EVENT_TYPE.into()],
            Cursor::through(4),
            2,
            i64::MAX,
        )
        .await
        .unwrap();
    assert_eq!(
        feed.iter().map(|r| r.event.id).collect::<Vec<_>>(),
        vec![ids[4], ids[5]]
    );
    let mut listed = ListedInputs::new(vec![ids[4], ids[5]], 2, i64::MAX).unwrap();
    let mut listed_rows = Vec::new();
    while let Some(rows) = listed.next(&mut conn).await.unwrap() {
        listed_rows.extend(rows);
    }
    assert_eq!(
        listed_rows.iter().map(|r| r.event.id).collect::<Vec<_>>(),
        vec![ids[4], ids[5]]
    );
    let page = crate::commit_log::tests::after(&mut conn, 4, 2, i64::MAX)
        .await
        .unwrap();
    assert_eq!(
        page.events
            .iter()
            .map(|r| EventId(r.row.id))
            .collect::<Vec<_>>(),
        vec![ids[4], ids[5]]
    );
}

/// Sparse reads must seek by event time even after PostgreSQL has stopped
/// specializing a prepared statement to each new window.
#[devkit::test]
async fn generic_window_plans_skip_distant_same_kind_history(db: devkit::pg::TestDatabase) {
    use sqlx::{Connection, Executor};
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let ids = fixture(&mut conn).await;
    sqlx::query(
        "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,commit_seq,payload,reading_order,record_hash,kind_version,validation)
         SELECT overlay(e.id::text placing lpad(to_hex(10000+n),12,'0') from 25 for 12)::uuid,
                e.event_type,e.source,e.run_id,uuidv7(),0,e.ts_orig + n * interval '1 hour',e.ts_quality,10000+n,e.payload,1,e.record_hash,e.kind_version,e.validation
         FROM core.events e CROSS JOIN generate_series(-4096,4096) n WHERE e.id = $1 AND n <> 0",
    )
    .bind(ids[0].0)
    .execute(&mut *conn)
    .await
    .unwrap();
    conn.execute("ANALYZE core.events").await.unwrap();
    // Measure the chunk holding the answer and all 8192 distant rows.
    // PostgreSQL can reasonably scan the other two-row chunks in full.
    let chunk: String =
        sqlx::query_scalar("SELECT tableoid::regclass::text FROM core.events WHERE id=$1")
            .bind(ids[0].0)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
    let start = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    let query = InputQuery::window(
        &[LogEntry::EVENT_TYPE],
        start,
        Timestamp(start.0 + time::Duration::SECOND),
    );
    let mut tx = read.begin().await.unwrap();
    tx.execute("SET LOCAL plan_cache_mode = force_generic_plan")
        .await
        .unwrap();
    let rows = read_window(&mut tx, &query).await.unwrap().inputs;
    assert_eq!(
        rows.iter().map(|row| row.event.id).collect::<Vec<_>>(),
        [ids[0]]
    );
    let mut pages = Windows::new(vec![query], 4, i64::MAX);
    let page = pages.next(&mut tx).await.unwrap().unwrap();
    assert_eq!(identities(&page[0].1.inputs), identities(&rows));
    let visits: i64 = sqlx::query_scalar(
        "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relid=$1::regclass",
    ).bind(&chunk).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(visits, 3, "one direct read, one position, one payload");

    // In each direction the answer is the first entry in the populated
    // chunk. A sort over the matching half of its history visits thousands.
    for after in [false, true] {
        let edge = if after {
            Bounds::window(Timestamp(start.0 - time::Duration::SECOND), start)
        } else {
            Bounds::window(
                Timestamp(start.0 + time::Duration::SECOND),
                Timestamp(start.0 + 2 * time::Duration::SECOND),
            )
        }
        .unwrap();
        for per in [None, Some("label")] {
            let request = Neighbour {
                kinds: vec![
                    Kind::all(LogEntry::EVENT_TYPE),
                    Kind::all("state.interval"),
                    Kind::all("work.act"),
                ],
                per,
                count: 1,
                lifetime: None,
            };
            let result = nearest(&mut tx, edge, &request, after, &rows, &mut Vec::new())
                .await
                .unwrap();
            assert_eq!(identities(&result), identities(&rows));
        }
    }
    let total: i64 = sqlx::query_scalar(
        "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relid=$1::regclass",
    )
    .bind(chunk)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(total - visits, 4, "one row per direction and grouping mode");
}

/// A live tail with no later admissions must leave the compressed past
/// untouched. A restore after the cursor still points into that same past.
#[devkit::test]
async fn per_event_tail_skips_compressed_history_but_follows_restores(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::{Connection, Executor};
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let ids = fixture(&mut conn).await;
    let before = head(&mut conn).await.unwrap();
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Restore,
        vec![ids[2]],
        &NoDerivations,
    )
    .await;
    let restored = head(&mut conn).await.unwrap();
    assert!(restored > before);
    // A wide page visits the admission and the restore in one payload
    // group. It must see the same positions as a one-event continuation.
    let all = InputStream::Changes
        .page(
            &mut conn,
            &[LogEntry::EVENT_TYPE.to_owned()],
            Cursor::through(0),
            10,
            i64::MAX,
        )
        .await
        .unwrap();
    let positions: Vec<_> = all
        .iter()
        .filter(|row| row.event.id == ids[2])
        .map(|row| row.commit_seq)
        .collect();
    assert_eq!(positions, [3, restored]);
    conn.execute("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .await
        .unwrap();
    let chunks: Vec<String> =
        sqlx::query_scalar("SELECT c::text || '_compressed' FROM show_chunks('core.events') c")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(chunks.len(), 3);
    let kinds = [LogEntry::EVENT_TYPE.to_owned()];
    let scans = "SELECT sum(seq_scan + coalesce(idx_scan, 0))::bigint
                 FROM pg_stat_xact_user_tables WHERE relid = ANY($1::text[]::regclass[])";
    for mode in ["force_generic_plan", "force_custom_plan"] {
        // Keep the preceding restore lookup out of the next reader's counters.
        let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
        let mut tx = read.begin().await.unwrap();
        tx.execute(format!("SET LOCAL plan_cache_mode = {mode}").as_str())
            .await
            .unwrap();
        for (stream, at) in [
            (InputStream::Changes, restored),
            (InputStream::Admissions, before),
        ] {
            let page = stream
                .page(&mut tx, &kinds, Cursor::through(at), 2, i64::MAX)
                .await
                .unwrap();
            assert!(page.is_empty(), "{mode}");
        }
        let old_scans = sqlx::query_scalar::<_, i64>(scans)
            .bind(&chunks)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(old_scans, 0, "{mode}: read old chunks for an empty tail");
        let page = InputStream::Changes
            .page(&mut tx, &kinds, Cursor::through(before), 2, i64::MAX)
            .await
            .unwrap();
        assert_eq!(
            page.iter()
                .map(|r| (r.commit_seq, r.event.id))
                .collect::<Vec<_>>(),
            [(restored, ids[2])],
            "{mode}"
        );
        let restored_scans = sqlx::query_scalar::<_, i64>(scans)
            .bind(&chunks)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert!(restored_scans > 0, "{mode}: missed the restored chunk");
        tx.rollback().await.unwrap();
    }
}

/// Original time, not the UUID day, decides whether a compressed chunk
/// can contain a neighbour. A late arrival can win from the newest day.
#[devkit::test]
async fn backward_neighbour_skips_only_disjoint_compressed_history(db: devkit::pg::TestDatabase) {
    use sqlx::{Connection, Executor};
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    // Place the third day's timed reading just after the first day's first
    // reading. Both sides of this boundary have a different correct answer.
    let ids = fixture_with_time(
        &mut conn,
        Some((
            4,
            Timestamp::from_unix_ns(1_800_000_000_500_000_000).unwrap(),
        )),
    )
    .await;
    let chunks: Vec<String> = sqlx::query_scalar(
        "SELECT tableoid::regclass::text FROM core.events GROUP BY tableoid ORDER BY min(id::text)",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(chunks.len(), 3);
    conn.execute("SELECT compress_chunk(c) FROM show_chunks('core.events') c")
        .await
        .unwrap();
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT (source.name || '_compressed')::regclass::text
         FROM unnest($1::text[]) WITH ORDINALITY source(name, ordinal)
         ORDER BY source.ordinal",
    )
    .bind(&chunks)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(names.len(), 3);
    let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut tx = read.begin().await.unwrap();
    tx.execute("SET LOCAL plan_cache_mode = force_generic_plan")
        .await
        .unwrap();
    let n = Neighbour {
        kinds: vec![Kind::all(LogEntry::EVENT_TYPE)],
        per: None,
        count: 1,
        lifetime: None,
    };
    let base = Timestamp::from_unix_secs(1_800_000_000).unwrap();
    for (millis, expected) in [(250, ids[0]), (750, ids[4])] {
        let start = Timestamp(base.0 + time::Duration::milliseconds(millis));
        let bounds = Bounds::window(start, Timestamp(start.0 + time::Duration::SECOND)).unwrap();
        let rows = nearest(&mut tx, bounds, &n, false, &[], &mut Vec::new())
            .await
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.event.id).collect::<Vec<_>>(),
            [expected]
        );
        let sql = neighbour_sql(bounds.start.unwrap());
        tx.execute(format!("PREPARE neighbour(text[], boolean, jsonb[], jsonb[], text, bigint, timestamptz[]) AS {sql}").as_str()).await.unwrap();
        let explain = r#"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE neighbour(
               ARRAY['operator_log.entry'], false, ARRAY['[{}]'::jsonb],
               ARRAY['null'::jsonb], NULL, 1, ARRAY[NULL::timestamptz])"#;
        let plan: Value = sqlx::query_scalar(explain)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        tx.execute("DEALLOCATE neighbour").await.unwrap();
        let mut scans = Vec::new();
        let mut pending = vec![&plan[0]["Plan"]];
        while let Some(node) = pending.pop() {
            if node["Actual Loops"].as_u64().unwrap_or_default() > 0
                && let Some(name) = node["Relation Name"].as_str()
            {
                scans.push(name);
            }
            if let Some(children) = node["Plans"].as_array() {
                pending.extend(children);
            }
        }
        let visited: Vec<_> = names
            .iter()
            .map(|name| scans.contains(&name.rsplit('.').next().unwrap()))
            .collect();
        assert_eq!(visited, [true, false, millis == 750], "{scans:?}");
    }
}

/// A window's rows arrive by kind and in the order they were admitted. The
/// read returns them in event time without PostgreSQL writing a temporary
/// file, though they are many times its working memory.
#[devkit::test]
async fn a_window_larger_than_work_mem_is_ordered_without_temporary_files(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::{Connection, Executor};
    const EVENTS: i64 = 400;
    let mut conn = AdmissionContext::connect(&db.url(None)).await.unwrap();
    let base = 1_800_000_000;
    let text = "x".repeat(1024);
    // The two kinds alternate in time and the latest event is admitted first.
    let events: Vec<_> = (0..EVENTS)
        .rev()
        .map(|second| {
            let at = Timestamp::from_unix_secs(base + second).unwrap();
            let origin = Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            };
            let hash = *blake3::hash(&second.to_le_bytes()).as_bytes();
            if second % 2 == 0 {
                Event::build(
                    &LogEntry {
                        written_at: Some(at),
                        label: None,
                        text: text.clone(),
                    },
                    "fixture.window-order",
                    origin,
                    ReadingOrder(1),
                    hash,
                    Class::Open,
                )
            } else {
                Event::build(
                    &CommandExecuted {
                        native_id: second.to_string(),
                        command: text.clone(),
                        cwd: "/".into(),
                        session: "s".into(),
                        hostname: "h".into(),
                        started_at: at,
                        duration_ns: None,
                        exit_code: Some(0),
                        deleted_at: None,
                        author: None,
                        intent: None,
                        shell: None,
                        extra: Default::default(),
                    },
                    "fixture.window-order",
                    origin,
                    ReadingOrder(1),
                    hash,
                    Class::Open,
                )
            }
            .unwrap()
        })
        .collect();
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(
        &Batch {
            run: RunId::new(),
            kind: BatchKind::Api {
                actor: "fixture".into(),
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events,
            }],
            archive: vec![],
        },
        &NoDerivations,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut read = PgConnection::connect(&db.url(None)).await.unwrap();
    // Any temporary file now fails the statement that writes it.
    read.execute("SET work_mem = '64kB'; SET temp_file_limit = 0")
        .await
        .unwrap();
    let window = InputQuery::window(
        &[LogEntry::EVENT_TYPE, CommandExecuted::EVENT_TYPE],
        Timestamp::from_unix_secs(base).unwrap(),
        Timestamp::from_unix_secs(base + EVENTS).unwrap(),
    );
    let inputs = read_window(&mut read, &window).await.unwrap().inputs;
    let seconds: Vec<_> = inputs
        .iter()
        .map(|input| input.event.ts_orig.at.unwrap().0.unix_timestamp() - base)
        .collect();
    assert_eq!(seconds, (0..EVENTS).collect::<Vec<_>>());
}

/// A wide range reads many events of the same kinds. The registered
/// replacement rule belongs to the event's version, even when that version
/// is historical or absent. Derived readings keep ordered, repeated parents.
#[devkit::test]
async fn whole_windows_share_kind_lookups(db: devkit::pg::TestDatabase) {
    use sinex_model::ReplaceRule;
    use sqlx::{Connection, Executor};
    async fn visits(conn: &mut PgConnection) -> (i64, i64, i64) {
        sqlx::query_as(
                "SELECT seq_scan+idx_scan,seq_tup_read+idx_tup_fetch,
                   (SELECT seq_tup_read+idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relid='core.event_parent_block'::regclass)
                 FROM pg_stat_xact_user_tables WHERE relid='registry.event_types'::regclass"
            ).fetch_one(conn).await.unwrap()
    }
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute(
        "INSERT INTO registry.event_types (name,version,declaring_producer,payload_schema,normalization,
          key_rule,replace_rule,time_rule,field_hints,removed_rule,keep_known,owned_blobs,search,definition_hash)
         SELECT 'synthetic.window',n,'synthetic',NULL,'json','null',
                CASE n WHEN 1 THEN 'suppress_repeat' ELSE 'replace_when_newer' END,
                'null','[]','null','{}','[]','words_and_trigram',n::text FROM generate_series(1,2) n"
    ).await.unwrap();
    let parents = [Uuid::now_v7(), Uuid::now_v7()];
    let lineage = vec![parents[1], parents[0], parents[1]];
    sqlx::query(
        "WITH seeded AS MATERIALIZED (SELECT uuidv7() id, n FROM generate_series(1,1280) n),
          lineage AS MATERIALIZED (
            SELECT id,n,CASE WHEN n>1024 THEN core.store_event_parents(id,$1) END FROM seeded
          )
          INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_orig,
             ts_quality,commit_seq,payload,reading_order,record_hash,class,kind_version)
          SELECT id,'synthetic.window','synthetic',uuidv7(),
             CASE WHEN n<=1024 THEN uuidv7() END, CASE WHEN n<=1024 THEN 0 END,
             CASE WHEN n<=1024 THEN to_timestamp(1800000000) END,
             CASE WHEN n<=1024 THEN 'intrinsic' ELSE 'unknown' END,
             n,'{}',n,decode(repeat('01',32),'hex'),'open',1+n%3 FROM lineage",
    )
    .bind(&lineage)
    .execute(&mut conn)
    .await
    .unwrap();
    conn.execute("ANALYZE core.events; ANALYZE registry.event_types; ANALYZE core.event_parent_block; ANALYZE core.parent_block").await.unwrap();
    for mode in ["force_custom_plan", "force_generic_plan"] {
        for unknown_times in [false, true] {
            let mut tx = conn.begin().await.unwrap();
            tx.execute(format!("SET LOCAL plan_cache_mode = {mode}").as_str())
                .await
                .unwrap();
            let query = InputQuery::new(
                vec![Kind::all("synthetic.window")],
                InputRange::All { unknown_times },
            );
            let expected = if unknown_times { 1280 } else { 1024 };
            let start = visits(&mut tx).await;
            let rows = read_window(&mut tx, &query).await.unwrap().inputs;
            assert_eq!(rows.len(), expected);
            for row in rows {
                let rule = match row.commit_seq % 3 {
                    0 => Some(ReplaceRule::SuppressRepeat),
                    1 => Some(ReplaceRule::ReplaceWhenNewer),
                    _ => None,
                };
                assert_eq!(row.event.replace, rule);
                if row.commit_seq > 1024 {
                    assert_eq!(
                        row.event.origin,
                        Origin::Derived {
                            parents: lineage.iter().copied().map(EventId).collect()
                        }
                    );
                }
            }
            let end = visits(&mut tx).await;
            let stats = (end.0 - start.0, end.1 - start.1, end.2 - start.2);
            // PostgreSQL may scan the small registry or probe it by type.
            // Neither should repeat in proportion to the event population.
            assert!(stats.0 < 16, "{mode}: {stats:?}");
            assert_eq!(stats.2 != 0, unknown_times);
            let sql = format!(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF) {}",
                include_str!("../sql/read_range.sql")
            );
            let (types, contains) = kind_arrays(&query.kinds);
            let plan: Value = sqlx::query_scalar(&sql)
                .bind(&types)
                .bind(None::<OffsetDateTime>)
                .bind(None::<OffsetDateTime>)
                .bind(&contains)
                .bind(unknown_times)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            println!(
                "{mode} {expected} inputs: registry scans, visits, parent slots {stats:?}, shared hits {}, execution {} ms",
                plan[0]["Plan"]["Shared Hit Blocks"], plan[0]["Execution Time"]
            );
        }
    }
}
