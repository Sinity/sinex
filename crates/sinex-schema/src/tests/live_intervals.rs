use super::*;
use serde_json::{Value, json};
use sinex_model::clock::{INTERVAL_KINDS, IntervalEnd};
use sqlx::Executor;
use sqlx::types::Uuid;
use std::collections::BTreeSet;

/// The schema before live intervals were kept.
pub(super) async fn events_before_live_intervals(conn: &mut PgConnection) {
    selection::derivations_with_selected_build(&mut *conn).await;
    conn.execute(
        "DROP TABLE core.live_intervals;
         DROP FUNCTION core.interval_end(text, timestamptz, jsonb)",
    )
    .await
    .unwrap();
}

/// 2026-01-01T00:00:00Z in microseconds.
const START: i64 = 1_767_225_600_000_000;
const MINUTE: i64 = 60_000_000;

/// The instant `micros` after `START`.
fn instant(micros: i64) -> sinex_model::Timestamp {
    sinex_model::Timestamp::from_unix_ns(i128::from(START + micros) * 1000).unwrap()
}

/// The payload of an event that ends `micros` after it starts.
fn lasting(end: IntervalEnd, micros: i64) -> Value {
    match end {
        IntervalEnd::AfterNs(field) => json!({ field: micros * 1000 }),
        IntervalEnd::At(field) | IntervalEnd::EndOrInstant(field) => {
            json!({ field: instant(micros) })
        }
    }
}

/// Store an event starting at `START`, or at no known time.
async fn store(conn: &mut PgConnection, event_type: &str, payload: Value, known: bool) -> Uuid {
    let id = sinex_model::EventId::new().0;
    sqlx::query(
        "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,commit_seq,payload,reading_order,record_hash)
         VALUES ($1,$2,'fixture',$1,$1,0,CASE WHEN $3 THEN to_timestamp($4::double precision / 1000000) END,
                 CASE WHEN $3 THEN 'intrinsic' ELSE 'unknown' END,
                 (SELECT count(*) + 1 FROM core.events),$5,1,decode(repeat('01',32),'hex'))",
    )
    .bind(id)
    .bind(event_type)
    .bind(known)
    .bind(START)
    .bind(payload)
    .execute(conn)
    .await
    .unwrap();
    id
}

type Row = (Uuid, String, Option<String>, i64, Option<i64>);

/// Every interval kind installed before this upgrade gets its rows: the live ones that
/// last or are open, with the end the window read used to compute from the
/// payload or the bound of an unknown end, and none for an instant, an
/// archived reading or an unknown time.
#[devkit::test]
async fn upgrade_fills_live_intervals_of_every_interval_kind(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    events_before_live_intervals(&mut conn).await;
    conn.execute(
        "DELETE FROM sinex_schema.applied; INSERT INTO sinex_schema.applied(version) VALUES (49)",
    )
    .await
    .unwrap();

    let mut expected: BTreeSet<Row> = BTreeSet::new();
    let mut archived = Vec::new();
    // Window rows first enter the store through admission or binding replay,
    // both of which index their intervals in the admission transaction.
    for kind in INTERVAL_KINDS
        .iter()
        .filter(|kind| kind.event_type != "window.row")
    {
        let open_when_absent = matches!(kind.end, IntervalEnd::At(_));
        let event_type = kind.event_type;
        let narrowing = kind.narrowed_by.map(|_| "chosen".to_owned());
        let narrowed = |mut payload: Value| {
            if let Some(field) = kind.narrowed_by {
                payload[field] = json!("chosen");
            }
            payload
        };
        let id = store(
            &mut conn,
            event_type,
            narrowed(lasting(kind.end, MINUTE)),
            true,
        )
        .await;
        expected.insert((
            id,
            event_type.into(),
            narrowing.clone(),
            START,
            Some(START + MINUTE),
        ));
        let id = store(&mut conn, event_type, narrowed(json!({})), true).await;
        if open_when_absent {
            expected.insert((id, event_type.into(), narrowing, START, None));
        }
        // A null, an unreadable value and a negative duration never raise:
        // they read as no end.
        for unusable in [json!(null), json!("soon"), json!(-5), json!({"at": 1})] {
            let payload = json!({ kind.end.field(): unusable });
            let id = store(&mut conn, event_type, payload, true).await;
            if open_when_absent {
                expected.insert((id, event_type.into(), None, START, None));
            }
        }
        store(&mut conn, event_type, lasting(kind.end, -MINUTE), true).await;
        archived.push(store(&mut conn, event_type, lasting(kind.end, MINUTE), true).await);
        store(&mut conn, event_type, lasting(kind.end, MINUTE), false).await;
        // An unknown end reaches to its bound; a recorded end wins over it,
        // a bound at or before the start leaves an instant, and an
        // unreadable bound leaves the interval open.
        let Some(bound) = kind.bounded_by else {
            continue;
        };
        for (end, bounded_at, reaches) in [
            (None, json!(instant(MINUTE)), Some(Some(START + MINUTE))),
            (
                Some(MINUTE),
                json!(instant(2 * MINUTE)),
                Some(Some(START + MINUTE)),
            ),
            (None, json!(instant(-MINUTE)), None),
            (None, json!(instant(0)), None),
            (None, json!("soon"), Some(None)),
        ] {
            let mut payload = end.map_or_else(|| json!({}), |end| lasting(kind.end, end));
            payload[bound] = bounded_at;
            let id = store(&mut conn, event_type, payload, true).await;
            if let Some(reaches) = reaches {
                expected.insert((id, event_type.into(), None, START, reaches));
            }
        }
    }
    // A kind that declares no bound stays open whatever a field of that name says.
    let id = store(
        &mut conn,
        "window.span",
        json!({"fenced_at": instant(MINUTE)}),
        true,
    )
    .await;
    expected.insert((id, "window.span".into(), None, START, None));
    // A duration is whole microseconds, rounded up.
    let payload = json!({"duration_ns": 1500});
    let id = store(&mut conn, "command.executed", payload, true).await;
    expected.insert((id, "command.executed".into(), None, START, Some(START + 2)));
    let unrelated = lasting(IntervalEnd::At("ended_at"), MINUTE);
    store(&mut conn, "fixture.unrelated", unrelated, true).await;
    super::lifecycle::archive_v60(&mut conn, &archived, 1).await;
    conn.execute("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunk")
        .await
        .unwrap();

    assert!(matches!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 49,
            to: VERSION
        }
    ));
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let stored: Vec<Row> = sqlx::query_as(
        "SELECT event_id, event_type, narrowing,
                (extract(epoch FROM started_at) * 1000000)::bigint,
                (extract(epoch FROM ended_at) * 1000000)::bigint
         FROM core.live_intervals",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(stored.into_iter().collect::<BTreeSet<_>>(), expected);
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT has_table_privilege('sinex_reader','core.live_intervals','SELECT')"
        )
        .fetch_one(&mut conn)
        .await
        .unwrap()
    );
}
