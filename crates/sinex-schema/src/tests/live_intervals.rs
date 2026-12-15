use super::*;
use serde_json::{Value, json};
use sinex_model::clock::{INTERVAL_KINDS, IntervalEnd};
use sqlx::Executor;
use sqlx::types::Uuid;
use std::collections::BTreeSet;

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
        IntervalEnd::UntilNext(field) => json!({ field: micros }),
        IntervalEnd::At(field) | IntervalEnd::EndOrInstant(field) => {
            json!({ field: instant(micros) })
        }
    }
}

/// Store an event starting at `START`, or at no known time.
async fn store(conn: &mut PgConnection, event_type: &str, payload: Value, known: bool) -> Uuid {
    store_at(conn, event_type, payload, known, 0).await
}

/// Store an event starting `micros` after `START`, or at no known time.
async fn store_at(
    conn: &mut PgConnection,
    event_type: &str,
    payload: Value,
    known: bool,
    micros: i64,
) -> Uuid {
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
    .bind(START + micros)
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
        let open_when_absent = matches!(kind.end, IntervalEnd::At(_) | IntervalEnd::UntilNext(_));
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
        // A negative length is an unknown one: the report is ongoing.
        let id = store(&mut conn, event_type, lasting(kind.end, -MINUTE), true).await;
        if matches!(kind.end, IntervalEnd::UntilNext(_)) {
            expected.insert((id, event_type.into(), None, START, None));
        }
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

/// The upgrade that made player reports interval kinds ends each stored
/// report at the same player's next one, capped by its length; the latest
/// of unknown length stays open, reports at one instant end together, and
/// an archived report ends nothing.
#[devkit::test]
async fn upgrade_ends_each_player_report_at_the_next(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    let before = super::version_before(|step| {
        matches!(
            step,
            crate::upgrades::Step::Sql {
                name: "player_report_intervals",
                ..
            }
        )
    });
    super::before_player_report_intervals(&mut conn).await;
    conn.execute(
        format!("UPDATE sinex_schema.applied SET version = {before}, declaration_hash = NULL")
            .as_str(),
    )
    .await
    .unwrap();
    let report = |player: &str, length: Option<i64>| match length {
        Some(length) => json!({"player": player, "length_us": length}),
        None => json!({"player": player}),
    };
    let mut expected = BTreeSet::new();
    let mut reach = |id, player: &str, at: i64, end: Option<i64>| {
        expected.insert((
            id,
            "player.changed".to_owned(),
            Some(player.to_owned()),
            START + at,
            end.map(|end| START + end),
        ));
    };
    let stream = store_at(&mut conn, "player.changed", report("a", None), true, 0).await;
    let twin = store_at(&mut conn, "player.changed", report("a", None), true, 0).await;
    let track = store_at(
        &mut conn,
        "player.changed",
        report("a", Some(10 * MINUTE)),
        true,
        MINUTE,
    )
    .await;
    let short = store_at(
        &mut conn,
        "player.changed",
        report("a", Some(MINUTE)),
        true,
        3 * MINUTE,
    )
    .await;
    let archived = store_at(
        &mut conn,
        "player.changed",
        report("a", None),
        true,
        4 * MINUTE,
    )
    .await;
    let last = store_at(
        &mut conn,
        "player.changed",
        report("a", None),
        true,
        6 * MINUTE,
    )
    .await;
    let other = store_at(&mut conn, "player.changed", report("b", None), true, 0).await;
    reach(stream, "a", 0, Some(MINUTE));
    reach(twin, "a", 0, Some(MINUTE));
    reach(track, "a", MINUTE, Some(3 * MINUTE));
    reach(short, "a", 3 * MINUTE, Some(4 * MINUTE));
    reach(last, "a", 6 * MINUTE, None);
    reach(other, "b", 0, None);
    sqlx::query(
        "INSERT INTO audit.archive_changes (event_id, commit_seq, archived, reason) VALUES ($1, 1, true, 'archive')",
    )
    .bind(archived)
    .execute(&mut conn)
    .await
    .unwrap();
    apply(&mut conn).await.unwrap();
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
}
