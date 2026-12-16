use super::*;
use crate::NoDerivations;
use crate::lifecycle::{Ended, Progress, begin, drive_on};
use crate::query::tests::{admit_commands, admit_commands_at};
use sinex_model::lifecycle::{Act, Scope};
use sinex_model::{
    Batch, BatchKind, Class, Event, EventId, MaterialId, Origin, ReadingOrder, RecordLocation,
    RecordOutcome, RunId, Timestamp,
};
use sqlx::Connection;
use uuid::Uuid;

/// Take the coverage model from its position to the newest commit.
async fn catch_up(conn: &mut PgConnection) -> i64 {
    let after = crate::commit_log::consumer_position(conn, CONSUMER)
        .await
        .unwrap();
    let up_to = crate::query::current_seq(conn).await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    apply(&mut tx, after, up_to).await.unwrap();
    crate::commit_log::set_consumer_position(&mut tx, CONSUMER, up_to)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    up_to
}

async fn rows(conn: &mut PgConnection) -> Vec<(String, OffsetDateTime, String, String, i64)> {
    sqlx::query_as(
        "SELECT source, hour, event_type, class, readings FROM core.coverage_hours
         ORDER BY source, hour, event_type, class",
    )
    .fetch_all(conn)
    .await
    .unwrap()
}

async fn tombstone(conn: &mut PgConnection, event: Uuid) {
    let scope = Scope::Events {
        events: vec![EventId(event)],
        query: None,
    };
    for act in [Act::Archive, Act::Tombstone] {
        let op = begin(conn, act, "agent:test", scope.clone()).await.unwrap();
        let ended = drive_on(conn, &op, Progress::default(), 16, &NoDerivations)
            .await
            .unwrap();
        assert!(matches!(ended, Ended::Ok { .. }), "{ended:?}");
    }
}

/// Readings tombstoned before and after the model counted them stay counted,
/// and resetting the position rebuilds exactly the rows kept incrementally.
#[devkit::test]
async fn resetting_the_position_rebuilds_identical_rows(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let first = admit_commands(&mut admit, &[("ls", "/"), ("pwd", "/"), ("id", "/")]).await;
    catch_up(&mut conn).await;
    tombstone(&mut conn, first[0].1).await;
    let later = admit_commands(&mut admit, &[("date", "/"), ("who", "/")]).await;
    tombstone(&mut conn, later[1].1).await;
    catch_up(&mut conn).await;
    let kept = rows(&mut conn).await;
    let counts: Vec<(&str, &str, i64)> = kept
        .iter()
        .map(|(source, _, kind, _, n)| (source.as_str(), kind.as_str(), *n))
        .collect();
    assert_eq!(
        counts,
        [
            ("derive.shell-fusion", "command.fused", 5),
            ("terminal.atuin", "command.executed", 5)
        ]
    );
    assert_eq!(
        kept[0].1,
        OffsetDateTime::from_unix_timestamp(1_789_372_800).unwrap()
    );
    sqlx::query("DELETE FROM core.coverage_hours")
        .execute(&mut conn)
        .await
        .unwrap();
    crate::commit_log::rewind_consumer_position(&mut conn, CONSUMER, 0)
        .await
        .unwrap();
    catch_up(&mut conn).await;
    assert_eq!(rows(&mut conn).await, kept);
}

/// `terminal.atuin` reported a capture gap from 09:30 to 10:30 on 2026-09-14.
async fn admit_gap(admit: &mut crate::AdmissionContext) {
    let gap = Event::build(
        &sinex_model::event_types::capture::Gap {
            stream: "terminal.atuin".into(),
            start: Some(Timestamp::from_unix_secs(1_789_378_200).unwrap()),
            end: Some(Timestamp::from_unix_secs(1_789_381_800).unwrap()),
            reason: "restarted".into(),
            sequence: None,
        },
        "terminal.atuin",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        *blake3::hash(b"gap").as_bytes(),
        Class::Open,
    )
    .unwrap();
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![gap],
        }],
        archive: vec![],
    };
    let mut tx = admit.begin().await.unwrap();
    tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
}

async fn facet_of(conn: &mut PgConnection, text: &str) -> (i64, CoverageFacet) {
    let ctx = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let page = crate::query::run(conn, text, None, &ctx, &crate::query::Page::default())
        .await
        .unwrap_or_else(|e| panic!("{text}: {e}"));
    (
        page.total,
        page.coverage.expect("a timed answer has coverage"),
    )
}

/// An empty answer over hours nobody observed reports them unknown, and a
/// source that never read the asked kind is still named, with every hour
/// unknown, so the empty answer is not "nothing happened".
#[devkit::test]
async fn an_empty_answer_over_an_unobserved_interval_is_unknown(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_commands(&mut admit, &[("ls", "/")]).await;
    catch_up(&mut conn).await;
    let (total, facet) = facet_of(
        &mut conn,
        "events where event_type = command.executed AND when >= 2026-09-14 11:00 AND when < 2026-09-14 13:00",
    )
    .await;
    assert_eq!(total, 0);
    assert!(facet.lower_bound);
    assert_eq!(facet.sources.len(), 1, "{facet:?}");
    let atuin = &facet.sources[0];
    assert_eq!(atuin.source, "terminal.atuin");
    assert_eq!(
        (atuin.hours, atuin.captured_hours, atuin.unknown_hours),
        (2, 0, 2)
    );
    let (_, named) = facet_of(
        &mut conn,
        "events where source = shell.history AND when >= 2026-09-14 08:00 AND when < 2026-09-14 09:00",
    )
    .await;
    assert_eq!(named.sources[0].source, "shell.history");
    assert_eq!(named.sources[0].unknown_hours, 1);
}

/// A recorded gap keeps its interval and reason after a later read admits
/// readings from inside it: the hour those readings fill is captured, the
/// rest of the gap stays a gap, and nothing past it is invented.
#[devkit::test]
async fn a_later_read_never_fills_a_gap(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_commands(&mut admit, &[("ls", "/")]).await;
    admit_gap(&mut admit).await;
    catch_up(&mut conn).await;
    let query = "events where source = terminal.atuin AND when >= 2026-09-14 08:00 AND when < 2026-09-14 12:00";
    let (_, before) = facet_of(&mut conn, query).await;
    let atuin = &before.sources[0];
    assert_eq!(
        (
            atuin.hours,
            atuin.captured_hours,
            atuin.gap_hours,
            atuin.unknown_hours
        ),
        (4, 1, 2, 1)
    );
    let recorded = vec![RecordedGap {
        from: Some("2026-09-14T09:30:00Z".into()),
        to: Some("2026-09-14T10:30:00Z".into()),
        reason: "restarted".into(),
    }];
    assert_eq!(atuin.gaps, recorded);
    // A catch-up read admits a command from inside the gap.
    admit_commands_at(&mut admit, &[("late", "/")], 1_000_000_000, |_| {
        Timestamp::from_unix_secs(1_789_378_800).unwrap()
    })
    .await;
    catch_up(&mut conn).await;
    let (_, after) = facet_of(&mut conn, query).await;
    let atuin = &after.sources[0];
    assert_eq!(
        (atuin.captured_hours, atuin.gap_hours, atuin.unknown_hours),
        (2, 1, 1)
    );
    assert_eq!(atuin.gaps, recorded);
}
