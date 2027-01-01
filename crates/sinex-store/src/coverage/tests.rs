use super::*;
use crate::NoDerivations;
use crate::lifecycle::{Ended, begin, drive_on};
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
    let up_to = crate::query::current_seq(conn).await.unwrap();
    advance_to(conn, up_to).await;
    up_to
}

pub(crate) async fn advance_to(conn: &mut PgConnection, up_to: i64) {
    let after = crate::commit_log::consumer_position(conn, CONSUMER)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    apply(&mut tx, after, up_to).await.unwrap();
    crate::commit_log::set_consumer_position(&mut tx, CONSUMER, up_to)
        .await
        .unwrap();
    tx.commit().await.unwrap();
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
        let ended = drive_on(conn, &op, 16, &NoDerivations).await.unwrap();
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

#[devkit::test]
async fn a_continued_page_keeps_its_hours_after_another_commit(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let ids = admit_commands(&mut admit, &[("first", "/")]).await;
    catch_up(&mut conn).await;
    let query = "events where when >= 2026-09-14 08:00 AND when < 2026-09-14 10:00 | sort by when";
    let ctx = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let mut page = crate::query::Page {
        size: Some(1),
        total: true,
        cursor: None,
    };
    let first = crate::query::run(&mut conn, query, None, &ctx, &page)
        .await
        .unwrap();
    page.cursor = Some(first.page.cursor.unwrap());
    let before = first.coverage.unwrap();
    assert_eq!(before.sources.len(), 2);
    assert!(before.sources.iter().all(|s| s.captured_hours == 1));

    // Keep an occupied hour, add another, then remove its reading's payload.
    let later = admit_commands_at(&mut admit, &[("same", "/"), ("later", "/")], 1, |i| {
        Timestamp::from_unix_secs(1_789_372_800 + i as i64 * 3600).unwrap()
    })
    .await;
    catch_up(&mut conn).await;
    let next = crate::query::run(&mut conn, query, None, &ctx, &page)
        .await
        .unwrap();
    assert_eq!((next.total, next.rows.len()), (2, 1));
    assert_eq!(next.coverage.unwrap(), before);
    // Tombstoning invalidates cursors. Check the original cut explicitly.
    tombstone(&mut conn, later[1].1).await;
    for act in [Act::Archive, Act::Restore] {
        let result = crate::lifecycle::tests::move_events(
            &mut conn,
            act,
            vec![EventId(ids[0].1)],
            &NoDerivations,
        )
        .await;
        assert!(matches!(result, Ended::Ok { .. }));
    }
    catch_up(&mut conn).await;
    let old = format!("{query} | as of seq {}", before.through);
    assert_eq!(facet_of(&mut conn, &old).await.1, before);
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
    let first = admit_commands(&mut admit, &[("ls", "/")]).await;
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
    let historical = format!("{query} | as of seq {}", before.through);
    assert_eq!(facet_of(&mut conn, &historical).await.1, before);
    // The 09:40 reading occupies the hour even for a slice ending at 09:35.
    let slice = "events where source = terminal.atuin AND event_type = command.executed AND when >= 2026-09-14 09:30 AND when < 2026-09-14 09:35";
    let (total, partial) = facet_of(&mut conn, slice).await;
    let row = &partial.sources[0];
    assert_eq!((total, row.captured_hours, row.gap_hours), (0, 1, 0));
    tombstone(&mut conn, first[0].1).await;
    catch_up(&mut conn).await;
    assert_eq!(facet_of(&mut conn, &historical).await.1, before);
    let earlier = format!("{slice} | as of seq {}", after.through);
    assert_eq!(facet_of(&mut conn, &earlier).await.1, partial);
}

/// `terminal.atuin` is a continuous source silent for at most two hours, and
/// its producer delivered at 08:10, 09:50 and 11:40 on 2026-09-14.
async fn live_atuin(conn: &mut PgConnection) {
    sqlx::query(
        "INSERT INTO registry.sources(name,shapes,version,event_types,purpose,expectation,silent_after)
         VALUES ('terminal.atuin',ARRAY['live-stream'],1,ARRAY['command.executed'],'synthetic','continuous',interval '2 hours')",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO core.ingress_frames (producer, frame, outcome, received_at, source_name)
         SELECT 'fixture', 'frame-' || n, '{}'::jsonb, at, 'terminal.atuin'
         FROM unnest(ARRAY['2026-09-14T08:10:00Z','2026-09-14T09:50:00Z','2026-09-14T11:40:00Z']::timestamptz[])
           WITH ORDINALITY AS d(at, n)",
    )
    .execute(conn)
    .await
    .unwrap();
}

const QUIET: &str =
    "events where source = terminal.atuin AND when >= 2026-09-14 08:00 AND when < 2026-09-14 13:00";

/// Hours a live source spent with nothing to capture are empty, not unknown;
/// hours with no liveness evidence on both sides stay unknown, and a count
/// over them is a lower bound.
#[devkit::test]
async fn a_quiet_hour_of_a_live_source_is_empty(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_commands(&mut admit, &[("ls", "/")]).await;
    live_atuin(&mut conn).await;
    catch_up(&mut conn).await;
    let (_, facet) = facet_of(&mut conn, QUIET).await;
    let atuin = &facet.sources[0];
    // 08 captured; 09 and 10 empty; 11 live only until 11:40; 12 nothing.
    assert_eq!(
        (
            atuin.hours,
            atuin.captured_hours,
            atuin.empty_hours,
            atuin.gap_hours,
            atuin.unknown_hours
        ),
        (5, 1, 2, 0, 2)
    );
    assert!((atuin.covered_fraction - 210.0 / 300.0).abs() < 1e-9);
    assert!(facet.lower_bound);
}

/// A live delivery chain proves observation, not the absence of a command
/// that the hourly consumer has yet to count.
#[devkit::test]
async fn a_lagging_hour_is_never_quiet(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    live_atuin(&mut conn).await;
    admit_commands(&mut admit, &[("early", "/")]).await;
    let before = catch_up(&mut conn).await;
    admit_commands_at(&mut admit, &[("late", "/")], 1, |_| {
        Timestamp::from_unix_secs(1_789_372_800 + 3600).unwrap()
    })
    .await;
    let head = crate::query::current_seq(&mut conn).await.unwrap();
    assert!(head > before);
    let ctx = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let events = "events where source = terminal.atuin AND when >= 2026-09-14 09:00 AND when < 2026-09-14 11:00";
    let fill = format!("{events} | group by hour(when) | count | fill");
    for (through, expected, newest) in [(before, (0, 0, 2), 8), (head, (1, 1, 0), 9)] {
        let grid = crate::query::source_rows(&mut conn, &ctx, false)
            .await
            .unwrap();
        let source = grid
            .iter()
            .find(|r| r["binding"] == "terminal.atuin")
            .unwrap();
        let hour: jiff::Timestamp = source["last_captured_hour"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(hour.as_second(), 1_789_372_800 + (newest - 8) * 3600);
        for text in [
            events,
            &fill,
            "recall sinex:window/2026-09-14T09:00:00Z/2026-09-14T11:00:00Z",
        ] {
            let (total, facet) = facet_of(&mut conn, text).await;
            if text == events {
                assert_eq!(total, 1);
                assert_eq!(facet.lower_bound, through < head);
            }
            assert_eq!(facet.through, through);
            let row = facet
                .sources
                .iter()
                .find(|r| r.source == "terminal.atuin")
                .unwrap();
            assert_eq!(row.covered_fraction, 1.0, "{text}");
            assert_eq!(
                (row.captured_hours, row.empty_hours, row.unknown_hours),
                expected,
                "{text}"
            );
        }
        let (_, quiet) = facet_of(
            &mut conn,
            "recall sinex:window/2026-09-14T10:00:00Z/2026-09-14T10:45:00Z",
        )
        .await;
        let row = quiet
            .sources
            .iter()
            .find(|r| r.source == "terminal.atuin")
            .unwrap();
        assert_eq!(
            row.absence.as_ref().unwrap().state == sinex_model::query_reply::WindowCoverage::Quiet,
            through == head
        );
        if through == before {
            assert_eq!(catch_up(&mut conn).await, head);
        }
    }
}

#[devkit::test]
async fn recall_distinguishes_live_silence_from_unknown_coverage(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_commands(&mut admit, &[("ls", "/")]).await;
    live_atuin(&mut conn).await;
    catch_up(&mut conn).await;
    let ctx = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    use sinex_model::query_reply::WindowCoverage;
    sqlx::query("INSERT INTO registry.sources(name,shapes,version,event_types,purpose,expectation)
        VALUES ('synthetic.missing',ARRAY['export-archive'],1,ARRAY['synthetic.record'],'fixture','export')")
        .execute(&mut conn).await.unwrap();
    let text = "recall sinex:window/2026-09-14T09:00:00Z/2026-09-14T10:00:00Z";
    let page = crate::query::run(&mut conn, text, None, &ctx, &crate::query::Page::default())
        .await
        .unwrap();
    let coverage = page.coverage.unwrap();
    for (source, state) in [
        ("terminal.atuin", WindowCoverage::Quiet),
        ("synthetic.missing", WindowCoverage::Unavailable),
        ("derive.shell-fusion", WindowCoverage::OutsideSpan),
    ] {
        let rows: Vec<_> = coverage
            .sources
            .iter()
            .filter(|row| row.source == source)
            .collect();
        assert_eq!(rows.len(), 1, "{source}");
        assert_eq!(rows[0].absence.as_ref().unwrap().state, state, "{source}");
    }
}

/// A failed read between two deliveries is evidence the source was not
/// capturing, so neither stretch around it is known live.
#[devkit::test]
async fn a_failed_read_breaks_the_live_stretch(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    live_atuin(&mut conn).await;
    sqlx::query(
        "INSERT INTO core.coverage_readings (event_id, source, kind_version, class, commit_seq, seen_at, ended_at, missing, reason, live)
         VALUES (uuidv7(), 'terminal.atuin', 3, 'open', 1, '2026-09-14T10:30:00Z', '2026-09-14T10:30:00Z', true, 'database busy', true)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("UPDATE core.counters SET value=1 WHERE name='commit_seq'")
        .execute(&mut conn)
        .await
        .unwrap();
    let (_, facet) = facet_of(&mut conn, QUIET).await;
    let atuin = &facet.sources[0];
    // Live only 08:10-09:50: no whole hour.
    assert_eq!((atuin.empty_hours, atuin.unknown_hours), (0, 5));
}

#[devkit::test]
async fn a_producer_stall_covers_a_window_with_no_delivery(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    live_atuin(&mut conn).await;
    let text = "events where source = terminal.atuin AND when >= 2026-09-14 14:00 AND when < 2026-09-14 15:00";
    let (_, before) = facet_of(&mut conn, text).await;
    let first = &before.sources[0];
    assert_eq!((first.gap_hours, first.unknown_hours), (1, 0));
    assert_eq!(
        first.gaps,
        [RecordedGap {
            from: Some("2026-09-14T13:40:00.000001Z".into()),
            to: None,
            reason: "stalled".into(),
        }]
    );
    sqlx::query(
        "INSERT INTO core.ingress_frames (producer,frame,outcome,received_at,source_name)
        VALUES ('fixture','recovery','{}','2026-09-14T16:30:00Z','terminal.atuin')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let (_, after) = facet_of(&mut conn, text).await;
    assert_eq!(
        after.sources[0].gaps[0].to.as_deref(),
        Some("2026-09-14T16:30:00Z")
    );
}

#[devkit::test]
async fn the_grid_fill_recall_and_comparison_use_the_same_hours(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_commands(&mut admit, &[("one", "/")]).await;
    catch_up(&mut conn).await;
    let ctx = sinex_query::Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let scope = CoverageScope {
        from: "2026-09-14T08:00:00Z".parse().unwrap(),
        to: "2026-09-14T10:00:00Z".parse().unwrap(),
        kinds: None,
        sources: None,
    };
    let rows = crate::query::source_rows(&mut conn, &ctx, false)
        .await
        .unwrap();
    let row = rows
        .iter()
        .find(|r| r["binding"] == "terminal.atuin")
        .unwrap();
    let newest: jiff::Timestamp = row["last_captured_hour"].as_str().unwrap().parse().unwrap();
    assert_eq!(newest, scope.from);
    for text in [
        "events where source = terminal.atuin AND when >= 2026-09-14 08:00 AND when < 2026-09-14 10:00",
        "events where source = terminal.atuin AND when >= 2026-09-14 08:00 AND when < 2026-09-14 10:00 | group by hour(when) | count | fill",
        "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T10:00:00Z",
    ] {
        let (_, facet) = facet_of(&mut conn, text).await;
        let row = facet
            .sources
            .iter()
            .find(|r| r.source == "terminal.atuin")
            .unwrap();
        assert_eq!(row.captured_hours, 1, "{text}");
    }
    let right = "derive.shell-fusion";
    assert!(
        compare_hours(&mut conn, &scope, "terminal.atuin", right)
            .await
            .unwrap()
            .is_empty()
    );
    sqlx::query(
        "INSERT INTO core.coverage_hours (source,hour,event_type,class,readings)
        VALUES ('terminal.atuin','2026-09-14T09:00:00Z','command.executed','open',4)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let changed = compare_hours(&mut conn, &scope, "terminal.atuin", right)
        .await
        .unwrap();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].hour, "2026-09-14T09:00:00Z");
    assert_eq!(changed[0].readings["terminal.atuin"], Some(4));
    assert_eq!(changed[0].readings[right], None);
}

#[devkit::test]
async fn a_later_source_does_not_join_a_historical_answer(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_gap(&mut admit).await;
    let position = catch_up(&mut conn).await;
    let all = "events where when >= 2026-09-14 08:00 AND when < 2026-09-14 12:00";
    let (_, original) = facet_of(&mut conn, all).await;
    assert_eq!(original.sources.len(), 1);
    let query = "events where event_type = command.executed AND when >= 2026-09-14 08:00 AND when < 2026-09-14 12:00";
    let (_, before) = facet_of(&mut conn, query).await;
    assert!(before.sources.is_empty());
    admit_commands(&mut admit, &[("later", "/")]).await;
    catch_up(&mut conn).await;
    let past = format!("{all} | as of seq {position}");
    assert_eq!(facet_of(&mut conn, &past).await.1, original);
    let (_, earlier) = facet_of(&mut conn, &format!("{query} | as of seq {position}")).await;
    assert_eq!(earlier, before);
    sqlx::query("DELETE FROM core.coverage_hours")
        .execute(&mut conn)
        .await
        .unwrap();
    crate::commit_log::rewind_consumer_position(&mut conn, CONSUMER, 0)
        .await
        .unwrap();
    let (_, earlier) = facet_of(&mut conn, &format!("{query} | as of seq {position}")).await;
    assert_eq!(
        earlier,
        CoverageFacet {
            through: 0,
            ..before
        }
    );
    let (_, lagging) = facet_of(&mut conn, &past).await;
    assert_eq!(
        lagging,
        CoverageFacet {
            through: 0,
            ..original
        }
    );
}

/// No historical source counter distinguishes an archived gap alone
/// from a source first observed after the cut. Neither supplies an hour.
#[devkit::test]
async fn an_archived_gap_alone_cannot_establish_a_discovered_source(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_gap(&mut admit).await;
    let id: Uuid =
        sqlx::query_scalar("SELECT id FROM core.events WHERE event_type = 'capture.gap'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let ended = crate::lifecycle::tests::move_events(
        &mut conn,
        Act::Archive,
        vec![EventId(id)],
        &NoDerivations,
    )
    .await;
    assert!(matches!(ended, Ended::Ok { .. }));
    let cut = catch_up(&mut conn).await;
    admit_commands(&mut admit, &[("later", "/")]).await;
    catch_up(&mut conn).await;
    let range = format!("when >= 2026-09-14 08:00 AND when < 2026-09-14 12:00 | as of seq {cut}");
    let (_, all) = facet_of(&mut conn, &format!("events where {range}")).await;
    assert!(all.sources.is_empty(), "{all:?}");
    let (_, named) = facet_of(
        &mut conn,
        &format!("events where source = terminal.atuin AND {range}"),
    )
    .await;
    assert_eq!(named.sources.len(), 1);
    assert_eq!(named.sources[0].unknown_hours, 4);
}

#[devkit::test]
async fn an_inclusive_end_includes_the_hour_starting_there(db: devkit::pg::TestDatabase) {
    let mut admit = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    admit_commands(&mut admit, &[("at-start", "/")]).await;
    catch_up(&mut conn).await;
    let (total, facet) = facet_of(&mut conn,
        "events where event_type = command.executed AND when >= 2026-09-14 07:00 AND when <= 2026-09-14 08:00").await;
    let source = &facet.sources[0];
    assert_eq!((total, source.hours, source.captured_hours), (1, 2, 1));
}

/// All three sources share a chunk. The old source has just one contact
/// before the query, the pair has two, and dense reports every other second.
async fn native_contacts(conn: &mut PgConnection) {
    sqlx::raw_sql(
        "SET TIME ZONE 'Europe/Warsaw';
         INSERT INTO registry.sources(name,shapes,version,event_types,purpose,expectation,silent_after)
         SELECT name,ARRAY['live-stream'],1,ARRAY['fixture.contact'],'synthetic','continuous',interval '1 hour'
         FROM unnest(ARRAY['test.old','test.pair','test.dense']) s(name);
         INSERT INTO core.events(id,event_type,kind_version,source,run_id,material_id,record_offset,
            ts_quality,commit_seq,payload,reading_order,record_hash,class)
         SELECT (lpad(to_hex(1789372800000::bigint + n * 1000),12,'0') ||
                CASE WHEN n = 14400 THEN '7fffbfffffffffffffff' ELSE '70008000000000000000' END)::uuid,
            'fixture.contact',1,
            CASE WHEN n IN (0,14400) THEN 'test.pair' WHEN n = 2 THEN 'test.old'
                 WHEN n % 2 = 0 THEN 'test.dense' ELSE 'test.unrelated' END,
            uuidv7(),uuidv7(),0,'unknown',n+1,'{}',1,decode(repeat('01',32),'hex'),
            CASE WHEN n = 14400 THEN 'guarded' ELSE 'open' END
         FROM generate_series(0,14400) n;
         INSERT INTO core.source_counts(source, events, last_seen)
           SELECT source, count(*), max(ts_coided) FROM core.events GROUP BY source;
         INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
           SELECT id,14402,true,'archive' FROM core.events WHERE commit_seq=14401;
         INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
           SELECT id,14403,false,'restore' FROM core.events WHERE commit_seq=14401;
         UPDATE core.counters SET value=14403 WHERE name='commit_seq';
         ANALYZE core.events; ANALYZE core.source_counts;",
    )
    .execute(conn)
    .await
    .unwrap();
}

#[devkit::test]
async fn only_the_last_visible_native_contact_can_start_a_stall(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    native_contacts(&mut conn).await;
    let scope = CoverageScope {
        from: "2026-09-14T08:00:00Z".parse().unwrap(),
        to: "2026-09-14T15:00:00Z".parse().unwrap(),
        kinds: None,
        sources: Some(["test.pair".to_owned()].into()),
    };
    let before = "2026-09-14T11:00:00Z".parse().unwrap();
    // Two admissions at 08:00 and 12:00 do not give a history of native
    // contacts. Never infer a gap between them, even at an older cut.
    for (cut, grants, now, expected) in [
        (14_400, "guarded", scope.to, 0),
        (14_401, "guarded", before, 0),
        (14_401, "", scope.to, 0),
        (14_401, "guarded", scope.to, 2),
        (14_402, "guarded", scope.to, 0),
        (14_403, "guarded", scope.to, 2),
    ] {
        crate::query::set_grants(&mut conn, grants).await.unwrap();
        let reply = facet(&mut conn, &scope, cut, 14_403, now).await.unwrap();
        let row = &reply.sources[0];
        assert_eq!(
            (row.gap_hours, row.empty_hours, row.unknown_hours),
            (expected, 0, 7 - expected),
            "at {cut} with {grants}"
        );
        if expected > 0 {
            assert_eq!(row.gaps.len(), 1);
            assert_eq!(
                row.gaps[0].from.as_deref(),
                Some("2026-09-14T13:00:00.000001Z")
            );
            assert!(row.gaps[0].to.is_none());
        } else {
            assert!(row.gaps.is_empty());
        }
    }
}

#[devkit::test]
async fn native_contact_work_does_not_follow_the_size_of_the_window(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    native_contacts(&mut conn).await;
    let sources = ["test.dense".to_owned(), "test.old".to_owned()];
    let from = OffsetDateTime::from_unix_timestamp(1_789_372_800 + 3600).unwrap();
    let to = from + time::Duration::hours(6);
    let cut = 14_403_i64;
    let intervals = evidence(&mut conn, &sources, from, to, to, cut)
        .await
        .unwrap();
    assert_eq!(intervals.len(), 2);
    assert!(intervals.iter().all(|i| i.stalled && i.end.is_none()));
    assert_eq!(intervals[1].source, "test.old");
    assert_eq!(
        text(micros(intervals[1].start)),
        "2026-09-14T09:00:02.000001Z"
    );

    // Explain the checked query actually run above with the same bindings.
    let sql: String = sqlx::query_scalar(
        "SELECT statement FROM pg_prepared_statements WHERE statement LIKE 'WITH policy AS (%'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let plan: serde_json::Value = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF) {sql}"
    ))
    .bind(sources.as_slice())
    .bind(from)
    .bind(to)
    .bind(to)
    .bind(cut)
    .bind(sinex_model::event_types::coverage::DISCOVERY_ONLY)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let mut work = 0.0;
    let mut nodes = vec![&plan[0]["Plan"]];
    while let Some(node) = nodes.pop() {
        if node["Relation Name"]
            .as_str()
            .is_some_and(|r| r == "events" || r.starts_with("_hyper_"))
        {
            work += (node["Actual Rows"].as_f64().unwrap()
                + node["Rows Removed by Filter"].as_f64().unwrap_or_default())
                * node["Actual Loops"].as_f64().unwrap();
        }
        if let Some(children) = node["Plans"].as_array() {
            nodes.extend(children);
        }
    }
    assert!(
        (1.0..=8.0).contains(&work),
        "event rows visited: {work}; {plan}"
    );
}
