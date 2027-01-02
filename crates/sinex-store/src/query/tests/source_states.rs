use super::*;
use crate::registry::{Source as RegisteredSource, write_exclusions, write_sources};
use sinex_model::Expectation;
use sinex_model::event_types::coverage::{CoverageCompleteness, CoverageState, SourceCoverage};
use sinex_model::event_types::telemetry::SinexTelemetry;
use std::time::Duration;

mod coverage;

fn source(name: &str, expect: Expectation) -> RegisteredSource {
    RegisteredSource {
        name: name.into(),
        shapes: match expect {
            Expectation::Export => vec!["export-archive".into()],
            Expectation::OnDemand => vec![],
            _ => vec!["live-stream".into()],
        },
        version: 1,
        event_types: vec!["sinex.telemetry".into()],
        purpose: "synthetic source status".into(),
        expect,
        expires_after: None,
    }
}

fn origin() -> Origin {
    Origin::Record {
        location: RecordLocation {
            material: MaterialId::new(),
            record_offset: 0,
        },
        output_index: 0,
    }
}

fn reading(source: &str, at: Timestamp) -> Event {
    let mut event = Event::build(
        &SinexTelemetry {
            component: "source".into(),
            name: source.into(),
            sampled_at: at,
            measures: Default::default(),
        },
        source,
        origin(),
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    )
    .unwrap();
    event.id = EventId(Uuid::new_v7(uuid::Timestamp::from_unix(
        uuid::NoContext,
        at.0.unix_timestamp() as u64,
        0,
    )));
    event
}

fn coverage(source: &str, state: CoverageState, reason: Option<&str>, at: Timestamp) -> Event {
    let mut event = Event::build(
        &SourceCoverage {
            observed_run: None,
            observed_class: None,
            observed_source: source.into(),
            binding: source.into(),
            host: "example".into(),
            started_at: at,
            ended_at: at,
            state,
            reason: reason.map(str::to_owned),
            completeness: CoverageCompleteness::Unknown,
            bounded_by: "synthetic read".into(),
            events: 0,
            failures: 0,
        },
        "test.coverage",
        origin(),
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    )
    .unwrap();
    event.id = EventId(Uuid::new_v7(uuid::Timestamp::from_unix(
        uuid::NoContext,
        at.0.unix_timestamp() as u64,
        0,
    )));
    event
}

async fn admit(conn: &mut crate::AdmissionContext, events: Vec<Event>) {
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
}

#[devkit::test]
async fn status_source_rows_match_paged_rows_without_calendar_scratch(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut writer = crate::AdmissionContext::connect(&url).await.unwrap();
    let mut sources = vec![
        source("test.guarded", Expectation::OnDemand),
        source("test.excluded", Expectation::Export),
    ];
    sources.extend((0..1001).map(|n| source(&format!("test.bulk-{n:04}"), Expectation::OnDemand)));
    write_sources(&mut writer, &sources).await.unwrap();
    write_exclusions(
        &mut writer,
        &[("test.excluded".into(), "synthetic exclusion".into())].into(),
    )
    .await
    .unwrap();
    let at = Timestamp::from_unix_secs(1_700_000_000).unwrap();
    let mut guarded = coverage(
        "test.guarded",
        CoverageState::Missing,
        Some("synthetic missing input"),
        at,
    );
    guarded.class = Class::Guarded;
    admit(&mut writer, vec![guarded, reading("test.unregistered", at)]).await;

    for grants in ["", "guarded"] {
        let mut direct = sqlx::PgConnection::connect(&url).await.unwrap();
        set_grants(&mut direct, grants).await.unwrap();
        let rows = source_rows(&mut direct, &ctx(), false).await.unwrap();
        let brief = source_rows(&mut direct, &ctx(), true).await.unwrap();
        assert_eq!(rows.len(), brief.len());
        for (row, short) in rows.iter().zip(brief) {
            assert_eq!(
                short,
                json!({"binding":row["binding"], "state":row["state"],
                "reason":row["reason"], "last_event":row["last_event"]})
            );
        }
        assert!(
            rows.len() > 1000,
            "status includes sources beyond one public page"
        );
        let has_calendar: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_class WHERE relnamespace = pg_my_temp_schema() AND relname = 'sinex_query_days')",
        )
        .fetch_one(&mut direct)
        .await
        .unwrap();
        assert!(
            !has_calendar,
            "source status does not prepare calendar scratch"
        );
        let protected = rows
            .iter()
            .find(|row| row["binding"] == "test.guarded")
            .unwrap();
        assert_eq!(
            protected["state"],
            if grants.is_empty() {
                "unavailable"
            } else {
                "stalled"
            }
        );
        let excluded = rows
            .iter()
            .find(|row| row["binding"] == "test.excluded")
            .unwrap();
        assert_eq!(excluded["reason"], "synthetic exclusion");

        let mut public = sqlx::PgConnection::connect(&url).await.unwrap();
        set_grants(&mut public, grants).await.unwrap();
        let mut page = Page {
            total: false,
            size: Some(211),
            cursor: None,
        };
        let mut paged = Vec::new();
        loop {
            let answer = run(
                &mut public,
                "sources | sort by binding",
                None,
                &ctx(),
                &page,
            )
            .await
            .unwrap();
            paged.extend(answer.rows);
            match answer.page.cursor {
                Some(cursor) => page.cursor = Some(cursor),
                None => break,
            }
        }
        assert_eq!(rows, paged, "same ordered fields under grants {grants:?}");
        let has_calendar: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_class WHERE relnamespace = pg_my_temp_schema() AND relname = 'sinex_query_days')",
        )
        .fetch_one(&mut public)
        .await
        .unwrap();
        assert!(
            has_calendar,
            "the public query arms the calendar regression control"
        );
    }
}

#[devkit::test]
async fn sources_report_three_states(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    write_sources(
        &mut conn,
        &[
            source(
                "test.continuous",
                Expectation::Continuous {
                    silent_after: Duration::from_secs(300),
                },
            ),
            source("test.quiet", Expectation::OnDemand),
            source("test.excluded", Expectation::Export),
        ],
    )
    .await
    .unwrap();
    let old = Timestamp::from_unix_secs(1_700_000_000).unwrap();
    admit(
        &mut conn,
        vec![reading("test.continuous", old), reading("test.quiet", old)],
    )
    .await;
    write_exclusions(
        &mut conn,
        &[(
            "test.excluded".into(),
            "input intentionally excluded".into(),
        )]
        .into(),
    )
    .await
    .unwrap();
    let answer = ask(
        &mut conn,
        "sources | fields source,state,reason,last_error,exclusion | sort by source",
    )
    .await;
    assert_eq!(
        answer.rows,
        [
            json!({"source":"test.continuous","state":"stalled","reason":"no reading within 00:05:00","last_error":null,"exclusion":null}),
            json!({"source":"test.excluded","state":"excluded","reason":"input intentionally excluded","last_error":null,"exclusion":"input intentionally excluded"}),
            json!({"source":"test.quiet","state":"quiet","reason":null,"last_error":null,"exclusion":null}),
        ]
    );
    // A previous import does not mean discovery can follow today's inputs.
    // Append-only inputs can follow while their earlier bytes wait.
    sqlx::raw_sql(
        "INSERT INTO raw.bindings(binding,source,input,settings) VALUES
           ('a','test.continuous','a','{}'), ('b','test.continuous','b','{}');
         INSERT INTO raw.waiting_histories(binding,existing_bytes,follow_from)
           VALUES ('a',40,'{}');",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let query = "sources where source = test.continuous | fields state,reason,waiting_bytes";
    assert_eq!(
        ask(&mut conn, query).await.rows,
        [json!({"state":"stalled","reason":"no reading within 00:05:00","waiting_bytes":40})]
    );
    sqlx::query(
        "INSERT INTO raw.waiting_histories(binding,existing_bytes,reason)
           VALUES ('b',60,'no boundary')",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        ask(&mut conn, query).await.rows,
        [
            json!({"state":"stalled","reason":"no reading within 00:05:00. At least one input cannot follow new records until its history is accepted","waiting_bytes":100})
        ]
    );
    write_exclusions(&mut conn, &Default::default())
        .await
        .unwrap();
    let answer = ask(
        &mut conn,
        "sources where source = test.excluded | fields state,reason,exclusion",
    )
    .await;
    assert_eq!(
        answer.rows,
        [json!({"state":"unavailable","reason":"not_present","exclusion":null})]
    );
}

#[devkit::test]
async fn sources_classify_coverage_before_recent_activity(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    write_sources(
        &mut conn,
        &[
            source(
                "test.cadence",
                Expectation::Cadence {
                    every: Duration::from_secs(300),
                },
            ),
            source("test.excluded", Expectation::OnDemand),
            source("test.missing", Expectation::OnDemand),
            source("test.empty", Expectation::OnDemand),
            source("test.export", Expectation::Export),
            source("test.capturing", Expectation::OnDemand),
        ],
    )
    .await
    .unwrap();
    let old = Timestamp::from_unix_secs(1_700_000_000).unwrap();
    let now = Timestamp::now();
    admit(
        &mut conn,
        vec![
            coverage("test.cadence", CoverageState::Observed, None, old),
            coverage(
                "test.excluded",
                CoverageState::Missing,
                Some("synthetic unreadable input"),
                now,
            ),
            coverage(
                "test.missing",
                CoverageState::Missing,
                Some("synthetic read failure"),
                now,
            ),
            coverage("test.empty", CoverageState::Observed, None, now),
            reading("test.capturing", now),
        ],
    )
    .await;
    write_exclusions(
        &mut conn,
        &[("test.excluded".into(), "deliberate exclusion".into())].into(),
    )
    .await
    .unwrap();
    let answer = ask(&mut conn, "sources where source = (test.cadence | test.excluded | test.missing | test.empty | test.export | test.capturing) | fields source,state,reason,last_error | sort by source").await;
    assert_eq!(
        answer.rows,
        [
            json!({"source":"test.cadence","state":"stalled","reason":"no coverage read within 00:05:00","last_error":null}),
            json!({"source":"test.capturing","state":"capturing","reason":null,"last_error":null}),
            json!({"source":"test.empty","state":"capturing","reason":null,"last_error":null}),
            json!({"source":"test.excluded","state":"excluded","reason":"deliberate exclusion","last_error":"synthetic unreadable input"}),
            json!({"source":"test.export","state":"unavailable","reason":"not_present","last_error":null}),
            json!({"source":"test.missing","state":"stalled","reason":"synthetic read failure","last_error":"synthetic read failure"}),
        ]
    );
    let mut recovered = coverage(
        "test.missing",
        CoverageState::Observed,
        None,
        Timestamp::now(),
    );
    recovered.reading_order = ReadingOrder(1);
    recovered.record_hash = [1; 32];
    admit(&mut conn, vec![recovered]).await;
    let answer = ask(
        &mut conn,
        "sources where source = test.missing | fields state,reason,last_error",
    )
    .await;
    assert_eq!(
        answer.rows,
        [json!({"state":"capturing","reason":null,"last_error":null})]
    );
}

#[devkit::test]
async fn historical_sources_use_admitted_evidence_and_current_grants(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut writer = crate::AdmissionContext::connect(&url).await.unwrap();
    write_sources(&mut writer, &[source("test.old", Expectation::OnDemand)])
        .await
        .unwrap();
    let at = Timestamp::from_unix_secs(1_796_940_000).unwrap();
    let mut guarded = reading("test.protected", at);
    guarded.class = Class::Guarded;
    admit(
        &mut writer,
        vec![
            reading("test.old", at),
            coverage("test.old", CoverageState::Missing, Some("old refusal"), at),
            guarded,
        ],
    )
    .await;
    let position = current_seq(&mut writer).await.unwrap();
    let text = format!(
        "sources where source = (test.old | test.protected | test.future) \
         | fields source,state,reason,last_error,expectation,events,gaps,record_failures,failed_24h \
         | sort by source | as of seq {position}"
    );
    let mut reader = PgConnection::connect(&url).await.unwrap();
    set_grants(&mut reader, "guarded").await.unwrap();
    let first = ask_page(&mut reader, &text, Page::first(1)).await;
    set_grants(&mut reader, "").await.unwrap();
    let before = ask(&mut reader, &text).await;
    assert_eq!(
        before.rows,
        [
            json!({"source":"test.old","state":null,"reason":null,"last_error":"old refusal",
            "expectation":null,"events":1,"gaps":0,"record_failures":null,"failed_24h":null})
        ],
        "an explicit historical read at the head also excludes current policy"
    );

    write_sources(
        &mut writer,
        &[
            source("test.old", Expectation::Export),
            source("test.future", Expectation::OnDemand),
        ],
    )
    .await
    .unwrap();
    write_exclusions(
        &mut writer,
        &[("test.old".into(), "new exclusion".into())].into(),
    )
    .await
    .unwrap();
    let later = Timestamp::from_unix_secs(at.0.unix_timestamp() + 3_600).unwrap();
    admit(
        &mut writer,
        vec![reading("test.old", later), reading("test.future", later)],
    )
    .await;
    assert_eq!(ask(&mut reader, &text).await.rows, before.rows);
    let live = ask(
        &mut reader,
        "sources where source = test.old | fields state,reason,events",
    )
    .await;
    assert_eq!(
        live.rows,
        [json!({"state":"excluded","reason":"new exclusion","events":2})]
    );

    set_grants(&mut reader, "guarded").await.unwrap();
    let granted = ask(&mut reader, &text).await;
    assert_eq!(granted.rows.len(), 2);
    assert_eq!(granted.rows[1]["source"], "test.protected");
    assert_eq!(granted.rows[1]["events"], 1);
    let rest = ask_page(&mut reader, &text, Page::after(&first)).await;
    assert_eq!(rest.total, 2);
    assert_eq!(rest.rows, granted.rows[1..]);
    set_grants(&mut reader, "").await.unwrap();
    assert_eq!(ask(&mut reader, &text).await.rows, before.rows);
    let gap = ask(&mut reader, &format!("gaps | as of seq {position}")).await;
    assert_eq!(gap.total, 0);
}

#[devkit::test]
async fn continuation_checks_coverage_version_only_for_health(db: devkit::pg::TestDatabase) {
    use sinex_model::EventPayload;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    write_sources(
        &mut conn,
        &[
            source("test.anchor", Expectation::OnDemand),
            source("test.missing", Expectation::OnDemand),
        ],
    )
    .await
    .unwrap();
    admit(
        &mut conn,
        vec![coverage(
            "test.missing",
            CoverageState::Missing,
            Some("fixture"),
            Timestamp::from_unix_secs(1_700_000_000).unwrap(),
        )],
    )
    .await;
    let names =
        "sources where source = (test.anchor | test.missing) | sort by source | fields source";
    let health = format!("{names},state");
    let plain = ask_page(&mut conn, names, Page::first(1)).await;
    let first = ask_page(&mut conn, &health, Page::first(1)).await;
    assert_eq!(ask(&mut conn, &health).await.rows[1]["state"], "stalled");

    // Model a new bundled coverage declaration without changing existing ones.
    let mut kind = sinex_schema::kinds::all(&mut conn)
        .await
        .unwrap()
        .into_values()
        .filter(|d| d.kind.name == SourceCoverage::EVENT_TYPE)
        .max_by_key(|d| d.kind.version)
        .unwrap();
    kind.kind.version += 1;
    sqlx::query("INSERT INTO registry.event_types
        SELECT (jsonb_populate_record(k, jsonb_build_object('version', version + 1, 'definition_hash', $1::text))).*
        FROM registry.event_types k WHERE name=$2 ORDER BY version DESC LIMIT 1")
        .bind(kind.definition_hash()).bind(SourceCoverage::EVENT_TYPE).execute(&mut *conn).await.unwrap();
    assert_eq!(
        ask(&mut conn, &health).await.rows[1]["state"],
        "unavailable"
    );
    assert!(matches!(
        run(&mut conn, &health, None, &ctx(), &Page::after(&first)).await,
        Err(Error::StaleCursor)
    ));
    assert_eq!(
        ask_page(&mut conn, names, Page::after(&plain)).await.rows,
        [json!({"source":"test.missing"})]
    );
}

async fn record_failure(conn: &mut PgConnection) {
    sqlx::raw_sql(
        "INSERT INTO raw.bindings(binding,source,input,settings) VALUES ('test.clock','test.clock','fixture','{}');
         INSERT INTO raw.inputs(id,binding,kind,locator,host) VALUES (uuidv7(),'test.clock','file','fixture','fixture');
         INSERT INTO core.blobs(hash,size,status) VALUES ('blake3:' || repeat('01',32),0,'present');
         INSERT INTO raw.materials(id,input_id,blob,length,manifest,parser,parser_version)
           SELECT uuidv7(),id,'blake3:' || repeat('01',32),0,'{}','fixture',1 FROM raw.inputs WHERE binding='test.clock';
         INSERT INTO raw.failures(material_id,record_offset,reason,run_id,failed_at)
           SELECT id,0,'fixture',uuidv7(),'2023-11-13T22:18:00Z' FROM raw.materials WHERE parser='fixture';"
    ).execute(conn).await.unwrap();
}

#[devkit::test]
async fn continuation_tracks_the_binding_of_a_failure(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    write_sources(
        &mut conn,
        &[
            source("test.anchor", Expectation::OnDemand),
            source("test.clock", Expectation::OnDemand),
        ],
    )
    .await
    .unwrap();
    record_failure(&mut conn).await;
    let counts = "sources | sort by source | fields source,record_failures";
    let names = "sources | sort by source | fields source";
    let page = Page::first(1);
    let first = ask_page(&mut conn, counts, page.clone()).await;
    assert_eq!(first.rows[0]["record_failures"], 0);
    let plain = ask_page(&mut conn, names, page).await;
    let mut binding = crate::bindings::load(&mut conn, "test.clock")
        .await
        .unwrap()
        .unwrap();
    binding.source = "test.anchor".into();
    crate::bindings::save(&mut conn, &binding).await.unwrap();
    assert_eq!(
        column(&ask(&mut conn, counts).await, "record_failures"),
        [json!(1), json!(0)]
    );
    let next = Page::after(&first);
    assert!(matches!(
        run(&mut conn, counts, None, &ctx(), &next).await,
        Err(Error::StaleCursor)
    ));
    let next = Page::after(&plain);
    assert_eq!(
        ask_page(&mut conn, names, next).await.rows,
        [json!({"source":"test.clock"})]
    );
}

#[devkit::test]
async fn current_source_health_uses_the_bound_clock(db: devkit::pg::TestDatabase) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    write_sources(
        &mut writer,
        &[
            source("test.anchor", Expectation::OnDemand),
            source(
                "test.clock",
                Expectation::Continuous {
                    silent_after: Duration::from_secs(300),
                },
            ),
        ],
    )
    .await
    .unwrap();
    let at = Timestamp::from_unix_secs(1_700_000_000).unwrap();
    admit(&mut writer, vec![reading("test.clock", at)]).await;
    record_failure(&mut writer).await;
    let text = "sources | sort by source | fields source,state,failed_24h";
    let before = Context::utc("2023-11-14T22:15:00Z".parse().unwrap());
    let after = Context::utc("2023-11-14T22:20:00Z".parse().unwrap());
    let anchor = json!({"source":"test.anchor","state":"unavailable","failed_24h":0});
    let recent = json!({"source":"test.clock","state":"capturing","failed_24h":1});
    let original = run(&mut writer, text, None, &before, &Page::default())
        .await
        .unwrap();
    assert_eq!(original.rows, [anchor.clone(), recent]);
    let first = run(&mut writer, text, None, &before, &Page::first(1))
        .await
        .unwrap();
    assert_eq!(first.total, 2);
    assert_eq!(first.rows, original.rows[..1]);
    let next = run(&mut writer, text, None, &after, &Page::after(&first))
        .await
        .unwrap();
    assert_eq!(next.resolved.now, before.now.to_string());
    assert_eq!(next.total, 2);
    assert_eq!(next.rows, original.rows[1..]);
    assert!(next.page.cursor.is_none());
    let fresh = run(&mut writer, text, None, &after, &Page::default())
        .await
        .unwrap();
    assert_eq!(
        fresh.rows,
        [
            anchor,
            json!({"source":"test.clock","state":"stalled","failed_24h":0})
        ]
    );
}

#[devkit::test]
async fn answer_times_share_the_context_zone(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit(
        &mut conn,
        vec![
            reading(
                "test.zone",
                Timestamp::from_unix_secs(1_792_888_200).unwrap(),
            ),
            reading(
                "test.zone",
                Timestamp::from_unix_secs(1_792_891_800).unwrap(),
            ),
        ],
    )
    .await;
    let context = Context::new(
        "2026-10-25T02:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    let answer = run(&mut conn,
        "events where source = test.zone AND when >= 2026-10-25T00:30:00Z | fields when | sort by when",
        None, &context, &Page::default(),
    ).await.unwrap();
    assert_eq!(answer.resolved.zone, "Europe/Warsaw");
    assert_eq!(answer.resolved.now, "2026-10-25T02:00:00Z");
    assert!(
        answer.read_as.contains("2026-10-25 02:30:00+02:00"),
        "{}",
        answer.read_as
    );
    assert_eq!(
        column(&answer, "when"),
        [
            json!("2026-10-25T02:30:00+02:00"),
            json!("2026-10-25T02:30:00+01:00")
        ]
    );
}

#[devkit::test]
async fn a_source_whose_only_input_waits_whole_is_waiting_with_its_bytes(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    write_sources(
        &mut conn,
        &[
            source("test.held", Expectation::Export),
            source("test.absent", Expectation::Export),
        ],
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "INSERT INTO raw.bindings(binding,source,input,settings) VALUES ('test.held:a','test.held','a','{}');
         INSERT INTO raw.waiting_histories(binding,existing_bytes,reason) VALUES ('test.held:a',4096,'no boundary');",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let query = "sources | sort by source | fields source,state,reason,waiting_bytes";
    let first = ask_page(&mut conn, query, Page::first(1)).await;
    assert_eq!(
        ask(&mut conn, query).await.rows,
        [
            json!({"source":"test.absent","state":"unavailable","reason":"not_present","waiting_bytes":null}),
            json!({"source":"test.held","state":"waiting","reason":"existing history waits for acceptance","waiting_bytes":4096}),
        ]
    );
    // Accepting the history changes the answer, so a continuation is stale.
    sqlx::query("DELETE FROM raw.waiting_histories")
        .execute(&mut *conn)
        .await
        .unwrap();
    assert!(matches!(
        run(&mut conn, query, None, &ctx(), &Page::after(&first)).await,
        Err(Error::StaleCursor)
    ));
}

#[devkit::test]
async fn provider_contact_refreshes_expiry_but_a_spool_check_cannot(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let mut provider = source("test.provider", Expectation::continuous_hours(2));
    provider.shapes = vec!["sqlite-rows".into()];
    provider.expires_after = Some(Duration::from_secs(86400));
    write_sources(
        &mut conn,
        &[
            provider,
            source("test.spool", Expectation::continuous_hours(2)),
            source("test.export", Expectation::Export),
            source("test.schedule", Expectation::cadence_hours(2)),
        ],
    )
    .await
    .unwrap();
    let old = Timestamp::from_unix_secs(BASE).unwrap();
    let poll = Timestamp::from_unix_secs(BASE + 15 * 3600).unwrap();
    let early = Timestamp::from_unix_secs(BASE + 13 * 3600).unwrap();
    let stream = reading("test.spool", old);
    let stream_id = stream.id;
    admit(
        &mut conn,
        vec![
            stream,
            reading("test.provider", old),
            reading("test.export", old),
            coverage("test.schedule", CoverageState::Observed, None, old),
            coverage(
                "test.provider",
                CoverageState::RecordedUnknownCoverage,
                None,
                early,
            ),
            coverage(
                "test.spool",
                CoverageState::RecordedUnknownCoverage,
                None,
                early,
            ),
        ],
    )
    .await;
    for name in ["test.provider", "test.spool"] {
        let mut next = coverage(name, CoverageState::RecordedUnknownCoverage, None, poll);
        next.reading_order = ReadingOrder(1);
        next.record_hash = [1; 32];
        admit(&mut conn, vec![next]).await;
    }
    let head = current_seq(&mut conn).await.unwrap();
    crate::coverage::tests::advance_to(&mut conn, head).await;
    let rows = source_rows(&mut conn, &ctx(), false).await.unwrap();
    let get = |name: &str| rows.iter().find(|r| r["binding"] == name).unwrap();
    assert_eq!(get("test.provider")["expiry_margin"], 23 * 3600);
    assert_eq!(get("test.provider")["state"], "capturing");
    assert_eq!(get("test.spool")["state"], "stalled");
    assert_eq!(get("test.export")["export_age"], 16 * 3600);
    assert_eq!(get("test.schedule")["state"], "stalled");
    for name in ["test.provider", "test.spool", "test.schedule"] {
        let text = format!(
            "events where source = {name} AND when >= 2026-09-14 21:00 AND when < 2026-09-14 23:00"
        );
        let facet = ask(&mut conn, &text).await.coverage.unwrap();
        let row = &facet.sources[0];
        if name == "test.provider" {
            assert_eq!((row.empty_hours, row.gap_hours), (2, 0));
        } else {
            assert_eq!((row.empty_hours, row.gap_hours), (0, 2), "{name}");
            assert_eq!(row.gaps.len(), 1);
            let start: jiff::Timestamp = row.gaps[0].from.as_ref().unwrap().parse().unwrap();
            assert_eq!(start.to_string(), "2026-09-14T10:00:00.000001Z");
            let state_since: jiff::Timestamp =
                get(name)["state_since"].as_str().unwrap().parse().unwrap();
            assert_eq!(start, state_since);
            assert!(row.gaps[0].to.is_none());
        }
    }
    let watches = source_watches(
        &mut conn,
        Timestamp::from_unix_secs(BASE + 16 * 3600).unwrap(),
    )
    .await
    .unwrap();
    let stream = watches.iter().find(|r| r.name == "test.spool").unwrap();
    assert_eq!(stream.event, stream_id.0);
    assert_eq!(
        stream.stalled.map(Timestamp).unwrap().unix_ns(),
        i128::from(BASE + 2 * 3600) * 1_000_000_000 + 1_000
    );
    let provider = watches.iter().find(|r| r.name == "test.provider").unwrap();
    assert_eq!(
        provider.expiring.map(Timestamp),
        Some(Timestamp::from_unix_secs(BASE + 35 * 3600).unwrap())
    );
    assert_eq!(
        provider.urgent.map(Timestamp),
        Some(Timestamp::from_unix_secs(BASE + 37 * 3600).unwrap())
    );
}

#[devkit::test]
async fn a_failed_reader_remains_a_gap_after_recovery(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let name = "test.shell";
    write_sources(&mut conn, &[source(name, Expectation::cadence_hours(1))])
        .await
        .unwrap();
    let failed = coverage(
        name,
        CoverageState::Missing,
        Some("database busy"),
        Timestamp::from_unix_secs(BASE).unwrap(),
    );
    admit(&mut conn, vec![failed]).await;
    let mut recovered = coverage(
        name,
        CoverageState::RecordedUnknownCoverage,
        None,
        Timestamp::from_unix_secs(BASE + 7200).unwrap(),
    );
    recovered.reading_order = ReadingOrder(1);
    recovered.record_hash = [1; 32];
    admit(&mut conn, vec![recovered]).await;
    let query =
        "events where source = test.shell AND when >= 2026-09-14 08:00 AND when < 2026-09-14 11:00";
    let facet = ask(&mut conn, query).await.coverage.unwrap();
    assert_eq!(facet.sources[0].gap_hours, 2);
    assert_eq!(
        facet.sources[0].gaps,
        [sinex_model::query_reply::RecordedGap {
            from: Some("2026-09-14T08:00:00Z".into()),
            to: Some("2026-09-14T10:00:00Z".into()),
            reason: "stalled".into(),
        }]
    );
}

#[devkit::test]
async fn coverage_evidence_obeys_the_cut_archives_and_current_grants(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let at = |hours: i64| Timestamp::from_unix_secs(BASE + hours * 3600).unwrap();
    let failure = |name| {
        let mut event = coverage(name, CoverageState::Missing, Some("offline"), at(0));
        event.class = Class::Guarded;
        event
    };
    let failed = failure("test.input");
    let mut declared = coverage("test.read", CoverageState::Observed, None, at(2));
    declared.class = Class::Guarded;
    declared.payload["started_at"] = json!(at(0));
    declared.payload["completeness"] = json!("complete");
    let mut restored = coverage("test.input", CoverageState::Observed, None, at(2));
    restored.class = Class::Guarded;
    restored.reading_order = ReadingOrder(1);
    restored.record_hash = [1; 32];
    let still_missing = failure("test.error");
    let ids = [still_missing.id.0, declared.id.0, restored.id.0];
    admit(&mut conn, vec![failed, still_missing, declared]).await;
    let before = current_seq(&mut conn).await.unwrap();
    admit(&mut conn, vec![restored]).await;
    let after = current_seq(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO audit.archive_changes(event_id,commit_seq,archived,reason)
       SELECT id, $2::bigint, true, 'archive' FROM unnest($1::uuid[]) AS u(id)
       UNION ALL SELECT id, $3::bigint, false, 'restore' FROM unnest($1::uuid[]) AS u(id)",
    )
    .bind(ids.as_slice())
    .bind(after + 1)
    .bind(after + 2)
    .execute(&mut *conn)
    .await
    .unwrap();
    let scope = sinex_query::CoverageScope {
        from: "2026-09-14T08:00:00Z".parse().unwrap(),
        to: "2026-09-14T11:00:00Z".parse().unwrap(),
        kinds: None,
        sources: Some(
            ["test.error", "test.input", "test.read"]
                .map(str::to_owned)
                .into(),
        ),
    };
    crate::coverage::tests::advance_to(&mut conn, after + 2).await;
    for (cut, grants, gaps, empty) in [
        (0, "guarded", [0, 0], 0),
        (before, "guarded", [3, 3], 2),
        (after, "guarded", [3, 2], 2),
        (after + 1, "guarded", [0, 3], 0),
        (after + 2, "guarded", [3, 2], 2),
        (after + 2, "", [0, 0], 0),
    ] {
        set_grants(&mut conn, grants).await.unwrap();
        let facet = crate::coverage::facet(&mut conn, &scope, cut, after + 2, ctx().now)
            .await
            .unwrap();
        let rows = facet.sources;
        assert_eq!(
            [rows[0].gap_hours, rows[1].gap_hours],
            gaps,
            "at {cut} with {grants}"
        );
        assert_eq!(rows[2].empty_hours, empty, "at {cut} with {grants}");
    }
}

#[devkit::test]
async fn discovery_closes_a_failure_without_reporting_a_poll_or_coverage(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::event_types::coverage::DISCOVERY_ONLY;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let name = "test.shell";
    let mut spec = source(name, Expectation::cadence_hours(2));
    spec.expires_after = Some(Duration::from_secs(86400));
    write_sources(&mut conn, &[spec]).await.unwrap();
    let at = |hour: i64| Timestamp::from_unix_secs(BASE + 3600 * hour).unwrap();
    let mut failed = coverage(
        name,
        CoverageState::Missing,
        Some("input unavailable"),
        at(0),
    );
    failed.payload["bounded_by"] = json!(DISCOVERY_ONLY);
    admit(&mut conn, vec![failed]).await;
    let status = "sources where source = test.shell | fields state,last_error,expiry_margin";
    assert_eq!(ask(&mut conn, status).await.rows[0]["state"], "stalled");
    assert!(
        source_watches(&mut conn, at(1))
            .await
            .unwrap()
            .iter()
            .any(|watch| watch.name == name && watch.stalled.is_some())
    );
    let mut retired = coverage(
        name,
        CoverageState::RecordedUnknownCoverage,
        Some("removed"),
        at(2),
    );
    retired.payload["bounded_by"] = json!(DISCOVERY_ONLY);
    retired.reading_order = ReadingOrder(1);
    retired.record_hash = [1; 32];
    let id = retired.id.0;
    admit(&mut conn, vec![retired]).await;
    let unavailable = json!({"state":"unavailable","last_error":null,"expiry_margin":null});
    assert_eq!(ask(&mut conn, status).await.rows[0], unavailable);
    assert!(
        !source_watches(&mut conn, at(3)).await.unwrap().iter().any(
            |watch| watch.name == name && (watch.stalled.is_some() || watch.expiring.is_some())
        )
    );
    // Restoring an archived pre-upgrade boundary cannot turn it into contact.
    crate::status_readings::visibility_changed(&mut conn, &[id], false)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE core.coverage_readings SET seen_at=uuid_extract_timestamp(event_id)
         WHERE event_id=$1",
    )
    .bind(id)
    .execute(&mut *conn)
    .await
    .unwrap();
    crate::status_readings::visibility_changed(&mut conn, &[id], true)
        .await
        .unwrap();
    assert_eq!(ask(&mut conn, status).await.rows[0], unavailable);
    let mut recovered = coverage(name, CoverageState::RecordedUnknownCoverage, None, at(3));
    recovered.reading_order = ReadingOrder(2);
    recovered.record_hash = [2; 32];
    admit(&mut conn, vec![recovered]).await;
    let head = current_seq(&mut conn).await.unwrap();
    crate::coverage::tests::advance_to(&mut conn, head).await;
    // The failed interval stops at retirement. Nothing witnessed the following
    // hour before the first genuine provider poll, so it cannot be quiet.
    let text =
        "events where source = test.shell AND when >= 2026-09-14 08:00 AND when < 2026-09-14 11:00";
    let facet = ask(&mut conn, text).await.coverage.unwrap();
    let row = &facet.sources[0];
    assert_eq!(
        (row.gap_hours, row.empty_hours, row.unknown_hours),
        (2, 0, 1)
    );
    assert_eq!(row.gaps[0].to.as_deref(), Some("2026-09-14T10:00:00Z"));
    let recall = ask(
        &mut conn,
        "recall sinex:window/2026-09-14T08:00:00Z/2026-09-14T11:00:00Z",
    )
    .await
    .coverage
    .unwrap();
    let recalled = recall.sources.iter().find(|r| r.source == name).unwrap();
    assert_eq!(recalled.gaps, row.gaps);
    assert_eq!(
        recalled.absence.as_ref().unwrap().state,
        sinex_model::query_reply::WindowCoverage::Gap
    );
    assert_eq!(
        ask(&mut conn, status).await.rows[0]["expiry_margin"],
        11 * 3600
    );
}
