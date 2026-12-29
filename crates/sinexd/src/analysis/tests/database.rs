//! Analysis against a real database: the runner derives the daily figures,
//! and panels, recipes and the brief read them with the coverage behind
//! them.
use super::super::*;
use crate::derivation_runner::DerivationRunner;
use crate::dirty_keys::Registered as Keys;
use crate::gaps::gaps;
use crate::writer::{self, Priority};
use serde_json::Value;
use sinex_analysis::Cell;
use sinex_model::Timestamp;
use sinex_model::event_types::code::GitCommit;
use sinex_model::{
    Batch, BatchKind, Class, Event, MaterialId, Origin, ReadingOrder, RecordLocation,
    RecordOutcome, RunId,
};
use sinex_query::Context;
use sqlx::Connection;
use sqlx::PgConnection;
use std::sync::Arc;

/// 2026-09-14 10:00 CEST.
const T: i64 = 1_789_372_800;

fn at(hours: i64) -> Timestamp {
    Timestamp::from_unix_secs(T + hours * 3600).unwrap()
}

fn commit(id: &str, hours: i64) -> Event {
    Event::build(
        &GitCommit {
            repository: "/r".into(),
            commit: id.into(),
            parents: vec![],
            tree: "t".into(),
            author_name: "a".into(),
            author_email: "a@x".into(),
            authored_at: at(hours),
            committer_name: "a".into(),
            committer_email: "a@x".into(),
            committed_at: at(hours),
            message: "m".into(),
            refs: vec![],
            worktrees: vec![],
            files: None,
            original_bytes: Default::default(),
        },
        "code.git",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        *blake3::hash(id.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn context() -> Context {
    Context::new(
        jiff::Timestamp::now(),
        jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        jiff::civil::Time::new(4, 0, 0, 0).unwrap(),
    )
}

struct World {
    _db: devkit::pg::TestDatabase,
    url: String,
    handle: writer::WriterHandle,
    blobs: sinex_store::Blobs,
    _store: tempfile::TempDir,
    _writer: tokio::task::JoinHandle<crate::Result<()>>,
}

impl World {
    async fn new(db: devkit::pg::TestDatabase) -> Self {
        let url = db.url(None);
        let connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .unwrap();
        let store = tempfile::tempdir().unwrap();
        let blobs = sinex_store::Blobs::open(store.path()).unwrap();
        let (handle, queues) = writer::channels();
        let mut connection = writer::claim(connection).await.unwrap();
        crate::catalog::install_built_in_sources(&mut connection)
            .await
            .unwrap();
        let task = tokio::spawn(writer::run(
            url.clone(),
            connection,
            queues,
            Arc::new(Keys::new(
                &crate::derivation_runner::Catalog::declared(&Default::default())
                    .unwrap()
                    .keyed,
                sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                    .expect("fixture day setting"),
            )),
            Some(blobs.clone()),
        ));
        Self {
            _db: db,
            url,
            handle,
            blobs,
            _store: store,
            _writer: task,
        }
    }

    async fn admit(&self, events: Vec<Event>) {
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        crate::fixture_materials::register(&mut conn, &events)
            .await
            .unwrap();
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
        self.handle.submit(Priority::Live, batch).await.unwrap();
    }

    async fn conn(&self) -> PgConnection {
        PgConnection::connect(&self.url).await.unwrap()
    }
}

impl World {
    /// Admit `events` and run every derivation until nothing is dirty.
    async fn derive(&self, events: Vec<Event>) {
        self.admit(events).await;
        let read = PgConnection::connect(&self.url).await.unwrap();
        let mut runner = DerivationRunner::start_for_test(
            read,
            self.handle.clone(),
            crate::analysis::tests::keyed()
                .into_iter()
                .map(Arc::from)
                .collect(),
            Vec::new(),
            "test",
            sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
                .expect("fixture day setting"),
            crate::build_identity::current().unwrap(),
        )
        .await
        .unwrap();
        runner.catch_up().await.unwrap();
    }
}

#[devkit::test]
async fn a_panel_reads_the_derived_figures_with_their_coverage(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.derive(vec![
        commit("a", 0),
        commit("b", 2),
        commit("c", 24),
        observed(0, 24),
    ])
    .await;
    let mut conn = w.conn().await;
    let commits = sinex_derivations::figures::metric("git.commits").unwrap();
    let request = w
        .prepare(
            &mut conn,
            "panel",
            None,
            &[commits],
            parse_day("2026-09-14").unwrap(),
            parse_day("2026-09-15").unwrap(),
        )
        .await;
    let p = panel(&mut conn, &request).await.unwrap();
    let totals: Vec<(&str, &Cell<f64>)> = p
        .cells
        .iter()
        .filter(|c| c.dimension.is_empty())
        .map(|c| (c.unit.label.as_str(), &c.cell))
        .collect();
    // The store has git records from 10:00 on the 14th to 10:00 on the 15th,
    // so both days are partly observed; the counts are what was seen.
    assert_eq!(
        totals,
        [
            (
                "2026-09-14",
                &Cell::Partial {
                    value: 2.0,
                    observed_fraction: 0.75
                }
            ),
            (
                "2026-09-15",
                &Cell::Partial {
                    value: 1.0,
                    observed_fraction: 21_600_000_001.0 / 86_400_000_000.0
                }
            )
        ]
    );
    let total = p.cells.iter().find(|c| c.dimension.is_empty()).unwrap();
    assert!(total.reference.as_deref().unwrap().starts_with("sinex:ev/"));
    assert!(
        p.cells
            .iter()
            .any(|c| c.dimension == "repository" && c.dimension_value == "/r")
    );
}

#[devkit::test]
async fn a_recipe_answers_from_the_figures_and_refuses_when_it_must(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.derive(vec![commit("a", 0)]).await;
    let mut conn = w.conn().await;
    let (from, to) = (
        parse_day("2026-09-01").unwrap(),
        parse_day("2026-09-14").unwrap(),
    );
    let request = w
        .prepare(
            &mut conn,
            "recipe",
            Some("trends"),
            &sinex_analysis::recipes::tracked(),
            from,
            to,
        )
        .await;
    let first = answer(&mut conn, &request).await.unwrap();
    // No tracked metric has an observed series here: every method refused,
    // and the refusals are the answer.
    let refusal = &first.tables["metrics"][0]["trend"];
    assert_eq!(refusal["status"], "not_estimable");
    let again = answer(&mut conn, &request).await.unwrap();
    assert_eq!(again.as_of, first.as_of);
    assert_eq!(
        again.tables, first.tables,
        "the same question, the same answer"
    );
}

#[devkit::test]
async fn the_brief_reports_coverage_first_and_never_shows_missing_as_zero(
    db: devkit::pg::TestDatabase,
) {
    let w = World::new(db).await;
    let failed = |binding: &str, hour| {
        let mut event = observed_by(binding, hour, hour + 1);
        event.payload["state"] = serde_json::json!("missing");
        event.payload["reason"] = serde_json::json!(binding);
        event.payload["failures"] = serde_json::json!(1);
        event
    };
    w.derive(vec![
        commit("a", 0),
        commit("b", 2),
        observed(0, 2),
        failed("prior read error", -24),
        failed("same-day read error", 1),
        failed("future read error", 48),
    ])
    .await;
    let mut conn = w.conn().await;
    let to = parse_day("2026-09-14").unwrap();
    let from = to.checked_sub(jiff::Span::new().days(56)).unwrap();
    let request = w
        .prepare(
            &mut conn,
            "brief",
            None,
            &sinex_derivations::figures::METRICS
                .iter()
                .collect::<Vec<_>>(),
            from,
            to,
        )
        .await;
    let (p, _) = render_pack(&mut conn, &format!("query:{request}"), 6000)
        .await
        .unwrap();
    let titles: Vec<_> = p.sections.iter().map(|s| s.title.as_str()).collect();
    assert_eq!(titles[0], "Data quality");
    assert!(p.markdown.contains("same-day read error"));
    assert!(!p.markdown.contains("prior read error"));
    assert!(!p.markdown.contains("future read error"));
    assert!(
        p.markdown
            .contains("Commits made (git.commits) on 2026-09-14: 2"),
        "{}",
        p.markdown
    );
    // Nothing from the shells was stored, so the day's command count is
    // unknown, not zero.
    assert!(
        p.markdown
            .contains("shell.commands on 2026-09-14 is not known: no coverage"),
        "{}",
        p.markdown
    );
}

/// Gaps are the stretches a source's coverage does not reach; a source Sinex
/// holds nothing of is unknown over the whole span, never "no gap".
#[devkit::test]
async fn gaps_are_where_coverage_does_not_reach(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![commit("a", 0), commit("b", 24), observed(0, 24)])
        .await;
    let mut conn = w.conn().await;
    let settings = Settings::operator_default();
    let day = |d: &str| parse_day(d).unwrap();
    // The sample ends one microsecond after 08:00. At 09:00 the
    // hourly poll is still on time and only the uncovered spans show.
    let all = gaps(
        &mut conn,
        &settings.time_settings,
        None,
        day("2026-09-14"),
        day("2026-09-16"),
        "2026-09-15T09:00:00Z".parse().unwrap(),
    )
    .await
    .unwrap()
    .gaps;
    let spans: Vec<(&str, &str, &str)> = all
        .iter()
        .map(|g| {
            (
                g.source.as_str(),
                g.from.as_deref().unwrap(),
                g.state.as_str(),
            )
        })
        .collect();
    assert_eq!(
        spans,
        [
            ("code.git", "2026-09-14T02:00:00Z", "gap"),
            ("code.git", "2026-09-15T08:00:00.000001Z", "gap"),
            ("source.observation", "2026-09-14T02:00:00Z", "unknown"),
        ],
        "{all:#?}"
    );
    assert_eq!(all[0].to.as_deref(), Some("2026-09-14T08:00:00Z"));
    assert_eq!(all[1].to.as_deref(), Some("2026-09-17T02:00:00Z"));
    assert_eq!(
        all[2].to.as_deref(),
        Some("2026-09-17T02:00:00Z"),
        "a coverage reading does not show temporal coverage of its own observer"
    );
    // Once late, the same hole has a cause after the missed deadline.
    // The uncovered prefix and the open stall must not overlap.
    let late = gaps(
        &mut conn,
        &settings.time_settings,
        Some(&["code.git".to_owned()]),
        day("2026-09-14"),
        day("2026-09-16"),
        "2026-09-16T12:00:00Z".parse().unwrap(),
    )
    .await
    .unwrap()
    .gaps;
    assert_eq!(late.len(), 3, "{late:#?}");
    assert_eq!(late[0].from, all[0].from);
    assert_eq!(late[0].to, all[0].to);
    assert_eq!(late[1].from, all[1].from);
    assert_eq!(late[1].to, late[2].from);
    assert_eq!(late[2].from.as_deref(), Some("2026-09-15T09:00:00.000002Z"));
    assert_eq!(late[2].reason.as_deref(), Some("stalled"));
    assert!(late[2].to.is_none());
    let unknown = gaps(
        &mut conn,
        &settings.time_settings,
        Some(&["desktop.hyprland".to_owned()]),
        day("2026-09-14"),
        day("2026-09-14"),
        context().now,
    )
    .await
    .unwrap()
    .gaps;
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0].state, "unknown");
    // A read that succeeded without known bounds is no evidence of a gap.
    w.admit(vec![unbounded("shell.history")]).await;
    let unbounded = gaps(
        &mut conn,
        &settings.time_settings,
        Some(&["shell.history".to_owned()]),
        day("2026-09-14"),
        day("2026-09-14"),
        context().now,
    )
    .await
    .unwrap()
    .gaps;
    let rows: Vec<_> = unbounded
        .iter()
        .map(|g| (g.from.as_deref(), g.to.as_deref(), g.state.as_str()))
        .collect();
    assert_eq!(
        rows,
        [(
            Some("2026-09-14T02:00:00Z"),
            Some("2026-09-15T02:00:00Z"),
            "unknown"
        )]
    );
}

/// A successful read of `source` whose coverage has no known bounds.
fn unbounded(source: &str) -> Event {
    use sinex_model::event_types::coverage::*;
    Event::build(
        &SourceCoverage {
            observed_run: None,
            observed_class: None,
            observed_source: source.into(),
            binding: source.into(),
            host: "test".into(),
            started_at: at(0),
            ended_at: at(1),
            state: CoverageState::RecordedUnknownCoverage,
            reason: Some("input checked successfully; no new events".into()),
            completeness: CoverageCompleteness::Unknown,
            bounded_by: "none".into(),
            events: 0,
            failures: 0,
        },
        "source.observation",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        *blake3::hash(format!("unbounded:{source}").as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

/// A stream's recorded capture gap is reported with its own bounds and
/// reason, and the stretches around it stay unknown: coverage that nothing
/// bounds is not invented on either side of a known outage.
#[devkit::test]
async fn gaps_report_a_recorded_capture_gap_with_its_bounds(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![capture_gap("desktop.hyprland", 10, 11)]).await;
    let mut conn = w.conn().await;
    let day = parse_day("2026-09-14").unwrap();
    let rows = gaps(
        &mut conn,
        &Settings::operator_default().time_settings,
        Some(&["desktop.hyprland".to_owned()]),
        day,
        day,
        context().now,
    )
    .await
    .unwrap()
    .gaps;
    let rows: Vec<_> = rows
        .iter()
        .map(|g| {
            (
                g.from.as_deref().unwrap(),
                g.to.as_deref().unwrap(),
                g.state.as_str(),
                g.reason.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (
                "2026-09-14T02:00:00Z",
                "2026-09-14T18:00:00Z",
                "unknown",
                None
            ),
            (
                "2026-09-14T18:00:00Z",
                "2026-09-14T19:00:00Z",
                "gap",
                Some("disconnected")
            ),
            (
                "2026-09-14T19:00:00Z",
                "2026-09-15T02:00:00Z",
                "unknown",
                None
            ),
        ]
    );
}

fn capture_gap(source: &str, from: i64, to: i64) -> Event {
    Event::build(
        &sinex_model::event_types::capture::Gap {
            stream: source.into(),
            start: Some(at(from)),
            end: Some(at(to)),
            reason: "disconnected".into(),
            sequence: None,
        },
        source,
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        *blake3::hash(format!("{source}:{from}:{to}").as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn observed(from: i64, to: i64) -> Event {
    observed_by("test", from, to)
}

fn observed_by(binding: &str, from: i64, to: i64) -> Event {
    use sinex_model::event_types::coverage::*;
    Event::build(
        &SourceCoverage {
            observed_run: None,
            observed_class: None,
            observed_source: "code.git".into(),
            binding: binding.into(),
            host: "test".into(),
            started_at: at(from),
            ended_at: Timestamp::from_unix_ns(at(to).unix_ns() + 1000).unwrap(),
            state: CoverageState::Observed,
            reason: None,
            completeness: CoverageCompleteness::Sample,
            bounded_by: "synthetic declared source interval".into(),
            events: 0,
            failures: 0,
        },
        "source.observation",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        *blake3::hash(format!("{binding}:{from}:{to}").as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

impl World {
    async fn prepare(
        &self,
        conn: &mut PgConnection,
        operation: &str,
        recipe: Option<&str>,
        metrics: &[&sinex_derivations::figures::Metric],
        from: jiff::civil::Date,
        to: jiff::civil::Date,
    ) -> String {
        let question = super::super::access::question(
            conn,
            &context(),
            &Settings::operator_default(),
            operation,
            recipe,
            metrics,
            from,
            to,
            Default::default(),
        )
        .await
        .unwrap();
        super::super::access::materialize(conn, &self.handle, &self.blobs, question, "test", "test")
            .await
            .unwrap()
    }
}

#[devkit::test]
async fn stored_questions_rederive_after_late_inputs_and_reuse_their_request_material(
    db: devkit::pg::TestDatabase,
) {
    let w = World::new(db).await;
    w.derive(vec![commit("first", 0), observed(0, 24)]).await;
    let mut conn = w.conn().await;
    let day = parse_day("2026-09-14").unwrap();
    let metric = sinex_derivations::figures::metric("git.commits").unwrap();
    let request = w
        .prepare(&mut conn, "panel", None, &[metric], day, day)
        .await;
    let first = super::super::access::find(&mut conn, "analysis.panel", &request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first["cells"][0]["cell"]["value"], 1.0);
    let repeated = w
        .prepare(&mut conn, "panel", None, &[metric], day, day)
        .await;
    assert_eq!(repeated, request);
    assert_eq!(
        super::super::access::find(&mut conn, "analysis.panel", &request)
            .await
            .unwrap()
            .unwrap(),
        first
    );
    let requests: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='analysis.request'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(requests, 1, "repeated reads reuse the stored request");
    let material: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raw.materials WHERE parser='analysis-request'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(material, 1);
    w.derive(vec![commit("late", 2)]).await;
    let revised = super::super::access::find(&mut conn, "analysis.panel", &request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(revised["cells"][0]["cell"]["value"], 2.0);
    assert!(revised["read_as"].as_i64().unwrap() > first["read_as"].as_i64().unwrap());
    let live: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events e WHERE event_type='analysis.panel' AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)").fetch_one(&mut conn).await.unwrap();
    assert_eq!(live, 1);
}

#[devkit::test]
async fn analysis_refresh_in_period(db: devkit::pg::TestDatabase) {
    use super::super::stored::StoredProducts;
    use sinex_derivations::{AnyKeyed, Env};
    use sinex_store::{derivations, query};

    async fn stored_panel(
        conn: &mut PgConnection,
        request: &str,
    ) -> (sinex_model::EventId, Value, Vec<uuid::Uuid>) {
        let (id, payload) = query::live_payload(conn, "analysis.panel", "request", request)
            .await
            .unwrap()
            .unwrap();
        let parents = sqlx::query_scalar("SELECT core.event_parent_ids($1)")
            .bind(id.0)
            .fetch_one(conn)
            .await
            .unwrap();
        (id, payload, parents)
    }

    let w = World::new(db).await;
    w.derive(vec![commit("first", 0), observed(0, 1)]).await;
    let mut conn = w.conn().await;
    let day = parse_day("2026-09-14").unwrap();
    let metric = sinex_derivations::figures::metric("git.commits").unwrap();
    let request = w
        .prepare(&mut conn, "panel", None, &[metric], day, day)
        .await;
    let (_, key) = query::live_payload(&mut conn, "analysis.request", "request", &request)
        .await
        .unwrap()
        .unwrap();
    let first = stored_panel(&mut conn, &request).await;

    // A new binding has no prior parent whose replacement could dirty the key.
    let crossing = observed_by("crossing", 2, 24);
    let crossing_id = crossing.id;
    w.admit(vec![crossing]).await;
    let dirty = query::key_dirty(&mut conn, "analysis.products", &key)
        .await
        .unwrap();
    w.prepare(&mut conn, "panel", None, &[metric], day, day)
        .await;
    let incremental = stored_panel(&mut conn, &request).await;

    // One binding is wholly later and the other starts at the day boundary.
    // The question read every observation of its sources, so they may mark
    // it; its answer cites neither.
    let later = observed_by("later", 48, 72);
    let touching = observed_by("touching", 18, 20);
    w.admit(vec![later, touching]).await;
    w.prepare(&mut conn, "panel", None, &[metric], day, day)
        .await;

    // Compare the saved answer with a fresh computation in the same snapshot.
    let mut snapshot = conn.begin().await.unwrap();
    query::read_one_snapshot(&mut snapshot).await.unwrap();
    let saved = stored_panel(&mut snapshot, &request).await;
    assert_eq!(
        saved, incremental,
        "a future binding must leave the panel unchanged"
    );
    let env = Env::at(at(72), Settings::operator_default().time_settings);
    let input = StoredProducts.inputs(&key, &env).unwrap();
    let events: Vec<_> = derivations::read_window(&mut snapshot, &input)
        .await
        .unwrap()
        .inputs
        .into_iter()
        .map(|row| row.event)
        .collect();
    let cold = StoredProducts.compute(&key, &events, &env);
    assert!(cold.error.is_none());
    let cold = cold.outputs.into_iter().next().unwrap();
    let Origin::Derived { parents } = cold.origin else {
        panic!("expected a derived panel");
    };
    let cold_parents: Vec<_> = parents.into_iter().map(|id| id.0).collect();
    assert_eq!(
        saved.2, cold_parents,
        "saved and cold parents at the same cut (crossing dirtied the key: {dirty})"
    );
    let expected: std::collections::BTreeSet<_> =
        first.2.into_iter().chain([crossing_id.0]).collect();
    assert_eq!(
        saved
            .2
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
    assert_eq!(first.1["cells"][0]["observed_seconds"], 3_600.000001);
    assert_eq!(saved.1["cells"][0]["observed_seconds"], 61_200.000001);
    assert!(saved.1["read_as"].as_i64().unwrap() > first.1["read_as"].as_i64().unwrap());
    // The runner stamps the persisted result after computation.
    let mut payload = saved.1;
    payload["read_as"] = cold.payload["read_as"].clone();
    payload.as_object_mut().unwrap().remove("producer_versions");
    assert_eq!(payload, cold.payload);
    assert!(dirty);
}

/// The first coverage observation of a binding can arrive after a panel was
/// saved and span its whole period, with its event time at its far end.
/// The saved panel reads every observation of its sources, so it is derived
/// again and no longer reports the period as unobserved.
#[devkit::test]
async fn a_saved_panel_rederives_when_late_coverage_spans_its_period(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.derive(vec![commit("first", 0)]).await;
    let mut conn = w.conn().await;
    let day = parse_day("2026-09-14").unwrap();
    let metric = sinex_derivations::figures::metric("git.commits").unwrap();
    let request = w
        .prepare(&mut conn, "panel", None, &[metric], day, day)
        .await;
    let first = super::super::access::find(&mut conn, "analysis.panel", &request)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first["cells"][0]["cell"]["kind"], "observed", "{first}");
    // Observed from well before the day to well after it.
    w.derive(vec![observed_by("late", -48, 96)]).await;
    let revised = super::super::access::find(&mut conn, "analysis.panel", &request)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(revised["cells"], first["cells"], "{revised}");
    assert!(revised["read_as"].as_i64().unwrap() > first["read_as"].as_i64().unwrap());
}
