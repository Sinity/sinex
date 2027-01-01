//! The runner against a real database: keys dirtied by admission, outputs
//! replacing the key's previous set, waiting keys, a comparison.
use super::*;
use crate::Result;
use crate::dirty_keys::Registered as Keys;
use crate::writer;
use serde_json::json;
use sinex_derivations::{Computed, KeyState, Keyed};
use sinex_model::derivation::{InputRange, Kind};
use sinex_model::event_types::{
    CommandExecuted, CommandFused, CommandImported, MetricFigure, ShellSession, StateInterval,
};
use sinex_model::lifecycle::{Act, Scope};
use sinex_model::{Class, MaterialId, Origin, RecordLocation};
use sqlx::Connection;

const T: i64 = 1_718_438_400; // 2024-06-15 10:00 CEST

impl DerivationRunner {
    pub(crate) async fn start_for_test(
        read: PgConnection,
        writer: WriterHandle,
        keyed: Vec<Arc<dyn AnyKeyed>>,
        per_event: Vec<Arc<dyn AnyPerEvent>>,
        host: &str,
        time_settings: TimeSettings,
        build: &'static str,
    ) -> Result<Self> {
        let active = Catalog {
            keyed,
            per_event,
            readers_stop: Default::default(),
        };
        let mut built = Catalog::declared(&Default::default())
            .unwrap()
            .built_names();
        built.extend(active.names());
        let mut runner =
            Self::start(read, writer, active, &built, host, time_settings, build).await?;
        runner.select_first_inputs().await?;
        Ok(runner)
    }
}

fn at(secs: i64) -> Timestamp {
    Timestamp::from_unix_secs(T + secs).unwrap()
}

fn location(record_offset: u64) -> Origin {
    Origin::Record {
        location: RecordLocation {
            material: MaterialId::new(),
            record_offset,
        },
        output_index: 0,
    }
}

fn atuin(id: &str, command: &str, secs: i64, exit: i64, order: i64) -> Event {
    Event::build(
        &CommandExecuted {
            native_id: id.into(),
            command: command.into(),
            cwd: "/p".into(),
            session: "s".into(),
            hostname: "box:u".into(),
            started_at: at(secs),
            duration_ns: Some(2_000_000_000),
            exit_code: Some(exit),
            deleted_at: None,
            author: None,
            intent: None,
            shell: None,
            extra: Default::default(),
        },
        "terminal.atuin-history",
        location(0),
        ReadingOrder(order),
        *blake3::hash(format!("{id}{command}{exit}{order}").as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn zsh(command: &str, secs: i64, record_offset: u64) -> Event {
    Event::build(
        &CommandImported {
            command: command.into(),
            hostname: "box".into(),
            started_at: Some(at(secs)),
            header_elapsed: Some(0),
            paths: vec![],
            n: 0,
        },
        "terminal.zsh-history",
        location(record_offset),
        ReadingOrder(0),
        *blake3::hash(command.as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

fn focus(window: &str, secs: i64) -> Event {
    Event::build(
        &sinex_model::event_types::desktop::WindowFocused {
            scope: Some("synthetic-compositor".into()),
            host: Some("box".into()),
            received_at: at(secs),
            window: Some(window.into()),
            class: Some("kitty".into()),
            title: Some(window.into()),
        },
        "wm.hyprland",
        location(0),
        ReadingOrder(0),
        *blake3::hash(format!("{window}{secs}").as_bytes()).as_bytes(),
        Class::Open,
    )
    .unwrap()
}

async fn search_fixture(
    conn: &mut PgConnection,
    grants: &str,
    text: &str,
) -> Vec<sinex_query::Reference> {
    use sinex_store::query;
    let context = sinex_query::Context::utc("2024-06-16T00:00:00Z".parse().unwrap());
    query::set_grants(conn, grants).await.unwrap();
    query::run(
        conn,
        &format!("events where {text} | fields id"),
        None,
        &context,
        &query::Page::default(),
    )
    .await
    .unwrap()
    .rows
    .into_iter()
    .map(|hit| sinex_query::Reference::Event(serde_json::from_value(hit["id"].clone()).unwrap()))
    .collect()
}

struct World {
    _db: devkit::pg::TestDatabase,
    url: String,
    handle: writer::WriterHandle,
    _writer: tokio::task::JoinHandle<crate::Result<()>>,
}

impl World {
    async fn new(db: devkit::pg::TestDatabase) -> Self {
        Self::with_keys(db, sinex_derivations::keyed_with(&Default::default())).await
    }

    /// A world whose writer marks the keys of `keyed` dirty.
    async fn with_keys(db: devkit::pg::TestDatabase, keyed: Vec<Box<dyn AnyKeyed>>) -> Self {
        Self::with_store(db, keyed, None).await
    }

    async fn with_store(
        db: devkit::pg::TestDatabase,
        keyed: Vec<Box<dyn AnyKeyed>>,
        blobs: Option<Blobs>,
    ) -> Self {
        let keyed: Vec<_> = keyed.into_iter().map(Arc::from).collect();
        let keys = Keys::new(
            &keyed,
            TimeSettings::new("Europe/Warsaw", 4, 0).expect("fixture day setting"),
        );
        Self::with_registered(db, keys, blobs).await
    }

    async fn with_registered(
        db: devkit::pg::TestDatabase,
        keys: Keys,
        blobs: Option<Blobs>,
    ) -> Self {
        let url = db.url(None);
        let connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .unwrap();
        let mut connection = writer::claim(connection).await.unwrap();
        crate::catalog::install_built_in_sources(&mut connection)
            .await
            .unwrap();
        let (handle, queues) = writer::channels();
        let task = tokio::spawn(writer::run(
            url.clone(),
            connection,
            queues,
            Arc::new(keys),
            blobs,
        ));
        Self {
            _db: db,
            url,
            handle,
            _writer: task,
        }
    }

    async fn prepare(&self, events: &[Event]) {
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        crate::fixture_materials::register(&mut conn, events)
            .await
            .unwrap();
    }

    async fn admit(&self, events: Vec<Event>) {
        self.prepare(&events).await;
        self.admit_registered(events).await;
    }

    async fn admit_registered(&self, events: Vec<Event>) {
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

    /// Run a lifecycle act over named readings through the writer.
    async fn lifecycle(
        &self,
        act: Act,
        events: Vec<sinex_model::EventId>,
    ) -> crate::lifecycle::Answer {
        let mut read = PgConnection::connect(&self.url).await.unwrap();
        let scope = Scope::Events {
            events,
            query: None,
        };
        crate::lifecycle::run(&mut read, &self.handle, act, "agent:test", scope, false)
            .await
            .unwrap()
    }

    /// Run a lifecycle act that must end `ok`.
    async fn moved(&self, act: Act, events: Vec<sinex_model::EventId>) {
        let answer = self.lifecycle(act, events).await;
        assert!(
            matches!(answer, crate::lifecycle::Answer::Done(_)),
            "{answer:?}"
        );
    }

    async fn runner(&self) -> DerivationRunner {
        self.driver_with(sinex_derivations::keyed_with(&Default::default()), vec![])
            .await
    }

    async fn driver_with(
        &self,
        keyed: Vec<Box<dyn AnyKeyed>>,
        per_event: Vec<Box<dyn AnyPerEvent>>,
    ) -> DerivationRunner {
        self.driver_built_by(crate::build_identity::current().unwrap(), keyed, per_event)
            .await
    }

    /// A runner whose code is the source revision `build`.
    async fn driver_built_by(
        &self,
        build: &'static str,
        keyed: Vec<Box<dyn AnyKeyed>>,
        per_event: Vec<Box<dyn AnyPerEvent>>,
    ) -> DerivationRunner {
        let read = PgConnection::connect(&self.url).await.unwrap();
        DerivationRunner::start_for_test(
            read,
            self.handle.clone(),
            keyed.into_iter().map(Arc::from).collect(),
            per_event.into_iter().map(Arc::from).collect(),
            "test",
            TimeSettings::new("Europe/Warsaw", 4, 0).expect("fixture day setting"),
            build,
        )
        .await
        .unwrap()
    }

    /// Publish the search index for one fixture page, including its derived readings.
    async fn index_fixture(&self) -> PgConnection {
        use sinex_store::{commit_log, read_models};
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        let page = commit_log::after_in_one_snapshot(
            &mut conn,
            0,
            100,
            sinex_store::PAGE_BYTES,
            |_, _| true,
        )
        .await
        .unwrap();
        let mut tx = read_models::begin_page(&mut conn).await.unwrap();
        read_models::apply_search_text(&mut tx, &page.events)
            .await
            .unwrap();
        commit_log::set_consumer_position(&mut tx, read_models::SEARCH_TEXT, page.up_to.unwrap())
            .await
            .unwrap();
        tx.commit().await.unwrap();

        conn
    }

    async fn live<P: sinex_model::EventPayload>(&self) -> Vec<P> {
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        let rows: Vec<Value> = sqlx::query_scalar(
            "SELECT payload FROM core.events e WHERE event_type = $1
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id) ORDER BY ts_orig",
        )
        .bind(P::EVENT_TYPE)
        .fetch_all(&mut conn)
        .await
        .unwrap();
        rows.into_iter()
            .map(|v| serde_json::from_value(v).unwrap())
            .collect()
    }

    async fn count(&self, sql: &str) -> i64 {
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        sqlx::query_scalar(sql).fetch_one(&mut conn).await.unwrap()
    }
}

#[devkit::test]
async fn paused_derivation_keeps_outputs_and_marks_new_inputs(db: devkit::pg::TestDatabase) {
    let catalog = Catalog::new(&Default::default()).unwrap();
    let built = catalog.built_names();
    let time_settings = TimeSettings::new("Europe/Warsaw", 4, 0).unwrap();
    let keys = Keys::new(&catalog.keyed, time_settings.clone());
    let w = World::with_registered(db, keys, None).await;
    let start = async |fusion_enabled| {
        DerivationRunner::start(
            PgConnection::connect(&w.url).await.unwrap(),
            w.handle.clone(),
            catalog.select(|name| fusion_enabled && name == "command.fusion"),
            &built,
            "test",
            time_settings.clone(),
            crate::build_identity::current().unwrap(),
        )
        .await
        .unwrap()
    };
    let dirty = "SELECT count(*) FROM derivation.dirty WHERE derivation = 'command.fusion'";
    w.admit(vec![atuin("1", "make", 0, 0, 1), zsh("make", 1, 10)])
        .await;
    let mut runner = start(true).await;
    runner.catch_up().await.unwrap();
    assert_eq!(w.live::<CommandFused>().await.len(), 1);
    assert_eq!(w.count(dirty).await, 0);
    runner.end_runs().await.unwrap();
    drop(runner);

    let mut paused = start(false).await;
    assert_eq!(w.live::<CommandFused>().await.len(), 1);
    w.admit(vec![
        atuin("2", "date", 7_200, 0, 1),
        zsh("date", 7_201, 20),
    ])
    .await;
    let waiting = w.count(dirty).await;
    assert!(waiting > 0);
    paused.catch_up().await.unwrap();
    assert_eq!(w.count(dirty).await, waiting);
    assert_eq!(w.live::<CommandFused>().await.len(), 1);
    drop(paused);

    start(true).await.catch_up().await.unwrap();
    assert_eq!(w.count(dirty).await, 0);
    assert_eq!(w.live::<CommandFused>().await.len(), 2);
}

#[devkit::test]
async fn commands_fuse_into_sessions_and_figures(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![
        atuin("1", "make", 0, 0, 1),
        zsh("make", 1, 10),
        atuin("2", "cargo test", 60, 101, 1),
        zsh("cargo test", 60, 20),
        zsh("ls", 2000, 30),
    ])
    .await;
    let mut d = w.runner().await;
    d.catch_up().await.unwrap();

    // The two commands both shells saw fuse; the one only zsh saw stays a
    // zsh record, and every consumer counts each command once.
    let fused: Vec<CommandFused> = w.live().await;
    assert_eq!(fused.len(), 2, "{fused:?}");
    assert!(fused.iter().all(|f| {
        f.members
            .iter()
            .map(|m| m.source.as_str())
            .collect::<Vec<_>>()
            == ["terminal.atuin-history", "terminal.zsh-history"]
    }));
    let sessions: Vec<ShellSession> = w.live().await;
    assert_eq!(sessions.len(), 2, "{sessions:?}");
    assert_eq!(sessions[0].commands, 2);
    assert_eq!(sessions[0].failed, 1);
    let daily: Vec<MetricFigure> = w.live().await;
    let commands = daily
        .iter()
        .find(|f| f.grain == "day" && f.metric == "shell.commands" && f.dimension.is_empty())
        .unwrap();
    assert_eq!(commands.value, Some(3.0), "each command once");
    assert_eq!(
        w.count("SELECT count(*) FROM derivation.dirty").await,
        0,
        "every derivation done"
    );
    // Every derived event cites parents.
    assert_eq!(
        w.count("SELECT count(*) FROM core.events WHERE material_id IS NOT NULL AND source IN ('command.fusion', 'shell.sessions')")
            .await,
        0
    );
}

#[devkit::test]
async fn an_output_no_longer_produced_is_archived(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    let a = atuin("1", "make", 0, 0, 1);
    let a_id = a.id;
    w.admit(vec![a, zsh("make", 1, 10)]).await;
    let mut d = w.runner().await;
    d.catch_up().await.unwrap();
    assert_eq!(w.live::<CommandFused>().await[0].members.len(), 2);

    // Archiving the Atuin reading leaves zsh alone: the fused command goes
    // and the zsh record is read directly.
    w.moved(Act::Archive, vec![a_id]).await;
    d.catch_up().await.unwrap();
    assert!(w.live::<CommandFused>().await.is_empty());
    let sessions: Vec<ShellSession> = w.live().await;
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].commands, 1);
    assert!(
        w.count(
            "SELECT count(*) FROM audit.archived a JOIN core.events e ON e.id = a.event_id WHERE e.event_type = 'command.fused' AND a.reason = 'archive'"
        )
        .await
            >= 1
    );
}

#[devkit::test]
async fn an_open_interval_waits_and_closes_on_the_next_transition(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![focus("0xa", 0)]).await;
    let mut d = w.runner().await;
    d.catch_up().await.unwrap();
    let open: Vec<StateInterval> = w.live().await;
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].ended_at, None);
    assert_eq!(
        w.count("SELECT count(*) FROM derivation.waiting WHERE derivation = 'state.intervals'")
            .await,
        1
    );

    // The next focus arrives three days later: a different day's key, which
    // marks the opening day through the open interval's coverage.
    w.admit(vec![focus("0xb", 3 * 86_400)]).await;
    d.catch_up().await.unwrap();
    let intervals: Vec<StateInterval> = w.live().await;
    assert_eq!(intervals.len(), 2, "{intervals:?}");
    assert_eq!(intervals[0].ended_at, Some(at(3 * 86_400)));
    assert_eq!(intervals[1].ended_at, None);
}

/// A derivation with one key per command, each always waiting for more
/// input.
struct Waiting;

impl Keyed for Waiting {
    type Key = Value;
    const NAME: &'static str = "test.waiting";
    const VERSION: u32 = 1;
    const INPUTS: &'static [&'static str] = &["command.imported"];
    const OUTPUTS: &'static [&'static str] = &["command.fused"];

    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        vec![input.payload["command"].clone()]
    }
    fn inputs(&self, key: &Self::Key, _: &Env) -> Option<InputQuery> {
        Some(InputQuery::window(Self::INPUTS, at(-86_400), at(86_400)).only("command", key.clone()))
    }
    fn compute(&self, key: &Self::Key, inputs: &[Event], _: &Env) -> Computed {
        let record = key.as_str().unwrap_or_default().to_owned();
        let payload = CommandFused {
            record: record.clone(),
            command: record,
            host: "box".into(),
            started_at: at(0),
            cwd: None,
            session: None,
            duration_ns: None,
            exit_code: None,
            execution: None,
            members: vec![],
            basis: sinex_model::event_types::fused::Basis::Rule,
            ambiguous: 1,
            competitors: vec![],
            rule_version: 1,
        };
        Computed {
            error: None,
            outputs: vec![
                sinex_derivations::derived_event::derived(&payload, "test.waiting", inputs)
                    .unwrap(),
            ],
            wait: Some(Default::default()),
        }
    }
    fn key_state(&self, _: &Self::Key, _: &Env) -> KeyState {
        KeyState::Open
    }
}

#[devkit::test]
async fn waiting_key_remains_eligible_for_late_input(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, vec![Box::new(Waiting)]).await;
    let waiting = "SELECT count(*) FROM derivation.waiting";
    w.admit(vec![zsh("a", 0, 1)]).await;
    let mut d = w.driver_with(vec![Box::new(Waiting)], vec![]).await;
    d.catch_up().await.unwrap();
    assert_eq!(w.count(waiting).await, 1);

    // An old window alone does not stop a wait: the next run, which
    // refreshes waiting keys, keeps "a" waiting.
    w.admit(vec![zsh("b", 10, 2)]).await;
    d.catch_up().await.unwrap();
    assert_eq!(w.count(waiting).await, 2);

    // Elapsed time does not supply the missing input.
    d.clock = Some(Timestamp(Timestamp::now().0 + time::Duration::days(30)));
    w.admit(vec![zsh("c", 20, 3)]).await;
    d.catch_up().await.unwrap();
    assert_eq!(w.count(waiting).await, 3);
    let out: Vec<CommandFused> = w.live().await;
    assert_eq!(out.len(), 3, "{out:?}");
}

#[devkit::test]
fn derivations_rank_after_the_derivations_they_read() {
    let catalog: Vec<Derivation> = sinex_derivations::keyed_with(&Default::default())
        .iter()
        .map(|d| Derivation {
            name: d.name().to_owned(),
            kind: "keyed",
            version: 1,
            inputs: d.inputs_types().iter().map(|s| (*s).to_owned()).collect(),
            outputs: d.output_types().iter().map(|s| (*s).to_owned()).collect(),
        })
        .collect();
    let r = ranks(&catalog);
    let fusion = r["command.fusion"];
    for (name, rank) in &r {
        let d = catalog.iter().find(|d| d.name == *name).unwrap();
        for u in &catalog {
            if u.name != d.name && u.outputs.iter().any(|o| d.inputs.contains(o)) {
                assert!(rank > &r[u.name.as_str()], "{name} after {}", u.name);
            }
        }
    }
    assert!(r.values().any(|&rank| rank > fusion), "{r:?}");
}

#[devkit::test]
async fn a_busy_lower_rank_does_not_hold_back_a_higher_rank(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    let mut d = w.runner().await;
    // Every pass finds new commands for the fusion, the lowest rank, so it
    // always has work; the sessions and figures above it still drain in the
    // same pass.
    for i in 0..3_i64 {
        let secs = i * 60;
        let command = format!("make step{i}");
        w.admit(vec![
            atuin(&i.to_string(), &command, secs, 0, 1),
            zsh(&command, secs, 10 * (i as u64 + 1)),
        ])
        .await;
        assert!(d.pass().await.unwrap() > 0);
        assert_eq!(
            w.count("SELECT count(*) FROM derivation.dirty").await,
            0,
            "pass {i} left dirty keys"
        );
        let sessions: Vec<ShellSession> = w.live().await;
        assert_eq!(
            sessions.iter().map(|s| i64::from(s.commands)).sum::<i64>(),
            i + 1,
            "{sessions:?}"
        );
    }
}

#[devkit::test]
async fn telemetry_samples_carry_each_derivations_work_since_the_previous_sample(
    db: devkit::pg::TestDatabase,
) {
    use sinex_source_core::drivers::live_stream::{
        Rotation, SpoolWriter, segment_records, segments,
    };
    use sinex_sources::sources::telemetry::{FORMAT, SPEC};
    let store = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(store.path()).unwrap();
    let w = World::with_store(
        db,
        sinex_derivations::keyed_with(&Default::default()),
        Some(blobs.clone()),
    )
    .await;
    w.admit(vec![atuin("1", "make", 0, 0, 1), zsh("make", 1, 10)])
        .await;
    let mut d = w.runner().await;
    let mut work = crate::telemetry::DerivationWork::new(d.counts_feed());
    d.catch_up().await.unwrap();
    let computed = d.counts["command.fusion"].clone();
    assert!(computed.keys > 0 && computed.outputs > 0, "{computed}");
    let idle = d
        .ranks
        .keys()
        .find(|name| !d.counts.contains_key(*name))
        .cloned()
        .expect("a derivation without work in this world");

    let nats = devkit::nats::test_nats().unwrap();
    let subjects = sinex_protocol::Subjects::new(nats.prefix());
    let js = crate::publisher::context(async_nats::connect(nats.url()).await.unwrap());
    let confirmed = subjects.confirmed_stream();
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    // One sample's derivation measures by name.
    let dir = tempfile::tempdir().unwrap();
    let mut sample = async |work: &mut crate::telemetry::DerivationWork| {
        let mut spool =
            SpoolWriter::open(sinex_model::Timestamp::now, dir.path(), Rotation::default())
                .unwrap();
        crate::telemetry::sample(
            &mut conn,
            &mut spool,
            (&js, confirmed.as_str()),
            &[],
            work,
            &Default::default(),
        )
        .await
        .unwrap();
        drop(spool);
        let mut measures = BTreeMap::new();
        let last = *segments(dir.path()).unwrap().last().unwrap();
        for record in segment_records(dir.path(), last).unwrap() {
            let sample: sinex_sources::sources::telemetry::Sample =
                serde_json::from_slice(&record.unwrap().bytes).unwrap();
            if sample.component == "derivation" {
                measures.insert(sample.name, sample.measures);
            }
        }
        measures
    };
    const FIGURES: [&str; 6] = [
        "keys_computed",
        "inputs_read",
        "outputs_written",
        "read_s",
        "compute_s",
        "write_s",
    ];

    // The first sample carries what the runner did before it; outputs are
    // counted once their transaction committed.
    let first = sample(&mut work).await;
    let fusion = &first["command.fusion"];
    assert_eq!(fusion["keys_computed"], computed.keys as f64);
    assert_eq!(fusion["inputs_read"], computed.inputs as f64);
    let written = "SELECT count(*) FROM core.events WHERE source = 'command.fusion'";
    let committed = w.count(written).await;
    assert!(committed > 0);
    assert_eq!(fusion["outputs_written"], committed as f64);
    for figure in ["read_s", "compute_s", "write_s"] {
        assert!(fusion[figure] > 0.0, "{figure}: {fusion:?}");
    }
    // A derivation without work reads zero, not unknown.
    for figure in FIGURES {
        assert_eq!(first[&idle].get(figure), Some(&0.0), "{idle} {figure}");
    }

    // Recomputing unchanged inputs does real work but writes no new events.
    d.recompute_all("command.fusion", None).await.unwrap();
    d.catch_up().await.unwrap();
    assert!(d.counts["command.fusion"].repeats > computed.repeats);
    assert_eq!(w.count(written).await, committed);
    let repeat = sample(&mut work).await;
    let repeat = &repeat["command.fusion"];
    assert_eq!(repeat["outputs_written"], 0.0);
    for figure in [
        "keys_computed",
        "inputs_read",
        "read_s",
        "compute_s",
        "write_s",
    ] {
        assert!(repeat[figure] > 0.0, "{figure}: {repeat:?}");
    }

    // With no pass in between, every derivation did nothing.
    let quiet = sample(&mut work).await;
    for figure in FIGURES {
        assert_eq!(quiet["command.fusion"][figure], 0.0, "{figure}");
    }

    // Interrupt a new key at admission. Its transaction rolls back and the
    // failed runner stops publishing, so this interval is unavailable.
    w.admit(vec![
        atuin("2", "date", 7_200, 0, 2),
        zsh("date", 7_201, 20),
    ])
    .await;
    refusals::refuse_writes(&w, "core.events", Some("command.fusion")).await;
    let failure = d.catch_up().await.unwrap_err().failure();
    assert_eq!(failure.code.as_deref(), Some("database_unavailable"));
    drop(d);
    refusals::allow_writes(&w, "core.events").await;
    assert_eq!(w.count(written).await, committed);
    assert!(
        w.count("SELECT count(*) FROM derivation.dirty WHERE derivation = 'command.fusion'")
            .await
            > 0
    );
    let interrupted = sample(&mut work).await;
    assert!(
        interrupted.contains_key("command.fusion"),
        "{interrupted:?}"
    );
    for (name, measures) in &interrupted {
        for figure in FIGURES {
            assert!(!measures.contains_key(figure), "{name} {figure}");
        }
    }

    // The operator reads the admitted samples through the telemetry relation.
    // No work has six numeric zeroes. A stopped producer has six nulls.
    let binding = sinex_source_core::Binding::of(
        &SPEC,
        dir.path(),
        sinex_source_core::Settings::new("fixture"),
    );
    let reader = crate::binding_reader::BindingReader::new(&FORMAT, binding).unwrap();
    crate::binding_reader::once(&mut conn, &blobs, &w.handle, vec![reader])
        .await
        .unwrap();
    let answer = sinex_store::query::run(
        &mut conn,
        "telemetry where component = derivation AND name = command.fusion \
         | fields keys_computed, inputs_read, outputs_written, read_s, compute_s, write_s",
        None,
        &sinex_query::Context::utc(jiff::Timestamp::now()),
        &sinex_store::query::Page::default(),
    )
    .await
    .unwrap();
    assert_eq!(answer.rows.len(), 4);
    for expected in [
        Some(fusion),
        Some(repeat),
        Some(&quiet["command.fusion"]),
        None,
    ] {
        assert!(
            answer
                .rows
                .iter()
                .any(|row| FIGURES.iter().all(|&figure| match expected {
                    Some(sample) => row[figure].as_f64() == Some(sample[figure]),
                    None => row.get(figure) == Some(&Value::Null),
                })),
            "{expected:?} in {:?}",
            answer.rows
        );
    }
}

#[devkit::test]
async fn a_key_dirtied_again_stays_dirty(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![atuin("1", "make", 0, 0, 1)]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let dirty = "SELECT count(*) FROM derivation.dirty WHERE derivation = 'command.fusion'";
    let before = w.count(dirty).await;
    let key = sqlx::query_scalar::<_, Value>(
        "SELECT key FROM derivation.dirty WHERE derivation = 'command.fusion' LIMIT 1",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    // A final computation before the latest dirt (dirty_seq 0) leaves the mark.
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Derived {
            derivation: "command.fusion".into(),
            scope: DerivedScope::Keys {
                position: 0,
                keys: vec![sinex_model::batch::ComputedKey {
                    key: key.clone(),
                    dirty_seq: 0,
                    wait: None,
                    reads: Vec::new(),
                }],
                read: Default::default(),
                replaces_at_most: None,
            },
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events: vec![],
        }],
        archive: vec![],
    };
    w.handle.submit(Priority::Derived, batch).await.unwrap();
    assert_eq!(w.count(dirty).await, before);
}

/// A keyed derivation whose output depends on a version, to exercise the
/// comparison and version changes.
struct Count<const V: u32>;

impl<const V: u32> Keyed for Count<V> {
    type Key = Value;
    const NAME: &'static str = "test.count";
    const VERSION: u32 = V;
    const INPUTS: &'static [&'static str] = &["command.imported"];
    const OUTPUTS: &'static [&'static str] = &["command.fused"];

    fn keys_for(&self, _: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        vec![json!("all")]
    }
    fn inputs(&self, _: &Self::Key, _: &Env) -> Option<InputQuery> {
        Some(InputQuery::window(Self::INPUTS, at(-86_400), at(86_400)))
    }
    fn compute(&self, _: &Self::Key, inputs: &[Event], _: &Env) -> Computed {
        counted(Self::NAME, format!("v{V}:{}", inputs.len()), inputs)
    }
}

/// One output naming `command`, citing every input.
fn counted(derivation: &str, command: String, inputs: &[Event]) -> Computed {
    Computed {
        error: None,
        outputs: vec![fused_output(derivation, "all", command, inputs)],
        wait: None,
    }
}

fn fused_output(derivation: &str, record: &str, command: String, inputs: &[Event]) -> Event {
    let payload = CommandFused {
        record: record.into(),
        command,
        host: "box".into(),
        started_at: at(0),
        cwd: None,
        session: None,
        duration_ns: None,
        exit_code: None,
        execution: None,
        members: vec![],
        basis: sinex_model::event_types::fused::Basis::Rule,
        ambiguous: 1,
        competitors: vec![],
        rule_version: 1,
    };
    sinex_derivations::derived_event::derived(&payload, derivation, inputs).unwrap()
}

/// A keyed derivation that calls `pause` while computing: after its inputs
/// were read in the snapshot, before its outputs go to the writer.
struct Paused {
    pause: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Keyed for Paused {
    type Key = Value;
    const NAME: &'static str = "test.paused";
    const VERSION: u32 = 1;
    const INPUTS: &'static [&'static str] = &["command.imported"];
    const OUTPUTS: &'static [&'static str] = &["command.fused"];

    fn keys_for(&self, _: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        vec![json!("all")]
    }
    fn inputs(&self, _: &Self::Key, _: &Env) -> Option<InputQuery> {
        Some(InputQuery::window(Self::INPUTS, at(-86_400), at(86_400)))
    }
    fn compute(&self, _: &Self::Key, inputs: &[Event], _: &Env) -> Computed {
        if let Some(pause) = &self.pause {
            pause();
        }
        counted(Self::NAME, inputs.len().to_string(), inputs)
    }
}

/// TimescaleDB's compression asks for an exclusive lock on a chunk, and
/// every later lock request on that chunk queues behind it. A derivation that
/// read the chunk and then waited on the writer while its snapshot was open
/// would hold the compression back, and through it the writer: a wait cycle
/// PostgreSQL does not see. The snapshot ends before the outputs are
/// submitted, so the lock request is granted and admission proceeds.
#[devkit::test(multi_thread)]
async fn a_chunk_lock_queued_behind_a_derivation_read_does_not_stall_admission(
    db: devkit::pg::TestDatabase,
) {
    let w = World::with_keys(db, vec![Box::new(Paused { pause: None })]).await;
    let input = zsh("make", 0, 1);
    let input_id = input.id;
    w.admit(vec![input]).await;
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let chunk: String =
        sqlx::query_scalar("SELECT tableoid::regclass::text FROM core.events WHERE id = $1")
            .bind(input_id.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_ne!(chunk, "core.events", "events are stored in chunks");

    // The first computation pauses until an exclusive lock request on the
    // chunk its inputs came from is queued.
    let (paused, mut pauses) =
        tokio::sync::mpsc::unbounded_channel::<std::sync::mpsc::Sender<()>>();
    let pause: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        let (resume, resumed) = std::sync::mpsc::channel();
        if paused.send(resume).is_ok() {
            resumed.recv().unwrap();
        }
    });
    let url = w.url.clone();
    let compression = tokio::spawn(async move {
        let resume = pauses.recv().await.unwrap();
        drop(pauses);
        let mut locker = PgConnection::connect(&url).await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut locker)
            .await
            .unwrap();
        let lock = tokio::spawn(async move {
            let mut tx = locker.begin().await.unwrap();
            sqlx::query(&format!("LOCK TABLE {chunk} IN ACCESS EXCLUSIVE MODE"))
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        });
        let mut observer = PgConnection::connect(&url).await.unwrap();
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
        )
        .bind(pid)
        .fetch_one(&mut observer)
        .await
        .unwrap()
        {
            tokio::task::yield_now().await;
        }
        resume.send(()).unwrap();
        lock.await.unwrap();
    });

    let mut d = w
        .driver_with(vec![Box::new(Paused { pause: Some(pause) })], vec![])
        .await;
    tokio::time::timeout(Duration::from_secs(120), d.catch_up())
        .await
        .expect("the writer admits the outputs while the lock request is queued")
        .unwrap();
    compression.await.unwrap();
    let outputs: Vec<CommandFused> = w.live().await;
    assert_eq!(
        outputs
            .iter()
            .map(|o| o.command.as_str())
            .collect::<Vec<_>>(),
        ["1"]
    );
}

#[test]
fn comparison_pairs_each_output_within_its_type_and_optional_key() {
    let output = |kind: &str, key: Option<&str>, value: i64| {
        let mut event = atuin("a", "example", 0, 0, 1);
        event.event_type = kind.to_owned();
        event.equivalence_key = key.map(|key| sinex_model::EquivalenceKey(key.to_owned()));
        event.payload = json!(value);
        event
    };
    let old = [
        output("a", None, 1),
        output("a", Some("a:0"), 2),
        output("b", Some("a:0"), 3),
        output("a", None, 4),
    ];
    let new = [
        output("b", Some("a:0"), 3),
        output("a", None, 1),
        output("a", Some("a:0"), 5),
        output("c", Some("a:0"), 6),
    ];
    let mut cmp = Comparison {
        limit: 1,
        ..Comparison::default()
    };
    cmp.outputs(&Value::Null, old.iter().map(comparison::event_value), &new);
    assert_eq!(
        (cmp.same, cmp.changed, cmp.added, cmp.removed),
        (2, 1, 1, 1)
    );
    let payloads = |example: &comparison::Example| {
        (
            example.old.as_ref().map(|side| side.payload.clone()),
            example.new.as_ref().map(|side| side.payload.clone()),
        )
    };
    assert_eq!(payloads(&cmp.examples[0]), (Some(json!(2)), Some(json!(5))));
    assert_eq!(payloads(&cmp.examples[2]), (Some(json!(4)), None));
    // The preview identifies the output without copying its payload or digest.
    let examples = cmp.stored_examples();
    assert_eq!(examples[0]["old"]["event"], json!(old[1].id.0));
    assert_eq!(examples[0]["new"]["event"], Value::Null);
    assert!(examples[0]["old"].get("hash").is_none());
    assert!(examples[0]["old"].get("payload").is_none());
}

#[devkit::test]
async fn compare_shows_a_derivation_update_before_switching(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![zsh("a", 0, 1), zsh("b", 10, 2)]).await;
    let mut v1 = w.driver_with(vec![Box::new(Count::<1>)], vec![]).await;
    v1.recompute_all("test.count", None).await.unwrap();
    v1.catch_up().await.unwrap();
    let same = v1.compare("test.count", None, 3).await.unwrap();
    assert_eq!((same.keys, same.same, same.changed), (1, 1, 0));

    // Version 2 computes a different output; compare writes nothing.
    let mut v2 = w.driver_with(vec![Box::new(Count::<2>)], vec![]).await;
    let cmp = v2.compare("test.count", None, 3).await.unwrap();
    assert_eq!((cmp.changed, cmp.added, cmp.removed), (1, 0, 0), "{cmp}");
    // The summary a caller sees names outputs; it shows no payload.
    assert!(!cmp.to_string().contains("v2:2"), "{cmp}");
    assert!(!cmp.to_string().contains("v1:2"), "{cmp}");
    // The comparison is kept, newest first, with its examples; the old
    // output's payload is read through the reader's visibility.
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    let kept = derivations::comparisons(&mut conn, Some("test.count"), 10, None)
        .await
        .unwrap();
    assert_eq!(kept.len(), 2);
    assert_eq!(Some(kept[0].id), cmp.id);
    assert_eq!((kept[0].version, kept[0].changed), (2, 1));
    assert_eq!(kept[0].examples[0]["kind"], "changed");
    assert_eq!(kept[0].examples[0]["changed_fields"], json!(["command"]));
    assert_eq!(kept[0].examples[0]["old"]["payload"]["command"], "v1:2");
    assert!(kept[0].examples[0]["new"].get("payload").is_none());
    // Comparing alone preserves outputs; selecting the comparison schedules history.
    assert_eq!(v2.pass().await.unwrap(), 0);
    v2.switch("test.count", cmp.id.unwrap(), "test")
        .await
        .unwrap();
    v2.catch_up().await.unwrap();
    let out: Vec<CommandFused> = w.live().await;
    assert!(out.iter().any(|f| f.command == "v2:2"), "{out:?}");
    assert!(!out.iter().any(|f| f.command == "v1:2"));
}

struct Echo;
impl sinex_derivations::PerEvent for Echo {
    const NAME: &'static str = "test.echo";
    const VERSION: u32 = 1;
    const INPUTS: &'static [&'static str] = &["command.imported"];
    const OUTPUTS: &'static [&'static str] = &["command.fused"];

    fn derive(
        &self,
        input: sinex_derivations::Input<'_>,
        _: &Env,
    ) -> Result<Vec<Event>, sinex_derivations::ComputationError> {
        let input = input.event;
        let c: CommandImported = input.payload_as().unwrap();
        Ok(vec![sinex_derivations::derived_event::derived(
            &CommandFused {
                record: sinex_model::record::identity(input),
                command: c.command.to_uppercase(),
                host: c.hostname,
                started_at: c.started_at.expect("echo fixture has a zsh header"),
                cwd: None,
                session: None,
                duration_ns: None,
                exit_code: None,
                execution: None,
                members: vec![],
                basis: sinex_model::event_types::fused::Basis::Rule,
                ambiguous: 1,
                competitors: vec![],
                rule_version: 1,
            },
            "test.echo",
            [input],
        )?])
    }
}

#[devkit::test]
async fn runner_start_does_not_wait_for_access_to_event_history(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    // An idle pass can skip history altogether. Leave real work pending
    // so the first pass, but not startup, must acquire the table lock.
    w.admit(vec![zsh("pending", 0, 1)]).await;
    let mut lock = PgConnection::connect(&w.url).await.unwrap();
    let mut transaction = lock.begin().await.unwrap();
    sqlx::query("LOCK TABLE core.events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *transaction)
        .await
        .unwrap();

    let mut read = PgConnection::connect(&w.url).await.unwrap();
    sqlx::query("SET lock_timeout = '250ms'")
        .execute(&mut read)
        .await
        .unwrap();
    let mut runner = DerivationRunner::start_for_test(
        read,
        w.handle.clone(),
        vec![],
        vec![Arc::new(Echo)],
        "test",
        TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
        crate::build_identity::current().unwrap(),
    )
    .await
    .unwrap();
    let error = runner.pass().await.unwrap_err();
    assert!(error.to_string().contains("lock timeout"), "{error}");
    transaction.rollback().await.unwrap();
    assert!(runner.pass().await.unwrap() > 0);
    runner.catch_up().await.unwrap();
    let result: Vec<CommandFused> = w.live().await;
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].command, "PENDING");
    assert_eq!(runner.pass().await.unwrap(), 0);
}

#[devkit::test]
async fn per_event_derivations_read_in_commit_order_and_keep_their_place(
    db: devkit::pg::TestDatabase,
) {
    let w = World::new(db).await;
    w.admit(vec![zsh("a", 0, 1), zsh("b", 10, 2)]).await;
    let mut d = w.driver_with(vec![], vec![Box::new(Echo)]).await;
    d.catch_up().await.unwrap();
    w.admit(vec![zsh("c", 20, 3)]).await;
    d.catch_up().await.unwrap();
    let out: Vec<CommandFused> = w.live().await;
    let commands: Vec<&str> = out.iter().map(|f| f.command.as_str()).collect();
    assert_eq!(commands, vec!["A", "B", "C"]);
    let counts = d.counts_feed().borrow()["test.echo"].clone();
    assert_eq!((counts.keys, counts.inputs, counts.admitted), (0, 3, 3));
    for elapsed in [counts.read, counts.compute, counts.write] {
        assert!(!elapsed.is_zero(), "{counts}");
    }
    assert_eq!(
        w.count(
            "SELECT commit_seq FROM core.consumer_positions WHERE consumer = 'derivation/test.echo'"
        )
        .await,
        w.count("SELECT max(commit_seq) FROM core.events WHERE event_type = 'command.imported'")
            .await
    );
}

/// A pass that finds no event of its kinds starts the next pass at the head it
/// saw, so idle passes stop reading the same history. A later event of its
/// kinds is still read, and a stored position that went back (a version
/// switch resets it) is read from again.
#[devkit::test]
async fn per_event_position_advances_without_matching_events(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    w.admit(vec![focus("a", 0), focus("b", 10)]).await;
    let mut d = w.driver_with(vec![], vec![Box::new(Echo)]).await;
    d.catch_up().await.unwrap();
    let calendar: bool =
        sqlx::query_scalar("SELECT to_regclass('pg_temp.sinex_query_days') IS NOT NULL")
            .fetch_one(&mut d.read)
            .await
            .unwrap();
    assert!(!calendar, "event passes have no calendar query");
    let head = w
        .count("SELECT value FROM core.counters WHERE name = 'commit_seq'")
        .await;
    let empty = &d.empty_passes["test.echo"];
    assert_eq!(
        (empty.stored, empty.head),
        (derivations::Cursor::default(), head)
    );

    // A second idle pass needs only the progress and head counters. If it
    // opens the feed or asks for a lifecycle mark this table lock rejects it.
    let mut other = PgConnection::connect(&w.url).await.unwrap();
    let mut blocked = other.begin().await.unwrap();
    sqlx::query("LOCK TABLE audit.archive_changes IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocked)
        .await
        .unwrap();
    sqlx::query("SET lock_timeout = '250ms'")
        .execute(&mut d.read)
        .await
        .unwrap();
    assert_eq!(d.pass().await.unwrap(), 0);
    blocked.rollback().await.unwrap();
    sqlx::query("RESET lock_timeout")
        .execute(&mut d.read)
        .await
        .unwrap();

    w.admit(vec![zsh("c", 20, 3)]).await;
    d.catch_up().await.unwrap();
    let out: Vec<CommandFused> = w.live().await;
    let commands: Vec<&str> = out.iter().map(|f| f.command.as_str()).collect();
    assert_eq!(commands, vec!["C"]);
    let read = d.counts["test.echo"].inputs;
    assert_eq!(read, 1);

    w.count("WITH gone AS (DELETE FROM core.consumer_positions WHERE consumer = 'derivation/test.echo' RETURNING 1) SELECT count(*) FROM gone")
        .await;
    d.catch_up().await.unwrap();
    assert_eq!(d.counts["test.echo"].inputs, read + 1);
}

/// Reading many windows page by page returns, for each, exactly what reading
/// it alone returns: adjacent windows share a paged query, distant windows and
/// windows with another filter do not, and pages end between rows of one
/// second.
#[devkit::test]
async fn windows_read_in_pages_equal_windows_read_alone(db: devkit::pg::TestDatabase) {
    let w = World::new(db).await;
    let mut events = Vec::new();
    for (i, secs) in [0, 1_800, 1_800, 1_800, 3_599, 3_600, 7_200, 90_000, 400_000]
        .into_iter()
        .enumerate()
    {
        events.push(zsh(&format!("z{i}"), secs, u64::try_from(i).unwrap() * 100));
        events.push(atuin(&format!("a{i}"), &format!("a{i}"), secs, 0, 1));
    }
    for (index, command) in ["Z", "a", "Å"].into_iter().enumerate() {
        events.push(zsh(command, 500_000, 1_000 + index as u64 * 100));
    }
    events.push(atuin("ancient", "ancient", -50_000_000_000, 0, 1));
    events.push(atuin("future", "future", 200_000_000_000, 0, 1));
    w.admit(events).await;
    let filtered = |h: i64, kinds| InputQuery::of(kinds, at(h * 3_600), at((h + 1) * 3_600));
    let hour =
        |h: i64, types: &[&str]| InputQuery::window(types, at(h * 3_600), at((h + 1) * 3_600));
    let command = |value: &str| Kind::only("command.imported", &[("command", value)]);
    let mut windows = vec![
        hour(1, &["command.imported"]),
        hour(0, &["command.imported"]),
        hour(0, &["command.executed"]),
        hour(25, &["command.imported"]),
        hour(111, &["command.imported"]),
        hour(2, &["command.imported"]),
        hour(0, &["command.imported", "command.executed"]),
        filtered(0, vec![command("z1")]),
        filtered(0, vec![command("z0")]),
        filtered(0, vec![command("absent")]),
        filtered(0, vec![command("z1")]),
        filtered(138, vec![command("Å")]),
        filtered(138, vec![command("a")]),
        filtered(138, vec![command("Z")]),
        // A condition applies to its own type only.
        filtered(0, vec![command("z1"), Kind::all("command.executed")]),
    ];
    windows.push(InputQuery::all(vec![Kind::all("command.executed")]));
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    // The last reads one row per page by size alone, not by count.
    for (page, bytes) in [
        (1, i64::MAX),
        (2, i64::MAX),
        (3, i64::MAX),
        (10_000, i64::MAX),
        (10_000, 1),
    ] {
        let mut reader = derivations::Windows::new(windows.clone(), page, bytes);
        let mut read: Vec<Option<derivations::Resolved>> = vec![None; windows.len()];
        while let Some(done) = reader.next(&mut conn).await.unwrap() {
            for (i, rows) in done {
                assert!(
                    read[i].replace(rows).is_none(),
                    "window {i} handed out twice"
                );
            }
        }
        let ids = |v: &[derivations::Committed]| v.iter().map(|c| c.event.id).collect::<Vec<_>>();
        for (w, got) in windows.iter().zip(&read) {
            let alone = derivations::read_window(&mut conn, w).await.unwrap();
            let got = got.as_ref().unwrap();
            assert_eq!(
                ids(&got.inputs),
                ids(&alone.inputs),
                "{w:?} in pages of {page} rows and {bytes} bytes"
            );
            // A window read in pages records the spans it reads alone.
            assert_eq!(got.reads, alone.reads, "{w:?}");
        }
        assert_eq!(
            read[1].as_ref().unwrap().inputs.len(),
            5,
            "the first hour's five zsh commands"
        );
        let picked: Vec<&str> = read[14]
            .as_ref()
            .unwrap()
            .inputs
            .iter()
            .map(|c| c.event.payload["command"].as_str().unwrap())
            .collect();
        assert_eq!(picked, ["a0", "z1", "a1", "a2", "a3", "a4"]);
        let all = &read.last().unwrap().as_ref().unwrap().inputs;
        assert_eq!(all.len(), 11);
        assert_eq!(all.first().unwrap().event.payload["command"], "ancient");
        assert_eq!(all.last().unwrap().event.payload["command"], "future");
    }
}

mod all_derivations;
mod bounded;
mod shutdown;
mod superseded_inputs;
mod versions;

/// A failed explicit switch leaves the selection and dirty keys unchanged;
/// the next runner can compare and select the available producer atomically.
#[devkit::test]
async fn an_interrupted_switch_preserves_selection_until_the_next_explicit_switch(
    db: devkit::pg::TestDatabase,
) {
    let w = World::new(db).await;
    w.admit(vec![atuin("1", "make", 0, 0, 1), zsh("make", 1, 10)])
        .await;
    let mut d = w.runner().await;
    d.catch_up().await.unwrap();
    drop(d);
    let fusion_dirty = "SELECT count(*) FROM derivation.dirty WHERE derivation = 'command.fusion'";
    assert_eq!(w.count(fusion_dirty).await, 0);
    let stored_version =
        "SELECT version::bigint FROM registry.derivations WHERE name = 'command.fusion'";
    let version = w.count(stored_version).await;

    // A new version: the stored row is one behind.
    let mut conn = PgConnection::connect(&w.url).await.unwrap();
    sqlx::query(
        "UPDATE registry.derivations SET version = version - 1 WHERE name = 'command.fusion'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    // Startup registers availability without selecting a new version. Only
    // the explicit switch needs the writer, which has already stopped here.
    let (stopped, queues) = writer::channels();
    drop(queues);
    let read = PgConnection::connect(&w.url).await.unwrap();
    let mut stopped = DerivationRunner::start_for_test(
        read,
        stopped,
        sinex_derivations::keyed_with(&Default::default())
            .into_iter()
            .map(Arc::from)
            .collect(),
        vec![],
        "test",
        TimeSettings::new("Europe/Warsaw", 4, 0).expect("fixture day setting"),
        crate::build_identity::current().unwrap(),
    )
    .await
    .unwrap();
    let comparison = stopped.compare("command.fusion", None, 10).await.unwrap();
    assert!(
        stopped
            .switch("command.fusion", comparison.id.unwrap(), "test")
            .await
            .is_err()
    );
    assert_eq!(w.count(stored_version).await, version - 1);
    assert_eq!(w.count(fusion_dirty).await, 0);

    // Restart also preserves the selection; a successful explicit switch
    // selects the version and schedules all keys in its writer transaction.
    let mut next = w.runner().await;
    assert_eq!(w.count(stored_version).await, version - 1);
    assert_eq!(w.count(fusion_dirty).await, 0);
    let comparison = next.compare("command.fusion", None, 10).await.unwrap();
    next.switch("command.fusion", comparison.id.unwrap(), "test")
        .await
        .unwrap();
    assert!(w.count(fusion_dirty).await > 0);
    assert_eq!(w.count(stored_version).await, version);
}

mod commands;

mod tags;

mod activity;

mod work;

mod state_closers;

mod external;

mod selected_provenance;

mod removed;

mod mail;
mod terminal;

mod tokens;

mod embedding;

mod exact;

mod stored_inputs;

mod unit_intervals;

mod document_formats;

mod refusals;

mod measure;

mod windows;

#[devkit::test]
async fn trials_count_a_restored_input_once_at_its_latest_visibility(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, vec![]).await;
    let input = zsh("a", 0, 1);
    let id = input.id;
    w.admit(vec![input]).await;
    let mut d = w.driver_with(vec![], vec![Box::new(Echo)]).await;
    d.catch_up().await.unwrap();
    w.moved(Act::Archive, vec![id]).await;
    w.moved(Act::Restore, vec![id]).await;
    let one = d.compare("test.echo", None, 1).await.unwrap();
    assert_eq!((one.keys, one.behind), (1, 1));
    w.admit(vec![zsh("b", 10, 2)]).await;
    let two = d.compare("test.echo", None, 1).await.unwrap();
    assert_eq!((two.keys, two.behind), (2, 2));
    d.catch_up().await.unwrap();
    let settled = d.compare("test.echo", None, 1).await.unwrap();
    assert_eq!((settled.keys, settled.behind, settled.same), (2, 0, 2));
}

/// Archive the input and its derived child after selection, during the trial.
#[devkit::test(multi_thread)]
async fn archiving_during_a_trial_cannot_create_an_addition(db: devkit::pg::TestDatabase) {
    struct ArchiveOnRead(Arc<World>);
    impl sinex_derivations::PerEvent for ArchiveOnRead {
        const NAME: &'static str = "test.echo";
        const VERSION: u32 = 1;
        const INPUTS: &'static [&'static str] = &["command.imported"];
        const OUTPUTS: &'static [&'static str] = &["command.fused"];

        fn derive(&self, input: Input<'_>, env: &Env) -> Result<Vec<Event>, ComputationError> {
            tokio::runtime::Handle::current()
                .block_on(self.0.moved(Act::Archive, vec![input.event.id]));
            sinex_derivations::PerEvent::derive(&Echo, input, env)
        }
    }

    let w = Arc::new(World::with_keys(db, vec![]).await);
    w.admit(vec![zsh("a", 0, 1)]).await;
    let mut d = w.driver_with(vec![], vec![Box::new(Echo)]).await;
    d.catch_up().await.unwrap();
    d.per_event[0] = Arc::new(ArchiveOnRead(w.clone()));
    let trial = d.compare("test.echo", None, 1).await.unwrap();
    assert_eq!((trial.keys, trial.same, trial.added), (1, 1, 0));
    assert!(w.live::<CommandFused>().await.is_empty());
    assert_eq!(d.compare("test.echo", None, 1).await.unwrap().keys, 0);
}

#[devkit::test]
async fn trial_pages_resume_after_the_last_pair_that_fit(db: devkit::pg::TestDatabase) {
    let w = World::with_keys(db, vec![]).await;
    w.admit(vec![zsh("a", 0, 1), zsh("b", 1, 2), zsh("c", 2, 3)])
        .await;
    let mut d = w.driver_with(vec![], vec![Box::new(Echo)]).await;
    d.catch_up().await.unwrap();
    let mut trial = Comparison::default();
    // Admit the first pair even if it is oversized, then fetch the next page.
    d.compare_per_event(0, &d.env(), &mut trial, 1)
        .await
        .unwrap();
    assert_eq!((trial.keys, trial.same, trial.behind), (3, 3, 0));
}
