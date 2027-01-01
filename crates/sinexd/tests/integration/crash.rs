//! The crash harness: kill `sinexd` at every admission, replay and tombstone
//! step, start it again, and check that nothing was lost or doubled.
//!
//! No hook in the product binary: the harness locks the statement's table,
//! or uses an insert-only test trigger when updates must pass first. Once
//! PostgreSQL shows the backend waiting there, the harness kills the process,
//! ends the backend and releases the lock. A run started afterwards must end
//! in the same state as a run that was never interrupted: the same live
//! readings, no reading twice, every event live or archived, the commit log
//! dense, every material that is not tombstoned has its bytes present.

mod admission;
mod private_history;
mod progress;

use crate::support::{self, daemon::finish, offline::Target};
use sqlx::{PgConnection, Row};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use devkit::daemon::Daemon as Process;

const HOST: &str = "crash";
/// One fault-point wait; leave 30 seconds below nextest's two-minute deadline
/// for reporting and cleanup.
const WAIT_LIMIT: Duration = Duration::from_secs(90);
/// Inputs generated once per test: a zsh history and an Atuin database.
struct Inputs {
    dir: tempfile::TempDir,
    zsh: PathBuf,
    atuin: PathBuf,
    expected_events: usize,
    zsh_records: usize,
    atuin_rows: usize,
    /// Readings per admission batch for the stage; the default when unset.
    batch_events: Option<usize>,
}

impl Inputs {
    fn zsh_bytes(&self) -> Vec<u8> {
        (0..self.zsh_records)
            .map(|i| {
                if i % 97 == 0 {
                    format!(": {}:0;printf '%s' \\\nline {i}\n", 1_600_000_000 + i)
                } else {
                    format!(": {}:0;cmd {i}\n", 1_600_000_000 + i)
                }
            })
            .collect::<String>()
            .into_bytes()
    }

    /// The binding a stage files the zsh history under.
    fn zsh_binding(&self) -> String {
        format!("terminal.zsh-history:{}@{HOST}", self.zsh.display())
    }

    // Includes two multiline records.
    fn first_transaction() -> Self {
        Self::new(128, 127)
    }

    // Two admission batches per source, so a kill can land between commits
    // or replay sequences. The stage commits 200 readings per batch, so a few
    // hundred records give the same states the default 10,000 would.
    fn multiple_batches() -> Self {
        let mut inputs = Self::new(350, 320);
        inputs.batch_events = Some(200);
        inputs
    }

    // Two zsh transactions in one replay sequence. Its receipt belongs
    // to the second transaction, so locking the receipt leaves a prefix.
    fn zsh_batches() -> Self {
        let mut inputs = Self::new(350, 127);
        inputs.batch_events = Some(200);
        inputs
    }

    // Several publisher pages (1,000 events per page).
    fn publisher_pages() -> Self {
        Self::new(1_600, 1_500)
    }

    fn new(zsh_lines: usize, atuin_rows: usize) -> Self {
        let dir = support::scenario_dir();
        let zsh = dir.path().join("zsh_history");
        let mut text = String::new();
        for i in 0..zsh_lines {
            if i % 97 == 0 {
                text.push_str(&format!(
                    ": {}:0;printf '%s' \\\nline {i}\n",
                    1_600_000_000 + i
                ));
            } else {
                text.push_str(&format!(": {}:0;cmd {i}\n", 1_600_000_000 + i));
            }
        }
        std::fs::write(&zsh, text).unwrap();
        let atuin = dir.path().join("history.db");
        let c = rusqlite::Connection::open(&atuin).unwrap();
        c.execute_batch(
            "CREATE TABLE history (id TEXT PRIMARY KEY, timestamp INTEGER, duration INTEGER, exit INTEGER, command TEXT, cwd TEXT, session TEXT, hostname TEXT, deleted_at INTEGER); BEGIN;",
        )
        .unwrap();
        {
            let mut insert = c
                .prepare("INSERT INTO history VALUES (?1, ?2, 1000, 0, ?3, '/', 's', 'h', NULL)")
                .unwrap();
            for i in 0..atuin_rows {
                insert
                    .execute(rusqlite::params![
                        format!("a{i:06}"),
                        1_600_000_000_000_000_000i64 + i as i64 * 1_000_000_000,
                        format!("atuin {i}")
                    ])
                    .unwrap();
            }
        }
        c.execute_batch("COMMIT").unwrap();
        Self {
            dir,
            zsh,
            atuin,
            expected_events: zsh_lines + atuin_rows,
            zsh_records: zsh_lines,
            atuin_rows,
            batch_events: None,
        }
    }
}

impl Target {
    /// Stage the Atuin database and the zsh history in one operation, each
    /// recognised by its declared structure.
    fn stage_inputs(&self, inputs: &Inputs) -> Command {
        let mut c = self.sinexd(&["admin", "stage", "--host", HOST]);
        if let Some(n) = inputs.batch_events {
            c.args(["--batch-events", &n.to_string()]);
        }
        c.arg(&inputs.atuin).arg(&inputs.zsh);
        c
    }

    fn replay(&self, inputs: &Inputs, extra: &[&str]) -> Command {
        let batch = inputs.batch_events.map(|n| n.to_string());
        let mut args = vec!["admin", "replay"];
        if let Some(n) = &batch {
            args.extend(["--batch-events", n.as_str()]);
        }
        args.extend_from_slice(extra);
        self.sinexd(&args)
    }

    fn stage_clipboard(&self, spool: &Path) -> Command {
        let mut c = self.sinexd(&["admin", "stage", "--host", HOST, "--parser", "clipboard"]);
        c.arg(spool);
        c
    }

    /// The daemon on a test NATS server. No token files: the API serves no
    /// level, which these tests do not use.
    fn daemon(&self, inputs: &Inputs, nats: &devkit::nats::TestNats) -> Command {
        let tokens = inputs.dir.path().join("tokens");
        std::fs::create_dir_all(&tokens).unwrap();
        let mut c = self.sinexd(&[
            "run",
            "--nats",
            nats.url(),
            "--subject-root",
            nats.prefix(),
            "--host",
            HOST,
        ]);
        let config = inputs.dir.path().join("sources.json");
        crate::support::daemon::sources(&config, &[]);
        c.arg("--tokens")
            .arg(&tokens)
            .arg("--sources")
            .arg(config)
            .arg("--socket")
            .arg(inputs.dir.path().join("sinexd.sock"));
        c
    }
}

/// What must match between an interrupted and an uninterrupted run.
#[derive(Debug, PartialEq, Eq)]
struct State {
    /// Live readings by (source, type, payload, record hash), counted.
    live: BTreeMap<String, i64>,
    events: i64,
    /// Committed cursor and carry contents, without acquisition clock and generated IDs.
    positions: Vec<(String, serde_json::Value, serde_json::Value)>,
}

async fn state(conn: &mut PgConnection) -> State {
    let rows = sqlx::query(
        r#"SELECT e.source || ' ' || e.event_type || ' ' || e.payload::text || ' ' || coalesce(e.ts_orig::text, '<unknown>') || ' ' || e.ts_quality || ' ' || e.record_state || ' ' || encode(e.record_hash, 'hex') AS k, count(*) AS n
           FROM core.events e
           WHERE e.event_type <> 'source.coverage' AND e.id IN (SELECT event_id FROM core.live_equivalence UNION ALL SELECT event_id FROM core.live_locations)
           GROUP BY 1"#,
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let live = rows
        .iter()
        .map(|r| (r.get::<String, _>("k"), r.get::<i64, _>("n")))
        .collect();
    let events = scalar(
        conn,
        "SELECT count(*) FROM core.events WHERE event_type <> 'source.coverage'",
    )
    .await;
    let positions: Vec<(String, serde_json::Value, serde_json::Value)> = sqlx::query_as(
        "SELECT regexp_replace(binding, '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<id>', 'g'), cursor, carry FROM raw.positions WHERE binding NOT LIKE 'source.observation:%' ORDER BY 1"
    ).fetch_all(&mut *conn).await.unwrap();
    let positions = positions
        .into_iter()
        .map(|(binding, cursor, carry)| (binding, stable_progress(cursor), stable_progress(carry)))
        .collect();
    State {
        live,
        events,
        positions,
    }
}

/// Acquisition instants, their reading-order base, generated material IDs and the
/// minted database generation differ across runs. The offsets, sequence, row IDs,
/// framing carry and other admitted progress must agree.
fn stable_progress(value: serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .filter(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        "looked_ns" | "last_full_pass_ns" | "last_order"
                    )
                })
                .map(|(key, value)| match key.as_str() {
                    "database_generation" if value.is_string() => {
                        (key, Value::String("<generation>".into()))
                    }
                    _ => (key, stable_progress(value)),
                })
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(stable_progress).collect()),
        Value::String(value) if uuid::Uuid::parse_str(&value).is_ok() => {
            Value::String("<id>".into())
        }
        other => other,
    }
}

fn same(actual: &State, expected: &State, what: &str) {
    assert!(
        actual.positions == expected.positions,
        "{what}: committed cursor/carry summary differs (actual digest {}, expected digest {})",
        blake3::hash(&serde_json::to_vec(&actual.positions).unwrap()),
        blake3::hash(&serde_json::to_vec(&expected.positions).unwrap())
    );
    let only = |a: &State, b: &State| -> Vec<String> {
        a.live
            .iter()
            .filter(|(k, n)| b.live.get(*k) != Some(*n))
            .take(5)
            .map(|(k, n)| format!("{n}x {}", &k[..k.len().min(160)]))
            .collect()
    };
    assert!(
        actual == expected,
        "{what}: events {} vs {} expected; live records {} vs {}; only in actual: {:#?}; only in expected: {:#?}",
        actual.events,
        expected.events,
        actual.live.len(),
        expected.live.len(),
        only(actual, expected),
        only(expected, actual),
    );
}

async fn scalar(conn: &mut PgConnection, sql: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(&mut *conn)
        .await
        .unwrap()
}

/// The invariants that hold after any run, interrupted or not.
async fn consistent(target: &Target) {
    let mut c = target.connect().await;
    let live = scalar(
        &mut c,
        "SELECT (SELECT count(*) FROM core.live_equivalence) + (SELECT count(*) FROM core.live_locations)",
    )
    .await;
    let archived = scalar(&mut c, "SELECT count(*) FROM audit.archived").await;
    let events = scalar(&mut c, "SELECT count(*) FROM core.events").await;
    assert_eq!(
        events,
        live + archived,
        "every event is live or archived, once"
    );
    let dangling = scalar(
        &mut c,
        "SELECT count(*) FROM (SELECT event_id FROM core.live_equivalence UNION ALL SELECT event_id FROM core.live_locations) l
         WHERE NOT EXISTS (SELECT 1 FROM core.events e WHERE e.id = l.event_id)
            OR EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = l.event_id)",
    )
    .await;
    assert_eq!(dangling, 0, "live readings point at live events");
    support::assert_commit_log(&mut c).await;
    let seq = scalar(
        &mut c,
        "SELECT value FROM core.counters WHERE name = 'commit_seq'",
    )
    .await;
    let max = scalar(
        &mut c,
        "SELECT coalesce(max(commit_seq), 0) FROM core.events",
    )
    .await;
    assert!(max <= seq, "no event beyond the counter");
    let invalid_progress = scalar(&mut c, "SELECT count(*) FROM raw.positions p WHERE p.committed_seq < 0 OR p.committed_seq > (SELECT value FROM core.counters WHERE name='commit_seq')").await;
    assert_eq!(invalid_progress, 0, "no cursor is beyond committed work");
    let regressed_order = scalar(&mut c, "SELECT count(*) FROM raw.positions p WHERE p.cursor ? 'last_order' AND (p.cursor->>'last_order')::bigint < (SELECT coalesce(max(e.reading_order),0) FROM raw.inputs i JOIN raw.materials m ON m.input_id=i.id JOIN core.events e ON e.material_id=m.id WHERE i.binding=p.binding)").await;
    assert_eq!(
        regressed_order, 0,
        "acquisition-based reading order never precedes the rows its cursor covers"
    );
    let names: Vec<String> =
        sqlx::query_scalar("SELECT blob FROM raw.material_state WHERE status <> 'tombstoned'")
            .fetch_all(&mut c)
            .await
            .unwrap();
    let blobs = sinex_store::Blobs::open(&target.store).unwrap();
    blobs.load(&mut c).await.unwrap();
    for name in names {
        assert_eq!(
            blobs
                .verify(&blobs.locate(&mut c, &name).await.unwrap())
                .unwrap(),
            sinex_store::blobs::Verified::Intact,
            "material {name} has readable stored bytes"
        );
        let bytes = blobs
            .read(&blobs.locate(&mut c, &name).await.unwrap())
            .unwrap();
        assert_eq!(format!("blake3:{}", blake3::hash(&bytes).to_hex()), name);
    }
}

/// Start `command`, block it at the lock `lock` takes (after `ready` holds),
/// kill it there, and release the lock. Panics if the process never reached
/// the lock.
async fn kill_at(target: &Target, command: &mut Command, ready: Option<&str>, lock: &str) {
    let mut harness = target.connect().await;
    let mut child: Option<Process> = None;
    if let Some(ready) = ready {
        child = Some(Process::spawn(command).unwrap());
        let deadline = Instant::now() + WAIT_LIMIT;
        loop {
            let ok: bool = sqlx::query_scalar(ready)
                .fetch_one(&mut harness)
                .await
                .unwrap();
            if ok {
                break;
            }
            assert!(Instant::now() < deadline, "{ready} never held");
            assert!(
                child.as_mut().unwrap().try_wait().unwrap().is_none(),
                "sinexd finished before {ready}"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    let pause_extents = lock.contains("core.blob_extents");
    if pause_extents {
        // Catalog transitions also update extent markers. Pause only the
        // descriptor INSERT, after its segment bytes have been synced.
        sqlx::raw_sql(
            "CREATE FUNCTION core.pause_extent_insert() RETURNS trigger LANGUAGE plpgsql AS $$
               BEGIN
                 PERFORM pg_advisory_xact_lock(hashtextextended('sinex.test.extent_insert',0));
                 RETURN NULL;
               END $$;
             CREATE TRIGGER pause_extent_insert BEFORE INSERT ON core.blob_extents
               FOR EACH STATEMENT EXECUTE FUNCTION core.pause_extent_insert();",
        )
        .execute(&mut harness)
        .await
        .unwrap();
    }
    sqlx::query("BEGIN").execute(&mut harness).await.unwrap();
    let held_lock = if pause_extents {
        "SELECT pg_advisory_xact_lock(hashtextextended('sinex.test.extent_insert',0))"
    } else {
        lock
    };
    sqlx::query(held_lock).execute(&mut harness).await.unwrap();
    let mut child = child.unwrap_or_else(|| Process::spawn(command).unwrap());
    let me: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut harness)
        .await
        .unwrap();
    // PostgreSQL keeps one activity snapshot per transaction, so the lock
    // holder cannot watch for the blocked backend; a second connection can.
    let mut watch = target.connect().await;
    let deadline = Instant::now() + WAIT_LIMIT;
    let (blocked, blocked_query): (i32, String) = loop {
        let waiting: Option<(i32, String)> = sqlx::query_as(
            "SELECT pid, query FROM pg_stat_activity WHERE datname = current_database() AND pid <> $1 AND wait_event_type = 'Lock' LIMIT 1",
        )
        .bind(me)
        .fetch_optional(&mut watch)
        .await
        .unwrap();
        if let Some(pid) = waiting {
            break pid;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("sinexd ended ({status}) before blocking on: {lock}");
        }
        assert!(Instant::now() < deadline, "sinexd never blocked on: {lock}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    };
    child.kill().unwrap();
    child.wait().unwrap();
    if pause_extents {
        assert!(
            blocked_query.starts_with("INSERT INTO core.blob_extents"),
            "extent pause blocked another operation: {blocked_query}"
        );
    }
    if lock.contains("core.blob_segments") {
        assert!(
            blocked_query.starts_with("INSERT INTO core.blob_segments"),
            "segment lock blocked another operation: {blocked_query}"
        );
    }
    // The backend is still queued on the lock; end it so its transaction can
    // never commit, then let go.
    let _: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(blocked)
        .fetch_one(&mut harness)
        .await
        .unwrap();
    sqlx::query("ROLLBACK").execute(&mut harness).await.unwrap();
    // Termination sends a signal; rollback and session-lock release finish
    // asynchronously. Recovery starts after that backend has exited.
    let deadline = Instant::now() + WAIT_LIMIT;
    loop {
        let present: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1)")
                .bind(blocked)
                .fetch_one(&mut watch)
                .await
                .unwrap();
        if !present {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "terminated backend {blocked} did not exit"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    loop {
        let released: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(sinex_schema::WRITER_LOCK)
            .fetch_one(&mut watch)
            .await
            .unwrap();
        if released {
            sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(sinex_schema::WRITER_LOCK)
                .execute(&mut watch)
                .await
                .unwrap();
            break;
        }
        assert!(
            Instant::now() < deadline,
            "killed writer did not release its session lock"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    if pause_extents {
        sqlx::raw_sql(
            "DROP TRIGGER pause_extent_insert ON core.blob_extents;
             DROP FUNCTION core.pause_extent_insert();",
        )
        .execute(&mut harness)
        .await
        .unwrap();
    }
}

/// Block writes to `table` (reads pass), so the kill lands on the write.
fn lock(table: &str) -> String {
    format!("LOCK TABLE {table} IN SHARE MODE")
}

/// Kill the stage at a step, run it again to the end, and compare with a
/// run that was never interrupted.
async fn verified_stage_state(target: &Target, inputs: &Inputs) -> State {
    // The generic extractor below is also used by unrelated clipboard and
    // lifecycle rules. Its old normalized positions are replaced only AFTER
    // both built-in source cursors have passed the independent custody check.
    let positions = progress::positions(target, inputs).await;
    let mut state = state(&mut target.connect().await).await;
    state.positions = positions;
    state
}

async fn material_ids(target: &Target, bindings: Option<&[String]>) -> Vec<uuid::Uuid> {
    sqlx::query_scalar(
        "SELECT m.id FROM raw.materials m LEFT JOIN raw.inputs i ON i.id=m.input_id WHERE $1::text[] IS NULL OR i.binding=ANY($1) ORDER BY m.id",
    )
    .bind(bindings)
    .fetch_all(&mut target.connect().await)
    .await
    .unwrap()
}

/// An unchanged look still records coverage. Every extra material must be
/// that binding's zero-event observation, and earlier material IDs stay.
async fn checked_unchanged_coverage(target: &Target, bindings: &[String], before: &[uuid::Uuid]) {
    let after = material_ids(target, None).await;
    assert!(before.iter().all(|id| after.binary_search(id).is_ok()));
    let added: Vec<_> = after
        .into_iter()
        .filter(|id| before.binary_search(id).is_err())
        .collect();
    assert_eq!(
        added.len(),
        bindings.len(),
        "one coverage material per look"
    );
    let mut observed = std::collections::BTreeSet::new();
    let mut conn = target.connect().await;
    for material in added {
        let (binding, kind, parser, manifest): (String, String, String, serde_json::Value) =
            sqlx::query_as("SELECT i.binding,i.kind,m.parser,m.manifest FROM raw.materials m JOIN raw.inputs i ON i.id=m.input_id WHERE m.id=$1")
                .bind(material).fetch_one(&mut conn).await.unwrap();
        let observed_binding = binding.strip_prefix("source.observation:").unwrap();
        assert!(bindings.iter().any(|expected| expected == observed_binding));
        assert!(
            observed.insert(observed_binding.to_owned()),
            "one observation per binding"
        );
        assert_eq!(kind, "source-observation");
        assert_eq!(parser, "source-observation");
        assert_eq!(
            manifest["media_type"],
            "application/x-sinex-source-observation"
        );
        let events: Vec<(String, String, serde_json::Value)> = sqlx::query_as(
            "SELECT source,event_type,payload FROM core.events WHERE material_id=$1",
        )
        .bind(material)
        .fetch_all(&mut conn)
        .await
        .unwrap();
        assert_eq!(events.len(), 1, "coverage material has one reading");
        let (source, kind, payload) = &events[0];
        assert_eq!(source, "source.observation");
        assert_eq!(kind, "source.coverage");
        assert_eq!(payload["binding"], observed_binding);
        assert_eq!(payload["host"], HOST);
        assert_eq!(
            payload["observed_source"],
            observed_binding.split_once(':').unwrap().0
        );
        assert_eq!(payload["events"], 0);
        assert_eq!(payload["failures"], 0);
    }
}

async fn stage_survives(inputs: Inputs, ready: Option<&str>, lock_sql: &str) {
    let reference = Target::new(inputs.dir.path());
    finish(&mut reference.stage_inputs(&inputs));
    let verify = ready.is_some();
    let expected = if verify {
        consistent(&reference).await;
        verified_stage_state(&reference, &inputs).await
    } else {
        state(&mut reference.connect().await).await
    };
    assert_eq!(expected.events as usize, inputs.expected_events);

    let target = Target::new(inputs.dir.path());
    kill_at(&target, &mut target.stage_inputs(&inputs), ready, lock_sql).await;
    consistent(&target).await;
    finish(&mut target.stage_inputs(&inputs));
    consistent(&target).await;
    let actual = if verify {
        verified_stage_state(&target, &inputs).await
    } else {
        state(&mut target.connect().await).await
    };
    same(&actual, &expected, "after the restart");
    if verify {
        let bindings = [
            inputs.zsh_binding(),
            format!("terminal.atuin-history:{}@{HOST}", inputs.atuin.display()),
        ];
        for (store, before) in [(&reference, &expected), (&target, &actual)] {
            let binding_materials = material_ids(store, Some(&bindings)).await;
            let all_materials = material_ids(store, None).await;
            finish(&mut store.stage_inputs(&inputs));
            consistent(store).await;
            same(
                &verified_stage_state(store, &inputs).await,
                before,
                "an unchanged path staged again",
            );
            assert_eq!(
                material_ids(store, Some(&bindings)).await,
                binding_materials,
                "unchanged inputs keep every material identity"
            );
            checked_unchanged_coverage(store, &bindings, &all_materials).await;
        }
        // Both stores replay their own captured bytes and explicit previous-part
        // boundaries. No cursor coordinate is borrowed from the other store.
        let scope = ["--kind", "command.imported", "--kind", "command.executed"];
        finish(&mut reference.replay(&inputs, &scope));
        finish(&mut target.replay(&inputs, &scope));
        consistent(&reference).await;
        consistent(&target).await;
        let replayed_reference = verified_stage_state(&reference, &inputs).await;
        let replayed_target = verified_stage_state(&target, &inputs).await;
        for (label, replayed, before) in [
            ("reference", &replayed_reference, &expected),
            ("restarted", &replayed_target, &actual),
        ] {
            assert!(
                replayed.positions == before.positions,
                "{label}: replay preserves checked position/carry (before {}, after {})",
                blake3::hash(&serde_json::to_vec(&before.positions).unwrap()),
                blake3::hash(&serde_json::to_vec(&replayed.positions).unwrap()),
            );
            assert!(
                replayed.live == before.live,
                "{label}: replay changed live readings (before {}, after {})",
                blake3::hash(&serde_json::to_vec(&before.live).unwrap()),
                blake3::hash(&serde_json::to_vec(&replayed.live).unwrap()),
            );
            assert_eq!(
                replayed.events - before.events,
                inputs.expected_events as i64,
                "{label}: replay adds one historical reading per captured record",
            );
        }
        same(
            &replayed_target,
            &replayed_reference,
            "replay after restart",
        );
    }
}

macro_rules! stage_steps {
    ($inputs:expr; $($name:ident: $ready:expr, $lock:expr;)*) => {$(
        #[devkit::test]
        async fn $name() {
            stage_survives($inputs, $ready, &$lock).await;
        }
    )*};
}

// One test per state a kill inside the first stage can leave. Every
// statement of an admission transaction leaves the same state (nothing of the
// transaction committed, no bytes past the committed segment end), so one kill
// stands for them all; the run registration before it and the synced bytes
// at its commit leave different states.
stage_steps! { Inputs::first_transaction();
    stage_killed_allocating_commit_seq: None, lock("core.counters");
    stage_killed_registering_the_material: None, lock("raw.inputs");
    stage_killed_recording_synced_extents: None, lock("core.blob_extents");
}

stage_steps! { Inputs::multiple_batches();
    // A restart after a committed batch must read the rest of the material
    // again: its bytes are stored, its readings are not.
    stage_killed_between_zsh_batches:
        Some("SELECT EXISTS (SELECT 1 FROM raw.positions WHERE binding LIKE 'terminal.zsh-history:%@crash')"),
        "SELECT 1 FROM raw.positions WHERE binding LIKE 'terminal.zsh-history:%@crash' FOR UPDATE";
    stage_killed_between_atuin_batches:
        Some("SELECT EXISTS (SELECT 1 FROM raw.positions WHERE binding LIKE 'terminal.atuin-history:%@crash')"),
        "SELECT 1 FROM raw.positions WHERE binding LIKE 'terminal.atuin-history:%@crash' FOR UPDATE";
}

#[devkit::test]
async fn an_unparsed_stage_resumes_with_its_committed_material() {
    let inputs = Inputs::first_transaction();
    let target = Target::new(inputs.dir.path());
    let path = inputs.dir.path().join("unknown.bin");
    let bytes = b"synthetic bytes no parser declares";
    std::fs::write(&path, bytes).unwrap();

    let mut conn = target.connect().await;
    // Stop at the first inventory update following a committed material.
    // An update in the material's own transaction must finish before the kill.
    sqlx::raw_sql(
        "CREATE FUNCTION core.pause_after_unparsed_material() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF EXISTS (SELECT 1 FROM raw.materials WHERE parser IS NULL
                        AND xmin <> pg_current_xact_id()::text::xid) THEN
               PERFORM pg_advisory_xact_lock(hashtextextended('sinex.test.unparsed_material',0));
             END IF;
             RETURN NEW;
           END $$;
         CREATE TRIGGER pause_after_unparsed_material BEFORE UPDATE ON core.operations
         FOR EACH ROW WHEN (NEW.kind = 'stage')
         EXECUTE FUNCTION core.pause_after_unparsed_material();",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let stage = || {
        let mut command = target.sinexd(&["admin", "stage", "--host", HOST]);
        command.arg(&path);
        command
    };
    kill_at(
        &target,
        &mut stage(),
        None,
        "SELECT pg_advisory_xact_lock(hashtextextended('sinex.test.unparsed_material',0))",
    )
    .await;

    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM raw.materials").await,
        1
    );
    let (material, blob): (uuid::Uuid, String) =
        sqlx::query_as("SELECT id, blob FROM raw.materials")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let operation: uuid::Uuid = sqlx::query_scalar(
        "SELECT id FROM core.operations WHERE kind = 'stage' AND result IS NULL",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let interrupted = sinex_store::stages::show(&mut conn, operation.into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        interrupted.inventory.inventory.files[0].material,
        Some(material.into())
    );

    // The writer and store are reopened by the resume command.
    finish(&mut target.lifecycle("resume", &[&operation.to_string()]));
    let resumed = sinex_store::stages::show(&mut conn, operation.into())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        resumed.result,
        Some(sinex_model::lifecycle::OperationResult::Ok)
    );
    assert_eq!(
        resumed.inventory.inventory.files[0].material,
        Some(material.into())
    );
    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM raw.materials").await,
        1
    );

    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM core.blob_extents").await,
        1,
    );
    finish(&mut stage());
    let other: (uuid::Uuid, String) =
        sqlx::query_as("SELECT id, blob FROM raw.materials WHERE id <> $1")
            .bind(material)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(other.1, blob, "a separate stage shares the stored bytes");
    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM raw.materials").await,
        2
    );
    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM core.blob_extents").await,
        1
    );
    std::fs::remove_file(&path).unwrap();
    assert!(!path.exists());
    let blobs = sinex_store::Blobs::open(&target.store).unwrap();
    blobs.load(&mut conn).await.unwrap();
    assert_eq!(
        blobs
            .read(&blobs.locate(&mut conn, &blob).await.unwrap())
            .unwrap(),
        bytes
    );
}

/// Keep IDs separate so a retry can prove exactly which live readings it
/// replaced. The expected record boundaries and hashes come from the input.
async fn zsh_readings(
    conn: &mut PgConnection,
    inputs: &Inputs,
) -> (uuid::Uuid, Vec<uuid::Uuid>, Vec<serde_json::Value>) {
    let rows = sqlx::query(
        "SELECT e.id, e.material_id, e.record_offset, e.record_hash,
                jsonb_build_array(e.source, e.source_version, e.source_fingerprint, e.producer_host,
                    e.event_type, e.kind_version, e.class, e.equivalence_key, e.reading_order,
                    e.ts_orig, e.ts_quality, e.record_state, e.output_index, e.payload) AS reading
         FROM core.events e JOIN core.live_equivalence l ON l.event_id=e.id
         WHERE e.source='terminal.zsh-history' AND e.event_type='command.imported' ORDER BY e.record_offset"
    ).fetch_all(conn).await.unwrap();
    let bytes = inputs.zsh_bytes();
    let frames = progress::frames(&bytes, true);
    assert_eq!(rows.len(), frames.len());
    let root = rows[0].get::<uuid::Uuid, _>("material_id");
    let mut ids = Vec::new();
    let mut readings = Vec::new();
    for (row, (start, end)) in rows.into_iter().zip(frames) {
        assert_eq!(row.get::<uuid::Uuid, _>("material_id"), root);
        assert_eq!(row.get::<i64, _>("record_offset"), start as i64);
        assert_eq!(
            row.get::<Vec<u8>, _>("record_hash"),
            blake3::hash(&bytes[start..end]).as_bytes().as_slice()
        );
        ids.push(row.get("id"));
        readings.push(row.get("reading"));
    }
    (root, ids, readings)
}

/// Kill a replay at a step; then run it again and compare with an
/// uninterrupted replay: the same live readings, every event once.
async fn replay_survives(lock_sql: &str) {
    let started = Instant::now();
    let note = |phase| eprintln!("replay {phase} after {:?}", started.elapsed());
    let inputs = Inputs::zsh_batches();
    note("inputs ready");
    let expected = {
        let reference = Target::new(inputs.dir.path());
        finish(&mut reference.stage_inputs(&inputs));
        note("reference stage complete");
        finish(&mut reference.replay(&inputs, &["--binding", &inputs.zsh_binding()]));
        note("reference replay complete");
        state(&mut reference.connect().await).await
    };

    let target = Target::new(inputs.dir.path());
    finish(&mut target.stage_inputs(&inputs));
    note("target stage complete");
    let before = state(&mut target.connect().await).await;
    assert_eq!(before.live, expected.live, "replay changes no content");
    let staged = if lock_sql == lock("core.replayed_sequences") {
        Some(zsh_readings(&mut target.connect().await, &inputs).await)
    } else {
        None
    };
    kill_at(
        &target,
        &mut target.replay(&inputs, &["--binding", &inputs.zsh_binding()]),
        None,
        lock_sql,
    )
    .await;
    note("target operation finished");
    consistent(&target).await;
    if let Some((root, original, staged)) = staged {
        let mut c = target.connect().await;
        let interrupted = state(&mut c).await;
        assert_eq!(interrupted.live, before.live);
        assert_eq!(interrupted.events, before.events + 200);
        let (operation, progress): (uuid::Uuid, serde_json::Value) = sqlx::query_as(
            "SELECT id, progress FROM core.operations WHERE kind='replay' AND progress <> '{}'::jsonb",
        ).fetch_one(&mut c).await.unwrap();
        let cut = inputs.batch_events.unwrap();
        let offset = progress::frames(&inputs.zsh_bytes(), true)[cut].0;
        assert_eq!(
            progress,
            serde_json::json!({(root.to_string()): {"material":root, "record_offset":offset}})
        );
        let (part, partial, readings) = zsh_readings(&mut c, &inputs).await;
        assert_eq!((part, &readings), (root, &staged));
        assert!(
            partial[..cut]
                .iter()
                .zip(&original)
                .all(|(new, old)| new != old)
        );
        assert_eq!(partial[cut..], original[cut..]);
        assert_eq!(
            scalar(&mut c, "SELECT count(*) FROM core.replayed_sequences").await,
            0
        );
        let out = finish(&mut target.lifecycle("resume", &[&operation.to_string()]));
        assert!(out.contains("admitted 150"), "{out}");
        let (part, resumed, readings) = zsh_readings(&mut c, &inputs).await;
        assert_eq!((part, &readings), (root, &staged));
        assert_eq!(resumed[..cut], partial[..cut]);
        assert!(
            resumed[cut..]
                .iter()
                .zip(&original[cut..])
                .all(|(new, old)| new != old)
        );
        let receipts: Vec<(uuid::Uuid, uuid::Uuid, serde_json::Value)> = sqlx::query_as(
            "SELECT o.id, s.first_part, o.progress FROM core.replayed_sequences s JOIN core.operations o ON o.id=s.operation_id"
        ).fetch_all(&mut c).await.unwrap();
        assert_eq!(receipts, [(operation, root, serde_json::json!({}))]);
    } else {
        assert_eq!(
            state(&mut target.connect().await).await,
            before,
            "a kill before the first checkpoint changed the store"
        );
        finish(&mut target.replay(&inputs, &["--binding", &inputs.zsh_binding()]));
    }
    note("retried replay complete");
    note("target operation finished");
    consistent(&target).await;
    assert_eq!(state(&mut target.connect().await).await, expected);
    assert_eq!(
        support::marker_count(&mut target.connect().await).await,
        2,
        "the retried replay archives each of the two record ranges once"
    );
}

macro_rules! replay_steps {
    ($($name:ident: $lock:expr;)*) => {$(
        #[devkit::test]
        async fn $name() {
            replay_survives(&$lock).await;
        }
    )*};
}

replay_steps! {
    replay_killed_recording_the_operation: lock("core.operations");
    replay_killed_archiving_what_it_rereads: lock("audit.archive_changes");
    replay_killed_admitting_new_readings: lock("core.events");
    replay_killed_journaling_the_chain: lock("core.replayed_sequences");
}

/// A replay of two sequences killed after the first committed resumes with the
/// second only.
#[devkit::test]
async fn an_interrupted_replay_resumes_where_it_stopped() {
    let inputs = Inputs::first_transaction();
    let target = Target::new(inputs.dir.path());
    finish(&mut target.stage_inputs(&inputs));
    // Two sequences: the zsh history and the Atuin rows.
    let scope = ["--kind", "command.imported", "--kind", "command.executed"];
    let before = state(&mut target.connect().await).await;
    // Block the second receipt before it commits. There is no interval
    // between observing the first commit and taking the lock to race.
    sqlx::raw_sql(
        "CREATE FUNCTION core.pause_second_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF EXISTS (SELECT FROM core.replayed_sequences) THEN
               PERFORM pg_advisory_xact_lock(hashtextextended('sinex.test.second_receipt',0));
             END IF;
             RETURN NEW;
           END $$;
         CREATE TRIGGER pause_second_receipt BEFORE INSERT ON core.replayed_sequences
           FOR EACH ROW EXECUTE FUNCTION core.pause_second_receipt();",
    )
    .execute(&mut target.connect().await)
    .await
    .unwrap();
    kill_at(
        &target,
        &mut target.replay(&inputs, &scope),
        None,
        "SELECT pg_advisory_xact_lock(hashtextextended('sinex.test.second_receipt',0))",
    )
    .await;
    sqlx::raw_sql(
        "DROP TRIGGER pause_second_receipt ON core.replayed_sequences;
         DROP FUNCTION core.pause_second_receipt()",
    )
    .execute(&mut target.connect().await)
    .await
    .unwrap();
    consistent(&target).await;
    assert_eq!(support::marker_count(&mut target.connect().await).await, 1);
    let mut c = target.connect().await;
    let operation: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM core.operations WHERE kind = 'replay'")
            .fetch_one(&mut c)
            .await
            .unwrap();
    let out = finish(&mut target.lifecycle("resume", &[&operation.to_string()]));
    assert!(out.contains("sequences 1 (skipped as done: 1)"), "{out}");
    consistent(&target).await;
    assert_eq!(support::marker_count(&mut c).await, 2);
    let after = state(&mut target.connect().await).await;
    assert_eq!(after.live, before.live);
    assert_eq!(
        scalar(&mut c, "SELECT count(*) FROM core.replayed_sequences").await,
        2
    );
}

/// A clipboard spool of two segments: `copy 42` alone in the first, `copies`
/// other copies in the second. Each segment is read as its own material.
fn clipboard_spool(dir: &Path, copies: usize) -> PathBuf {
    use sinex_source_core::drivers::live_stream;
    use sinex_sources::sources::clipboard;
    let spool = dir.join("clipboard");
    std::fs::create_dir_all(&spool).unwrap();
    let copy = |writer: &mut live_stream::SpoolWriter, i: usize| {
        let line = clipboard::frame(
            "clipboard",
            &["text/plain".into()],
            format!("copy {i}").as_bytes(),
        );
        let received = sinex_model::Timestamp::from_unix_secs(1_600_000_000 + i as i64).unwrap();
        writer.append(received, &line).unwrap();
    };
    let mut first =
        live_stream::SpoolWriter::open(sinex_model::Timestamp::now, &spool, Default::default())
            .unwrap();
    copy(&mut first, 42);
    first.sync().unwrap();
    drop(first);
    let mut rest =
        live_stream::SpoolWriter::open(sinex_model::Timestamp::now, &spool, Default::default())
            .unwrap();
    for i in (0..copies).filter(|i| *i != 42) {
        copy(&mut rest, i);
    }
    rest.sync().unwrap();
    spool
}

/// The stored bytes of the clipboard material `nth` in part order.
async fn clipboard_bytes(target: &Target, c: &mut PgConnection, nth: i64) -> Vec<u8> {
    let blob: String = sqlx::query_scalar("SELECT blob FROM raw.materials m JOIN raw.inputs i ON i.id = m.input_id WHERE i.binding LIKE 'desktop.clipboard:%' ORDER BY m.part_index OFFSET $1 LIMIT 1")
        .bind(nth)
        .fetch_one(&mut *c)
        .await
        .unwrap();
    let blobs = sinex_store::Blobs::open(&target.store).unwrap();
    blobs.load(c).await.unwrap();
    blobs.read(&blobs.locate(c, &blob).await.unwrap()).unwrap()
}

/// Kill the tombstone of an archived material at a step. Each batch is one
/// transaction, so the kill leaves all of a batch or none of it; resuming the
/// operation, or starting it again when its first batch did not commit,
/// tombstones the record and its material once and removes their bytes. The
/// other material is untouched.
async fn tombstone_survives(lock_sql: &str) {
    let inputs = Inputs::first_transaction();
    let target = Target::new(inputs.dir.path());
    let spool = clipboard_spool(inputs.dir.path(), 64);
    finish(&mut target.stage_clipboard(&spool));
    let mut c = target.connect().await;
    let (event, material, blob): (uuid::Uuid, uuid::Uuid, String) = sqlx::query_as(
        "SELECT e.id, e.material_id, m.blob FROM core.events e
         JOIN raw.materials m ON m.id = e.material_id WHERE e.payload->>'text' = 'copy 42'",
    )
    .fetch_one(&mut c)
    .await
    .unwrap();
    let material = material.to_string();
    finish(&mut target.typed_lifecycle(
        &format!("materials where id = {material}"),
        "archive",
        false,
    ));
    let before = state(&mut c).await;
    let neighbours = clipboard_bytes(&target, &mut c, 1).await;
    kill_at(
        &target,
        &mut target.lifecycle("tombstone", &["--material", &material]),
        None,
        lock_sql,
    )
    .await;
    consistent(&target).await;
    let skeletons = scalar(&mut c, "SELECT count(*) FROM core.event_tombstones").await;
    let killed = state(&mut c).await;
    let recorded: Option<uuid::Uuid> =
        sqlx::query_scalar("SELECT id FROM core.operations WHERE kind = 'tombstone'")
            .fetch_optional(&mut c)
            .await
            .unwrap();
    match recorded {
        None => {
            assert_eq!(skeletons, 0);
            assert_eq!(
                killed, before,
                "a tombstone killed in its first batch changed nothing"
            );
            finish(&mut target.lifecycle("tombstone", &["--material", &material]));
        }
        Some(operation) => {
            assert_eq!(
                (skeletons, killed.events),
                (1, before.events - 1),
                "the first batch committed whole"
            );
            finish(&mut target.lifecycle("resume", &[&operation.to_string()]));
        }
    }
    consistent(&target).await;
    let after = state(&mut c).await;
    assert_eq!(after.events, before.events - 1);
    let skeleton: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.event_tombstones WHERE event_id = $1")
            .bind(event)
            .fetch_one(&mut c)
            .await
            .unwrap();
    assert_eq!(skeleton, 1, "the record keeps one skeleton");
    let operations: Vec<Option<String>> =
        sqlx::query_scalar("SELECT result FROM core.operations WHERE kind = 'tombstone'")
            .fetch_all(&mut c)
            .await
            .unwrap();
    assert_eq!(
        operations,
        [Some("ok".to_owned())],
        "one tombstone, ended ok"
    );
    let status: String =
        sqlx::query_scalar("SELECT status FROM raw.material_state WHERE id = $1::uuid")
            .bind(&material)
            .fetch_one(&mut c)
            .await
            .unwrap();
    assert_eq!(status, "tombstoned");
    let bytes: String = sqlx::query_scalar("SELECT status FROM core.blobs WHERE hash = $1")
        .bind(&blob)
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(bytes, "removed", "the record's material bytes are gone");
    assert_eq!(
        clipboard_bytes(&target, &mut c, 1).await,
        neighbours,
        "the other material is untouched"
    );
}

macro_rules! tombstone_steps {
    ($($name:ident: $lock:expr;)*) => {$(
        #[devkit::test]
        async fn $name() {
            tombstone_survives(&$lock).await;
        }
    )*};
}

// The first four block the batch that tombstones the readings; the last
// blocks the batch that tombstones the material, after the first committed.
tombstone_steps! {
    tombstone_killed_taking_its_position: lock("core.counters");
    tombstone_killed_writing_skeletons: lock("core.event_tombstones");
    tombstone_killed_deleting_events: lock("core.events");
    tombstone_killed_recording_the_operation: lock("core.operations");
    tombstone_killed_tombstoning_the_material: lock("raw.material_changes");
}

/// Kill the daemon while it publishes to the confirmed stream; start it again
/// and let it catch up. Every committed event is on the stream exactly once:
/// a page published before the crash but not yet recorded is published again,
/// and the stream drops the copies by message ID.
async fn publisher_survives(between_pages: bool) {
    let inputs = Inputs::publisher_pages();
    let target = Target::new(inputs.dir.path());
    let nats = devkit::nats::test_nats().expect("run through `xtask test`");
    let subjects = sinex_protocol::Subjects::new(nats.prefix());
    let mut start_conn = target.connect().await;
    let stream_start = sinex_store::commit_log::StreamStart::establish(&mut start_conn)
        .await
        .unwrap();
    assert_eq!(stream_start.position, 0);
    let js = async_nats::jetstream::new(async_nats::connect(nats.url()).await.unwrap());
    // The fixture owns a fresh NATS stream before acquiring either fault
    // lock, so both fault locks name the stream instance the daemon will use.
    let mut config = async_nats::jetstream::stream::Config {
        name: subjects.confirmed_stream(),
        subjects: vec![subjects.confirmed_all()],
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    };
    config
        .metadata
        .insert("sinex_confirmed_contract".into(), "6".into());
    config.metadata.insert(
        "sinex_stream_start".into(),
        serde_json::to_string(&stream_start).unwrap(),
    );
    let stream = js.create_stream(config).await.unwrap();
    finish(&mut target.stage_inputs(&inputs));
    let consumer = format!(
        "publisher/{}/{}",
        stream.cached_info().config.name,
        stream.cached_info().created.unix_timestamp_nanos()
    );
    let consumer = consumer.replace('\'', "''");
    let ready = between_pages.then(|| {
        format!("SELECT EXISTS (SELECT 1 FROM core.consumer_positions WHERE consumer='{consumer}')")
    });
    let lock_sql = if between_pages {
        format!("SELECT 1 FROM core.consumer_positions WHERE consumer='{consumer}' FOR UPDATE")
    } else {
        // Other commit readers save positions in the same table; pause only
        // the publisher's first save, after its page is on the stream.
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION core.pause_publisher_position() RETURNS trigger LANGUAGE plpgsql AS $$
               BEGIN
                 PERFORM pg_advisory_xact_lock(hashtextextended('sinex.test.publisher_position',0));
                 RETURN NEW;
               END $$;
             CREATE TRIGGER pause_publisher_position BEFORE INSERT ON core.consumer_positions
               FOR EACH ROW WHEN (NEW.consumer = '{consumer}')
               EXECUTE FUNCTION core.pause_publisher_position();"
        ))
        .execute(&mut start_conn)
        .await
        .unwrap();
        "SELECT pg_advisory_xact_lock(hashtextextended('sinex.test.publisher_position',0))".into()
    };
    let behind_sql = format!(
        "SELECT (SELECT value FROM core.counters WHERE name='commit_seq') - coalesce((SELECT commit_seq FROM core.consumer_positions WHERE consumer='{consumer}'), 0)"
    );
    let run = || target.daemon(&inputs, &nats);
    kill_at(&target, &mut run(), ready.as_deref(), &lock_sql).await;
    if !between_pages {
        sqlx::raw_sql(
            "DROP TRIGGER pause_publisher_position ON core.consumer_positions;
             DROP FUNCTION core.pause_publisher_position();",
        )
        .execute(&mut start_conn)
        .await
        .unwrap();
    }

    let mut daemon = Process::spawn(&mut run()).unwrap();
    let mut c = target.connect().await;
    let deadline = Instant::now() + WAIT_LIMIT;
    loop {
        // Caught up, and still caught up a moment later: the daemon's
        // derivations commit events of their own while it runs.
        let behind = scalar(&mut c, &behind_sql).await;
        if behind == 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if scalar(&mut c, &behind_sql).await == 0 {
                break;
            }
        }
        if let Some(status) = daemon.try_wait().unwrap() {
            let output = daemon.wait_with_output().unwrap();
            panic!(
                "the daemon stopped ({status}):\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
        assert!(
            Instant::now() < deadline,
            "the publisher never caught up ({behind} behind)"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Derivations can commit between this read and the kill; only events the
    // publisher had recorded as published by now must be on the stream.
    let published_through = scalar(
        &mut c,
        &format!("SELECT commit_seq FROM core.consumer_positions WHERE consumer='{consumer}'"),
    )
    .await;
    daemon.kill().unwrap();
    daemon.wait().unwrap();
    consistent(&target).await;

    let committed = scalar(
        &mut c,
        &format!("SELECT count(*) FROM core.events WHERE commit_seq <= {published_through}"),
    )
    .await;
    let expected: std::collections::BTreeMap<sinex_model::EventId, i64> =
        sqlx::query_as::<_, (uuid::Uuid, i64)>("SELECT id,commit_seq FROM core.events")
            .fetch_all(&mut c)
            .await
            .unwrap()
            .into_iter()
            .map(|(id, seq)| (sinex_model::EventId(id), seq))
            .collect();
    let js = async_nats::jetstream::new(async_nats::connect(nats.url()).await.unwrap());
    let mut stream = js
        .get_stream(sinex_protocol::Subjects::new(nats.prefix()).confirmed_stream())
        .await
        .unwrap();
    let total = stream.info().await.unwrap().state.messages as usize;
    let consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            ack_policy: async_nats::jetstream::consumer::AckPolicy::None,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut seen = std::collections::BTreeSet::new();
    let mut published = 0_i64;
    let mut read = 0;
    // A fetch returns at most a server-set batch; fetch until all are read.
    while read < total {
        let mut messages = consumer
            .fetch()
            .max_messages(1000)
            .messages()
            .await
            .unwrap();
        let before = read;
        while let Some(m) = futures::StreamExt::next(&mut messages).await {
            let m = m.unwrap();
            read += 1;
            let message: sinex_protocol::Confirmed = serde_json::from_slice(&m.payload).unwrap();
            let event = match message {
                sinex_protocol::Confirmed::Event(event) => Some((event.event, event.commit_seq)),
                _ => None,
            };
            if let Some((event, commit_seq)) = event {
                assert_eq!(
                    expected.get(&event),
                    Some(&commit_seq),
                    "the message names its committed event and position"
                );
                assert!(seen.insert(event), "event {event} is on the stream twice");
                if commit_seq <= published_through {
                    published += 1;
                }
            }
        }
        assert!(
            read > before,
            "the stream stopped short at {read} of {total}"
        );
    }
    assert_eq!(
        published, committed,
        "every event committed through the publisher's recorded position is on the stream once"
    );
}

/// The first page is on the stream; saving its position is blocked.
#[devkit::test]
async fn publisher_killed_recording_a_published_page() {
    publisher_survives(false).await;
}

/// A later page is on the stream; saving its position is blocked.
#[devkit::test]
async fn publisher_killed_between_pages() {
    publisher_survives(true).await;
}

/// Kill after the segment group is synced and before its database boundary
/// commits. Startup truncates the uncommitted tail; retry re-admits it.
#[devkit::test]
async fn synced_uncommitted_segment_tail_is_truncated_on_restart() {
    let inputs = Inputs::first_transaction();
    let expected = {
        let reference = Target::new(inputs.dir.path());
        finish(&mut reference.stage_inputs(&inputs));
        state(&mut reference.connect().await).await
    };
    let target = Target::new(inputs.dir.path());
    kill_at(
        &target,
        &mut target.stage_inputs(&inputs),
        None,
        &lock("core.blob_segments"),
    )
    .await;
    let mut conn = target.connect().await;
    let committed: i64 =
        sqlx::query_scalar("SELECT coalesce(max(committed_end),0) FROM core.blob_segments")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let segment = target.store.join("segments/current.hb");
    assert!(
        std::fs::metadata(&segment).unwrap().len() > committed as u64,
        "the append synced before the database commit was blocked"
    );
    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM core.events").await,
        0
    );
    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM raw.positions").await,
        0
    );
    // A local stage reopens through the same recovery path as daemon startup.
    finish(&mut target.stage_inputs(&inputs));
    consistent(&target).await;
    same(
        &state(&mut conn).await,
        &expected,
        "after segment tail recovery",
    );
    let end: i64 = sqlx::query_scalar("SELECT max(committed_end) FROM core.blob_segments")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(std::fs::metadata(segment).unwrap().len(), end as u64);
}

/// Limit the running process only after its first material is prepared, then
/// let it append. The second group crosses the kernel's file-size limit before
/// reaching sync, leaving a real partial segment tail and no matching cursor.
#[devkit::test]
async fn partial_segment_append_recovers_without_advancing_its_cursor() {
    use std::os::unix::process::ExitStatusExt;
    let inputs = Inputs::new(1, 512);
    let input = |target: &Target, format: &str, path: &Path| {
        let mut command = target.sinexd(&["admin", "stage", "--host", HOST, "--parser", format]);
        command.arg(path);
        command
    };
    let (expected, append_bytes, largest_preparation) = {
        let reference = Target::new(inputs.dir.path());
        finish(&mut input(&reference, "atuin", &inputs.atuin));
        finish(&mut input(&reference, "zsh", &inputs.zsh));
        let mut conn = reference.connect().await;
        let encoded: Vec<Vec<u8>> = sqlx::query_scalar("SELECT x.descriptor FROM core.blob_extents x JOIN raw.materials m ON m.blob=x.hash WHERE m.parser <> 'source-observation'")
            .fetch_all(&mut conn)
            .await
            .unwrap();
        let mut extents: Vec<_> = encoded
            .iter()
            .map(|bytes| hashed_blobs::Extent::decode(bytes).unwrap())
            .collect();
        extents.sort_by_key(|extent| extent.offset);
        assert_eq!(extents.len(), 2, "one material per synthetic input");
        (
            state(&mut conn).await,
            extents[1].len,
            extents.iter().map(|extent| extent.len).max().unwrap(),
        )
    };
    let target = Target::new(inputs.dir.path());
    finish(&mut input(&target, "atuin", &inputs.atuin));
    let mut harness = target.connect().await;
    let initial_end: i64 = sqlx::query_scalar("SELECT max(committed_end) FROM core.blob_segments")
        .fetch_one(&mut harness)
        .await
        .unwrap();
    let limit = initial_end as u64 + append_bytes / 2;
    assert!(
        largest_preparation < limit,
        "each preparation fits; only the cumulative segment exceeds the limit"
    );
    sqlx::query("BEGIN").execute(&mut harness).await.unwrap();
    sqlx::query(&lock("core.live_locations"))
        .execute(&mut harness)
        .await
        .unwrap();
    let harness_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut harness)
        .await
        .unwrap();
    let mut child = Process::spawn(&mut input(&target, "zsh", &inputs.zsh)).unwrap();
    let mut observer = target.connect().await;
    let deadline = Instant::now() + WAIT_LIMIT;
    loop {
        let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))")
            .bind(harness_pid).fetch_one(&mut observer).await.unwrap();
        if waiting {
            break;
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "the stage stopped before material preparation completed"
        );
        assert!(
            Instant::now() < deadline,
            "the stage never reached the admission copy"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let constrained = Command::new("prlimit")
        .arg("--pid")
        .arg(child.id().to_string())
        .arg(format!("--fsize={limit}"))
        .status()
        .unwrap();
    assert!(constrained.success());
    sqlx::query("ROLLBACK").execute(&mut harness).await.unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(
        output.status.signal(),
        Some(25),
        "the kernel must interrupt the append in progress: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let committed: i64 =
        sqlx::query_scalar("SELECT coalesce(max(committed_end),0) FROM core.blob_segments")
            .fetch_one(&mut observer)
            .await
            .unwrap();
    let segment = target.store.join("segments/current.hb");
    assert!(committed > 0, "the first group committed");
    assert_eq!(std::fs::metadata(&segment).unwrap().len(), limit);
    assert!(
        limit > committed as u64,
        "the second append left uncommitted bytes"
    );
    assert!(
        scalar(
            &mut observer,
            "SELECT count(*) FROM core.events WHERE event_type <> 'source.coverage'"
        )
        .await
            < expected.events,
        "the interrupted material has no committed readings"
    );
    finish(&mut input(&target, "zsh", &inputs.zsh));
    consistent(&target).await;
    same(
        &state(&mut observer).await,
        &expected,
        "after a kernel-interrupted segment append",
    );
    let end: i64 = sqlx::query_scalar("SELECT max(committed_end) FROM core.blob_segments")
        .fetch_one(&mut observer)
        .await
        .unwrap();
    assert_eq!(std::fs::metadata(segment).unwrap().len(), end as u64);
}

/// The live derived readings by type and payload, IDs left out: material IDs
/// and event IDs differ between two runs by design.
async fn derived_state(conn: &mut PgConnection) -> (BTreeMap<String, i64>, i64) {
    let rows = sqlx::query(
        r#"SELECT e.source || ' ' || e.event_type || ' ' || coalesce(e.ts_orig::text, '<unknown>') || ' ' || e.ts_quality || ' ' || e.record_state || ' ' || regexp_replace(e.payload::text,
                  '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<id>', 'g') AS k,
                  count(*) AS n
           FROM core.events e
           WHERE e.material_id IS NULL
             AND e.id IN (SELECT event_id FROM core.live_equivalence UNION ALL SELECT event_id FROM core.live_locations)
           GROUP BY 1"#,
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let live = rows
        .iter()
        .map(|r| (r.get::<String, _>("k"), r.get::<i64, _>("n")))
        .collect();
    let derived = scalar(
        conn,
        "SELECT count(*) FROM core.events WHERE material_id IS NULL",
    )
    .await;
    (live, derived)
}

/// Kill the derivation runner at a step, run it again to the end, and
/// compare with a run that was never interrupted: the same derived readings,
/// none stored twice, and no derived event committed without its parents.
async fn derive_survives(ready: Option<&str>, lock_sql: &str) {
    let inputs = Inputs::first_transaction();
    let expected = {
        let reference = Target::new(inputs.dir.path());
        finish(&mut reference.stage_inputs(&inputs));
        finish(&mut reference.derive_command(HOST));
        derived_state(&mut reference.connect().await).await
    };
    assert!(expected.1 > 0, "the inputs produce derived events");

    let target = Target::new(inputs.dir.path());
    finish(&mut target.stage_inputs(&inputs));
    kill_at(&target, &mut target.derive_command(HOST), ready, lock_sql).await;
    consistent(&target).await;
    let mut c = target.connect().await;
    let orphans = scalar(
        &mut c,
        "SELECT count(*) FROM core.events e, unnest(core.event_parent_ids(e.id)) p
         WHERE NOT EXISTS (SELECT 1 FROM core.events x WHERE x.id = p AND x.commit_seq < e.commit_seq)",
    )
    .await;
    assert_eq!(orphans, 0, "a derived event committed without its parents");
    finish(&mut target.derive_command(HOST));
    consistent(&target).await;
    let actual = derived_state(&mut c).await;
    let differ: Vec<_> = expected
        .0
        .iter()
        .filter(|(k, n)| actual.0.get(*k) != Some(*n))
        .map(|(k, n)| format!("{n}x {}", &k[..k.len().min(160)]))
        .take(5)
        .collect();
    assert!(
        actual == expected,
        "derived readings differ after the restart ({} vs {} events): {differ:#?}",
        actual.1,
        expected.1
    );
}

macro_rules! derive_steps {
    ($($name:ident: $ready:expr, $lock:expr;)*) => {$(
        #[devkit::test]
        async fn $name() {
            derive_survives($ready, &$lock).await;
        }
    )*};
}

derive_steps! {
    derive_killed_admitting_outputs: None, lock("core.events");
    derive_killed_replacing_a_key_output_set: None, lock("derivation.outputs");
    // A derivation's batch is committed and a later one, possibly of a
    // derivation reading it, is blocked.
    derive_killed_between_derived_batches:
        Some("SELECT EXISTS (SELECT 1 FROM derivation.outputs)"),
        "LOCK TABLE derivation.outputs IN SHARE MODE";
}
