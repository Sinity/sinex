use super::*;
use devkit::daemon::Daemon;
use devkit::user_manager::{self, systemctl};
use std::collections::BTreeMap;
use std::io::{Read, Write as _};
use std::net::{TcpListener, TcpStream};
use std::process::Stdio;
use std::time::Duration;

pub(super) fn save(out: &Path, name: &str, value: &Value) -> Result<(), String> {
    let path = out.join(name);
    let bytes = serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?;
    fs::write(&path, bytes).map_err(|e| format!("{}: {e}", path.display()))
}

pub(super) fn run_directory(parent: &Path) -> Result<PathBuf, String> {
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?;
    let out = parent.join(format!(
        "{}-{}-{}",
        timestamp.as_secs(),
        timestamp.subsec_nanos(),
        std::process::id()
    ));
    fs::create_dir(&out).map_err(|e| e.to_string())?;
    fs::canonicalize(out).map_err(|e| e.to_string())
}

fn postgres_value(value: &Value) -> String {
    match value {
        Value::Bool(true) => "on".into(),
        Value::Bool(false) => "off".into(),
        Value::String(value) => value.clone(),
        value => value.to_string(),
    }
}

pub(super) fn postgres_configuration(disk: bool, overrides: &[String]) -> Result<String, String> {
    let defaults: BTreeMap<String, Value> =
        serde_json::from_str(include_str!("../../../nix/postgres.json"))
            .map_err(|e| e.to_string())?;
    let mut settings: BTreeMap<String, String> = defaults
        .into_iter()
        .map(|(name, value)| (name, postgres_value(&value)))
        .collect();
    for (name, value) in [
        ("shared_preload_libraries", "timescaledb,pg_stat_statements"),
        ("timescaledb.enable_chunk_skipping", "on"),
        ("timescaledb.telemetry_level", "off"),
        ("track_io_timing", "on"),
        ("track_wal_io_timing", "on"),
        ("pg_stat_statements.track_planning", "on"),
        ("fsync", if disk { "on" } else { "off" }),
    ] {
        settings.insert(name.into(), value.into());
    }
    for setting in overrides {
        let (name, value) = setting
            .split_once('=')
            .ok_or_else(|| format!("--postgres {setting}: expected name=value"))?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
            || value.is_empty()
            || value.contains(['\n', '\r', '\0'])
        {
            return Err(format!("invalid PostgreSQL setting: {setting}"));
        }
        settings.insert(name.into(), value.into());
    }
    if disk {
        for name in ["fsync", "full_page_writes", "synchronous_commit"] {
            if !matches!(
                settings
                    .get(name)
                    .map(|s| s.to_ascii_lowercase())
                    .as_deref(),
                Some("on" | "true" | "yes" | "1")
            ) {
                return Err(format!("disk benchmarks require {name}=on"));
            }
        }
    }
    Ok(settings
        .into_iter()
        .map(|(name, value)| {
            format!(
                "{name} = '{}'\n",
                value.replace('\\', "\\\\").replace('\'', "''")
            )
        })
        .collect())
}

pub(super) fn query(cluster: &Cluster, sql: &str) -> Result<Value, String> {
    let output = Command::new("psql")
        .arg("-h")
        .arg(cluster.socket.path())
        .args([
            "-U",
            "sinex",
            "-v",
            "ON_ERROR_STOP=1",
            "-qAtc",
            sql,
            "sinex",
        ])
        .output()
        .map_err(|e| e.to_string())?;
    if !output.status.success() {
        return Err(format!(
            "benchmark statistics: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| format!("benchmark statistics: {e}"))
}

pub(super) fn settings(cluster: &Cluster) -> Result<Value, String> {
    query(
        cluster,
        "SELECT json_agg(s ORDER BY name) FROM (SELECT name, setting, unit, context, source, pending_restart, reset_val FROM pg_settings) s",
    )
}

pub(super) fn snapshot(cluster: &Cluster) -> Result<Value, String> {
    let mut snapshot = query(
        cluster,
        "SELECT json_build_object(
      'extensions', (SELECT json_agg(e) FROM pg_extension e),
      'at', clock_timestamp(), 'wal', (SELECT to_jsonb(w) FROM pg_stat_wal w),
      'checkpointer', (SELECT to_jsonb(c) FROM pg_stat_checkpointer c),
      'io', (SELECT json_agg(i) FROM pg_stat_io i),
      'database', (SELECT to_jsonb(d) FROM pg_stat_database d WHERE datname=current_database()),
      'statements_info', (SELECT to_jsonb(s) FROM pg_stat_statements_info s),
      'tables', (SELECT json_agg(t) FROM pg_stat_user_tables t),
      'indexes', (SELECT json_agg(i) FROM pg_stat_user_indexes i),
      'relations', (SELECT json_agg(r) FROM (SELECT n.nspname AS schema, c.relname AS name,
         c.relkind, pg_relation_size(c.oid) AS bytes,
         CASE WHEN c.relkind IN ('r','m') THEN pg_total_relation_size(c.oid) END AS total_bytes
         FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname IN ('core','raw','audit','privacy','_timescaledb_internal')
           AND c.relkind IN ('r','i','m')) r))",
    )?;
    let host: serde_json::Map<String, Value> = [
        "stat",
        "meminfo",
        "diskstats",
        "pressure/cpu",
        "pressure/memory",
        "pressure/io",
    ]
    .into_iter()
    .map(|name| {
        (
            name.into(),
            json!(fs::read_to_string(Path::new("/proc").join(name)).ok()),
        )
    })
    .collect();
    snapshot["host"] = json!(host);
    Ok(snapshot)
}

pub(super) fn statements(cluster: &Cluster) -> Result<Value, String> {
    query(
        cluster,
        "SELECT coalesce(json_agg(s ORDER BY total_exec_time DESC), '[]') FROM pg_stat_statements s WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())",
    )
}

pub(super) fn normalize_statements(statements: &Value, batches: Option<u64>) -> Value {
    let normalized: Vec<_> = statements
        .as_array()
        .into_iter()
        .flatten()
        .map(|statement| {
            let mut statement = statement.clone();
            statement["exec_ms_per_offered_batch"] = match (
                statement["total_exec_time"].as_f64(),
                batches.filter(|b| *b > 0),
            ) {
                (Some(ms), Some(batches)) => json!(ms / batches as f64),
                _ => Value::Null,
            };
            statement
        })
        .collect();
    json!(normalized)
}

pub(super) fn wal_delta(before: &Value, after: &Value, counter: &str) -> Option<u64> {
    if before["wal"]["stats_reset"] != after["wal"]["stats_reset"] {
        return None;
    }
    after["wal"][counter]
        .as_u64()?
        .checked_sub(before["wal"][counter].as_u64()?)
}

/// PostgreSQL 18 reports WAL fsyncs by backend and context in pg_stat_io.
/// Compare each counter before summing so growth elsewhere cannot mask a reset.
pub(super) fn wal_syncs(before: &Value, after: &Value) -> Option<u64> {
    let mut baseline = BTreeMap::new();
    for row in before["io"]
        .as_array()?
        .iter()
        .filter(|r| r["object"] == "wal")
    {
        let key = (row["backend_type"].as_str()?, row["context"].as_str()?);
        if baseline.insert(key, row).is_some() {
            return None;
        }
    }
    if baseline.is_empty() {
        return None;
    }
    let mut total = 0u64;
    for row in after["io"]
        .as_array()?
        .iter()
        .filter(|r| r["object"] == "wal")
    {
        let key = (row["backend_type"].as_str()?, row["context"].as_str()?);
        let prior = baseline.remove(&key)?;
        if row["stats_reset"].as_str()? != prior["stats_reset"].as_str()? {
            return None;
        }
        total = total.checked_add(
            row["fsyncs"]
                .as_u64()?
                .checked_sub(prior["fsyncs"].as_u64()?)?,
        )?;
    }
    baseline.is_empty().then_some(total)
}

pub(super) fn environment(out: &Path) -> Value {
    let command = |name: &str, args: &[&str]| -> Option<String> {
        let output = Command::new(name).args(args).output().ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
    };
    json!({"head": command("git", &["rev-parse", "HEAD"]), "worktree": env::current_dir().ok(),
        "dirty": command("git", &["status", "--porcelain"]),
        "kernel": command("uname", &["-a"]), "cpu": command("lscpu", &["--json"]),
        "mount": command("findmnt", &["--json", "--target", &out.to_string_lossy()]),
        "postgres": command("postgres", &["--version"]), "nats": command("nats-server", &["--version"]),
        "binary_sha256": command("sha256sum", &[&out.join("sinexd").to_string_lossy()]),
        "job_id": env::var("DEVKIT_JOB_ID").ok(),
        "job_head": env::var("AGENTCTL_CHECKOUT_HEAD").ok(),
        "meminfo": fs::read_to_string("/proc/meminfo").ok(),
    })
}

pub(super) struct SyntheticInput {
    pub format: &'static str,
    pub path: PathBuf,
}

// Frame each file by logical role and byte length. Names of temporary
// directories, host paths and execution timings are not workload identity.
pub(super) fn hash_file(hash: &mut blake3::Hasher, role: &str, path: &Path) -> Result<(), String> {
    let mut file = fs::File::open(path).map_err(|e| e.to_string())?;
    let size = file.metadata().map_err(|e| e.to_string())?.len();
    hash.update(&(role.len() as u64).to_le_bytes())
        .update(role.as_bytes())
        .update(&size.to_le_bytes());
    if std::io::copy(&mut file, hash).map_err(|e| e.to_string())? != size {
        return Err("generated input changed while hashing".into());
    }
    Ok(())
}

fn generated_file(format: &str, root: &Path) -> PathBuf {
    match format {
        "journald" | "integration-socket" => root.join(inputs::SPOOL),
        "sinnix-lake" => root.join(inputs::FLOWS),
        "asciinema" => root.join(inputs::CAST),
        _ => root.to_owned(),
    }
}

pub(super) fn hash_input(hash: &mut blake3::Hasher, input: &SyntheticInput) -> Result<(), String> {
    hash_file(
        hash,
        input.format,
        &generated_file(input.format, &input.path),
    )
}

pub(super) fn source_totals(result: &Value) -> Value {
    let Some(sources) = result["sources"].as_object() else {
        return Value::Null;
    };
    if sources.is_empty() {
        return Value::Null;
    }
    let mut totals = serde_json::Map::new();
    for key in ["wall_s", "admission_s"] {
        let values: Option<Vec<f64>> = sources.values().map(|s| s[key].as_f64()).collect();
        if let Some(values) = values {
            totals.insert(key.into(), json!(values.iter().sum::<f64>()));
        }
    }
    // Readings stored are the new and the revised ones. The counts keep
    // integer JSON representations for correctness checks.
    let count = |s: &Value, key: &str| s["accounting"][key].as_u64();
    let sum = |each: &dyn Fn(&Value) -> Option<u64>| {
        sources
            .values()
            .try_fold(0u64, |n, s| n.checked_add(each(s)?))
    };
    if let Some(n) = sum(&|s| Some(count(s, "new")? + count(s, "revised")?)) {
        totals.insert("admitted".into(), json!(n));
    }
    if let Some(n) = sum(&|s| count(s, "readings")) {
        totals.insert("events_offered".into(), json!(n));
    }
    if let Some(n) = sum(&|s| s["batches"].as_u64()) {
        totals.insert("batches".into(), json!(n));
    }
    if let (Some(n), Some(s)) = (
        totals.get("admitted").and_then(Value::as_f64),
        totals
            .get("admission_s")
            .and_then(Value::as_f64)
            .filter(|s| *s > 0.0),
    ) {
        totals.insert("admission_events_per_s".into(), json!(n / s));
    }
    json!(totals)
}

/// Keep the same population profile for samples and generated inputs.
/// Measure journal text and the cast token separately from their envelopes.
/// Fixed boundaries keep both the aggregation and the report bounded.
pub(super) fn population_profile(cluster: &Cluster) -> Result<Value, String> {
    query(cluster, "WITH sizes AS (
        SELECT id,event_type,equivalence_key,material_id,
          floor(log(2,octet_length(payload::text)::numeric))::int AS bytes_power_of_two,
          CASE event_type WHEN 'journal.entry' THEN octet_length(payload->>'message')
                          WHEN 'terminal.output' THEN octet_length(payload->>'data_json') END AS value_bytes,
          CASE event_type WHEN 'journal.entry' THEN ARRAY[0,1,256,512,1024,2048,4096,32776,32777]
                          WHEN 'terminal.output' THEN ARRAY[0,10,20,83,95,211,579,1027] END AS bounds
        FROM core.events)
      SELECT coalesce(json_agg(p ORDER BY event_type,bytes_power_of_two,value_from), '[]'::json) FROM (
        SELECT event_type, bytes_power_of_two,
          bounds[width_bucket(value_bytes,bounds)] AS value_from,
          min(value_bytes) AS min_value_bytes, max(value_bytes) AS max_value_bytes,
          sum(value_bytes) AS total_value_bytes,
          count(*) AS events, count(equivalence_key) AS keyed,
          count(*) FILTER(WHERE material_id IS NULL) AS derived,
          sum(CASE WHEN material_id IS NULL THEN cardinality(core.event_parent_ids(id)) ELSE 0 END) AS parents
        FROM sizes GROUP BY 1,2,3) p")
}

pub(super) fn correctness(cluster: &Cluster, events: u64) -> Result<Value, String> {
    let mut counts = query(
        cluster,
        "SELECT json_build_object('events', (SELECT count(*) FROM core.events WHERE event_type <> 'source.coverage'),
        'coverage', (SELECT count(*) FROM core.events WHERE event_type = 'source.coverage'),
        'event_positions', (SELECT count(DISTINCT commit_seq) FROM core.events),
        'last_commit', (SELECT value FROM core.counters WHERE name='commit_seq'),
        'source_counts', (SELECT coalesce(sum(events),0) FROM core.source_counts),
        'run_events', (SELECT coalesce(sum(events),0) FROM core.runs),
        'failures', (SELECT count(*) FROM raw.failures),
        'positions', (SELECT json_agg(p) FROM raw.positions p),
        'consumers', (SELECT json_agg(p) FROM core.consumer_positions p),
        'search_rows', (SELECT count(*) FROM core.search_text),
        'live_equivalence_rows', (SELECT count(*) FROM core.live_equivalence WHERE event_type <> 'source.coverage'),
        'live_location_rows', (SELECT count(*) FROM core.live_locations WHERE event_type <> 'source.coverage'),
        'event_types', (SELECT json_object_agg(event_type,n) FROM (SELECT event_type,count(*) n FROM core.events GROUP BY event_type) t))",
    )?;
    counts["complete"] = json!(complete_population(&counts, events)?);
    Ok(counts)
}

/// Source observations consume real commit positions but cannot stand in
/// for any of the input records offered to the benchmark.
pub(super) fn complete_population(counts: &Value, events: u64) -> Result<bool, String> {
    let total = events
        .checked_add(
            counts["coverage"]
                .as_u64()
                .ok_or("missing coverage count")?,
        )
        .ok_or("event count overflow")?;
    Ok(counts["events"].as_u64() == Some(events)
        && counts["event_positions"].as_u64() == Some(total)
        && counts["last_commit"].as_u64() == Some(total)
        && counts["source_counts"].as_u64() == Some(total)
        && counts["run_events"].as_u64() == Some(total)
        && counts["failures"].as_u64() == Some(0))
}

/// The measured daemon: in a scope with the memory cap where a user manager
/// answers, a plain child otherwise. The scope owns descendants even if the
/// launcher dies. Signal it before the shared guard reaps the launcher.
struct Scope {
    daemon: Daemon,
    unit: Option<String>,
}

impl Scope {
    fn signal(&mut self, name: &str, number: i32) -> Result<(), String> {
        let sent = match &self.unit {
            Some(unit) => systemctl(&["kill", &format!("--signal={name}"), unit]).map(drop),
            None => self.daemon.signal(number).map_err(|e| e.to_string()),
        };
        match sent {
            Err(error) if self.daemon.try_wait().map_err(|e| e.to_string())?.is_none() => {
                Err(format!("benchmark daemon did not receive {name}: {error}"))
            }
            _ => Ok(()),
        }
    }

    fn stop(&mut self) -> Result<std::process::ExitStatus, String> {
        if let Some(status) = self.daemon.try_wait().map_err(|e| e.to_string())? {
            return Ok(status);
        }
        self.signal("TERM", 15)?;
        match self
            .daemon
            .wait_until(Instant::now() + Duration::from_secs(30))
        {
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {
                self.signal("KILL", 9)?;
                self.daemon.wait().map_err(|e| e.to_string())
            }
            result => result.map_err(|e| e.to_string()),
        }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        if let Err(error) = self.stop() {
            eprintln!("{error}");
            if let Err(e) = self.signal("KILL", 9) {
                eprintln!("killing the benchmark daemon: {e}");
            }
        }
    }
}

struct DaemonState {
    peak_rss_mb: f64,
    /// The scope's peak, page cache included; unknown without a scope.
    memory_peak_bytes: Option<u64>,
    handles_termination: bool,
}

fn handles_termination(status: &str) -> bool {
    // Linux's caught-signal mask puts SIGTERM (signal 15) at bit 14.
    status
        .lines()
        .find_map(|line| line.strip_prefix("SigCgt:"))
        .and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok())
        .is_some_and(|mask| mask & (1 << 14) != 0)
}

fn daemon_state(scope: &Scope, binary: &Path) -> Option<DaemonState> {
    let Some(unit) = &scope.unit else {
        return process_state(&scope.daemon.id().to_string(), binary, None);
    };
    let group = systemctl(&["show", unit, "--property=ControlGroup", "--value"]).ok()?;
    if group.is_empty() {
        return None;
    }
    let directory = Path::new("/sys/fs/cgroup").join(group.trim_start_matches('/'));
    let memory = fs::read_to_string(directory.join("memory.peak"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    fs::read_to_string(directory.join("cgroup.procs"))
        .ok()?
        .lines()
        .find_map(|pid| process_state(pid, binary, Some(memory)))
}

/// The state of process `pid` once it runs `binary`.
fn process_state(pid: &str, binary: &Path, memory: Option<u64>) -> Option<DaemonState> {
    let process = Path::new("/proc").join(pid);
    if fs::read_link(process.join("exe")).ok().as_deref() != Some(binary) {
        return None;
    }
    let status = fs::read_to_string(process.join("status")).ok()?;
    let rss = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?
        .split_whitespace()
        .next()?
        .parse::<f64>()
        .ok()?
        / 1024.0;
    Some(DaemonState {
        peak_rss_mb: rss,
        memory_peak_bytes: memory,
        handles_termination: handles_termination(&status),
    })
}

fn free_port() -> Result<u16, String> {
    TcpListener::bind(("127.0.0.1", 0))
        .and_then(|s| s.local_addr())
        .map(|a| a.port())
        .map_err(|e| e.to_string())
}

fn monitor(port: u16) -> Result<Value, String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .map_err(|e| e.to_string())?;
    write!(
        stream,
        "GET /jsz?accounts=true&streams=true HTTP/1.0\r\nHost: localhost\r\n\r\n"
    )
    .map_err(|e| e.to_string())?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .map_err(|e| e.to_string())?;
    let body = response
        .split_once("\r\n\r\n")
        .ok_or("NATS monitor returned no body")?
        .1;
    serde_json::from_str(body).map_err(|e| e.to_string())
}

fn nats_ready(port: u16, monitoring: u16) -> bool {
    monitor(monitoring).is_ok() && TcpStream::connect(("127.0.0.1", port)).is_ok()
}

#[derive(Clone, Copy)]
pub(super) struct ConsumerCounts {
    pub live: u64,
    pub events: u64,
    pub messages: u64,
}
impl ConsumerCounts {
    pub fn all_new(events: u64) -> Self {
        Self {
            live: events,
            events,
            messages: events,
        }
    }
}

// These are the generated sources' known search contracts. In particular
// the first two journal entries contribute zero and two pieces. A count of
// two would also pass if the reader wrote one for each.
fn search_population(cluster: &Cluster) -> Result<Value, String> {
    let result = query(
        cluster,
        "WITH expected AS (
        SELECT id AS event_id, 0 AS part FROM core.events
        WHERE event_type IN ('command.imported','command.fused') OR
          (event_type='journal.entry' AND payload->>'message' <> '')
        UNION ALL SELECT id, 1 FROM core.events
        WHERE event_type='journal.entry' AND payload->>'message'=repeat('payload ',4097)
      ), missing AS (
        SELECT * FROM expected EXCEPT ALL SELECT event_id,part FROM core.search_text
      ), extra AS (
        SELECT event_id,part FROM core.search_text EXCEPT ALL SELECT * FROM expected
      )
      SELECT json_build_object('ids',(SELECT count(DISTINCT event_id) FROM expected),
        'pieces',(SELECT count(*) FROM expected),'missing',(SELECT count(*) FROM missing),
        'extra',(SELECT count(*) FROM extra))",
    )?;
    if result["missing"] != 0 || result["extra"] != 0 {
        return Err(format!(
            "search pieces do not match the generated events: {result}"
        ));
    }
    Ok(result)
}

fn consumer_positions(cluster: &Cluster) -> Result<Value, String> {
    query(cluster, "SELECT json_build_object('admitted', (SELECT coalesce(sum(events),0) FROM core.source_counts WHERE source <> 'source.observation'),
        'coverage', (SELECT coalesce(sum(events),0) FROM core.source_counts WHERE source = 'source.observation'),
        'final_commit', (SELECT value FROM core.counters WHERE name='commit_seq'),
        'search', coalesce((SELECT commit_seq FROM core.consumer_positions WHERE consumer='read.search_text'),0),
        'publisher', (SELECT max(commit_seq) FROM core.consumer_positions WHERE consumer LIKE 'publisher/%'))")
}

/// The publisher's position names the confirmed stream it publishes to; a
/// run has one.
fn caught_up(positions: &Value) -> (bool, bool) {
    let at_head = |key: &str| {
        positions[key]
            .as_u64()
            .zip(positions["final_commit"].as_u64())
            .is_some_and(|(position, head)| position == head)
    };
    (at_head("search"), at_head("publisher"))
}

pub(crate) fn consumer_sources(
    catalog: &Value,
    discovered: &BTreeMap<&str, Vec<PathBuf>>,
) -> Result<Value, String> {
    let derivations: serde_json::Map<String, Value> = catalog["derivations"]
        .as_array()
        .ok_or("catalog has no derivations")?
        .iter()
        .filter_map(|d| {
            d["name"]
                .as_str()
                .map(|name| (name.to_owned(), json!(false)))
        })
        .collect();
    let mut exclude = serde_json::Map::new();
    let mut sources = serde_json::Map::new();
    for source in catalog["sources"]
        .as_array()
        .ok_or("catalog has no sources")?
    {
        let name = source["name"].as_str().ok_or("source has no name")?;
        if source["discovery"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["format"].as_str())
            .any(|format| {
                discovered.contains_key(format)
                    && (format != "sinnix-lake" || name == "network.netflow")
                    && (format != "asciinema" || name == "terminal.asciinema")
            })
        {
            sources.insert(name.into(), json!({"class":"open"}));
        } else {
            exclude.insert(
                name.into(),
                json!({"reason":"outside the synthetic workload"}),
            );
        }
    }
    Ok(
        json!({"discovery":{"inputs":discovered}, "exclude":exclude, "sources":sources, "derivations":derivations}),
    )
}

/// This stream starts empty for each workload. The publisher can
/// discard an old prefix before a large run ends, so its retained length
/// cannot stand for the number of acknowledgements.
fn confirmed_stream(nats: &Value) -> Option<(u64, u64)> {
    let stream = nats["account_details"]
        .as_array()?
        .iter()
        .flat_map(|a| a["stream_detail"].as_array().into_iter().flatten())
        .find(|s| s["name"] == "BENCH_CONFIRMED")?;
    let state = &stream["state"];
    Some((state["last_seq"].as_u64()?, state["messages"].as_u64()?))
}

pub(super) fn with_consumers(
    binary: &Path,
    cluster: &Cluster,
    out: &Path,
    work: &Path,
    inputs: &[SyntheticInput],
    expected: ConsumerCounts,
    memory_max: &str,
) -> Result<Value, String> {
    let setup_started = Instant::now();
    let port = free_port()?;
    let monitoring = free_port()?;
    let nats_log = fs::File::create(out.join("nats.log")).map_err(|e| e.to_string())?;
    let mut nats = Daemon::spawn(
        Command::new("nats-server")
            .args([
                "-js",
                "-a",
                "127.0.0.1",
                "-p",
                &port.to_string(),
                "-m",
                &monitoring.to_string(),
                "-sd",
            ])
            .arg(work.join("nats"))
            .stdout(Stdio::null())
            .stderr(nats_log),
    )
    .map_err(|e| e.to_string())?;
    while !nats_ready(port, monitoring) {
        if let Some(status) = nats.try_wait().map_err(|e| e.to_string())? {
            return Err(format!("NATS exited: {status}"));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let catalog = Command::new(binary)
        .args(["admin", "catalog"])
        .output()
        .map_err(|e| e.to_string())?;
    if !catalog.status.success() {
        return Err("sinexd admin catalog failed".into());
    }
    let catalog: Value = serde_json::from_slice(&catalog.stdout).map_err(|e| e.to_string())?;
    let mut discovered: BTreeMap<&str, Vec<PathBuf>> = BTreeMap::new();
    let mut histories = Vec::new();
    for input in inputs {
        // Discovery defers existing history for operator acceptance. Bind
        // an empty file first, then append the generated records as live data.
        let path = if matches!(input.format, "zsh" | "asciinema" | "sinnix-lake") {
            let root = input.path.with_extension("live");
            let path = generated_file(input.format, &root);
            fs::create_dir_all(path.parent().unwrap()).map_err(|e| e.to_string())?;
            fs::File::create_new(&path).map_err(|e| e.to_string())?;
            histories.push((generated_file(input.format, &input.path), path));
            root
        } else {
            input.path.clone()
        };
        discovered.entry(input.format).or_default().push(path);
    }
    save(
        out,
        "sources.json",
        &consumer_sources(&catalog, &discovered)?,
    )?;
    // Keep the API socket under the same short private root as PostgreSQL.
    let runtime = tempfile::tempdir_in(cluster.socket.path()).map_err(|e| e.to_string())?;
    let daemon_log = fs::File::create(out.join("daemon.log")).map_err(|e| e.to_string())?;
    let not_capped = user_manager::available().err();
    let unit = not_capped
        .is_none()
        .then(|| -> Result<String, String> {
            Ok(format!(
                "sinex-bench-{}-{}.scope",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|e| e.to_string())?
                    .as_nanos()
            ))
        })
        .transpose()?;
    let mut command = match &unit {
        Some(unit) => {
            let mut scope = Command::new("systemd-run");
            scope.args([
                "--user",
                "--scope",
                "--quiet",
                "--unit",
                unit,
                "-p",
                &format!("MemoryMax={memory_max}"),
                "-p",
                "MemorySwapMax=0",
                "--",
            ]);
            scope.arg(binary);
            scope
        }
        None => Command::new(binary),
    };
    let setup_s = setup_started.elapsed().as_secs_f64();
    let started = Instant::now();
    let mut daemon = Scope {
        daemon: Daemon::spawn(
            command
                .args([
                    "--report-timings",
                    "run",
                    "--zone",
                    "UTC",
                    "--database",
                    &cluster.url(),
                    "--nats",
                    &format!("nats://127.0.0.1:{port}"),
                    "--host",
                    "bench",
                    "--subject-root",
                    "bench",
                    "--store",
                ])
                .arg(work.join("store"))
                .arg("--socket")
                .arg(runtime.path().join("api.sock"))
                .arg("--tokens")
                .arg(runtime.path())
                .arg("--sources")
                .arg(out.join("sources.json"))
                .stdout(daemon_log.try_clone().map_err(|e| e.to_string())?)
                .stderr(daemon_log),
        )
        .map_err(|e| e.to_string())?,
        unit,
    };
    let measured = (|| {
        if !histories.is_empty() {
            while query(
                cluster,
                "SELECT count(*) FROM raw.bindings WHERE source IN ('terminal.zsh-history', 'terminal.asciinema', 'network.netflow')",
            )?
            .as_u64()
                != Some(histories.len() as u64)
            {
                if let Some(status) = daemon.daemon.try_wait().map_err(|e| e.to_string())? {
                    return Err(format!(
                        "benchmark daemon exited before binding history: {status}"
                    ));
                }
                if started.elapsed() > Duration::from_secs(60) {
                    return Err("daemon did not bind the empty benchmark history".into());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            for (input, path) in histories {
                let mut source = fs::File::open(input).map_err(|e| e.to_string())?;
                let mut live = fs::OpenOptions::new()
                    .append(true)
                    .open(path)
                    .map_err(|e| e.to_string())?;
                std::io::copy(&mut source, &mut live).map_err(|e| e.to_string())?;
            }
        }
        let mut admission_s = None;
        let mut search_s = None;
        let mut publication_s = None;
        let mut samples = Vec::new();
        let mut peak_rss_mb: Option<f64> = None;
        let mut memory_peak_bytes: Option<u64> = None;
        let mut last_count = 0;
        let mut last_progress = Instant::now();
        loop {
            if let Some(status) = daemon.daemon.try_wait().map_err(|e| e.to_string())? {
                return Err(format!("benchmark daemon exited: {status}"));
            }
            let positions = consumer_positions(cluster)?;
            let elapsed = started.elapsed().as_secs_f64();
            let state = daemon_state(&daemon, binary);
            if let Some(state) = &state {
                peak_rss_mb = Some(peak_rss_mb.unwrap_or(0.0).max(state.peak_rss_mb));
                memory_peak_bytes = memory_peak_bytes.max(state.memory_peak_bytes);
            }
            let count = positions["admitted"].as_u64().unwrap_or(0)
                + positions["search"].as_u64().unwrap_or(0)
                + positions["publisher"].as_u64().unwrap_or(0);
            if count != last_count {
                last_count = count;
                last_progress = Instant::now();
            }
            if last_progress.elapsed() > Duration::from_secs(600) {
                save(out, "consumer-positions.json", &json!(samples))?;
                return Err(
                    "no admission or consumer progress for ten minutes; see daemon.log".into(),
                );
            }
            let full = positions["admitted"].as_u64() == Some(expected.live);
            // Saved positions can cover the workload before this daemon starts.
            let ready = state.is_some_and(|state| state.handles_termination);
            if full && ready && admission_s.is_none() {
                admission_s = Some(elapsed);
            }
            // Coverage can advance the head between observations. Only keep
            // completion times while both consumers still cover that head.
            let (search, published) = caught_up(&positions);
            if full && ready && search {
                search_s.get_or_insert(elapsed);
            } else {
                search_s = None;
            }
            if full && ready && published {
                publication_s.get_or_insert(elapsed);
            } else {
                publication_s = None;
            }
            samples.push(json!({"seconds": elapsed, "ready": ready, "positions": positions}));
            if admission_s.is_some() && search_s.is_some() && publication_s.is_some() {
                save(out, "consumer-positions.json", &json!(samples))?;
                let nats = monitor(monitoring)?;
                save(out, "nats.json", &nats)?;
                let confirmed = confirmed_stream(&nats);
                let expected_messages = expected
                    .messages
                    .checked_add(
                        positions["coverage"]
                            .as_u64()
                            .ok_or("missing coverage count")?,
                    )
                    .ok_or("message count overflow")?;
                let Some((last, retained)) =
                    confirmed.filter(|&(last, _)| last >= expected_messages)
                else {
                    publication_s = None;
                    std::thread::sleep(Duration::from_millis(200));
                    continue;
                };
                let correctness = correctness(cluster, expected.events)?;
                if correctness["events"].as_u64() != Some(expected.events) {
                    return Err("stored event count does not match the workload".into());
                }
                let search = search_population(cluster)?;
                return Ok(
                    json!({"peak_rss_mb": peak_rss_mb, "scope_memory_peak_bytes": memory_peak_bytes, "memory_cap_not_applied": not_capped,
                        "consumers": {"setup_s": setup_s, "complete_wall_s": elapsed, "admission_s": admission_s, "search_s": search_s, "publisher_s": publication_s,
                    "search_catch_up_s": search_s.zip(admission_s).map(|(s,a)| s-a),
                    "publisher_catch_up_s": publication_s.zip(admission_s).map(|(p,a)| p-a),
                    "positions": positions, "search_population": search, "acknowledged_events": expected.events, "last_confirmed_sequence": last,"retained_messages":retained,
                    "expected_messages": expected_messages,
                    "additional_messages": last - expected_messages,
                    "position_resolution_s": 0.2}}),
                );
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    })();
    let daemon_status = daemon.stop();
    let nats_status = nats
        .stop(Instant::now() + Duration::from_secs(30))
        .map_err(|e| e.to_string());
    let measured = measured?;
    let status = daemon_status?;
    if !status.success() {
        return Err(format!("benchmark daemon shutdown failed: {status}"));
    }
    let status = nats_status?;
    if !status.success() {
        return Err(format!("benchmark NATS shutdown failed: {status}"));
    }
    Ok(measured)
}

pub(super) fn stage_summary(out: &Path) -> Result<Value, String> {
    let mut batches = Vec::new();
    let mut publishers = Vec::new();
    let mut search = Vec::new();
    for name in ["daemon.log", "stage.stderr", "source.stderr"] {
        let path = out.join(name);
        match fs::read_to_string(&path) {
            Ok(text) => {
                for line in text.lines() {
                    if let Ok(record) = serde_json::from_str::<Value>(line) {
                        if record["admission_batch"].is_object() {
                            batches.push(record["admission_batch"].clone());
                        }
                        if record["search_batch"].is_object() {
                            search.push(record["search_batch"].clone());
                        }
                        if record["publisher_page"].is_object() {
                            let mut page = record["publisher_page"].clone();
                            let timings: serde_json::Map<String, Value> =
                                ["read", "acknowledge", "record", "commit"]
                                    .into_iter()
                                    .map(|stage| {
                                        (stage.into(), page[format!("{stage}_ms")].clone())
                                    })
                                    .collect();
                            page["timings_ms"] = json!(timings);
                            publishers.push(page);
                        }
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("{}: {error}", path.display())),
        }
    }
    save(
        out,
        "batch-timings.json",
        &json!({"admission": batches, "search": search, "publisher": publishers}),
    )?;
    Ok(
        json!({"admission": summarize_batches(&batches), "search": summarize_batches(&search), "publisher": summarize_batches(&publishers)}),
    )
}

pub(super) fn summarize_batches(batches: &[Value]) -> Value {
    let mut groups: BTreeMap<u64, BTreeMap<String, Vec<f64>>> = BTreeMap::new();
    for batch in batches {
        let Some(events) = batch["events"].as_u64() else {
            continue;
        };
        for (stage, duration) in batch["timings_ms"].as_object().into_iter().flatten() {
            if let Some(ms) = duration.as_f64().filter(|n| n.is_finite() && *n >= 0.0) {
                groups
                    .entry(events)
                    .or_default()
                    .entry(stage.clone())
                    .or_default()
                    .push(ms);
            }
        }
    }
    let groups: Vec<_> = groups
        .into_iter()
        .map(|(events, stages)| {
            let stages: serde_json::Map<String, Value> = stages
                .into_iter()
                .map(|(stage, mut samples)| {
                    samples.sort_by(f64::total_cmp);
                    let percentile = |fraction: f64| {
                        samples[(samples.len() as f64 * fraction).ceil() as usize - 1]
                    };
                    (
                        stage,
                        json!({"samples": samples.len(), "total_ms": samples.iter().sum::<f64>(),
                "mean_ms": samples.iter().sum::<f64>() / samples.len() as f64,
                "p50_ms": percentile(0.5), "p95_ms": percentile(0.95), "p99_ms": percentile(0.99)}),
                    )
                })
                .collect();
            json!({"events_per_batch": events, "stages": stages})
        })
        .collect();
    let mut totals = serde_json::Map::new();
    if !batches.is_empty() {
        totals.insert("batches".into(), json!(batches.len()));
        for (input, output) in [
            ("events", "events_offered"),
            ("admitted", "admitted"),
            ("repeats", "repeats"),
            ("replaced", "replaced"),
            ("older", "older"),
            ("superseded", "superseded"),
            ("failures", "failures"),
        ] {
            let total: Option<u64> = batches
                .iter()
                .try_fold(0u64, |n, b| n.checked_add(b[input].as_u64()?));
            totals.insert(output.into(), json!(total));
        }
    }
    let names: std::collections::BTreeSet<_> = batches
        .iter()
        .flat_map(|batch| {
            batch["timings_ms"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, _)| name.clone())
        })
        .collect();
    for name in names {
        let values: Option<Vec<f64>> = batches
            .iter()
            .map(|batch| batch["timings_ms"][&name].as_f64())
            .collect();
        totals.insert(
            format!("{name}_s"),
            json!(values.map(|values| values.iter().sum::<f64>() / 1000.0)),
        );
    }
    // Queue and service belong to the same submission. Summing percentiles
    // or taking them per batch size would answer a different question.
    let live = batches.iter().filter(|batch| batch["live_capture"] == true);
    let count = live.clone().count();
    let mut summary =
        json!({"reported_batches": batches.len(), "totals": totals, "by_batch_size": groups});
    if count > 0 {
        let samples: Option<Vec<_>> = live
            .map(|batch| {
                let timings = &batch["timings_ms"];
                let queue = timings["queue"].as_f64().filter(|n| *n >= 0.0)?;
                let service = timings["service"].as_f64().filter(|n| *n >= 0.0)?;
                let elapsed = queue + service;
                elapsed.is_finite().then_some(elapsed)
            })
            .collect();
        let p99 = samples.map(|mut times| {
            times.sort_by(f64::total_cmp);
            times[(99 * count).div_ceil(100) - 1]
        });
        summary["live_capture"] = json!({"batches":count, "submission_to_commit_p99_ms":p99});
    }
    summary
}

pub(super) fn relation_size(snapshot: &Value, relation: &str, field: &str) -> Option<u64> {
    snapshot["relations"]
        .as_array()?
        .iter()
        .find(|row| row["schema"] == "core" && row["name"] == relation)?[field]
        .as_u64()
}

/// Bytes kept per stored event: each table's heap, TOAST and indexes
/// (event chunks counted under `core.events`), after minus before, divided
/// by the events the run stored. A table rewritten smaller counts negative.
pub(super) fn stored_bytes(before: &Value, after: &Value, events: u64) -> Value {
    let sizes = |snapshot: &Value| -> BTreeMap<String, i64> {
        let mut sizes = BTreeMap::new();
        for row in snapshot["relations"].as_array().into_iter().flatten() {
            let (Some(schema), Some(name), Some(bytes)) = (
                row["schema"].as_str(),
                row["name"].as_str(),
                row["total_bytes"].as_i64(),
            ) else {
                continue;
            };
            if row["relkind"] != "r" {
                continue;
            }
            let table = if schema == "_timescaledb_internal" {
                "core.events".to_owned()
            } else {
                format!("{schema}.{name}")
            };
            *sizes.entry(table).or_default() += bytes;
        }
        sizes
    };
    let (before, after) = (sizes(before), sizes(after));
    let per_event = |bytes: i64| bytes as f64 / events.max(1) as f64;
    let mut tables = serde_json::Map::new();
    let mut total = 0;
    for (table, bytes) in &after {
        let grown = bytes - before.get(table).copied().unwrap_or(0);
        if grown != 0 {
            total += grown;
            tables.insert(
                table.clone(),
                json!({"bytes": grown, "per_event": per_event(grown)}),
            );
        }
    }
    json!({"bytes": total, "per_event": per_event(total), "tables": tables})
}

// Count decimal suffixes from the generator, independently of PostgreSQL
// tokenization and indexing. Only timed commands start with "echo synthetic".
pub(super) fn verify_probes(
    probes: &Value,
    commands: u64,
    journals: u64,
    prefill: u64,
    mixed: bool,
) -> Result<(), String> {
    let mut expected = [0_u64; 4];
    for n in 0..commands {
        let text = n.to_string();
        if (!mixed || n % 2 == 1) && text.starts_with("1234") {
            expected[0] += 1;
        }
        if text.len() > 2 && (text.starts_with("12") || text.starts_with("34")) {
            expected[2] += 1;
        }
    }
    for n in (0..journals).chain(0..prefill) {
        if n.to_string().starts_with("1234") {
            expected[1] += 1;
        }
    }
    let observations = probes["observations"]
        .as_array()
        .ok_or("missing query observations")?;
    if observations.len() != expected.len()
        || observations
            .iter()
            .zip(expected)
            .any(|(row, n)| row["matches"]["count"].as_u64() != Some(n))
    {
        return Err(format!(
            "protected query counts differ from the generator, expected {expected:?}"
        ));
    }
    Ok(())
}

pub(super) fn query_probes(cluster: &Cluster, out: &Path) -> Result<Value, String> {
    let mut observations = Vec::new();
    for (kind, shape, pattern) in [
        ("command", "prefix", "echo <-> synthetic <-> 1234:*"),
        (
            "journal",
            "prefix",
            "synthetic <-> café <-> record <-> 1234:*",
        ),
        ("command", "regex", "synthetic (12|34)[0-9]+( |$)"),
        ("journal", "regex", "café record (12|34)[0-9]+ "),
    ] {
        let predicate = if shape == "prefix" {
            "s.tsv @@ to_tsquery('simple', $1::text)"
        } else {
            "s.trigram AND s.text ~ $1::text"
        };
        let sql = format!(
            "SELECT count(DISTINCT s.event_id) FROM core.visible_search_text s WHERE {predicate}"
        );
        let literal = sql.replace("$1::text", &format!("'{pattern}'::text"));
        let prefix =
            "BEGIN READ ONLY; SET LOCAL ROLE sinex_reader; SET LOCAL sinex.grants='guarded'; ";
        let generic = query(
            cluster,
            &format!("{prefix}EXPLAIN (GENERIC_PLAN, FORMAT JSON) {sql}; ROLLBACK"),
        )?;
        let custom = query(
            cluster,
            &format!("{prefix}EXPLAIN (FORMAT JSON) {literal}; ROLLBACK"),
        )?;
        let mut samples = Vec::new();
        for _ in 0..3 {
            samples.push(query(
                cluster,
                &format!(
                    "{prefix}EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) {literal}; ROLLBACK"
                ),
            )?);
        }
        let count = query(
            cluster,
            &format!("{prefix}SELECT to_jsonb(matches) FROM ({literal}) matches; ROLLBACK"),
        )?;
        observations.push(
            json!({"kind": kind, "shape": shape, "pattern": pattern, "matches": count,
            "generic": generic, "custom": custom, "samples": samples}),
        );
    }
    let result = json!({"observations": observations,
        "scope": "Protected search-view word prefixes and trigram regex after consumer completion; planning is non-executing and latency uses read-only execution plans."});
    save(out, "query-probes.json", &result)?;
    Ok(result)
}

pub(super) fn socket_url(path: &Path) -> String {
    use std::os::unix::ffi::OsStrExt;
    let encoded: String = path
        .as_os_str()
        .as_bytes()
        .iter()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || b"/-_.~".contains(byte) {
                char::from(*byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect();
    format!("postgresql:///sinex?host={encoded}&user=sinex")
}

#[cfg(test)]
mod tests;
