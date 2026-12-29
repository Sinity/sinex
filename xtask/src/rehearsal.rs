//! Run only inside a disposable whole-state lab. PostgreSQL and the daemon
//! never see production sockets, configuration, tokens or ingress.
use crate::{Result, development};
use devkit::daemon::Daemon;
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    time::{Duration, Instant},
};

#[derive(clap::Args, Debug)]
pub(crate) struct Options {
    /// Prebuilt sinexd visible inside the lab.
    #[arg(long)]
    candidate: PathBuf,
}

pub(crate) fn execute(options: Options) -> ExitCode {
    let start = Instant::now();
    let result = run(&options).and_then(|report| {
        if start.elapsed() >= Duration::from_secs(300) {
            return Err("five-minute rehearsal budget exceeded".into());
        }
        Ok(report)
    });
    let seconds = start.elapsed().as_secs_f64();
    match result {
        Ok(ledger) => {
            println!("{ledger}");
            println!(
                "VERDICT PASS rehearse-upgrade {seconds:.3}s schema={}->{} upgrade_ms={} deployed_client={} candidate_reads=2",
                ledger["before"], ledger["after"], ledger["upgrade_ms"], ledger["deployed_client"]
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("VERDICT FAIL rehearse-upgrade {seconds:.3}s first_failure={error}");
            ExitCode::FAILURE
        }
    }
}

pub(crate) mod casts;

fn run(options: &Options) -> Result<Value> {
    with_snapshot("sinex", |dir, store| measure(options, dir, store))
}

fn with_snapshot(
    databases: &str,
    measure: impl FnOnce(&Path, &Path) -> Result<Value>,
) -> Result<Value> {
    if std::env::var_os("LAB_STATE").as_deref() != Some(std::ffi::OsStr::new("/lab")) {
        return Err("requires a Sinex lab".into());
    }
    let root = Path::new("/lab");
    let data = root.join("postgresql");
    let store = root.join("daemon/store");
    if !data.join("PG_VERSION").is_file() || data.join("postmaster.pid").exists() || !store.is_dir()
    {
        return Err("missing snapshot or postmaster still present".into());
    }
    let runtime = tempfile::tempdir_in("/tmp").map_err(|e| e.to_string())?;
    let dir = runtime.path();
    let log = dir.join("postgres.log");
    fs::write(
        dir.join("pg_hba.conf"),
        format!("local {databases} postgres,sinex trust\n"),
    )
    .map_err(|e| e.to_string())?;
    let config = format!(
        "{}\nhba_file='{}'\nunix_socket_directories='{}'\n",
        include_str!("rehearsal/postgres.conf"),
        dir.join("pg_hba.conf").display(),
        dir.display()
    );
    fs::write(dir.join("postgresql.conf"), config).map_err(|e| e.to_string())?;
    let control = || {
        let mut command = Command::new("pg_ctl");
        command.arg("-D").arg(&data).arg("-w");
        command
    };
    // labd owns the entire unit even if pg_ctl times out during recovery.
    checked(
        control()
            .arg("-l")
            .arg(&log)
            .arg("-o")
            .arg(format!("-c config_file={}/postgresql.conf", dir.display()))
            .arg("start"),
        "PostgreSQL recovery",
    )?;
    let measured = measure(dir, &store);
    let shutdown = checked(
        control().args(["-m", "fast", "stop"]),
        "PostgreSQL shutdown",
    );
    let result = finish(measured, shutdown.map(|_| ())).and_then(|mut ledger| {
        ledger["log"] = log_summary(BufReader::new(
            fs::File::open(log).map_err(|e| e.to_string())?,
        ))?;
        Ok(ledger)
    });
    finish(
        result,
        runtime
            .close()
            .map_err(|error| format!("lab scratch cleanup: {}", error.kind())),
    )
}

fn finish<T>(result: Result<T>, shutdown: Result) -> Result<T> {
    match (result, shutdown) {
        (Err(error), Err(stop)) => Err(format!("{error}; {stop}")),
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), _) | (_, Err(error)) => Err(error),
    }
}

fn checked(command: &mut Command, phase: &str) -> Result<Vec<u8>> {
    let output = command.output().map_err(|e| format!("{phase}: {e}"))?;
    if !output.status.success() {
        // SQL, plan literals and client output can contain private data.
        return Err(format!("{phase} ({})", output.status));
    }
    Ok(output.stdout)
}

fn sql(dir: &Path, query: &str, phase: &str) -> Result<Value> {
    sql_in(dir, "sinex", query, phase)
}

fn sql_in(dir: &Path, database: &str, query: &str, phase: &str) -> Result<Value> {
    let bytes = checked(
        Command::new("psql").arg("-h").arg(dir).args([
            "-X",
            "-U",
            "postgres",
            "-d",
            database,
            "-v",
            "ON_ERROR_STOP=1",
            "-qAtc",
            query,
        ]),
        phase,
    )?;
    serde_json::from_slice(&bytes).map_err(|e| format!("{phase} returned no usable result: {e}"))
}

fn measure(options: &Options, dir: &Path, store: &Path) -> Result<Value> {
    let before = sql(
        dir,
        include_str!("rehearsal/start.sql"),
        "installed schema and statistics",
    )?
    .as_u64()
    .ok_or("no installed schema")?;
    let database = format!("postgresql:///sinex?host={}&user=sinex", dir.display());
    let admin = |verb: &str| {
        checked(
            Command::new(&options.candidate).args(["admin", verb, "--database", &database]),
            verb,
        )
    };
    let started = Instant::now();
    admin("upgrade")?;
    let upgrade_ms = started.elapsed().as_millis();
    admin("schema")?;
    let after = sql(
        dir,
        "SELECT max(version) FROM sinex_schema.applied",
        "candidate schema",
    )?
    .as_u64()
    .ok_or("missing candidate version")?;
    if after < before {
        return Err("schema version regressed".into());
    }
    let deployed = clients(options, dir, store, &database, after)?;
    // The backend can outlive the client while finishing an in-flight
    // statement. Wait for PostgreSQL to acknowledge the disconnect.
    let drain = Instant::now();
    loop {
        let sessions = sql(
            dir,
            "SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid <> pg_backend_pid()",
            "client drain",
        )?;
        if sessions == 0 {
            break;
        }
        if drain.elapsed() >= Duration::from_secs(15) {
            return Err(format!("{sessions} client sessions remain"));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let stats = sql(
        dir,
        include_str!("rehearsal/ledger.sql"),
        "PostgreSQL ledger",
    )?;
    for field in ["statements", "io"] {
        if !stats[field]
            .as_array()
            .is_some_and(|values| !values.is_empty())
        {
            return Err(format!("empty PostgreSQL {field} ledger"));
        }
    }
    Ok(
        json!({"before":before,"after":after,"upgrade_ms":upgrade_ms,"postgres":stats,"deployed_client":deployed}),
    )
}

fn run_daemon<T>(
    binary: &Path,
    database: &str,
    store: &Path,
    dir: &Path,
    sources: Option<&Path>,
    run: impl FnOnce(&Path) -> Result<T>,
) -> Result<T> {
    let nats = devkit::nats::Server::start()?;
    let socket = dir.join("api.sock");
    let mut command = Command::new(binary);
    development::daemon_arguments(
        &mut command,
        database,
        store,
        nats.url(),
        dir,
        &socket,
        sources,
    );
    let mut daemon = Daemon::spawn(
        command
            .args(["--zone", "UTC"])
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )
    .map_err(|e| e.to_string())?;
    let started = Instant::now();
    while !development::ready(&socket) {
        if let Some(status) = daemon.try_wait().map_err(|e| e.to_string())? {
            return Err(format!("daemon exited before readiness ({status})"));
        }
        if started.elapsed() > Duration::from_secs(90) {
            return Err("daemon readiness timeout".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let result = run(&socket);
    let shutdown = daemon
        .stop(Instant::now() + Duration::from_secs(30))
        .map_err(|e| format!("daemon shutdown: {e}"))
        .and_then(|status| {
            if status.success() {
                Ok(())
            } else {
                Err(format!("daemon shutdown ({status})"))
            }
        });
    finish(result, shutdown)
}

fn clients(
    options: &Options,
    dir: &Path,
    store: &Path,
    database: &str,
    version: u64,
) -> Result<&'static str> {
    let token = dir.join("read.token");
    fs::write(
        &token,
        fs::read_to_string("/proc/sys/kernel/random/uuid").map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    run_daemon(&options.candidate, database, store, dir, None, |socket| {
        let request = |client: &Path, verb: &str| {
            Command::new(client)
                .args([
                    verb,
                    "--json",
                    "--deadline",
                    "60000",
                    "--endpoint",
                    &format!("unix:{}", socket.display()),
                    "--token-file",
                ])
                .arg(&token)
                .output()
                .map_err(|e| format!("{verb}: {e}"))
        };
        let installed = Path::new("/run/current-system/sw/bin/sinexctl");
        let candidate = options.candidate.with_file_name("sinexctl");
        let status = request(installed, "status")?;
        let reply: Value = serde_json::from_slice(&status.stdout)
            .map_err(|e| format!("invalid deployed status: {e}"))?;
        let deployed = if status.status.success() {
            validate_read("status", &reply, version)?;
            "compatible"
        } else if status.status.code() == Some(6)
            && protocol_refusal(&reply)
            && installed.canonicalize().map_err(|e| e.to_string())?
                != candidate.canonicalize().map_err(|e| e.to_string())?
        {
            "restart_required"
        } else {
            return Err(format!("deployed status ({})", status.status));
        };
        for verb in ["status", "analysis-catalog"] {
            let output = request(&candidate, verb)?;
            if !output.status.success() {
                return Err(format!("candidate {verb} ({})", output.status));
            }
            let value: Value = serde_json::from_slice(&output.stdout)
                .map_err(|e| format!("invalid {verb} response: {e}"))?;
            validate_read(verb, &value, version)?;
        }
        Ok(deployed)
    })
}

// A stale client can also synthesize daemon_protocol_mismatch when it
// cannot decode a response. Only the server's explicit refusal names both
// builds and tells the operator to reconnect.
fn protocol_refusal(reply: &Value) -> bool {
    let error = &reply["daemon"]["error"];
    error["kind"] == "not_running"
        && error["code"] == "daemon_protocol_mismatch"
        && error["message"].as_str().is_some_and(|m| {
            m.starts_with("this client (build ")
                && m.contains("another protocol than the daemon (build ")
                && m.contains("start the client again")
        })
}

fn validate_read(verb: &str, value: &Value, version: u64) -> Result {
    let complete = match verb {
        "status" => value["schema_version"] == version && value["writer"] == true,
        "analysis-catalog" => {
            value["outcome"] == "ok"
                && value["value"]["metrics"]
                    .as_array()
                    .is_some_and(|rows| !rows.is_empty())
        }
        _ => false,
    };
    if !complete || value.get("error").is_some() || value["daemon"].get("error").is_some() {
        return Err(format!("incomplete client response for {verb}"));
    }
    Ok(())
}

fn log_summary(reader: impl BufRead) -> Result<Value> {
    let mut plans = 0;
    let mut waits = 0;
    let mut nodes = std::collections::BTreeMap::<String, u64>::new();
    for line in reader.lines() {
        let line = line.map_err(|e| e.to_string())?;
        if line.contains("duration:") && line.ends_with("plan:") {
            plans += 1;
        }
        if line.contains("still waiting for") {
            waits += 1;
        }
        if let Some(node) = line
            .trim()
            .strip_prefix("\"Node Type\": \"")
            .and_then(|s| s.split_once('"'))
        {
            *nodes.entry(node.0.to_owned()).or_default() += 1;
        }
    }
    Ok(json!({"plans":plans,"nodes":nodes,"lock_waits_over_50ms":waits}))
}

#[cfg(test)]
mod tests;
