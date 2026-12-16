//! Run only inside a disposable whole-state lab. PostgreSQL and the daemon
//! never see production sockets, configuration, tokens or ingress.
use crate::{Result, development};
use devkit::process::Process;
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
    /// Installed client for the wire compatibility check.
    #[arg(long, default_value = "/run/current-system/sw/bin/sinexctl")]
    client: PathBuf,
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
                "VERDICT PASS rehearse-upgrade {seconds:.3}s schema={} upgrade_ms={} client_reads=2",
                ledger["after"], ledger["upgrade_ms"]
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("VERDICT FAIL rehearse-upgrade {seconds:.3}s first_failure={error}");
            ExitCode::FAILURE
        }
    }
}

fn run(options: &Options) -> Result<Value> {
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
        "local sinex postgres,sinex trust\n",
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
    let measured = measure(options, dir, &store);
    let shutdown = checked(
        control().args(["-m", "fast", "stop"]),
        "PostgreSQL shutdown",
    );
    let mut ledger = measured?;
    shutdown?;
    ledger["log"] = log_summary(BufReader::new(
        fs::File::open(log).map_err(|e| e.to_string())?,
    ))?;
    Ok(ledger)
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
    let bytes = checked(
        Command::new("psql").arg("-h").arg(dir).args([
            "-X",
            "-U",
            "postgres",
            "-d",
            "sinex",
            "-v",
            "ON_ERROR_STOP=1",
            "-qAtc",
            query,
        ]),
        phase,
    )?;
    serde_json::from_slice(&bytes).map_err(|_| format!("{phase} returned no usable result"))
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
    clients(options, dir, store, &database, after)?;
    let stats = sql(
        dir,
        include_str!("rehearsal/ledger.sql"),
        "PostgreSQL ledger",
    )?;
    if !stats["statements"].is_array() || !stats["io"].is_array() || stats["sessions"] != 0 {
        return Err("incomplete ledger or client sessions remain".into());
    }
    Ok(json!({"before":before,"after":after,"upgrade_ms":upgrade_ms,"postgres":stats}))
}

fn clients(options: &Options, dir: &Path, store: &Path, database: &str, version: u64) -> Result {
    let nats = devkit::nats::Server::start()?;
    let socket = dir.join("api.sock");
    let token = dir.join("read.token");
    fs::write(
        &token,
        fs::read_to_string("/proc/sys/kernel/random/uuid").map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    let mut command = Command::new(&options.candidate);
    development::daemon_arguments(
        &mut command,
        database,
        store,
        nats.url(),
        dir,
        &socket,
        None,
    );
    let mut daemon = Process::start(
        command
            .args(["--zone", "UTC"])
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )?;
    let started = Instant::now();
    while !development::ready(&socket) {
        if let Some(status) = daemon.poll()? {
            return Err(format!("candidate exited before readiness ({status})"));
        }
        if started.elapsed() > Duration::from_secs(90) {
            return Err("candidate readiness timeout".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    for verb in ["status", "analysis-catalog"] {
        let bytes = checked(
            Command::new(&options.client)
                .args([
                    verb,
                    "--json",
                    "--deadline",
                    "60000",
                    "--endpoint",
                    &format!("unix:{}", socket.display()),
                    "--token-file",
                ])
                .arg(&token),
            verb,
        )?;
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|_| format!("invalid {verb} response"))?;
        validate_read(verb, &value, version)?;
    }
    if daemon.poll()?.is_some() {
        return Err("candidate exited during client checks".into());
    }
    daemon.stop()
}

fn validate_read(verb: &str, value: &Value, version: u64) -> Result {
    let complete = match verb {
        "status" => value["schema_version"] == version && value["writer"] == true,
        "analysis-catalog" => value["metrics"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty()),
        _ => false,
    };
    if !complete || value.get("error").is_some() || value["daemon"].get("error").is_some() {
        return Err(format!("incomplete deployed client response for {verb}"));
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
