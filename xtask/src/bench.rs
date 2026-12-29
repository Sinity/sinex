//! `xtask bench`: staging and derivation measured on a fixed sample of the
//! operator's real inputs instead of all of them.
//!
//! The inputs are listed, one per line, in `sources.tsv` under the benchmark
//! root (`--root`, `SINEX_BENCH_HOME`, or `sinex/bench` in the XDG data
//! directory; operator data never enters Git):
//!
//! ```text
//! format <TAB> path <TAB> files|whole
//! ```
//!
//! A `files` input is a directory whose files stand alone (a day of casts, a
//! log directory): the sample takes a stratified subset of its files. A
//! `whole` input must stay intact (an export with its own layout, a SQLite
//! database, an archive): the sample takes all of it. Each input's format is a
//! stratum.
//!
//! `bench sample` writes the manifest. `bench run` copies the sample once,
//! starts its own PostgreSQL with TimescaleDB (under the root for `disk`, on
//! /dev/shm for `memory`), stages each input separately with a memory cap
//! (one process per input, so each has its own peak memory), runs every
//! derivation once, and records periodic host-load observations. Each stage
//! and derivation process runs through devkit's measurement, in a systemd
//! unit with the memory cap whose peak memory, CPU time and bytes read and
//! written are kept with its result. Failed commands remain in the output,
//! but only complete runs enter benchmark history, under `completed-stage`.
//! Disposable copies of inputs, binaries, and stores live inside the run
//! directory until the processes using them stop. Logs and measurements stay.
//! Every process that reads the sample holds the root's lock.
//!
//! Generated scenarios share the same isolated cluster, input generation,
//! consumer measurements and devkit result history.
mod backup;
mod catchup;
mod inputs;
use inputs::Mix;
pub(crate) mod measurements;
mod root;

use devkit::bench::{self, Candidate, Limit, LoadMonitor, Manifest, Process};
use devkit::history::Store;
use root::{Root, RootArg};
use serde_json::{Value, json};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Debug, clap::Subcommand)]
pub enum Bench {
    /// Draw the sample from `sources.tsv` and write its manifest.
    Sample {
        /// Target size per `files` input, in MB.
        #[arg(long, default_value_t = 400)]
        mb: u64,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[command(flatten)]
        root: RootArg,
    },
    /// Stage and derive over the sample, and record it.
    Run {
        /// Host component of sampled lake paths and identity for the staged inputs.
        #[arg(long, default_value = "bench")]
        host: String,
        /// `disk` puts PostgreSQL and the content store under the root;
        /// `memory` puts them in /dev/shm.
        #[arg(long, default_value = "disk", value_parser = ["disk", "memory"])]
        storage: String,
        /// Memory cap per stage process (systemd `MemoryMax`). A stage that
        /// exceeds it is killed and reported, not the desktop.
        #[arg(long, default_value = "6G")]
        memory_max: String,
        #[command(flatten)]
        root: RootArg,
    },
    /// Admit generated inputs, optionally alongside live consumers.
    Admit {
        #[command(flatten)]
        options: Generated,
        #[arg(long)]
        concurrent: bool,
    },
    /// Measure protected queries after the search reader catches up.
    Query(Generated),
    /// Prepare a backup of the generated population and restore it from scratch.
    Backup(Generated),
    /// Exercise repeats, an archived reading read again, known-field replacements and derivations.
    Catchup {
        #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u64).range(1..))]
        events: u64,
        /// Parent directory for kept run artifacts, instead of the root's.
        #[arg(long)]
        output: Option<PathBuf>,
        #[command(flatten)]
        root: RootArg,
    },
    #[command(flatten)]
    Shared(devkit::cli::Bench),
}

pub fn execute(command: Bench) -> ExitCode {
    let result = match command {
        Bench::Sample { mb, seed, root } => root
            .resolve()
            .and_then(|root| sample(&root, mb * 1_000_000, seed)),
        Bench::Run {
            host,
            storage,
            memory_max,
            root,
        } => root
            .resolve()
            .and_then(|root| run(&root, &storage, &memory_max, &host)),
        Bench::Admit {
            options,
            concurrent,
        } => generated(options, Scenario::Admit { concurrent }),
        Bench::Query(options) => generated(options, Scenario::Query),
        Bench::Backup(options) => generated(options, Scenario::Backup),
        Bench::Catchup {
            events,
            output,
            root,
        } => match output {
            Some(parent) => Ok(parent),
            None => root.resolve().map(|root| root.results()),
        }
        .and_then(|parent| catchup::run(events, &parent)),
        Bench::Shared(b) => return devkit::cli::bench("sinex", b),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("bench: {e}");
            ExitCode::FAILURE
        }
    }
}

struct Input {
    format: String,
    path: PathBuf,
    whole: bool,
    /// The input's directory under the sample home: its format, numbered
    /// when a format is listed more than once.
    label: String,
}

fn inputs(root: &Root) -> Result<Vec<Input>, String> {
    let path = root.sources();
    let text = fs::read_to_string(&path).map_err(|e| {
        format!(
            "{}: {e} (one `format<TAB>path<TAB>files|whole` per line)",
            path.display()
        )
    })?;
    let mut out: Vec<Input> = Vec::new();
    for line in text.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = line.split('\t').collect();
        let [format, path, mode] = f[..] else {
            return Err(format!("{}: bad line `{line}`", path.display()));
        };
        let whole = match mode {
            "whole" => true,
            "files" => false,
            other => return Err(format!("mode is files or whole, not {other}")),
        };
        let n = out.iter().filter(|i| i.format == format).count();
        out.push(Input {
            format: format.into(),
            path: PathBuf::from(path),
            whole,
            label: if n == 0 {
                format.into()
            } else {
                format!("{format}-{n}")
            },
        });
    }
    Ok(out)
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let Ok(kind) = e.file_type() else { continue };
        if kind.is_dir() {
            walk(&e.path(), out);
        } else if kind.is_file() {
            out.push(e.path());
        }
    }
}

/// An input's files, placed under `<label>/` (a single-file input keeps
/// its file name).
fn files_of(input: &Input) -> Vec<Candidate> {
    let mut files = Vec::new();
    if input.path.is_file() {
        files.push(input.path.clone());
    } else {
        walk(&input.path, &mut files);
    }
    files
        .into_iter()
        .filter_map(|path| {
            let size = fs::metadata(&path).ok()?.len();
            let rel = if input.path.is_file() {
                PathBuf::from(path.file_name()?)
            } else {
                path.strip_prefix(&input.path).ok()?.to_path_buf()
            };
            Some(Candidate {
                rel: Path::new(&input.label).join(rel),
                path,
                stratum: input.label.clone(),
                size,
                group: None,
            })
        })
        .collect()
}

/// Where an input's sample is handed to `--read`.
fn source_path(home: &Path, input: &Input) -> PathBuf {
    let dir = home.join(&input.label);
    if input.path.is_file() {
        dir.join(input.path.file_name().unwrap_or_default())
    } else {
        dir
    }
}

fn sample(root: &Root, per_input: u64, seed: u64) -> Result<(), String> {
    let mut all = Vec::new();
    let mut chosen = Vec::new();
    for input in inputs(root)? {
        let files = files_of(&input);
        if input.whole {
            chosen.extend(files.iter().cloned());
        } else {
            chosen.extend(bench::select(&files, per_input, seed));
        }
        all.extend(files);
    }
    let manifest = Manifest::build("sinex", &all, &chosen, per_input, seed)
        .map_err(|e| format!("hash the sample: {e}"))?;
    let path = root.manifest();
    manifest
        .write(&path)
        .map_err(|e| format!("write {}: {e}", path.display()))?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "manifest": path,
            "id": manifest.id(),
            "files": manifest.entries.len(),
            "representativeness": manifest.representativeness(),
        }))
        .unwrap_or_default()
    );
    Ok(())
}

fn sinexd_binary(out: &Path) -> Result<PathBuf, String> {
    sinexd_binary_measured(out, false).map(|(binary, _)| binary)
}

/// Build this checkout's schema tool, which creates the schema it declares.
fn schema_tool() -> Result<PathBuf, String> {
    let target = env::current_dir()
        .map_err(|e| e.to_string())?
        .join("target/bench");
    let schema = devkit::cargo_command()
        .args(["build", "--locked", "-p", "sinex-schema"])
        .env("CARGO_TARGET_DIR", &target)
        .status()
        .map_err(|e| e.to_string())?;
    if !schema.success() {
        return Err("building benchmark schema tool failed".into());
    }
    Ok(target.join("debug/sinex-schema"))
}

fn sinexd_binary_measured(out: &Path, client: bool) -> Result<(PathBuf, Value), String> {
    let root = env::current_dir().map_err(|e| e.to_string())?;
    let target = root.join("target/bench");
    let schema_started = Instant::now();
    // A benchmark must compile against this checkout's declarations, even
    // when another checkout is building a different schema at the same time.
    let mut compiler = Cluster::start(&out.join("cp"), false, &[])?;
    let tool = schema_tool()?;
    let applied = Command::new(&tool)
        .arg("apply")
        .arg(compiler.url())
        .output()
        .map_err(|e| e.to_string())?;
    fs::write(out.join("compiler-schema.stdout"), &applied.stdout).map_err(|e| e.to_string())?;
    fs::write(out.join("compiler-schema.stderr"), &applied.stderr).map_err(|e| e.to_string())?;
    if !applied.status.success() {
        return Err("applying benchmark compiler schema failed".into());
    }
    let compiler_schema = measurements::query(&compiler,
        "SELECT json_build_object('version',(SELECT max(version) FROM sinex_schema.applied),
        'live_key_type',(SELECT data_type FROM information_schema.columns WHERE table_schema='core' AND table_name='live_equivalence' AND column_name='equivalence_key'))")?;
    measurements::save(out, "compiler-schema.json", &compiler_schema)?;
    let schema_setup_s = schema_started.elapsed().as_secs_f64();
    let compile_started = Instant::now();
    let mut build = devkit::cargo_command();
    build.args(["build", "--locked", "--release", "-p", "sinexd"]);
    if client {
        build.args(["-p", "sinexctl"]);
    }
    let built = build
        .env("CARGO_TARGET_DIR", &target)
        .env(
            "DATABASE_URL",
            crate::database::checked_url(&compiler.url()),
        )
        .status()
        .map_err(|e| e.to_string())?;
    if !built.success() {
        return Err("building sinexd failed".into());
    }
    let compile_s = compile_started.elapsed().as_secs_f64();
    let schema_teardown_s = compiler.stop()?;
    Ok((
        target.join("release/sinexd"),
        json!({
            "compile_s": compile_s, "schema_setup_s": schema_setup_s,
            "schema_teardown_s": schema_teardown_s, "compiler_schema": compiler_schema,
            "target": target,
        }),
    ))
}

/// A throwaway PostgreSQL cluster for one bench run. Keep its log after shutdown.
struct Cluster {
    data: PathBuf,
    /// Apart from `data`: a run's directory can be deeper than the 107 bytes
    /// a Unix socket path may have.
    socket: tempfile::TempDir,
    stopped: bool,
}

impl Cluster {
    /// Start a cluster with the deployment's settings (`nix/module.nix`),
    /// then `settings` (`name=value`) over them.
    fn start(dir: &Path, fsync: bool, settings: &[String]) -> Result<Cluster, String> {
        let data = dir.join("data");
        fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        let shared_memory = Path::new("/dev/shm");
        let base = if shared_memory.is_dir() {
            shared_memory.to_path_buf()
        } else {
            env::temp_dir()
        };
        let socket = tempfile::Builder::new()
            .prefix("sinex-pg-")
            .tempdir_in(base)
            .map_err(|e| format!("socket directory: {e}"))?;
        let ok = Command::new("initdb")
            .args([
                "--no-sync",
                "--no-locale",
                "--auth=trust",
                "-U",
                "sinex",
                "-D",
            ])
            .arg(&data)
            .stdout(std::process::Stdio::null())
            .status()
            .map_err(|e| format!("initdb: {e}"))?
            .success();
        if !ok {
            return Err("initdb failed".into());
        }
        let mut configuration = measurements::postgres_configuration(fsync, settings)?;
        let directory = format!(
            "\"{}\"",
            socket.path().to_string_lossy().replace('"', "\"\"")
        );
        configuration.push_str(&format!(
            "listen_addresses = ''\nunix_socket_directories = '{}'\n",
            directory.replace('\\', "\\\\").replace('\'', "''")
        ));
        fs::write(data.join("postgresql.auto.conf"), configuration).map_err(|e| e.to_string())?;
        // pg_ctl can time out while the server continues starting.
        let cluster = Cluster {
            data,
            socket,
            stopped: false,
        };
        let ok = Command::new("pg_ctl")
            .arg("-D")
            .arg(&cluster.data)
            .arg("-l")
            .arg(dir.join("log"))
            .args(["-w", "start"])
            .stdout(std::process::Stdio::null())
            .status()
            .map_err(|e| format!("pg_ctl: {e}"))?
            .success();
        if !ok {
            return Err(format!(
                "PostgreSQL did not start; see {}",
                dir.join("log").display()
            ));
        }
        let ok = Command::new("createdb")
            .arg("-h")
            .arg(cluster.socket.path())
            .args(["-U", "sinex", "sinex"])
            .status()
            .map_err(|e| e.to_string())?
            .success();
        if !ok {
            return Err("createdb failed".into());
        }
        Ok(cluster)
    }

    fn stop(&mut self) -> Result<f64, String> {
        if self.stopped {
            return Ok(0.0);
        }
        let started = Instant::now();
        // A checkpoint may outlast a fast shutdown. Disposable databases can
        // stop immediately rather than leave their server holding the job.
        // Immediate shutdown can still wait for an in-flight disk operation.
        for (mode, wait) in [("fast", "60"), ("immediate", "120")] {
            let output = Command::new("pg_ctl")
                .arg("-D")
                .arg(&self.data)
                .args(["-m", mode, "-w", "-t", wait, "stop"])
                .output()
                .map_err(|e| e.to_string())?;
            let stopped = output.status.success()
                || Command::new("pg_ctl")
                    .arg("-D")
                    .arg(&self.data)
                    .arg("status")
                    .stdout(std::process::Stdio::null())
                    .status()
                    .map_err(|e| e.to_string())?
                    .code()
                    == Some(3);
            if stopped {
                self.stopped = true;
                let shutdown_s = started.elapsed().as_secs_f64();
                fs::remove_dir_all(&self.data).map_err(|error| {
                    format!("remove benchmark database {}: {error}", self.data.display())
                })?;
                return Ok(shutdown_s);
            }
            eprintln!(
                "benchmark PostgreSQL {mode} shutdown: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Err("benchmark PostgreSQL did not stop after immediate shutdown".into())
    }

    fn url(&self) -> String {
        measurements::socket_url(self.socket.path())
    }

    /// Run `sql` in the bench database and return its unaligned output.
    fn psql(&self, sql: &str) -> Option<String> {
        let out = Command::new("psql")
            .arg("-h")
            .arg(self.socket.path())
            .args(["-U", "sinex", "-v", "ON_ERROR_STOP=1", "-Atc", sql, "sinex"])
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
    }

    fn database_mb(&self) -> Option<f64> {
        let out = Command::new("psql")
            .arg("-h")
            .arg(self.socket.path())
            .args([
                "-U",
                "sinex",
                "-Atc",
                "select pg_database_size('sinex')",
                "sinex",
            ])
            .output()
            .ok()?;
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse::<f64>()
            .ok()
            .map(|b| b / 1e6)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if !self.stopped
            && let Err(error) = self.stop()
        {
            eprintln!("{error}");
        }
    }
}

/// Runs `sinexd <args>` on the sample, holding the root's lock, under a memory
/// cap, and returns the JSON it prints.
fn sinexd(
    root: &Root,
    binary: &Path,
    memory_max: &str,
    args: &[&std::ffi::OsStr],
) -> Result<Value, String> {
    let process = Process::new("flock").arg("-o").arg(root.lock()).arg(binary);
    sinexd_measured(process, memory_max, args, None)
}

/// Runs `sinexd <args>` on generated input and keeps what it prints in `out`.
fn sinexd_recorded(
    binary: &Path,
    memory_max: &str,
    args: &[&std::ffi::OsStr],
    out: &Path,
) -> Result<Value, String> {
    sinexd_measured(Process::new(binary), memory_max, args, Some(out))
}

fn sinexd_measured(
    process: Process,
    memory_max: &str,
    args: &[&std::ffi::OsStr],
    out: Option<&Path>,
) -> Result<Value, String> {
    let process = process.arg("--report-timings").args(args);
    let measured = bench::measure(&process, &Limit::memory(memory_max))?;
    if let Some(out) = out {
        fs::write(out.join("stage.stdout"), &measured.stdout).map_err(|e| e.to_string())?;
        fs::write(out.join("stage.stderr"), &measured.stderr).map_err(|e| e.to_string())?;
    }
    let parsed = serde_json::from_slice::<Value>(&measured.stdout).ok();
    match parsed {
        Some(mut v) if measured.succeeded() => {
            if let Some(object) = v.as_object_mut() {
                object.insert("measured".into(), measured.to_json());
            }
            Ok(v)
        }
        _ => Err(format!(
            "{}: {}",
            measured.to_json(),
            measured.last_error_line()
        )),
    }
}

/// Bytes free in the filesystem holding `path`.
fn available(path: &Path) -> Option<u64> {
    let out = Command::new("df")
        .args(["--output=avail", "-B1"])
        .arg(path)
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .nth(1)?
        .trim()
        .parse()
        .ok()
}

fn dir_mb(path: &Path) -> f64 {
    let mut files = Vec::new();
    walk(path, &mut files);
    files
        .iter()
        .filter_map(|f| fs::metadata(f).ok())
        .map(|m| m.len())
        .sum::<u64>() as f64
        / 1e6
}

/// An empty output directory for one run: under the root for `disk`, in /dev/shm
/// for `memory` when it has room for about four times `input_bytes`.
fn output_dir(root: &Root, storage: &str, input_bytes: u64) -> Result<PathBuf, String> {
    let out = match storage {
        "disk" => root.results(),
        "memory" => PathBuf::from("/dev/shm/sinex-bench"),
        other => return Err(format!("storage is disk or memory, not {other}")),
    };
    // The database and content store take a few times the input; filling
    // /dev/shm would push the desktop into swap.
    if storage == "memory"
        && available(Path::new("/dev/shm")).is_some_and(|free| free < input_bytes * 4)
    {
        return Err(format!(
            "/dev/shm has less than four times the input ({:.0} MB) free; use --storage disk",
            input_bytes as f64 / 1e6
        ));
    }
    let out = measurements::run_directory(&out)?;
    Ok(out)
}

fn apply_schema(binary: &Path, url: &str) -> Result<(), String> {
    let schema = Command::new(binary)
        .args(["admin", "schema", "--database", url])
        .output()
        .map_err(|e| e.to_string())?;
    if !schema.status.success() {
        return Err(format!(
            "sinexd admin schema: {}",
            String::from_utf8_lossy(&schema.stderr)
        ));
    }
    Ok(())
}

#[derive(Debug, clap::Args)]
pub struct Generated {
    #[arg(long, default_value_t = 1_000_000, value_parser = clap::value_parser!(u64).range(1..))]
    events: u64,
    /// `disk` or `memory`, as for `run`.
    #[arg(long, default_value = "disk", value_parser = ["disk", "memory"])]
    storage: String,
    #[arg(long, default_value = "6G")]
    memory_max: String,
    /// A PostgreSQL setting over the deployment's, `name=value`;
    /// repeatable. Recorded with the run.
    #[arg(long = "postgres")]
    settings: Vec<String>,
    /// Parent directory for kept run artifacts, instead of the root's.
    #[arg(long)]
    output: Option<PathBuf>,
    #[command(flatten)]
    root: RootArg,
    /// Check that an older sinexd refuses the resulting schema.
    #[arg(long)]
    older_binary: Option<PathBuf>,
    /// Populate and consume this many live keyed journal events before measurement.
    #[arg(long, default_value_t = 0)]
    prefill_keys: u64,
    /// Relative counts of commands, journal entries, netflows and editor reports.
    #[arg(long, value_delimiter = ',', default_value = "1,0,0,0")]
    mix: Vec<u32>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Admit { concurrent: bool },
    Query,
    Backup,
}

fn generated(options: Generated, scenario: Scenario) -> Result<(), String> {
    let Generated {
        events,
        storage,
        memory_max,
        settings,
        output,
        root,
        older_binary,
        prefill_keys,
        mix,
    } = options;
    let mix = Mix::from_weights(events, &mix)?;
    let mixed = mix.mixed();
    let consumers = !matches!(scenario, Scenario::Admit { concurrent: false });
    let workload = match scenario {
        Scenario::Admit { concurrent: false } => "admit",
        Scenario::Admit { concurrent: true } => "admit-concurrent",
        Scenario::Query => "query",
        Scenario::Backup => "backup",
    };
    let out = match output {
        Some(parent) => measurements::run_directory(&parent)?,
        None => output_dir(
            &root.resolve()?,
            &storage,
            events.saturating_mul(if mixed { 1024 } else { 48 }),
        )?,
    };
    if bench::storage_of(&out) != storage {
        return Err(format!(
            "--storage {storage} does not match output directory {} ({})",
            out.display(),
            bench::storage_of(&out)
        ));
    }
    if storage == "memory"
        && available(&out).is_some_and(|free| {
            free < events
                .saturating_add(prefill_keys)
                .saturating_mul(if mixed { 4096 } else { 192 })
        })
    {
        return Err(
            "insufficient memory-filesystem space for the generated workload; use --storage disk"
                .into(),
        );
    }
    let harness_started_unix_s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_secs_f64();
    let build = Instant::now();
    let (built_binary, build_times) = sinexd_binary_measured(&out, scenario == Scenario::Backup)?;
    let build_s = build.elapsed().as_secs_f64();
    let work = tempfile::tempdir_in(&out).map_err(|error| error.to_string())?;
    let binary = work.path().join("sinexd");
    fs::copy(&built_binary, &binary).map_err(|e| e.to_string())?;
    if scenario == Scenario::Backup {
        fs::copy(
            built_binary.with_file_name("sinexctl"),
            work.path().join("sinexctl"),
        )
        .map_err(|e| e.to_string())?;
    }
    let setup = Instant::now();
    let mut digest = blake3::Hasher::new();
    let inputs = mix.generate(work.path())?;
    for input in &inputs {
        measurements::hash_input(&mut digest, input)?;
    }
    let mut cluster = Cluster::start(&out.join("pg"), storage == "disk", &settings)?;
    let url = cluster.url();
    apply_schema(&binary, &url)?;
    if let Some(older) = older_binary {
        let output = Command::new(older)
            .args(["admin", "schema", "--database", &url])
            .output()
            .map_err(|e| e.to_string())?;
        fs::write(out.join("older-binary.stderr"), &output.stderr).map_err(|e| e.to_string())?;
        let error = String::from_utf8_lossy(&output.stderr);
        if output.status.success()
            || !error.contains("database is at schema version")
            || !error.contains("this build declares version")
        {
            return Err("older binary did not refuse the new schema with a version error".into());
        }
    }
    cluster
        .psql("CREATE EXTENSION pg_stat_statements")
        .ok_or("pg_stat_statements is not available")?;
    if prefill_keys > 0 {
        let prefill = out.join("prefill");
        fs::create_dir(&prefill).map_err(|e| e.to_string())?;
        let prefill_input = work.path().join("prefill");
        fs::create_dir(&prefill_input).map_err(|error| error.to_string())?;
        let input = inputs::journal_input(&prefill_input, prefill_keys, "prefill")?;
        measurements::hash_input(&mut digest, &input)?;
        measurements::with_consumers(
            &binary,
            &cluster,
            &out,
            work.path(),
            &[input],
            measurements::ConsumerCounts::all_new(prefill_keys),
            &memory_max,
        )?;
        for name in [
            "daemon.log",
            "nats.log",
            "sources.json",
            "consumer-positions.json",
            "nats.json",
        ] {
            fs::rename(out.join(name), prefill.join(name)).map_err(|e| e.to_string())?;
        }
        measurements::save(
            &prefill,
            "before-measurement.json",
            &measurements::snapshot(&cluster)?,
        )?;
    }
    let input_digest = digest.finalize().to_hex().to_string();
    let effective = measurements::settings(&cluster)?;
    measurements::save(&out, "settings.json", &effective)?;
    measurements::save(&out, "environment.json", &measurements::environment(&out))?;
    let setup_s = setup.elapsed().as_secs_f64();
    cluster
        .psql("SELECT pg_stat_statements_reset()")
        .ok_or("resetting statement statistics failed")?;
    let before = measurements::snapshot(&cluster)?;
    measurements::save(&out, "before.json", &before)?;
    let load = LoadMonitor::start()?;
    let started = Instant::now();
    let execution = if consumers {
        measurements::with_consumers(
            &binary,
            &cluster,
            &out,
            work.path(),
            &inputs,
            measurements::ConsumerCounts {
                backup: scenario == Scenario::Backup,
                ..measurements::ConsumerCounts::all_new(
                    events
                        .checked_add(prefill_keys)
                        .ok_or("event count overflow")?,
                )
            },
            &memory_max,
        )
    } else {
        let store = work.path().join("store");
        let mut args: Vec<std::ffi::OsString> = ["admin", "stage", "--database", &url, "--store"]
            .into_iter()
            .map(Into::into)
            .collect();
        args.push(store.into_os_string());
        args.extend(["--host".into(), "bench".into()]);
        // One parser per path, in the order the paths are given.
        for input in &inputs {
            args.push(input.path.clone().into_os_string());
        }
        for input in &inputs {
            args.extend(["--parser".into(), input.format.into()]);
        }
        let args: Vec<_> = args.iter().map(|s| s.as_os_str()).collect();
        sinexd_recorded(&binary, &memory_max, &args, &out)
    };
    let execution_s = started.elapsed().as_secs_f64();
    let load = load.finish()?;
    let statements = measurements::statements(&cluster)?;
    let after = measurements::snapshot(&cluster)?;
    measurements::save(&out, "statements.json", &statements)?;
    measurements::save(&out, "after.json", &after)?;
    measurements::save(&out, "load.json", &load.to_json())?;
    let result = match execution {
        Ok(result) => result,
        Err(error) => {
            measurements::save(
                &out,
                "failure.json",
                &json!({"error": error, "build_s": build_s, "setup_s": setup_s, "execution_s": execution_s}),
            )?;
            return Err(format!("{error}; artifacts: {}", out.display()));
        }
    };
    measurements::save(&out, "result.json", &result)?;
    let stages = measurements::stage_summary(&out)?;
    let totals = if result["sources"].is_object() {
        measurements::source_totals(&result)
    } else {
        stages["admission"]["totals"].clone()
    };
    let mut correctness = measurements::correctness(
        &cluster,
        events
            .checked_add(prefill_keys)
            .ok_or("event count overflow")?,
    )?;
    let commands = mix.commands;
    let location_rows = mix.flows + mix.editor + if mixed { commands.div_ceil(2) } else { 0 };
    let keyed_rows = events
        .checked_add(prefill_keys)
        .and_then(|n| n.checked_sub(location_rows))
        .ok_or("key count overflow")?;
    correctness["expected_live_equivalence_rows"] = json!(keyed_rows);
    correctness["expected_live_location_rows"] = json!(location_rows);
    correctness["key_counts_match"] = json!(
        correctness["live_equivalence_rows"].as_u64() == Some(keyed_rows)
            && correctness["live_location_rows"].as_u64() == Some(location_rows)
    );
    correctness["mix_matches"] = json!(mix.matches(&correctness["event_types"], prefill_keys));
    let complete = correctness["complete"] == true
        && correctness["mix_matches"] == true
        && correctness["key_counts_match"] == true
        && (consumers || totals["admitted"].as_u64() == Some(events));
    let batches = totals["batches"].as_u64();
    let syncs = measurements::wal_delta(&before, &after, "wal_sync");
    let syncs_per_batch = syncs
        .zip(stages["admission"]["totals"]["batches"].as_u64())
        .filter(|&(_, batches)| batches > 0)
        .map(|(syncs, batches)| syncs as f64 / batches as f64);
    let rate = |n: u64, field: &str| {
        result["consumers"][field]
            .as_f64()
            .filter(|&time| time > 0.)
            .map(|time| n as f64 / time)
    };
    // Prefill and generated journal inputs each start with an empty message.
    let searchable = commands + mix.journals.saturating_sub(1);
    let normalized = measurements::normalize_statements(&statements, batches);
    measurements::save(&out, "statements-per-batch.json", &normalized)?;
    let mut metrics = json!({
        "harness_started_unix_s": harness_started_unix_s,
        "scenario": workload, "input_digest": input_digest,
        "events": events, "prefill_keys": prefill_keys, "offered": totals["events_offered"],
        "admitted": correctness["events"].as_u64().and_then(|n| n.checked_sub(prefill_keys)), "batches": batches,
        "build_s": build_s, "build": build_times, "setup_s": setup_s, "execution_s": execution_s,
        "wall_s": totals["wall_s"], "admission_s": totals["admission_s"],
        "admission_wall_s": if consumers { &result["consumers"]["admission_s"] } else { &totals["wall_s"] },
        "admission_service_s": stages["admission"]["totals"]["service_s"],
        "writer_queue_s": stages["admission"]["totals"]["queue_s"],
        "commit_s": stages["admission"]["totals"]["commit_s"],
        "parse_s": totals["parse_s"],
        "admission_events_per_s": totals["admission_events_per_s"],
        "events_per_s": events as f64 / execution_s,
        "peak_rss_mb": result["peak_rss_mb"], "source_totals": totals, "stages": stages,
        "consumers": result["consumers"], "correctness": correctness,
        "database_mb": cluster.database_mb(), "memory_max": memory_max,
        "postgres_overrides": settings, "effective_postgres": effective,
        "workload": mix,
        "artifacts": out,
    });
    if consumers {
        metrics["consumers"]["rates"] = json!({
            "admitted_per_s":rate(events,"admission_s"),
            "searchable_per_s":rate(searchable,"search_s"),
            "acknowledged_per_s":rate(events,"publisher_s"),
        });
    }
    let wal = measurements::wal_delta(&before, &after, "wal_bytes");
    metrics["population"] = measurements::population_profile(&cluster)?;
    metrics["batch_limits"] = json!({"events":10000,"bytes":16777216});
    metrics["wal_bytes"] = json!(wal);
    metrics["wal_bytes_per_event"] = json!(wal.map(|b| b as f64 / events as f64));
    metrics["wal_syncs_per_admission_batch"] = json!(syncs_per_batch);
    metrics["stored_bytes"] = measurements::stored_bytes(&before, &after, events);
    for (name, field) in [
        ("search_text_trigram", "search_trigram_bytes"),
        ("search_text_tsv", "search_tsv_bytes"),
        ("live_equivalence", "live_equivalence_bytes"),
    ] {
        metrics[field] = json!(measurements::relation_size(
            &after,
            name,
            if name == "live_equivalence" {
                "total_bytes"
            } else {
                "bytes"
            }
        ));
    }
    if scenario == Scenario::Query {
        metrics["query_probes"] = measurements::query_probes(&cluster, &out)?;
        measurements::verify_probes(
            &metrics["query_probes"],
            commands,
            mix.journals,
            prefill_keys,
            mixed,
        )?;
    }
    metrics["backup"] = result["backup"].clone();
    metrics["teardown_s"] = match cluster.stop() {
        Ok(seconds) => json!(seconds),
        Err(error) => {
            measurements::save(
                &out,
                "failure.json",
                &json!({"error": error, "metrics": metrics}),
            )?;
            return Err(error);
        }
    };
    metrics["complete"] = json!(complete);
    measurements::save(&out, "metrics.json", &metrics)?;
    let id = if complete {
        let store = Store::open().map_err(|e| e.to_string())?;
        let checkout = env::current_dir().map_err(|e| e.to_string())?;
        Some(
            bench::record(
                &store,
                &checkout,
                "sinex",
                workload,
                &input_digest,
                &out,
                &json!({"metrics": metrics, "load": load.to_json()}),
            )
            .map_err(|e| e.to_string())?,
        )
    } else {
        None
    };
    println!(
        "{}",
        json!({"run": id, "storage": bench::storage_of(&out), "metrics": metrics})
    );
    if complete {
        Ok(())
    } else {
        Err(format!(
            "synthetic correctness checks failed; artifacts: {}",
            out.display()
        ))
    }
}

fn run(root: &Root, storage: &str, memory_max: &str, host: &str) -> Result<(), String> {
    let path = root.manifest();
    let manifest = Manifest::read(&path)
        .map_err(|e| format!("{}: {e} (run `xtask bench sample` first)", path.display()))?;
    if Path::new(host).file_name() != Some(std::ffi::OsStr::new(host)) {
        return Err("--host must be a single directory name".into());
    }
    let inputs = inputs(root)?;
    let home = root.sample();
    let fresh = manifest
        .materialize(&home)
        .map_err(|e| format!("materialize the sample: {e}"))?;
    eprintln!(
        "sample {} ({} files, {:.0} MB){}",
        manifest.id(),
        manifest.entries.len(),
        manifest.bytes() as f64 / 1e6,
        if fresh { ", copied" } else { "" }
    );
    let out = output_dir(root, storage, manifest.bytes())?;
    let work = tempfile::tempdir_in(&out).map_err(|error| error.to_string())?;
    let binary = sinexd_binary(&out)?;
    let load = LoadMonitor::start()?;
    let mut cluster = Cluster::start(&out.join("pg"), storage == "disk", &[])?;
    let url = cluster.url();
    let store_dir = work.path().join("store");
    apply_schema(&binary, &url)?;
    let shape = manifest.representativeness();
    let scale_of = |label: &str| -> Option<f64> {
        shape["strata"]
            .as_array()?
            .iter()
            .find(|s| s["stratum"] == label)
            .and_then(|s| {
                let corpus = s["corpus"]["bytes"].as_f64()?;
                let sample = s["sample"]["bytes"].as_f64()?;
                (sample > 0.0).then_some(corpus / sample)
            })
    };
    let mut inputs_out = serde_json::Map::new();
    for input in &inputs {
        let path = source_path(&home, input);
        let args: Vec<&std::ffi::OsStr> = [
            "admin".as_ref(),
            "stage".as_ref(),
            path.as_os_str(),
            "--parser".as_ref(),
            input.format.as_ref(),
            "--database".as_ref(),
            url.as_ref(),
            "--store".as_ref(),
            store_dir.as_os_str(),
            "--host".as_ref(),
            host.as_ref(),
        ]
        .to_vec();
        let result = match sinexd(root, &binary, memory_max, &args) {
            Ok(v) => {
                json!({"ok": true, "scale": scale_of(&input.label),
                       "wall_s": source_wall_seconds(&v), "result": v})
            }
            Err(e) => json!({"ok": false, "error": e}),
        };
        eprintln!("{} {}", input.label, result);
        inputs_out.insert(input.label.clone(), result);
    }
    let derive = sinexd(
        root,
        &binary,
        memory_max,
        &[
            "derive".as_ref(),
            "--json".as_ref(),
            "--database".as_ref(),
            url.as_ref(),
            "--store".as_ref(),
            store_dir.as_os_str(),
            "--host".as_ref(),
            host.as_ref(),
        ],
    );
    let derive_complete = derive.is_ok();
    let derive = derive.unwrap_or_else(|error| json!({"error": error}));
    let complete = benchmark_complete(&inputs_out, derive_complete);
    let mut metrics = json!({
        "complete": complete,
        "inputs": inputs_out,
        "host": host,
        "population": measurements::population_profile(&cluster)?,
        "derive": derive,
        "database_mb": cluster.database_mb(),
        "store_mb": dir_mb(&store_dir),
        "sample_input_file_bytes": manifest.bytes(),
        "memory_max": memory_max,
        "sample_scale": shape["scale"],
    });
    metrics["teardown_s"] = json!(cluster.stop()?);
    let load = load.finish()?;
    measurements::save(&out, "metrics.json", &metrics)?;
    measurements::save(&out, "load.json", &load.to_json())?;
    let id = if complete {
        let store = Store::open().map_err(|e| e.to_string())?;
        let checkout = env::current_dir().map_err(|e| e.to_string())?;
        Some(
            bench::record(
                &store,
                &checkout,
                "sinex",
                "completed-stage",
                &manifest.id(),
                &out,
                &json!({"metrics": metrics, "load": load.to_json()}),
            )
            .map_err(|e| e.to_string())?,
        )
    } else {
        None
    };
    println!(
        "{}",
        json!({"run": id, "storage": bench::storage_of(&out),
               "load": load.to_json(), "metrics": metrics})
    );
    if complete {
        Ok(())
    } else {
        Err("benchmark incomplete: no completed-run record was saved; see inputs and derive results".into())
    }
}

fn benchmark_complete(inputs: &serde_json::Map<String, Value>, derive_complete: bool) -> bool {
    derive_complete && !inputs.is_empty() && inputs.values().all(|input| input["ok"] == true)
}

/// Sum only when every successful source reported a finite wall time.
fn source_wall_seconds(result: &Value) -> Option<f64> {
    let sources = result["sources"].as_object()?;
    if sources.is_empty() {
        return None;
    }
    sources.values().try_fold(0.0, |total, source| {
        let seconds = source["wall_s"]
            .as_f64()
            .filter(|n| n.is_finite() && *n >= 0.0)?;
        let next = total + seconds;
        next.is_finite().then_some(next)
    })
}

#[cfg(test)]
mod tests;
