//! `sinexd`: one context built in `main`; admission and the writer task; the
//! commit-log reader; the confirmed-stream publisher; the NATS ingress
//! consumer; the derivation runner; replay; the API.
mod admin;
mod analysis;
mod api;
mod backup;
mod binding_reader;
mod binding_runner;
mod build_identity;
mod catalog;
mod commit_reader;
mod confirmed_event;
mod crawl;
mod daemon;
mod derivation_runner;
mod diagnostics;
mod dirty_keys;
mod document_text;
mod error;
#[cfg(test)]
#[path = "../../sinex-store/tests/support/materials.rs"]
mod fixture_materials;
#[cfg(test)]
#[path = "../../sinex-store/tests/support/source.rs"]
mod fixture_source;
mod gaps;
mod ingress;
mod library;
mod lifecycle;
mod material_access;
mod notify;
mod public_context;
mod publisher;
mod reader_context;
mod recall;
mod replay;
mod request_deadline;
mod screen_text;
mod signals;
mod stage;
mod stored;
mod submit;
mod telemetry;
mod writer;

use clap::{Parser, Subcommand};
pub(crate) use error::{Error, Result};
use std::path::PathBuf;

/// mimalloc instead of glibc's allocator. The running daemon's glibc held
/// 1.38 GB from the system with 0.66 GB in use (`malloc_stats`, 2026-11-09):
/// 24 per-thread arenas kept what each day's derivation reads freed, and the
/// rest sat in swap. mimalloc returns freed pages instead of keeping them.
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(name = "sinexd", about = "The Sinex daemon", version = option_env!("SINEX_BUILD").unwrap_or(env!("CARGO_PKG_VERSION")))]
struct Cli {
    /// Public recipient file for encrypted captured materials.
    #[arg(long, env = "SINEX_CLASS_KEY_FILE", global = true)]
    class_key_file: Option<PathBuf>,
    /// Print each admission batch's, read-model page's and published page's
    /// timings as JSON lines on standard error (`cargo xtask bench` reads them).
    #[arg(long, global = true)]
    report_timings: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args)]
struct StreamOptions {
    /// Subject root on the NATS server.
    #[arg(long, default_value = "sinex")]
    subject_root: String,
    /// Reserved delivery window in MiB per confirmed stream. Use the same
    /// value for run and publish. Smaller windows require more snapshots.
    #[arg(long, default_value_t = 8192, value_parser = clap::value_parser!(u32).range(1..=8192))]
    confirmed_mib: u32,
}

impl StreamOptions {
    fn bytes(&self) -> i64 {
        i64::from(self.confirmed_mib) << 20
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run the daemon. Create the schema first with `sinexd admin schema`.
    Run {
        #[arg(long)]
        database: String,
        /// Content store directory.
        #[arg(long)]
        store: PathBuf,
        /// NATS server URL, with the daemon's user when the server requires
        /// one (`nats://sinexd@127.0.0.1:4222`).
        #[arg(long)]
        nats: String,
        /// The NATS user's password, read from this file.
        #[arg(long)]
        nats_password_file: Option<PathBuf>,
        /// Operator-configured producer read grants, keyed by authenticated NATS producer name.
        #[arg(long)]
        producer_grants: Option<PathBuf>,
        #[command(flatten)]
        stream: StreamOptions,
        #[arg(long, default_value = "localhost")]
        host: String,
        /// The API's Unix socket; default `$XDG_RUNTIME_DIR/sinex/sinexd.sock`,
        /// else `/run/sinex/sinexd.sock`.
        #[arg(long)]
        socket: Option<PathBuf>,
        /// Also serve the API on this loopback address, e.g. 127.0.0.1:7171.
        #[arg(long)]
        listen: Option<std::net::SocketAddr>,
        /// Directory holding `read.token`, `agent.token` and `operator.token`.
        #[arg(long)]
        tokens: PathBuf,
        /// The zone clock times and days are read in; default the system's.
        #[arg(long)]
        zone: Option<String>,
        /// When a day starts.
        #[arg(long, default_value = "04:00")]
        day_start: String,
        /// The sources to read continuously (the NixOS module writes
        /// `/etc/sinex/sources.json`); none when unset.
        #[arg(long)]
        sources: Option<PathBuf>,
        /// The spool the daemon writes its telemetry samples to, and reads
        /// back; `<store>/telemetry` when unset.
        #[arg(long)]
        telemetry_spool: Option<PathBuf>,
    },
    /// Publish every committed event not yet on the confirmed stream, then stop
    /// and report the rate. For a first run and measurement; the running daemon
    /// does the same continuously.
    Publish {
        #[arg(long)]
        database: String,
        #[arg(long)]
        nats: String,
        #[arg(long)]
        nats_password_file: Option<PathBuf>,
        #[command(flatten)]
        stream: StreamOptions,
    },
    /// Administration that needs the database but not the running daemon.
    Admin {
        #[command(subcommand)]
        command: admin::Admin,
    },
    /// Run every derivation until nothing is dirty, through the writer, and
    /// report counts and rates. The daemon's runner, run to completion.
    /// Create the schema first with `sinexd admin schema`.
    Derive {
        #[arg(long)]
        database: String,
        /// Content store directory, for derivations that read stored bytes
        /// (screen text); without it they count their inputs as failed.
        #[arg(long)]
        store: Option<PathBuf>,
        #[arg(long, default_value = "localhost")]
        host: String,
        /// One JSON object: counts per derivation and peak memory.
        #[arg(long)]
        json: bool,
        /// The sources configuration the daemon runs with, for the tag
        /// applier's rules; without it the applier has none.
        #[arg(long)]
        sources: Option<PathBuf>,
        #[arg(long)]
        zone: Option<String>,
        #[arg(long, default_value = "04:00")]
        day_start: String,
    },
}

/// A writer and a derivation runner for a one-shot command, with the content
/// store when `store` names one.
async fn local_runner(
    database: &str,
    host: &str,
    store: Option<&std::path::Path>,
    catalog: derivation_runner::Catalog,
    time_settings: sinex_model::time_settings::TimeSettings,
    report_timings: bool,
) -> Result<(
    derivation_runner::DerivationRunner,
    tokio::task::JoinHandle<Result<()>>,
)> {
    use sqlx::Connection;
    let writer_conn = sqlx::PgConnection::connect(database).await?;
    let mut writer_conn = writer::claim(writer_conn).await?;
    let blobs = store.map(sinex_store::blobs::Blobs::open).transpose()?;
    if let Some(blobs) = &blobs {
        blobs.recover(&mut writer_conn).await?;
    }
    let (handle, queues) = writer::channels();
    let built_names = catalog.built_names();
    let task = tokio::spawn(writer::run(
        database.to_owned(),
        writer_conn,
        queues.reporting_timings(report_timings),
        std::sync::Arc::new(dirty_keys::Registered::new(
            &catalog.keyed,
            time_settings.clone(),
        )),
        blobs.clone(),
    ));
    let read = sqlx::PgConnection::connect(database).await?;
    let mut runner = derivation_runner::DerivationRunner::start(
        read,
        handle,
        catalog,
        &built_names,
        host,
        time_settings,
        build_identity::current()?,
    )
    .await?;
    if let Some(blobs) = blobs {
        runner = runner.with_blobs(blobs);
    }
    Ok((runner, task))
}

#[expect(
    clippy::too_many_arguments,
    reason = "The derive subcommand passes its CLI fields directly so only this entry point resolves defaults"
)]
async fn run_derive(
    database: String,
    store: Option<PathBuf>,
    host: String,
    json: bool,
    sources: Option<PathBuf>,
    zone: Option<String>,
    day_start: String,
    report_timings: bool,
) -> Result<()> {
    let (_, catalog) =
        derivation_runner::Catalog::load(sources.as_deref(), derivation_runner::Catalog::new)?;
    let (mut runner, writer_task) = local_runner(
        &database,
        &host,
        store.as_deref(),
        catalog,
        effective_time_settings(zone.as_deref(), &day_start)?,
        report_timings,
    )
    .await?;
    let started = std::time::Instant::now();
    runner.catch_up().await?;
    let wall = started.elapsed();
    let outputs: usize = runner.counts.values().map(|c| c.outputs).sum();
    let inputs: usize = runner.counts.values().map(|c| c.inputs).sum();
    let rate = outputs as f64 / wall.as_secs_f64().max(1e-9);
    if json {
        let per: serde_json::Map<String, serde_json::Value> = runner
            .counts
            .iter()
            .map(|(name, c)| (name.to_string(), c.to_json()))
            .collect();
        println!(
            "{}",
            serde_json::json!({"derivations": per, "wall_s": wall.as_secs_f64(),
                "inputs": inputs, "outputs": outputs, "outputs_per_s": rate,
                "peak_rss_mb": peak_rss_mb()})
        );
    } else {
        for (name, counts) in &runner.counts {
            println!("{name:18} {counts}");
        }
        println!(
            "wall {:.2}s | inputs read {inputs} | outputs {outputs} | {rate:.0} outputs/s",
            wall.as_secs_f64(),
        );
    }
    runner.end_runs().await?;
    drop(runner);
    writer_task.await?
}

/// This process's peak resident memory (VmHWM), in MB.
pub(crate) fn peak_rss_mb() -> Option<f64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<f64>().ok())
        .map(|kb| kb / 1024.0)
}

async fn publish(
    database: &str,
    nats: &str,
    nats_password_file: Option<&std::path::Path>,
    stream: &StreamOptions,
    report_timings: bool,
) -> Result<()> {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(database)
        .await
        .map_err(|e| Error::from(e).within("database"))?;
    let client = sinex_source_core::nats::connect(nats, nats_password_file)
        .await
        .map_err(Error::Nats)?;
    let js = publisher::context(client);
    let report = publisher::publish_all(
        &mut conn,
        &js,
        &sinex_protocol::Subjects::new(stream.subject_root.clone()),
        stream.bytes(),
        report_timings,
    )
    .await?;
    println!("{report}");
    Ok(())
}

/// The socket the daemon serves and `sinexctl` calls by default.
fn default_socket() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(|d| PathBuf::from(d).join("sinex/sinexd.sock"))
        .unwrap_or_else(|| PathBuf::from("/run/sinex/sinexd.sock"))
}

fn effective_time_settings(
    zone: Option<&str>,
    day_start: &str,
) -> Result<sinex_model::time_settings::TimeSettings> {
    let start = sinex_query::time::clock(day_start).ok_or_else(|| {
        Error::bad_request(format!("day start `{day_start}` is not a clock time"))
    })?;
    let day = match zone {
        Some(name) => {
            let zone = jiff::tz::TimeZone::get(name)
                .map_err(|error| Error::bad_request(format!("zone {name}: {error}")))?;
            query_language::time::DaySetting::new(zone, start).map_err(Error::bad_value)?
        }
        // The host's named zone, the same default Polylogue uses, so both
        // products on one host share one day boundary.
        None => {
            // Translate the unnamed-zone failure into the daemon's CLI remedy.
            let Ok(day) = query_language::time::DaySetting::system(start) else {
                return Err(Error::not_configured(
                    "system time zone has no IANA name; pass --zone",
                ));
            };
            day
        }
    };
    Ok(sinex_model::time_settings::TimeSettings::from_parts(
        day.zone().clone(),
        start,
    ))
}

fn api_options(
    socket: Option<PathBuf>,
    listen: Option<std::net::SocketAddr>,
    tokens: PathBuf,
    zone: Option<String>,
    day_start: &str,
) -> Result<daemon::ApiOptions> {
    let day = effective_time_settings(zone.as_deref(), day_start)?.day_setting()?;
    Ok(daemon::ApiOptions {
        socket: socket.unwrap_or_else(default_socket),
        listen,
        tokens,
        zone: day.zone().clone(),
        day_start: day.start(),
    })
}

fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    let daemon = matches!(&cli.command, Command::Run { .. });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("start the Tokio runtime");
    let exit = runtime.block_on(run(cli));
    if daemon {
        // Tokio otherwise waits indefinitely for blocking jobs already running.
        runtime.shutdown_timeout(daemon::RUNTIME_STOP_GRACE);
    }
    exit
}

async fn run(cli: Cli) -> std::process::ExitCode {
    let configured = (|| -> Result<_> {
        let recipient = cli
            .class_key_file
            .as_ref()
            .map(|path| {
                let text =
                    std::fs::read_to_string(path).map_err(|error| Error::file(path, error))?;
                sinex_sealing::parse_recipient(&text)
                    .map(std::sync::Arc::new)
                    .map_err(Error::from)
            })
            .transpose()?;
        let cache = std::env::var_os("XDG_CACHE_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))
            .ok_or_else(|| Error::not_configured("library cache requires XDG_CACHE_HOME or HOME"))?
            .join("sinex/library");
        if !cache.is_absolute() {
            return Err(Error::bad_value("library cache directory must be absolute"));
        }
        Ok((recipient, cache))
    })();
    let (class_recipient, library_cache) = match configured {
        Ok(configured) => configured,
        Err(error) => {
            eprintln!("sinexd: {error}");
            return std::process::ExitCode::from(error.failure().kind.exit_code());
        }
    };
    let report_timings = cli.report_timings;
    let result = match cli.command {
        Command::Run {
            producer_grants,
            database,
            store,
            nats,
            nats_password_file,
            stream,
            host,
            socket,
            listen,
            tokens,
            zone,
            day_start,
            sources,
            telemetry_spool,
        } => match api_options(socket, listen, tokens, zone, &day_start) {
            Ok(api) => {
                async {
                    let telemetry_spool =
                        telemetry_spool.unwrap_or_else(|| telemetry::spool(&store));
                    let producer_grants = ingress::fetch::load(producer_grants.as_deref())?;
                    daemon::run(daemon::Options {
                        class_recipient,
                        library_cache,
                        producer_grants,
                        database,
                        store,
                        nats,
                        nats_password_file,
                        stream,
                        host,
                        api,
                        sources,
                        telemetry_spool,
                        notify: std::env::var_os("NOTIFY_SOCKET")
                            .as_deref()
                            .and_then(notify::Notify::parse),
                        report_timings,
                    })
                    .await
                }
                .await
            }
            Err(e) => Err(e),
        },
        Command::Publish {
            database,
            nats,
            nats_password_file,
            stream,
        } => {
            publish(
                &database,
                &nats,
                nats_password_file.as_deref(),
                &stream,
                report_timings,
            )
            .await
        }
        Command::Admin { command } => {
            admin::run(command, class_recipient, library_cache, report_timings).await
        }
        Command::Derive {
            database,
            store,
            host,
            json,
            sources,
            zone,
            day_start,
        } => {
            run_derive(
                database,
                store,
                host,
                json,
                sources,
                zone,
                day_start,
                report_timings,
            )
            .await
        }
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        // The exit code comes from the shared failure table.
        Err(e) => {
            eprintln!("sinexd: {e}");
            std::process::ExitCode::from(e.exit_code())
        }
    }
}
