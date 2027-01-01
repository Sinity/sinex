//! Sinex development commands and shared devkit runners.
mod arguments;
mod bench;
mod boundaries;
mod database;
mod development;
mod generate;
mod rehearsal;
mod test_selection;

use arguments::{Cli, Compilation, TestRun};
use devkit::{Nextest, Run};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use test_selection::Services;

type Result<T = ()> = std::result::Result<T, String>;

fn main() -> ExitCode {
    match arguments::parse(std::env::args().collect()).unwrap_or_else(|error| error.exit()) {
        Cli::Tools(devkit::cli::tools::Tools::Fuzz(options))
            if !matches!(options, devkit::fuzz::Fuzz::List) =>
        {
            recorded("fuzz", &invocation(), |run| {
                with_services(run, Services::DATABASE, |run, env| {
                    devkit::fuzz::execute(run, &options, env)
                })
            })
        }
        Cli::Tools(command) => devkit::cli::tools::tools(
            "sinex",
            command,
            &["sinex"],
            &["module", "vm-stack", "vm-topology", "vm-restore"],
            generate::generate,
        ),
        Cli::Build(compilation) => recorded("build", &invocation(), |run| {
            compile(run, "build", &compilation)
        }),
        Cli::Run(options) => recorded("run", &invocation(), |run| {
            development::execute(run, &options)
        }),
        Cli::Coverage(options) => recorded("coverage", &invocation(), |run| {
            with_services(run, Services::ALL, |run, env| {
                devkit::coverage::execute(run, &options, env)
            })
        }),
        Cli::Lint => recorded("lint", &[], lint),
        Cli::Check => recorded("check", &[], |run| {
            run.validate(|run| {
                run.command(
                    "Kitty watcher",
                    std::process::Command::new("python3")
                        .args(["-B", "integrations/kitty/test_watcher.py"]),
                )
            })?;
            let base = devkit::merge_base();
            if base.is_some() {
                run.ignored_errors()?;
                boundaries(run)?;
            } else {
                format_and_boundaries(run)?;
            }
            run.validate(|run| {
                run.step("registrations and operations", |_| {
                    Ok(generate::inputs(base.as_deref())?)
                })
            })?;
            run.validate(|run| {
                run.command(
                    "PostgreSQL checks",
                    std::process::Command::new("nix").args([
                        "build",
                        "--no-link",
                        "--print-build-logs",
                        ".#checks.x86_64-linux.postgresql-array-receive",
                        ".#checks.x86_64-linux.postgresql-compression",
                        ".#checks.x86_64-linux.postgresql-uuid-bounds",
                    ]),
                )
            })?;
            if base.is_some() {
                eprintln!(
                    "Building affected tests and running safety checks. Scheduled master CI runs Clippy and the full suite."
                );
                test(run, &TestRun::default(), Some(SAFETY))
            } else {
                // SQLx and the tests use the same schema and server.
                with_services(run, Services::ALL, |run, env| {
                    run.clippy(&[], env)?;
                    let mut options = test_options(&TestRun::default());
                    options.env = env.to_vec();
                    run.nextest("test", &options)?;
                    Ok(())
                })
            }
        }),
        Cli::Warm => recorded("warm", &[], |run| {
            // A lint failure on master must not leave the test builds cold.
            let tests = build_tests(run);
            clippy(run).and(tests)
        }),
        Cli::Compile(compilation) => recorded("compile", &invocation(), |run| {
            compile(run, "check", &compilation)
        }),
        Cli::Test { no_run: true, .. } => recorded("test", &["--no-run".into()], build_tests),
        Cli::Test { run: selection, .. } => {
            let inherited = std::env::var("NEXTEST_TEST_THREADS").ok();
            let arguments = selection.recorded(&invocation(), inherited.as_deref());
            recorded("test", &arguments, |run| test(run, &selection, None))
        }
        Cli::Db(command) => exit_code(database::run(command, Path::new("."))),
        // Generation edits the checkout by design. Only verification describes
        // one stable source snapshot.
        Cli::Features { check: false } => exit_code(generate::features(Path::new("."), false)),
        Cli::Features { check: true } => recorded("features", &invocation(), |run| {
            run.step("shared features", |run| {
                Ok(generate::features(&run.root, true)?)
            })?;
            Ok(())
        }),
        Cli::Boundaries { dir } => {
            match boundaries::check(dir.as_deref().unwrap_or(Path::new("."))) {
                Ok(()) => {
                    println!("dependency boundaries passed");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("xtask boundaries: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Cli::RehearseUpgrade(options) => rehearsal::execute(options),
        Cli::RehearseCasts(options) => exit_code(rehearsal::casts::execute(options)),
        Cli::Bench(command) => bench::execute(command),
        Cli::CommonLink(command) => devkit::cli::common_link(command),
        Cli::Shared(command) => devkit::cli::execute("sinex", command),
    }
}

fn exit_code(result: Result) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn recorded(command: &str, args: &[String], steps: impl FnOnce(&mut Run) -> Result) -> ExitCode {
    let mut run = Run::start("sinex", command, args);
    let result = steps(&mut run);
    run.fail_with(&result);
    run.finish()
}

/// Format, boundaries and clippy. The store's queries are checked at compile
/// time, so clippy runs against the schema database.
fn lint(run: &mut Run) -> Result {
    format_and_boundaries(run)?;
    clippy(run)
}

fn format_and_boundaries(run: &mut Run) -> Result {
    run.validate(|run| {
        run.command(
            "fmt",
            devkit::cargo_command().args(["fmt", "--all", "--", "--check"]),
        )
    })?;
    run.validate(|run| {
        run.step("shared features", |run| {
            Ok(generate::features(&run.root, true)?)
        })
    })?;
    boundaries(run)
}

fn boundaries(run: &mut Run) -> Result {
    run.validate(|run| run.step("boundaries", |run| Ok(boundaries::check(&run.root)?)))?;
    Ok(())
}

/// Clippy of the workspace, fuzz harness included, against the schema
/// database.
fn clippy(run: &mut Run) -> Result {
    with_services(run, Services::DATABASE, |run, env| {
        run.clippy(&[], env)?;
        Ok(())
    })
}

fn compile(run: &mut Run, verb: &str, compilation: &Compilation) -> Result {
    let arguments = compilation.arguments();
    let selected: Vec<&str> = [verb, "--locked"]
        .into_iter()
        .chain(arguments.iter().map(String::as_str))
        .collect();
    let execute = |run: &mut Run, env: &[(String, String)]| -> Result {
        if verb == "build" {
            // Preserve the caller's message format and compiler-artifact stream.
            run.command(
                verb,
                devkit::cargo_command()
                    .args(&selected)
                    .envs(env.iter().cloned()),
            )
        } else {
            run.cargo_with("compile", &selected, env)
        }?;
        Ok(())
    };
    if boundaries::compiles_without_database(&run.root, &compilation.selection)? {
        return execute(run, &[]);
    }
    with_services(run, Services::DATABASE, execute)
}

struct Running {
    nats: Option<devkit::nats::Server>,
    database: Option<(devkit::pg::Server, devkit::pg::SchemaDatabases)>,
}

impl Running {
    fn start(run: &mut Run, needs: Services) -> Result<Self> {
        let database = needs
            .database
            .then(|| run.step("database", |run| Ok(database::prepare(&run.root)?)))
            .transpose()?;
        let nats = needs
            .nats
            .then(|| run.step("nats", |_| Ok(devkit::nats::Server::start()?)))
            .transpose()?;
        Ok(Self { database, nats })
    }

    fn env(&self) -> Vec<(String, String)> {
        let mut env = Vec::new();
        if let Some((server, databases)) = &self.database {
            env.extend(database::env(server, databases));
        }
        if let Some(nats) = &self.nats {
            env.extend(nats.test_env());
        }
        env
    }

    fn stop(self, run: &mut Run) -> Result {
        run.step("cleanup", |_| {
            drop(self);
            Ok(())
        })?;
        Ok(())
    }
}

fn with_services(
    run: &mut Run,
    needs: Services,
    command: impl FnOnce(&mut Run, &[(String, String)]) -> Result,
) -> Result {
    let services = Running::start(run, needs)?;
    let result = command(run, &services.env());
    services.stop(run)?;
    result
}

// Nextest builds all selected targets before applying this execution filter.
// Devkit intersects it with the host's base and any failed-test report.
const SAFETY: &str = "package(=sinex-schema) | package(=sinex-sealing) | test(/catalog|backup|restore|recovery|crash|lifecycle|privacy|sealed|sealing|registry|admission|replay|writer_lock|material_bytes|blobs|migration|upgrade|tombstone|redaction|retention|deletion|purge|durability|data_loss/)";

/// Cargo's package and target selection bounds the build; nextest filters
/// bound execution inside those targets. With no package selection, test the
/// workspace.
fn test(run: &mut Run, selection: &TestRun, filter: Option<&str>) -> Result {
    let mut options = test_options(selection);
    // For a plain comparison Sinex supplies the package scope after checking
    // feature resolution. Explicit package and target choices stay with Cargo.
    let plain = selection.rest.is_empty();
    let plan_features = (plain && devkit::merge_base().is_some())
        || test_selection::plain_comparison(&selection.rest);
    if plan_features
        || (plain && std::env::var_os("DEVKIT_TEST_RERUN").is_some_and(|path| !path.is_empty()))
    {
        options.args.push("--workspace".into());
    }
    if let Some(filter) = filter {
        options.args.extend(["-E".into(), filter.into()]);
    }
    run_tests(run, &options, plan_features)
}

fn run_tests(run: &mut Run, options: &Nextest, plan_features: bool) -> Result {
    let mut selected = run.select_tests("test", options.clone())?;
    let planned = if plan_features
        && let Some(diff) = selected.comparison()
        && !diff.plan.selection.is_empty()
    {
        let affected = run.step("affected targets", |run| {
            Ok(test_selection::affected_arguments(&run.root, &diff.plan))
        })?;
        let args = &mut selected.options.args;
        args.retain(|arg| arg != "--workspace");
        args.extend(affected.args);
        Some(affected.services)
    } else {
        None
    };
    let options = &selected.options;
    let mut running = None;
    let result = run.run_selected(&selected, |run| {
        let mut needs = match planned {
            Some(services) => services,
            None => run.step("test dependencies", |run| {
                Ok(test_selection::test_services(&run.root, &options.args))
            })?,
        };
        let binaries = test_selection::missing_binaries(&options.args);
        needs.database |= binaries.contains(&"sinexd");
        if needs == Services::default() && binaries.is_empty() {
            return Ok(Vec::new());
        }
        let services = Running::start(run, needs)?;
        let env = services.env();
        if !binaries.is_empty() {
            let mut build_env = options.env.clone();
            build_env.extend(env.iter().cloned());
            let mut args = vec!["build", "--locked"];
            args.extend(test_selection::binary_build_options(&options.args)?);
            for name in binaries {
                args.extend(["-p", name, "--bin", name]);
            }
            run.cargo_with("integration binaries", &args, &build_env)?;
        }
        running = Some(services);
        Ok(env)
    });
    if let Some(services) = running {
        services.stop(run)?;
    }
    result.map_err(Into::into)
}

fn test_options(selection: &TestRun) -> Nextest {
    Nextest {
        args: selection.nextest_arguments(),
        env: Vec::new(),
        allow_no_tests: false,
        tmpfs: true,
        junit: selection.junit.clone(),
    }
}

/// Every test binary, built against the schema database and not run.
fn build_tests(run: &mut Run) -> Result {
    with_services(run, Services::DATABASE, |run, env| {
        run.cargo_with(
            "test build",
            &["test", "--no-run", "--locked", "--workspace"],
            env,
        )?;
        Ok(())
    })
}

fn target_dir() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| PathBuf::from("target"), PathBuf::from)
}

fn invocation() -> Vec<String> {
    std::env::args().skip(2).collect()
}

#[cfg(test)]
mod tests;
