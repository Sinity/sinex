//! The command lines of `test` and `compile`.
//!
//! xtask owns compilation selection and the recorded test thread count.
//! Fixture selection only inspects nextest's arguments. Every other argument,
//! with the values of its options, reaches Cargo or nextest unchanged and in
//! order, so a flag xtask does not know cannot turn its value into a test
//! name. An argument xtask does not declare starts the pass-through; xtask's
//! own options come before it.

use clap::{Args, Parser};

/// Cargo's target flags, which bound what compiles.
#[derive(Args, Debug, Default, Clone)]
pub(crate) struct Targets {
    /// Library unit tests.
    #[arg(long)]
    lib: bool,
    /// Every binary's unit tests.
    #[arg(long)]
    bins: bool,
    /// The named binary.
    #[arg(long, value_name = "NAME")]
    bin: Vec<String>,
    /// Every target marked `test = true`.
    #[arg(long)]
    tests: bool,
    /// The named integration test target.
    #[arg(long, value_name = "NAME")]
    test: Vec<String>,
    #[arg(long)]
    examples: bool,
    #[arg(long, value_name = "NAME")]
    example: Vec<String>,
    #[arg(long)]
    benches: bool,
    #[arg(long, value_name = "NAME")]
    bench: Vec<String>,
    #[arg(long)]
    all_targets: bool,
}

impl Targets {
    /// Whether test or benchmark targets compile, which brings in
    /// development dependencies.
    fn includes_development_targets(&self) -> bool {
        self.tests
            || self.benches
            || self.all_targets
            || !self.test.is_empty()
            || !self.bench.is_empty()
    }

    fn arguments(&self) -> Vec<String> {
        let mut arguments = Vec::new();
        for (set, flag) in [
            (self.lib, "--lib"),
            (self.bins, "--bins"),
            (self.tests, "--tests"),
            (self.examples, "--examples"),
            (self.benches, "--benches"),
            (self.all_targets, "--all-targets"),
        ] {
            if set {
                arguments.push(flag.to_owned());
            }
        }
        for (names, flag) in [
            (&self.bin, "--bin"),
            (&self.test, "--test"),
            (&self.example, "--example"),
            (&self.bench, "--bench"),
        ] {
            for name in names {
                arguments.extend([flag.to_owned(), name.clone()]);
            }
        }
        arguments
    }
}

/// The package, target and feature flags shared by Cargo and nextest.
#[derive(Args, Debug, Default, Clone)]
pub(crate) struct CargoSelection {
    /// Select this package.
    #[arg(short = 'p', long = "package", value_name = "SPEC")]
    packages: Vec<String>,
    /// Check every package.
    #[arg(long, visible_alias = "all")]
    workspace: bool,
    /// Leave this package out of a workspace check.
    #[arg(long, value_name = "SPEC")]
    exclude: Vec<String>,
    #[command(flatten)]
    targets: Targets,
    /// Features to enable; they decide which dependencies compile.
    #[arg(short = 'F', long, value_name = "FEATURES")]
    features: Vec<String>,
    #[arg(long)]
    all_features: bool,
    #[arg(long)]
    no_default_features: bool,
}

impl CargoSelection {
    /// The packages named, or none for the workspace.
    pub(crate) fn packages(&self) -> &[String] {
        &self.packages
    }

    /// Whether the whole workspace is selected, whatever `-p` names.
    pub(crate) fn workspace(&self) -> bool {
        self.workspace || !self.exclude.is_empty()
    }

    /// Package globs and versioned specs cannot be compared as literal names.
    pub(crate) fn selects(&self, name: &str) -> Option<bool> {
        if self.packages.iter().chain(&self.exclude).any(|s| {
            !s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        }) {
            return None;
        }
        Some(if self.workspace() || self.packages.is_empty() {
            !self.exclude.iter().any(|excluded| excluded == name)
        } else {
            self.packages.iter().any(|package| package == name)
        })
    }

    pub(crate) fn includes_development_targets(&self) -> bool {
        self.targets.includes_development_targets()
    }

    /// Cargo builds integration targets by default unless a target flag
    /// selects something else.
    pub(crate) fn runs_integration(&self) -> bool {
        self.targets.tests
            || self.targets.all_targets
            || self.targets.test.iter().any(|name| name == "integration")
            || self.targets.arguments().is_empty()
    }

    /// The feature flags, as `cargo metadata` and `cargo check` take them.
    pub(crate) fn feature_arguments(&self) -> Vec<String> {
        let mut arguments = Vec::new();
        for features in &self.features {
            arguments.extend(["--features".to_owned(), features.clone()]);
        }
        if self.all_features {
            arguments.push("--all-features".into());
        }
        if self.no_default_features {
            arguments.push("--no-default-features".into());
        }
        arguments
    }

    pub(crate) fn package_arguments(&self) -> Vec<String> {
        let mut arguments = Vec::new();
        for package in &self.packages {
            arguments.extend(["-p".to_owned(), package.clone()]);
        }
        if self.workspace {
            arguments.push("--workspace".into());
        }
        for spec in &self.exclude {
            arguments.extend(["--exclude".to_owned(), spec.clone()]);
        }
        arguments
    }
}

#[derive(Args, Debug, Default, Clone)]
pub(crate) struct Compilation {
    #[command(flatten)]
    pub(crate) selection: CargoSelection,
    /// Further `cargo check` arguments.
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "CARGO"
    )]
    rest: Vec<String>,
}

impl Compilation {
    /// The arguments of `cargo check`, after `--locked`.
    pub(crate) fn arguments(&self) -> Vec<String> {
        let mut arguments = self.selection.package_arguments();
        arguments.extend(self.selection.targets.arguments());
        arguments.extend(self.selection.feature_arguments());
        arguments.extend(self.rest.iter().cloned());
        arguments
    }
}

/// The tests `test` runs under nextest.
#[derive(Args, Debug, Default, Clone)]
pub(crate) struct TestRun {
    /// How many tests run at once (nextest's `--test-threads`, also
    /// `--jobs` and `-j`). Without it, `NEXTEST_TEST_THREADS` applies. The
    /// run records the count that applied.
    #[arg(
        short = 'j',
        long = "test-threads",
        visible_alias = "jobs",
        value_name = "N",
        allow_hyphen_values = true
    )]
    pub(crate) test_threads: Option<String>,
    /// Write nextest's JUnit report here, also when tests fail.
    #[arg(long, value_name = "PATH")]
    pub(crate) junit: Option<std::path::PathBuf>,
    /// Package and target selection, test names, filtersets and every other
    /// `cargo nextest run` option; `--` separates the test binaries'
    /// arguments.
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "NEXTEST"
    )]
    pub(crate) rest: Vec<String>,
}

impl TestRun {
    /// The `cargo nextest run` arguments. Nextest reads
    /// `NEXTEST_TEST_THREADS` itself when the option is absent.
    pub(crate) fn nextest_arguments(&self) -> Vec<String> {
        let mut arguments = vec!["--locked".to_owned()];
        if let Some(threads) = &self.test_threads {
            arguments.extend(["--test-threads".to_owned(), threads.clone()]);
        }
        arguments.extend(self.rest.iter().cloned());
        arguments
    }

    /// The arguments a run records: the command line, led by the thread
    /// count the environment set when the command line left it out, so that
    /// history keeps different concurrency apart.
    pub(crate) fn recorded(&self, invocation: &[String], inherited: Option<&str>) -> Vec<String> {
        match (&self.test_threads, inherited) {
            (None, Some(threads)) => ["--test-threads", threads]
                .into_iter()
                .map(str::to_owned)
                .chain(invocation.iter().cloned())
                .collect(),
            _ => invocation.to_vec(),
        }
    }
}

/// Recognize ordinary focused invocations without changing nextest's argv.
/// Unrecognized options (including workspace, manifest and target overrides)
/// keep the full environment. A filterset or test name cannot narrow a build.
#[derive(Parser)]
struct FocusedTests {
    #[arg(long)]
    locked: bool,
    #[command(flatten)]
    cargo: CargoSelection,
    #[arg(short = 'E', long = "filterset")]
    filters: Vec<String>,
    // Scheduling changes neither the packages nor their resolved features.
    #[arg(long, allow_negative_numbers = true)]
    build_jobs: Option<String>,
    #[arg(short = 'j', long, alias = "jobs", allow_negative_numbers = true)]
    test_threads: Option<String>,
    // A planned --base run already names its packages. Without them the
    // devkit selection is still pending and the build is not known here.
    #[arg(long)]
    base: Option<String>,
    #[arg(long)]
    no_fail_fast: bool,
    #[arg(long)]
    fail_fast: bool,
    #[arg(long)]
    max_fail: Option<String>,
    #[arg(long)]
    retries: Option<String>,
    #[arg(long)]
    no_capture: bool,
    #[arg(long)]
    profile: Option<String>,
    #[arg(long)]
    cargo_profile: Option<String>,
    #[arg(short = 'r', long)]
    release: bool,
    names: Vec<String>,
}

/// A parsed workspace and a failed parse require different decisions for
/// integration binaries: only the former supplies all programs itself.
pub(crate) fn test_selection(args: &[String]) -> Option<CargoSelection> {
    FocusedTests::try_parse_from(std::iter::once("test").chain(args.iter().map(String::as_str)))
        .ok()
        .filter(|s| s.base.is_none() || s.cargo.workspace() || !s.cargo.packages.is_empty())
        .map(|selection| selection.cargo)
}

pub(crate) fn test_scope(args: &[String]) -> Option<CargoSelection> {
    test_selection(args).filter(|cargo| !cargo.workspace() && !cargo.packages.is_empty())
}

#[derive(Parser)]
#[command(name = "xtask", about = "Sinex development commands")]
pub(crate) enum Cli {
    /// Lint and run every test.
    Check,
    /// fmt, dependency boundaries and clippy against the schema database.
    Lint,
    /// Build selected targets against the schema database.
    Build(Compilation),
    #[command(flatten)]
    Tools(devkit::cli::tools::Tools),
    /// Run isolated development services and daemon, optionally watching source edits.
    Run(crate::development::Development),
    /// LLVM line coverage with explicit output and optional threshold.
    Coverage(devkit::coverage::Coverage),
    /// Build every test binary and the clippy of every target without
    /// running any test: the warm target that new checkouts copy.
    Warm,
    /// Compile selected packages or targets against the schema database.
    #[command(arg_required_else_help = true)]
    Compile(Compilation),
    /// Rust tests under nextest; each database test clones the schema template.
    Test {
        /// Build every test binary against the schema database without
        /// running any (a cloud environment's warm build).
        #[arg(long, conflicts_with_all = ["test_threads", "rest"])]
        no_run: bool,
        #[command(flatten)]
        run: TestRun,
    },
    /// The development database: `ensure` prints `DATABASE_URL`, `exec` runs a
    /// command with it set.
    #[command(subcommand)]
    Db(crate::database::Db),
    /// Write the third-party features that test builds share, after a
    /// dependency change.
    Features {
        /// Fail when they are out of date instead.
        #[arg(long)]
        check: bool,
    },
    /// Check the workspace dependency graph.
    Boundaries { dir: Option<std::path::PathBuf> },
    /// Measure an installed-to-candidate upgrade on an isolated lab snapshot.
    RehearseUpgrade(crate::rehearsal::Options),
    /// Compare prebuilt daemons on the same retained recordings in a disposable lab.
    RehearseCasts(crate::rehearsal::casts::Options),
    /// Backfill and derivation on a fixed sample of the real inputs.
    #[command(subcommand)]
    Bench(crate::bench::Bench),
    #[command(flatten)]
    CommonLink(devkit::cli::CommonLink),
    #[command(flatten)]
    Shared(devkit::cli::Command),
}

/// Parses a command line; `test` and `compile` hand what follows `--` to
/// the test binaries or the compiler, appended to their pass-through.
pub(crate) fn parse(args: Vec<String>) -> Result<Cli, clap::Error> {
    let attached: &[&str] = match args.get(1).map(String::as_str) {
        Some("test") => &["-j"],
        Some("compile" | "build") => &["-p", "-F"],
        _ => return Cli::try_parse_from(args),
    };
    let (mut cli, after) = devkit::cli::parse_with_pass_through::<Cli>(args, attached)?;
    if let Some(after) = after {
        match &mut cli {
            Cli::Test { run, .. } => run.rest.extend(after),
            Cli::Compile(compilation) | Cli::Build(compilation) => compilation.rest.extend(after),
            _ => {}
        }
    }
    Ok(cli)
}
