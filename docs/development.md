# Development

`rust-toolchain.toml` selects Rust and its components for rustup, the Nix
shell and the Nix package build. The flake reads it through its pinned
rust-overlay input. Change the compiler version in common and both products
together. Coverage uses that toolchain's LLVM tools; fuzz instrumentation
uses its bundled sanitizer runtime.

The development shell gets `cargo-nextest` from its pinned nixpkgs input.
The [shared command guide](https://github.com/Sinity/polylogue-sinex-common/blob/master/docs/development.md#shared-development-commands) covers the shell, formatting and command names.

| Command | Does |
|---|---|
| `cargo xtask check` | [portable Kitty watcher tests](../integrations/README.md), generated file checks, lint, PostgreSQL provider checks and the full Rust test suite |
| `cargo xtask lint` | formatting, boundaries and workspace Clippy for all targets against the schema database |
| `cargo xtask compile -p <crate> [--tests]` | compile selected packages, preparing the schema database when needed |
| `cargo xtask test -p <crate> -E 'test(<name>)'` | selected Rust tests under nextest |
| `cargo xtask test` | every Rust test and bounded fuzz-corpus replay |
| `cargo xtask test --no-run` | build every test binary without running tests |
| `cargo xtask warm` | build every test binary and run the workspace and fuzz Clippy without running tests |
| `cargo xtask run --watch --output DIR` | an isolated development stack, watched rebuilds, data kept in DIR |
| `cargo xtask vm --output DIR` | the module check and three exported NixOS VM scenarios |
| `cargo xtask coverage --output DIR --format html -- -p <crate>` | LLVM coverage of selected tests |
| `cargo xtask changed`, `changed --explain` | the nextest filter for packages changed since the merge base, and their dependents; why each file selects what it does, and what that took before |
| `cargo xtask db ready` | check the per-user server without building the schema tool. Cleanup and opening a named database also work independently of the schema build. |
| `cargo xtask db ensure` | build the database identified by the schema declarations, PostgreSQL version and UTF-8 encoding, and print its `DATABASE_URL`; `db exec` runs a command with it set |
| `cargo xtask bench ...` | backfill and derivation on a fixed sample of real inputs |
| `cargo xtask why [RUN]` | what decided a run and the exact command to run next |
| `cargo xtask status`, `cargo xtask history ...` | what failed in this checkout's last run, and the recorded run history |
| `cargo xtask doctor` | the tools, disk space and links a run needs, with a remedy for each problem |
| `nix build .#checks.x86_64-linux.vm-stack` | one NixOS VM test (`vm-stack`, `vm-topology`, `vm-restore`) |
| `nix flake check` | the locked package plus Nix checks, including the VM tests |
| `nix build` | the packages |

A failed validation such as generated file drift or a denied lint leaves
`check` failed while independent steps and tests continue. A compilation
error stops the build. Standalone `lint` stops at the first failure.

Entering the shell configures `.githooks` when Git has no hooks path; its
commit hook checks staged whitespace and formats staged Rust files. The
xtask command owns any services its run needs.

`direnv allow` loads the same shell through `.envrc`. Its ignored
`.envrc.local` is the place for personal build-output placement, job counts
and compiler wrappers. The shell runs the toolchain's Cargo directly.
Cargo uses `target/` by default and honors `CARGO_TARGET_DIR` and
`--target-dir`. A host can select and seed a checkout's build directory
when entering the environment. Keep writable targets separate across
checkouts, including for experiments.

For local shared-crate development, run `cargo xtask link-common PATH`
explicitly. The link resolves into a lock of its own, so `Cargo.lock` keeps
the pinned commit and can be committed while linked. `cargo xtask
unlink-common` returns to the pin. Lock updates arrive as pull requests on the
`update-polylogue-sinex-common` branch, opened by common's `Update product
locks` workflow. The shared
[dependency guide](https://github.com/Sinity/polylogue-sinex-common#depending-on-this-repository)
describes the route.

Compile-time staging queries use `core,public` as their database search path, resolving the declared staging template. The admission writer uses `pg_temp,core,public`, resolving its private clone of that same declaration. The xtask environment, benchmark compiler and package build set the compile-time path together.

`cargo xtask test` declares one option of its own, `--test-threads N`
(`--jobs`, `-j`), the number of tests running at once; without it nextest
reads `NEXTEST_TEST_THREADS`, and the run records whichever applied. Every
other argument reaches `cargo nextest run` unchanged and in order after
`--locked`: package selection (`-p`, `--exclude`), target flags, `-E`
filtersets, test names, `--partition`, `--base`, and options with values such
as `--build-jobs 1` or `--profile fuzz`. A value belongs to the option before
it, never to a test name. A plain `--base <rev>` or `--changed` builds the packages
that own affected tests, including reverse dependencies identified by devkit.
Feature resolution, service setup and execution use the same captured revision
and package plan, even when a branch moves.
It keeps the full run's resolved local features, and builds the workspace when
the change is global or Cargo cannot preserve those features with package
selection. Other invocations use Cargo's normal package and target rules.
`-E` and test names narrow execution after compilation. An empty affected
selection skips PostgreSQL, NATS and the test build:

```sh
cargo xtask test -p sinex-query --lib -E 'test(joins_take_an_inner_relation)'
cargo xtask test -p sinex-store --lib -E 'test(query::)'
# Store query behavior and the daemon API boundary together:
cargo xtask test -p sinex-schema -p sinex-store -p sinexd --lib --bin sinexd -E 'test(query::tests::) or test(api::tests::queries::)'
cargo xtask test -p sinex-model -p sinex-query -p sinex-store -p sinex-sources -p sinexd --lib --bin sinexd -E 'package(sinex-query) | test(query::) | test(sources::request::analysis::) | test(analysis::recall::)'
```

The daemon's unit tests live in its binary target, so `--lib` alone omits
them, even if `-E` names `api::tests`. Select `--bin sinexd` when checking
the daemon API. The combined commands include those tests while excluding integration
targets and their separately built executables. For focused integration
runs, xtask builds missing sibling executables without adding their tests.
The daemon suite launches `sinexctl` and `sinex-capture`, and the CLI suite
uses `sinexd` for offline commands. Nextest scheduling and failure options
such as `--no-fail-fast` preserve that selection. If xtask cannot determine
the selected packages, it builds all three programs before allowing a test
to use a sibling. The programs use the tests’ Cargo profile and output path.
Merge checks plan package builds from
the same base as `--base`. Report-only reruns keep the workspace build
and execute only the failed cases.

AgentCTL's focused and compile operations enable Cargo incremental compilation
for the whole command, including xtask and schema setup. The development shell
uses Cargo's profile default. Set `CARGO_INCREMENTAL=0` for a disposable build.
The first incremental build can take several more GiB. Subsequent edits reuse
compiler state in the same verification checkout. Changed binaries still link.

For a focused run, name the packages with `-p`. xtask reads Cargo's resolved
dependency tree for those packages and features, including build and
development dependencies, before starting fixtures. `--build-jobs` and
`--test-threads` change scheduling without changing fixture selection. The
parser example above skips the schema tool, PostgreSQL and NATS. Store tests
still compile against the current schema.
Transport tests share a NATS server. A mixed selection gets the union, even
if a nextest filter runs tests from only one package. Plain affected runs
reuse the tree already checked for local features.

The workspace, options xtask cannot interpret, and unresolved package
selections keep both services. The original nextest arguments and the
requirement to match tests are unchanged. The `test dependencies` stage
measures the graph lookup separately from fixture setup and compilation.
Only xtask requests devkit's CLI and run history. Focused test crates can
use its fixtures without building that command surface.

For test runs, `--build-jobs 1` limits compilation and `--test-threads 1`
limits concurrent tests. Cargo overrides accept both `--config KEY=VALUE` and
`--config=KEY=VALUE`. Arguments after `--` go to the test binaries. Put
`--test-threads` before the pass-through arguments: from the first argument
xtask does not declare, the rest belongs to nextest as written.

`cargo xtask compile` needs a selection and declares what decides whether the
schema database is prepared: `-p`/`--package`, `--workspace`, `--exclude`,
the target flags (`--lib`, `--bins`, `--bin`, `--tests`, `--test`,
`--examples`, `--example`, `--benches`, `--bench`, `--all-targets`) and the
feature flags (`-F`/`--features`, `--all-features`, `--no-default-features`).
Other arguments, such as `--release`, pass to `cargo check` as written after
those.

Database setup builds the schema tool once. It uses that executable to
identify the declarations and to initialize the database when the version
is absent.

Cargo resolves third-party features for the selected packages alone, so two
selections could each build their own Tokio, Serde and everything above them.
`crates/sinex-features` lists one set of features, and the crates with a
large test build depend on it for development. Their selections and the schema
tool then share one build of those packages. Shipped binaries do not see it.
The merge check rejects incompatible registrations before compiling the
operation export. The client example reads the command declarations directly,
so the export uses these same features without adding them to a small
command-only test build.
The pure crates (`sinex-model`, `sinex-query`, `sinex-protocol`,
`sinex-commands`, `sinex-derivations`, `sinex-analysis`) leave it out to keep
their small test builds. After changing a dependency or its features, run
`cargo xtask features` to update the shared manifest in place. The generator
exits with its own result even when the file changed. Use `cargo xtask features
--check` for a recorded, read-only verification of the checkout. `cargo xtask lint` and the scheduled full check report
a list that is out of date; the merge check does not, because it costs build
time and nothing else.

Cargo's selected packages, default features and explicit feature flags own
feature resolution for everything else. `sinex-sources` defaults to its full source set, and
`sinexd` explicitly enables that set and the archive and SQLite readers.
Selecting different packages can produce a different
feature build. The scheduled full check covers the whole workspace.

## Generated files

`cargo xtask gen` regenerates `nix/catalog.json` from the schema-backed
daemon. The catalog holds the definition hash of every kind and source
version the build registers. A deployed database keeps those definitions
and refuses a build that declares one differently.

`cargo xtask check` therefore compares the catalog with the one of the
commit the change starts from: `DEVKIT_TEST_BASE` in the landing check,
otherwise the parent commit. A version keeps its hash, a new version is
above every earlier one of its name, and the highest version stays. A
payload type's doc comments are part of its kind's schema, so rewording one
needs a new kind version. Deployments come from master, so its catalog
covers what they registered. A name that was removed entirely is not
remembered; do not give it to something else.

`cargo xtask gen --check` checks the generated catalog. Neither command
contacts the deployment.

## Landing

Submit finished changes as ready pull requests. Keep unfinished work in
draft. Push fixes to the same ready PR to requeue it.

The queue stages ready
changes together on master and checks that proposal once in a clean,
locked Nix environment. The host verifies the signed result before
reporting `local-check` on the checked commit.

The host supplies `DEVKIT_TEST_BASE` to `cargo xtask check`. During pre-release
the queue builds the affected test targets against the current schema. Nextest
runs the affected schema and sealing suites and safety cases covering catalog
and registrations, admission, privacy, lifecycle, backup, replay and
crash recovery. The daemon test compares the rendered catalog byte for byte,
so the check needs no separate daemon build. The watcher, dependency boundaries,
ignored-error scan, registrations, operation declarations and PostgreSQL
provider checks still run. Nextest retries a failure once. A test that also
fails in isolation at the merge base does not block landing.

Without the host base, including scheduled master CI, the check runs formatting,
Clippy and every test. Clippy and tests share one prepared schema. Ordinary test
and lint failures on master are filed in Beads and fixed forward.

A failed group splits in half, older changes first. Only a change that
fails alone is sent back. After the first passing group lands, the queue
immediately stages the remaining changes on the new master. Without an
advance it waits one minute. Transient reads get two retries with backoff.
A host error stops the cycle without blaming a pull request.

After a pass the queue merges the group's pull requests through GitHub,
oldest first, and compares each result with the checked chain. If a head or
master changes midway, the rest waits for the next cycle. Each member's
status is posted just before its merge and names the checked commit.

The scheduled workflows on master (the full `check` four times a day,
`fuzz` twice a day and `package` on every push) are the thorough checks. A
failing one becomes a Beads issue (external reference
`ci:Sinity/sinex/<workflow file>`), noted again on each later failure and
closed when it passes; fix it forward. After a failure rerun only what
failed: `cargo xtask why` names the cause and prints that command, for tests
`cargo xtask test --failed RUN`.

Use `cargo xtask land --verify NUMBER` to check a draft without merging.
To repeat a failed check, use `cargo xtask reproduce TASK_NUMBER/JOB_ID`
with the complete identifier in the queue comment. A new head requeues a
change that failed alone. Never launch a second queue.

## PostgreSQL provider

`nix/postgresql.nix` constructs the PostgreSQL provider used by development
and the default deployment package. Host development services import the
same function. It preserves exact UUIDv7 row predicates while widening their
millisecond chunk-pruning bounds conservatively. UUIDs within one
millisecond remain distinct, including at strict range endpoints.

`nix build .#postgresql` builds the provider without building Rust packages.
`nix build .#checks.x86_64-linux.postgresql-uuid-bounds` checks the provider
against plain PostgreSQL UUID comparisons in a fresh isolated cluster.
The synthetic matrix covers strict and inclusive ranges, chunk boundaries,
empty ranges, equality and commuted operands. It never connects to a deployed
database. A custom `services.sinex.database.package` must preserve these
semantics.

The provider also bounds ARRAY receiver parser memory to one element. Each
received datum is copied into the compressor before its temporary context is
reset, including the receiver's function cache. Run
`nix build .#checks.x86_64-linux.postgresql-array-receive` for synthetic JSONB,
text and integer roundtrips with NULLs and an allocated-memory comparison
against the unpatched receiver. This check uses separate disposable clusters.

`services.sinex.database.statementStatistics.enable` preloads
`pg_stat_statements`, creates its view in the sinex database and raises
`track_activity_query_size` (`queryTextSize`, 16 kB) so the daemon's long
generated statements are kept whole. Turning it on or off restarts
PostgreSQL.

Compression frees each detoasted value once the compressor holds its bytes,
and with `timescaledb.enable_compressor_batch_limit`, which the module turns
on, a batch closes before one column's values pass 64 MiB. Without both, a
batch of 1,000 rows holds several copies of every value at once, so a run of
large payloads took the compressing backend past PostgreSQL's memory limit.
Run `nix build .#checks.x86_64-linux.postgresql-compression` for a
synthetic batch of large JSONB values: the patched build splits it, keeps
every row, and peaks at a third or less of the unpatched build's memory. The
same check compresses values over 64 MiB, dictionary-compressed values split
by bytes and null columns in batches closed early, and reads every row back
unchanged with the build without the patch, from the same data directory
and from a dump. The `sinex-schema` tests `compression::` do the same on the
events table as the schema declares it, through the compression policy's
job, tombstones, recompression, decompression and the backup's dump and
restore, with generated rows; `SINEX_COMPRESSION_SEED` reproduces a failed
run's rows and `PROPTEST_CASES` lengthens it.

## Published package

Client-facing setup and examples use generated help for the exact binary
being tested. `sinexd admin` owns database operations.

The `package` workflow builds `.#default` for master's newest commit (a newer
push supersedes an unfinished automatic build) and pushes
its runtime closure and `.#sinex-dependencies` to `sinity.cachix.org`. The
dependency artifact uses the exact production Cargo graph; the runtime
builds `sinexd`, `sinexctl`, `sinex-session` and `sinex-capture` together and
ships those four binaries. A separately built schema tool prepares
the read-only PostgreSQL database used by compile-time query checks.
The merge check covers workspace boundaries and affected tests. Packaging
omits those checks and `xtask`. The development shell, package and VM checks use the
same pinned nixpkgs revision as Polylogue and the shared crates.
Sinnix deploys a revision only
after fetching that package, so its switches never compile Sinex. To deploy a
revision master does not contain, such as a deployment branch's head, build
it first with `gh workflow run package -f rev=<commit>`.
The builder uses the explicit Git fetch policy `exportIgnore=1`, including
for module and VM checks. Deployers use that same policy when pinning the
revision. The workflow records the Nix version, resolved source path and NAR
hash, and package derivation before building; a runtime signature alone does
not identify the module source used to evaluate it.
For a package or nixpkgs change, add `-f verify-vms=true` to verify the
deployment module and the stack, topology and restore VMs in that workflow.

The package workflow builds VM verification derivations one at a time, keeping
each scenario's CPU and memory budget independent of other scenarios. For manual
dispatch, the workflow ref selects the workflow code; the existing `rev` input
selects the immutable product revision to build and verify.
