# Testing

How Sinex is tested: the test database, the synthetic world, the properties tested,
crash, VM and fuzz tests, and benchmarks. The
commands that run them are in [development](development.md);
the shared test runner, history and database harness are common's
[`devkit`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/devkit/README.md).

## What a test is worth

Every specified behaviour in these pages has a test that fails
when the production path breaks. A behaviour without one is a gap, whichever
codebase it came from. Tests are judged by what they can catch:

- **Independent oracles.** Goldens written from knowledge of the source
  format, not from Sinex's own output; GNU tar reading a PAX material;
  PostgreSQL's own COPY reader decoding what the writer encoded.
- **Lifecycle and admission tests** over real PostgreSQL and NATS (below).
- **Crash tests** at the real durability boundaries (below).
- **Property tests** at serialization boundaries: COPY encoding, manifests,
  producer frames, the query parser.

A test that only restates a generator or a helper, a test of deleted
machinery, or a SQL-substring check where a row comparison can be made has no
value and is not written. The earlier Sinex's test cases are ported as cases,
inputs and expected outcomes checked against the format knowledge, never
re-blessed from new output. A mock that asserts its own setup tests nothing;
tests run against real PostgreSQL and NATS, which devkit makes cheap.

A test checks behaviour a caller can observe, through an interface that stays
stable while the implementation changes, against an expected result known
independently of the code under test. Its assertions are exact: when an
expectation changes, the doc page that changed it is cited in the commit, and
a failing assertion is fixed in the code rather than loosened to pass.
Removed code is gone because it was deleted, so nothing asserts that a name,
variant, flag or format stays absent; what the system refuses or never
exposes on purpose (a secret in an error, an operation outside a grant) is
behaviour and is tested as such. Tests wait for readiness signals rather than
for elapsed time. A time budget only detects a hang: keep it far from the
behaviour under test (a fake child that must be stopped outlives the budget),
and when a run is slow, find the slow step instead of widening the budget.

For a lookup that must stay bounded as history grows, vary the unrelated
population while keeping the expected answer fixed. The compressed copy case
uses `pg_stat_xact_user_tables` to count candidate tuples before decompression,
including a false hash match. Status spans transactions. Its test isolates
one reader on private chunks, flushes that backend's heap and index counters
and checks a known full scan against each population. State transitions
check the event tuples read by a day query separately from the dependency
spans it reports. When resolving a predecessor, PostgreSQL reads the first
row of the previous timestamp to establish where a tie ends.

### Source examples

Put independently authored examples in
`crates/sinex-sources/tests/sources/golden/<parser>/<case>/`. Keep the actual
record bytes in `input`, the path or member metadata in `manifest.json` when
needed, and one expected result per framed record in `expected.json`. Include
the byte offset even for a header with no readings or a failed record.
A skipped blank range counts as a header at its original offset. In Zsh
history, `mixed_history_append_cuts_keep_carry_coordinates_and_failures`
checks that this header and the next malformed record keep their distinct
offsets at every append cut without changing command numbering.
Within a record, event order determines the output ordinal.

`golden_cases` checks the source framer, a fragmented read, accounting,
record readback with carry, and the expected payload, clock, key and failure
reason. The daemon test
`golden_materials_keep_record_offsets_output_ordinals_and_failures_on_replay`
submits the bytes to the writer and replays the stored material. For older
SQLite examples with a database generation, it supplies the capture reader’s
missing `_rowid` and adjusts expected offsets by the added prefix lengths.
The examples
cover shell histories (bash, fish, zsh and untimed text), ActivityWatch,
Atuin, Chromium visits and URLs, file watches, udev, Hyprland, journal
entries, notes, mail, Raindrop, Spotify, indexed Google Tasks lists and
Samsung Reminder CSV exports. Takeout browser history, Keep checklists,
location history and Taskwarrior exports exercise borrowed JSON rows,
including deleted items and fields excluded from a revision hash.
AgentCTL, Beads and Reddit archive cases distinguish fields that belong
in the reading from evidence that stays only in the stored material.
The Freedom case pairs a zero and a positive duration on the same civil
day. Neither has a known instant. The next valid day must survive malformed
keys, days and durations with its own offset and domain key.
Beads and Git cursor tests use each format's plan and registered reader,
including after restart. Raindrop selects CSV or JSONL by the input suffix
during acquisition and recognizes the retained bytes during replay.
The scribe-tap cases distinguish kernel and logger time, equal pointer
motions within a session, button direction and scroll steps. Sleep as
Android carries a header into the session and accepts one noise row per
session. The hledger journal keeps exact amounts, implicit postings, civil
dates, repeated blocks and a year directive across a failed record.
Samsung SMS distinguishes a phone row number from a message ID and a
draft thread from a received message. The Outlook input is Windows-1250,
including a line break inside the body and distinct blind-copy addresses.
Goodreads uses UTC in the examples and a separate Berlin midnight test.
A cast header needs a line ending to finish the record. The example uses
the original line ending when checking its framing, then passes just the
cited header to the parser. The final array is complete without a newline.
The raw journal export case also ends without a newline. Messenger messages
sent at the same instant remain distinct, including two from one sender.
Takeout examples cover access headers, Fit point offsets, Assistant file
names, Play wrappers, purchase orders and HTML activity cells. Samsung
Health attachment names and Reddit tables come from the supplied paths.

Each machine receipt, router file and lake envelope parser has an example.
The clipboard sequence checks both a proved gap and a broken chain after a
bad envelope. One usage census emits a summary and two items. Imported OCR
and transcript examples use the parser-only binding’s empty input name.
Their acquisition tests additionally check real input names, archive
members, document defaults and preserved offsets after restart.
The Wykop examples keep sibling columns out of posts and votes while
preserving ambiguous local times and the first required field failure.
The kitty sidecar case checks filename fallbacks, strict numeric fields
and the difference between ignored metadata and extra fields.
WeeChat line kinds and operator log headings use the default UTC binding.
The reader tests still check configured local time, ambiguous wall times
and a continuation appended after the previous read. Terminal reports use
the recording directory for the session, and Samsung call logs carry the
CSV header across malformed nested values.
The iCalendar case checks repeated properties, original order and normalized
recurrence exceptions.

The daemon’s `ingress::tests::native_spool` tests start from rotated native
Hyprland and journal export records. Each restarts the stopped publisher,
removes its store and spool, and checks replay from the daemon’s uploaded bytes.

Keep tests requiring more than one file or a live provider beside their
readers. Examples include IMAP numbering and flags, Gmail history pages,
repository ref changes, calendar zones, task revisions, Beads deletions,
Outlook header changes between members, terminal escape state across chunks,
and transcript or OCR sidecars. The unit tests for those formats exercise
provider metadata, alternate encodings, restart and malformed input that
a single row cannot establish. A directory walk, SQLite replacement or
stream rotation also needs acquisition tests before its retained bytes exist.
Cast tests compare citations at every split of the recording. Samsung Health
and Reddit use the member name to identify the table. Takeout readers must
select products within archives, and Messenger groups messages by thread.
Their source tests exercise these boundaries alongside single-file examples.
The binary arbtt log and native journal export have byte-level framing tests.
SQLite-only account exports and telemetry use real table layouts. Live bus,
resource and socket readers require a protocol peer or a captured binary
frame. Media inputs require the recording and its metadata. Authored
requests use the request protocol and its own admission checks.

## The test database

The store's SQL is checked at compile time against a live database built from
the current schema; there is no offline query cache. The database is named
after a hash of the DDL the schema crate generates (tables, CHECK lists of
closed value sets, the per-kind views and the payload fields they expose)
combined with the PostgreSQL server version. A change that alters DDL
produces a new database and recompiles only the query-checking crates. After
preparing that database, xtask supplies its content-addressed name as
`SINEX_SCHEMA_IDENTITY`; checked-query builds track that identity instead of
the server's transport address. Benchmark clusters use UTF-8 like production
and record the schema identity in build measurements. Restarting a disposable
server at another
socket therefore reuses the same checked queries. Both `sinex-store` and
`sinexd` pass the schema identity to rustc as a configuration argument, so
a compiler cache sees a different invocation when the DDL changes. For
manual URLs without a schema identity, the build scripts track the URL and
the shared compiler wrapper must bypass caching for SQLx dependencies. A parser, model or
payload-value change that leaves DDL alone keeps the same schema identity.

`SINEX_SCHEMA_IDENTITY` belongs to xtask's prepared-schema environment. A
manual build without it tracks `DATABASE_URL`, and entering or leaving the
managed environment also triggers a query check. SQLx still checks queries
against the live prepared database whenever the checked crate compiles.

Each test that needs PostgreSQL gets its own copy of the schema database from
a template (`devkit::pg::test_database()`), so database tests run in
parallel. Local runs and Nix package builds disable connections to the
finished template and use a separate read-only schema database for SQLx.
Background workers therefore cannot block test clones by connecting to the
template. Disposable PostgreSQL clusters and NATS servers are owned by the
test run and reaped on every exit path.

### Integration tests through a running daemon

Use `devkit::daemon::Daemon` for a child outside the full fixture. Keep
readiness and protocol checks with the caller. On Linux a killed test
takes its daemon with it. For a clean shutdown, check the exit status from
`stop(deadline)` and keep stderr available for diagnostics.

Use [the integration fixture](../crates/sinexd/tests/integration/support/daemon.rs)
for behavior that crosses the daemon boundary. `Daemon::new(&[])` selects no
live sources. Populate its staging root with synthetic files and set times
in the source records. The daemon uses UTC. Set source and derivation
options before `start().await`. Restarting the same fixture keeps its store,
clone and broker subjects.

The fixture listens for the same service-manager notifications as the host.
A startup failure includes the last reported phase and child log. Use the
confirmed stream to wait for an event, then check the public selection or
trace with the intended credential. For producer tests use the
[producer helper](../crates/sinexd/tests/integration/support/producer.rs)
to spool bytes, submit over JetStream and retrieve recorded replies. A
broker publish acknowledgment alone does not prove admission.

Keep the startup database login inside the fixture. For a checkpoint or
pending key with no public query, `inspect().await` connects as
`sinex_inspector`, with SELECT on the required relations in the clone.
The [signal scenarios](../crates/sinexd/tests/integration/signals.rs) use
the same fixture with a private notification bus or an authenticated broker.
Use `fault_connection().await` only to inject a lock, trigger or state change
in the clone. Use `crash()` to kill and reap the child before restarting
with the same state, and `stop().await` to assert graceful shutdown.
Use `Daemon::with_database` for offline commands sharing the daemon clone.
For offline-only scenarios, [the offline fixture](../crates/sinexd/tests/integration/support/offline.rs)
creates a fresh store per clone. Use `support::scenario_dir()` for test
inputs, spools and stores. It resolves the runner's temporary root before
passing paths to confined readers.
The publisher crash and shutdown scenarios share the source configuration
helpers but control the process directly to test signal handling and recovery.

Keep transaction-level ingress tests for stored acknowledgments under
faults, broker authorization, streaming and replay boundaries. Reader
tests still cover interruptions inside a batch and failed checkpoints.
Runner tests that control scheduling, recomputation, failure or ordering
exercise those interfaces directly. Exercise admission and public reads
through the running daemon when those internal controls are unnecessary.

Dropping the fixture reaps the child and removes its
streams and temporary files. Devkit owns the database clone and retains
failed test databases under its normal diagnostic policy.

Run the integration tests with the default nextest profile. xtask builds the
CLI and capture executables beside the daemon for this selection.

```sh
cargo xtask test -p sinexd --test integration
```

## Development runs and reports

`cargo xtask run --watch --output DIR` builds the daemon and runs it with its own PostgreSQL cluster and NATS server. DIR holds their files, the content store, private tokens and any selected session spools, and a later run with the same directory continues with them; as root the data ends with the run. The runner never selects the host's services for the daemon. Its query checks compile against the development server tests use. Readiness requires HTTP 200 from the API.

An edit rebuilds, and restarts the stack when a program or its configuration changed. A build that fails to compile, or compiles and does not start, leaves the previous one serving. Edits during a build trigger another. `DIR/runtime.json` gives the sockets, the NATS URL and the processes; `stale` is null while the current source serves, and otherwise says why it does not. Each build brings the database to its own schema version before it starts, so a numbered upgrade applies to the kept data, and the build before it can then no longer serve. A declaration changed without one is refused. `--seconds SECONDS` bounds a smoke run. Cancellation stops the owned processes.

Sources are explicit in a development run: `--sources FILE` selects daemon bindings, and repeated `--session-source NAME` selects session captures. To exercise file watching, select `--session-source file-watch` and set `discovery.watch` in the source file. Unselected session sources are excluded. The session producer can write the selected sources, and explicit exclusions still apply. Derivations omitted from the source file use the deployment defaults. Watch mode also restarts after an edit of the source file and ignores its own output directory. A checkout has one development-stack lock, released when the process exits.

`cargo xtask history explain RUN` shows resolved arguments, stages and slow tests. `history compare BEFORE AFTER` compares passed runs with matching command, exact arguments, host and toolchain; `history compare-days DATE DATE` groups UTC days by those same fields. Parallel test durations are separate from wall time. Recorded overlap does not by itself establish resource contention. `NEXTEST_TEST_THREADS` selects test concurrency unless explicit nextest options override it, and the resolved setting is recorded with the run.

Crash cases share a two-slot nextest group, which bounds how many whole backfills compete for the test PostgreSQL at once while the rest of the suite runs beside them. The group changes scheduling only; per-test deadlines stay fixed.

Daemon process tests send SIGTERM during normal capture, while a broker
request receives no answer, and while a real PostgreSQL writer transaction
waits on a lock. The tests check the shutdown summary and ten-second process
deadline, then verify writer rollback, source retry, and confirmed-stream
progress after restart. The normal-stop test also compares source bytes
and readings across restart.

`cargo xtask coverage --output DIR --format html -- -p CRATE` uses a separate instrumented build. Formats are `html`, `lcov` and `json`; `coverage.json` retains LLVM data and `summary.json` records arguments, line coverage and function regions. `--threshold PERCENT` is an optional caller-selected threshold. Output directories are new; failed children, empty selections and malformed or missing reports are errors. The shared runner mechanics belong to [devkit](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/devkit/README.md).

## The synthetic world

The higher layer (episodes, presence, attention, project attribution, the
resume card; see [higher-layer.md](higher-layer.md)) is tested end to end on
one synthetic world: several projects on two hosts, with shell and terminal
reports with output, browser visits and tab focus, editor and file changes,
overlapping compositor and window-watcher records, physical input and
presence, a suspend and resume, Polylogue messages and tool calls, git
commits, task revisions, pull request, check and deployment observations,
records of unknown time, and a watcher outage. It includes:

- an episode crossing the logical-day boundary and one crossing a daylight
  saving change;
- an agent continuing in one project while the operator switches to another,
  and an agent producing focus and commits while the operator is away (the
  operator's session does not extend over it);
- a task closed before its check passes, a task resumed after five days, two
  tasks in one repository, an interruption while waiting on an agent;
- late evidence joining two provisional sessions, and another edit splitting
  one.

The journey through it, each step with its exact expected evidence:

1. Ask for the last activity in a project, or for a recorded time: the
   supported episode, its stated objective and its coverage come first.
2. Read the previous actions, files, commands and failures, pages, Polylogue
   evidence, the open task and the last verified outcome. The operator and
   background agents are told apart; an unknown next step is marked unknown.
3. Follow a claim through its exact and current citations to stored bytes;
   a page and an agent brief use the same links.
4. Replay the materials and run the derivations again; repeat with late
   evidence, archived and restored inputs, and changed rules. Exact citations
   still describe what was cited; current references and complete output sets
   reflect the revised evidence; removing all evidence of a grouping leaves no
   live grouping.
5. Produce the daily pack and the project card from one snapshot: figures
   conserve time, a window's frame is not focus, outcomes cite exact
   revisions, contradictory evidence survives a small presentation budget.
6. Repeat without the outside analysis tools the higher layer replaces, and
   compare against direct Polylogue, shell and git evidence on an equivalent
   sample; known defects of the older tools are corrected, not matched.

The world passes when every specified fact and outcome is present, none is
invented, and every claim and number resolves to its evidence. Evaluation
results are stored as answer events, so they replay and compare
across versions of the derivations.

## Properties tested

Integration tests are one binary per crate (`crates/<crate>/tests/integration/`)
with one module per area, so each crate links its test dependencies once. The
query language's shared tests live in common's
[`query-language`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/query-language/README.md)
and run against Sinex's catalog as well as Polylogue's.

These properties hold for every input; the tests named are where to look when
one changes:

- An admission batch commits whole or not at all, and commit positions are dense, in batch order and never regress (`events_and_progress_commit_together`, `commit_seq_is_dense_and_in_batch_order`, `a_second_transaction_waits_for_the_first_to_commit`).
- Admission commits while a real snapshot-importing `pg_dump` retains its shared staging-template lock, with the dump held at a later relation until admission finishes (`segment_copy_keeps_holes_and_the_hold_state_while_the_writer_advances`). Private batch payloads disappear at commit (`private_stage_discards_payloads_at_commit_and_reopens_from_template`); the full backup restore test resumes source admission through the restored template.
- The database restore rejects a plain event cursor from a divergent history
  at the same sequence even when the original dump contains the cursor key.
  A fresh cursor works and the enduring store identity and wrapped key survive
  (`legacy_restore_refuses_a_cursor_from_a_divergent_history`).
- Disk warnings use committed samples from the local host. Reopening the evaluator keeps the original evidence, fires once per threshold and rearms after recovery (`committed_disk_warnings_follow_the_local_host_across_restart`, `storage_crossings_reach_the_host_once_and_rearm_on_recovery`).
- One writer: a second claim is refused (`only_one_connection_can_claim_the_writer`).
- A crash at every point between segment append, sync, commit and truncate leaves no committed row citing missing bytes, and a normal restart reaches the uninterrupted run's state (`sinexd/tests/integration/crash.rs`: `synced_uncommitted_segment_tail_is_truncated_on_restart`, `partial_segment_append_recovers_without_advancing_its_cursor`, the `stage_killed_*`, `replay_killed_*` and `publisher_killed_*` cases).
- A frame from the ingress is admitted in one transaction and acknowledged once (`materials_then_events_are_admitted_and_acknowledged_once`). While the daemon stays up, one lost publish, acknowledgment, hint or fetch, or one failed admission transaction, leaves every frame one outcome with its bytes readable (`one_lost_command_or_failed_transaction_leaves_each_frame_one_outcome`).
- The ingress stream has no age limit, redelivers without a cap and refuses new frames when full rather than dropping an older one (`frames_never_expire_and_a_full_stream_refuses`). While admission stalls, producers wait on a bounded queue, frames wait on the stream and capture keeps writing its spool (`a_stalled_writer_makes_producers_wait_and_loses_nothing`, `frames_sent_while_the_writer_stalls_are_admitted_once`, `capture_only_binary_spools_before_daemon_and_resumes_over_nats_once`).
- After a broker outage the confirmed stream equals the commit log, and filtered consumers read events and lifecycle changes in commit order (`the_stream_equals_the_commit_log_across_an_outage`).
- What is live does not depend on the order deliveries arrive in, as long as each record's readings keep theirs (`deliveries_in_any_order_leave_the_same_readings_and_failures`, `newer_replaces_older_suppresses_one_live_per_key`). A confirmation at order 30 of a reading at 10 blocks a delayed change at 20, including after reopening the writer (`keyed_confirmation_across_materials_rejects_late_change_after_reopen`, `location_confirmation_rejects_late_change_after_reopen`). A replay under a changed parser equals a new store read with that parser (`a_replay_under_a_changed_parser_equals_a_new_store_read_with_it`).
- Comparing and applying two unchanged sequences give the same complete diff (`a_replay_of_two_sequences_reports_no_spurious_removals`). After a restart two concurrent continuations count the remaining work once. Both see the original scope and the same completed sequence (`live_admission_between_replay_ranges_survives_restart`).
- Live input is admitted while a replay is prepared, between replay transactions and ahead of queued bulk work (`live_admission_between_replay_ranges_survives_restart`, `live_admission_commits_while_replay_parser_is_paused_then_replay_resumes_after_restart`, `live_batches_go_before_queued_bulk_work`). An archive that a replay overtakes between two batches stops with what it moved, and no archived material keeps a live reading (`a_material_archive_overtaken_by_a_replay_can_be_accepted_again_and_restored`).
- A stated time is kept whatever its value and never replaced by the time of the run (`stated_times_are_kept_whatever_their_value`). A time that cannot be read makes its record a failure and leaves its neighbours alone (`invalid_timestamp_is_a_record_error`, `a_bad_record_is_a_failure_and_its_neighbours_are_stored`).
- A source cursor never passes an unadmitted record, and a refused record keeps its failure tied to its bytes (`source_content_refusals_keep_material_failures_and_advance_the_cursor`).
- Word-search ranking keeps the pair order of hand-graded judgments written before the ranker ran (`crates/sinex-store/tests/search-judgments.json`: exact identifiers, multi-word queries, Unicode forms, exclusions, class grants, split pieces and duplicate text), through the public reader and its paging; constant, inverted and identifier orderings of the same rows each break a judged pair (`word_search_ranking_keeps_hand_judged_pair_order`).
- A capture deadline reaps every capture child and its descendants whether the child was already capturing or still starting, and a failure names the phase reached: no PID recorded (start) or a process left behind (cleanup) (`capture_deadline_reaps_clipboard_and_audio_children`, `capture_deadline_reaps_a_child_still_starting`, `run_deadline_reaps_both_clipboard_selections`).
- Read models rebuilt from events equal the ones maintained incrementally (`search_modes_apply_to_live_indexing_and_its_rebuild`).
- Lifecycle state order holds after every operation: no live event has a non-live parent (`assert_state_order` in `sinex-store/src/lifecycle/tests.rs`).
- Archive moves whole chains; restore is refused while another reading is live; replay archives the readings it replaces, a failed preparation keeps every old reading, and a refused range rolls back as a unit (`archive_moves_whole_chains`, `restore_refused_while_other_reading_live`, `replay_archives_replaced_readings_of_a_material`, `a_later_material_read_failure_rolls_back_the_entire_replay_sequence`, `a_later_prepared_batch_refusal_rolls_back_the_entire_replay_range`).
- Derivations are independent of arrival order: any permutation of the same readings, ties in time included, gives the same state intervals, activity windows and spans, and command fusion (`every_arrival_order_lifts_the_same_intervals`, `every_arrival_order_gives_the_same_windows_and_spans`, `every_arrival_order_fuses_alike`).
- A signal's value or action outlet runs only after its attempt is committed as unknown and removed from the outbox, so a deliverer stopped mid-effect never repeats it (`an_effect_is_committed_as_attempted_before_its_outlet_runs`).
- A schema version this build has no steps from is refused unchanged, and a forward step records the version it reaches (`a_version_without_steps_to_this_one_is_refused_unchanged`, `a_forward_step_runs_from_its_version_and_records_the_next`).

The lifecycle suite is the core one: whole chains move together, restore is
refused on a collision, a replay is undone by archiving its chain and
restoring the previous one, tombstoned events never become parents while
replay and re-import create new readings normally, and as-of reads return
what was live at that position ([lifecycle.md](lifecycle.md)).

### Watch provenance

For a disjoint grouping, provenance in one answer costs one reference per
contributing reading. The integration fixture
`disjoint_groups_cite_only_their_own_mark_readings` counts UUIDs across the
saved checkpoint for a projected count over 32 marks in 16 groups. Before
row-specific provenance it stored 512 references in 38,351 bytes of
PostgreSQL `state::text`. With one answer in the evaluator it stored 32 in
14,226 bytes. JSON length includes the rest of the checkpoint and can vary
with the fixture. This measures reference duplication and serialized size
only. Overlapping matches can share readings. Change baselines, current
results and held firings can each retain their own snapshot. The evaluator
still reads complete answers and ordinary event rows still fetch their
record details individually.

## Crash tests

Crash tests stop the process at the real durability boundaries and reopen
through the normal path, which must treat what it finds as normal
([architecture.md](architecture.md) owns the durability order and the states
a crash may leave):

- between segment append, sync, commit and truncate;
- between an archive change and the recompute of the dirty keys it causes;
- between the transactions of a replay;
- around the publisher's acknowledgment on the confirmed stream.

A kill point earns its own test only when it leaves a different state.
Every statement inside one admission transaction leaves the same one (nothing
of the transaction committed), so a single kill inside the transaction covers
them; the kill before the run is registered and the kill after the segment
sync, with bytes past the committed end, are separate tests.

The ignored crash test
`an_external_history_survives_a_stopped_admission_and_remains_queryable`
runs the same kill, restart and reread over an authorized copied Atuin
history. It interrupts the real binary inside the admission transaction,
restarts it, compares the present commands with independent answers, checks
a public query's total and one independently chosen row, then reads the copy
again and requires no new events. Keep the copy outside the checkout in a
private directory holding `history.db`, copied consistently through SQLite's
backup API, and `expected.json`, whose `commands` object maps each present
row's `id` to its exact `command`
(`SELECT id, command FROM history WHERE deleted_at IS NULL ORDER BY id`).
The directory is passed through `SINEX_TEST_HISTORY_DIR`, which the
`focused` operation inherits:

```sh
SINEX_TEST_HISTORY_DIR=/path/to/private-copy agentctl job start \
  --project /path/to/checkout focused -- -p sinexd --test-threads 1 \
  --run-ignored only \
  -E 'test(an_external_history_survives_a_stopped_admission_and_remains_queryable)'
```

Its assertions report counts and omit command text. A synthetic directory
in the same shape exercises the route without private data.

## VM tests

NixOS VM tests boot the shipped modules
([operations.md](operations.md)) and drive them from outside:

| Test | Covers |
|---|---|
| `module` | module evaluation, service ownership, permissions and option wiring |
| `vm-stack` | the daemon, PostgreSQL, NATS and session capture on one machine, from enabled sources to answered queries |
| `vm-topology` | outside producers on a second machine sending over the NATS ingress |
| `vm-restore` | the backup and restore drill: a database rebuilt from a dump and the stored bytes |

Grants and refusals are observed, not read from rendered configuration: the
stack and topology tests publish with each fixture producer's deployed
credentials to a subject inside its grant and to another producer's ingress,
and expect the broker to accept the first and answer the second with its
permissions violation; the stack test sends the same status request with and
without the read token. The topology test checks the satellite's file change
by its exact source, path, producer identity and attested host. The stack VM
checks incoming writes as the session and standalone accounts, denies token
and segment access to the standalone producer, and runs `backup list` as
both the agent and the operator. The restore VM checks agent access with
no operator login configured.

Run `cargo xtask vm --output DIR`, optionally repeating `--scenario NAME`, on committed source so Nix and the run record use the same input. The runner attempts every selected scenario and preserves original build logs plus `results.json`.

The Rust suite tests GNU tar restoration of sparse files, file names,
extended attributes and access ACLs. Nextest runs the peak-RSS test in a
separate process. The Nix runtime package builds the binaries with package
tests disabled. The [landing queue](development.md#landing) runs the tests a
change can affect through `cargo xtask check` on the host; the scheduled
`check` workflow runs the whole suite on master. Run the VM checks
separately to exercise the packaged binaries.

## Fuzzing

Fuzzing runs as tests over the real boundaries: COPY encoding, manifests,
producer frames and the query parser. Bounded replay of each target's corpus
runs inside the regular test run, and so do property tests that generate new
query inputs on every run: queries assembled from the language's words, seed
queries with bytes changed, inserted or removed, and arbitrary text. The
scheduled `fuzz` workflow runs those properties on master twice a day through `cargo
xtask test --profile fuzz -p sinex-fuzz` with `PROPTEST_CASES=200000`. The
`fuzz` nextest profile selects the generated-input properties and lets them
run without the usual per-test deadline; a longer run is the same command
with a larger case count, not a separate command. The harness (`fuzz/`) is a workspace
member, so its tests build in the same feature resolution as every other
test.

## Benchmarks

Throughput is a product requirement ([architecture.md](architecture.md)), so
performance is measured, never asserted: no test checks elapsed time.

- `cargo xtask bench` stages a fixed sample of real inputs and runs the
  derivations over it, reporting input bytes, stored bytes per source,
  database and blob store size, timings, and sampled memory and load.
  Estimates for full inputs assume time grows linearly with input bytes.
- One root holds the list of real inputs (`sources.tsv`), the sample's
  manifest and copy, the lock its readers take, and the results (`out`):
  `--root`, else `SINEX_BENCH_HOME`, else `sinex/bench` in the XDG data
  directory. `--storage memory` puts a run's results in `/dev/shm`.
- Without a systemd user manager a run continues without its memory cap and
  reports the peak memory it could not measure as unknown.
- Benchmark PostgreSQL directories are released after shutdown. Temporary
  stores, synthetic inputs, copied binaries and runtime state leave with
  the processes that use them. Manifests, measurements and logs stay.
- `bench admit --events N` stages a generated shell history. Add
  `--concurrent` to append to a bound live source while search and confirmed
  publication run. `--mix 1,2,3,4` sets the relative counts of shell commands,
  journal entries, remote netflows and session editor reports, in that order.
  An optional fifth weight adds terminal recording events. For example,
  `--mix 1,1,0,0,8` gives the cast four fifths of the population. Its first
  event is the session header. The rest are output records of varying sizes
  in sequence. Only the cast is generated, without a companion event log.
  Counts use cumulative shares rounded down, so each differs by less than
  one event from its requested share. The default is `1,0,0,0`.
  Mixed histories alternate untimed and timed commands. The first two journal entries have zero
  and two search pieces. The check compares (event, part) pairs after the
  consumer reaches the commit frontier. Coverage has its own count.
  Concurrent rates divide new inputs (searchable ones for search) by time
  through each consumer's observed completion, excluding prefill from the
  numerator. Both positions must cover the same head. The last confirmed
  stream sequence includes any discarded prefix.
  With nonzero `--prefill-keys` the disposable cluster checkpoints after
  consuming the journal prefill. This makes first writes to existing pages
  incur full-page images even in a short run. Use journal traffic in the
  measured mix to revisit that key range. The checkpoint belongs to setup,
  with its duration in `prefill_checkpoint_s`. Older runs without this field
  did not force a checkpoint. The before and after snapshots include
  pg_stat_checkpointer to identify further checkpoints during execution.
  Retained message counts describe only the part still in the stream. WAL bytes, full-page images
  and syncs include background activity. Syncs per admission batch divide
  the WAL fsyncs across all backend types and contexts in PostgreSQL 18’s
  pg_stat_io by the measured admission batches. A missing, reset or
  decreasing counter makes the sync count unknown.
- `bench catchup --events N` exercises new, repeated, archived and replaced
  Takeout readings. It replays the first generation, checking that every
  live record has one archived counterpart with the same material, location,
  hash, time, key and payload. It then derives and checks parent links.
  The broker binds at the empty store before staging. Each phase restarts
  the same stream and measures consumer catch-up from its prior checkpoint.
- `bench query --mix 1,2,3,4 --events N` checks protected prefix and regex probes
  against counts from the numbered inputs. Its timings are database plans,
  excluding client and transport time.
- Generated runs use devkit history and identify the input by the BLAKE3
  digest of length-framed roles and contents, including any prefill. Use
  10, 100 and 1,000 for small checks. Larger series of one, three and ten
  million require an isolated measurement host. The generated mix is a
  fixture. Journal and editor fixtures use single checksummed streams.
  Compare `population` with the same field of `bench run` before
  using it as a proxy for real traffic. Each kind reports JSON payload
  byte buckets (base-two logarithm rounded down), keyed and derived counts,
  and parent totals. For journal messages and terminal output each bucket
  also splits by the lower byte bound `value_from` of the message or the
  original JSON token respectively. Each row gives the minimum, maximum
  and total value bytes. Add counts across these rows to recover a whole
  payload bucket.
- Generated runs check the stored sizes after timing. JSON byte buckets
  are 6–7 for commands, 7 for flows and editor reports, 8 for cast headers,
  8–10 for output and 8–11 or 15 for journals. The two variable-size
  inputs also require exact counts by value length. The terminal bands
  start at 10, 20, 83, 95, 211 and 579 bytes, with 10, 42, 23, 15, 9 and 1
  records per hundred outputs. The generator permutes each hundred and
  starts at position one after the header. Each journal stream starts
  with an empty message and a 32,776-byte message. Each subsequent
  hundred has 92 messages below 256 bytes, six from 256 through 511
  and two from 512 through 720. The 10th, 50th, 75th, 90th and 99th
  percentiles are 32, 80, 149, 190 and 550 bytes. This models journal
  text length only. The synthetic metadata is shorter than a full
  system journal envelope. Keep older uniform-padding runs separate.
  Partial cycles and prefill count separately. A mismatch
  leaves `correctness.payload_size_errors` in the run directory and keeps
  the run out of history. These are fixture guarantees. Real samples have
  no such limits.
- Real samples can include `sinnix-lake` (day files
  under the lake root for `bench run --host HOST`), `journald` and `integration-socket`
  (spool directories).
- A change is measured with paired runs, before and after, on the same
  sample and machine.
- Reports carry the hardware-independent figures (bytes and WAL written per
  event, syncs per commit group, utilisation of each pipeline stage)
  alongside the absolute rates of whichever machine ran them. Targets are set
  in those figures; host tuning belongs in deployment configuration.
- Development cost is compared the same way: database setup, test
  compilation and test execution are timed separately, a run on a seeded
  build directory is compared only with another seeded run, and the first
  build after a dependency-profile change is reported apart from warm runs.

### Live admission during split replay

The paired admission tests run the real writer against two disposable
PostgreSQL databases. Both start with the same zsh or Atuin history part.
A second binding submits 100 one-command source
batches, one outstanding at a time, first alone and then from the start of
the first replay transaction. The batch limit is the reading count divided
by 101, rounded down, so a normal part has at least 101 turns. The test
rejects a pair unless every live commit in the second run falls strictly
between the first and last replay commits. It also checks that the replay
reproduced the original records.

For a real part, put an authorized complete copy named `zsh_history` in a
private directory outside the checkout. Supply one part (up to 64 MiB)
with at least 101 readings and no partial final command. Run the ignored
case on an idle host:

```sh
SINEX_TEST_HISTORY_DIR=/path/to/private-copy agentctl job start \
  --project /path/to/checkout focused -- -p sinexd --bin sinexd \
  --run-ignored only --success-output immediate \
  -E 'test(paired_live_admission_on_copied_part)'
```

To replay Atuin instead, supply a standalone `history.db` made by SQLite
backup in the private directory and select
`test(paired_live_admission_on_copied_atuin)`. Keep the backup closed.
The test refuses a WAL or rollback journal beside it. Each run uses the
Atuin driver to turn the same snapshot into one full pass. The reported
digest, bytes and records describe the resulting row material. A database
file and a linked sequence of incremental passes have different identities.

Record the tested revision and host conditions with the job. Its JSON
reports the parser, part digest, bytes, record and reading counts, limit,
turn count, longest writer hold with its input bytes, and the
[submission-to-commit p99](admission.md) for each run.
The producer prepares its input before submission. This measures writer
admission with explicit splits. Automatic turn sizing, transport and
parsing latency are outside the comparison. The synthetic test establishes
ordering and completeness only.
