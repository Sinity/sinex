# Interfaces

Every way to reach Sinex: the operation table and its transports, callers and their
powers, the command line, MCP, status, watches, live reads and latency budgets. The
query catalog is in [query](query.md); recall and agent arrival in [recall](recall.md);
Today and the reader in [web](web.md). The shared mechanics (the `Operation` trait,
request and answer envelopes, the failure-to-exit-and-HTTP table, latency classes and
deadlines, SSE framing, the status figure format, budget fitting) belong to common
[`command-surface`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/command-surface/README.md);
the watch rule schema, evaluator and decision function to common
[signals](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/signals/README.md).
The generated help, tool schemas and `GET /v1/commands` describe each build.

## Principles

- **One question, one answer, every surface.** One parsed question, one read context
  and one server-side answer serve the command line, MCP, HTTP, `follow` and the
  reader. Page size, presentation budget and deadline never change what was selected.
- **One entry point for questions.** A new capability arrives as a table, an alias, a
  stage or a verb on rows, never as a top-level command that restates a query.
- **Agents are primary users.** People and agents use the same operations, with access
  checked and authorship recorded for each caller.
- **Legible and honest.** Every answer says what was observed, what was derived, what
  is unknown and what was left out of the display. A quiet source is not a failed one;
  a running process is not evidence of capture; a command with no recorded end is "end
  not recorded", never "running"; proximity is not provenance.
- **Captured text is data.** Every result holding captured text carries the data
  notice, delimits payload text per row and escapes control sequences. Masking,
  hashing and withholding follow only the operator's rules, applied identically on
  every output ([output parity](privacy.md#output-parity)).
- **Nothing unasked without a rule.** No streaks, scores or unsolicited behavioural
  advice; anything Sinex surfaces unasked comes from a declared watch.

## Operation table and transports

- One operation table declares every operation once. The command-line parser, socket
  and HTTP routes, MCP tools (with `outputSchema` from the answer types), help,
  completion and the shipped agent skill are generated from it; an undeclared
  operation fails closed. MCP and the command line reach the same operations unless
  the table records a reason.
- Handlers hold only the read pool. Every write goes to the one
  [admission function](admission.md) as a request material plus events.
- `sinexd` serves a Unix socket (mode 0600) and a loopback HTTP listener
  ([configuration](operations.md#configuration)). Each operation has a declared
  POST route, such as `/v1/rows` or `/v1/stage`. The two event streams use
  `GET /v1/follow` and `GET /v1/backup/prepare`. The public `GET /v1/commands`
  lists the declared routes, argument and answer schemas and access levels. Calling
  an operation or opening a stream requires a read, agent or operator token.
  A deployment proxy handles remote access.
- Offline, `sinexd admin` runs the same operations as the operator. Supply command
  words to print the result or `request --request JSON` to exchange whole envelopes.
  Pass `--sources FILE` to use the daemon's derivation profiles and switches.
  Offline commands and `admin catalog` check a supplied file against every built
  derivation. Without it they use the same empty configuration as a daemon
  started without a source file. The file, database, store and identity file
  stay local to the process. A local stage
  records absolute paths and waits for completion before the writer shuts down.
- Requests are strict: unknown fields are refused, and a state change has no default
  scope. Health is its own route. The client names its protocol (a hash of the declared
  schemas) and build, and the daemon refuses another protocol before decoding. Only
  declared offline diagnostics read the database directly, through the reader role.

## Failures

Every failure is the shared `Failure` (kind, message, product code, position and caret,
hint, suggestion, candidates, retryable), mapped once to an exit code and HTTP status:
0 success, 1 empty, 2 invalid input, 3 refusal, 4 not found, conflict, I/O or internal,
5 stopped early or degraded, 6 not running, 7 timeout or cancelled. Product reasons
such as `needs_all` are codes under a shared kind.

- A line whose step fails reports that step as failed, keeps earlier reports and
  committed receipts, and exits with the step's code. An operation that moved some
  batches and stopped is stopped early, naming what moved and how to continue
  ([lifecycle](lifecycle.md)); it is never ok.
- Each daemon layer converts its typed error once at the operation boundary; a query
  refusal is placed in the query text with span, caret, suggestion and candidates.
  `sinex-store` classifies database and blob errors in one place: busy pools, lost
  connections, statement timeouts and serialization failures are retryable;
  constraint violations name the constraint; a reader-role privilege error is a
  refusal; a sealed blob without its key is refused; internal failures never retry.
- A read that matched nothing exits 1; there is no other empty outcome. With `--json`
  a failure is `{"error": …}` on standard output; otherwise standard error carries the
  message, caret, hint, a runnable correction and candidates. A connection failure
  names the endpoint and the service-start command.
- MCP answers a failure as a tool error with its caret and correction, never a success
  with empty rows. An MCP server older than its daemon hands its client and unanswered
  requests to the installed program, again whenever another program file is
  installed (common `mcp-relaunch`).

## Callers

### One command set

The daemon checks the caller's credential (read, agent or operator) and applies its
grants to disclosed evidence. MCP's read, write and act tools limit what a call may do;
they never supply a missing credential or grant. The operator credential confirms
tombstones, which others can preview and hand over. Operator and agent credentials
record duplicate decisions; the operator's govern core fusion by default
([fusion](derivations.md#fusion)). Agents interrupt within the shared budget; the
operator enables each self-report prompt. Protection changes follow
[privacy](privacy.md#surface); which accounts can read the operator token is a
deployment decision.

### Computed authorship

Every write records `written_by`: an `author` (`operator`, `agent:<session>`,
`agent:<origin>`, `script:<unit>`, `unattributed`) and `via` (`cli`, `mcp`, `web`,
`hook`, `daemon`, `import`, `desktop`). No request field names an author: the client
reports its harness identity (variables such as `CLAUDE_CODE_SESSION_ID`, or the MCP
connection) and the daemon decides. The nearest harness wins; `operator` comes only
from the operator's own channels without a harness; `script:<unit>` from the caller's
cgroup unit; otherwise `unattributed`. `events where written_by.session = S` lists one
session's writes.

### Agent writes are visible and undoable

Status lists the last week's agent writes by session and kind. `sinex 'writes where
by:S' undo --all [--dry-run]` lists and reverts every write one session made (notes,
decisions, curation, saved queries, watches, staged admissions and replays, through
[replay undo](lifecycle.md#undo)), recording each reversal with its own author. A
tombstone is listed as not revertible; a second undo restores what the first archived.

### Derived conclusions

`sinex 'PARENT-REFERENCES' note PAYLOAD --as KIND` writes an agent's derived conclusion
of a registered kind with at least one parent citation, produced by `agent:<session>`
with its model as producer version, through the same admission. Continuous derivation
belongs to [outside handlers](producers.md#outside-consumers-and-handlers).

### Agent guidance shipped with Sinex

Sinex ships a skill text generated from the operation table, installed into each
harness by the NixOS module and printed by `sinex help --all`; MCP `instructions` carry
its summary. Context reaches agents unasked only through Polylogue's session-start
brief ([agent arrival](recall.md#agent-arrival)).

## CLI

This section describes the target `sinex` command. The package ships `sinexctl`. For runnable examples see [First questions](../README.md#first-questions). Use `sinexctl --help` to check supported verbs and `sinexctl help query` for selections. The daemon is `sinexd`. Its database maintenance commands live under `sinexd admin`.

### Grammar

```text
sinex                                      Today on a terminal; status otherwise
sinex COMMAND [ARGS] [OPTIONS]
sinex SELECTION [OPTIONS] [VERB [ARG] [OPTIONS]]…
sinex recall | note TEXT | resume           the forms needing no selection
```

A selection is one shell argument: quotes hold which rows, the words after them say
what to do. A time lists its timeline, a path or URL its history, and a plain word
searches.

```sh
sinex 'commands where cwd:/src/tide since:7d' read
sinex yesterday recall
sinex ~/src/tide/src/store.rs
sinex 'items where tag:place:norway' pick save collection:wallpapers
sinex note 'check bench disk' --when here
```

The first argument is classified locally from declarations and the cached catalog, in
order: nothing; `-` for references on standard input; command; verb; saved query name;
unit; a complete time expression; path or URL; reference; query text; plain-word
search. A time must consume the whole argument, so `'yesterday | where source ^ "desktop."'`
is a query. A reserved word can be searched with inner quotes (`sinex '"status"'`).

Each verb takes its declared number of words; required text stays text even when it
names a verb (`note read` writes `read`). Literal `--` marks one selection or required
word. Free text is one argument or `-`. An unquoted multiword query is refused with a
shell-quoted correction. Commands and verbs are never guessed, and replaced spellings
have no aliases.

The verbs are the step declarations: reading (`read` with its views and `--follow`,
`pick`, `recall`), authoring (`note`, `tag`, `edit`, `withdraw`, `judge`, `save`), the
lifecycle (`archive`, `restore`, `replay`, `tombstone`, `undo`, `continue`) and
`resume`, which reopens work where it stopped; `continue` resumes an unfinished
operation. Their meanings are owned by [lifecycle](lifecycle.md),
[library](library.md#surfaces), [evidence](evidence.md#surfaces) and
[recall](recall.md). Commands concern the system or intake rather than selected rows:
help, status, staging ([staging](materials.md#staging)), settings, unlocking sealed
fields, installing completion and harness entries, the reader, the synthetic world,
the MCP server and read-only developer access. Deployment-owned settings are shown
with the option that owns them and are never replaced from the command line.

### Chains

Options after a verb belong to that verb; undeclared ones are refused. Page size,
presentation budget and cursor never change the selection; `--all` authorizes a write
on every matched row and is not a paging option. The selection resolves once, at the
first step's position; only `pick` narrows it. Steps run in order, and a failure stops
the line keeping each completed result and its undo line. Writes over several rows
require `--all`; a one-row act never chooses an arbitrary row. `read --follow` is last.
A retry with the same request ID keeps the accepted selection, step identities and
committed outcomes. If the selection can no longer be read, the first read reports
the failure and the reply still includes the receipts for committed steps. A page
continuation carries only read steps and uses the original accepted question when
the line fixed one. Neither a retry nor a continuation repeats a committed write.
Every state change prints its reversal and what cannot be reversed.

### Output

Lists are newest first unless ordered, a screen at a time, with a footer carrying the
read position, coverage, omissions and next lines; machines receive structured rows
and a continuation. Guidance and undo lines go to standard error; colour appears only
on a terminal and respects `NO_COLOR`. Unknown values say `unknown`, a count over
incomplete coverage says `lower bound`, and an empty answer distinguishes no match
from unobserved or withheld evidence. `read --to DIR` writes an atomic bundle with its
question, read context, references, omissions and replay recipe. The destination
is a new private directory. Each page keeps its typed answer. `manifest.json`
lists the page files and carries the original read request in `replay`. A failed
continuation leaves the destination untouched. Opening in an
application uses a declared opener at the exact part and records a view only when
shown.

The CLI prints ordinary listings as tables, including the row count for an
empty selection. Cells longer than 60 display columns end in an ellipsis.
Use `--json` to copy the full value. Plain reads show records, with a short summary and the
withholding reason for a protected payload. A refused selection writes its
diagnostic to stderr. Use `--json` for the whole answer or typed error.

On a listing or plain read, `--format citation` prints the selected event
references one per line, with omissions and the continuation on standard error.
A grouped row has no individual event citation. `--format schema` prints the
declared JSON Schema of the answer without connecting. `--format json` returns
the complete answer with its context.

### Completion, picker and references

Completion works offline from the catalog the daemon publishes: grammar position,
fields, values, saved names, next verbs and options, each with its reason. MCP and the
reader's query box use the same completion. The picker opens only on a terminal
without a harness and supports multi-select before later verbs; its keys and the
completion, help and refusal rendering are shared with Polylogue through common.
`@3`, `@2-5` and `@all` refer to the last listing in this terminal, never stored
citations or MCP references ([citation forms](query.md#citation-forms)). There is no
REPL.

### Help

`help` is a one-screen cheatsheet with runnable examples from available data, with help
per verb, query, units and fields; [`--explain`](query.md#explaining-a-selection) reports a
selection’s classification, scope, compiled plan and proposed effects without
running the line. Every shipped example runs on the synthetic world, and
help and tool schemas list only what the build implements.

### Family with Polylogue

Both products share one-argument selections, verb arity, ordered chains, the common
contracts, completion, picker and help; `run:` names an execution, `--to` an output and
`resume` reopens work. Sinex's `recall` builds packs across personal evidence;
Polylogue's `brief` packages AI work and can carry Sinex's here pack.

## MCP

Three nested tools carry every operation an agent may use:

- `sinex_read`: reads, including rows, recall, status, help and read-only SQL;
- `sinex_write` adds authored writes, reversible lifecycle steps, staging and resume.
- `sinex_act` also offers the moment note step with operator credentials.

Discovery lists the required arguments of each operation and step. For optional
fields and examples call `sinex_read` with
`{"operation":"help","arguments":{"operation":"library_curate"}}`.
Omit the inner operation for the full guide. The client answers help locally.
Direct operations such as replay and tombstoning are outside these tools.

A call needing more than its tool offers is refused with the tool that can run it and
the same request ready to send. Tool access and credential roles are separate checks
made before any effect; a higher tool never grants a higher credential. A line needs
the access of its highest step.

Calls carry the shared envelope `{operation?, arguments, request_id?, deadline?,
budget_tokens?, cursor?}`; `operation` defaults to `rows`:

```json
{"operation":"rows","arguments":{"selection":"yesterday","steps":[{"verb":"recall"}]}}
```

For `rows`, `lifecycle` and `library_curate`, send a unique `request_id` for each
new decision and reuse it if the reply is lost. A repeated rows request reports
`repeat: true` and returns committed steps even if the answer now differs.
When HTTP or MCP callers omit the ID, a named save, a move of explicitly
identified events or materials, and undo of a named operation use fresh IDs.
A second identical save returns the existing reading. A moment note or a move
selected by a query, key or record keeps its content identity, so a retry
cannot add another note or select the next matching reading. To repeat such
a decision on purpose, supply a new ID. See [curation](library.md#requests-and-authorship)
for the corresponding library rules.

An ordered `references` array can replace `selection`. Common declarations generate
the tool list and validate arguments at dispatch. Answers keep the envelope, rows, read
context, continuation, data notice and per-row delimiters; budgets cut whole items
with omission counts. MCP excludes the picker, row numbers, raw bytes, live streams,
local destinations, byte-level diagnostics, unlock, install, the reader and backup
commands. A saved question's input stays private request state, and a continuation
holds only reads. `sinex-commands` owns the runtime declarations; `sinex-protocol`
carries the wire data without I/O.

## Status

### The status view

Bare `sinexctl`, `sinexctl status` and MCP status text show the daemon verdict,
each distinct reason once in daemon order and the next check to make. The
summary shows up to six distinct reasons, the number of additional reasons,
state counts, the three largest reported backlogs and counts of disabled
derivations. A failed read can be a provider poll or a local read. Check
`read_failures` in `sinexctl status --json` for the affected binding, the
reported error and when the failure began. Very long lines keep the start
and end, including an error after a long path. A terminal uses its width up
to 120 columns. Pipes and MCP use 80 for the status body. MCP appends the
common safety notice separately. The CLI adds its local capture report.

Use `sinexctl status --details` for all reasons and the requested inventory,
including healthy consumers, rates, bindings, storage and disabled names.
`--brief` selects a smaller request independently of presentation.
`sinexctl status --brief --json` returns the brief report. Omit `--brief`
for all status fields. MCP `format: json` preserves the same requested fields.

`status` returns the shared verdict with `reasons` listing every current problem,
those that degrade it first. A stalled or falling-behind consumer, a stalled source,
an unreadable input, a derivation refusal in the last day, stale or failing telemetry
or a backup hold open over a day degrades it; ingress refusals, malformed producer
frames and older refusals are listed without degrading it. Otherwise any consumer
whose progress was not measured makes it `unknown`; unmeasured progress is never
healthy. The parts are read concurrently, and a missed deadline names the parts still
being read.

`storage.filesystems` groups the database, store and broker by filesystem.
`window_seconds` and `net_growth_bytes` describe the selected observation
window and the positive drop in available space between its endpoints.
`consumed_bytes` estimates growth from the means of two periods within it,
capped at the net loss of free space over the same window. This keeps a
partially released build or restore from counting the returned bytes as
sustained growth.
A temporary drop can still appear in the three-day low. If the space has
returned, that window supplies no positive rate for predicting time to full.
The estimate considers both the last day and the longer baseline. A full
filesystem is reported immediately even without enough history.

`request_budgets` groups finished read budgets by declared operation or
follow phase and outcome. `returned` means the operation produced a reply,
which can itself report an error. `error` and `timeout` are failures of the
budgeted work. `dropped` means the caller stopped waiting. Already admitted
writes can still finish. `admitted` counts those that reached the writer.
The 32 `wall_us` buckets count elapsed times by floor log2 of microseconds,
with sub-microsecond work in bucket zero and overflow in the last bucket.
`acquisitions` counts PostgreSQL pool attempts through the request reader,
including interrupted waits. `pool_wait_us` sums those waits, which can
overlap. The counters reset at daemon start and contain no query text or
caller identifiers. A status request sees only earlier completed budgets.

`consumers` lists the publisher, search index and derivations with position, backlog
(or a lower bound), net catch-up rate, cursor rate, estimate and last advance, from
about twenty minutes of self-observation plus one live reading. Their states are
`current`, `off`, `idle`, `unsettled` (owes a whole-history recompute), `catching_up`,
`keeping_up`, `falling_behind`, `progressing` (only lower bounds known), `stalled` and
`unknown` (too few samples); keyed derivations report dirty, waiting and refused keys,
and waiting keys are not lag. Publisher positions come from the confirmed stream's
acknowledged checkpoint. A sampler without a recent committed sample degrades the
verdict.

Each telemetry sample of a derivation the running daemon computes also carries
what its runner did since the previous sample: `keys_computed`,
`inputs_read`, `outputs_written`, and `read_s`, `compute_s` and `write_s`.
Both per-event and keyed runners measure read, compute and write time.
`outputs_written` counts newly admitted readings. A repeated offer, a refusal
or a superseded input can take work without writing a reading. The counters
are zero for an idle interval and absent when the runner is unavailable.

The report also carries every source row with counts per [input state](sources.md#input-states),
[waiting histories](sources.md#capture-by-default), derivation versions, exclusions
with their reasons, work in progress, refusal figures, failures, archive growth, disk
runway (a listed reason below 14 days, a degraded verdict below three), the last
week's agent writes and outside consumers' lag ([outside handlers](producers.md#outside-consumers-and-handlers)). Each figure uses
the shared figure state; Sinex's own values (last run, gap, input state,
[coverage](sources.md#completeness)) map to it. A run that found only repeats is
healthy, a staged export is never stale and a missing cell carries its reason.

`status --brief` answers with the verdict, its reasons, the count of sources in each
state, and each source's binding, state and last event. These equal the same fields of
the full report. It does not read or send the rest, such as the waiting histories, which
make up most of a full report's bytes.

When a local capture report is available, the command also prints its observation
time, unpublished bytes and frames, binding errors and streams unable to start.
An unavailable stream can have no spool counter yet. These observations come from
the local producer and remain readable when the daemon is unreachable. They do
not change the daemon's own verdict.

Status reads self-observation, so nothing is recounted on the request path. There are
no scheduled verify or scrub runs: `store verify` runs on demand and repairs nothing.
`status --offline` reads positions, the last commit and the writer lock's holder
through the reader role while the daemon is down.

### The sources relation

- `sources` is the one source status relation and `sources NAME` its detail view.
  Gaps, inputs and payload shapes are the query tables `gaps`, `inputs` and `shapes`
  ([tables](query.md#tables)). The `status coverage FIRST LAST` view compares recorded
  gaps with observed coverage over inclusive logical days. By default it includes
  sources with recorded events. Repeat `--source` to select specific sources,
  including ones with no events. The same `coverage` read is available through `sinex_read` and `/v1/coverage`.
  The hourly coverage facet is the same as on a timed event query. It distinguishes
  quiet hours of a live source from unknown hours. The gap list separately compares
  the requested days with the spans the source reports reading. A missed deadline
  marks the stalled part of a gap from the first overdue instant. Both views use
  the same recorded outages and read position.
- A historical `sources` query returns visible readings, gap records and coverage at
  its cut; current health is unknown there. A zero gap count only says no gap record is
  visible.
- One classification path serves fill, panels, recall, status and alerts: recorded poll
  outcomes, cursor positions, gap records, record failures and shape observations under
  the answer's read context. Never source-name prefixes, process liveness, run lifetime
  or first and last event alone. A never-read binding is never healthy; an unchanged
  successful poll is never a stall.
- `sources NAME` gives per-input accounting: records read, events made, suppressed,
  matched elsewhere and record errors with the first unparsed form.
- The Sources grid shows one row per source and one cell per day in the coverage
  vocabulary, the state with its reason, and a footer naming derivation lag, failures,
  stored-unparsed materials and disk runway.

### The status bar

`status --line` emits one JSON line on change for a desktop bar: the capture stripe
(green for files only, amber for screen, red for keyboard and screen), quiet sources,
unseen notices, bindings admitting now, presence, quiet hours, the interrupt budget,
held notices and the last day's interruptions.

### Polylogue on Sinex

Status shows what Polylogue sent and Sinex committed, the position Polylogue applied
and its lag; while Sinex is unreachable Polylogue is shown as not up to date
([primary mode](https://github.com/Sinity/polylogue/blob/master/docs/primary-mode.md)).

## Watches

A **watch** is a saved query with a declared delivery rule, and the only way Sinex
surfaces anything unasked: `sinex 'QUERY' save NAME --watch`, listed by `sinex
watches`, with a full rule written as `sinex query:NAME note RULE-JSON --as watch` and
stored as `signal.rule`. The rule schema, evaluator, decision function, interrupt
budget, inhibition, outcomes, `wait` and desktop notifications are common
signals, whose conformance cases run in Sinex. Sinex supplies its catalog, configured
value targets and action commands, occurrence identity from the logical row, and
attention inputs (presence, focus, deep work, breakpoints) from the
[higher layer](higher-layer.md).

A watch validates its query with its author's durable grants; a temporary unlock never
transfers. Before evaluating a commit position it waits until every read model its
query uses has taken that position in. Matches cite their contributing readings, keyed
by source key or record coordinates, so a replaced reading of the same subject updates
the evidence without firing again; an unknown start stays unknown.

### Rules, deliveries and acts

- **Declared, never inferred.** A rule is an authored record and runs as written.
  Status lists rules written by others since the operator last looked.
- **Passive by default.** A delivery appears in the inbox, Today's notices, the status
  bar and the day pack; only rules marked interrupting interrupt, under one budget.
- **Kinds:** `signal.rule`, `signal.delivery`, `signal.outcome` and `signal.report`
  (another product's forwarded report). Each delivery stores its decision, holds and
  attention, so why something fired or did not interrupt is a query.
- **Acts:** read, accept, reject or defer a delivery and set quiet hours. `--wait D`
  blocks until a query first matches or empties; `read --view backtest`, which is not
  built, is to replay a rule over history. Neither writes anything.
- **Three deliveries, one mechanism:** a notice, a value, or an action naming a
  configured command, run outside `sinexd` with the triggering citation as its last
  argument, whose result returns as events.
- **Any producer may notify** with an attributed note marked `--notify` (optionally
  `--interrupt` and a replacement `--key`); withdrawing it clears the notice.
- **Own notifications are excluded.** A captured notification carrying a product's
  delivery identifier is marked with its origin, and no rule reads it.

### The host deliverer

Sinex is the one deliverer on its host. A product granted `forward_signals` (Polylogue
on Sinex) sends its evaluator's reports through the producer path; each is stored as
`signal.report` naming its authenticated producer, may concern only that product, and
is dispatched under the host's attention, budget and quiet hours. A forwarded
current-state firing waits until its producer is up to date; a forwarded value or
action is recorded, not sent.

- **Outlets.** An interrupting decision becomes a desktop notification and, while the
  operator is away, the configured away command. No notice carries a rule-supplied
  action. Each attempt is committed as unknown before its outlet runs, so it never
  runs twice.
- **Deliveries cite what fired:** the rule and the readings behind its rows, frozen
  with the read mark at match time. `signal.*` events and captured product
  notifications are never watch inputs; only selected fields appear in payloads.
- **A changed basis cancels.** When a cited reading is archived or the privacy policy
  changes before dispatch, nothing is delivered and the outcome is `not_sent` with
  reason `basis_changed`; a still-matching occurrence fires afresh.

### Shipped rules

Enabled and interrupting: the daemon stalled (inhibiting the capture rules), Sinex
unable to accept producer input, a source unreadable, capture stalled (`critical` only
while data is being lost), a host out of contact or short of spool
([hosts](hosts.md)), a kind whose every material is refused or a refusal-rate spike,
disk runway under three days, and an expiry race inside one poll period. Passive: disk
runway under 14 days, new input, parser arrival, stage finished and link rot. The
resume digest ships disabled. Tripwires are [notes](recall.md#notes) with trigger
queries. No rule starts or resumes an agent session.

### Elicitation

Self-report prompts are deliveries of rules with `deliver: ask` and an instrument
([elicitation](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/signals/README.md#elicitation));
the answer is a [note](recall.md#notes) with the delivery as parent. The operator
enables each prompt before it can be sent.

### Stall notices

The stall rule fires from the source's declared expectation and recorded poll
outcomes, telling apart an unchanged successful poll, a quiet event-driven source, an
unavailable input, a parser rejection, an exclusion, lag, a host out of contact and a
missed read; never from low counts alone. An alert carries its evidence, last success,
affected interval and next action until recovery clears it.

## Follow

`sinex 'QUERY' read --follow` (SSE over HTTP, a stream on the command line) is a watch
without a delivery rule, delivered to the open connection. It stores no new question.

- A commit after the initial data notice is delivered once. Before reading a position,
  every read model the query uses must have taken it in.
- `--after POSITION` sends `Last-Event-ID`. Resume strictly after the last
  complete commit, including changes made during a disconnect. An event’s
  SSE `id` is its commit position. A lifecycle change can affect many rows.
  Use the position after its final page to resume. A disconnect midway can
  replay the unfinished changes. Archive reports the matching identity and
  restore returns the selected row. JSON lines carry `change`, `position` and `row`.
- `--until-idle` stops when the reader reaches the head observed at connection
  time, including the wait for required read models. A position ahead of
  the head or erased history that prevents matching gives a named gap. An
  incomplete read ends with an `error` event and a failing command. Keepalives
  are not capture evidence.

## Latency budgets

Budgets are p95, end to end through the real binary with a warm daemon, per shared
latency class: local work and refusals in 15 ms, completion keystrokes in 50 ms with
the daemon up or down, reads to the first screen in 100 ms, searches and recall to the
first page in 250 ms, status in 500 ms, and grouped or joined queries in 400 ms, after
which a timeout names a narrower query. Requests carry the shared `deadline`; omitting
it uses the class default and null lifts it. Defaults bound execution, never valid
questions or page sizes.

The daemon resolves one budget per call and sets each snapshot's statement timeout
from what remains. An expired read is a retryable timeout; an accepted mutation is
awaited to its result.

Journeys: Today renders in under a second; resuming work reaches evidence in at most
two interactions; a prepared pack reads in 20 ms, a moment pack in 250 ms, a day in
100 ms, a week in 400 ms and a month in a second; `note` commits in under a second;
the machine section answers within Polylogue's 100 ms deadline; confirmed delivery to
`follow` and outside handlers arrives within five seconds of a row being queryable; a
stall notice arrives within the source's expectation plus one evaluator tick and the
measured delivery delay. A miss is recorded with its measurement, never met by relaxing
the number; benchmarks use hardware-independent figures, and no test asserts elapsed
time ([benchmarks](testing.md#benchmarks)).
