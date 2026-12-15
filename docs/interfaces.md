# Interfaces

Every way to reach Sinex: the operation table and its transports, callers and their
powers, the CLI, MCP, status, watches and stall notices, live reads, and the
latency budgets. The query catalog and its behaviour are in [query](query.md); recall
and agent arrival in [recall](recall.md); Today and the reader in
[web](web.md). The shared mechanics (the `Operation` trait, request and answer
envelopes, the failure-to-exit-and-HTTP table, latency classes and deadlines, SSE
framing, the status figure format) are the common
[`command-surface`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/command-surface/README.md)
crate's, including the answer contract every surface uses (envelope, section status,
value states, budget fitting, errors); the watch rule schema, evaluator and decision
function are common
[signals](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/signals/README.md).

## Principles

- **One question, one answer, every surface.** One parsed question, one resolved read
  context and one server-side answer serve the CLI, MCP, HTTP, `follow` and the
  reader. Page size, presentation budget and deadline never change what was selected.
- **One entry point for questions.** The query is the entry point; a new capability
  arrives as a table, an alias, a stage or a verb on rows, never as a top-level
  command that restates a query.
- **Agents are primary users.** People and agents use the same operation
  definitions, with access checked and authorship recorded for each caller.

- **Legible and honest.** Every answer says what was observed, what was derived, what is
  unknown and what was left out of the display. A quiet source is not a failed one; a
  running process is not evidence of capture; a command with no recorded end is "end
  not recorded", never "running"; proximity is not provenance.
- **Captured text is data.** Every result holding captured text carries the data
  notice, delimits payload text per row and escapes control sequences. What is masked,
  hashed or withheld is decided only by the operator's configured rules, applied
  identically on every output ([output parity](privacy.md#output-parity)).
- **Nothing unasked without a rule.** No streaks, scores, gamification or unsolicited
  behavioural advice; anything Sinex surfaces unasked comes from a declared watch.

## Operation table

- **One typed operation table** declares every command once. The CLI parser, the socket
  and HTTP routes, the MCP tools (with `outputSchema` generated from the answer types),
  help, completion and the shipped agent skill are generated from it. A command missing
  from the table fails closed.
- **Every feature reachable through MCP is in the CLI**, and the reverse, unless the
  table records a reason.
- **The write path.** Handlers hold only the read pool. Every write (stage, derived note,
  note, duplicate decision, curation, saved query, watch, archive request) goes to the one
  [admission function](admission.md) as a request material plus events.

## Transports

Archive, restore and operation undo are typed steps in the rows operation: selection-first
`sinexctl` lines, `POST /v1/rows`, and `sinex_write` carry the same arguments.
Their scope, preview and retry behavior is defined in [the lifecycle](lifecycle.md).
Offline `sinexd admin request --request JSON --database URL --store DIR` calls
that same operation table with a complete request, without a daemon.

- `sinexd` serves a Unix socket and an HTTP listener carrying one typed request
  protocol: `POST /v1` with a tagged request, `GET /v1/commands` for the table's
  metadata, SSE for `follow`. There are no dotted method aliases.
- Every request on either listener presents one of the three tokens as
  `Authorization: Bearer`; the token decides what the call may do. The Unix socket is
  mode 0600 for the daemon's user. The HTTP address is deployment configuration
  ([configuration](operations.md#configuration)) and must be a loopback address; the
  daemon does not check which local user opened a TCP connection, so any local
  process holding a token can use it. Phone or remote access goes through a proxy
  the deployment configures, not a product feature.
- **Requests are strict.** Unknown fields are refused. A request that changes state
  (archive, restore, replay, tombstone, stage, recompute) has no default scope: an
  omitted scope is an error, never "everything".
- **Health** is its own route: up or down, without internal error text, separate from
  capture health.
- **Version.** The server reports its version; the client warns on a mismatch.
- **The daemon is required.** Commands go through `sinexd`. Only the declared
  offline diagnostics (`verify`, `status --offline`, `store verify`) read the
  database directly through the reader role, and completion works from the published
  catalog file.

## Failures

**Current build.** Every failure is the shared `command_surface::Failure` (kind, message, product
code, position and caret in the input, hint, suggestion, candidates,
retryable), mapped once to an exit code and an HTTP status by the shared table
in `command-surface`. Sinex uses the shared kinds as they are; `stopped_early`
is the shared kind for an operation that did not finish.

- **On the wire**, typed operations use the shared answer envelope with `value`,
  `error` and ready requests under `next`. Remaining command-first routes reply
  with `{"outcome": "ok", "result": …}`,
  `{"outcome": "failed", "failure": {…}}`, or `{"outcome": "stopped_early",
  "failure": {…}, "result": …}` when an archive, restore, replay, recompute,
  stage or tombstone moved some batches and then stopped; `result` names what
  moved and `resume OPERATION` continues it ([lifecycle](lifecycle.md)). A
  stopped operation is never reported as ok.
- **One conversion.** Each layer of the daemon keeps its own typed error and
  converts into the daemon's error with `?`; the method boundary turns that
  into the failure. A query refusal is placed in the query text there, with
  its span, caret, suggestion and candidates.
- **Database errors** are classified by one table in `sinex-store`:

  | Database error | Kind | Retryable | Code |
  |---|---|---|---|
  | no row | `not_found` | no | |
  | the read pool has no free connection in time | `timeout` | yes | `read_pool_busy` |
  | pool closed, connection lost, TLS, server shutting down (`08…`, `57P…`) | `not_running` | yes | `database_unavailable` |
  | unique violation (`23505`) | `conflict` | no | the constraint |
  | foreign key, not null, check (`23503`, `23502`, `23514`) | `bad_value` | no | the constraint |
  | statement timeout (`57014`) | `timeout` | yes | `statement_timeout` |
  | serialization failure, deadlock (`40001`, `40P01`) | `conflict` | yes | the SQLSTATE |
  | insufficient privilege (`42501`): the reader role may not do it | `refused` | no | the SQLSTATE |
  | a connection URL this build cannot use | `bad_value` | no | |
  | any other | `internal` | no | the SQLSTATE |

- **Internal failures** describe stored data the product cannot read, a broken invariant, or a task that stopped. They are `internal`, exit 4 and HTTP 500, and are not retryable. A schema declaration error has the same kind.

- **File and blob errors** are classified in the same module: a missing file
  is `not_found`, a forbidden one `refused`, a slow one `timeout`; a sealed
  blob read without its key is `refused`; damaged bytes and any other disk
  error are `io`.

- **HTTP** answers each failure with its kind's status; a kind with no status
  in the table (`not_running`, `cancelled`) answers 503. A missing or unknown
  token is answered 401 before any operation runs, with a `refused` failure.
- **`sinexctl`** exits with the failure's code. A read that succeeded and
  matched nothing exits 1; Sinex has no other empty outcome. The CLI's own
  failures use the same table: a missing token file is `not_configured`, an
  endpoint or argument it cannot use `bad_request`, a daemon it cannot reach
  `not_running` (`daemon_unreachable`), and an answer it cannot decode
  `not_running` (`daemon_protocol_mismatch`: the daemon was built from other
  sources). `sinexctl` names its protocol in each request (the
  `sinex-protocol` header: a hash of the declared HTTP operations' argument and
  reply schemas, the request envelope and the command table's arguments,
  descriptions left out) and its build (`sinex-build`); the daemon refuses
  another protocol before decoding the request, with the same
  `daemon_protocol_mismatch` naming both builds. A request that names no
  protocol is served. Failed offline diagnostics are `io`. With `--json` a failure is
  `{"error": {…}}` on standard output and nothing on standard error; without
  it, standard error carries the message, the caret, the hint, a runnable
  correction and the candidates. `sinexd` exits with the same codes.
- A daemon connection failure names the endpoint tried and the service-start command.
  A missing-token hint names `read.token`, `agent.token` and `operator.token`, which
  `sinexd` writes in its token directory, and `--token-file` selects one explicitly.
  A missing writer names `sinexd run`; a replay requiring the operator's key names
  `sinexctl unlock IDENTITY_FILE`.
- **MCP** answers a failure as a tool error (`isError`) whose text is the
  message with its caret and correction; never a success with empty rows. In
  the default text format a result is text alone, since a host that finds
  `structuredContent` shows the model that instead of the text; with
  `format: "json"` the answer is the structured content and its JSON the text.
- **An MCP server older than the daemon** (one an agent session started
  before an activation) is refused by protocol. Instead of answering, it
  finishes the replies it has begun and executes the installed program
  (`sinexctl` on its `PATH` with its original arguments, or
  `SINEX_MCP_COMMAND`, a launcher that starts the server as configured),
  keeping standard input and output and handing over the unanswered requests
  and the client's handshake; the client is told the tool list may have
  changed. It relaunches at most once: a relaunched server the daemon still
  refuses answers `daemon_not_installed` (restart `sinexd`). A relaunched
  server given another endpoint than its predecessor's stops before replay.
  The mechanism is common's `mcp-relaunch`.

### Target line failures

**Typed selection lines** use the common request-level outcomes `ok`,
`empty`, `degraded` and `error`. A failed step has `status: "failed"` inside the
line answer; previous step reports and committed receipts remain present. The CLI
reports that step's failure exit code, including when the enclosing answer retains
a successful write. The complete target also supplies undo and continue lines.
Grammar reasons
such as `needs_all` are product codes under `bad_request`, not new shared kinds.
The shared failure table determines HTTP status and exit code: 0 success, 1 empty,
2 invalid input, 3 refusal, 4 not-found/conflict/I/O/internal, 5 stopped-early or
degraded, 6 not-running, 7 timeout/cancelled. Current wire examples above describe
the existing command-first handlers; selection lines retain the typed envelope.

## Callers

### One command set

The operation table has one definition per operation. The current daemon
checks the caller's read, agent or operator credential, and separately
applies the credential's grants to disclosed evidence. MCP read, write and
act describe what a tool call may do. They cannot supply a missing credential
or grant. Authorship records who did the work.

The operator credential confirms tombstones. Other callers can obtain a
preview and hand it over. Operator and agent credentials can record duplicate
decisions. The operator's decisions govern core fusion by default, and
configuration can admit others by family ([fusion](derivations.md#fusion)). Agents can interrupt
within the shared interrupt budget. The operator enables individual
self-report prompts. The rules for adding or weakening protection are in
[privacy](privacy.md#surface).

The host's distribution of the operator credential is a separate access
boundary. An agent process that can read the token file can exercise that
credential. The deployment's account separation remains an operator decision.

### Computed authorship

- Every write records `written_by`: `author` (`operator`, `agent:<session>`,
  `agent:<origin>`, `script:<unit>`, `unattributed`) and `via` (`cli`, `mcp`, `web`,
  `hook`, `daemon`, `import`, `desktop`).
- **No request field names an author.** The client reports its harness identity (the
  variables supported harnesses already set: `CLAUDE_CODE_SESSION_ID`,
  `CODEX_THREAD_ID`, `GEMINI_CLI`, `HERMES_SESSION_ID`; for MCP, the harness
  connection), and the daemon decides:
  - the nearest harness wins;
  - `operator` only through the operator's own channels with no harness identity
    (an interactive terminal without harness variables is the operator);
  - `script:<unit>` from the calling process's cgroup unit;
  - otherwise `unattributed`.
- No job runner is recognised by name. A launcher that forwards its caller's harness
  variables keeps the caller's session.
- `events where written_by.session = S` lists everything one agent session wrote.

### Agent writes are visible and undoable

- Status lists the last week's agent writes by session and kind.
- **Decided target: `sinex 'writes where by:S' undo --all [--dry-run]`** reverts every write one session made, listing it
  first and recording each reversal with its own author. It archives the session's
  notes, duplicate decisions, curation, saved queries, watches and derived-note outputs; archives
  what the session's stages admitted; and undoes the session's replays by the usual
  [replay undo](lifecycle.md#undo), possible at any later time. A tombstone confirmed in
  the session is listed as not revertible. A second undo restores what the first
  archived.

### Derived conclusions

**Decided target:** `sinex 'PARENT-REFERENCES' note PAYLOAD --as KIND` writes an agent's derived
conclusion: a registered kind, a payload matching its schema, at least one parent
citation, the computed author, and the producer `agent:<session>` with its model as
producer version. It passes the same admission and is withdrawn by its author's archive
act or by session undo. Programs that derive continuously use the ingress as
[outside handlers](producers.md#outside-consumers-and-handlers), not a one-off note.

### Agent guidance shipped with Sinex

- Sinex ships a skill text **generated from the operation table**: what Sinex holds, the
  core operations, example queries with their `read_as`, the data notice, and the rule
  "cite event IDs". Sinex's NixOS module installs it into each harness's skill
  directory; the target `sinex help --all` prints it for other installations.
- The MCP `instructions` field carries its summary; each tool description is short and
  says when to use the tool.
- Context reaches agents without their asking, through Polylogue's session-start brief
  ([agent arrival](recall.md#agent-arrival)).

## CLI

**Decided target binary (2026-11-18): `sinex`.** The daemon and its
maintenance commands remain `sinexd` and `sinexd admin`. The current build ships
`sinexctl`. It accepts selection lines for typed reads and saved questions, and moment notes
without a selection, alongside the existing commands. The `sinex_read`,
`sinex_write` and `sinex_act` tools are access tiers over those typed operations:
each offers the operations and steps of the tool below it plus its own, and a
call needing more is refused with the tool that can run it and the same request
ready to send; remaining domain commands retain their individual tools. Use `sinexctl --help`, `sinexctl COMMAND --help`, the generated tool list and
`GET /v1/commands` for that build. The examples in this section specify the target;
they do not claim that the binary rename or command port has shipped. The rename
moves callers, packaging and integrations together and leaves one client name.

### Current developer SQL

`sinexctl dev sql [--page-size N] SQL` runs a read-only statement. Its arguments,
help and MCP fields come from the typed SQL declaration. The command prints the
complete result as a table with UTC times, or `--json` as rows and their count.
`sinexctl dev sql --help` lists its SQL and connection arguments.

HTTP `/v1/sql` and `sinex_read` with `operation: "sql"` return one bounded page
and an exact ready request for the next page. `sinexctl --request JSON|-` reads
that one page and retains the typed answer and ready requests. Continuations
keep the original statement, caller grants, database snapshot, deadline and
request options. Sealed values are unsealed before publishing the continuation.
Native SQLSTATE and constraint diagnostics retain the database failure mapping
above. The current SQL declaration permits a read credential and uses the
restricted reader role. The intended access for agent callers remains an
operator decision, as does the future agent URL-fetch policy. Existing URL
staging checks the configured hosts and redirects.

### Current selection lines

The current `sinexctl` accepts a query or exact source reference as one argument,
followed by the declared steps: `read`, `save`, `note`, and the lifecycle steps
`archive`, `restore` and `undo` ([the lifecycle](lifecycle.md)). `sinexctl note TEXT`
writes a moment note without a selection and requires operator credentials. The shared step declarations own
argument arity and option types. Existing command words take precedence and keep
their existing handlers; `--` forces the next word to be a selection. Query parsing,
saved `query:NAME` expansion, reference resolution and permissions remain daemon
behavior.

```sh
sinexctl --json 'events where source = synthetic' read
sinexctl --page-size 10 'events' read --view trace --page-size 5
sinexctl 'events where source = $source' save from-source --parameter source:text
printf '%s\n' 'sinex:ev/01900000-0000-7000-8000-000000000001' | sinexctl - read
```

Before the first verb, `--page-size` and `--cursor` choose the population page.
After `read`, those options belong to the trace view. `--endpoint`, `--token-file`,
`--json`, `--request-id`, `--deadline` and `--budget` are line options. A new
invocation gets a fresh UUIDv7 request identity; supplying `--request-id` retains
the intended retry identity. Saving a parameterized question does not execute it.

Moment notes retain explicit `--at`, `--cwd`, `--command`, `--app`, `--title`,
`--command-record` and `--focus-record` observations. `note ''` records empty text
with context. The daemon supplies the author and write time. A retry with the
same request identity returns its original committed receipt; changed arguments
under that identity are refused. Row-anchored notes, forms and triggers remain
part of the decided target below.

`sinexctl status`, and bare `sinexctl`, run the typed `status` operation and
print its value with the local capture report attached as `local_capture`;
`status --offline --database URL` reads the same report from the database
without the daemon. When the daemon cannot answer, status prints the failure
under `daemon` beside the local capture report and exits with the failure's code.

These lines print the complete typed JSON answer, preserving partial results,
committed receipts, failures and ready read requests. Without `--json`, a next
request also has an executable `sinexctl --request JSON` line that retains the
connection options. `--request -` reads that exact request from standard input.
A failed step produces a failing exit status while its prior receipts remain in
the answer. The existing command-first output formats are unchanged.

The complete grammar below remains the decided target. The binary rename,
remaining verbs and commands, bare saved-name classification, terminal row numbers,
time/path selection forms and other output destinations are not advertised by this
selection reader; use generated help and operation schemas for the current build.

### Grammar

```text
sinex                                      Today on a terminal; status otherwise
sinex COMMAND [ARGS] [OPTIONS]
sinex SELECTION [OPTIONS] [VERB [ARG] [OPTIONS]]…
sinex recall | note TEXT | resume           the forms needing no selection
```

A selection is one shell argument. Quotes hold which rows; the words after them
say what to do. A time lists its timeline, a path or URL its history, and a plain
word searches. Queries retain the shared language's explicit `|` transforms:

```sh
sinex 'commands where cwd:/src/tide since:7d' read
sinex yesterday recall
sinex ~/src/tide/src/store.rs
sinex 'items where tag:place:norway' pick save collection:wallpapers
sinex note 'check bench disk' --when here
```

The first matching rule classifies the first argument locally, from declarations
and the cached catalog: no argument; `-` for stdin references; command; verb;
saved query name; unit; complete time expression; path or URL; reference; query
text; plain-word search. Commands and verbs beat saved names. A time classifier
must consume the complete argument: `'yesterday | where source:desktop.*'` is a
query, not a time with an ignored suffix. Paths begin `/`, `~/`, `./` or `../`;
URLs begin `http://` or `https://`. A reserved word can be searched with inner
quotes, for example `sinex '"status"'`.

Each verb takes its declared number of words. Required text stays text even when
it names a verb: `note read` writes `read`. The optional name in `save read` is
absent, so `read` starts the next step. Literal `--` marks one selection or required
word, without disabling option parsing for the remaining line. Free text is one
argument or `-`; stdin can be read once per line. An unquoted multiword query is
refused with a shell-quoted correction. Commands and verbs are never guessed.

### Verbs

| Verb | Words | What it does |
|---|---:|---|
| `read` | 0 | render rows in full; `--view trace`, `--view privacy`, `--view compare`; `--follow` streams; `--to` chooses output or an application |
| `pick` | 0 | narrow rows with the embedded picker before later steps |
| `recall` | 0 | build a cited pack; `--as RECIPE`, `--rows LANE`, `--at then` ([recall](recall.md)) |
| `note` | 1 | write text; `--as KIND` writes a form, definition, forecast or derived conclusion |
| `tag` | 1 | label rows with `NAME` or `NAME:VALUE`; `--remove` takes it off; `--empty` records an explicit empty property |
| `edit` | 1 | revise an authored record, retaining its history; `--expects REV` checks the base |
| `withdraw` | 0 | take back an authored record, with history retained |
| `judge` | 1 | accept/reject/defer, rate `--on SCALE`, compare named rows, decide same/distinct or resolve a forecast |
| `save` | 0 or 1 | keep the question and selected rows; optionally name it, add `--watch`, or save to `collection:NAME` |
| `archive` | 0 | move selected live chains to the archive |
| `restore` | 0 | restore archived chains |
| `replay` | 0 | read stored originals again or recompute a derivation; `--trial` retains a comparison; `--switch TRIAL` selects its version |
| `tombstone` | 0 | permanently remove archived payloads or [readings a parser now leaves in material](lifecycle.md#material-only-readings) |
| `undo` | 0 | reverse an operation or request of writes |
| `continue` | 0 | continue an operation from its committed position |
| `resume` | 0 | reopen an episode or item where work stopped |

The lifecycle's meanings remain in [lifecycle](lifecycle.md); library curation in
[library](library.md#surfaces); typed evidence records in [evidence](evidence.md#surfaces).
`resume` means reopening work, while `continue` means an unfinished operation.
There are no command aliases for replaced spellings.

### Commands

Commands concern the system or intake rather than selected rows:

| Command | Purpose |
|---|---|
| `help [TOPIC]` | one-screen cheatsheet; `help query`, `help units`, `help fields KIND`, `help --all` |
| `status` | capture and consumer progress, hosts, disk, agent writes and privacy; `--line`, `--follow`, `--offline`, `--verify` |
| `stage PATH…` | admit files, directories, databases, URLs or stdin ([staging](materials.md#staging)) |
| `set [KEY [VALUE]]` | show effective settings and origins; change settings owned by Sinex |
| `unlock FILE` | unlock sealed fields for `--for D`; `--off` locks them |
| `install TARGET` | install shell completion/picker bindings or a harness MCP entry and skill; `--dry-run`, `--remove`, `--program NAME` |
| `web` | open the reader |
| `demo DIR` | build the synthetic world |
| `mcp` | run the stdio MCP server |
| `dev …` | read-only `sql`, `feed --after POSITION`, and `backup hold|prepare|release` |

Bare `sinex` renders [Today](web.md#today) on a terminal and status otherwise.
Deployment-owned settings are displayed with the option that owns them; `set`
refuses to replace them. `status --offline` and `status --verify` use the existing
`sinexd admin` diagnostic owner; this is not a second database implementation.

### Options and chains

Line options go anywhere: `--json`, `--deadline MS|none`, `--request-id ID`,
`--dry-run`, `--explain`, `--wait D`, `--hold D`, `--until-empty`, `--all`,
`--endpoint`, `--token-file`. Listing options before the first verb are
`--page-size N`, `--fields a,b`, `--why`, `--to`, `--format` and `--cursor`.
After a verb, options belong to that verb and undeclared options are refused.

| Option | Meaning |
|---|---|
| `--page-size N` | transport rows per page, default 50; does not change selection |
| `--budget N|none` | presentation tokens with the declared tokenizer; does not change selection |
| `--cursor C` | continue the same question and read context |
| `--all` | authorize a write or act on every row a query matched; not a paging option |
| `--to stdout|pager|FILE|DIR|clipboard|browser|app|PROGRAM` | output destination; never a time bound |
| `--format F` | document encoding, including JSONL and full citations |
| `--json` | encode the whole reply as JSON |
| `--why` | explain matches, defaults, or a figure's missing/partial state |
| `--explain` | explain the parsed line and intended effects without running them |
| `--dry-run` | report all effects without writing requests, runs, trials or other records |

The selection resolves once at the first step's position. Only `pick` narrows it.
Steps finish in order; a failure stops the line and retains each completed result
and its undo line. Grouped/measured rows accept listing, `read`, `recall` and
`save`. Writes and acts over several query rows require `--all`, with a count and
runnable correction on refusal. A one-row act never chooses an arbitrary row:
it offers a picker on a terminal or candidates otherwise. `read --follow` is last.

Retry retains the accepted selection, options, step identities and committed
outcomes through the existing request/operation owner. It must neither select
newly matching rows nor replay committed writes or application launches. A read
continuation contains only that read and its original options and grants. Every
state change prints its reversal (`withdraw`, request `undo`, or operation `undo`),
including what cannot be reversed. Captured text is escaped and delimited under
the same output rules on every surface.

### Output

Lists are newest first unless the question orders them, with one screen of 50
rows and a footer carrying the read position, coverage, omissions and next lines.
A terminal uses the pager for more; a machine receives structured rows and a
continuation. Rendering goes to stdout; guidance and undo lines go to stderr.
Colour encodes status, respects `NO_COLOR`, and is used only on a terminal.
Unknown values say `unknown`; a count over incomplete coverage says `lower bound`.
An empty answer distinguishes no match from unobserved or withheld evidence.
A closed output pipe exits 141 without a panic.

`read --to FILE` writes one document; `--to DIR` writes an atomic bundle with its
manifest, question, read context, references, omissions and replay recipe. It
retains original-byte citations and applies output rules. Opening through
`--to app` uses a declared opener and exact part/position, recording a view only
when it was actually shown. A missing file or application is a typed failure.

### Completion, picker and references

Completion uses the catalog atomically published by the daemon and works offline.
It understands the grammar position, query fields/types/values, saved names,
valid next verbs and their options, and says why a candidate applies. Shell
registration for bash, zsh and fish comes from `install`; wrappers use
`--program NAME`. MCP completion and the reader query box use the same typed
query completion. No completion round trip waits on the daemon.

The embedded picker opens only with terminal input/output and no harness or
machine format. It shows the selected question, counts and preview, keeps exact
references and supports multi-select before subsequent verbs. Its key table and
the completion/help/refusal rendering have one common owner shared with Polylogue.
The immediate parser reuse is narrower: classification and argv step splitting
around `StepDeclarations::parse_step`; product resolution and I/O remain local.

`@3`, `@3.2`, `@2-5`, `@1,4` and `@all` refer to the last displayed listing in this
terminal, with its question, read context and continuation. They are terminal
convenience, never stored citations or MCP references. Durable references and
ambiguous short forms are defined in [citation forms](query.md#citation-forms).
There is no REPL; the shell, pager, completion, picker and reader form the loop.

### Help and orientation

`help` is a one-screen cheatsheet with runnable examples drawn from available
data, plus `help VERB`, `help query`, `help units`, `help fields KIND` and
`help --all` for the generated agent guide. With no matching data an example
says so. `--explain` reports classification, resolved scope and effects without
executing them. Every shipped example is exercised on the synthetic world by
its implementing command; future features are absent from current generated
help and tool schemas until implemented. A `not_built` refusal is not a shipped
future capability.

### Family with Polylogue

Both products use one-argument selections, typed verb arity, ordered chains,
common request/answer/failure contracts, deadline and presentation semantics,
terminal row numbers, completion, picker and help mechanics. `run:` names an
execution, `--to` an output destination, `resume` reopens work, and `save` keeps
a question and its selected result. Shared mechanics live in common; product
resolvers, SQL lowering and domain models stay in their products.

Sinex retains its lifecycle, intake, library and evidence semantics. Its `recall`
builds packs across personal evidence; Polylogue's `brief` packages AI work.
Polylogue's brief can carry Sinex's here pack through global references. The
relationship does not make one product's future features the other's release
prerequisites.

## MCP

**Complete target.** Three nested tools replace the command-specific tools.
The current build's tool schemas enumerate its implemented operations. Read
operations use the same typed declarations and ready requests as HTTP. Saved
questions use the typed `save` step across CLI, HTTP and `sinex_write`, preserving
its parameters and existing credential requirement. Saving a question does not execute it. Its request
identity, admitted event identity and reply are kept in the operations log. The
original input and expanded question are private request state; the public operation
scope contains only declared operation and verb names. Selection copies its ordered
subject identities and question in one owned snapshot transaction, leaving event
admission free to serve capture. The reply is committed in the transaction that admits the authored source record. A retry
returns that receipt before creating another source material or run. A mixed read
keeps its expanded question, declaration identities, clock and event cut. Mutable
units keep an ordered population of subject identities in the same operation,
without copying result text. Ordinary mutable unit fields read the current
state. Source observations at an older position use retained evidence at the
accepted cut, with current grants. A missing accepted subject is reported
explicitly. Continuations retain that question and
contain only reads. Each
remaining domain command moves when its replacement owns the behavior.
`sinex-commands` owns those runtime declarations; `sinex-protocol` carries the
wire data independently of the runtime and performs no I/O.

| Tool | Access |
|---|---|
| `sinex_read` | reads, including rows, recall, status, help and read-only SQL |
| `sinex_write` | reads, authored writes, reversible lifecycle steps, and staging paths/text |
| `sinex_act` | reads and writes plus URL staging, work resume, tombstone preview or confirmation, and interruption requests, subject to the operation's credential checks |

They carry the shared envelope `{operation?, arguments, request_id?, deadline?,
budget_tokens?, cursor?}`. `operation` defaults to `rows`; a rows call is, for example:

```json
{"operation":"rows","arguments":{"selection":"yesterday","steps":[{"verb":"recall"}]}}
```

An ordered `references` array can replace `selection`; the two are mutually
exclusive. MCP never reads a terminal's `@N` file. The connection supplies caller
session metadata, while the daemon computes authorship. Credential roles
(read/agent/operator) remain separate from tool read/write/act access. Dispatch
checks both before effects; a higher-access tool does not grant a higher credential.
A line requires its highest step access. Interrupting notes require act access.
Paths and text stage as writes, while URLs stage as acts. External applications
own their domain actions and use Sinex's grant-checked read and write interfaces.
Read-only SQL retains the reader role, current output rules and caller-bound
paging. File, directory, pager and clipboard destinations belong to the
calling process.

Existing common declarations generate the compact tool-list projection and
validate the complete typed arguments at dispatch. Handwritten examples do not
replace those schemas. Each answer retains the common envelope, structured rows,
read context, continuation, data notice and per-row delimiters. Budgets count the
encoded answer and cut whole items with omission counts. Failed steps retain
prior outcomes and undo lines; MCP sets `isError` for the actual failure. A
continuation repeats only its read. MCP excludes the terminal picker, row numbers,
raw material bytes, live `read --follow` streams, local destinations, offline/byte
diagnostics, unlock, install, web, demo, MCP-server startup and backup commands.
A streaming refusal gives a finite read or CLI form. Read-only SQL remains in
the read tool, under its existing reader role and output rules.

## Status

### The status view

`status` returns a shared `verdict` object: `{state: healthy}`, or
`{state: degraded|unknown, reason: TEXT}`. `reasons` lists every current problem,
those that degrade the verdict first. A stalled or falling-behind consumer, a
stalled source, an input that cannot be read now (`read_failures`), a
derivation refusal recorded in the last 24 hours (`derivation_refusals`,
`failed_24h`), stale or failing telemetry, or a
backup hold open for more than a day makes the verdict `degraded`; its first
reason names the affected part. Consumer reasons state how far behind it is and
when its progress was last observed. Refused ingress frames in the last day
(`ingress_refusals_24h`), each producer's latest malformed frame
(`producer_errors`), older derivation refusals and recent open backup holds are
listed in `reasons` without degrading the verdict.
Without a degraded condition, any consumer whose state is `unknown` makes the
verdict `unknown`, and a reason names the unmeasured consumers; progress that
was not measured is never reported as healthy. Otherwise it is `healthy`.
Times in the report (`sampled_at`, `last_advanced`) are RFC 3339 in UTC.
Each derivation's producer version reports `selected_version` and
`available_version`, with state `turned_off` when the configuration turns the
derivation off. An excluded source appears once, as a `sources` row with
state `excluded` and its reason. `sinexctl status` prints a readable summary;
`--json` prints the report itself. A status answer that misses its deadline is
reported as a timeout naming the parts still being read, not as an
unavailable daemon. The parts are read concurrently on separate connections.

`consumers` lists the publisher, search index and derivations with `name`,
`position`, `behind`, `behind_at_least`, `rate`, `advance_rate`, `estimate_seconds`,
`last_advanced` and `state`. `rate` is in the unit of `behind` (commit positions
for the publisher and search index, input events for a per-event derivation):
how much of the backlog is worked off per second, net of new work, negative
while it grows. `advance_rate` is the cursor's own speed in commit positions per
second. Rates use the last 20 minutes of self-observation.
The states are `current` when nothing remains (one sample suffices), `off` for a
derivation the configuration turns off (with `held_keys`, its dirty and waiting
keys; it does not affect the verdict), `idle` for a paused or keyed derivation
whose sample has no commit cursor and no dirty key, `unsettled` for a keyed
derivation with no dirty key that still owes a whole-history recompute
(`pending_recomputes`), `catching_up` when the
remaining work decreases, `falling_behind` when the cursor advances while the
backlog rose across at least three consecutive samples and its net growth over
the window exceeds a tenth of how far the cursor advanced (and at least 10),
`keeping_up` when the cursor advances otherwise, `progressing` when the cursor
advances while both ends of the window are capped lower bounds
(`behind_at_least`, which leaves `rate` and estimates unknown), `stalled` when at
least three samples spanning five minutes show an unchanged position with work
remaining, and `unknown` when work remains but there are fewer than two usable
position samples or an observation span too short to classify.
For each derivation, `dirty_keys`, `waiting_keys`, `refused_work` and
`pending_recomputes` give the
counts in the latest sample at `sampled_at`, even when the derivation is paused.
A missing measure is null. Keyed derivations have no commit cursor, so their
position and `behind` remain unknown. A count of dirty keys cannot tell keys
replaced on every pass from keys never computed, so a keyed derivation is
`stalled` when its oldest dirty mark (`oldest_dirty_seq`, a commit position)
had been committed when a writer sample at least 15 minutes old was taken.
Otherwise its dirty-key count over the window gives `catching_up` (falling,
with an estimate), `growing` or `keeping_up` (unchanged); neither of the last
two degrades the verdict. Waiting keys wait for inputs that have not arrived,
which is not computing lag, and do not decide the state. Per-event derivations start
at position zero until they save their first cursor. For them, `behind` counts
live input entries of their own kinds beyond that cursor, including restored
inputs at their restore position. Samples count the input kinds from the
running declaration. A paused or unavailable derivation has no measured
backlog. Status reads this as `waiting_inputs` in
telemetry. Earlier samples measured whole-store positions and do not
describe a derivation's backlog. Estimates are unknown when the samples cannot establish a
positive catch-up rate. `last_advanced` is unknown until a sample shows an increase;
a stalled reason can instead name the start of the observed unchanged span. The
rate window smooths short bursts; the shorter stall window exposes a stopped
reader sooner.

Committed telemetry passes through the pipeline status is checking, so status
also takes one live reading of the publisher, search index and keyed derivation
queues as the current point, and reports `telemetry`: whether the sampler runs,
its last sample and last error, the newest committed sample and its age in
seconds, and any live reading error. When the daemon samples itself, no
committed sample within three sampling intervals (after the first three
minutes since the sampler started), or a sampler error newer than its last
sample, degrades the verdict. `status --offline` reads the turned-off
derivations from `--sources` (by default `/etc/sinex/sources.json` when it
exists).

`sources` contains all rows of `sources | sort by binding`, following every
50-row page. `source_states` counts rows in each [input state](sources.md#input-states).
The same source relation supplies offline status and the `doctor` sources check. Status and diagnostics read its rows directly, without preparing calendar rows, loading event declarations or creating continuation tokens.
`waiting_histories` lists the [waiting histories](sources.md#capture-by-default),
largest first, with `binding`, `source`, `input`, `existing_bytes`, `following`
(whether the binding reads records written after it was found), `reason` when
it does not, and `found_at`; offline status lists them too.
`doctor` reports the search backlog and failures in the last 24 hours as information;
the failure detail points to `sinex 'failures where since:24h'`.
The informational `located_files` doctor check counts retained live located
contents with no current recorded file path available on this machine. It
does not add a counter or filesystem walk to ordinary status.
Use `sources-discover --last-plan` for the binding runner's latest input roster.
It returns `inputs: null` before the first plan. `sources-discover` runs
discovery on demand to see inputs that appeared since that plan.
For current source rows, coverage uses a fixed set of indexed lookups per
source and visible class. Earlier saved read positions use the coverage
readings and their recorded archive and restore positions. Fusion's ambiguity
counts are recorded with the events they count, per visibility class.

The wider status design covers:

- the daemon, writer, bus and ingress backlog, and database;
- per source, its run state and coverage;
- per derivation, its position, lag, pending version switch and compare result, and last
  failure ([versions](derivations.md#versions));
- fusion's ambiguity counts;
- replays, stages and recomputes in progress;
- **refusal figures**: the refusal rate per source and kind, and kinds whose every
  material is refused;
- failures; archive size and growth; disk free and days until full (warning below 14
  days);
- the last week's agent writes by session;
- outside consumers' positions and lag ([outside handlers](producers.md#outside-consumers-and-handlers)).

Every figure uses the shared figure state and verdict of `command-surface`. Sinex's
domain fields keep their own values beside it, each with a stated mapping to the verdict:

| Field | Values |
|---|---|
| `last_run` | `new`, `repeats`, `nothing`, `not_run` |
| gap state | `gap`, `unknown`, `estimated` |
| input state | `capturing`, `backlogged`, `quiet`, `stalled`, `held`, `unavailable(cause)`, `excluded(reason)`, `finished` ([input states](sources.md#input-states)) |
| coverage | `complete`, `gap(reason)`, `unknown`, `outside_span`, `not_yet`, `excluded`, `unavailable(cause)`, `held` ([completeness](sources.md#completeness)) |

A run that found only repeats is healthy; a staged export is never stale; a missing cell
carries its reason. The daemon initializes configured derivation readers once and shares those objects with execution, comparison and status. Status reports their existing version fingerprints; it never launches document or OCR tools to rediscover them. Status reads self-observation events, so nothing is recounted on the
request path. There are no scheduled verify, scrub or check runs, because invariants
hold by construction: `store verify` is on demand, reports mismatches and repairs
nothing. `status --offline` reads positions, the last commit and the writer lock's
holder through the reader role while the daemon is down.
Recent telemetry checks archive membership by each sample's event ID, so reading
the status window does not scan unrelated archive history. The read retains its
time window, class visibility and order within each consumer's samples.
Publisher samples use the acknowledged checkpoint of the confirmed stream identified
by the broker at sample time. The sample's name identifies that external stream's
checkpoint. Status reports an unknown position when the stream
or its checkpoint is unavailable. Rates and stall estimates use consecutive
samples from that same stream instance.

### The sources relation

- `sources` is the one source status relation and `sources NAME` the one detail view.
  Gaps, inputs and payload shapes are the query tables `gaps`, `inputs` and `shapes`
  ([tables](query.md#tables)), read and paged like any query, so there are no separate
  gap, continuity, drift or readiness commands.
- An explicit historical `sources` query returns retained, visible readings and
  coverage at its accepted cut. Current health and declarations are unknown at
  that cut. The `gaps` table and the `sources.gaps` count use visible
  `capture.gap` records at the accepted cut. A zero count establishes
  only that no gap record is visible for the selection. Admission run
  timestamps remain available through `runs`.
- Fields: `source`, `binding`, `shapes`, `version`, `event_types`, `purpose`,
  `exclusion`, `state`, `reason`, `last_error`, `expectation`, `silent_after`,
  `every`, `expires_after`, `gaps`, `drift`, `record_failures`, `events`,
  `first`, `last_event`, `last_seen` and `failed_24h`. The remaining provider
  margin, coverage, lag, rates, shape-change and 30-day summaries are a decided
  target, not current fields.
- **One source-status path** classifies sources for fill, panels, recall, status and
  alerts: recorded poll outcomes (success, unchanged, failure), cursor positions, gap
  records with their missing count, record failures and shape observations, read under
  the answer's read context. Never source-name prefixes, process liveness, run lifetime
  alone, or earliest and latest event alone.
- A never-read binding is never healthy; an unchanged successful poll is never a stall.
- `sources NAME` gives per-input accounting: records read, events made, suppressed,
  matched to another input, record errors with the first unparsed form. An input whose
  records did not become events shows as such instead of reading as complete.
- `sources [FILTER] [--days N] [--host H]` renders the Sources grid: one row per source,
  one cell per day in the coverage vocabulary, and the state with its reason ("STALLED
  since Tue 12:28 · database busy on every poll"). Its footer names derivation lag,
  failures, stored-unparsed materials and disk runway.

### The status bar

**Decided target:** `status --line` emits one JSON line on change, for a desktop bar or dashboard to
consume:

- the **capture stripe**, coloured by the most invasive capture running now: green for
  files only, amber for screen, red for keyboard and screen; audio and accessibility
  count with screen. It is a capture indicator, part of capture status;
- the count of quiet sources;
- passive notices not yet seen;
- per binding, `producing_now` (an event admitted in the last 5 s).

### Polylogue on Sinex

When Polylogue runs on Sinex, status shows both sides: what Polylogue has sent and Sinex
committed, the confirmed-stream position Polylogue has applied, and its lag. While Sinex
is unreachable, pending counts are `not_measured` and `up_to_date: false` is shown,
never success ([Polylogue primary mode](https://github.com/Sinity/polylogue/blob/master/docs/primary-mode.md)).

## Watches

A **watch** is a saved query with a declared delivery rule, and the only way Sinex
surfaces anything unasked. `sinexctl watch add|list|enable|disable|remove` writes and
inspects them today. **Decided target surface:** `sinex 'QUERY' save NAME --watch`
creates one, `sinex watches` lists them, and full rules use
`sinex query:NAME note RULE-JSON --as watch`. A watch's rule is stored as a
`signal.rule` event; the `signal.*` kinds and the shared evaluator keep their names.

The rule schema, the evaluator, the decision function (`decide`), the interrupt budget, inhibition,
outcomes, `wait`, `backtest` and desktop notifications are common
[signals](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/signals/README.md);
its conformance cases run in Sinex. What Sinex supplies:

- its catalog for rule queries;
- `value` targets (a file or a loopback URL) and `action` commands, named in
  configuration;
- occurrence identity from the logical row, independent of its displayed fields;
- the attention inputs: presence, focus with the window-to-session join, deep work and
  breakpoints from the [higher layer](higher-layer.md).

On creation or enablement, a watch validates its query with the author's
durable grants. A temporary unlock never transfers to a watch. Registration
checks the query and its references without reading a result population.
Before evaluating a commit position, a watch waits until every
[read model](vocabulary.md#admission-and-storage) its query uses has taken in that
position: the search read model for words, text and ranking, the vector read model
for similarity. Until then its answer is incomplete, and a read model catching up
can finish the evaluation without a new event.

An event subject uses its source key or record coordinates, including the
event kind. A historical derived event with neither can identify only its own
reading. A pair join uses the ordered subjects of both sides, recursively.
A temporal predicate keeps the outer subject. Both forms cite the contributing
readings, so replacing a reading of the same subject can update the evidence
without firing the rule again. A match becomes observable when its last
contributing reading arrives. The outer reading supplies the start and end.
An unknown start stays unknown.

### Rules, deliveries and acts

- **Declared, never inferred.** A rule is an authored record written by the operator or
  an agent through a saved query with `--watch` or `note --as watch` and runs as
  written. Status lists rules written by others since the operator last looked;
  disabling one is an authored revision.
- **Passive by default:** a delivery appears in the inbox, Today's notices pane, the
  status bar and the day pack. **Interrupting** only for rules marked so, under the
  one interrupt budget.
- **Event kinds:** `signal.rule` (an authored rule revision), `signal.delivery` (one
  dispatch by the host deliverer, derived from the rule or forwarded report that fired
  and the readings its rows were computed from) and `signal.outcome` (what happened to
  a delivery afterwards: an outlet's attempt, shown, cleared, closed), plus
  `signal.report` for evaluator reports another product forwards. Decided target, not
  built: form definitions for elicitation.
  The evaluator and host policy checkpoint is daemon state, not events. Every delivery
  stores its decision, holds and attention, so "why did this fire" and "why
  didn't it interrupt" are both queries.
- **Acts:** `sinex delivery:ID read`, `judge accept|reject`, `judge defer --until 1h`,
  and `sinex set quiet 14:00|off`. `sinex 'QUERY' --wait D [--hold D] [--until-empty]` blocks until the query first
  matches or empties, recording nothing; `sinex query:NAME read --view backtest --from 30d` replays a rule
  over stored history with the decisions it would have received, and writes
  nothing.
- **Three deliveries, one mechanism:** a notice, a value, an action. An action names
  only a command already in configuration, runs outside `sinexd` with the triggering
  citation as its last argument, and its result returns as events.

### The host deliverer

Sinex is the one deliverer on its host. A product whose grant has `forward_signals`
(Polylogue on Sinex) sends its evaluator's reports (firings, cleared conditions, rule
revisions and withdrawals, progress) in a forwarding frame through the producer path; each
report is stored as a `signal.report` naming its authenticated producer and family. A
report about any product but that family is refused, a cleared report takes effect only
on that product's deliveries, and the `sinex` family cannot forward. Sinex's host policy takes
them in beside its own rules' reports and dispatches their firings under the host's
attention, budget and quiet hours; a forwarded current-state firing is held until its
producer reports being up to date. A forwarded value or action is recorded not sent,
because its configured outlet belongs to its own product. Polylogue shows only its own
"Sinex blocked" notice directly, because the path to the deliverer is what is broken.

- **Outlets.** An interrupting decision becomes a desktop notification through the
  common deliverer (`notifications.bus_address`, or the session bus) and, for a notice
  sent away while the operator is away, the configured `notifications.away_command`.
  Desktop acts go through the host policy: Snooze holds a shown notice for an hour and
  shows it again (a current-state one only if its condition still holds), Acknowledge
  acknowledges it, and Open runs the configured `notifications.open_command` with the
  reference as its last argument and the activation token in `XDG_ACTIVATION_TOKEN`.
  No Sinex notice carries a rule-supplied action, so no action can be chosen.
  A value is written to its configured file or loopback URL, and an action runs its
  configured command. Each attempt is recorded `unknown` and committed before the
  outlet runs, so an interrupted attempt is never run twice; an outlet still running at
  `outlet_timeout_ms` may have acted and stays unknown.
- **Deliveries cite what fired.** A local delivery cites its rule and the union of
  the readings that contributed to its matched rows. The query returns each row's
  own contributors with its displayed values. The evaluator freezes them and the
  read mark together at match time. For example, if a count crosses from one to
  two and reaches three while the notice is held, it still cites the first two
  readings. A group only cites members of that group. Replaying a cited reading
  archives the delivery with the rest of the chain. `signal.*` events and the
  products' own captured notifications are excluded from watch inputs,
  including nested matches and rows returned by provenance walks.
  The private checkpoint keeps those inputs through delays and restarts. Only
  the query's selected fields appear as row evidence in delivery payloads and outlets.
  A local delivery with an empty basis or no contributing readings cites just its rule.
  Forwarded evidence stays as supplied and the delivery cites the first accepted
  firing report, even if a duplicate arrives before release.
  A row whose contributing readings are unknown is cancelled as `basis_changed`
  rather than delivered with a guessed citation.
- **A firing whose basis changed is cancelled.** When a cited reading is archived (by a
  replay or a lifecycle step) or the privacy policy changes between selecting a row and
  dispatching its firing, the delivery is cancelled: no delivery is recorded and no
  outlet runs, only an outcome `not_sent` with reason `basis_changed`. Its inputs were
  read under a policy or from readings that no longer hold, so it is never shown as
  valid under the current ones. The next step reads the rules again even without a new
  commit and retracts the firing at that observation. If the rule still finds
  the occurrence, it fires afresh under the same delivery identity, citing the
  readings selected now. Threshold, change and daily rules require a new
  crossing, change or day.
  The current build checks the cited readings against the lifecycle. Policy-change
  cancellation belongs to the output-time privacy design and is not built.
- **Any producer may notify** (decided target, not built). A credentialed producer
  writes an attributed note, optionally with a cited target, `--notify` and
  `--interrupt`. `sinex note TEXT --notify --key K` is the script form; a later
  note under that key replaces the notice, and withdrawing it clears the notice.
  The same evaluator and host deliverer apply grouping, quiet hours and the
  interrupt budget. A second `notice.submitted` intake kind is not introduced.
- **Own notifications are excluded** (decided target, not built). A notification captured by Sinex's D-Bus source
  whose hints carry a product's delivery identifier is marked with its delivery origin (`signal_origin`), and no
  rule reads it.
- **Decided target, not built:** `sinex status` prints presence, quiet, the budget, held notices and the last 24
  hours of interruptions.

### Shipped rules

| Condition | Ships | Inhibits (host scope) |
|---|---|---|
| the daemon stalled | enabled, interrupting | capture stalled, source unreadable, runaway volume, refusal-rate spike |
| Sinex blocked (admission cannot accept producer input) | enabled, interrupting | |
| a source unreadable | enabled, interrupting | |
| capture stalled ([completeness](sources.md#completeness)) | enabled, interrupting; `critical` only where captured data is being lost now | |
| expiry race | enabled; interrupting when the margin is below one poll period | |
| a host out of contact past its deadline; spool runway under one day ([hosts](hosts.md)) | enabled, interrupting | |
| a kind whose every material is refused; refusal-rate spike | enabled, interrupting | |
| disk runway below 14 days | enabled, passive (a warning in status) | |
| disk runway below 3 days | enabled, interrupting | runaway volume |
| new input, parser arrival, stage finished, spool runway under the out-of-contact deadline, link rot on a saved item | enabled, passive | |
| the resume digest: operator activity returns after a gap and the resume pack is delivered as a notice | disabled; passive when enabled | |

Everything else is passive. Tripwires and prospective memory are [notes](recall.md#notes)
with trigger queries; none is enabled by shipping an example. An inhibiting rule folds the
notices of the rules it names into its own notification while it is open. A late fact
(older than the rule's `fresh_within`) is delivered passively. "Digest" is not a rule
kind: the day pack and Today's notices pane are the digest.

No rule starts or resumes an agent session (default; open operator question): there is
no agent-starting delivery, and the deployment's action commands include none that
start or resume an agent, because a run would spend quota with no one acting.

### Elicitation

Self-report prompts are deliveries of rules with `deliver: ask` and an instrument
([elicitation](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/signals/README.md#elicitation)).
The answer is a [note](recall.md#notes) with the delivery as parent and its latency;
`sinex delivery:ID note 4` and `sinex note 3 --as mood` answer from the CLI,
and notification actions answer with one click. The operator enables each prompt
before it can be sent.

### Stall notices

- The stall rule fires from the source's declared expectation (`silent_after` or `every`) and its
  recorded poll outcomes. It tells apart an unchanged successful poll, an event-driven
  source with no recent events, an unavailable input, a parser rejection, an excluded
  source, source lag, a host out of contact within its deadline, and a missed
  expected read. It never fires from low counts alone.
- An alert carries its evidence, the last success, the affected interval and a concrete
  next action, and stays visible in status and the day pack until recovery clears it.

## Follow

- **Decided target:** `sinex 'QUERY' read --follow` (SSE over HTTP, CLI stream) is a watch without a delivery
  rule: the same evaluator delivered to the open connection, `on_new` by
  default; `--after POSITION` continues it and `--until-idle` bounds the CLI wait.
  The stream itself stores no new authored question.
- The initial data notice follows initialization of the subscription's watch and
  commit cursor. A matching commit admitted after that notice is beyond the initial
  cursor position and is delivered once.
- A read the stream cannot complete (the initial cursor, a later position or a
  page of rows) ends it with an `error` event naming the failure.
- Follow reads and watches wait for the same thing: before reading a position,
  every read model the query uses must have taken it in. A read model catching
  up can wake a follow read even when there is no new writer commit. A captured
  batch keeps the same lower-exclusive and
  upper-inclusive positions across its pages.
- Each message carries its commit position as the SSE `id`. A reconnect with
  `Last-Event-ID` receives everything after it, read from PostgreSQL, including
  lifecycle changes (archive, restore, replay, tombstone) that affect matching rows. A position whose history is unavailable refuses with a named
  gap; it never silently starts now.
- Messages report withheld fields as withheld; keepalives are not capture evidence.
  Grouped, aggregate and ranked subscriptions use `on_change` semantics.
- Programs that act on every committed fact subscribe to the confirmed stream as
  [outside handlers](producers.md#outside-consumers-and-handlers).

## Latency budgets

Budgets are p95, end to end through the real binary with a warm daemon. Each operation
belongs to one class of the shared `command-surface` classes; Sinex's budgets per class:

| Class | Sinex operations | Budget |
|---|---|---|
| local | help, version, grammar completion, refusals of malformed input | ≤ 15 ms |
| status | `status`, the first screen of bare `sinex`, `status --line` | ≤ 500 ms |
| completion | each keystroke, daemon up or down | ≤ 50 ms |
| read | `REF read`, indexed lists | ≤ 100 ms to the first screen |
| search | bare-word queries, `recall` | ≤ 250 ms to the first page |
| aggregate | grouped and joined queries | ≤ 400 ms by default; a timeout names a narrower query; `--deadline none` lifts it |

Requests carry the shared `deadline` beside their command arguments. Omitting it
uses the operation's class default; a nonnegative integer is milliseconds and JSON
null lifts the budget. The CLI and standalone `sinexd admin` spelling is
`--deadline MS|none`, before the query text. MCP advertises the same typed argument.
Status defaults to 500 ms, read to 100 ms, completion 50 ms, rows selections and recall 250 ms,
and SQL and grouped/analysis reads 400 ms. Local commands have a 15 ms budget.
The shared picker, write and brief classes hold no Sinex operation; their defaults are
those of the nearest class, 100 ms for picker and write and 400 ms for brief.
These are execution defaults, not bounds on valid questions or page sizes.

The daemon resolves one read budget when it accepts a call. Pool acquisition and
setup consume it. Each query snapshot sets transaction-local `statement_timeout`
from the remaining budget; an explicitly lifted deadline clears a previous request's
budget. SQL continuation pages receive the current call's budget. `follow` bounds
each read, while its wait for a notification stays open. PostgreSQL's maximum
statement timer does not impose an upper bound on a caller's millisecond deadline.

An expired read returns retryable `timeout` (CLI exit 7), releases its backend and
suggests narrowing the question or lifting the deadline. Closing a caller also
cancels its unowned read. Once a mutation holds a saved request, the writer or a preparation,
its read timer ends and its terminal result is awaited; a lost HTTP
reader does not revoke that accepted work. Deadline changes do not alter producer
backup custody or its own readiness protocol. Daemon database connections name their
own task in `application_name`, including writer, publisher and API.

Journey budgets on top:

- the morning view (bare `sinex`, Today) renders in under 1 s;
- resuming work takes at most two commands or interactions to reach evidence;
- a prepared pack is read in ≤ 20 ms, a moment pack on request in ≤ 250 ms, a closed day in ≤ 100 ms, a week in ≤ 400 ms and a month in ≤ 1 s;
- `note` commits in under 1 s;
- the machine section answers within Polylogue's 100 ms deadline;
- confirmed delivery to `follow` and outside handlers arrives under 5 s after a row is
  queryable;
- a stall notice arrives within the source's `silent_after` or `every` plus one evaluator tick and
  measured delivery delay.

A miss is recorded with its measurement, never met by relaxing the number. Measurement
is paired benchmark runs with hardware-independent figures (rows scanned, bytes encoded,
memory per page); no test asserts elapsed time ([benchmarks](testing.md#benchmarks)).
