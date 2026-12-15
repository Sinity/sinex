# Query

**Decided target surface, not built.** Examples use the selection-first `sinex`
client described in [interfaces](interfaces.md#cli). The current build's
`sinexctl --help` and generated catalog describe available commands and fields.
Query semantics below retain their existing compiler and privacy owners.

Sinex's query catalog and what its compiler adds: tables and aliases, typed payload
fields, clocks, the logical day as Sinex uses it, units and fill, joins, read context,
paging and budgets, saved queries and kept results, citation forms, and `read`, `trace`
and `related`. The grammar, spelling, AST semantics, three-valued logic, time
expressions, sealed cursors and the shared query semantics belong to the common
[`query-language`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/query-language/README.md)
crate; how the CLI, MCP and HTTP carry a query is in [interfaces](interfaces.md); what a
record and a citation identify is in [events](events.md#identity).

For a text read the parsed relation supplies both the question identity
and the executable template. A continuation binds that template against
its pinned declaration snapshot and clock. Text and structured templates
use common's checked tree and scopes. Sinex plans PostgreSQL extraction
from the kinds that can reach each branch and stage. Projected columns
keep their physical types when grouped, joined, or selected through
`match.*`. Follow adds its captured commit interval to the bound read.
Recall accounts use the same row filters and ordering as the displayed
selection, including filters on projected fields.

Relation transforms use explicit pipes: `commands where since:7d | group by cwd | agg sum(duration) as elapsed | sort by elapsed desc`. `F:VALUE` uses the field's declared natural match, while `F = VALUE` is exact comparison. A timestamp written to a minute or second compares for equality across
that whole half-open period. Fractions compare to an instant at nanosecond
precision. PostgreSQL timestamp columns store whole microseconds. An instant
between two stored ticks compares strictly between them and equals neither
one. Unknown timestamps still give unknown comparisons, including under
negation. Computed timestamps preserve nanoseconds through projection,
comparison and sorting. For example, `(when + 0.000000001s) - when` is one
nanosecond for a known `when`. Lifecycle question scopes and watches
use the same comparisons.
Use `F:known` and `F:unknown` for presence tests, and `(A | B)` for a set of values. `glob(text, pattern)` performs case-sensitive whole-text matching with `*` as its only wildcard; `%`, `_` and backslash are literal. For example, `events where glob(source, "terminal.*") = true` selects that source family, while `source = "terminal.*"` names that exact source.

`| group by F | first N` selects the first N original rows in each group, preserving the incoming order and each row's identity and provenance. It keeps the original row fields for later filters and projections.

`recall`, `trace`, `parents` and `descendants` are Sinex operations. Their adapters carry shared relation bodies and transforms in a typed template; they are not source variants of the shared query language. For example, `recall yesterday | fields when, text` uses a recall operation and a shared projection.

The same query text runs on every surface. An answer carries its rows, the total, the
resolved read context (clock, zone, commit position), a continuation, and `read_as`, the
question read back as a sentence. A query over events with a time span also carries the
**coverage facet** for the sources whose kinds it read, and a count over a span whose
coverage is not complete is marked `lower bound` ([completeness](sources.md#completeness);
decided target):

```sh
sinex 'commands where cwd ^ /src/tide AND when in last 7d | sort by when desc'
sinex 'shell-sessions where cwds ^ /src/tide | sort by start desc'
sinex 'rate limit'
```

A page reads its registry definitions once in the same database snapshot as
the answer. Each body must match its stored hash. An exact match with the
executable's declarations shares the prepared query vocabulary and payload
types. Additional kinds extend those types, including when several versions
declare the same path. A partial or different registry supplies its own
vocabulary. An explicitly supplied first-page catalog stands on its own.

A sealed query cursor carries a digest of the ordered definition hashes and
the kind versions added to or omitted from the executable's set. The reader
authenticates this selection before parsing the question, reopens just those
versions, and checks the digest. A later registration cannot change the types
of an earlier page. If a different executable cannot reconstruct that set,
restart the query. Accepted questions store their full version and hash list
with the expanded template, so they can reopen it independently of the
current executable's set.

The search worker maintains the word and trigram indexes and its checkpoint in
one transaction. Its foreground GIN cleanup uses the session's maintenance
memory budget, capped at 512 MiB per cleanup. This setting lasts only for the
search transaction; commit or rollback restores the connection's ordinary
query budget. Other consumers and query connections retain their settings.

## Selections

A selection is one argument: a query, time, path, URL, reference, terminal row
number, saved name or `-` (one reference per stdin line). Plain words search;
`sinex vacuum` is a ranked word search. A complete time expression selects the
moment/window/period, and its default rendering is a timeline. `sinex yesterday`
and `sinex 'last week' recall` ask different presentations of time selections.
The complete classifier must consume the argument; a time followed by `|`
remains query text. Commands, verbs, saved names and units take precedence
([grammar](interfaces.md#grammar)).

A path selects its edits, commands, focus, commits, encounters and related item
history. A URL resolves through the canonical locator to its item or recorded
visits. A selection never fetches a page: explicit `stage` owns acquisition.
`here` selects the current directory's project and acts; `latest` selects the
latest timed shell session, narrowed by `recall --cwd DIR`. Unknown time remains
unknown. Relative times resolve once under the logical-day settings.

### Short references

Full global citations are the durable form. Terminal output can print `e:` plus
the last eight hexadecimal digits of an event ID; an ambiguous suffix reports
candidates and never chooses one. Row
numbers (`@3`, `@2-5`, `@all`) resolve only in the terminal that displayed the list;
stored records and MCP use full references. [Citation forms](#citation-forms)
distinguish an exact reading from a current source record or question.

## Tables

Source and binding are distinct identities in every table; a source's totals join
through its registered bindings.

| Table | One row is |
|---|---|
| `events` | one live reading: `id`, `event_type`, `source`, `host`, `when`, `time_quality`, `seen`, `written`, `origin`, `material`, `offset`, `output`, `parents`, `producer`, `producer_version`, `run`, `text`, `key`, `class`, `commit_seq`, `written_by`, `payload` |
| `archive` | an archived reading: the event fields plus `archived`, `reason`, `operation`, `archived_seq`; history is implicit, so there is no pointer to a replacing reading |
| `tombstones` | a tombstone skeleton: event ID, source, type, `ts_orig`, time, reason, operation, material and record offset |
| `materials` | a stored material: `id`, `binding`, `parser`, `parser_version`, `hash`, `size`, `status` (`live`, `archived`, `tombstoned`), `origin_path`, `host`, `part`, `previous_part`, `events`, `first`, `last` |
| `runs` | an execution, qualified as producer or query; producer fields: `id`, `producer`, `producer_version`, `host`, `started`, `ended`, `status`, `events`, `failed`, `refused` |
| `operations` | a user act: `id`, `kind`, `author`, `via`, `scope`, `started`, `outcome`, `affected` |
| `sources` | one source and binding, with the [status fields](interfaces.md#the-sources-relation) and its [input state](sources.md#input-states) |
| `inputs` | one input of a binding (a file, an export, an archive member): records read, events made, suppressed, matched to another input, record errors with the first unparsed form |
| `gaps` | Recorded capture gaps visible at the query position. Fields are `source`, `stream`, `run` (the admitting run), `start`, `end`, and `reason`. Unknown bounds are null. |
| `shapes` | one observed payload shape of a binding over an interval: fields added, removed and retyped against the declaration and the previous shape |
| `failures` | one refused or failed record: material, record offset, binding, source, reason |
| `duplicates` | one considered fusion pair and its decision state ([fusion](derivations.md#fusion)) |
| `coverage` | one source, input and hour in the [coverage vocabulary](sources.md#completeness) (decided target) |
| `stages` | one stage operation with its inventory and accounting ([staging](materials.md#inventory-and-progress); decided target) |
| `hosts` | one host and producer with contact, held data, spool and clock offset ([hosts](hosts.md); decided target) |
| `saved` | one saved query definition and name |
| `result:<id>` | a kept result, read as a relation |

Core units include `packs`, `notes` and `lanes` ([recall](recall.md)),
and `watches`, `deliveries` and `prompts` ([watches](interfaces.md#watches)).
Applications own their domain units and measures. Their inputs and published
readings are available through declared kinds and ordinary queries. The
[library](library.md#surfaces) and [analysis](evidence.md#surfaces) pages
describe their views. Every event row carries `recall_class` and `host`.
Act and span rows carry `agency`.

Sinex's catalog extensions (decided target): `holding at T` and `holding during W`
select interval rows whose span contains T or overlaps W, served by the span index (the
order relation `containing` with an instant); `| lanes [L,…]` groups a result's rows into
named lanes with per-lane counts and continuations; `compare A B` is the relation behind
the compare recipe, rows of `(lane, measure, a, b, unit, a_coverage, b_coverage)`;
`day_of_year(when)` and `anniversary(DATE)` match the same calendar day, under the day setting, across
years (29 February matches only 29 February and answers "no such day" in other years).

Archived visibility is a relation and read-context choice: `events` excludes
readings archived at the selected position; `archive` exposes archive history.
An event query at the head of its database snapshot excludes current archive
members with an anti join. An earlier position, including a continued page
after another commit, reads the recorded transitions through that position.
`| as of POSITION` selects historical visibility at that exact commit. It does
not make every archived reading part of the default `events`, and current privacy
and tombstone policy still applies. There is no separate `archived` table name
or global include-archived switch.

```sh
sinex 'gaps where source = desktop.hyprland | sort by start'
sinex 'shapes where source = health.samsung'
sinex 'failures where source = health.samsung'
```

### Aliases

Aliases are payload views over registered, produced event types: `commands`,
`duplicates`, `shell-sessions`, `activity-sessions`, `episodes`, `intervals`, `now`, `figures`,
`focus`, `visits`, `plays`, `items`, `media`, `curation`, and one for each
[higher-layer](higher-layer.md) kind once its producer exists. An alias exists only with
its producer, so an alias never answers from nothing. Decided target, not built:
every duration column carries its unit in the answer metadata. `sinex kinds` and `sinex help fields KIND` list which aliases expand to which event types.

`commands` reads a [fusion family](derivations.md#fusion): its fused commands plus the
shell records no fused command joins (the shell integration's reports, Atuin and the
history files), so each command is one row and `observed_by` names the sources that
saw it. `duplicates` lists the pairs a fusion family had to choose about, with their
decision state; `judge same`, `judge distinct` and `withdraw` decide them. `focus` (compositor focus intervals and ActivityWatch
window spans), `visits` (browser history, history exports and followed links) and
`plays` (streaming history and the player's reports while playing) have no fusion:
each source's records are rows of their own, so counts across sources are per source.

### Supplied-vector ranking

Use `similar:sinex:ev/<embedding-id>` with a stored `text.embedding` reference. It ranks the filtered event relation in that exact vector space and retains rows without a vector at unknown rank. It is a positive ranking directive in the root AND conditions; OR, NOT and conflicting references are explicit refusals. The reference obeys grants and the selected read position. This supplied-vector path enables no model provider.

Event relations also expose `start` and `end` for declared spans; a point event has unknown span bounds, and an ongoing span has an unknown end. A player's report (`plays` from `player.changed`) ends at the same player's next report, at most its recorded length; the latest report of unknown length is ongoing. `snippet` is the generated search excerpt, available to explicit projections; it is unknown when the relation has no ranked search.

### Typed payload fields

Payload paths come from the kind registry, including nested objects, optional fields and
timestamp fields. Filtering on an event type selects its schema:

```sh
sinex 'events where event_type = command.executed AND payload.exit_code > 0'
sinex 'events where event_type = command.executed | agg sum(payload.duration_ns)'
```

- A path shared by several schemas can be used without an event-type filter when its
  declared types agree. Unknown paths and conflicting types are errors positioned in
  the query.
  A filter after `limit` or per-group `first` does not change the payload types used
  to select those rows.
- `sum` and `avg` need numbers; `min` and `max` need ordered scalar values. Numeric
  payload fields sort numerically.
- Text, boolean, numeric and timestamp comparisons keep their declared types. Quoting
  changes token boundaries, not value types: text such as `001` retains its spelling.
  Numeric literals retain exact decimal spelling through SQL binding.
  Grouped columns and expanded saved queries retain the shared binder's output types.
  A comparison on a text list matches any member; `!=` excludes every matching member.
  An empty list has no matching member.
- Equality on `source`, `event_type` and payload values treats `*` literally, with
  either quoted or unquoted spelling. Use `glob(value, pattern)` for wildcard matching;
  `~` finds a case-insensitive substring. `^` finds a case-sensitive literal prefix,
  using whole subtree components for typed paths.
  A dynamic JSON field keeps the original scalar until execution knows the current
  projected value's type; incompatible and absent values stay unknown.
- An unknown value stays unknown (null), and an unknown list stays unknown.
- Completion offers field names with their types at each position.

## Clocks and the logical day

- Every event has three clocks: `when` is event time (may be unknown), `seen` reading
  time, `written` commit time. Commit position orders visibility
  ([time](events.md#time)).
- Unknown time stays unknown and appears in a labelled section of an answer, never at an
  invented midnight.
- **One logical day** (a named zone and a start hour) is used by every day-grain read:
  `group by day(when)`, `recall DAY`, the brief, Today and every derived day product. Its
  semantics are the common `DaySetting`; its key and default are
  [deployment configuration](operations.md#logical-day). The zone is validated when
  the daemon starts; there is no fallback to UTC.
- Today, the brief and the reader offer the derived wake view (`since woke`) beside the
  logical day, which is shown first; the wake view never changes `group by day`.
- Ranges are half-open. Dates, weeks and logical days resolve once per answer under the
  selected zone. Elapsed durations and civil periods stay distinct across DST; a
  repeated hour carries its offset; a nonexistent hour is never invented.

## Units

- Every numeric column carries what it measures and its unit. Counts, seconds, bytes,
  ratios and physiological measures are never combined.
- Unknown exit codes are outside a success denominator. Averages are computed from sums
  and known counts.

## Fill

`fill` after the aggregates of a time-bucketed grouping returns every bucket of a finite
range:

```sh
sinex 'commands where when in last 7d | group by day(when) | count | fill'
sinex 'commands where when in last 7d | group by day(when), cwd | count | fill | where count > 0'
```

- The grouping needs one time-bucket key and a finite range on its time field. A lower
  bound is required; an omitted upper bound resolves to the answer's `now`. Calendar
  buckets use the logical day's zone and start.
- Every bucket carries a coverage state in the shared vocabulary: `complete`,
  `gap(reason)`, `unknown`, `outside_span`, `not_yet`, `excluded`, `unavailable(cause)`,
  and Sinex's `held` ([completeness](sources.md#completeness)). Run lifetime alone never
  establishes coverage. Decided target (2026-11-01): this vocabulary replaces the current
  `observed`, `partial`, `recorded_unknown_coverage` and `missing`.
- A zero is shown only where the opportunity to observe is established; otherwise the
  aggregates of an unrecorded bucket are unknown.
- The answer states whether dimension combinations are the observed combinations in the
  range or a supplied domain.
- Sorting, filtering, further grouping and paging operate on the filled rows.

## Joins and relations

- The conditions `near (Q)`, `before (Q)`, `after (Q)`, `during (Q)` and `containing (Q)` retain an outer row when any inner match exists. An omitted distance is unbounded.
- `| join near (Q) within 5m` and the other order joins return one row per matching pair. Inner output fields appear as `match.FIELD`; an inner projection defines which fields are available. `| join (Q) on F = G` pairs equal exact keys.
- `at start` and `at when` select the outer row's start, while `at end` selects its end. The inner relation supplies its own point or span. An unknown required endpoint stays unknown.
- Point-in-span and span overlap are distinct. Open intervals are provisional;
  coarse-precision records carry their precision.
- An inner relation with its own read-context stage runs at that context or is refused
  as incompatible; it is never accepted and ignored.
- Shared material and captured ancestors are found through provenance, never time
  proximity.
- Sequences (`seq`), `exists` subqueries, attached child relations and `distinct` over
  declared identity behave as the shared crate states.

SQL date functions use intervals produced by the same shared `DaySetting` as
recall and stored day products. The trusted compiler prepares calendar boundaries
in an operation-local temporary relation under the input snapshot, streaming
unbounded operands in batches. Grouped time fields are prepared from their
preceding relation. Boundaries retain nanoseconds, including seconds in the day
start; folds use the first shared boundary and gaps use the shared transition.
The temporary relations hold calendar boundaries and UTC offset spans from the
daemon's zone rules, and are cleared before the next outer read snapshot.
`hour()` names the local clock hour, from 0 to 23; both occurrences of a repeated
autumn hour have the same number.

Required word or phrase predicates before relation-changing stages select keys
from the full-text index before fetching event rows. The full predicate and
class visibility still apply to those rows, including historical visibility;
ranking, snippets and final ordering use the same selected events. The indexed
path authorizes each candidate once and carries its search tuple and computed
rank through page evaluation, rather than repeating history lookups for the
predicate, snippet and cursor keys. A word under
`OR` or `NOT` alone cannot narrow the source, and filters after a limit or grouping
keep their original position.

## Read context, paging and budgets

- **An answer resolves once:** `now`, the zone, the day start, the query text and its
  bindings, schema and definition versions, grants and the commit position. Every page
  shares them.
- Explicit event references are resolved in input order, including repeated
  references. A line without read steps returns their identities and count.
  A line containing only read steps renders its views in the resolution snapshot.
  A line with lifecycle steps keeps the accepted event identities and position
  as those steps run.
- `| as of POSITION` reads visibility at that commit, including archive, restore, replay
  and tombstone ([as-of reads](lifecycle.md#as-of-reads)).
- Continuations are sealed to the question and the caller-visible context. A changed
  definition, grant or incompatible change refuses with `stale_cursor` and says how to
  restart. Totals count rows after semantic stages. A first page fetches one extra row
  to detect continuation. When that page contains the whole answer, its row count
  is the exact total. Otherwise the reader obtains it from the retained
  population, an ordered comparison or a count in the same snapshot.
  Continued pages retain the sealed total.
- SQL continuations seek after the last row's typed sort values and stable identity;
  grouped results retain their complete group identity even when fields hide a key.
  The seal key belongs to the database and is unavailable through public read-only SQL.
  Paging Open records works while sealed payload classes are locked.
- A continuation retains the event position, query clock, declarations and
  every dependency that affected the first result, including projections or
  mutable metadata reached through a join, predicate or ranking. Reopen
  the same dependency versions where supported. If a required version has
  changed and cannot be reopened, report `stale_cursor` before returning rows
  at a different version. An unrelated change leaves the cursor usable.
  A tombstone or a grant change can invalidate a cursor even at a fixed
  event position. Stored recall continuations cite one immutable pack and a
  row coordinate.
- The bound plan identifies reads of search text, supplied vectors and
  mutable metadata throughout the expanded question. Text and vector
  positions are independent and stop at the pinned event cut. Indexing
  later events leaves a complete cut usable. Catch-up within it or a rebuild
  of a used index requires a fresh query. Ordinary event fields still see
  the full event cut during indexing, including under `OR` and `NOT`.
- Mutable relations share a write epoch, so a write to another relation
  in that epoch can require a restart. Only rows that change advance it. A run's host, producer and producer version are
  fixed before its events, so event fields read through the run depend on
  the event cut alone, and a run's event count moves only with a commit
  position. Failure attribution also depends on binding ownership. Current source health uses the coverage declaration
  and the original query clock, including for `failed_24h`. Explicit historical
  source reads use recorded evidence independently of current policy.
  Retained subjects fix membership and order. For a grouped result, Sinex
  keeps the final group keys and their order. It recomputes aggregate values
  from the original input stages, including filters, limits and per-group
  `first` before the last aggregation. Later filters and limits have already
  selected the retained groups. A missing group is reported as unavailable.
- A mixed request's own save can advance the shared epoch. For a paged
  selection that reads mutable metadata, the reader seals a digest of the
  ordered answer, including the hidden keys used to find the next page.
  This covers retained subjects, projected event fields and joined rows.
  When metadata inputs change the reader recomputes the digest at the
  original event position. A changed visible status or seek key requires
  a fresh read. An unrelated update leaves the cursor usable.

- **Four budgets stay apart:**

| Budget | Belongs to | Changes the answer |
|---|---|---|
| semantic limit (`limit`) | the question | yes |
| page size (`--page-size`) | the transport | no |
| presentation bytes | the display | no |
| deadline (`--deadline`) | the execution | no |

- A presentation budget is measured in the destination's encoded bytes (or tokens, with
  a declared tokenizer revision), counting notices, metadata, citations and cut markers.
  It cuts whole items with an omission count and a continuation.
- A deadline miss is `timeout` naming a narrower query, never an empty success.
  `--deadline` raises it without limit.
- Graph walks, source details and `sql` output page or stream at the execution
  boundary. There is no depth cap and no fetch of a whole result before slicing, because
  a cap would truncate valid answers.
- `dev sql` is read-only SQL on the reader role over the documented relations, under the
  same output rules as every output; the reader role cannot reach withheld fields or keys
  ([privacy](privacy.md)). PostgreSQL cancels a statement that runs longer than 120 seconds,
  even after its caller has gone away.
- `dev sql` answers a page at a time from a database cursor: up to `--page-size` rows (50 when
  not given), ending early once a page holds 8 MiB of row text, so a statement costs the
  daemon one page however many rows it selects. While rows remain, the answer's
  `page.cursor` continues the same statement; the cursor serves only that statement and
  caller, and closes after five idle minutes (rerun the statement then). `sinex dev sql`
  reads every page and prints the whole result; MCP and HTTP callers pass the cursor back.

## Saved queries

A query can be saved, named and invoked inside another query.

```sh
sinex 'commands where cwd ^ $directory AND since:$period | count' \
  save in-directory --parameter directory:text --parameter period:duration
sinex 'query:in-directory(directory="/src/tide", period=7d)'
sinex saved
```

- **A saved query has a content identity,** `sinex:query/<hash>` over its canonical AST
  and declared parameter types. A name is a separate authored record pointing at an
  identity; renaming or re-pointing a name never changes the identity, and saving again
  under the same name and author re-points it.
- Definitions are authored records (a request material plus a `query.saved` event)
  with the [computed author](interfaces.md#computed-authorship). Definitions of one name
  by different authors are ambiguous until qualified by author (`query:NAME@AUTHOR`) or
  by identity; resolving a collision never requires archiving someone else's record.
- **Parameters** are named scalars of type `text`, `integer`, `number`, `bool`, `time`
  or `duration`. They stand in value positions only, never for fields, tables or clause
  structure; a quoted value holding query punctuation stays one value. Every declared
  parameter is used and supplied exactly once. Missing, duplicate, unused and wrong-type
  arguments, recursion and incompatible stages are refused.
- Saving parses the definition once into a typed operation template and checks fields and stages with typed placeholder values; invocation substitutes scalar nodes into that template before execution. The original authored text remains separate evidence. A parameter that selects an
  event type leaves the schema unknown at save time, so payload fields whose types differ
  across schemas need a fixed event-type selection.
- Relative times resolve at invocation and stay fixed for the continuation.
- Saved request material carries the typed template beside the authored text. Reads,
  authoring and watches resolve references throughout the template using
  definitions visible to the caller. A join can invoke the same definition on both
  sides. Recursion through definition bodies is refused, including through a join
  or temporal condition.
- Invocation conditions and transforms operate on the definition's result, including
  grouped rows. In a join or temporal condition, `match.FIELD` refers to the inner
  question's output. A projection inside that question determines which fields
  the caller can use.
- Interactive continuation checks only the definitions that the question used.
  Archived definitions are unavailable. Rebinding a used definition requires a new
  read. Stored selections retain the used definitions and the expanded template.
  Accepted requests continue using that template after a name is rebound. Earlier
  stored templates remain readable.

### Shipped saved questions

Decided targets include `unfinished`, `stalled`, `not-captured`, `notices`, `review`,
`reading`, `uncurated`, `resurface`, `spending` and the topic-oriented questions
owned by their domain pages. A shipped name is advertised only with its producer
and required tables. Saving a name captured by a command, verb, unit or time is
refused with its reason. Own saved names precede shipped names; authors' colliding
definitions require qualification and never silently replace each other.

## Kept results

- `sinex 'QUERY' save` stores the answer as a derived event keyed `query:<hash>` plus its
  resolved read context: its rows by reference, its total, its context and its author.
  It is cited as `sinex:result/<id>` and read as the relation `result:<id>` inside
  another query, where it reproduces at its read context.
- Any answer that is cited, delivered (a brief, a delivery, a context pack) or
  produced by a recipe is stored the same way. An interactive read is not.

Query evaluations use `run:<id>`; producer executions remain runs with their
producer identity. Renaming a query evaluation does not turn it into a producer
run or change event provenance. A kept result is the selected rows of that run,
not a query to rerun when read later. `save NAME` keeps the question and today's
rows; `result:NAME` names the kept selection separately from `query:NAME`.

## Citation forms

Sinex citations always carry the `sinex:` prefix, so they never collide with Polylogue's
references. They follow the one reference grammar of common
[`references`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/references/README.md):
the stored form is global, and inside Sinex a reference may be written in its local form
(`input:<id>`, `mat:<id>`), normalized at input. `in:` is only the query membership
condition. What each identity means is in [events](events.md#citations); the forms are:

| Form | Names | Across replay |
|---|---|---|
| `sinex:ev/<id>` | one reading, live or archived | does not follow; preserves what was cited |
| `sinex:record/<material>/<offset>[/<type>[/<output>]]` | the current reading at those record coordinates | follows replay of the same coordinates |
| `sinex:key/<source>/<type>/<key>` | the current reading under a source record key (the key encoded reversibly) | follows replay and re-import |
| `sinex:at/<RFC3339>/<type>` | the live output of a registered spanning type that contains an instant | resolves to the current span; several matches are an error |
| `sinex:window/<from>/<until>` | a bounded recall question over a half-open absolute window, not an event | a question; mutations and `trace` refuse it |
| `sinex:sel/<hash>` | the canonical form of any recall [selection](recall.md#selections) (decided target) | a question |
| `sinex:material/<id>[@<range>]` | a stored material and optionally a byte, page or record range, with its content hash | stable |
| `sinex:query/<hash>` | a saved query | stable |
| `sinex:result/<id>` | a kept result | stable |

- A shell session's span includes its last recorded command; other spans exclude their
  upper bound.
- **Derived claims carry both** their exact reading and their current record or key
  reference where one exists, plus the material range where relevant.
- **Resolution** happens under the caller's grants and returns a typed state: `live`,
  `archived`, `tombstoned`, `changed` (the current reading differs from the cited one),
  `ambiguous` (with candidates), `withheld`, `unavailable` or `removed_at_source`. A
  known form that cannot be resolved reports its form and reason, never an empty result,
  and never falls back to searching other object types.
- One resolver serves every user of these forms: Polylogue, its pages and briefs, packs
  and the reader.

## Read, trace, related

- **`REF read`** returns any object in full:
  - an event: its payload under the output rules, three clocks, origin, producer and
    version, its state (live, archived or tombstoned) and archive history, and usable
    citations;
  - a material: digest, length, input and origin, part sequence, parser and version,
    status, record accounting, and a continuation over its events;
  - a run: producer and version, lifetime, progress, failures, refusals, events;
  - an operation: author, via, scope, outcome and affected references.
- **`REF read --view trace [--down]`** walks provenance up to the stored byte range, or
  down to descendants. Each event appears once and distinct branches are kept;
  unavailable, withheld, archived and tombstoned links are named; continuation reaches
  any depth. Raw byte output is terminal-only and remains subject to output rules.
- **`related REF` (a query relation)** lists events sharing a key such as a URL, path, commit or thread with
  the reference, naming the matching field and the key's domain.

## AI conversation text

Sinex does not index the text of AI conversations; Polylogue holds it. When Polylogue
runs on Sinex, the Polylogue daemon evaluates a mixed query: names are bound from the
parsed query with the `pl.` and `sx.` prefixes, the Sinex parts are compiled for and run
by Sinex through its API, results join on references and time, and the answer reports
the position it read in each product and its lag. Sinex callers reach AI text through
that route ([cross-system queries](https://github.com/Sinity/polylogue/blob/master/docs/primary-mode.md#cross-system-queries)).
