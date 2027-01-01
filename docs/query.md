# Query

Choose the unit that answers the question. Use `commands` for recorded executions, `shell-sessions` for groups of commands and `events` for the individual readings behind them. A [citation](#citation-forms) lets another reader with access open the same evidence.

For runnable examples with the packaged client, see [First questions](../README.md#first-questions). The examples below use the [target CLI](interfaces.md#cli). The shared [query language](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/query-language/README.md) defines the grammar and how comparisons handle unknown values.

Relation transforms use explicit pipes: `commands where since:7d | group by cwd | agg sum(duration) as elapsed | sort by elapsed desc`. `F:VALUE` uses the field's declared natural match, while `F = VALUE` is exact comparison.

- **Timestamps compare at their written precision.** A timestamp written to a minute or second equals that whole half-open period; a fraction is an instant at nanosecond precision. Stored times are whole microseconds, so an instant between two stored ticks compares strictly between them and equals neither. Computed timestamps keep nanoseconds through projection, comparison and sorting: `(when + 0.000000001s) - when` is one nanosecond for a known `when`. Unknown timestamps give unknown comparisons, including under negation. Lifecycle scopes and watches use the same comparisons.
Use `F:known` and `F:unknown` for presence tests, and `(A | B)` for a set of values. `glob(text, pattern)` performs case-sensitive whole-text matching with `*` as its only wildcard; `%`, `_` and backslash are literal. For example, `events where glob(source, "terminal.*") = true` selects that source family, while `source = "terminal.*"` names that exact source.

`| group by F | first N` selects the first N original rows in each group, preserving the incoming order and each row's identity and provenance. It keeps the original row fields for later filters and projections.

`recall`, `trace`, `parents` and `descendants` are Sinex operations. Their adapters carry shared relation bodies and transforms in a typed template; they are not source variants of the shared query language. For example, `recall yesterday | fields when, text` uses a recall operation and a shared projection.

The same query text runs on every surface. An answer carries its rows, the total, the
resolved read context (clock, zone, commit position), a continuation, and `read_as`, the
question read back as a sentence. A query over events with a time span also carries the
**coverage facet** for the sources whose kinds it read, and a count over a span whose
coverage is not complete is marked `lower bound` ([completeness](sources.md#completeness)):

```sh
sinex 'commands where cwd ^ /src/tide AND when in last 7d | sort by when desc'
sinex 'shell-sessions where cwds ^ /src/tide | sort by start desc'
sinex 'rate limit'
```

**Types are fixed by the first page.** A page reads the kind declarations in force in its own snapshot, and a continuation reopens exactly the kind versions its first page used, so a later registration cannot change the types of an earlier page. A continuation that a different executable cannot reconstruct is refused, and the query restarts. An accepted question keeps its full declaration list and expanded template, so it reopens independently of the current executable.

A plain `events | limit 2` returns the earliest two visible events, with
identity breaking time ties. For a limit that fits on one page, the reader
can try an upper time bound based on the oldest source timestamp. It keeps
that answer only if it fills the limit. Otherwise it runs the original
query in the same snapshot with the same deadline. A stale source timestamp
cannot exclude an earlier event or establish an empty result.

## Explaining a selection

Use `sinex 'events where when in yesterday | fields id' --explain` or set
`explain` on a new rows request. The answer describes the proposed steps
and says whether they would write (`would_write`). It returns no population,
reserves no request ID and runs no step. Binding uses the same clock, kind
declarations and saved definitions as a read. It never reads events.

The plan classifies the selection as a query, search, saved question, recall
or provenance walk. It gives the relation, projected fields, units, `read_as`,
`now`, zone and logical-day start. For a bounded event window, `from` and
`until` give the inclusive start and exclusive end in UTC. The compiled
`statement` shows the parameterized relation without the parameter values.
If planning needs a historical position for a timestamp, the latest session,
a mark or the start of a walk, `lookup` names the outstanding read. The
statement is then absent and fields remain unresolved.

## Selections

A selection is one argument: a query, time, path, URL, reference, terminal row
number, saved name or `-` (one reference per stdin line). Plain words search;
`sinex vacuum` is a ranked word search. A complete time expression selects the
moment/window/period, and its default rendering is a timeline. `sinex yesterday`
and `sinex 'last week' recall` ask different presentations of time selections.
Use `--from yesterday --until today` for the half-open selection
`yesterday..today`, or `--around '14:05 ±2m'` for a moment. Both bounds use the
same logical clock. `read --at POSITION` reads the selected records at that
commit position.

A time listing groups points by source within each page. Each point gives the
kind, time and event citation. Use `read` for full records or `read --view timeline`
to arrange a selected page of events into the same lanes. Unknown times remain
unknown and follow timed points in their lane.

The complete classifier must consume the argument; a time followed by `|`
remains query text. Commands, verbs, saved names and units take precedence
([grammar](interfaces.md#grammar)).

A path selects its edits, commands, focus, commits, encounters and related item
history. A URL resolves through the canonical locator to its item or recorded
visits. A selection never fetches a page: explicit `stage` owns acquisition.
`here` selects the current directory's project and acts; `latest` selects the
latest timed shell session, narrowed by `recall --cwd DIR`. Unknown time remains
unknown. Relative times resolve once under the logical-day settings.

### Joining outer rows by time

A rows listing can include `windows`, an ordered array of objects with RFC 3339
`from` and `until` instants. Each match carries the zero-based `window_index`
of its input row. For example, two overlapping orders can both match the same
command. An empty array returns no matches. Omit the field to list without a join.

Each interval includes its start and excludes its end. The join compares the
table’s main time, even when the projection omits it. Unknown times do not
match. The query’s sort and limit apply before the join. Results follow input
order, then query order. Repeat the same windows on continuation. A grouped
answer or a line with steps has no such listing.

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
| `events` | one live reading, with its three clocks, origin, producer, run, class, commit position, author and payload |
| `archive` | an archived reading, with when, why and by which operation it was archived; history is implicit, so there is no pointer to a replacing reading |
| `tombstones` | a tombstone skeleton ([tombstone](lifecycle.md#tombstone)) |
| `materials` | a stored material, with its binding, parser, digest, size, status, origin, part sequence and event span |
| `runs` | an execution, qualified as producer or query |
| `operations` | a user act ([operations and actors](lifecycle.md#operations-and-actors)) |
| `sources` | one source and binding, with the [status fields](interfaces.md#the-sources-relation) and its [input state](sources.md#input-states) |
| `inputs` | one input of a binding (a file, an export, an archive member): records read, events made, suppressed, matched to another input, record errors with the first unparsed form |
| `gaps` | a recorded capture gap visible at the query position; unknown bounds are null |
| `shapes` | one observed payload shape of a binding over an interval: fields added, removed and retyped against the declaration and the previous shape |
| `failures` | one refused or failed record: material, record offset, binding, source, reason |
| `duplicates` | one considered fusion pair and its decision state ([fusion](derivations.md#fusion)) |
| `coverage` | one source, input and hour in the [coverage vocabulary](sources.md#completeness) |
| `stages` | one stage operation with its inventory and accounting ([staging](materials.md#inventory-and-accounting)) |
| `hosts` | one host and producer with contact, held data, spool and clock offset ([hosts](hosts.md)) |
| `saved` | one saved query definition and name |
| `result:<id>` | a kept result, read as a relation |

The fields of every table are declared once, in [`sinex-query/src/tables.rs`](../crates/sinex-query/src/tables.rs), which the parser, compiler, read-back and every surface share; `sinex fields` lists them.

Core units include `packs`, `notes` and `lanes` ([recall](recall.md)),
and `watches`, `deliveries` and `prompts` ([watches](interfaces.md#watches)).
Applications own their domain units and measures. Their inputs and published
readings are available through declared kinds and ordinary queries. The
[library](library.md#surfaces) and [analysis](evidence.md#surfaces) pages
describe their views. Every event row carries `recall_class` and `host`.
Act and span rows carry `agency`.

Sinex's catalog extensions: `holding at T` and `holding during W`
select interval rows whose span contains T or overlaps W, served by the span index (the
order relation `containing` with an instant); `| lanes [L,…]` groups a result's rows into
named lanes with per-lane counts and continuations; `compare A B` is the relation behind
the compare recipe, rows of `(lane, measure, a, b, unit, a_coverage, b_coverage)`;
`day_of_year(when)` and `anniversary(DATE)` match the same calendar day, under the day setting, across
years (29 February matches only 29 February and answers "no such day" in other years).

Archived visibility is a relation and read-context choice: `events` excludes readings archived at the selected position, and `archive` exposes archive history. `| as of seq POSITION` selects historical visibility at that exact commit; it does not make every archived reading part of the default `events`, and current privacy and tombstone policy still applies. There is no separate `archived` table name or global include-archived switch.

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
its producer, so an alias never answers from nothing. Every duration column carries its unit in the answer metadata. `sinex kinds` and `sinex help fields KIND` list which aliases expand to which event types.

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

### Derivation costs

`telemetry` exposes the runner's six work counters as numeric fields. Divide
total seconds by total keys to weight every key equally across samples.

```sh
sinex 'telemetry where component = derivation AND name = state.intervals AND since:24h | agg sum(keys_computed) as keys, sum(read_s) as reading, sum(compute_s) as computing, sum(write_s) as writing, sum(inputs_read) as inputs, sum(outputs_written) as outputs | fields keys, inputs, outputs, reading / keys as read_per_key, computing / keys as compute_per_key, writing / keys as write_per_key'
```

An idle interval contributes zero. Missing counters stay unknown, and a
zero denominator gives an unknown cost. Compare `count(keys_computed)`
with `count` to check how many samples supplied the counters.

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

The coverage facet reports the earlier of the requested commit position and
the hourly consumer’s progress in `through`. While the consumer trails the
answer, recorded hours and gaps remain visible. A live interval can still
have unread admissions, so an otherwise empty hour stays unknown and counts
are lower bounds. Once the consumer catches up, all readers, including
recall and filled queries, can distinguish quiet hours from captured ones.
At an earlier cut the facet subtracts
later admissions from the hourly counts, including the retained time and
kind of a tombstoned reading. A later backfill cannot fill an earlier gap.
Even for a partial hour, a reading anywhere in that hour establishes capture.
The time filter still restricts the event rows themselves.
Current answers use the hourly aggregate directly.
When later admissions could account for every live reading of an unregistered
source and no earlier captured hour remains, historical discovery omits it,
even if it once had archived gaps or untimed readings alone.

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
  establishes coverage.
- A zero is shown only where the opportunity to observe is established; otherwise the
  aggregates of an unrecorded bucket are unknown.
- The answer states whether dimension combinations are the observed combinations in the
  range or a supplied domain.
- Sorting, filtering, further grouping and paging operate on the filled rows.

## Joins and relations

- The conditions `near (Q)`, `before (Q)`, `after (Q)`, `during (Q)` and `containing (Q)` retain an outer row when any inner match exists. An omitted distance is unbounded.
- A condition picks its nearest inner match; of two equally near matches it picks the earlier, then the lower identity.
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

Date functions use the same shared `DaySetting` as recall and stored day products, keeping nanoseconds, including seconds in the day start. `hour()` names the local clock hour, from 0 to 23; both occurrences of a repeated autumn hour have the same number. Hourly `fill` lists only the distinct clock numbers that occurred in the requested interval.

A word or phrase predicate narrows the rows read without changing the answer: the full predicate and class visibility still apply, including historical visibility, and ranking, snippets and ordering use the same selected events. Required words can occur in different pieces of the same event. A short posting list can supply every candidate event ID. Otherwise the text index finds pieces matching the required words together. For events with more than one piece, a partial index also lets the reader find the other pieces containing the first word. For conjunctions the reader also checks each other required word by event ID before opening a split event. The words can occur in different pieces. This keeps phrases across a boundary and preserves the best ranking piece even when another piece satisfies the phrase. Before opening an event, search checks its ID against the archive at the requested commit. When a live equivalence key names that ID, its source and kind narrow the lookup to the corresponding compressed segments. Ranked multiword pages can check visibility for a dense group of IDs in the same segment and day together. Sparse groups use individual ID lookups to avoid decompressing a broad range for a few scattered hits. Unkeyed events and historical hits without a current key use the ID alone. Both lookups require the event to have been committed by that position and be visible to the reader. The full check examines its visible pieces by event ID. The first required predicate still determines the pieces eligible for ranking and snippets. A word under `OR` or `NOT` alone cannot narrow the read, and filters after a limit or grouping keep their position.

## Read context, paging and budgets

- **An answer resolves once:** `now`, the zone, the day start, the query text and its
  bindings, schema and definition versions, grants and the commit position. Every page
  shares them.
- Explicit event references are resolved in input order, including repeated
  references. A line without read steps returns their identities and count.
  A line containing only read steps renders its views in the resolution snapshot.
  A line with lifecycle steps keeps the accepted event identities and position
  as those steps run.
- `| as of seq POSITION` reads visibility at that commit, including archive, restore, replay
  and tombstone ([as-of reads](lifecycle.md#as-of-reads)).
- Continuations are sealed to the question and the caller-visible context. A changed
  definition, grant or incompatible change refuses with `stale_cursor` and says how to
  restart. Totals count rows after semantic stages. A first page fetches one extra row
  to detect continuation. When that page contains the whole answer, its row count
  is the exact total. Otherwise the total is exact only when the caller asks for it
  (`total` on the request, `--total` on the CLI) or when it is already known without
  a scan (a retained population, a recall's accounting, an ordered comparison); a
  count over the answer would read the whole population a second time. Without it
  the page reports `total_exact: false` and a lower bound, the rows delivered so far
  plus one. The cursor seals which kind of total the first page reported: continued
  pages keep an exact total, and a lower bound grows with the pages read and becomes
  exact on the last page.
- SQL continuations seek after the last row's typed sort values and stable identity;
  grouped results retain their complete group identity even when fields hide a key.
  The seal key belongs to the database and is unavailable through public read-only SQL.
  Paging Open records works while sealed payload classes are locked.
- **A continuation answers the same question or refuses.** It retains the event position, query clock, declarations and every dependency that affected the first result, including projections or mutable metadata reached through a join, predicate or ranking. If a required version changed and cannot be reopened, it reports `stale_cursor` before returning rows at a different version; an unrelated change leaves it usable. A tombstone or a grant change can invalidate a cursor even at a fixed event position. Stored recall continuations cite one immutable pack and a row coordinate.
- **Indexes are read at the pinned cut.** Search text and supplied vectors are read up to the pinned event position, so indexing later events leaves a complete cut usable; catching up within the cut, or rebuilding an index the question used, requires a fresh query. Ordinary event fields always see the full cut.
- **Mutable relations share a write epoch**, so a write to another relation in that epoch can require a restart; only rows that change advance it. A run's host, producer and producer version are fixed before its events, so event fields read through a run depend on the event cut alone. Current source health uses the coverage declaration and the original query clock; explicit historical source reads use recorded evidence.
- **Retained answers recompute, they do not drift.** Retained subjects fix membership and order; for a grouped result Sinex keeps the final group keys and their order and recomputes aggregates from the original input stages, reporting a missing group as unavailable. For a paged selection that reads mutable metadata, a changed visible status or seek key requires a fresh read, and an unrelated update leaves the cursor usable.

- **Four budgets stay apart:**

| Budget | Belongs to | Changes the answer |
|---|---|---|
| semantic limit (`limit`) | the question | yes |
| page size (`--page-size`) | the transport | no |
| presentation bytes | the display | no |
| deadline (`--deadline`) | the execution | no |

- A presentation budget is measured in the destination's encoded bytes (or tokens, with
  a declared tokenizer revision), counting notices, metadata, citations and cut markers.
  It cuts whole items with an omission count and a continuation, and text only on character boundaries.
- A deadline miss is `timeout` naming a narrower query, never an empty success.
  `--deadline` raises it without limit.
- Graph walks page event details at the execution boundary. Each page, including
  a continuation, traverses all reachable identities within the requested
  direction and depth. This gives shortest distances, the exact total and a
  digest of node and material availability. A continuation checks that digest
  in a fresh snapshot at the original position before it reads the chosen
  page’s payloads. There is no implicit depth cap.
- When a read traces several roots, it shares edge lookups within that snapshot
  and releases them at the end of the read. Each root keeps its own distances,
  order and continuation. Repeated roots repeat the corresponding page.
  Source details and SQL output also page or stream at the execution boundary.
- `dev sql` is read-only SQL on the reader role over the documented relations, under the
  same output rules as every output; the reader role cannot reach withheld fields or keys
  ([privacy](privacy.md)). PostgreSQL cancels a statement that runs longer than 120 seconds,
  even after its caller has gone away.
- `dev sql` answers a page at a time from a database cursor: up to `--page-size` rows (50 when
  not given), ending early once a page holds 8 MiB of row text, so a statement costs the
  daemon one page however many rows it selects. While rows remain, the answer's
  `page.cursor` continues the same statement; the cursor serves only that statement and
  caller, and closes after five idle minutes (rerun the statement then). `sinex dev sql`
  prints each page as it arrives, repeating the table headings for each page.
  A completed JSON result contains one `rows` array and the final `count`.
  On a later failure the rows already printed remain, with a typed `error`
  instead of `count` and a failing exit status. Text output places the error
  on stderr and omits the final count. MCP and HTTP callers pass the cursor
  back. Abandoned cursors release their connection even if no other call arrives.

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

Shipped questions include `unfinished`, `stalled`, `not-captured`, `notices`, `review`,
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
| `sinex:sel/<hash>` | the canonical form of any recall [selection](recall.md#selections)  | a question |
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
A visible `document.captured` or `library.copy` event also has `current_file`.
Its `stored` flag describes custody of that revision now, even on a historical
read. A released copy names the `release_operation`. A reference or located
file has neither stored bytes nor a release. The original `payload` still
describes the acquisition, including its content digest when known. A file
with the same digest at another location has independent custody.

- **`REF read --view trace [--direction up|down|both] [--depth N]`** follows
  parents by default. Down follows children. Both follows the two branches
  from the same root without crossing into siblings. The root has depth zero.
  Each event appears once at its shortest depth and keeps its direction.
  A continuation keeps the original depth and direction. Distinct branches are kept;
  unavailable, withheld, archived and tombstoned links are named; continuation reaches
  any depth.
- **`sinex:material/ID read --view raw`** streams the original material to
  standard output. Redirect it to preserve exact bytes. On a terminal, control
  and non-ASCII bytes are escaped. MCP cannot request this view. Each page
  checks every contributing reading and the current output rules. Without
  verified field offsets a transforming rule withholds the whole material.
- **`related REF` (a query relation)** lists events sharing a key such as a URL, path, commit or thread with
  the reference, naming the matching field and the key's domain.

## AI conversation text

Sinex does not index the text of AI conversations; Polylogue holds it. When Polylogue
runs on Sinex, the Polylogue daemon evaluates a mixed query: names are bound from the
parsed query with the `pl.` and `sx.` prefixes, the Sinex parts are compiled for and run
by Sinex through its API, results join on references and time, and the answer reports
the position it read in each product and its lag. Sinex callers reach AI text through
that route ([cross-system queries](https://github.com/Sinity/polylogue/blob/master/docs/primary-mode.md#cross-system-queries)).
