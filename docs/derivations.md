# Derivations

Every computation from admitted evidence upward runs as a derivation: a declared computation whose outputs are stored events admitted through the [one admission path](admission.md). This page owns the derivation model (shapes, declarations, versions, identity, time, the payload every output carries), fusion of records seen by several sources, intervals, documents and tags, and the contract for derivations that call a model. The products built on this model (presence, episodes, figures, packs, narratives) are in [the higher layer](higher-layer.md). The event hierarchy, record identity and the producer version recorded on every event are in [events](events.md); the states an output moves through are in [the lifecycle](lifecycle.md).

## Principles

- **Published derivations are stored events.** A derived event cites its exact
parents, can be archived, and provides evidence for further work. Core
derivations and published application results share [the event lifecycle](lifecycle.md).
Applications may keep rebuildable views of those events.
- **Materialize when the inputs are admitted, not when someone asks.** A derivation computed on request names in its declaration why it cannot be maintained correctly as inputs arrive.
- **Never make things up.** Unknown time stays unknown; missing coverage is never a measured zero; a time overlap does not establish ownership, authorship, causation or attention. There are no free-floating confidence numbers or scalar scores: a method states its evidence, denominator and measured precision instead.
- **Labels need construct validity.** A derived label or detection ships only when its declaration says what it measures, from which structured fields, with which denominator, and what agreement evidence supports it.
- **No sampling.** Nothing in the derived layer samples; were sampling ever needed for a stream, it would be deterministic so that replay reproduces it.

## Two shapes, one runner

- A **per-event derivation** maps one admitted input to zero or more outputs.
- A **keyed derivation** computes the complete output set of one key (a period, a scope, an episode) from the inputs it selects, including intervals that overlap its period.
- **Derivations read only committed events**, in commit order. Inside `sinexd` they read PostgreSQL and admit directly; outside, they are subscribers of the [confirmed stream](producers.md#the-confirmed-stream) and send their outputs back through the ingress. Both obey every rule on this page.
- **Computation is pure.** The daemon does the I/O; the `sinex-derivations` crate computes from supplied values, so every computation is testable without a database. A computation that takes minutes never delays admission or the read models.
- **Outputs commit with everything they change.** Admission commits a key's outputs, the replacement of its previous output set, the derivation's saved position, its recorded reads and the downstream dirty marks in one transaction. A crash therefore leaves a key either computed with all its consequences or still dirty.
- **No budget caps a key.** Outputs reach the writer in batches bounded by key count, output count and payload bytes; a key larger than the whole budget commits alone. A key whose new result retires many earlier outputs archives them, with their chains, in bounded transactions before its batch, and stays dirty until its batch commits, so a stop in between leaves a key that is computed again, never a completed key with outputs it no longer produces.
- **A shared output stays while any key selects it.** Two keys may select the same output reading; replacing one key withdraws only its own selection. Each key computation records its exact selections and withdrawals, so membership history survives withdrawal and archival.
- **A per-event cursor is a commit position and an event ID**, because a restore gives every reading it restores one commit position and a page or batch can end inside it. Each batch saves the position and ID of its last input with its outputs, and the cursor only moves forward. An idle derivation reads only new commits. The admission query plans each page with its numeric commit bound, so it can exclude older compressed chunks and seek by position. The event ID breaks ties. The restore query seeks each affected event by ID after selecting the change, since its original admission can predate the cursor. A per-event derivation also keeps the largest reading order it admitted, so a version replay that resets its position still admits outputs that supersede the older ones.
- **Dirty keys are marked in the same transaction as the inputs that dirty them**, including every key whose recorded reads an input touches ([recorded reads](#recorded-reads)). There is no separate invalidation stream, and no derivation states separately which keys an input can change.
- **A key's cost follows its outputs**, not the store's history: its stored outputs are read through its own membership.
- **Recomputing is idempotent**: the same live inputs give the same outputs by key and payload.

### When a key recomputes

- A dirty key recomputes at most once per writer group, however many inputs in the group dirtied it.
- A key whose time window is still open (an hour or day in progress) is **provisional**. Its current value is readable and citable as provisional and overwritten at each recompute. It is admitted as an event only at window close, and again whenever a later input dirties the closed key. Superseded provisional values are not kept (default; open operator question).
- Keys dirtied by a lifecycle operation in progress recompute after its last batch.
- **A result can depend on time.** A computation returns its outputs and whether the key is still pending, because its result can change without new input. A pending computation can supply a deadline, and the earliest deadline wakes the key even without input; a provisional daily brief wakes at the configured end of its day.

**Questions and their products belong to the analysis application** ([evidence](evidence.md)). It reacts to new evidence or coverage whose range overlaps a question, including previously missing evidence, and publishes a complete replacement with its citations through the [public write contract](producers.md#application-writes). A saved question cites live observations whose intervals overlap its period; an empty or not-estimable answer keeps its request as a parent. A running process or a successful read without declared temporal bounds does not establish observed coverage. Interactive recall reads at one commit position ([recall](recall.md)).

## Declarations

Each derivation declares:

- its exact input event types and predicates (a kind can be an event type narrowed by payload field values, so a key never reads a whole type to use a sliver of it), its output types, its settings and its dependencies;
- its producer version;
- `on_version: recompute | keep_history` ([versions](#versions));
- `materialize: at_admission` (the default) or `on_request` with its reason;
- for each output label or detection: what it measures, its fields, its denominator and its agreement evidence.

A supplied daemon configuration names every built derivation explicitly as enabled or disabled; missing names are refused together. With no configuration file the daemon runs no derivations. The NixOS deployment enables each derivation by default and writes every choice. Empty tag rules omit the tag applier from the running set.

A derivation turned off is paused, not absent. Admission marks the keys of every keyed derivation the build has, whether the runner computes it or not, so the keys whose inputs arrive while a derivation is off wait as dirty keys and are computed when it runs again. Keeping those keys preserves exactly which work to resume, including changes to old inputs. A status or telemetry sample counts pending keys and finds their oldest position in one pass over the queue. Its cost grows with the total number of pending keys, including paused work. A per-event derivation resumes from its saved position.

When a disabled producer has never been selected and every key uses a
stored input list, admission still marks its keys but omits the per-event
list entries. Before its first selection the writer begins maintaining the
lists and the runner fills them from live history, including untimed records.
Selection commits only after that fill. An interruption repeats idempotent
inserts. Later restores add their memberships through ordinary admission.
A previously selected producer keeps its lists current even while paused.
A direct comparison of an unselected producer also asks the writer to start
maintaining its lists for the rest of that daemon run. Even a ranged
comparison fills the whole list first. A switch repeats discovery because
the daemon could have restarted since the comparison.

Registration is validated at start. Unknown types, dependency cycles and unimplemented operations refuse to start the runner, naming the derivation and the reason. Derivations run in dependency order.

**Outputs of removed derivations are archived.** When the daemon starts, every registered derivation the build no longer has has its readings archived by one lifecycle operation (actor `sinex`), before new outputs are computed, and its registration ends with its saved position, dirty keys, refusals, stored inputs and recorded reads. This happens once: `undo` reverses the archive, and a later start leaves it reversed. A derivation turned off by configuration is still in the build and keeps its readings. Nothing is deleted.

## Reads outside a key's period

A keyed derivation reads outward until its semantic stop: a genuine gap, a matching closing transition, or the end of stored evidence.

- It records the ranges it read for each key, even empty ones ([recorded reads](#recorded-reads)). Any later insertion, change of time or scope, replacement or lifecycle transition intersecting those ranges marks the key dirty. The reading separately cites each input that contributed to it. A range alone cannot recover that choice when a reducer skipped a row or a past payload has been removed.

- There is no fixed lookback, neighbour count, day edge, event count or maximum duration. A polling horizon may stop periodic refresh, but it never makes a later closer irrelevant: a closer arriving a month late still changes the key.

The derivation, admission and the runner share one input request. A request
selects known original times in a half-open window, an unbounded population
that explicitly includes or excludes unknown times, or a range resolved from
live readings in the same snapshot. A range ending at the next observation
carries the derivation's evaluation time as its upper limit. Readers can share
identical requests within a snapshot. They resolve them again after changes.
Both bounds of a half-open window round up to stored microseconds.

A kind matches when the event type and every requested payload field match.
A literal field name always names a top-level key, even when it contains
slashes. Nested fields use a sequence of object keys. Repeated constraints all apply. A missing field differs from JSON
null. Objects must have the same fields regardless of order, arrays keep order
and repetitions, and integers differ from floating-point values. Several kinds
are alternatives. The same rules apply when finding the bounds of a read and
when filtering neighbours before a limit.

A key can also select context from the evidence in its primary window. The
runner reads that context in the same snapshot and combines both sets of
events in original time and commit order, once per event. Both stages record
their read spans. A bounded comparison or recomputation includes keys whose
recorded reads match a context event in the requested period even when no
supporting event starts there.

Some queries ask for a specified number of neighbouring events. A lookup
without a per-value limit reads each named kind in time order, backward
strictly before the start or forward from the end, including the end. It
applies the kind's payload filters and skips archived events before taking
the requested count. Only the results from each kind compete for the final
limit. The lookup has no fixed time horizon.

A per-value lookup groups by the complete non-null JSON value of its field
on window events of the requested types. The filters apply to the neighbours,
so a state can ask for its next different label on the same subject. A token
lifetime includes its last instant.

### Intervals that reach a window

An event of an interval kind lasts from its event time to an end its payload records. A window that reads such a kind by overlap gets the events that start inside it and the earlier ones that still reach its start, however long ago they began.

- **Interval kinds are declared once**, in the model: the event type, how its payload records the end, the payload field readers narrow the type by, when there is one (`state_kind` for `state.interval`), and the payload field that bounds an end left unknown, when there is one (`fenced_at` for `state.interval`). The end is a time field whose absence leaves the interval open, a time field whose absence makes the event an instant, a duration in nanoseconds, or the next report: a player's report (`player.changed`, narrowed by `player`) lasts until the same player's next report, strictly later, and at most the length it records as a whole number of microseconds from one to 366 days; the latest report of unknown length is open. A window names the interval kinds it reads by overlap; a kind it leaves out is read by its start only.
- **An interval reaches to its end, or to its bound when its end is unknown.** A bound is a time after which the state cannot have held. A fenced interval keeps its end unknown and reaches no window that starts after its fence: a unit run or a boot does not outlast the next boot of its host.
- **The store keeps how far every live interval reaches** when that is longer than an instant, changed in the transaction that changes the interval's liveness ([liveness](admission.md#liveness)), at microsecond precision with nanosecond durations rounded up. A player report that becomes live ends the same player's earlier report that still reaches its time, and one that leaves the live set gives that report its next end again. A query at an earlier read position computes the same ends from the reports live there.
- **The read visits what it returns.** Events that start in the window, and earlier intervals that reach its start, are found by index; intervals that ended or were fenced before the window, archived readings and history that holds none of them are not read.
- **A narrowed kind is read by its value.** A window that fixes the narrowing field (focus intervals only) reads only that value's intervals from the index; every other condition of the kind is checked on the fetched row. A reader names the values it uses: a window over the whole type is handed every open interval of every value, the open unit runs of the current boot among them.
- **An open interval reaches every later window.** An interval with neither a recorded end nor a bound is returned to each window that starts after it, whatever its age. So a derivation leaves an interval open only while stored evidence could still end or bound it; what nothing could ever close is not stored as an interval ([intervals](#intervals)).
- An event with no known time is never read by overlap.

Some keys depend on an entire group of touching or overlapping intervals.
The store follows both edges of the requested range through matching live
intervals until neither edge moves. For a wake day the read also includes
the next completed group, or runs to the evaluation clock while open.
Every sleep end in that group names a candidate wake, even when a later
end currently suppresses its output; each records the group it read.

### Keys read by their stored inputs

Events are reachable by kind and event time, by ID, by commit position and by record location; live intervals also by the time they span. No other payload field is an access path. A key that is a time window reads its inputs as a range of the kind and time index. A key selected by a payload field (one unit in one boot, one episode) would read the whole time range of its kinds and filter, on every recompute.

- A derivation declares, per key shape, that a key's inputs are exactly the events its key function names that key for. Admission computes those keys for every admitted, archived and restored input to mark them dirty, and for a declaring key also stores the key's membership in the same transaction.
- The runner reads a declaring key by its members and keeps the live readings. Object field order has no effect when matching a key. A membership outlives its event's archival, so a restore finds it; a replay's new reading is a new member.
- The key's query, when it has one, adds what no event names the key for: a neighbour of a rare kind, such as the boot records of its host. A query can count from the key's stored inputs: its range then runs from the first through the last of them.
- Recompute, comparison and the version switch add missing list entries for inputs they read. Run a whole-history operation when introducing a stored-input key shape on a database with prior inputs. No SQL repeats a key function.
- Recompute or comparison with a time range finds the keys named by live inputs that start in the range, including the lower bound and excluding the upper bound. Either bound can be omitted. An omitted bound is open, and an input of unknown time participates only in a whole-history request. The bounded read pages the kind and event time index. A key still reads its stored inputs from outside the range when computed. The recompute reply reports `inputs_read` for key discovery and `keys_marked` for the distinct keys queued.
- The declaration is per key shape because storing a key's membership costs storage per input.

### Recorded reads

An input can change a key its key function does not name: a key that read
it as a neighbour, as the closer of a state, as the next member of a chain,
or as part of a group. The runner records, with each key's outputs, every
span its reads covered, and admission marks the keys whose spans a changed
input touches. A derivation describes its reads once, as its query; nothing
restates them in reverse.

- **A read is a kind and a span** : the event type, the
  payload fields it was narrowed by, and the inclusive time span it covered,
  or unknown times. A plain window covers its range. A neighbour lookup
  covers the span from the window edge to the farthest neighbour returned,
  or the whole side when fewer were found; a lookup per value covers that
  value's side, narrowed by it, to its lifetime's bound. A chain covers the
  run through the nearest events outside it. A group of intervals covers
  the bounds it reached. A state day covers each observed scope back to its
  predecessor, and its closers forward to the last one read. A read up to
  the next boundary event covers the time before that boundary. An extent
  covers every event of its kinds.
- **A read by overlap matches the time an event reaches.** An interval kind
  touches a span when its start is at or before the span's end and the time
  it reaches, its declared end or bound, is at or after the span's start.
  An open interval reaches every later span.
  A report that lasts until the next report of its value ends where the
  next one starts, so admitting, archiving or restoring a report also
  counts as a change of the live report before it.
- **A read the clock cut short has no upper bound,** and when a stored event
  after the clock would extend it, the key stays pending until that event's
  time.
- **Admission replaces a key's reads with its outputs** in the transaction
  that commits them, for keys with and without outputs. A change of input
  then looks up the spans of its event type that contain its time, or meet
  its reach, through one range index, and checks narrowing fields against
  the payload it already holds.
- **Changes between a computation's snapshot and the writer lock** were
  matched against the key's previous reads. Admission checks them against
  the new reads before clearing marks. If those changes exceed one page, or
  a relevant input was archived and tombstoned after the snapshot and its
  payload is gone, the submitted keys stay dirty. A cited parent that left
  the live set disqualifies the whole key before admission, including its
  proposed changes to membership.
- **A derivation can owe a whole-history recompute**, as a pending
  operation an upgrade records when keys must record reads they lack. The
  runner settles it before its first pass, marking every key the
  derivation's live inputs name; the batch that marks the last keys ends the
  operation, and a recompute switch settles it too. Until then status
  reports the derivation's `pending_recomputes` and does not call it idle.
- **A read describes what the computation could see, so it is precise by
  construction:** a change outside every recorded span cannot change the
  key's result. Narrowing by payload containment may mark a key more often
  than needed, never less.

## Versions

A derivation is a selection and `replay` owns version work. `sinex derivation:NAME replay --dry-run` previews changes without
writing any request, run or trial. `sinex derivation:NAME replay --trial` explicitly
retains the comparison as `trial:ID`, queried through `trials`.
`sinex derivation:NAME replay --switch ID` consumes that trial, whatever inputs
arrived since it was made. Library comparisons keep their separate rating
meaning.

The derivations, with their document and OCR reader versions, are initialized once at daemon start and shared by execution, comparisons and status, so an available version identifies the reader actually running.

Every event records the producer version of the parser or derivation that made it ([producer versions](events.md#producer-versions-runs-and-manifests)). For derivations that version governs history as follows.

- **The selection is the version.** The store holds one selected version per derivation. A build that declares the selected version runs it, whichever build selected it: `recompute DERIVATION`, with or without a time range, marks its keys, and every key computes. The build that ran is recorded on each run's manifest, on each comparison and on the switch operation, never in the selection, so a deploy that changes no version changes no selection. A derivation's author changes its version when its outputs can change.
- **A new version is tried before it switches.** `replay --trial` runs the new version against the live outputs on real data and stores what would change (counts per key, examples, keys added and removed) as a comparison, leaving the selected outputs in place.
- **Examples are references.** A comparison outlives the readings it describes and is read with fewer grants than the producer computed with. The summary and saved examples identify the change, output kind, old event ID, and each side's class. When both sides exist they name changed top-level fields from the kind declaration. Producer keys, payload copies and hashes stay out of these examples. The same projection applies to earlier comparisons. Reading a comparison resolves each old output through the reader's visibility, so a guarded payload is withheld from a caller without the grant, and a tombstoned output has no payload. Switching is a separate, attributed operation recorded in the [operations log](lifecycle.md#operations-and-actors).
- **Each derivation declares what a switch does to history.** `recompute` replays its whole history through the dirty-key path, archiving the old outputs as a set with their chains; `keep_history` keeps outputs made by the old version and applies the new one from the switch onward. Readers see the producer version on every output, and an answer spanning outputs of several versions says so.
- **Nothing recomputes at daemon start.** A build carrying a new version computes only new and dirty keys with it, and answers spanning both versions disclose the mix. History is recomputed, for `recompute` derivations, only by the switch, after its compare. Status shows each derivation's pending switch and its compare result.
- **A changed setting is a new version.** A change to anything a derivation reads as configuration (a profile parameter, the logical-day boundary, a fusion rule file) is a version change of that derivation and follows the same rules. The version includes the zone name and day start, so a change to bundled zone rules alone requires identifying and recomputing affected dates explicitly.

`recompute --compare` stores a comparison ID tied to the build that made it, its declaration and its logical-day settings. A comparison is a trial of that build's code on the data as it stands, and it holds nothing still: capture and the runner continue while it runs.

- **Each key is compared in one snapshot.** The new version's outputs are computed from the key's inputs, and the key's stored outputs are read, in the same snapshot, so both sides saw the same inputs. Different keys are compared at different commit positions; the comparison records the positions it ran between.
- **A key behind its inputs is counted.** A key that was dirty in its snapshot has stored outputs older than its newest inputs, so its difference may come from those inputs and not from the version. Whole-history key discovery and per-event trials visit each live input once in original admission order. Production follows both admissions and restores. An input is behind if either admission or its latest restore is past the production cursor, including within a restore batch. Each trial page reads the cursor, inputs, input bytes and stored children in one snapshot, then releases it before computation. Such keys are compared like the others, and the comparison reports how many there were.
- Within each producer and compared input or key, pair outputs by event type and optional equivalence key, in occurrence order within each pair. A missing key is distinct from every explicit key.
- Per-event comparisons match prior unarchived outputs by exact parent membership; an output citing several inputs participates in each input's comparison.
- **A deterministic refusal counts as a tried input or key.** The trial continues and counts it in `keys`, in `behind` when applicable and in `refused`. It contributes no output differences, even when the prior version produced outputs. A successful empty result can still report removals. Trials leave accepted outputs, production positions and refusal records in place.
- The summary and stored comparison context report `refused` and up to five distinct safe diagnoses (`refusal_reasons`). The examples limit applies, with at least one diagnosis on refusal even at `--examples 0`. These diagnoses omit rejected values, keys and reader error text.
- An unavailable input or transient failure stops the trial without storing a comparison. A whole trial with deterministic refusals can select a version under the usual rules. A comparison that covered only a time range cannot.

`recompute DERIVATION --switch ID` consumes one full comparison that the running build made of the same declaration under the same settings. Inputs committed, archived or restored after the comparison do not refuse it, because no switch depends on them standing still:

- a keyed `recompute` switch marks dirty every key its inputs or stored outputs name, in the writer transaction that selects the version; admission marks the keys of whatever is committed from then on, so the selected version computes the whole history as it stands;
- a per-event `recompute` switch resets the saved position when it ends, so every input is read again;
- a `keep_history` switch preserves those chains and its read position and applies the version to what comes after.

The comparison's part in a switch is the trial. A rule that also required unchanged inputs would protect only the comparison's counts, and on a store that captures continuously it would refuse every switch of a derivation whose comparison takes longer than the gap between two of its inputs.

**A switch never leaves two versions live.** A `recompute` switch archives the output chains committed before the selection in bounded transactions, with live batches admitted between them. Until the last of them the switch has no result, every key of the derivation and the keys the archive dirties are held, and a per-event derivation keeps its read position, so no key is recomputed while outputs of the replaced version are live. A daemon stopped in between finishes the switch when its runner starts, before its first pass. Status lists unfinished switches. A switch that cannot finish holds its derivation until `sinexd admin abandon-switch DERIVATION`, run with the daemon stopped, closes it as stopped early; the previous outputs it had not archived stay live until their keys are recomputed.

The switch records the caller, comparison and build. `status` lists selected and available versions: a derivation whose selected version differs from the running one has a pending switch, and one that never ran has none selected. Runs record the full source commit and dirty flag, and a build lacking that identity refuses to run producers.

Stored products disclose the producers that made their selected inputs and ancestors,
grouped by source, run manifest and build, and material parser version. A shared
daemon run does not replace a source parser's version. Missing historical run or
manifest metadata remains an explicit null entry with its event count.

## Identity of derived records

- A derived record's key is computed from its parents' keys or offsets plus its window or scope; never from the producer version, event IDs, commit order or text alone. Typed opaque fields are encoded as tuples, never joined by punctuation. (Record keys in general: [identity](events.md#identity).)
- A new version's output for the same key is a new reading of the same record; the previous reading is its history.
- Request-made derived events (a recipe answer, a kept query result, a finding produced for a question) are keyed `query:<hash>` over the question in canonical form plus its resolved read context, and recompute like any keyed aggregate.
- Ties break by stable keys: material digest, record offset, output index or source record key, then genuine source order where the source records one. Never commit order, arrival order or event ID, all of which replay changes.
- A late first member, bridge, split or merge can change keys. Every affected group is recomputed and its full set replaced. No alias redirects an old group to an arbitrarily chosen new one: a current query may return several replacement groups, and an exact citation of the old reading stays historical.

## Refused inputs

A deterministic payload failure stops that input or complete key, rather than
stopping the daemon or treating its result as an empty output set. Every
admission content refusal counts: invalid data, a violated constraint, a
sealed class over an unsealed derived payload, a refused citation. Stored
bytes that fail their digest refuse the input that reads them; an unreadable
store stays retryable. A key the current version cannot decode is refused
when this version wrote outputs under it; under a key only earlier versions
wrote, it is an obsolete key shape whose outputs are archived. Other inputs
continue, and a refused key keeps its previous accepted products. Status reports
the producer, current refusal count and a diagnosis without rejected values.
Per-event progress advances only after its refusal is durable. Restart does not
repeat unchanged failed work.

New relevant input re-enables a keyed computation. Explicit recompute retries
failed keys even at the same input position; selecting a compared recompute
version also clears refusals and replays its population. A keep-history switch
preserves them. Archiving a per-event input removes its current diagnosis.
Temporary reads and database failures remain retryable and do not create terminal
refusals or advance past an unhandled input.

## Derivations and the lifecycle

The states, archive, restore, replay and tombstone are defined in [the lifecycle](lifecycle.md); what they mean for derived outputs:

- **Whole chains move together.** When an input is archived for any reason (replay, a newer reading, a version switch, the operator's archive), every output that cites it is archived in the same transaction ([whole chains](lifecycle.md#whole-chains-move-together)). No live output cites an archived or tombstoned event.
- **Keyed aggregates re-derive.** Archiving one input of a keyed aggregate (a day's figures, an episode, a fused group) archives the aggregate and marks its key dirty; the derivation then produces a new reading from what remains live. A keyed output whose inputs are unchanged is re-admitted as a new reading over live parents, never kept over archived ones.
- **Per-event outputs check their parent at admission.** An output whose parent was archived while it was being computed is refused by admission, and its key is dirtied again.
- **Restore re-derives.** Restoring a chain whose root is a keyed aggregate restores nothing stored: its keys are marked dirty and recompute from what is live, once, after the restore's last batch.
- **Tombstoned events are never parents.** A derivation never selects a tombstoned event; a new reading of the same record, by replay or re-import, is an input like any other.
- Derived subtrees replay like anything else ([replay](lifecycle.md#replay)).

## Time

- **Derived event time is the derivation's to declare.** Each derivation defines its outputs' `ts_orig` from its inputs, never "now". A pure mapping keeps its parent's time quality, unknown included. Processing time stays separate ([time](events.md#time)).
- **One logical day.** Every day-grain product uses the one logical-day setting shared with Polylogue ([`DaySetting`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/query-language/README.md); key and default in [operations](operations.md#logical-day)). Day- and hour-grain records state the boundary and zone they were cut with. Changing the setting is a version change of every day-grain derivation and recomputes them all under the one new setting.
- **Periods are half-open UTC instants.** The two instances of a repeated autumn hour are distinct periods; a nonexistent spring hour is not invented. Civil hours also stop at the logical-day boundary and at offset changes. For a day starting at 04:30, 04:00–04:30 belongs to the preceding day and 04:30–05:00 to the new one. An interval crossing the cut contributes only its overlap to each side. A point on the cut belongs to the new period.
- **The wake view sits beside the logical day.** `day.wake` events ([rest and the wake view](higher-layer.md#rest-and-the-wake-view)) let Today, the brief and narratives offer "since you woke" and a wake-to-wake view. They never redefine the logical day, never partition calculation and never change `group by day`. The logical day is shown first; the wake view is offered beside it.
- Malformed durations are parse failures. When a stored command has a negative duration, shell-session grouping treats it as a point at its recorded start; it does not move the session end backward.

## The common payload contract

Every stored output carries:

- a registered typed payload and its key;
- three clocks, source and producer version;
- its [ordered parent IDs](admission.md#postgresql-and-timescaledb), complete across per-event and keyed outputs. Multiple readings can refer to the same stored sequence. A lifecycle walk finds every output citing an input, including older revisions, without replaying a producer.
- coverage where the output is a measure: which sources could observe, over which interval, in which state (`observed`, `partial`, `recorded_unknown_coverage`, or `missing` with a reason);
- for a profile-driven output, the profile name and version and its effective parameters;
- `provisional: true` on a provisional value while a trailing window may still change.

Counts are checked non-negative integers; durations are integer nanoseconds; overflow is an explicit failure, never saturation. Lists without semantic order are sorted and deduplicated. References in payloads complement parent links and never replace them. A product with no event parent (an empty or not-estimable answer) cites the request material that asked for it, never a fabricated parent.

## Fusion

Fusion joins readings of the same occurrence seen by several sources, for a source family whose definition is written. It is a derived layer over source records, which stay live. The base case is separate records with no fusion: where no family is defined, consumers read each source's records directly and say that counts across sources are per source.

Handling may differ per family, because no single rule is right for every pair of sources. Fusing one shell command seen through zsh history, Atuin, Kitty and other sources into one derived layer is the motivating use.

### Records, sources and association

Five things are kept apart:

| Thing | What it is |
|---|---|
| source record | evidence, as one source saw it |
| reading | an interpretation of a source record ([records and readings](events.md#records-and-readings)) |
| association | a proposal that records from different sources concern the same occurrence |
| resolved output | an association represented under a stated policy (a fused record) |
| count | outputs counted under a declared unit and scope |

- **Within one source**, a record's source record key recognises the same record seen again, and a newer changed reading replaces the live one through [replay](lifecycle.md#replay). That is admission's work, not fusion's.
- **Across sources**, readings never replace each other. Two readings of one field-keyed record from different sources or export families (a calendar event in two exports, a contact in two accounts) are separate records unless a defined family groups them.
- A family gets association only once its definition is written: what counts as one item, the scope that keeps hosts and accounts apart, exact shared identifiers first, and time-window matching only where nothing better exists, labelled as inference. Where capture can carry a shared token (one execution ID seen by both the shell and the terminal), capture it instead of matching.
- Matches do not chain: A~B and B~C does not make A~C. A resolved output's key identifies its group under its policy, not a lasting occurrence.
- Association is idempotent: recomputing it over the same live records and duplicate decisions gives the same groups.

### What fusion is not

- **It is not deduplication.** Every member stays live and is named as a parent of the fused record; nothing is suppressed. Suppressing a byte-identical re-read is [admission's](admission.md) job.
- **It never merges AI sessions.** Polylogue sends resolved session objects ([primary mode](https://github.com/Sinity/polylogue/blob/master/docs/primary-mode.md)).

### Rules are data

- Rules live in a declaration file over a closed set of strategies:
  - **window**: match within a declared time window, closest first;
  - **fallback**: a wider window, accepted only when the match is unique;
  - **absorb**: a refresh from the same observer extends a span instead of starting a new one;
  - **identity extractors**: exact shared identifiers in a declared namespace.
- The file is `crates/sinex-derivations/src/fusion/families.json`, built into the daemon. Each family declares its members in preference order (an event type and, where several sources write that type, the one source it reads), the payload fields each member supplies under the fused kind's field names with an optional normalisation (`trim`, `non_empty`, `before_colon`), the identifier namespaces each member carries, its scope fields, its match fields, its windows, and whether agents' duplicate decisions govern.
- A family whose identity alone decides declares the fields its keys are made of and how far apart in time its copies are expected to be; its key reads every copy of that identity whatever its time. Every other family is keyed by the hour its groups start in.
- The file may hold only families with a written definition, each writing the fused kind its definition names. It is validated against the kind registry at start; an invalid or undefined family refuses to start the daemon, naming the family and the reason.
- Each family's version covers its declared version and its declaration's text, so a rule change is a [version change](#versions) of that family only.

### Matching

- Exact shared identifiers in the declared namespace win over time.
- A fused group holds at most one observation per source. Scope (host, seat, desktop, browser profile, account) partitions matching: two hosts or two desktops never match through time alone.
- Normalisation never merges different meanings: whitespace inside quotes is significant in commands; distinct clipboard selections stay distinct; equal notification text alone never collapses repeated notifications; a missing Message-ID never makes all such mail one message.
- Repeated records from one observer are distinct unless an absorb rule establishes continuity.
- An unmatched observation stays a source record only; there are no one-member fused records. A consumer of a fused family reads the fused records plus the family's unmatched source records, and counts each occurrence once.
- Unknown-time observations stay queryable and are ineligible for time matching.
- Unbounded spans use [overlap reads](#reads-outside-a-keys-period), not a fixed margin.

### Basis, ambiguity and duplicate decisions

Ambiguity is never silently resolved; the operator decides what a rule cannot.

- **A fused record is the association record.** It cites every member by its stable record citation (never a reading ID: a native ID, the record's source record key, or its location when it has no key) with how it joined (`lead`, `identifier` with its namespace, `window` or `fallback` or `absorb` with the time distance, or `decision` with its author), and records its basis: `identifier` (an exact shared ID), `rule` (a strategy matched) or `operator` (a duplicate decision decided it); plus `ambiguous: n` when it chose among n candidates, the citations of the competitors, and the family's version.
- **Considered pairs** are `fusion.considered_pair` events, written by the fusion pass with its fused records in the same batch, so they move with them: every pair a choice among several candidates touched, and every pair a duplicate decision names. A row holds the pair's record citations, their sources, the strategy, the candidate count, the time distance, whether the pair is joined, and the decision state (`undecided`, `same`, `distinct`, with its author, plus standing decisions that do not govern). They are queryable as the `duplicates` alias. A governing decision's readings are parents of the considered pair it decides and of the fused record whose members it joined, beside the observations; a decision supplies no clock.
- Status counts these figures by access class, kept current by every lifecycle transition.
- **`same A B` and `distinct A B` are duplicate decisions**, authored records: a request material plus a `curation.duplicate` event, the one `duplicate` kind the library's duplicate review also writes. It carries the authored-record header (root, revision, author, channel, time, `revises`, `withdraws`), the pair by record citation, and the decision, and follows the shared authored-record rules: current revisions by the descendant rule, and one uniqueness slot per unordered pair and author, so a caller's next decision on a pair revises its current one. Nothing is replaced by write order or time; an author whose current decisions on a pair disagree has no standing decision until one revision revises both. Because decisions cite records rather than readings, a decision survives replay of either side and changes to the rules, and it never archives a member. `same` is refused for records of different scopes, and a decision for records farther apart than one fusion key reads (its window plus twice its fallback) or, for a family keyed by identity, of different identities.
- **`withdraw-decision A B`** writes a withdrawal record that withdraws the caller's current decision on the pair; fusion then decides the pair by its rules again.
- **The operator's decisions govern.** Agents' decisions are recorded with their evidence and shown in `duplicates`; they govern only for families whose declaration admits agent decisions, and only when they agree. The [caller contract](interfaces.md#callers) defines who can record a decision.
- Status reports ambiguity per family: undecided pairs, decided pairs, and fused records with `ambiguous > 1`.

### The fused kinds

Two families are defined and built (default; open operator question):

| Output | Inputs | Content |
|---|---|---|
| `command.fused` | the shell integration's `command.reported`, Atuin's rows, the shells' history files, and kitty's `cmd_end` reports holding a token; other history databases join only when defined against their sources | exact command text after outer trimming, host, start, optional cwd, session, duration, exit and execution token, members with how each joined, basis, all parents |
| `mail.fused` | Gmail, IMAP, Maildir, mbox and Outlook copies of one account | account, Message-ID, headers, labels, members with how each joined, basis |

- **Commands** are scoped by host. The shell integration Sinex ships makes one execution token (a UUIDv7 of the command's start) per command; its report and kitty's record of the command's end both carry it, so they join by identifier (namespace `execution`) whatever their time distance, within the token's lifetime from its creation to the end the report records, widened by the family's window. Kitty's records join only by token, never by time, and never count as a command of their own: one without a token is not a command occurrence, and one whose report is lost leaves the command to the Atuin row. A record of a command's end is timed at the end while the fused record is timed at the start, so a consumer reading the later window would otherwise count the command twice. The report also records the Atuin row started for the execution, which joins it by identifier (namespace `atuin`) within one key's reach. Otherwise commands match closest first within 2 s, and within 60 s only when the match is unique. A command's hour is the hour of its first start.
- **Mail** is scoped by account and keyed by account and Message-ID: copies join by Message-ID within the account whatever dates their stores give them; no Date-header agreement is required. Consumers read a day beyond their period for mail.
- Every other family is built once it is defined against its sources. Until then window focus, page visits, media plays, clipboard copies and notifications are separate source records.

## Intervals

State intervals are `state.interval` events from two derivations. `state.intervals` holds the declared rules for adjacent transitions and observed spans, and the machine's boots and sleeps, keyed by state and day. `unit.intervals` holds the runs of systemd units, keyed by unit scope, because a unit's starts and stops are selected by the unit and not by a time window.

- An interval carries a stable start-record key, state kind, subject, start, optional end, labels and attributes, and **every transition whose fields affect it as a parent**, including same-state refreshes that changed a label.
- For desktop rules, a field-keyed start identifies its interval by the source, event type and equivalence key. Distinct field keys can share a material location. A keyless start keeps its material, byte offset and output index in the interval identity.
- Each boundary records its exact supporting parent and inherited time quality. `started_at_evidence` identifies the opening transition, and the event's `ts_orig` keeps that transition's quality. `ended_at_evidence` identifies either the closing transition or the source span's observed end. A same-state label refresh remains a parent without becoming a boundary witness. An open end or boot fence has no end evidence. A span clipped to the computation time has no observed-end evidence until it reaches its recorded end. Older payloads without these fields remain readable with unrecorded boundary support; no parent or time quality is inferred for them. New evidence changes the reading, not the interval's start-record identity or ordering.
- Scope is the observation's original host and session; systemd units add boot, manager and unit. The host that ran the derivation never supplies missing observation scope.
- **A record that names no scope opens no interval.** A focus or workspace change is ended by the next one in its scope, a unit start by a stop of its unit or a boot of its host, a boot or sleep by a later record of its host. A record that names none of these can be matched to nothing, so its end could never be learned: an interval for it would stay open for good, be listed as current by `now` and reach every later window. The record itself is what was observed, and stays queryable as its own event. An observed span carries its own end and needs no scope. Records an earlier parser wrote without a scope gain their intervals when their material is replayed by a parser that supplies it.
- A next different focus or workspace closes the previous interval in its scope. A matching unit stop closes only that unit; a repeated start closes the previous run as a restart; a stop without a start invents no interval; a boot boundary stops a stop from closing a previous boot's unit. A boot fence records `fenced_at` while leaving `ended_at` unknown, so it bounds the earlier state without claiming uptime until the new boot. Fenced intervals are absent from `now`; their unknown duration remains null.
- A unit's key is its scope: host, boot, manager, user and unit. Every unit rule is between events of one scope, so a start or stop dirties exactly that key, whatever day its run began on, and the key holds all of the unit's runs in the boot. The key reads its [stored inputs](#keys-read-by-their-stored-inputs) and the boots of its host from its first run through the first boot after its last.
- The next boot therefore marks each key whose last run is still open, and fences that run; a fenced or closed run read a boot after it, so a later boot leaves it alone. A unit record that names no host has no key.
- A run whose end the journal does not record ([sources](sources.md)) stays open until that fence: nothing stored says when it ended, and it may still be running, so no end is made up for it. Until then it costs nothing to keep: only a boot of its host marks it, and only a reader that asks for unit runs is handed it.
- A boot or sleep day reads its host's records until the next boot. A fenced interval was read to the boot that fenced it, so a later boot does not revisit the days of earlier boots.
- Genuine suspend or hibernate cuts open desktop intervals; resume alone does not establish a new focus. Transitions come from the source's typed journal and logind events, never from log text containing "Started".
- Equal-time transitions order by recorded sequence, then stable record evidence.
- The `intervals` and `now` query aliases show an open end as unknown and the evidence's age separately.
- Every presence span updates the presence intervals for its starting day. An AFK report also searches for earlier focus and workspace intervals it may close in the same scope.
- A day with an open desktop interval read its scope's closers to the end
  of stored evidence, so the next transition of that state marks it; an
  unrelated state does not. An open suspend's read is cut by the clock and
  stays pending until a stored resume after the clock becomes visible.
- A presence span with an observed end after the computation time ends at
  that current time, or at its start if later. Its day is pending until the
  earliest pending observed end. Each refresh restores the boundary
  evidence for completed spans and schedules the next deadline.
- ActivityWatch strips spinner glyphs from each row in its parser. The ActivityWatch window derivation coalesces adjacent current window readings up to the watcher’s three-second polling gap and cites the contributing rows. The focus and activity derivations consume those spans.

The first observation of a later day may be only a refresh and have no
output of its own. That day read back to its scope's predecessor, so a
transition or interruption between them marks it, even across empty days;
from that next observation onward the predecessor is independent of the
change.

**Scope and order are shared.** The reader and the fold interpret scope, subject and record order identically. Scope is the first string `scope` or `bucket`, including an empty string; a transition with neither selects no scope. Focus uses a nonempty window ID or `class:` plus the class; workspace uses `workspace:` plus the first non-null ID or name. Missing subjects never count as same-state refreshes. At equal times, reading order comes first, then source, event type and record key, then the source-record fingerprint and record coordinates; a material UUID's timestamp supplies no reading order.

**AFK and suspend follow the captured scope.** A suspend ends each open state whose latest observation so far names that host, and only a string names a host. A same-subject refresh can introduce, change or clear the host for later suspends, and a host change is a cited refresh even when the label stays the same; no later record can supply a host for an earlier suspend.

**A desktop transition is fetched once.** The bounded reader carries the record through the fold. A shared closer and an observation that both closes and opens an interval enter the result once. Consecutive refreshes with identical label inputs, attributes and routing cannot change the interval or become a parent. Every actual title change remains visible in its evidence, including changes to a leading glyph. Each scope depends on transitions and AFK reports through its own first closer, including every tie at that time. A suspend can end a run on any host it names after the boundary or the one it carried across it. A late host change itself dirties the scope, so a newly eligible suspend is found on the next read.

**Reads have no lookback cutoff.** Proving that a scope has no predecessor can require checking every earlier payload of the selected kinds. Every refresh through the first real closer stays in reach, including stored evidence whose clock is later than the runner's. Start records, changed attributes and closing records are interval parents, so replay and the lifecycle use the same records and no separate state archive is needed.

## Terminal screen text

A cast can repaint the same row many times. Search should find the visible text once for each change, including text that scrolls off the top or disappears with an alternate screen. Read events in recording sequence, even when the clock is unknown or two instants compare equal. Stop at a missing event until the sequence is complete. A recording followed from the middle starts with the accepted suffix.

A search row spans physical rows only where printing actually wrapped at
the margin. An identifier stays searchable across that wrap, including
when its start scrolls into primary history. Filling the last column alone
does not join the next row. A carriage return and line feed after that
column leave two independent rows. Rewriting the margin removes its link.

Each changed row cites the readings that painted its surviving characters, the change that made it visible and the header when present. Preserve the distinction between a terminal reporting text and a user typing it. Graphics and control strings contribute no searchable words, even when a string crosses event boundaries.

Screen derivation version 2 honors synchronized output (DEC private mode
2026). Record boundaries inside an update do not publish text. The closing
control presents new scrollback and then the active buffer, even if another
update starts in the same record. As in Kitty, line feed, wrapping, index
and scroll up preserve outgoing rows on the primary buffer when the region
starts at the top, even with a lower margin. Line deletion, reverse scroll,
a nonzero top margin and the alternate buffer produce no history. A line
already published unchanged does not publish again when it scrolls out.
Erasing the display leaves scrollback intact. In Kitty, erasing saved lines
also clears the active display. On the primary buffer that discards pending
history. A blank continuation still separates history from the next hard line.
A presented clear ends a row's previous value without adding
an empty search hit. Repainting the same text after that clear counts again.

As in Kitty, another begin does not renew the two-second hold. The first
record observed more than two seconds later in cast time presents the
pending display before its own changes. Resize presents the resized buffer,
soft reset releases the hold and hard reset discards the pending display.
Without evidence of completion or elapsed time the last update stays
pending. A later record resumes it by replay, independent of wall time.

Citations identify contributors, including the opening and presenting
records. A display inherits at least the highest privacy class of the
output and resize records through that point, since even an earlier cursor
move can affect later text. Reconstruct the display from the header and
the entire contiguous recording prefix through the named sequence and
change. The contributor list alone cannot reproduce cursor or parser state.
A headerless suffix uses default geometry and cannot establish earlier state.
Raw cast records remain available independently of this projection.

## Documents and tags

### Documents and citable chunks

- `document.parsed` and `document.chunk` derive from admitted note text, extracted document text (`document.text` over stored bytes: PDF pages, plain text, Markdown, HTML, DOCX, ODT) and captured terminal output. DOCX and ODT text is read from the archive member in pieces, never decompressed whole into memory; the PDF reader may run for a minute plus ten seconds per MiB of the document, after which it is stopped and that document is a failed input. A command with no captured output produces no chunks.
- JSON, JSONL, NDJSON, CSV and TSV are structured data, not generic document text. Library capture keeps their bytes and typed copy facts; document extraction excludes them before fetching content, including older copies labeled `text/plain`. The document reader version changes through the usual compare/switch operation, which withdraws obsolete generic readings before replay.
- Computation reads the stored record, never the original path; a moved or vanished file changes nothing. A library copy's bytes are its content-store blob; a captured document's bytes are its member of the directory capture its record cites. A removal has no text. A located document remains outside the search read model because its file bytes were never captured. Query `events where event_type = document.no_text` for the parent and reason when a document produced no searchable text. The reasons distinguish a located document, structured data excluded before reading, an unsupported archive, an empty text extraction and a PDF without extractable text. The last case does not establish whether a page is blank or contains graphics. A failed read remains a derivation failure. Unrelated media such as video produce neither `document.text` nor `document.no_text`.
- Document metadata: stable record and part identity, format, title, parsed front matter and its status, wikilinks, text length, body range, chunk count, optional source time.
- A chunk holds its record, part, index, complete text, and `(input field, byte start, byte end)` on UTF-8 boundaries, with `input[field][start..end]` equal to the chunk. For converted documents a range addresses the extracted text or a page, never fictional source offsets; page or region references are added where the extractor supplies them.
- Chunk sizes are partition targets, never input ceilings: output beyond 4 MiB is complete, and every non-whitespace character is represented in some chunk.
- Invalid front matter keeps the text with its diagnostic; an empty document has metadata and zero chunks; an unsupported or encrypted input is a typed failure whose bytes stay readable. A document that shrinks from ten chunks to two leaves two live chunks.
- Text and chunks are searchable through the query language and its declared `search` ([query](query.md)). There is no second document index.

### Declared tags and classifications

- `tag.applied` has identity `(tag, stable target record)`, the target's admission identity: its equivalence key, else its location, so records sharing a native ID under different keys keep separate tags, and carries the matching event type, the sorted IDs of every matching rule, inherited time and a direct target parent. Every matching tag and every matching reason is kept.
- Tag rules are data: event type, exact metadata source, JSON-pointer field conditions, the real final-component file extension and MIME type. Removing the last rule that produced a tag removes the tag.
- Tags on events, the operator's [library tags](library.md) and inferred classifications are different records with explicit authorship.
- A classification names its label set, method and version. An unmatched item is classified `unknown`; classified time reports classified, total and unknown seconds. No label ships without its construct declaration ([principles](#principles)).

### Window-title classification

The opt-in `tag.applier` derivation classifies window focus records by the
rules in `services.sinex.tags`, also read from `tags` in the sources JSON
configuration. ActivityWatch’s derived `window.span` events carry `app` and `title`;
the compositor's focus intervals are `state.interval` records with
`state_kind = "desktop.focus"` and the window in `attributes.class` and
`attributes.title`. A rule names one event type, so classifying both sources
takes a rule for each. It applies the same rules to other registered event
types.

| Field | Meaning |
| --- | --- |
| `tag` | The label to assign |
| `event_type` | The registered event type to read |
| `source` | Optional exact producer name |
| `enabled` | Whether this declaration participates; defaults to true |
| `when` | Conditions that must all match, or absent to match the whole type |
| `when[].field` | A JSON pointer into the payload, such as `/app` or `/title` |
| `is` | Exact JSON value equality |
| `contains`, `starts_with`, `ends_with` | Literal text comparisons, with both sides lowercased |
| `exists` | Present and not null, or absent or null |

For example, these rules label a recorded editor window:

```nix
services.sinex.derivations."tag.applier".enable = true;
services.sinex.tags = [{
  tag = "editor";
  event_type = "window.span";
  when = [
    { field = "/app"; is = "kitty"; }
    { field = "/title"; contains = "nvim"; }
  ];
}];
```

A missing title cannot match a text comparison. A non-string value does not
match a text comparison. Multiple rules assigning one label produce one
assignment listing every matching declaration in `rules`; other labels stay
separate. Unmatched text has no classification and remains queryable as the
original focus. There are no inferred projects, regular expressions or model
calls. The default rule list is empty.

Each `tag.applied` event names the input record, label, matching rules and
original time, with the input reading as parent and the same class and time
quality. Unknown time stays unknown. Rule order has no effect. A changed
rule list changes the producer version. New and dirty inputs use it; existing
history stays selected until a `replay --trial` of `tag.applier` is followed by
`replay --switch` of that trial ([versions](#versions)). The switch archives the old
assignments and their chains, then reprocesses inputs through the usual
per-event runner, including when no rule matches any more.
Hiding or replacing an input removes its per-event outputs; unhiding it
computes them again. Assignments use the query language.

The input fields of a `window.span` are `bucket`, `span_id`, `started_at`,
`ended_at`, `app`, `title`, `host` and `scope`; rules inspect the payload
fields they name, and a rule over compositor focus names
`/attributes/class` and `/attributes/title`. Output fields are `tag`, `record` (the typed source, kind and input
record identity), `event_type`, `rules` and `at`. The event envelope supplies
the exact parent reading, producer version, class and time quality.

For these worked examples, A, B and C name declarations for explanation; they
are not configuration fields:

| Declaration | Conditions | Tag |
| --- | --- | --- |
| A | `app is "kitty"` and `title contains "nvim"` | `editor` |
| B | `title ends_with ".rs"` | `rust` |
| C | `title contains "notes"` | `editor` |

| Recorded input | Expected result |
| --- | --- |
| `app="kitty", title="nvim main.rs"` | Two assignments: `editor` citing A, and `rust` citing B |
| `app="kitty", title="nvim notes.rs"` | Two assignments: one `editor` citing both A and C, and `rust` citing B |
| `app="browser", title="Documentation"` | Unmatched: no `tag.applied` output; the original focus remains queryable |
| `app="kitty", title=null` | Unmatched: no text condition succeeds |

All matching declarations contribute; there is no first-match precedence.
Reversing A, B and C changes neither assignments nor the producer version.
Removing C changes that version. After a full comparison and switch,
`app="browser", title="notes"` loses its old `editor` assignment while its
original focus and archived assignment remain citable.

## Model features

### Off by default

Derivations that call a model provider are off (default; open operator question). No provider is constructed or probed at start, no weights are downloaded, and no request is made.

They stay off until the features are redesigned purpose first: search ranking, OCR beyond the local engine, speech transcription with speaker separation, model-written [narratives](higher-layer.md#narratives) and the [narrative corpus](higher-layer.md#the-narrative-corpus), classification, episode labels, and [model suggestions](higher-layer.md#model-suggestions). The decided inputs to that design:

- Cloud processing is acceptable on privacy; cost, latency and capability decide between providers.
- Cost is an operating setting, not a design driver or a condition for turning a feature on.
- Local models are first-class providers.
- What reaches a provider follows the same [privacy](privacy.md) output rules as every other caller; there is no separate model allowlist.

### Local OCR

Local OCR runs. It calls no provider and spends nothing, so the off switch above does not cover it.

- It is a deterministic-tool derivation of `screen.text` from stored frames, and runs by default when the engine is installed. Its producer version includes the engine, the engine's version and the configured languages (`screen_text.languages`, the operator's languages in the engine's names; default `eng`).
- The engine runs in its own process group under the document reader's policy: a minute plus ten seconds per MiB of the still. At that deadline, or at daemon shutdown, the group is stopped and reaped and the segment is a failed input under the ordinary retry rules; a failed run never reads as empty text.
- `screen.text` is searchable.
- An observed window tree produces searchable `accessibility.text` in tree order, with the window, observation time and original tree as its source. Node text is preserved, separated by newlines. Zero text nodes means no text was supplied. A traversal limit is reported even when some text was read. Focus labels and change notifications do not establish document contents. Only accessibility text associated with the frame itself can take precedence over that frame’s OCR.
- One segment has one shown `screen.text` reading. Captured accessibility text, including observed empty text, takes precedence; an explicitly selected and validated recorded OCR binding comes next, followed by the configured local engine. Ambiguous requested bindings report unavailable until selected rather than choosing a reading by arrival time.
- A versioned screen reading distinguishes available text (`Some("")` is observed empty) from typed unavailable status with no text, regions or effect claims. A new unavailable reading replaces stale text under the same segment key. Historical positive readings remain available historical evidence. Requested missing or archived target references are unavailable status, not verified evidence or fabricated parents.

### The contract every model output follows

- **Every model output is a stored derived event** over admitted inputs, with provider, model and revision, prompt, rubric and settings version, exact input hash, output hash, request identity and target parents. Raw requests, responses and receipts are recorded as materials before interpretation where the protocol permits. No model output exists that is not stored this way.
- **Replay reuses recorded effects.** A new model or new settings is a new version, compared before it switches ([versions](#versions)), never a silent re-call.
- **A deterministic baseline ships first** for every model step. A model variant is enabled only after it beats the baseline on its evaluation with zero unsupported claims.
- **Indexes over model outputs** (vector indexes) are rebuildable consumers of stored results; there is no external vector service.
- **Retries are exact.** A partial batch retries only failed or unrecorded inputs; rate limits and cancellation keep retry state; a call that succeeded but was not recorded is uncertain and uses provider idempotency where supported.

| Operation | Stored result and validation |
|---|---|
| Embedding | `text.embedding`: stable input record, provider, model and revision, input and settings hashes, dimensions, complete finite vector; count, dimension and identity checked. Polylogue's session vectors are reused through its events, never bought twice |
| Speech transcription | segments with text, language if known, speaker label with the separation method, bounds relative to the stored audio and their absolute-time quality; the audio itself is always kept; segments beyond the audio are refused |
| OCR by a provider | enriches `screen.text` with regions and frame identity; geometry validated |
| Classification and labels | values from a recorded vocabulary, evidence spans, method and abstention; out-of-vocabulary labels refused; inferred and unchecked until evaluated |
| Narratives and summaries | the [narrative contract](higher-layer.md#narratives) |

### Supplied embeddings

**Embeddings rank; they never filter.** Once embeddings are on, Sinex search may combine a stored similarity as a ranking term over the filtered set (`similar:`); it never removes a row the filters selected.

Supplied `embedding.supplied` events cite their target reading as a parent. The deterministic `text.embeddings` derivation validates the supplied event's identity fields, BLAKE3 digest encoding, provider/model/revision/settings/dimension space, finite components and exact count, then stores a complete `text.embedding` with the supplied event as its parent. This path constructs no provider and rereads no purchased embedding. Source replacement archives the old embedding before recomputation.

The embedding read model indexes each supported space and dimension and is rebuilt from the stored events, which keep the original components. Each row states indexed, exact, fallback or unavailable coverage and its reason; an index limit chooses a fallback and never truncates the stored vector. Tombstoning removes the copied vectors in the same transaction.

`similar:sinex:ev/<embedding-id>` reuses that exact supplied embedding under the reader's grants and read position. Similarity scores every filtered row, using the best compatible chunk where several are present. Rows without a compatible vector retain unknown rank. The approximate index supplies candidates for optimization, while query membership and exact fallback remain independent of its recall. Model-driven text-to-vector requests remain disabled.

## Performance

Targets are stated as hardware-independent figures (rows read per key, invalidated keys per input, outputs and parents per input, WAL bytes per derived event, peak memory per key, lag per stage) plus absolute rates on the machine that runs them. They are measured as paired runs of the devkit bench ([benchmarks](testing.md#benchmarks)); no test asserts elapsed time. The running daemon's telemetry samples carry each derivation's keys, inputs, outputs and read, compute and write seconds since the previous sample ([status](interfaces.md)).

| Concern | Target |
|---|---|
| Live derived path | at the admission target's source mix ([pipelines](architecture.md#pipeline)) the derived backlog reaches a steady state; provisional updates appear within 2 s of admitted evidence when the runner is caught up; semantic waiting is reported apart from compute lag |
| Fusion | sub-quadratic in dense repeated-identity windows, with candidates grouped by scoped identity; measured at 1k, 10k and 100k observations; no candidate or event limit changes an answer |
| Documents | 4 MiB-plus and 100 MiB inputs are complete with range equality; extraction and chunking measured apart; a resource failure is explicit and retryable, never a successful prefix |
| Long history | full, incremental, reversed and late worlds agree beyond 10,000 windows, 1,024 units, 64 refresh neighbours and a closer a month late; unrelated keys are not recomputed |
| Disabled providers | zero provider setup, probes and calls on every path |
