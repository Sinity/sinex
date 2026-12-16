# Vocabulary

Each concept and its one name, with a one-line meaning. Code, SQL, wire keys,
error text, comments and docs use these names. The values of closed sets
(kinds, sources, tables, settings) are in their declarations and the
generated [catalog](../nix/catalog.json); the shared mechanics (blob, segment, extent,
day setting, operation, failure kind, deadline class) are named in common's
[vocabulary](https://github.com/Sinity/polylogue-sinex-common/blob/master/docs/vocabulary.md)
(including reference, locator, selector, authored record, current, order key, answer,
envelope, section status, value state, seen mark, transform, order relation, coverage
state, delivery, outcome, decision function, attention, inhibition, lane and series row).

## Capture

- **source**: a named kind of record Sinex reads, `<area>.<name>` (`terminal.atuin-history`), with one declaration holding its parser, its kinds and its settings ([sources](sources.md#one-declaration-per-source)).
- **source family**: a group of sources about one domain (shell, browsers, mail …) whose fidelity requirements are stated together ([source families](source-families.md)).
- **input**: something Sinex observes repeatedly: a file, a directory, a database, a socket, an account collection.
- **input shape**: how an input is read (append-only file, database rows, export archive, directory, live stream, account API, media); it picks the driver.
- **intake**: where a source's records come from (`Intake` in its declaration): an input of one shape, or requests through the API (records written by the operator or an agent). A producer is a transport, not an intake.
- **change model**: how a source learns that its input changed and what a change means.
- **binding**: one configured instance of a source: the source, its input and its settings.
- **stage**: to hand bytes to Sinex as material; the one way anything enters, whether once (`stage PATH`) or continuously (a binding) ([staging](materials.md#staging)).
- **inventory**: what a stage holds, known before any record is parsed: every member of every staged file once, read, failed or stored and not interpreted, with per-product accounting ([inventory and accounting](materials.md#inventory-and-accounting)).
- **accounting**: what became of every record a material framed and of every reading those records made; it balances by construction, and a mismatch is a defect ([inventory and accounting](materials.md#inventory-and-accounting)).
- **stored, not interpreted**: bytes kept as material that no parser reads yet, with the candidate parsers when several would; they wait in the parser backlog, and `sinex mat:ID replay --parser NAME --dry-run` tries an interpretation without writing ([staging before a parser exists](materials.md#staging-before-a-parser-exists)).
- **observation**: the recorded facts of one look at an input (size, time, whether it changed).
- **revision**: an input's content as of an observation that found a change.
- **spool**: a live capture's local directory of segment files, written before anything is sent; binary spools are pcapng ([streams](streams.md#spools)).
- **gap**: an interval in which a capture may have missed data, recorded as a `capture.gap` event with its reason ([gaps](sources.md#gaps)).
- **exclusion**: the one per-source setting: a source or input left out, with a recorded reason. A declared default exclusion applies until an explicit inclusion or a different exclusion replaces it.
- **expectation** (`expect`): a source's declared answer to "when should this source have something": continuous with a `silent_after` deadline after which silence is suspicious, a cadence (read at least every period), export (arrives in exports the operator takes) or on demand (exists only when someone makes it) ([sources](sources.md#one-declaration-per-source)).
- **availability**: what discovery knows about an input before any record is read: capturing, unavailable (not present, permission denied, awaiting credentials, not applicable, failed), excluded, on demand, or reported by a session producer.
- **unimplemented census**: the catalog sources with no parser yet whose provider's data exists on this host, listed by the discovery dry run.
- **source health**: whether a source is observing as its declaration expects; shown in status.
- **waiting history**: the bytes a newly found input already held, recorded with its binding and neither copied nor read until accepted; the binding follows later records from the end of them when its shape allows ([capture by default](sources.md#capture-by-default)).
- **input state**: the one computed state of an input: capturing, backlogged, quiet, stalled, held, unavailable (with cause), excluded (with reason), finished ([input states](sources.md#input-states)).
- **stall**: a continuous source silent past its `silent_after`, or a reader failing on every attempt while its process lives; one interrupting notice per stall.
- **coverage**: for a source, input and interval: complete, gap (with reason), unknown, outside span, not yet, excluded, unavailable (with cause), or held ([completeness](sources.md#completeness)).
- **coverage read model**: the hour-grain table of coverage maintained from the commit log that every surface reads; the **coverage facet** is its part attached to a timed answer.
- **expiry race**: the margin between a source's last capture and the provider's own expiry (`expires_after`), watched by a shipped watch rule.
- **accounting identity**: records framed = admitted + repeats + revisions + removed + failures + headers, per material and per input.

## Hosts

- **host**: a machine or device that captures, declared in configuration with a kind ([hosts](hosts.md)).
- **placement**: the one host whose producer polls a host-free input such as an account.
- **host-bound**, **host-free**: an input whose identity includes its host (a file, a device), or does not (an account, an API).
- **contact**: whether a producer's last frame is within its host's out-of-contact deadline.
- **held**: data a remote producer captured but has not yet delivered; a coverage and input state, never a gap. Not a backup hold (under Admission and storage) or a held firing (under Reading and asking). A held file describes storage instead (under Materials and records).
- **capture report**: a producer's per-input `captured_through`, held data, free spool space and capture state, carried in `progress`.
- **transfer class**: when a producer sends a source's data: immediate, unmetered or charging. A sending rule, never a capture rule.
- **clock offset**: a host's measured difference from the Sinex host's clock, with its uncertainty; a label on an event's time, never a rewrite.

## Materials and records

- **held file** or **held revision**: Sinex stores the observed file bytes independently of the source path. For a **located file**, Sinex retains the listing and the bytes remain external ([held and located files](materials.md#held-and-located-files)).

- **material**: stored, immutable, source-shaped bytes that events cite: a file revision, a part of a growing file, a capture segment, an export, a set of database rows ([materials](materials.md)).
- **part**: one closed piece of a growing input; an input's parts form its **part sequence**.
- **chunk**: one content-defined piece of a material's bytes; bytes an input rewrites whole may be stored as their chunks, each held once ([bytes before rows](materials.md#bytes-before-rows)). A transfer chunk frame is a piece of an encoding in transit, not a stored chunk.
- **manifest**: what a material's bytes are and how to read them.
- **directory capture**: a directory stored as one PAX tar material.
- **record**: one datapoint inside a material (a line, a row, a file, a message).
- **record coordinates**: `(material, record offset)`, where a record starts; the **record offset** is its byte offset in the material.
- **source record key** (column `equivalence_key`): the key by which a source recognises the same record seen again in another material ([identity](events.md#identity)).
- **record hash**: the hash of a record's content, independent of privacy rules.
- **record failure**: a record the parser could not read, stored with its bytes.
- **removed at source**: the source no longer has a record; stored as a newer reading saying so.

## Events

- **event**: a typed payload with one **origin** (`Origin`: a record, or parent events) and three clocks ([events](events.md)). Origin means only this; a source has an intake and a curated value a value origin.
- **kind**: the registered name and declaration of a payload type (`command.executed`), with its fields, field hints, keying and search participation.
- **reading**: the event one read of a record produced; at most one reading of a record is **live**.
- **clocks**: `ts_orig` (when it happened, or unknown), `ts_coided` (when Sinex read it, from the UUIDv7 ID), `ts_persisted` (when it was committed).
- **recall class**: the class each kind declares for recall: act, state, incident, ambient, measure or presentation ([recall classes](recall.md#recall-classes)).
- **reading order**: which of two readings of a record is newer; assigned or checked by Sinex, never taken from a producer's clock.
- **derived event**: an event computed by a derivation, naming its parents.
- **producer version**: the exact version of the parser or derivation that made an event.
- **run**: one execution of a producer; every event names its run. The decided surface also names query runs, qualified as a producer run or query run (`run:ID`).
- **citation**: a stable reference to an event, record, key or time window, readable by every surface ([citation forms](query.md#citation-forms)).

## Lifecycle

- **live**, **archived**, **tombstoned**: the three states of an event or material ([lifecycle](lifecycle.md#states)).
- **archive**: move to the trash, reversibly, with the whole derived chain; **restore** is its inverse.
- **replay**: read stored records again; each new reading becomes live and the reading it replaces is archived with its chain.
- **undo**: archive what an operation made live and restore what it archived.
- **tombstone**: the one irreversible deletion of an archived chain; a skeleton is kept.
- **archive reason**: why a reading was archived (an archive, a replay, a newer reading, a recompute, a version change).
- **whole chain**: an event with everything derived from it; it moves between states together.
- **operation**: something the operator or an agent did to Sinex, recorded with its computed **actor**.
- **as-of read**: a read of what was live at a given commit position.

## Admission and storage

- **admission**: the one function that stores events and source progress together ([admission](admission.md)).
- **writer**: the daemon task that runs admission, one commit group at a time.
- **commit log**: committed changes in commit order; each has a **commit position**.
- **read model**: a table kept up to date from committed changes for reading: liveness and detector hits by admission, the search read model (`core.search_text`) and the vector read model by the commit-log reader. A query waits until the read models it uses have taken in its commit position. Code and docs say read model, not projection; **projection** means only a query's selected fields.
- **receipt**: the recorded answer to a request or producer frame, committed with its effect, so a retry with the same identity gets the same answer instead of a second effect. An outlet's reply is its **response**, not a receipt.
- **schema upgrade**: a numbered, data-preserving change to the stored schema, applied by `sinexd admin upgrade` while the daemon is stopped.
- **backup hold** (`backup hold`, `backup_holds`): a recorded backup boundary (commit position, schema version, protected segment prefixes) that keeps the extents it covers from being punched until it is released ([backup](operations.md#holds-and-the-boundary)).
- **producer snapshot**: the copied state of one producer in a backup (checkpoint, pending frames, spool bytes), or the reason it could not be copied.
- **pause publication**: what a producer does during a backup: it stops sending, acknowledging and removing acknowledged spool files while capture continues, until the backup's copy is taken.
- **planned read**: the commit position and the scopes of readings (a kind selected by the text or array at a payload path) that a write was planned from; admission refuses the write as a conflict when a reading in a scope was admitted, archived or restored after the position ([admission](admission.md#what-one-batch-guarantees)).

## Producers and transport

- **producer**: anything that hands Sinex events: a binding, a derivation, an outside program.
- **outside producer**: a program outside the daemon that sends frames over the NATS ingress (`sinex-session`, `sinex-capture`, Polylogue).
- **ingress**: the NATS subjects outside producers send frames to ([producers](producers.md#the-ingress)).
- **frame**: one message from an outside producer: kinds, material, events, progress, or a request.
- **frame bytes**: a frame's material bytes or oversized JSON, encoded with the shared codec and kept in the producer's local directory until Sinex acknowledges the frame.
- **acknowledgment**: Sinex's numbered answer to a producer frame, recorded in the admission transaction that stored it; a producer removes spooled bytes only after it.
- **producer client**: the one implementation of the producer side of the contract.
- **refusal**: a frame Sinex will not admit; a content refusal becomes a record failure and never stalls capture.
- **confirmed stream**: the NATS stream of committed changes in commit order, the delivery log for everything outside the daemon.
- **stream instance**: one life of the confirmed stream, named with its creation time; a new instance starts after its **stream start position** in the commit log.
- **completion marker**: a message on the confirmed stream saying that every change up to a commit position has been published.
- **outside consumer**: a declared program that reads the confirmed stream under its own credential; an **outside handler** also sends outputs back.
- **withheld**: a field an output action left out, marked as withheld ([privacy](privacy.md)).
- **event reference**: a committed event's commit position, ID, kind and class without its payload, as the confirmed stream and a snapshot's sealed readings carry it; the event is fetched by ID under the caller's grants.

## Privacy

- **field hint**: a kind's declaration that a field may hold a kind of sensitive content ([privacy](privacy.md#field-hints)).
- **detector**: operator-supplied data that recognises sensitive content; a match is a **detector hit**.
- **rule**: binds detectors or field paths to a class and an output action.
- **class**: a named outcome the operator defines, an action plus the grants that lift it; a **grant** is held by a caller's token.
- **action**: what an output does to a matched field: mask, hash, withhold or seal.
- **seal**: encrypt at rest so that reading needs the operator's key. A **sealed cursor** is different: a continuation token authenticated by the daemon so a client cannot alter it; it is not encrypted.
- **output parity**: every surface shows a caller the same fields for the same grants.

## Derived data

- **derivation**: a declared computation whose outputs are stored events; **per-event** or **keyed** ([derivations](derivations.md)).
- **dirty key**: a key whose inputs changed and whose output set will be recomputed.
- **waiting key**: a key whose outputs wait for evidence outside its inputs; it may name the key of its derivation whose dirty mark wakes it.
- **selected version**: the one version of a derivation whose outputs the store keeps current; a build that declares it runs it, and another version replaces it only by a switch ([versions](derivations.md#versions)).
- **paused derivation**: a derivation the configuration turns off; its keys are still marked dirty and wait until it runs again.
- **behind its inputs**: of a key in a comparison, dirty when it was compared, so its stored outputs are older than its newest inputs.
- **unit scope**: one systemd unit under one manager and user in one boot of one host; the key of its runs in `unit.intervals`.
- **stored inputs**: for a key shape that declares them, the events its key function names the key for, kept by admission so the key is read by event ID.
- **provisional**: the value of a key whose time window is still open.
- **fusion**: joining readings of one occurrence seen by several sources, for a defined family, into a **fused record** with its **basis** (the identifiers and windows that joined each member). A **fusion family** is declared in data: its members, scope, identifiers and windows.
- **fused record**: the association record of one occurrence: its members by record citation, how each joined, its basis and ambiguity.
- **duplicates**: the pairs a fusion pass had to choose about (`fusion.considered_pair` events), with their decision state.
- **duplicate decision**: an authored `same` or `distinct` record on an unordered pair (`curation.duplicate`), shared by fusion and the library's duplicate review; `withdraw-decision` withdraws it.
- **execution token**: the UUIDv7 the shell integration makes for one command execution and hands to every observer it reaches (its own report, kitty), beside the Atuin row ID started for it.
- **interval**: a state with a start and maybe an end, computed by a derivation.
- **interval kind**: a kind whose events last from their event time to an end their payload records; declared once with how the end is recorded ([intervals that reach a window](derivations.md#intervals-that-reach-a-window)).
- **overlap read**: a window's read of an interval kind that also returns the earlier intervals reaching the window's start.
- **bound**: a time after which an interval whose end is unknown cannot have held (a state interval's fence, the next boot of its host); the interval reaches no window that starts later.
- **narrowing**: the value of the one payload field an interval kind's readers select by (`state_kind`), kept with each live interval so a read of one value skips the rest.
- **recorded read**: a kind and time span a key's computation read, kept with the key so a changed input marks the keys that read it ([recorded reads](derivations.md#recorded-reads)).
- **fence**: a time that bounds an output with no end without ending it.
- **figure**: a measure over one period and grain, stored as an event (a figure cell) whose state has no default: observed, partial, lower bound, missing with a reason, not applicable, not estimable ([figure cells](evidence.md#figure-cells)).
- **episode**: a stretch of work on one objective, with interruptions and its resume card ([higher layer](higher-layer.md)).
- **panel**: figures for several metrics over a range of units, each cell drawn by its state.
- **construct**: what a number is meant to stand for (sleep duration, spending); a **metric declaration** operationalizes exactly one, with its role, validity and opportunity ([personal evidence](evidence.md)).
- **usual range**: a figure's prior-only robust baseline; a later day never changes an earlier day's range.
- **completeness note**: a self-report that a logging period is complete, so a day with no entry is a recorded zero rather than unknown.
- **study**: an authored question in computable form (design, family, population, method); **confirmatory** when registered before its outcome period, otherwise **exploratory**; its computed product is a **study result** (`study.result`).
- **finding**: a typed statement in a study result, with role, support status, caveats and evidence.
- **specification band**: a result's range across the declared reasonable alternatives of its parameters.
- **quantity being estimated**: what a method estimates: its question, the units and population it applies to, the dependence between units, and whether the design identifies a cause. A lagged correlation estimates the association of one metric with another at a stated lag; it does not identify a causal effect.
- **detectable effect**: the smallest effect a result's units could have detected at 80% power.
- **experiment**: a study with a protocol whose assignment Sinex fixes from a committed seed before exposure.
- **track record**: a forecaster's scores over its resolved forecasts, with skill against climatology and persistence.
- **method forecaster**: a declared method that issues forecasts as derived events.
- **book of record**: the one source a money metric reads for an account and period.
- **forecast**: a probability on a stated outcome with a horizon and an information cutoff.
- **recipe**: an ordered list of sections, each a named query with a render rule and a status rule.
- **pack**: a recipe compiled for one selection under a budget, every line cited, with section statuses and left-out counts; stored as `context.pack`. A **card** is only the boxed rendering of a pack in a view. A **narrative** is a written account over a period.

## Reading and asking

- **query table**: what a query reads (`events`, `materials`, `runs`, `sources`, `failures` …), with its fields ([query](query.md)).
- **saved query**: a named query with declared scalar parameters.
- **kept result**: a query's result stored as an event so it can be cited.
- **selection**: the first argument, a query, time, path, URL, reference, terminal row number, saved name or stdin references, resolved with its read context; `sinex:sel/<hash>` ([selections](recall.md#selections)).
- **recall**: build a pack about a selection from what Sinex already holds; the one verb for time questions ([recall](recall.md)).
- **note**: an authored statement anchored at an instant or on targets, with text or a form value; the one kind for moment notes, notes on events and items, and self-reports ([notes](recall.md#notes)).
- **form**: a declared, short self-report question set, answered with `note VALUE --as FORM` (stored instrument kinds keep their declared identity).
- **tripwire**: a note with a trigger query, a watch whose delivery is the note itself; it returns the note when the trigger first holds.
- **lane**: a timeline row defined by a query, with a render and a grouping ([lanes](recall.md#lanes)).
- **open loop**: an unfinished thing gathered for Today: a failing check with no later pass, a wait, an unanswered thread, a tripwire note.
- **here pack**: the pack for a working directory, Sinex's machine section in an agent's brief.
- **watch**: a saved query with a delivery rule; the one way Sinex surfaces anything without being asked (`sinexctl watch`; decided surface `save NAME --watch`). Its rule is stored as a `signal.rule` event, and **signal** names only the stored `signal.*` kinds and the shared evaluator, not a second concept.
- **firing**: the evaluator's finding that a watch's rule matched rows; its **basis** is the matched rows with the readings each was computed from (a fused record's basis is a different thing, under Derived data).
- **dispatch**: the host deliverer deciding a firing and passing it on; a dispatched firing becomes one **delivery** (`signal.delivery`), and what happens to it afterwards is an **outcome** (`signal.outcome`).
- **deliverer**: the daemon task that records deliveries for this host and runs their outlets; it also dispatches firings forwarded by other products.
- **outlet**: where a delivery goes: a desktop notification, a value written to a configured file or loopback URL, or a configured action command.
- **cancellation**: a firing refused before delivery because a reading it cited changed; it leaves only a `not_sent` outcome with reason `basis_changed` (the checkpoint stores the cancelled identities in its `withdrawn` field). A **withdrawal** is only an authored record taking back an earlier one (`withdraw`, a rule's `withdrawn` revision).
- **held firing**: a firing the shared decision function keeps until quiet hours, the interrupt budget or a forwarded current-state check allow its release; status lists them as held notices.
- **notice**: a delivery's content, **passive** (inbox, Today, status bar) or **interrupting** (a desktop notification, under the interrupt budget); the **inbox** is the list of notices. A stall raises a **stall notice**.
- **status**: what Sinex holds, what it failed to read and what it has not processed.
- **live read**: a resumable read of new matching events, `read --follow`.
- **Today**: the view Sinex opens with ([web](web.md#today)).

Surface names:

- **continue**: continue an operation from its committed position (`op:ID continue`).
- **resume**: reopen work where it stopped, an episode or item, not a lifecycle move.
- **trial**: a derivation comparison explicitly retained by `replay --trial`, with its build, settings and the commit positions it ran between; `--dry-run` stores none.
- **latest**: the most recent timed shell session, optionally narrowed by directory.
- **short reference**: `e:` and an event ID's last eight hexadecimal digits; ambiguous forms return candidates.
- **writes**: authored writes with computed author, channel and targets, selectable for undo.
- **stay**: a stay at a place, distinguished from a browser visit.
- **coverage line**: the answer's statement of what was and was not observed over its selected span.

## Library

- **item**: a continuing thing the library curates, keyed by its first locator: a file, a web page, a catalog object or an attachment ([locators](library.md#locators)).
- **encounter**: a derived link from an event to the item it touched, with a relation (seen, played, read, saved, downloaded, made, fetched, mentioned) and an actor.
- **capture** (library): a stored copy of a web item's content at one time; its **grade** says how it corresponds to a visit (during, same body, before or after, archive, none).
- **correspondence**: a typed, derived relation between two items with its evidence; it never moves curation.
- **curation record**: one revision of an authored or imported statement about a target (tag, property, note, rating, comparison, collection entry, collection, scale, tag relation, duplicate decision, dismissal, withdrawal) with the authored-record header, current by the descendant rule shared with Polylogue's assertions.
- **scale**: a named dimension with its question, for ratings and comparisons.
- **comparison**: an authored order or preference over k targets on a scale; **judge** writes it, while `read --view compare` renders without writing. A derivation comparison is called a trial on the surface.
- **judgment**: a verdict on one exact revision: accepted, rejected or deferred (`judge accept|reject|defer`).
- **judge set**: whose comparisons a ranking counts.

- **item key**: the host, resolved root and original relative path identifying an item; an unambiguous equal-byte move within the root keeps it.
- **move candidates**: missing and new equal-byte paths whose correspondence is ambiguous; curation stays separate.
- **scan record**: a file's changed facts or removal in a captured scan part; part order is independent of wall-clock order.
- **item revision**: an item's content hash; returning to the same bytes reuses the revision while preserving the transition history.
- **preview**: a rendition with role `preview`, written by a preview request that cites the rendered bytes; one kind (`library.rendition`) holds originals and everything made from them.
- **value origin** (`ValueOrigin`, stored in a curation record's `origin` field): whether a curated value was authored, imported or proposed; with the author it decides the shown value. It is not an event's origin.
- **order key**: a base-62 fraction placing a collection entry; a key exists between any two.

## Development tooling

- **scenario**: one exported NixOS check selected for a VM run.
- **development stack**: a checkout's owned PostgreSQL and NATS services, daemon and explicitly selected session captures.
- **development lock**: the exclusive lock held while a checkout's development stack runs.
- **corpus**: input files replayed by fuzz tests and expanded by longer test runs.
- **region**: a source span with an execution count in an LLVM coverage report.
