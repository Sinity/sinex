# Recall

Answers to "what was happening": selections, the one `recall` verb, recipes and the packs compiled from them, recall classes, lanes, notes, and how an agent's session receives Sinex's context when it starts. What the products contain and how they are computed (presence, agency, episodes, the resume card) is in [higher layer](higher-layer.md); the query rules every answer follows (read context, budgets, citations) are in [query](query.md); coverage is in [sources](sources.md#completeness); the views that render recall are in [web](web.md).

Use `sinex yesterday recall --explain` to inspect the resolved window and
[query plan](query.md#explaining-a-selection) without reading events or
building a pack. Session and mark selections name the lookup they need.

A window opens with coverage and one entry per `recall_class` and source.
Each entry reports its complete count and time bounds. States, acts and
incidents include up to nine observations spread across the interval.
A bare window supplies a query for each entry at the original commit position.
Filters and limits apply before the summary. Grouping summarizes the selected
inputs. The chronological pages remain available independently of the samples.

The latest observation per source uses event time, then event ID to break
ties. Coverage distinguishes known gaps from live but quiet intervals.
Historical reads report missing evidence as unknown when current liveness
cannot establish it at the selected position.

```sh
sinex recall                         # top resume candidates
sinex 11:00 recall                   # moment pack
sinex yesterday recall               # day pack
sinex here recall --cwd /src/tide     # this project's here pack
sinex latest recall --cwd /src/tide   # latest shell session there
sinex 'vacuum freeze' recall          # topic recipe
sinex note 'check bench disk' --when here
```

## Purpose

Recall turns stored readings into a record the operator and his agents can stand in: at any instant, day or piece of work they see what was happening, at the grain they want, with every statement traceable to bytes and every unknown shown as unknown. The tests are "what was I doing", "where was I", "what happened while I was away", answered in one or two steps and never invented.

The record reaches the operator in the course of his work (an agent's session start, a hotkey, a notification, the browser's home page), not through a daily ritual. Three rules shape it:

- **The hierarchy answers, not rows.** The first answer to any time question is the derived layers at the right zoom (episodes and sessions, then states and acts, then incidents); raw rows are one step down, never the first screen.
- **One assembly, one coverage source.** Every surface compiles from the same recipes over the same read context, and takes its coverage from the [coverage read model](sources.md#completeness), so two answers about one day cannot disagree.
- **Unknown is not empty.** A section whose sources were not observing says so; it never reads "nothing to report".

## Selections

A **selection** is what every question here is about: a subject plus a read context (commit position, `now`, zone, day start, grants). The subjects are closed:

| Subject | Form | Resolves to |
|---|---|---|
| moment | `now`, `TIME [±DUR]`, `note:ID`, `sinex:at/…` | an instant with a radius (default ±15 min) |
| window | `FROM..UNTIL`, `sinex:window/…` | a half-open interval |
| period | `today`, `yesterday`, `DATE`, `week`, `month`, `YYYY-Www`, `since seen`, `since woke` | logical days ([the logical day](query.md#clocks-and-the-logical-day)), or the wake view |
| episode | `episode:REF`, a task ID, a pull request, a branch | one `work.episode` and its member spans |
| project | `project:NAME` | the attributed project's episodes and spans |
| here | `here` with `recall --cwd DIR` | the working directory's project, its current episode and the directory's own acts |
| latest | `latest` with `recall --cwd DIR`, an activity-session query | the most recent shell session, or activity session |
| query | `(QUERY)` | each span or instant the query returns |
| saved | `query:NAME` of a saved recall question | the selection the question was saved with; a saved question that is not a recall is read as rows |

- A selection is citable as `sinex:sel/<hash>` of its canonical form, so a pack, a link in a note and a web URL name the same question; `sinex:window/<from>/<until>` remains the window form. A selection is not stored by itself; the pack compiled from it is.
- `latest` keeps the shell meaning: a shell session spans its recorded commands, so its end is the last command seen. `latest recall --cwd DIR` matches by whole path components. With no matching timed shell session it says "no matching timed shell session", never "no activity".
- `since seen` reads from this consumer's [seen mark](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/command-surface/README.md), not from source progress.

## The `recall` verb

`sinex SELECTION recall [--as RECIPE] [--budget N|none] [--rows LANE]
[--at POSITION|then] [--cwd DIR] [--for SESSION]` builds a pack about the selection.
The selection chooses its default recipe:

| Selection | Default recipe | Prepared |
|---|---|---|
| none | `resume`, the top three candidate episodes, first in full | yes |
| `now`, a moment, a note | `moment` | `now` only |
| a logical day | `day` | current day |
| a week, month, window, `since seen` or `since woke` | `period` | no |
| an episode | `resume` for that episode | open and recently suspended episodes |
| a project | `project` | no |
| `here` | `here` | each directory seen in the last 7 days |
| `latest` with `--cwd DIR` | `moment` over the latest shell session there | no |
| search words | `topic`, grouped as read, did, noted and in AI sessions | no |
| two selections with `--as compare` | `compare`, lane by lane | no |
| study or experiment reference | its evidence recipe | as its declaration specifies |
| other query rows | `moment` per span or instant | no |

`--as` names a shipped or authored recipe; `--rows` descends to a lane with its
continuation. `--at then` reads the exact position at the selection's end and
labels it as known then. An explicit position is retained through expansions.
`--budget` measures presentation tokens through the common answer contract;
`--for` records which session received the pack. Reading alone writes no pack.
The topic recipe fuses ranked hits across sources with citations and omission
counts. A null `context_pack` is not that feature.

Text renderings start with a header naming the selection in plain words and the logical-day setting, then the coverage header, then sections. Every line ends with a short citation handle (`[e:4f2a91c0]`, the full form with `--format citation`), and `@N` names lines of the last answer, so `sinex @3 recall` expands line 3.

## Recipes and packs

A **recipe** is an ordered list of sections, each a named query over the derived layers with a render rule and a status rule. A **pack** is a recipe compiled for one selection under a budget: every line cited, every section's status stated, and what was left out counted with expand handles. Sinex stores a pack as the `context.pack` kind; the resume card, the moment overlay and the here card are boxed renderings of packs, and "card" names only such a rendering. The concept is the same as Polylogue's pack ([vocabulary](vocabulary.md)).

Core recipe designs are `resume`, `moment`, `day`, `period`, `here`,
`project`, `compare` and `today`. The [analysis application](evidence.md)
owns the study and experiment recipes. Recipes are data, and people and
agents can add their own.

- **Identity.** A pack's key is the recipe and its version, the canonical selection, settings, evidence identity and compiler version. Compiling the same evidence again returns the same pack.
- **Lifecycle.** Packs are derived events and archive with their inputs. A pack for the current day is provisional until the day closes.
- **Prepared packs**, compiled as evidence arrives so that a request is a read: the current day, every open or recently suspended episode's resume pack, a here pack per working directory seen in the last 7 days, and the moment pack for `now`. Each recipe declares the kinds and scopes its sections read; an admitted event of those kinds in the pack's span marks it dirty, and compilation is debounced (2 s for the current day and `now`, immediate on episode suspension). Compilation reads stored derived events and figures, never raw ambient events. Everything else compiles on request and is stored when it is cited or delivered; an interactive read is not stored.
- **Every line** has a citation, a recall class and an expand handle (a narrower selection or a lane query), so a reader at a small budget descends without restating the question. An expansion reads at the original answer's read context.
- **Every section** has a status: `complete`, `partial(reason)`, `not_estimable(reason)`, `not_observed(sources)` or `empty`. A section whose evidence is missing never renders "nothing to report", and a not-estimable figure says why.
- **The coverage header** is the coverage facet for the pack's span, restricted to the sources its sections read and the sources expected in that span. An export-only source appears only when the span is newer than its newest export ("Takeout covers to 31 Oct"), never as a daily "not observed".
- **Budgets cut whole lines.** A presentation budget orders pending before past (open loops, running work, stalls, then the trail newest first), cuts whole lines with an omission count, and never changes the stored pack. An agent's `recall` step with no selection answers in at most 1,200 tokens by default.

### The day pack

The day pack's sections, each with its drill-down: data quality (coverage from the read model, expected sources only); activity composition with unallocated and unknown time; projects and episodes; outcomes and open work; rest and rhythm; machine incidents; "Worth a look", with the selection rule named on each line ([descriptions](higher-layer.md#descriptions-not-insights)); unresolved gaps. Time at the machine comes from presence, or is unknown; it is never reported as zero over a span with presence evidence. A historical day is read either as known then or recomputed from current readings, and says which; a failed rebuild leaves the previous pack, labelled with its day, revision and reason. A scheduled delivery of the day pack is a watch firing `at` a local time.

Page references identify the selected events even when `fields` omits or
renames `id`. A live page reports the producer versions behind those events.
A group has no single event reference. The answer counts groups for grouped
queries and marks a partial count as a lower bound.

### Historical previews

`--at then` (or an explicit `as of`) reads its historical position through the usual query compiler and returns a labelled `historical_preview`: an on-request, unmaterialized presentation, because historical inputs can already be archived and a new live product cannot cite archived parents. The response carries the exact read position, evaluation clock, time-setting version, current grants, source account and raw event citations. The raw citations and producer versions cover the full selection across pages, including the mark or session that sets the window. Current visibility rules and permanent removal still apply; a historical position grants no additional access. A day pack can show what Sinex knew at the end of that day beside what it knows now, with the replays that changed it.

## Recall classes

Every kind declares one **recall class**. Bundled kinds declare it alongside their payload type without changing stored payload hashes. Outside producers include it in each versioned registration and in `hello`. A missing class or a mismatch with the registered version is refused. Recall and work attribution use that declaration.

| Recall class | Meaning | Examples | Where it shows |
|---|---|---|---|
| `act` | someone did something at an instant: the operator, an agent, or a person writing to him | command, edit, prompt, commit, push, page visit, mail sent or received, chat message, copy, note | the trail; act lanes; counted per agency |
| `state` | something held over an interval | focus, presence, agency span, playback, location, rest, unit running, episode, session | "what held"; interval lanes |
| `incident` | a machine or service event worth a person's attention by a declared rule | journal at warning or above, unit failure, check failure, capture stall, crash | the incidents lane |
| `ambient` | continuous observation that is context, not an act | journal below warning, bus traffic, input events, audio and screen segments, environment readings | behind expansion; counted, not listed |
| `measure` | a derived figure | `metric.figure`, `health.figure`, `rhythm.deviation` | figure sections and charts; never rows of a time span |
| `presentation` | an answer, pack, delivery or saved query | `context.pack`, `recipe.answer`, `study.result`, deliveries, saved queries | its own object views; counted separately, never sampled or used as activity parents |

A kind may declare a promotion rule: journal entries become `incident` at warning priority or above; a bus message becomes an `act` only through a typed derivation such as `notification.shown`. This one declaration replaces namespace heuristics and recall membership exceptions. A promotion only uses fields visible to this reader. A withheld journal priority cannot disclose a warning.

Recall reads a span by recall class: states holding at its start and inside it (from the span index), acts grouped by lane and agency, incidents, ambient counts per source, then the measure and presentation objects that cite the span, as links. No source can crowd out another, because no recall class is one time-ordered list, and nothing is cut: each lane carries its complete count and continues by its expand handle.

## Lanes

A **lane** is a timeline row defined by a query: a named query plus a render (`interval`, `point` or `count`, defaulted by the unit's recall class) and a grouping key (application for focus, project for episodes). No shared crate has a timeline element or its series row. A lane is a saved query with one more field; saving one is `sinex 'QUERY' save NAME --lane RENDER`.

The shipped Day lanes, in order: rest; presence and agency (one strip, coloured by agency, hatched where unknown); work episodes; focus; commands (with exit status); pages; communication; media; places (when location capture exists); agents (delegated work by session, from Polylogue's kinds); incidents; notes. A lane whose sources were not observing draws the coverage hatch, never an empty band. In primary mode the AI lanes come from the Polylogue kinds already in Sinex, so drawing them reads no message text and calls no Polylogue.

## Notes

A **note** is an authored statement anchored in time or on events. It is the one kind for moment notes, notes about events, library notes and self-reports, which differ only in anchor and body:

| Field | Values |
|---|---|
| `at` | an instant (default now; `--at` backdates it, and the noted time keeps operator quality) |
| `about` | citations of events, items or other targets |
| `body` | text, and/or a typed value of a declared **form** (`mood: 1..5`, `doing: free text`) |
| `client_context` | what the noting client read itself at the press: the focused window, the terminal's foreground command and directory with its git identity. Never event references, because that context is not yet in Sinex when the key is pressed |
| `prompt` | the delivery that asked, as parent, when there was one; the response latency follows |
| `trigger` | optional: a query that resurfaces the note (a **tripwire**: `--when here` returns it at the next command in that repository) |
| `revises` | the note it revises; the earlier text stays readable |
| author, `via` | computed by the daemon |

- `sinex [SELECTION] note TEXT [--at TIME] [--about REF…] [--as FORM|KIND]
  [--when QUERY|here] [--key K] [--notify] [--interrupt]` writes the note. `edit TEXT`
  revises one; `withdraw` takes it back with history retained. Required text is one
  argument; `note ''` permits a context-only observation without invented text.
- Explicit moment context remains available: `--cwd`, `--command`, `--app`,
  `--title`, `--command-record`, `--focus-record`. These are attributed client
  observations and do not determine trusted authorship. Automatic context and
  explicit context use one typed note owner.
- `sinex note 3 --as mood.valence` and `sinex delivery:ID note 4` answer forms.
  Definitions use `note --as` on their named references. Forecasts, studies,
  places and derived event kinds retain their domain validation and selected
  parents; [evidence](evidence.md#surfaces) and [interfaces](interfaces.md#derived-conclusions)
  own those contracts.
- Links from an `at`-anchored note to what it was about arrive later as derived `reference.about` events, by source record keys and containing time.
- `sinex notes` orders notes by noted time, newest first, with the ID as a stable tie-break; `sinex note:ID recall` recalls its moment.
- A note is withdrawn by a withdrawal record, as every authored record is. A tripwire fires once per period its trigger holds, under the shared evaluator's rules. Notes are records about the substrate, never a second model of it, and they obey the [authored-record rules](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/authored/README.md).
- Self-report forms belong to [personal analysis](evidence.md#self-reports-and-intake).
  Sinex records their answers as authored evidence and delivers prompts only
  when the operator has enabled their watches.

## Agent arrival

Agents rarely ask for history, so context is delivered at session start rather than waiting to be requested.

### One brief, composed by Polylogue

- Polylogue's session-start hook (start, resume, compaction, a pasted session ID) is the only thing that injects text into a harness session; Sinex installs no injecting hook, so an agent receives one brief, not two.
- Polylogue asks Sinex for the **here pack** (the machine section) over the local socket with a **100 ms deadline**. Sinex's share is at most 25% of the brief's budget (a setting).
- When Sinex cannot answer, Polylogue writes "machine context: could not read (<reason>)", never nothing. Polylogue records what it delivered; Sinex records that it served the pack, to which session, at which position.
- Without Polylogue, `sinex here recall --cwd DIR --for SESSION` prints the same pack for a hook the operator wires.

### The here pack

Pending before past, every line cited:

1. what is still running or unresolved for this directory's project: a long command or job not finished, the last failing check there with no later pass, a stalled source;
2. the current episode's trail (last operator act, last edit location) and recent machine events in the directory;
3. sources not observing;
4. a pointer to more (`sinex recall`, `sinex latest recall`).

- A command with no recorded end says **end not recorded**.
- Directories match by whole path components. Project lines use [project attribution](higher-layer.md#project-attribution), so a worktree and its main checkout share project lines and keep their own commands.
- The pack is prepared per working directory seen in the last 7 days. A directory not yet prepared is answered "not yet computed" when computing would miss the deadline; a stale pack returns its reference and age. The request never rebuilds synchronously and never calls a model.
- Each enabled passive watch scoped to the session's project adds its current matches as lines within the budget; an agent adds a line kind by writing such a rule and drops one by disabling it, both attributed and undoable.

### Presence for agents

`sinex now recall` includes the operator's presence and agency now (present; absent since T with the evidence kind; unknown with the reason) and his current episode, so agents batch questions while he is away and do not interrupt work in another project. It is read-only: no rule may start or resume an agent from it.
