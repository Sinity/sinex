# Sources

How Sinex captures: what a source is, how it is declared, which inputs it reads and which materials it stores, how capture survives everything downstream of it, how gaps, input states and coverage make completeness visible, and the rules every source's records follow. The material model and staging as a concept are in [materials](materials.md); records, readings and identity in [events](events.md); the base-layer streams and their spools in [streams](streams.md); each source family and the catalog of sources in [source families](source-families.md); the producer wire contract in [producers](producers.md); privacy in [privacy](privacy.md); capture from other hosts and devices in [hosts](hosts.md); status presentation in [interfaces](interfaces.md#status).

## Purpose

Sinex keeps selected digital activity as source-shaped material so the operator and agents can recover what happened and derive better interpretations later. The operator chooses capture scope: sources, inputs, filesystem roots and exclusions, and accepted historical ranges. Within that scope, retained records keep the fields their input carries. Retaining original material, interpreting its records as events, and indexing those events for text search are separate choices. Uncaptured scope and missing data must not be presented as "nothing happened".

Scope is every input that is not an AI session: shell and terminal, desktop state, browsers, account archives, mail, calendars and contacts, finance, health, wearables and phone, location, social and chat, media and reading, code and work records, notes, documents and files, filesystem, audit and network, journal and machine records, audio and screen, and the operator's own acts and self-reports. [Source families](source-families.md) state each at full fidelity. Polylogue acquires and parses AI sessions, including AI members inside account archives, and sends its materials and `polylogue.*` events through the ingress ([producers](producers.md)); Sinex has no AI-session parser.

## Reading source state

`sinex sources` is the coverage grid; `sinex inputs`
lists discovered inputs, `sinex gaps` their gaps, and `sinex stalled` and
`sinex not-captured` are shipped saved questions over those relations. `sinex
status` summarizes states, rates and positions; `sinex status --offline` reads
stored state. `sinex 'sources where host:server'` narrows the grid. A saved question is exposed
only when its underlying relation and observations exist.

## Capture by default

`services.sinex.enable = true` enables discovery of implemented sources and
automatic following of new activity at their eligible inputs. Earlier data
found with a new input waits for the operator to accept its acquisition plan.
An existing binding resumes its already accepted scope from its cursor
after a gap. See [adopting existing files](operations.md#adopting-existing-files)
for the plan and its acceptance.

**Waiting histories.** A binding not yet recorded by a read or a stage is
decided when discovery first proposes it. Its input is new activity, and is read
whole, when it is a spool (Sinex's own capture, not yet admitted), when it holds
no bytes yet, or when its file or directory was created after Sinex began
following the source on this host (the earliest recorded binding of that source
there). Any other input's existing bytes are a waiting history: the
binding is recorded with the bytes the input held, and nothing of them is
copied or read until they are accepted.

- An append-only file follows from the end of the last record its existing
  bytes decide; a trailing record its framing cannot yet decide is read when it
  completes. The cursor records that boundary and that history waits. While it
  waits, a new revision that still begins with the waiting bytes (a writer that
  replaces the whole file with its history plus new records) is read from the
  boundary, so the new records are kept. A rewrite that changes the waiting
  bytes moves the boundary to the new revision's end instead of reading the
  file again: the records added since the last look cannot be told apart from
  the history there.
- Every other shape (SQLite rows, directory captures, export archives,
  API cursors, and readers a source implements itself, such as mail) has no
  reliable cut between existing and new records yet: the binding reads nothing
  until its history is accepted, and its waiting history records that reason.
  For a provider-backed input the bytes measured are those of its local
  configuration file.

The waiting history survives later plan passes and restarts. Status lists
waiting histories, largest first, with their existing bytes, whether the binding
follows new records, and the reason when it does not. Accepting a waiting
history is target behaviour.

**Discovery** finds applicable inputs at canonical locations: the host layout registry, XDG locations, each tool's own configuration and the configured accounts. A location names a root (home, XDG data or configuration, the runtime directory, an application's environment variable, a named root the host declares, the spool) and a path relative to it; where a source reads is never a per-source setting. It runs at start and during operation, so a new browser profile, mail folder, device, journal namespace or repository is captured when it appears, without a restart, and a passive notice names the new input. Existing roots expand by their provider's own rules (browser profiles, ledger includes, note attachments, archive members, git worktrees, device channels). There is no recursive search of the whole host; inputs are found where their programs put them.

Discovery gives every input one availability before any record is read: **capturing** (found and read, or captured into a spool), **unavailable** with its cause (not present, permission denied, awaiting credentials, not applicable, failed), **excluded** with the operator's reason, **on demand** (records written only by request, so there is no input to find), or reported by a session producer. Whether a capturing input is current, backlogged, quiet or stalled comes later, from its records and its declared expectation. Status builds producer-only session stream entries from their declarations; it does not probe their availability from the daemon account. Explicit local or archived inputs of those formats still use local discovery.

**Discovery dry run**: the current `sinexctl sources-discover` (target `sinex inputs` and `sinex not-captured`) prints every input with its availability and reason, and the **unimplemented census**: catalog sources with no implementation whose provider's data exists on this host (a Firefox profile, a nushell history), found by checking only their canonical locations. How much of the catalog the host has becomes measurable, and source work can be ordered by what the host has.

**Exclusion narrows capture scope:** `exclude.<source> = { reason = "…"; }`,
optionally narrowed to one input. Status lists each exclusion and its reason.
Typed source settings supply accounts, devices, declared roots and the source's explicit acquisition or interpretation choices.
[Privacy](privacy.md) controls what can be read from captured evidence.

**Unavailable is a state, never zero.** An unavailable credential, an unreadable path, a missing device or an inapplicable provider is shown as "awaiting credentials", "permission denied" (with the grant it needs), "not present" or "not applicable". None of these is out of scope, and none reads as an empty source.

**What waits for the operator.** Existing history waits for plan acceptance.
A paid external API, a missing credential and a new form of third-party capture
also wait for the operator. Status names the specific reason, and the source
makes no paid calls while it waits.

**Volume is performance work.** No source has a daily cap on records, bytes, file size, history age, fields, attachments or text length. A stream that a host truly cannot admit may declare deterministic sampling of events only, with its raw capture kept whole ([streams](streams.md#sampling)).

## Staging is the entry

[Staging](materials.md#staging) covers native input. An [outside producer](producers.md)
can acquire and parse at its own boundary. For native sources:

- **Continuous bindings** are staged inputs generated from the source declarations; there is no second ingestion mechanism for them. `stage <path | directory | live database> [--parser NAME]` is the same act done once, as an operation and a run.
- **Historical import and live sensing are one path.** A live source that restarts after a gap catches up by reading what accumulated.
- **Staging without a parser keeps the bytes.** When no parser matches, or more than one does, the bytes are stored as material with no parser and the candidates are listed; nothing is guessed and nothing is refused. Status shows such material as stored, not interpreted, and [replay](lifecycle.md#replay) with `--parser NAME` reads it later.
- **Live streams are staged as they arrive**, as material chunks in their spools, never only parsed in flight ([streams](streams.md)).
- **Storage sharing preserves acquisitions.** A new stage can share bytes with
  an earlier material. A repeated source record is suppressed at admission,
  and continuation keeps the existing stage. See [re-staging](materials.md#re-staging-identical-content).
- **A record's readings must not silently collapse.** Two outputs of one record with the same kind and key but different payloads fail the record, naming the key, rather than admitting one and losing the other; equal outputs are one observation.
- **Replay is how stored data gets a new interpretation.** A changed parser replays the materials it reads; wiping the store is never the route for a parser change.

## One declaration per source

Each source has one declaration in Rust, with its parser and event kinds beside it. The NixOS options (exclusions and real settings), session capture's stream list and tooling are generated from the declarations or checked against them at build time. Registration rejects duplicate names and bindings with no implementation, so a build fails on either.

| Field | Meaning |
|---|---|
| name | `<area>.<name>`, from the vocabulary |
| intake | an input of one of the [input shapes](#input-shapes), or requests through the API (records the operator or an agent writes, stored as the request's bytes); a producer is a transport, not an intake |
| change model | one of the [change models](#change-models), carried by the shape's driver settings; a shape's typed change-model settings (for example the SQLite `deletion_check` cadence) are source options |
| canonical locations and discovery rule | where the input lives and how its roots expand ([capture by default](#capture-by-default)) |
| material-only records | a source can declare records it stores without emitting a reading; capture-lake bindings can select this for their ordinary records through an explicit source setting |
| source record key and reading-order rule | per event kind; the key kinds are defined in [events](events.md#identity) |
| time quality | per event kind: which clock each time comes from, and its precision |
| field hints | per payload field, from the [hint vocabulary](privacy.md#field-hints) |
| correlation identifiers | window, process, session, request and other identifiers the source records; derivations join only on declared identifiers or on time |
| `expect` | when the source should have something: `continuous { silent_after }` (a live stream whose silence past `silent_after` is a stall), `cadence { every }` (a poll), `export { products }` (an export-only provider, whose coverage is the span each export covers; an export is never "stale"), or `on_demand`. A fact about the provider, so it is declared, never set per host; declarations that share a source name declare one |
| `expires_after` | where the provider expires its own records (Chromium history: 90 days; recently-played windows; CI logs); drives the [expiry race](#completeness) |
| `coverage_note` | which periods, accounts or products a material can and cannot contain, beyond `expect` |
| `required_fields`, `probe`, `runaway_bytes_per_day` | fields every record must carry; an optional probe that checks the input is reachable; the volume above which a day is reported as a runaway |
| search | bundled kinds opt in with `index_text` and may name the fields to index. Outside declarations default to `none` and may request `words` or `words_and_trigram` |
| settings | a typed struct of what a deployment varies: accounts, capture devices and regions, poll intervals, and supported capture or interpretation scope; canonical provider locations remain discovery facts |
| acceptance query | at least one question the source answers, written in the [query language](query.md); it is the source's acceptance test |

`expect` and `expires_after` are one declaration, because health expectation and coverage answer one question, when this source should have something. A source declares no excision flag (the [lifecycle](lifecycle.md) is the one way to remove data) and no privacy class (privacy is field hints plus the operator's output rules). Capture scope is explicit deployment configuration, not a parser's guess about valuable content. Sources do not invent host-specific path lists or journal message filters. Sampling, debouncing and changing event granularity require their own design; they are not implied by capture-scope selection.

- **Settings are what a deployment varies.** Per-process plumbing (resource limits, instance counts, batch sizes, bind mounts) is not a setting; it is fixed in the code or the module. Source options are typed and reject unknown fields at start.
- **Per-user facts are configuration; vendor facts are declaration.** Account names and personal paths come from the deployment's configuration, never from source code. How a vendor writes its data belongs to the declaration: Wykop's timestamps are Warsaw local time because that is how Wykop writes them. Machine-independent setup (units, the access bridge, spool layout, journal capture, device rules) lives in Sinex's own module ([operations](operations.md#deployment)); a deployment supplies only host values.
- **A bad source never takes the daemon down.** A binding that fails its start-up check is disabled with its reason shown in status, and the rest of `sinexd` starts.
- **Event kinds are data.** Rust kinds generate their declarations; outside producers register versioned kinds over the ingress ([producers](producers.md)); a kind without a schema is admitted and marked unvalidated, never refused.
- **Per-field use is declared, never elided.** Each kind's declaration records which fields are copied into the payload and which are read on demand from the raw bytes ([materials](materials.md)). A field read by reference is still captured.
- **Parsers are pure.** A driver gets bytes from an input; a parser reads framed records and opens no files, sockets or clocks. Anything specific to one provider lives with its source, never in admission, storage or the daemon.

### External formats

A source reads data as an external service or program produces it: the vendor's export, the program's database, the protocol's bytes. A format the operator once invented to hold data in the meantime is not a source format; exceptions exist but are the exception. Sinex therefore never ingests a stand-in tool's database, CSVs or merged products, temporary capture envelopes as a permanent format, merged sleep, hand-filtered piles, title classifications or merged web-history ledgers; their purposes are served by derivations over the primary inputs.

Journal JSON exports from `journalctl -o json --all` are staged with
`stage --parser journal-json PATH`, or discovered under the `journal-json`
directory of an input root. Each line is a complete vendor entry; a final
line without a newline is read at EOF. The export retains its original
bytes and journal cursor and produces the same journal and systemd state
readings as live capture. Live capture continues to read its timestamped
spool through the separate `journald` format. The finite export source is
`machine.journald-export`; the continuous `machine.journald` source retains
its live freshness expectation.

### Filesystem capture scope

Live file watching uses configured absolute `roots`, directory basenames in
`skip`, and absolute subtrees in `excluded_roots`. Excluded subtrees take
precedence over roots. The same scope applies while installing watches and
before writing notifications, including directory moves across its boundary.
A move with one selected endpoint records that endpoint as moved in or moved
out; an excluded endpoint does not enter the spool.

Omitting `skip` selects the documented defaults `.git`, `target`,
`node_modules`, `.direnv` and `__pycache__`. An explicit empty list disables
those basename exclusions. An explicitly selected root is not excluded merely
because its own basename is in that list. The capture's own spool is always
excluded by its actual location, preventing output from feeding back into
capture. Other generated directories and application state are deployment
choices expressed through `excluded_roots`, not names learned from one host.
Unknown options, malformed lists and non-absolute paths fail validation.

These options govern live acquisition. They do not remove records from an
already stored material or rewrite historical file-watch spools.

### Network flows

The Sinnix lake's `network.netflow` parser stores each JSONL record in its
material. Starting at parser version 5 it emits `lake.observed` for flows with
a remote endpoint. A flow stays in the material only when both endpoints are
loopback addresses (IPv4 `127.0.0.0/8` or IPv6 `::1`), or both are the same
unicast address. IPv4-mapped IPv6 addresses are compared as IPv4 addresses.
Two different non-loopback addresses stay as an event, since the file does
not identify which interfaces the host owned when it recorded the flow.
Missing or invalid addresses also keep their observations. The parser still
tracks every record's sequence for capture gap reporting.

Each capture-lake binding also accepts `material_only = true`. It retains
the original JSONL material without producing ordinary per-record events,
including `lake.observed` flow rows. Envelope validation and sequence tracking
still read every record, and genuine sequence gaps still produce
`capture.gap`. This option works for any capture-lake source, allowing a
deployment to select interpretation separately from original material
retention. It defaults to false and is stored in binding settings for replay.

For example, a NixOS deployment can retain flow material without per-flow
events:

```nix
services.sinex.sources."network.netflow".options.material_only = true;
```

This changes how selected bindings are read; it does not delete existing
events. The source's default local-flow rule can still be applied to
[earlier readings](lifecycle.md#material-only-readings). The original flow
bytes remain readable in their material.

### Window managers and terminals

A window manager and a terminal are data sources, captured like any other (Hyprland and Kitty among them). Each sits behind an interface for its role, so the window, workspace and terminal-session kinds that derivations and views read do not depend on which program produced them, and adding another window manager or terminal is a new source behind the same interface.

## Inputs and materials

**Materials are source-shaped and large.** A growing input rotates into immutable parts at a size or time bound (default 100 MiB or one hour, configurable per binding). The bounds are targets, not ceilings: an oversized record is stored whole. One material per event or per poll is a defect. An open part is written outside the content store, flushed before any event citing it is committed, and carried by its synced length; after a crash it is truncated to that length ([materials](materials.md) defines parts and revisions).

**Bytes, never paths.** A path reference is never enough. Every byte a record depends on (an audio segment, an attachment, a referenced file) is held as material.

### Input shapes

One driver per shape, shared by every source of that shape:

| Shape | How change is detected | Material |
|---|---|---|
| append-only file | the change classifier: `statx` key, head hash, sampled windows and the racy-clean check; a full read only at start and after a watcher overflow, never on a schedule | appended bytes up to the last complete record as a new part; a rewritten, replaced or truncated file as a fresh revision, earlier material kept. Where a format's last record can still grow (a log entry taking continuation lines), the cursor rests at that record's start and remembers its bytes' hash: a later read passes over it unchanged, or reads it again grown and removes the earlier reading |
| SQLite database | one read-only read transaction per poll, committed WAL frames included; rows after the cursor plus open keys; deletions by the declared deletion check | the rows read, one line per row with its table and rowid, in a rows part |
| directory capture | per file, the change classifier; a path missing from a completed scan is recorded apart from any move | each changed file, or the whole selection, as a [PAX tar material](#directory-captures) |
| journal | the journal cursor | journal export-format bytes in rotating parts |
| live IPC stream | the stream itself | captured bytes with capture timestamps in the stream's spool ([streams](streams.md)) |
| live media | the capture process | encoded segments in the media spool; a segment and its sidecar are synced before they get their final names, so a listed segment is always whole |
| API cursor | the provider's cursor or page token | each response body as received, with its request metadata; the cursor it was asked with is recorded whole in an input's first part and every 256th, and otherwise as an exact change from the previous part's cursor with the BLAKE3 digest of the whole |
| export archive | the archive's hash | the archive stored as received; records located in its member stream; one forward pass serves every binding that reads the archive, each with its own parts and cursor |
| file drop | new files | each file as received |

### SQLite as rows

A database Sinex polls is captured as rows read in one committed read transaction, never as a page, file or WAL image, and there is no snapshot stream beside the row stream.

- The database is opened read-only, never with the create flag, never with `immutable=1`, and never by copying the main file, WAL or `-shm`. A locked database reports `busy` for that poll and is retried without advancing the cursor.
- A WAL database whose provider has it closed can leave a `-wal` holding committed frames and no `-shm` wal-index, in a directory the daemon must not write. When the ordinary read-only open fails for that reason, the read uses SQLite's own in-memory wal-index instead (the `unix-none` VFS in exclusive locking mode, still read-only): SQLite's WAL recovery builds the index from committed frames only, and no file is created or written beside the database. That index does not coordinate with a writer, so it is used only while no `-shm` exists, and the database and `-wal` facts (identity, size, times, WAL salt, `-shm` presence) are compared before and after the read; any change reports the read unavailable ("provider changed the log during a private-index read") and the next poll retries. Such a part's manifest records `"wal_index": "private"`.
- Row values keep SQLite's value types: BLOBs stay bytes, integers keep their precision, and null differs from a missing column. Unknown columns and new tables are captured.
- Mutable tables are read as open keys plus a periodic full pass. Reading a table as append-only needs a documented provider guarantee and a generation or reset check.
- Rows deleted in the source are found by comparing keys and row hashes, because a cursor cannot see a deletion. This is the shape's declared change model, run at the source's `deletion_check` cadence (default daily); it is part of reading the source, not a repair pass. The comparison is each completed full pass (the first read after a start, then at the reader's full-pass interval): a row the reader stored that the pass does not return gets a removed-at-source reading at its stored line, and the pass's material ends with one line naming the rows it found missing, outside its records. A read that is not a full pass, a pass cut short and an unavailable database infer nothing. A source whose provider expires its own rows (Chromium history) records nothing for a missing row. A replay of a rows binding reads those closing lines again and re-issues each removal for the reading the replay offered from that row (matched by the stored line's row ID within one database generation), so a replay never revives a row the source deleted. A tombstoned part splits a binding's parts into separate replay sequences; a removal recorded after the tombstone is not applied to readings replayed from the sequence before it, so a replay of the earlier sequence can bring such a row back as present.

### Imports kept as received

A file, archive or package the operator hands to Sinex (`stage`, `import`, a file drop) is stored byte-for-byte as received.

- An account archive is stored as the archive, not as extracted files.
- A SQLite file staged once (an export, a browser's history file) is stored as received, and its rows are also read in one read transaction into a rows part; events point into the rows part.
- A vendor package with a SQLite member is stored whole, and the member's rows are read into a rows part the same way.
- Rows-not-images applies to databases Sinex polls live. It never removes an original input the operator supplied.

### Change models

Each source declares one change model: append-only; rewritten and trimmed by its writer; updated rows; soft delete; hard delete; provider-reported delete; snapshot. A change in the source always produces a newer reading while earlier material is kept.

- **Soft and hard deletes** found by a full pass become a newer reading in state "removed at source" ([events](events.md#removed-at-source)), located at the bytes that show it (the key list of the pass). Sinex's own data is never deleted by it.
- **Provider expiry.** A record the provider expires itself (older than the declaration's `expires_after`) is expiry, not deletion: nothing is written and the earlier readings stay live.
- **Provider-reported deletes** (IMAP `EXPUNGE` or `VANISHED`, a Gmail delete) are deletion events. A deletion is never inferred from absence in a sparse or incomplete response.
- **Histories that rewrite themselves.** Records with their own start time are keyed by `(start, command bytes, n)` with `n` persistent across revisions; histories without timestamps are aligned against the writer's rewrite model, and ambiguity creates records rather than dropping them ([events](events.md#alignment-of-rewritten-histories)).

## Directory captures

A directory capture (a notes vault selection, a document root, a device's file tree, an application's state directory that is not a database) is stored as a POSIX PAX tar material, because tar is a standard container whose extended headers carry every file property a restore needs and whose members other tools can read.

- Members carry raw byte file names (no UTF-8 conversion), mode, owner, nanosecond times, extended attributes, POSIX ACLs and sparse-file maps in PAX headers.
- Record offsets are member offsets in the tar stream; the [`hashed-blobs` crate](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md) provides member access.
- An unreadable entry is recorded as an entry failure with its error, never omitted and never read as removed.
- GNU tar is the independent restore oracle in tests: extracting the material with GNU tar reproduces names, bytes, extended attributes, ACLs and sparse layout.

The documents source automatically sets `locate_media` for a declared
Downloads root. It uses a separate `#located` binding, so the first scan
establishes file facts independently of an older byte-copying `#directory`
binding. Video and audio are identified from their first 4,096 bytes and hashed
as a stream. Their listing members retain file metadata and media type but
have zero data bytes; other files retain their usual member bytes. Unchanged
files reuse admitted facts after restart. See [located files](materials.md#located-files).

The library source's `ollama_blobs_metadata` option lists root-relative Ollama
blob directories. Only direct regular-file children named `sha256-` followed by
64 lowercase hexadecimal characters use metadata capture. They record available
file facts and locations as `document.captured`, without opening, hashing,
probing or preparing their contents. Their content identity and media type stay
unknown; the filename is not a verified digest. Unchanged facts survive restart,
and disappearance is recorded without deleting earlier observations or bytes.
Other files, including authored control vectors, nested paths and unrecognized
model children, keep the root's normal full capture. The option defaults empty.

The library source's `metadata_only_roots` option lists root-relative trees
whose files receive the same file-facts and location capture. Use it for
re-downloadable contents, such as the Steam `steamapps/common` tree. A
neighboring tree keeps its normal capture policy. The option defaults empty
and does not remove any bytes the archive already holds.

Restart restoration also reads stored older-format framed-directory materials by their immutable manifest format, preserving their IDs, bytes and record offsets. Their modification time remains a historical modification time; absent change time is unknown. Before treating an unchanged older-format file as current, the reader hashes a stable current file observation and establishes its current change-time baseline only when the bytes match. Equal bytes create no new material. Saved memory has one tagged encoding that records the admitted snapshot position it was saved through. Facts taken from framed-directory parts are saved again with their change times through admission even when no content changed, keeping the existing material and admitted byte boundary. A failed or lost acknowledgment leaves that save pending until the checkpoint's committed cursor is acknowledged. Newer admitted records after a saved snapshot override its older facts. Metadata traversal may continue behind an older-format snapshot to recover original removal locations for its saved files, without resurrecting removed files. Each part is bounded by the current cursor or the newer part's stored `previous_through`; missing or contradictory evidence is diagnosed. New directory capture continues to write PAX tar.

History pages include the part holding the saved memory and stop there before
fetching older manifests. If the reader still needs older original locations, it
continues from the part before it. A saved memory part outside the current chain
does not shorten restoration.

## Capture survival

Shell integration reports that the session socket cannot receive are written whole to a queue beside the socket. When capture starts or resumes, it appends queued reports to its regular spool, syncs that spool, and removes the queued files. A send that stopped partway through may be repeated; the command execution key identifies the same command. The queue has the lifetime of the configured socket directory; with a runtime directory it survives listener restarts within that login, rather than a reboot.

Capture survives everything downstream of it: the broker, the database, admission and upgrades.

The session producer uses one dedicated async scheduler worker so transport tasks keep running while the main loop reads spools synchronously. Captures run on their own threads, and source startup and health snapshots use the blocking pool. The async worker count is independent of the host CPU count.

- **Spool first.** Capture starts before any NATS or database connection and keeps spooling while either is down. Only a local fault (a failed spool write) ends capture, and that becomes a health error.
- **Sending follows the producer client.** Capture programs outside the daemon send through the [producer client](producers.md#the-producer-client): saved before sent, retried forever, material acknowledged before the events that cite it, and [refusals](producers.md#refusals) that advance the binding instead of stalling it. Only acknowledged, closed segments behind the committed cursor are removed from a spool.
- **Fairness.** Each normal daemon read round completes one driver poll per polled binding, including every admission reply and the driver acknowledgment, before visiting the next binding. It never splits an atomic material to yield, and only an observed end-of-input decides that an append file is unchanged. The session producer likewise shares material turns across bindings. Explicit staging, crawl and library reads drain their requested inputs to end-of-input. Local capture health reports unpublished bytes from spool lengths and acknowledged cursor offsets, and the number of pending transport frames.
- **Full disks.** Nothing is dropped silently and nothing is deleted to make room. Producers pause on a full filesystem; a live stream's overflow becomes a counted [gap](#gaps), and a disk failure a visible fault.
- **Declared priority.** Normal inputs declared as live streams use the existing Live acquisition, parser and writer lane; other polled inputs use Bulk. Explicit staging and replay remain Bulk even when their source can also capture a live stream.
- **Cursors.** A cursor records admitted progress: it never moves past data that has not been read, an empty fetch is not "caught up", and positions are saved only with committed rows. Bytes being stored does not mean their records were read.
- **Restarts** resume from committed progress and stored material, including CSV headers, JSON context and partially read archive parts. A reader holds an acquired material while admission retries.
- **Child processes** run with interruptible lifetimes and a recorded exit status; a nonzero exit is a failed attempt, never an empty reading. A screen still or audio segment that fails is published to the media spool as a gap segment for its output and interval, and capture continues with the other outputs and the next interval.
- **Upgrades** may pause capture briefly; the spool covers the pause. A deploy that drops nothing is welcome but not required, and is not a reason for process topology.

Capture records a product delivery as `extra.signal_origin`, containing the sending product and delivery identifier. Desktop notification capture obtains this marker from the sender's delivery hint. Standing rules exclude marked events before grouping or aggregation, so a product's own delivery cannot trigger another notice.

## Gaps

Every interval in which a stream may have missed data is one `capture.gap` event: stream, start, end, reason, and a known or unknown missing count. For every live stream the spool writes it: a stream that could not run (`disconnected` when its source ended or is absent, `capture_failed` when its capture failed or cannot start) is marked in its spool directory, surviving a restart. The next captured line is preceded by a gap record from the first time it could not run to when the capture that delivered began, and the drain reads that record as the source's `capture.gap` before the source's parser sees any record ([streams](streams.md)). Every other source uses the same event.

| Reason | Meaning |
|---|---|
| `overflow` | a local queue or kernel buffer overflowed |
| `disconnected` | the stream's source or broker connection dropped |
| `encoder` | an encoder dropped frames or samples |
| `capture_failed` | a capture program did not start, exited with a failure or wrote nothing for one interval (a screen still, an audio segment); the gap's stored record holds its exit status and error output |
| `provider` | an expired sync token, a failed or partial page, a history 404 |
| `sequence` | a gap in the source's own sequence numbers |
| `stalled` | a continuous source silent past its `silent_after` |

- Sequence numbers are assigned before enqueueing, so omissions stay countable. `bus.connection` events hold connection start and end only.
- Numbered lake envelopes compare valid records of the same host, lane and declared boot or session generation. A gap shown this way is a `capture.gap` event with reason `sequence`, located at the later source record. `sequence.first_missing` and `sequence.last_missing` are inclusive; their difference plus one is the missing count. A parse failure makes the interval through the next valid record unknown. An unqualified decrease leaves the generation unknown; an explicit generation change starts a new baseline. Committed parser carry preserves comparisons across restarts of the binding. A new rotated binding begins with unknown continuity rather than inferring loss before its first record.
- An inotify rescan flag records `capture.gap` with the watched roots, unknown start and end, and reason `inotify_overflow`, then scans the roots again to install watches for new directories.
- **A gap is recorded, never filled by invention.** Where a provider signals lost history (an expired Gmail history ID, an expired Health Connect token, an IMAP UIDVALIDITY reset, an inotify overflow), one full read of that input runs and its result is a newer reading; it cannot reconstruct the lost intermediate changes.
- **Continuity per interval.** Each source over each interval has a coverage state ([completeness](#completeness)). An empty result over an unknown interval is never "nothing happened".

## Source health

Status keeps these facts per source; [interfaces](interfaces.md#status) presents them as one `sources` relation, with gaps, inputs and shape history as further relations:

- the input state ([input states](#input-states));
- parser version; last attempt and its outcome; last record captured and last admitted; cursor; oldest backlog;
- raw records and bytes against admitted events; failures and the refusal rate; sampled counts and exemptions; gaps;
- "ran, only repeats" distinct from "did not run".

A registered command or a live process does not establish capture; only admitted records do.

- **Read outcomes are one current coverage reading per binding.** Each binding on each host, and each input discovery finds unreadable, has one live `source.coverage` reading: a coverage state of the shared vocabulary. A read admits a newer reading when its state or reason changes. A scheduled source also refreshes its successful read time after half its expected interval, so an input with no changes stays healthy. Reads between these updates write nothing. A read in which the reader held off (a provider's backoff after a refusal, its own interval between requests) looked at nothing and records no outcome, so a failed request stays the binding's current outcome until a request succeeds. Earlier readings stay in history as archived readings. A restarted daemon continues from stored readings of the current `source.coverage` kind version; client output masking does not hide its own binding state from the reader. Older kind versions remain historical evidence and do not supply the current binding state; a malformed reading of the current version is reported as an error. An explicit one-time read (`backfill`, `stage`) records its own outcome. These readings are inputs of the [coverage read model](#completeness), which states coverage in the shared vocabulary.
- **Not present yet is not missing.** An input that does not exist yet (an export never staged, a device never attached) is `unavailable(not_present)`, waiting for input: status shows it as such, and it writes no coverage reading. An input that exists but cannot be read is missing, with the reason; once it can be looked at again, a newer reading replaces the missing one.
- **A binding the plan no longer names is not failing.** When discovery on a host
  still plans a source but no longer names one of its bindings or inputs (the
  input was moved or removed from the configuration), the daemon stops reading
  that binding and replaces its missing reading with one that says it is no
  longer planned. The missing reading stays in history, so status at an earlier
  position still shows it; a different input of the source that still fails keeps
  the source stalled.
- **A stream that cannot run says so.** A producer lists every capture stream it owns and cannot run (a missing program, socket or capability, or a source that refuses the connection) in its local health report (`unable_to_run`: spool, reason and since when), logs each when it becomes unavailable, when its reason changes and when it runs again, and shows a planned binding's state as `unable to run` until its capture delivers a record. `sinexctl status` includes that report. A stream's capture that records gaps (Hyprland) writes the interval as a `capture.gap` when it resumes.
- **A capture stream belongs to the producer that runs it.** The daemon runs no capture stream: a capture unit (`sinex-capture`, for the journal and udev) or the session producer runs each in its own environment and checks the programs and capabilities the stream declares there. The daemon's discovery reports every capture stream as `producer_reported` and checks only the spool it reads, so a program absent from the daemon's own `PATH` never makes a captured source unavailable.
- **One run per source while it is read.** The daemon holds one source run per source, parser version and host for as long as it reads that source, and one run for the coverage readings, ending them when it stops; a read round starts no runs.
- **Expectations as data.** The daemon writes every source's declaration to `registry.sources` at start: its shapes, purpose, kinds, expectation, `silent_after`, `every` and `expires_after`. The `sources` query unit reads them, so a quiet source and a dead one are told apart from rows, not from code.
- **Runaways.** A day's volume above `runaway_bytes_per_day` is reported as a runaway, so noise is found and fixed at its source.
- **Disk runway.** Status always shows free space and the days remaining at the measured write rate, with a warning below 14 days. Nothing is refused for space; capture pauses only on a truly full filesystem.

### Input states

An input has exactly one state at any time. The `sources` relation computes it
from stored facts, in this order:

1. An exclusion produces `state: excluded`; `reason` and `exclusion` carry its text.
2. A live current `source.coverage` reading marked `missing` produces `stalled`,
   with its reason also in `last_error`. A continuous source with a prior source event
   is also stalled after `silent_after` without another source event; a cadence
   source is stalled when its newest coverage interval ended more than `every` ago.
3. A source with neither events nor a coverage reading, but with a found input
   whose existing history waits for acceptance, is `waiting`; `waiting_bytes`
   carries the bytes those histories hold. Without such a history it is
   `unavailable`, with `reason: not_present`. An export never staged is waiting
   for input.
4. A source event or associated current coverage reading seen within the last hour
   produces `capturing`.
5. Every other input is `quiet`. Export and on-demand sources do not become stalled
   merely because their recorded events are old.

Startup copies configured exclusions by source name to `registry.sources.exclusion`
and clears that column for sources no longer excluded. The source query owns this
classification for online status, offline status and `doctor`.
It evaluates current health against the query's clock.

At an explicit `as of` position, `sources` lists sources named by readings or
coverage visible to the caller at that cut. Counts describe retained readings
live at the cut. First, last and seen times come from retained readings admitted
by then. The latest still-live missing coverage reading supplies its recorded
error, even if it used an older kind version. Historical declarations,
exclusions, input health and unpositioned failure counts are unknown and return
`null`. Past source rows require recorded evidence. Current grants apply
to historical evidence. Select individual event rows for lifecycle operations
at a historical position.

The `gaps` relation projects recorded capture gaps at the accepted cut,
under the caller's current grants. Admission run lifetimes describe the
admission process. A capture gap's bounds come from its stream, and each
unknown bound stays unknown. A completed directory walk establishes which selected files were
found at that check. Read-attempt timestamps record when Sinex looked and
do not establish temporal coverage. A failed subtree cannot establish that
its members disappeared.

The input states:

| State | Meaning |
|---|---|
| `capturing` | a source event or associated current coverage reading seen within the last hour |
| `waiting` | found, with existing history not taken in until it is accepted |
| `backlogged` | reading, with records waiting behind the cursor |
| `quiet` | nothing new, within its expectation |
| `stalled` | a current coverage reading marked `missing`, a continuous source silent past `silent_after`, or a missed cadence |
| `held` | a remote producer that was capturing has not reported past a point while out of contact ([hosts](hosts.md#contact-held-data-and-coverage)) |
| `unavailable(cause)` | `not_present`, `permission_denied(grant)`, `awaiting_credentials` or `not_applicable` |
| `excluded(reason)` | the operator's exclusion |
| `finished` | a one-shot stage that read everything |

The state itself is never stored; it is computed from exclusions, current
coverage readings, cursor and producer facts, last-seen time and the declared
expectation.

## Completeness

Three questions always have an exact answer: what does Sinex hold, how is it known to be complete, and how did each fact get here. A quiet source and a dead one look different everywhere, and missing data is visible as missing in every answer, not only on a status page.

**Coverage** is, for each `(source, input, interval)`, one of `complete`, `gap(reason)`, `unknown`, `outside_span`, `not_yet` (its next opportunity has not come), `excluded`, `unavailable(cause)`, or Sinex's own `held` ([hosts](hosts.md)). The other seven states are the vocabulary shared with Polylogue and with `fill` ([query-language](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/query-language/README.md)). It is computed from expectations, cursors, material time spans, export spans, gaps and producers' capture reports.

- **The coverage read model** is maintained from the commit log with a consumer position, like search, at hour grain per input, so a day grid or a minute lookup is an index read. It is never a second source of truth: resetting its position rebuilds it from events. Source health, recall's coverage header, fill, Lynchpin-retirement parity and the Sources grid all read it, so they agree.
- **A coverage facet on every timed answer.** A query over events with a time span returns, beside its rows, `coverage: [{source, complete_fraction, gaps, unknown}]` for the sources whose kinds it read. A count over a span with any coverage that is not complete is marked `lower bound`. An empty answer over an unobserved interval never reads as "nothing happened".
- **Accounting identity.** Per material and per input: records framed = admitted + repeats + revisions + removed at source + failures + accounted headers. Every number on the inputs board is a sum over this identity, and a mismatch is a defect, not a status.
- **Silence has a deadline.** A continuous source silent past `silent_after` becomes `stalled`, records a `capture.gap` with reason `stalled`, and raises one interrupting notice per stall, with its evidence, the last success and a next action: "Shell history (Atuin) stopped: no record since Tue 3 Mar 09:14 although zsh history recorded 212 commands since; the reader reports `database busy` on every poll." Recovery clears it, and a later catch-up read never deletes the gap. An unchanged successful poll is never a stall, and low counts alone never raise one.
- **Expiry race.** For a source with `expires_after`, status shows the margin between its last capture and the provider's expiry, and a notice fires before data is lost at the provider (interrupting when the margin is below one poll period). Placing such pollers on an always-on host is the structural fix ([placement](hosts.md#placement)).
- **Export freshness.** For export-only providers, status shows the newest covered day per product and how old the newest export is, so "take a new export" is a prompt with a reason.
- **Watches.** Stall (interrupting), expiry race, runaway volume, refusal-rate spike, disk runway below 14 days, new input, parser arrival and stage finished (passive) are shipped rules ([watches](interfaces.md#watches)).

## Retention and redundancy

**Nothing is deleted by time.** Not materials, spools, self-observation, gaps or the confirmed stream. There is no garbage collection of source materials; only crash-left unreferenced files are removed. Removing data is the operator's act through the [lifecycle](lifecycle.md), and disk space is the operator's concern.

**Capture scope is chosen deliberately.** Self-capture loops are prevented at the feedback path. Known unwanted historical periods can be omitted from the acquisition selection before import; generated filesystem subtrees can be excluded through source settings. Journal messages are not discarded through substring lists or heuristics fitted to one machine's logs. These choices do not impose automatic retention on already stored material.

**Redundancy is by design.** The same fact seen by several sources stays several records; [fusion](derivations.md#fusion) relates them where a family is defined. Only double import of the same content is prevented.

**Sinex observes itself as a source.** Its own telemetry is captured as `sinex.telemetry` events backed by materials, through the same admission, commit log, visibility, replay and query path as every source ([storage](admission.md#storage-representation)). Activity derivations select their declared kinds and never treat these samples as operator activity. One snapshot of several gauges is one record. The write rate is bounded by declared sampling of current gauges, and nothing Sinex logs about its own capture is captured back into a loop. Excluding `sinex.telemetry` stops sampling and spooling.

Google Assistant exports name recordings with local clock values but supply no zone alongside each filename. Their readings carry `extra.time_note` so a reader sees that the event time can differ from the local clock time.

## Common record rules

Every source follows these.

- **Every retained record is accounted for.** A record selected for interpretation yields an event (generic or typed), a declared material-only outcome, or a record failure citing its bytes. An explicit material-only binding retains its original records without ordinary event rows; validation and sequence-gap accounting still apply. A list item or time-series sample is a record even when the vendor wraps many in one JSON array, bin or file. Media segments retain frames and samples addressable by relative time. Administrative headers are metadata, not activity. No parser silently combines records to reduce the count; coarser figures remain derivations.
- **Nothing plausible hides a gap.** Unknown categories stay queryable raw records marked untyped; a malformed known field becomes a record failure with its bytes kept. No parser returns a plausible zero, empty string or current timestamp in place of missing evidence.
- **Identity.** Provider IDs scoped to the account, device and database generation; never a display name, mutable title or file position when a provider ID exists. Repeated equal commands, messages, plays and samples stay distinct unless evidence shows they are the same record. File offsets are byte offsets, never array indices or line numbers. The key model itself is in [events](events.md#identity).
- **Time.** Event time, acquisition time and processing time are separate. Source precision, zone text, uncertainty, boot and monotonic clocks and device clock samples are kept. Civil dates stay dates, not midnight UTC. Ambiguous daylight-saving times stay ambiguous unless the source resolves them. A vendor's daily total is a legitimate source record, distinct from a Sinex daily derivation. The time model is in [events](events.md#time).
- **Change and partial reads.** Source changes create newer readings while earlier material is kept. Missing paths, refused APIs and incomplete scans are unavailable or partial, never completed and empty. An oversized valid record is processed whole.
- **Credentials** come from runtime files and never enter material, cursors, diagnostic arguments or logs. Encrypted source values (cookies, password-manager exports, end-to-end chat stores) stay encrypted as captured unless the normal authorized client supplies plaintext; Sinex adds no new key access.
- **Capture is read-only.** No source mutates a provider, sends mail, edits a ledger, submits a form, replays a POST or changes a device setting.

## Performance of capture

Live file watching skips create, write and metadata notifications for
recognized SQLite shared-memory indexes (`-shm`). SQLite can change this
transient index during reads. Recognition checks the file itself, and file
watching still records write-ahead log changes, moves, renames and deletions.

Targets are stated per event and per byte so any host can check them: raw records per second, raw bytes per day per source, admitted events per second, database and index bytes per event, WAL per event, peak memory, oldest backlog and derivation lag. Absolute rates are reported together with the host that produced them. The admission throughput target is in [admission](admission.md#performance); capture's own targets are:

- **Freshness.** Discrete live records are visible within 5 s at p95; media within one closed segment plus 5 s; polling sources within their declared interval plus 5 s. A catch-up drains at a net positive rate while live capture continues.
- **Admission on real shapes.** Throughput is verified on dense, real-shaped records (fitness points, audit records, telemetry, journal entries), not only on a synthetic count.
- **Memory** scales with read buffers, parser carry and the largest record being parsed, never with the input or its history. File, archive and media bytes stream into storage; no whole-file byte buffer is required.
- **Coverage reads.** The Sources grid over 7 days and all sources answers in ≤ 100 ms from the coverage read model (one row per input-hour); the coverage facet adds ≤ 10 ms to a query; stall detection follows `silent_after` within one evaluator tick (≤ 60 s).
- **Upstream page limits** are paged to exhaustion, and a limit the provider imposes is recorded as its coverage.
- Performance is measured as paired benchmark runs ([testing](testing.md)); no test asserts elapsed time.
