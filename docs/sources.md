# Sources

How Sinex captures: what a source is, how it is declared, which inputs it reads and which materials it stores, how capture survives everything downstream of it, how gaps, input states and coverage make completeness visible, and the rules every source's records follow. The material model and staging as a concept are in [materials](materials.md); records, readings and identity in [events](events.md); the base-layer streams and their spools in [streams](streams.md); each source family and the catalog of sources in [source families](source-families.md); the producer wire contract in [producers](producers.md); privacy in [privacy](privacy.md); capture from other hosts and devices in [hosts](hosts.md); status presentation in [interfaces](interfaces.md#status).

## Purpose

Sinex keeps selected digital activity as source-shaped material so the operator and agents can recover what happened and derive better interpretations later. The operator chooses capture scope: sources, inputs, filesystem roots and exclusions, and accepted historical ranges. Within that scope, retained records keep the fields their input carries. Retaining original material, interpreting its records as events, and indexing those events for text search are separate choices. Uncaptured scope and missing data must not be presented as "nothing happened".

Scope is every input that is not an AI session: shell and terminal, desktop state, browsers, account archives, mail, calendars and contacts, finance, health, wearables and phone, location, social and chat, media and reading, code and work records, notes, documents and files, filesystem, audit and network, journal and machine records, audio and screen, and the operator's own acts and self-reports. [Source families](source-families.md) state each at full fidelity. Polylogue acquires and parses AI sessions, including AI members inside account archives, and sends its materials and `polylogue.*` events through the ingress ([producers](producers.md)); Sinex has no AI-session parser.

Source state is read through query units: `sources` is the coverage grid, `inputs` the discovered inputs, `gaps` their gaps, and `stalled` and `not-captured` are shipped saved questions over them ([query](query.md)). A saved question is offered only when its relation and observations exist.

## Capture by default

`services.sinex.enable = true` enables discovery of implemented sources and automatic following of new activity at their eligible inputs. Earlier data found with a new input waits for the operator to accept its acquisition plan. An existing binding resumes its already accepted scope from its cursor after a gap. See [adopting existing files](operations.md#adopting-existing-files) for the plan and its acceptance.

**Waiting histories.** A binding not yet recorded by a read or a stage is decided when discovery first proposes it. Its input is new activity, and is read whole, when it is a spool (Sinex's own capture, not yet admitted), when it holds no bytes yet, or when its file or directory was created after Sinex began following the source on this host. Any other input's existing bytes are a waiting history: the binding is recorded with the bytes the input held, and nothing of them is copied or read until they are accepted.

- **An append-only file follows from its boundary.** It is read from the end of the last record its existing bytes decide; a trailing record its framing cannot yet decide is read when it completes. While the history waits, a new revision that still begins with the waiting bytes (a writer that replaces the whole file with its history plus new records) is read from the boundary, so the new records are kept. A rewrite that changes the waiting bytes moves the boundary to the new revision's end instead of reading the file again, because the records added since the last look cannot be told apart from the history there.
- **SQLite tables appended in rowid order** follow rows above the largest committed rowid at first sight. The position belongs to that database generation. A replacement database stops the read while history waits.
- **IMAP** starts at the selected mailbox's UIDNEXT, even when the account configuration file is new. Discovery leaves the network request to the remote round. The reader needs both UIDNEXT and UIDVALIDITY before fetching messages. A change of UIDVALIDITY stops the read while history waits.
- **Other shapes wait whole.** Mutable SQLite tables, directory captures, export archives and other provider cursors without a reliable boundary read nothing until their history is accepted. The waiting history records the reason. For a provider-backed input the bytes measured are those of its local configuration file.

The waiting history survives later plan passes and restarts. Status lists waiting histories, largest first, with their existing bytes, whether the binding follows new records, and the reason when it does not. When a source with previous readings misses its deadline, its stall reason also reports if any input cannot follow new records until its history is accepted. Other inputs may still be able to follow. A waiting append-only prefix alone does not block new records.

Preview one whole history with `sinexd admin accept-whole-history --database URL --dry-run BINDING`. This leaves the history waiting. For Chromium visits the preview reads the selected file and counts visible live readings by earlier binding with the same visit ID, exact instant and nonempty URL. Titles and durations can change. Sealed readings are excluded. A missing or unreadable file fails the comparison. Accepting both profiles keeps both sets of readings, including matches. The file can change again before capture.

After both histories have been accepted, compare the live readings from the two recorded bindings. A matching visit needs the same native visit ID, exact visit time and nonempty URL. The current file may have expired older visits. To correct confirmed overlap, preview an archive of only the matching imported event IDs and inspect its cascade before applying it. Earlier visits and other records from the same material stay available. Keep the operation ID for restore.

To accept an entire input, select its exact binding from `sinexctl status --all --json` under `waiting_histories`. With operator approval for that input and sinexd stopped, run `sinexd admin accept-whole-history --database URL BINDING`. This accepts only a binding with `following=false`. Restart sinexd and check source readings. The command authorizes the normal reader to import existing records and follow new activity on the next plan. It does not stage sibling inputs or reset any cursor. Provider locks can still delay committed reads.

**Discovery** finds applicable inputs at canonical locations: the host layout registry, XDG locations, each tool's own configuration and the configured accounts. A location names a root (home, XDG data or configuration, the runtime directory, an application's environment variable, a named root the host declares, the spool) and a path relative to it; where a source reads is never a per-source setting. It runs at start and during operation, so a new browser profile, mail folder, device, journal namespace or repository is captured when it appears, without a restart, and a passive notice names the new input. Existing roots expand by their provider's own rules (browser profiles, ledger includes, note attachments, archive members, git worktrees, device channels). There is no recursive search of the whole host; inputs are found where their programs put them.

Discovery gives every input one availability before any record is read: **capturing** (found and read, or captured into a spool), **unavailable** with its cause (undeclared root, not present, permission denied, awaiting credentials, not applicable, failed), **excluded** with the operator's reason, **on demand** (records written only by request, so there is no input to find), or reported by a session producer. Whether a capturing input is current, backlogged, quiet or stalled comes later, from its records and its declared expectation. Inputs that only a session producer captures are reported from their declarations and never probed from the daemon's account; explicit local or archived inputs of those formats still use local discovery.

When a directory cannot be listed, discovery reports the affected path and cause and keeps bindings from readable siblings. A recursive file search follows local directory links once per device and inode. Transcript and OCR imports skip links below their root. Staged reads confined to granted paths never follow links. Explicit staging refuses an incomplete directory selection.

**A discovery dry run** prints every input with its availability and reason, and the **unimplemented census**: catalog sources with no implementation whose provider's data exists on this host (a Firefox profile, a nushell history), found by checking only their canonical locations. How much of the catalog the host has becomes measurable, and source work can be ordered by what the host has.

**Exclusion narrows capture scope.** A source declaration can supply a default exclusion with its reason. An explicit null includes the source and an explicit reason replaces the default. Status reports the effective exclusion in either case where capture is excluded. Use `exclude.<source> = { reason = "…"; }`, optionally narrowed to one input. Status lists each exclusion and its reason. Typed source settings supply accounts, devices, declared roots and the source's explicit acquisition or interpretation choices. [Privacy](privacy.md) controls what can be read from captured evidence.

**A saved name follows its input.** Live discovery and stopped-spool drain match each persisted source, host, resolved input and part against the readers actually proposed. Parsers distinguish proposed readers. A saved name has no parser and supplies no new reading authority. Keep its original spelling while that still resolves to the same input. A vanished alias can resume through another spelling of that input. A retargeted alias cannot transfer a checkpoint to the new target. At rediscovery a running reader keeps its open input only if the entire binding is unchanged. If the replacement cannot start, the old reader stops and coverage reports the failure. A later plan retries from the saved position. Competing saved names or conflicting settings leave the input unavailable and prevent a drain from sealing its spool.

**Unavailable is a state, never zero.** An unavailable credential, an unreadable path, a missing device or an inapplicable provider is shown as "awaiting credentials", "permission denied" (with the grant it needs), "not present" or "not applicable". None of these is out of scope, and none reads as an empty source.

**What waits for the operator.** Existing history waits for plan acceptance. A paid external API, a missing credential and a new form of third-party capture also wait for the operator. Status names the specific reason, and the source makes no paid calls while it waits.

**Volume is performance work.** No source has a daily cap on records, bytes, file size, history age, fields, attachments or text length. A stream that a host truly cannot admit may declare deterministic sampling of events only, with its raw capture kept whole ([streams](streams.md#sampling)).

## Staging is the entry

[Staging](materials.md#staging) covers native input. An [outside producer](producers.md) can acquire and parse at its own boundary. For native sources:

- **Continuous bindings** are staged inputs generated from the source declarations; there is no second ingestion mechanism for them. A one-shot `stage` of a path, directory or live database is the same act done once, as an operation and a run.
- **Historical import and live sensing are one path.** A live source that restarts after a gap catches up by reading what accumulated.
- **Staging without a parser keeps the bytes.** When no parser matches, or more than one does, the bytes are stored as material with no parser and the candidates are listed; nothing is guessed and nothing is refused. Status shows such material as stored, not interpreted, and [replay](lifecycle.md#replay) with `--parser NAME` reads it later.
- **Live streams are staged as they arrive**, as material chunks in their spools, never only parsed in flight ([streams](streams.md)).
- **Storage sharing preserves acquisitions.** A new stage can share bytes with an earlier material. A repeated source record is suppressed at admission, and continuation keeps the existing stage. See [re-staging](materials.md#re-staging-identical-content).
- **A record's readings must not silently collapse.** Two outputs of one record with the same kind and key but different payloads fail the record, naming the key, rather than admitting one and losing the other; equal outputs are one observation.
- **Replay is how stored data gets a new interpretation.** A changed parser replays the materials it reads; wiping the store is never the route for a parser change.

## One declaration per source

Each source has one declaration in Rust, with its parser and event kinds beside it. The NixOS options (exclusions and real settings), session capture's stream list and tooling are generated from the declarations or checked against them at build time. Registration rejects duplicate names and bindings with no implementation, so a build fails on either. The generated [catalog](../nix/catalog.json) lists every declaration.

| Field | Meaning |
|---|---|
| name | `<area>.<name>`, from the vocabulary |
| intake | an input of one of the [input shapes](#input-shapes), or requests through the API (records the operator or an agent writes, stored as the request's bytes); a producer is a transport, not an intake |
| framing | which bytes complete a record, whether the last record can grow, and whether a rewrite expires dropped records. The append reader uses the selected parser’s framing during capture, restart and replay |
| change model | one of the [change models](#change-models), carried by the shape's driver settings; a shape's typed change-model settings (for example the SQLite `deletion_check` cadence) are source options |
| canonical locations and discovery rule | where the input lives and how its roots expand ([capture by default](#capture-by-default)) |
| material-only records | records the source stores without emitting a reading; a binding can select this for its ordinary records through an explicit setting |
| source record key and reading-order rule | per event kind; the key kinds are defined in [events](events.md#identity) |
| time quality | which clock each time comes from and its precision. A bundled kind can name a fixed quality or pair a timestamp with a `time_evidence` field that supplies source precision or an inherited boundary |
| field hints | per payload field, from the [hint vocabulary](privacy.md#field-hints) |
| correlation identifiers | window, process, session, request and other identifiers the source records; derivations join only on declared identifiers or on time |
| `expect` | when the source should have something: `continuous { silent_after }` (a live stream whose silence past `silent_after` is a stall), `cadence { every }` (a poll), `export { products }` (an export-only provider, whose coverage is the span each export covers; an export is never "stale"), or `on_demand`. A fact about the provider, so it is declared, never set per host; declarations that share a source name declare one |
| `expires_after` | where the provider expires its own records (Chromium history: 90 days; recently-played windows; CI logs); drives the [expiry race](#completeness) |
| `coverage_note` | which periods, accounts or products a material can and cannot contain, beyond `expect` |
| `required_fields`, `probe`, `runaway_bytes_per_day` | fields every record must carry; an optional probe that checks the input is reachable; the volume above which a day is reported as a runaway |
| search | bundled kinds opt in with `index_text` and may name the fields to index. Outside declarations default to `none` and may request `words` or `words_and_trigram` |
| settings | a typed struct of what a deployment varies: accounts, capture devices and regions, poll intervals, and supported capture or interpretation scope; canonical provider locations remain discovery facts |
| acceptance query | at least one question the source answers, written in the [query language](query.md); it is the source's acceptance test |

`expect` and `expires_after` are one declaration, because health expectation and coverage answer one question, when this source should have something. A source declares no excision flag (the [lifecycle](lifecycle.md) is the one way to remove data). Capture scope is explicit deployment configuration, not a parser's guess about valuable content. Sources do not invent host-specific path lists or journal message filters. Sampling, debouncing and changing event granularity require their own design; they are not implied by capture-scope selection.

- **Settings are what a deployment varies.** Per-process plumbing (resource limits, instance counts, batch sizes, bind mounts) is not a setting; it is fixed in the code or the module. Source options are typed and reject unknown fields at start. A setting that changes how a binding is read is stored with the binding, so replay reads it the same way, and changing it never deletes existing readings.
- **Per-user facts are configuration; vendor facts are declaration.** Account names and personal paths come from the deployment's configuration, never from source code. How a vendor writes its data belongs to the declaration: Wykop's timestamps are Warsaw local time because that is how Wykop writes them. Machine-independent setup (units, the access bridge, spool layout, journal capture, device rules) lives in Sinex's own module ([operations](operations.md#deployment)); a deployment supplies only host values.
- **A bad source never takes the daemon down.** A binding that fails its start-up check is disabled with its reason shown in status, and the rest of `sinexd` starts.
- **Event kinds are data.** Rust kinds generate their declarations; outside producers register versioned kinds over the ingress ([producers](producers.md)); a kind without a schema is admitted and marked unvalidated, never refused.
- **Per-field use is declared, never elided.** Each kind's declaration records which fields are copied into the payload and which are read on demand from the raw bytes ([materials](materials.md)). A field read by reference is still captured.
- **Acquisition time comes from the caller.** The binary passes a clock to readers and capture. A spool keeps each receive time even when a later poll reads its bytes. Retrying a held material keeps its original observation. The planner records the configured or host IANA zone for sources that read local times. Replay uses that recorded zone and retains the UTC fallback for old bindings with no zone.
- **Parsers are pure.** A driver gets bytes from an input; a parser reads framed records and opens no files, sockets or clocks. Anything specific to one provider lives with its source, never in admission, storage or the daemon.

### Authored requests

A typed `Request<P>` pairs the source declaration with the decoder used for initial admission and replay. The daemon supplies the authenticated actor, channel when the operation has one, and writing time through the material manifest. A marked moment can predate the act of writing it. The original request bytes remain citable even when the decoder replaces a supplied author with the authenticated actor. Library citations, source observations and forwarded signal frames retain their own validation and framing.

### External formats

A source reads data as an external service or program produces it: the vendor's export, the program's database, the protocol's bytes. A format the operator once invented to hold data in the meantime is not a source format; exceptions exist but are the exception. Sinex therefore never ingests a stand-in tool's database, CSVs or merged products, temporary capture envelopes as a permanent format, merged sleep, hand-filtered piles, title classifications or merged web-history ledgers; their purposes are served by derivations over the primary inputs.

A finite export of a source a live stream also captures (a `journalctl -o json --all` export beside the live journal) is its own source with an export expectation, producing the same readings as live capture, so the live source keeps its freshness expectation.

### Filesystem capture scope

Live file watching takes configured absolute roots, directory basenames to skip, and absolute subtrees to exclude. Excluded subtrees win over roots, at watch installation and before a notification is written, including directory moves across the boundary; a move with one selected endpoint records that endpoint as moved in or out. The capture's own spool is always excluded by its actual location, so output never feeds back into capture. Generated directories and application state are deployment choices expressed as excluded subtrees, not names learned from one host. Unknown options, malformed lists and non-absolute paths fail validation. Scope governs live acquisition only: it removes nothing from stored material and rewrites no earlier spool.

### Local network flows

A flow whose endpoints are both loopback addresses, or both the same unicast address, stays in its material without a reading, because it says nothing about the host's traffic. A flow between two different addresses is a reading, since the file does not identify which interfaces the host owned when it recorded the flow, and a flow with a missing or invalid address keeps its reading too. The source's rule can also be applied to [earlier readings](lifecycle.md#material-only-readings).

### Window managers and terminals

A window manager and a terminal are data sources, captured like any other (Hyprland and Kitty among them). Each sits behind an interface for its role, so the window, workspace and terminal-session kinds that derivations and views read do not depend on which program produced them, and adding another window manager or terminal is a new source behind the same interface.

## Inputs and materials

**Materials are source-shaped and large.** A growing input rotates into immutable parts at a size or time bound (default 100 MiB or one hour, configurable per binding). The bounds are targets, not ceilings: an oversized record is stored whole. One material per event or per poll is a defect. An open part is flushed before any event citing it is committed, and after a crash it is truncated to its synced length ([materials](materials.md) defines parts and revisions).

**Bytes, never paths.** A path reference is never enough. Every byte a record depends on (an audio segment, an attachment, a referenced file) is held as material, unless the operator selected [located capture](materials.md#held-and-located-files) for it.

### Input shapes

One driver per shape, shared by every source of that shape:

| Shape | How change is detected | Material |
|---|---|---|
| append-only file | the change classifier: `statx` key, head hash, sampled windows and the racy-clean check; a full read only at start and after a watcher overflow, never on a schedule | appended bytes up to the last complete record as a new part; a rewritten, replaced or truncated file as a fresh revision, earlier material kept. Where a format's last record can still grow (a log entry taking continuation lines), a later read passes over it unchanged, or reads it again grown and removes the earlier reading |
| SQLite database | one read-only read transaction per poll, committed WAL frames included; rows after the cursor plus open keys; deletions by the declared deletion check | the rows read, one line per row with its table and rowid, in a rows part |
| directory capture | per file, the change classifier; a path missing from a completed scan is recorded apart from any move | each changed file, or the whole selection, as a [PAX tar material](#directory-captures) |
| journal | the journal cursor | journal export-format bytes in rotating parts |
| live IPC stream | the stream itself | captured bytes with capture timestamps in the stream's spool ([streams](streams.md)) |
| live media | the capture process | encoded segments in the media spool; a listed segment is always whole |
| API cursor | the provider's cursor or page token | each response body as received, with its request metadata and the cursor it was asked with |
| export archive | the archive's hash | the archive stored as received; records located in its member stream; one forward pass serves every binding that reads the archive, each with its own parts and cursor |
| file drop | new files | each file as received |

### Directory snapshots

A `dir_snapshot::Directory` declares the relative paths to read and whether a missing file withdraws the source reading. Notes and Maildir use driver-level withdrawals. Documents, Kitty scrollback and experiment runs leave the interpretation of removal markers to their parsers. Each binding supplies its own root and host. Walks use 64 MiB parts by default. Document exclusions and the opt-in media locator still come from the binding.

### SQLite as rows

A database Sinex polls is captured as rows read in one committed read transaction, never as a page, file or WAL image, and there is no snapshot stream beside the row stream.

The source declares the base table, required columns, optional join and change policy together in `sqlite_rows::Table`. The binding supplies the selected path and host. Chromium also confines reads to the selected profile or the narrower stage scope. Steering and machine telemetry derive the table from the registered parser name so live reads and replay use the same table.

- **Sinex never writes beside a database it reads.** The database is opened read-only, never with the create flag, never with `immutable=1`, and never by copying the main file, WAL or `-shm`. A locked database reports `busy` for that poll and is retried without advancing the cursor.
- **The input includes its log.** A read records the database's WAL and journal state with the rows it read, and marks a read during which they changed.
- **A closed provider's log is still read.** A WAL database whose provider has it closed can leave a `-wal` holding committed frames and no `-shm` wal-index, in a directory the daemon must not write. When the ordinary read-only open fails for that reason, the read uses SQLite's own in-memory wal-index instead (the `unix-none` VFS in exclusive locking mode, still read-only): SQLite's WAL recovery builds the index from committed frames only, and no file is created or written beside the database. That index does not coordinate with a writer, so it is used only while no `-shm` exists, and the database and `-wal` facts (identity, size, times, WAL salt, `-shm` presence) are compared before and after the read; any change reports the read unavailable ("provider changed the log during a private-index read") and the next poll retries. Such a part's manifest records `"wal_index": "private"`.
- Row values keep SQLite's value types: BLOBs stay bytes, integers keep their precision, and null differs from a missing column. Unknown columns and new tables are captured.
- Mutable tables are read as open keys plus a periodic full pass. Reading a table as append-only needs a documented provider guarantee and a generation or reset check.
- **Deleted rows are found by comparison.** A cursor cannot see a deletion, so the source's declared change model compares keys and row hashes at its `deletion_check` cadence (default daily); this is part of reading the source, not a repair pass. A completed full pass gives each stored row it no longer returns a removed-at-source reading at its stored line. A read that is not a full pass, a pass cut short and an unavailable database infer nothing. A source whose provider expires its own rows (Chromium history) records nothing for a missing row.
- **Replay never revives a deleted row.** Each removal is recorded in the pass's material, and a replay re-issues it for the reading it offers from that row in the same database generation. A tombstoned part splits a binding's parts into separate replay sequences, and a removal recorded after the tombstone does not reach readings replayed from the sequence before it.

### Imports kept as received

A file, archive or package the operator hands to Sinex (`stage`, `import`, a file drop) is stored byte-for-byte as received.

- Sinex retains the complete account archive. Each CSV member starts with its own parser state, even when two members have the same name. A split or resumed member carries its header into the next part.
- A standalone SQLite file staged with a declared export format (for example, `messenger-sqlite`) is kept as received. The stage commits the image before it reads the rows from that same private copy. Events cite the rows part, whose `acquisition_material` names the image. A retry verifies the input against that image and reuses its material ID. A new stage gets a new ID even when it shares stored bytes with the first. The provider's message ID identifies a repeated record.
- A nonempty write-ahead log makes the main file alone insufficient as a standalone export. Supply a closed, consolidated export. Live bindings and continuously watched formats such as Chromium and Atuin read committed rows, including WAL entries, without saving a database image.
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
- A record's material ID and byte offset select its manifest member. For a directory capture this offset starts the file data in the PAX tar. The member length counts packed bytes. Document capture and replay stream the logical file in bounded chunks, including zeroes in holes when computing size, type and digest.
- An imported ZIP or tar keeps its original container separately. A parsed record's offset addresses its decoded part. The manifest identifies the archive member by its name and index, so a reader can use the same stored range access without seeking into a compressed stream.
- A running reader uses one sorted listing across the parts of a walk. A change behind the current part belongs to the next walk. File reads still check the opened file against its listed facts. The reader skips excluded subtrees before descent and retains their earlier file facts and removal locations.
- An unreadable entry is recorded as an entry failure with its error, never omitted and never read as removed. A failed subtree cannot establish that its members disappeared. A symbolic link encountered below the root is reported without following it. It cannot prove the disappearance of a file or subtree previously seen there.
- An unchanged file is not read or stored again after a restart, and a file removed while Sinex was down is still recorded as removed.
- GNU tar is the independent restore oracle in tests: extracting the material with GNU tar reproduces names, bytes, extended attributes, ACLs and sparse layout.
- The document reader retains regular files in a selected tree even when text extraction has no reader for them. A ZIP without a supported document layout yields `document.no_text` with reason `unsupported_archive`. PDF search hits carry a one-based page number and trace through `document.captured` to the stored member. The separate notes reader selects `.md` and `.markdown` outside `.obsidian`, `.trash` and `.git`.
- Document text extraction reads sparse PAX members at their logical offsets. It reconstructs holes directly in the document buffer. The same 512 MiB decoded limit as for whole indexed archive documents applies to a sparse member. An oversized member keeps its original and records a refusal without blocking later files. New inputs use the running reader. Earlier outputs keep their producer versions until an explicit [version switch](derivations.md#versions).
- **Located and metadata-only roots.** Discovery assigns nested document and Downloads roots to their own readers. The parent skips each declared subtree even while the child is unavailable. A declared Downloads root keeps file facts and media type for video and audio without their bytes, and a library root can name trees (re-downloadable game files, recognized Ollama blobs) whose files keep only file facts and locations. Their listing members are read like any other, and the selection removes no bytes the store already holds ([held and located files](materials.md#held-and-located-files)).

## Capture survival

Capture survives everything downstream of it: the broker, the database, admission and upgrades.

- **Spool first.** Capture starts before any NATS or database connection and keeps spooling while either is down. Only a local fault (a failed spool write) ends capture, and that becomes a health error. Shell integration reports that the session socket cannot receive are queued beside the socket and appended to the regular spool when capture starts or resumes; a repeated partial send is recognised by its command execution key.
- **Publication starts after declaration and backup subscription both succeed.** A refusal appears in spool health. Capture keeps writing and retries the same declaration with backoff, so correcting the server is enough to resume. A backup subscription failure also retries before any queued record is sent.
- **Sending follows the producer client.** Capture programs outside the daemon send through the [producer client](producers.md#the-producer-client): saved before sent, retried forever, material acknowledged before the events that cite it, and [refusals](producers.md#refusals) that advance the binding instead of stalling it. Live publication and stopped-spool drains finish any saved batch and remove only acknowledged, closed segments behind the committed cursor before polling again. An unavailable input stops that attempt. A drain locks and seals a line spool before recovery and keeps the lock through verification of the committed successor. It reads through cursor-only advances without waiting for live batching deadlines.
- **A failed range holds its segment.** Live publication and a stopped drain both take the exact file names from the committed capture failures, including after restart. Cleanup leaves those bytes and their media sidecars or packet close markers in place. The reader never removes staged originals. Health remembers the segment and byte offset already deducted from the backlog, including when it reopens a spool. Repeating an acknowledgment leaves that count unchanged.
- **Media order.** Each audio or screen spool reserves its next number in `.media-sequence` before recording. The same number names the partial files, finished data and JSON sidecar, including a failed recording's gap. Recording times stay in the sidecar. A clock step cannot change the order in which the reader admits and acknowledges segments. Older timestamp names sort before numbered segments. A timestamp alone cannot authorize removing an older file.
- **Media backup.** While removal is paused, backup waits for the exact pairs it found in progress. A new recording does not extend the wait. If the recorder exits without publishing a pair, that backup fails. After an interruption the recorder leaves partial files and any sidecar in place and takes the next number. Recover those files before backup or a stopped drain. Backups include the latest reservation even after all acknowledged segments have gone. A stopped drain preserves the last acknowledged filename and the material link.
- **Fairness.** Each daemon read round visits every polled binding at least once. Each poll finishes including admission replies before the next begins. An atomic material is never split to yield. Bindings whose reader waits for a service on the network (`Reader::remote`: GitHub, Gmail, IMAP) are read in rounds of their own beside the local ones, so a slow provider delays no local input. A binding is in one of the two at a time; a change to its plan during a remote round takes effect when that round ends. Only an observed end of input decides that an append file is unchanged. The session producer likewise shares turns across bindings. Explicit staging, crawl and library reads drain their requested inputs to the end.
- **Full disks.** Nothing is dropped silently and nothing is deleted to make room. Producers pause on a full filesystem; a live stream's overflow becomes a counted [gap](#gaps), and a disk failure a visible fault.
- **Declared priority.** Inputs declared as live streams use the live lane through acquisition, parsing and the writer; other polled inputs use the bulk lane. Explicit staging and replay stay bulk even when their source also captures a live stream.
- **Cursors.** A cursor records admitted progress: it never moves past data that has not been read, an empty fetch is not "caught up", and positions are saved only with committed rows. Bytes being stored does not mean their records were read.
- **Restarts** resume from committed progress and stored material, including CSV headers, JSON context and partially read archive parts. A reader holds an acquired material while admission retries.
- **Child processes** run with interruptible lifetimes and a recorded exit status; a nonzero exit is a failed attempt, never an empty reading. A screen still or audio segment that fails is published to the media spool as a gap segment for its output and interval, and capture continues with the other outputs and the next interval.
- **Upgrades** may pause capture briefly; the spool covers the pause. A deploy that drops nothing is welcome but not required, and is not a reason for process topology.
- **A product's own deliveries are marked.** Capture records a product delivery's origin (`extra.signal_origin`: the sending product and delivery identifier), and standing rules exclude marked events before grouping, so a product's own notice cannot trigger another.

## Gaps

Every interval in which a stream may have missed data is one `capture.gap` event: stream, start, end, reason, and a known or unknown missing count. A live stream's spool holds one mark of the last time the stream was watched: renewed every ten seconds while capture runs, exact after a stop or a failure, and surviving a restart and a restore from a backup. At a handoff, the next writer takes the mark from the spool even if its own last health report still describes an older outage. When capture watches completely again (for file watch, once every directory below its roots is watched), it writes the time since that mark as a gap record at once, so a quiet period after a restart is not mistaken for watched time. The journal catches up by reading on from its last entry instead and records only a failure, before its next line. The drain reads a gap record as the source's `capture.gap` before the parser sees any record ([streams](streams.md)). Every other source uses the same event.

| Reason | Meaning |
|---|---|
| `overflow` | a local queue or kernel buffer overflowed |
| `inotify_overflow` | the kernel dropped file notifications; the watched roots are scanned again |
| `disconnected` | the stream's source or broker connection dropped |
| `encoder` | an encoder dropped frames or samples |
| `capture_failed` | a capture program did not start, exited with a failure or wrote nothing for one interval (a screen still, an audio segment); the gap's stored record holds its exit status and error output |
| `provider` | an expired sync token, a failed or partial page, a history 404 |
| `sequence` | a gap in the source's own sequence numbers |
| `not_running` | capture was stopped, or ended without saying why |
| `interrupted` | capture was killed or the machine went down; it started at most ten seconds after the recorded start |
| `replaced` | another file took a followed path and does not carry over the newest record read; what was written to the old file after the last look is not read. The interval lies between the two looks, and the material's `left` detail holds how far the old file was read |
| `stalled` | a continuous source silent past its `silent_after` |

- **Omissions stay countable.** Sequence numbers are assigned before enqueueing. `bus.connection` events hold connection start and end only.
- **Sequence gaps compare like with like.** Numbered envelopes compare valid records of the same host, lane and declared boot or session generation. A gap found this way is located at the later record, with inclusive `sequence.first_missing` and `sequence.last_missing`. A parse failure makes the interval through the next valid record unknown; an unqualified decrease leaves the generation unknown, an explicit generation change starts a new baseline, and a new binding begins with unknown continuity rather than inferring loss before its first record. Comparisons survive restarts of the binding.
- **A gap is recorded, never filled by invention.** Where a provider signals lost history (an expired Gmail history ID, an expired Health Connect token, an IMAP UIDVALIDITY reset, an inotify overflow), one full read of that input runs and its result is a newer reading; it cannot reconstruct the lost intermediate changes.
- **Continuity per interval.** Each source over each interval has a coverage state ([completeness](#completeness)). An empty result over an unknown interval is never "nothing happened".

## Source health

Status keeps these facts per source; [interfaces](interfaces.md#status) presents them as one `sources` relation, with gaps, inputs and shape history as further relations:

- the input state ([input states](#input-states));
- parser version; last attempt and its outcome; last record captured and last admitted; cursor; oldest backlog;
- raw records and bytes against admitted events; failures and the refusal rate; sampled counts and exemptions; gaps; unpublished spool bytes and pending frames;
- "ran, only repeats" distinct from "did not run".

Status totals are counters the writer keeps in the transactions that change them, never counts taken at read time, so status costs the same over a year of history as over a day.

A registered command or a live process does not establish capture; only admitted records do.

- **Read outcomes are one current coverage reading per binding.** Each binding on each host, and each input discovery finds unreadable, has one live `source.coverage` reading in the shared coverage vocabulary. A read admits a newer reading only when its state or reason changes; a scheduled source also refreshes its successful read time after half its expected interval, so an input with no changes stays healthy. A read in which the reader held off (a provider's backoff, its own interval between requests) looked at nothing and records no outcome, so a failed request stays the current outcome until a request succeeds. Only readings of the current kind version supply current state; older ones are history, and a malformed current reading is an error. An explicit one-time read (`backfill`, `stage`) records its own outcome. These readings feed the [coverage read model](#completeness).
- **Not present yet is not missing.** An input that does not exist yet (an export never staged, a device never attached) is `unavailable(not_present)`, waiting for input, and writes no coverage reading. An input that exists but cannot be read is missing, with the reason; once it can be looked at again, a newer reading replaces the missing one.
- **A binding the plan no longer names is not failing.** When discovery still plans a source but no longer names one of its bindings (the input was moved or removed from the configuration), the daemon stops reading it and replaces its missing reading with one that says it is no longer planned. The runner retires current read errors and resolved alias conflicts against that same plan. A failed plan changes neither the plan nor the errors. A remote reader keeps its outcome until it returns and discovery runs again. The missing reading stays in history, and a different input of the source that still fails keeps the source stalled. Discovery can close that specific failure without reading the provider. It cannot supply a poll time, postpone expiry or establish quiet coverage.
- **A stream that cannot run says so.** On each refresh a format reports its ready bindings and unavailable streams together. A missing capability comes from that same discovery result. Draining an existing spool does not require the capability to capture new bytes. A producer lists every capture stream it owns and cannot run (a missing program, socket or capability, or a source that refuses the connection) in its health report (`unable_to_run`: spool, reason and since when), logs each change, and shows a planned binding as `unable to run` until its capture delivers a record. Status includes that report.
- **A capture stream belongs to the producer that runs it.** The daemon runs no capture stream: a capture unit or the session producer runs each in its own environment and checks the programs and capabilities the stream declares there. The daemon checks only the spool it reads. On connection and each minute of successful discovery, the producer sends a snapshot of the streams it cannot plan on its authenticated connect subject without a reply inbox. The daemon accepts only the granted sources and registered stream and capability names. Local paths and binding errors stay on the producer. A fresh report marks that input unavailable in discovery and explains the failure in status, even before the first record. A replacement clears recovered failures. After 150 seconds without a report the input returns to `producer_reported` with unknown health. An operator exclusion takes precedence.
- **Unpublished work needs a fresh count.** The same report includes the spool counters already used for local health, summed by active source without sending paths. Full status lists `capture_publication` by producer and source for callers who can read that class. A positive byte or unacknowledged frame count means `held` at observation time. Both zero means `reported`. After 150 seconds the row reads `contact_lost` without counts. An absent row makes no claim about the spool. These snapshots never advance a cursor, prove historical coverage or trigger a second stall notice. Upgrade the daemon before producers. An older daemon ignores snapshots containing the new counts.
- **Continuous local inputs go first.** After discovery, each round polls continuous streams and the most recently modified append file of each continuous source before older files. File times decide order only. All other files still get their turns. When the configured poll interval elapses during the walk, the current inputs get another turn after the ongoing poll and its acknowledgment. Routes that share a file pass stay together and that pass completes before the next round.
- **One run per source while it is read.** The daemon holds one source run per source, parser version and host for as long as it reads that source, and one run for the coverage readings of the local inputs and one for those of the remote inputs; a read round starts no other runs.
- **Expectations as data.** Every source's declaration (shapes, purpose, kinds, expectation, `silent_after`, `every`, `expires_after`, exclusion) is readable through the `sources` query unit, so a quiet source and a dead one are told apart from rows, not from code.
- **Runaways.** A day's volume above `runaway_bytes_per_day` is reported as a runaway, so noise is found and fixed at its source.
- **Disk runway.** For each filesystem, status shows current free space, the lowest measured free space in the last three days and the shorter of two estimates of time to full. The one-day estimate compares mean free space in the two halves of the day. The three-day estimate compares the latest day with the two preceding days. Each uses the available part of its window and needs at least six hours of samples. Status reports the selected estimate's first and last samples and estimated consumption. Telemetry records its span in `window_seconds`. A restart reloads the samples. Missing measurements leave an existing warning open until fresh evidence shows recovery. Below 14 days the warning is passive and below three days it interrupts, subject to host policy. Check `watches.configured` in JSON status. When false, status still reports the warning but no host policy runs to deliver it. Capture pauses only on a full filesystem.

### Input states

The current `sources` relation gives each source one state, computed from stored facts in this order:

1. An exclusion produces `excluded`, with its reason.
2. A live current `source.coverage` reading marked `missing` produces `stalled`, with its reason as the last error. A continuous source stalls after `silent_after` without contact. A successful poll counts even when nothing changed. For a live stream or media spool only a new delivery confirms contact with the producer. A cadence source is stalled when its newest coverage interval ended more than `every` ago.
3. A source with neither events nor a coverage reading, but with a found input whose existing history waits for acceptance, is `waiting`, with the bytes those histories hold. Without such a history it is `unavailable(not_present)`; an export never staged is waiting for input.
4. A source event or current coverage reading seen within the last hour produces `capturing`.
5. Every other input is `quiet`. Export and on-demand sources do not become stalled merely because their recorded events are old.

The same classification serves online status, offline status and `doctor`, evaluated against the query's clock. Brief status reads only binding, state, reason and last event for each source. For a timeout or quiet interval, `state_since` gives the time the deadline passed. For a missing input it dates the current error report, which can change during one continuous stall. Discovery distinguishes an undeclared root from a missing path before any binding exists. The stored source row cannot make that distinction.

The broader input vocabulary also describes a cursor backlog, a finished stage and a remote producer reporting held data. Silence alone cannot establish those states.

| State | Meaning |
|---|---|
| `capturing` | a source event or associated current coverage reading seen within the last hour |
| `waiting` | found, with existing history not taken in until it is accepted |
| `backlogged` | reading, with records waiting behind the cursor |
| `quiet` | nothing new, within its expectation |
| `stalled` | a current coverage reading marked `missing`, a continuous source silent past `silent_after`, or a missed cadence |
| `held` | a remote producer that was capturing has not reported past a point while out of contact ([hosts](hosts.md#contact-held-data-and-coverage)) |
| `unavailable(cause)` | `undeclared_root`, `not_present`, `permission_denied(grant)`, `awaiting_credentials` or `not_applicable` |
| `excluded(reason)` | the operator's exclusion |
| `finished` | a one-shot stage that read everything |

The state itself is never stored; it is computed from exclusions, current coverage readings, cursor and producer facts, last-seen time and the declared expectation.

**Source state at a past position.** At an explicit `as of` position, `sources` lists the sources named by readings or coverage visible to the caller at that cut. Counts and first, last and seen times come from retained readings live or admitted by then, and the latest still-live missing coverage reading supplies its error. Historical declarations, exclusions, input health and unpositioned failure counts are unknown and return `null`, because Sinex keeps no record of them at past positions. Current grants apply to historical evidence.

**Gaps at a position.** The `gaps` relation projects recorded capture gaps at the accepted cut, under current grants, each unknown bound left unknown. Admission run lifetimes describe the admission process and establish nothing about coverage. A single read attempt records when Sinex looked; consecutive deliveries and read outcomes within the source's declared bound establish that it was live ([completeness](#completeness)).

A gaps answer lists each recorded gap once, with its reason and the bounds its stream knew, and reports coverage-derived stretches around it, never over it. A gap whose class the caller may see but whose payload is withheld is not reported; that stretch stays unknown to that caller.

## Completeness

Three questions always have an exact answer: what does Sinex hold, how is it known to be complete, and how did each fact get here. A quiet source and a dead one look different everywhere, and missing data is visible as missing in every answer, not only on a status page.

**Coverage** is, for each `(source, input, interval)`, one of `complete`, `gap(reason)`, `unknown`, `outside_span`, `not_yet` (its next opportunity has not come), `excluded`, `unavailable(cause)`, or Sinex's own `held` ([hosts](hosts.md)). The other seven states are the vocabulary shared with Polylogue and with `fill` ([query-language](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/query-language/README.md)). It is computed from expectations, cursors, material time spans, export spans, gaps and producers' capture reports.

- **The coverage read model** (`core.coverage_hours`) is maintained from the commit log with a consumer position, like search: per source, UTC hour of event time, kind and class, the number of readings Sinex admitted, so a day grid or an hour lookup is an index read. Readings archived since and the skeletons of tombstoned readings still count, because the reading was captured; readings of unknown time belong to no hour, and a `capture.gap` reading never makes its own hour captured. It is never a second source of truth: resetting its position rebuilds the same rows from events and tombstones. Recorded `capture.gap`s and intervals a source declared completely read are few and are read from their live events when an answer is built, so a later catch-up read never removes a gap. Source health, recall's coverage header, fill, Lynchpin-retirement parity and the Sources grid all read it, so they agree.
- **Liveness.** Continuous sources count the latest native admission, accepted producer deliveries and successful provider polls as contact. Only the latest native timestamp is indexed per source. If that admission is hidden, archived or beyond the read cut, it supplies no contact. Earlier intervals without delivery or reader evidence stay unknown, even when later native activity confirms recovery. Polling an empty stream or media spool gives no evidence about its producer. Scheduled sources count successful reads. A source was live between two consecutive contacts when they are no further apart than its declared bound (`silent_after` for a continuous source, `every` for a scheduled one) and no failed read lies between them. A reader's cursor took in everything written between two successful reads, and a stream records every interval it may have missed as a `capture.gap`, so a live stretch without a gap had nothing it missed. Intervals a reader declared completely read are live too. Run lifetimes are not evidence; a source with no declared bound has only declared intervals.
- **A coverage facet on every timed answer.** A query over events whose time has a finite span (including a grouped or counted one, over the rows it counts) returns, beside its rows, `coverage: {from, to, through, lower_bound, sources: [{source, hours, captured_hours, empty_hours, gap_hours, unknown_hours, covered_fraction, gaps}]}` for the sources the answer could have read: those its conditions name, otherwise every source that read or declares one of its kinds. Each UTC hour of a source is `captured` (a reading of those kinds), else a `gap` (recorded or inferred from a stall, with its known bounds and reason), else `empty` (the source was live throughout the requested part of the hour and the hourly consumer has caught up with no readings), else `unknown` (no evidence either way). Every caller sees every hour's readings, as it sees every reading's time; a gap whose payload a caller may not read leaves that source's uncaptured hours unknown to it. A count over a span where some source is not known live throughout, outside its gaps, is a `lower_bound`. An empty answer over an unobserved interval never reads as "nothing happened". `through` is the model's position; readings committed after it may be missing from the captured hours until it catches up.
- **Accounting identity.** Framed records equal records read plus headers plus failures. Each read record produces one or more readings. Readings offered equal new, repeated, revised, older and superseded readings combined. Removals are counted separately because they have no record in the new material. A mismatch is a pipeline defect.
- **Silence has a deadline.** The hourly facet derives a `stalled` gap from the first instant past the silence limit or scheduled deadline until the next contact. A missing read starts a gap until the next successful read of that binding on that host. These intervals use the current declaration and readings visible under the caller’s grants at the requested commit. A newer reading preserves the report it replaced as historical evidence. An explicit archive removes a report from consideration until restored. They do not create `capture.gap` events. A recovered source can therefore still show a past outage. Without a delivery or read to establish a bound, the interval stays unknown.
- **Notices.** The evaluator raises an interrupting notice when a source it observed healthy becomes stalled with citable evidence. A changed error or another failed input updates the evidence without repeating the notice. It rearms when the evaluator observes recovery. A recovery and relapse entirely between evaluations, including while offline, appear as one stall to the watch. The coverage history can still show both outages. For a provider with `expires_after`, `expiry_margin` gives signed seconds until expiry based on the last contact. The expiry watch gives a passive warning two periods before expiry and interrupts at one period. The period is the poll cadence or continuous silence bound.
- **Export freshness.** `export_age` gives seconds since Sinex saw the latest export reading. `last_captured_hour` gives the newest UTC hour of recorded activity in the coverage model. An old export can arrive today, and its latest activity does not prove complete coverage of that day.
- **Comparing sources.** With two distinct explicit sources, the coverage reply lists UTC hours with different recorded counts in `differences`. A missing count is null. Use the facet to tell a known empty hour from a gap or an unknown hour.
- **Watches.** Stall (interrupting), expiry race, runaway volume, refusal-rate spike, disk runway below 14 days, new input, parser arrival and stage finished (passive) are shipped rules ([watches](interfaces.md#watches)).

## Retention and redundancy

**Nothing is deleted by time.** Not materials, spools, self-observation, gaps or the confirmed stream. There is no garbage collection of source materials; only crash-left unreferenced files are removed. Removing data is the operator's act through the [lifecycle](lifecycle.md), and disk space is the operator's concern.

**Capture scope is chosen deliberately.** Self-capture loops are prevented at the feedback path. Known unwanted historical periods can be omitted from the acquisition selection before import; generated filesystem subtrees can be excluded through source settings. Journal messages are not discarded through substring lists or heuristics fitted to one machine's logs. These choices do not impose automatic retention on already stored material.

**Redundancy is by design.** The same fact seen by several sources stays several records; [fusion](derivations.md#fusion) relates them where a family is defined. Only double import of the same content is prevented.

**Sinex observes itself as a source.** Its own telemetry is captured as `sinex.telemetry` events backed by materials, through the same admission, commit log, visibility, replay and query path as every source ([storage](admission.md#storage)). Activity derivations select their declared kinds and never treat these samples as operator activity. One snapshot of several gauges is one record. The write rate is bounded by declared sampling of current gauges, and nothing Sinex logs about its own capture is captured back into a loop. Excluding `sinex.telemetry` stops sampling and spooling.

## Common record rules

Every source follows these.

- **Every retained record is accounted for.** A record selected for interpretation yields an event (generic or typed), a declared material-only outcome, or a record failure citing its bytes. A material-only binding keeps its original records without ordinary event rows; validation and sequence-gap accounting still apply. A list item or time-series sample is a record even when the vendor wraps many in one JSON array, bin or file. Media segments keep frames and samples addressable by relative time. Administrative headers are metadata, not activity. No parser silently combines records to reduce the count; coarser figures remain derivations.
- **Corrections are recorded.** A parser that corrects a known capture defect records on the reading that it did, so the stored bytes and the reading can still be told apart.
- **Nothing plausible hides a gap.** Unknown categories stay queryable raw records marked untyped; a malformed known field becomes a record failure with its bytes kept. No parser returns a plausible zero, empty string or current timestamp in place of missing evidence.
- **Identity.** Provider IDs scoped to the account, device and database generation, and an identifier the provider recycles (a process ID, a window address) combined with its session or boot before it enters a key; never a display name, mutable title or file position when a provider ID exists. Repeated equal commands, messages, plays and samples stay distinct unless evidence shows they are the same record. File offsets are byte offsets, never array indices or line numbers. The key model itself is in [events](events.md#identity).
- **Time.** Event time, acquisition time and processing time are separate. Source precision, zone text, uncertainty, boot and monotonic clocks and device clock samples are kept. Civil dates stay dates, not midnight UTC. Ambiguous daylight-saving times stay ambiguous unless the source resolves them, and a reading whose time is a zoneless local clock value says so (`extra.time_note`). A vendor's daily total is a legitimate source record, distinct from a Sinex daily derivation. The time model is in [events](events.md#time).
- **Change and partial reads.** Source changes create newer readings while earlier material is kept. Missing paths, refused APIs and incomplete scans are unavailable or partial, never completed and empty. An oversized valid record is processed whole.
- **Credentials** come from runtime files and never enter material, cursors, diagnostic arguments or logs. Encrypted source values (cookies, password-manager exports, end-to-end chat stores) stay encrypted as captured unless the normal authorized client supplies plaintext; Sinex adds no new key access.
- **Capture is read-only.** No source mutates a provider, sends mail, edits a ledger, submits a form, replays a POST or changes a device setting.

## Performance of capture

Targets are stated per event and per byte so any host can check them: raw records per second, raw bytes per day per source, admitted events per second, database and index bytes per event, WAL per event, peak memory, oldest backlog and derivation lag. Absolute rates are reported together with the host that produced them. The admission throughput target is in [admission](admission.md#performance); capture's own targets are:

- **Freshness.** Discrete live records are visible within 5 s at p95; media within one closed segment plus 5 s; polling sources within their declared interval plus 5 s. A catch-up drains at a net positive rate while live capture continues.
- **Admission on real shapes.** Throughput is verified on dense, real-shaped records (fitness points, audit records, telemetry, journal entries), not only on a synthetic count.
- **Memory** scales with read buffers, parser carry and the largest record being parsed, never with the input or its history. File, archive and media bytes stream into storage; no whole-file byte buffer is required.
- **Capture does not observe its own reads.** File watching ignores changes SQLite makes to its transient shared-memory index while being read, and still records write-ahead log changes, moves, renames and deletions.
- **Coverage reads.** The Sources grid over 7 days and all sources answers in ≤ 100 ms from the coverage read model (one row per source, kind and class hour); the coverage facet adds ≤ 10 ms to a query; stall detection follows `silent_after` within one evaluator tick (≤ 60 s).
- **Upstream page limits** are paged to exhaustion, and a limit the provider imposes is recorded as its coverage.
- Performance is measured as paired benchmark runs ([testing](testing.md)); no test asserts elapsed time.
