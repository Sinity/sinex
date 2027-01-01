# Materials and staging

Sinex keeps the exact bytes it captured as **materials** and reads events out of them. This page owns the material, inputs, observations and revisions, held and located files, how bytes are stored before any row cites them, how they are read back, bulky fields carried by reference, re-chunking, and **staging**, the one way anything enters Sinex. Records and readings are in [events](events.md), the material's lifecycle status in [the lifecycle](lifecycle.md#material-status), each source's inputs in [sources](sources.md), and the segment container in [`hashed-blobs`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md).

## The material

A material is stored, immutable, self-contained bytes. Every event read from a source can be re-derived from one of its materials, and replay reads the stored copy, never the original path.

**Source progress follows durable bytes.** Admission syncs a material, and any bytes its events own, before committing their rows and the source's position. A source keeps its original or staged input until admission confirms the commit, so shutdown can discard unadmitted preparation and retry from the input. A storage-integrity or permission refusal leaves source progress and the producer's acknowledgment uncommitted, and is distinct from a recorded content refusal; a transient storage error keeps the input available for retry.

**A path records a location.** Moving or deleting the source path changes where its contents can be found. Once Sinex holds the bytes, their removal is governed by the [material lifecycle](lifecycle.md#material-status).

**Materials are source-shaped.** A material is a unit the source itself has: a file revision, a part of a growing file, a capture segment, an export member, a set of database rows.

- **Live databases are captured as rows.** A poll reads in one read transaction and keeps typed rows. A standalone SQLite file supplied to a declared export format is an original input. Staging keeps that file as received and stores a rows part that the readings cite ([imports](sources.md#imports-kept-as-received)).
- **Materials are large.** A growing input rotates into closed parts at a size or time bound declared per binding (default 100 MiB or one hour). A poll never makes its own material: a SQLite poller appends its rows to the binding's open part. One material per event is a defect.
- **Imported originals are kept whole.** An export ZIP is one material, stored as received, with its members addressed inside it ([sources](sources.md)).
- **A name is not identity.** Equal bytes may be several materials sharing one stored blob. The supplied name and declared type belong to the material, not to the bytes.

### Fields

| Field | Meaning |
|---|---|
| `id` | UUIDv7 |
| input, revision | what was observed and which revision of it these bytes are |
| part index, previous part | the material's place in its input's **part sequence** |
| stored bytes | reference to the bytes in the segment log, and their length |
| manifest | what the bytes are and how to read them: where they came from, media type, the records a driver listed, the driver's details |
| parser, parser version | the parser assigned to it, or none ([staging before a parser exists](#staging-before-a-parser-exists)) |
| status | `live`, `archived` or `tombstoned` ([material status](lifecycle.md#material-status)) |

### Roles

The same bytes can play several roles, and the model keeps them apart:

- **evidence**: the bytes that most strongly support the events;
- **acquisition payload**: what was read at observation time;
- **stored copy**: what is kept for reading again;
- **reading**: the events made from them.

A source stores at least one material from which every event it emits can be re-derived.

## Inputs, observations and revisions

- **Input**: something observed repeatedly, identified by binding, kind, locator and host. It outlives its readings.
- **Observation**: one look that found a change. Unchanged looks advance a counter and the last-looked time only.
- **Revision**: an input's content as of one observation (appended, rewritten, replaced, truncated, snapshot), chained per input. A revision's bytes are an ordered list of **extents** over immutable stored bytes, so an append costs only the new bytes. Older retained revisions can answer what the input contained at a previous observation, subject to [the lifecycle](lifecycle.md#material-status).
- **Events point into material parts,** never into a revision, so a later revision never moves a record offset.

Each question is answered in one place, written once, in the transaction that learns it:

| Question | Answered by |
|---|---|
| what the input looked like | observations |
| which bytes Sinex holds | revisions and their extents |
| how far events cover the input | the binding's cursor |

### Metadata

An observation records every metadata item the acquisition can read, not a fixed whitelist: size; modification, change, access and birth times; inode, device, mode, owner, group, extended attributes and ACLs where the platform exposes them; host, mount and file system. An item that could not be read is recorded as unavailable with its reason, never as empty. Directory captures carry the same through PAX tar ([directory captures](sources.md#directory-captures)).

## Held and located files

A file reaches Sinex in one of two custody modes, never both for one observation.

**A held revision** is a file whose bytes Sinex stores. A file explicitly given to a stage becomes a held revision once its bytes commit: the material holds the bytes, and the observation records the path, size and [metadata](#metadata) as found. Sinex never writes to, moves or removes the staged original, and afterwards the two are independent:

| At the source, later | The held revision | What a later capture records |
|---|---|---|
| unchanged | readable by its material, unchanged | a re-stage reads nothing new ([re-staging](#re-staging-identical-content)) |
| overwritten | readable by its material, unchanged | a new stage is a new revision of the same input; its readings are admitted by [record key](events.md#what-admission-does-with-a-key) |
| renamed | readable by its material, unchanged; its observation keeps the old path | a stage of the new path is another input that shares the stored bytes |
| deleted | readable by its material, unchanged | nothing, unless a directory capture observes the removal |

Reads, replay and backup resolve the committed material, never the source path. For example, a revision containing `one` still yields `one` after a later capture of `two`, a rename and loss of the source path. The second revision yields `two`. For a located file the earlier listing remains readable after a later observation reports the path missing, but neither observation can restore the file bytes.

- **Acquisition is consistent or nothing.** A held file is opened once and read from that descriptor; its metadata is read before and after the bytes. A file whose length or file facts moved during the read has no consistent revision: the stage fails that input with the acquisition problem and stores nothing for it, so it can be staged again. Material and observation rows commit only after the bytes are durable, and the committed material is checked against its own digest and length.
- **Representation.** Staging writes held bytes through the segment log. Sharing blocks with the original by cloning a stored-as-is frame on the same copy-on-write filesystem is planned. Both read back through one material contract. Byte-identical content shares stored bytes; each observation keeps its own path and time. Whether the store and the history it holds live on different drives is an open operator decision.
- **Choosing what to hold.** Nothing is held automatically and no root is selected by default; the entry is the one-shot stage of a file or a tree. Selecting existing roots for intake, and who may authorize further selections, is the operator's decision. Before an approved bulk intake, its plan states for each selection the custody mode, input size, expected physical writes and row growth, and backup impact; the stage inventory then accounts for every member, and verification reads each held original back through the installed client and compares digest, size and metadata.
- **Restoring.** A held revision restores its exact bytes, with its recorded path and metadata, into a location the operator names, never overwriting a path silently ([verification](operations.md#verify-a-held-revision)). Retiring an original path after verification is a separate operator action, never a consequence of staging.

**A located file** is one whose bytes Sinex does not hold. For video and audio in a declared Downloads root, the directory capture keeps the file's BLAKE3 hash, size, media type, path and file metadata in a listing member and no file bytes. Its `document.captured` reading has `located: true`, and its citation resolves to the listing, which replays independently of the external file. The external file is not a material and replay cannot reconstruct it; the originals need their own custody and backup.

- A library root can select metadata-only capture for recognized downloaded Ollama blobs ([directory captures](sources.md#directory-captures)). These observations keep path, size, times and filesystem identity without reading the contents, so their `content` is unknown rather than a hash inferred from a name. Authored control vectors and unclassified model paths keep full capture.
- A changed file records its new hash. A move records the same hash at the new path and a removal at the old path; earlier readings keep the earlier facts.
- `sinexctl doctor` reports located contents with no available recorded path on this machine. Equal content at several paths counts once, and any current available path satisfies it. A path's newest acquisition decides which content it can satisfy, so replaying an older listing does not make an earlier observation current, and a removed or since-changed path does not satisfy its old hash. Doctor checks presence from the recorded facts without rehashing media or checking another machine. When no copy can be established and a path cannot be inspected, it reports the lookup error rather than declaring the content missing.

## Bytes before rows

Raw bytes go into the shared append-only **segment log** ([`hashed-blobs`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md)). The writer appends a group's new bytes, syncs once per group, and commits the extents in the same transaction as the rows that cite them. A crash leaves at most an uncommitted segment tail, which is truncated when the segment is opened; the full durability order and its crash states are in [architecture](architecture.md#durability-order).

A segment keeps its name when the writer moves on. The first file is `segments/current.hb`. Each successor is named for the cumulative byte position where it starts. Extent offsets and backup holds are local to the named file. The durable acknowledgement covers the cumulative position, so a short new file cannot appear to have been acknowledged by a longer predecessor. A chunk list can refer to several files.

Offline compaction verifies each surviving encoded range as it copies it
to the active file. Locked material stays locked. One transaction publishes
the new descriptors and active end and retires the source. Before commit,
recovery truncates the new tail. After commit, new backups omit the source
and older holds keep their exact prefixes until release. The writer unlinks
the file and syncs its directory before marking it removed. Its length stays
in the catalog so later files keep their cumulative positions.

- **An event cites only stored bytes.** A material row names extents already appended and synced. An open part is flushed before any event citing it commits, and admission refuses a record offset beyond the part's synced length.
- **Held material.** The newest part of a growing input is held until its final cursor is admitted, so a failed admission retries the same bytes. After process loss, a driver may capture input again into a new linked part whose manifest records `previous_through`, the admitted end of the previous part; replay reads the previous part only to that end, even when the replay's scope leaves out the later part.
- **Cancelled acquisition.** Abandoning a submission stops storage at the next read or seek for plain and sealed material. Captures sharing a pending file hold independent claims. The last abandoned claim closes the incoming file. The writer checks for cancellation or revoked access after side writes and extent sync, immediately before sending SQL commit. A cancelled write publishes no cursor, receipt or extents. A later commit may cross the synced bytes, which remain private until their own admission. Once the writer sends commit it finishes acknowledgment, even if the caller disconnects.
- **Equal bytes are stored once**, including two equal blobs in flight in groups not yet committed.
- **Bytes rewritten whole are stored as chunks.** A producer may send a material of an input its source rewrites whole (a document saved again, a conversation export regenerated) as the ordered list of its content-defined chunks (the shared [`hashed-blobs`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md) chunker). Sinex stores each chunk it does not already hold and records the material's chunk list once the chunks read back as exactly the named bytes, so a revision that changed in one place costs only the chunks around the change. Readers see the same bytes, and range reads cross chunk boundaries.
- **Bytes are removed only when nothing holds them.** A chunk several materials share is removed only when no held blob lists it, and no bytes are removed while a pending chunk claim or an open backup hold covers them. A removal with an uncertain outcome is completed before admission can reuse those bytes.
- **The segment log and the database must agree.** Opening refuses, rather than truncating, a segment longer than the database's committed end unless the extra bytes are this database's own uncommitted append. A freshly restored database, another database, or an older copy restored against a newer segment is therefore refused, and `sinexd` exits 65 with a message naming the remedy: copy the segment before truncating it, because truncation is irreversible. A commit that appended bytes is acknowledged to its producer only after this agreement is durable, which depends on PostgreSQL's synchronous commit, set by the module.
- **Producers see logical identity.** Receipts, listings and replay plans name materials, never storage locations; authenticated range reads resolve placement inside Sinex.
- **Names** are `blake3:<hex>` of the uncompressed bytes. Frames are seekable zstd; a range read decompresses and verifies only the frames it needs.

Deduplication here is of stored bytes only. Whether a second copy of the same content becomes a second material and how its records are recognised is [staging's](#re-staging-identical-content) and [identity's](events.md#identity) concern.

## Reading bytes back

- **Reads verify hashes as they read.** A mismatch is an error naming the material; it is never returned silently and never replaced by reading the live path.
- `sinexctl sinex:material/ID read --view raw` streams bytes to a pipe or file. Each page uses the same set of readings, including archived ones, for kind and class grants and for the source privacy rules. A terminal escapes bytes. A redirected stream may be partial on failure. Check the exit status, length and digest before publishing a recovered file (see [verification](operations.md#verify-a-held-revision)).
- **One on-demand scan** in the segment container reports mismatches and repairs nothing. There is no scheduled scrub: invariants are kept by construction, and a corrupt extent is restored from backup ([backup and restore](operations.md#backup-and-restore)).
- **Event bodies stay as admitted.** An event's expanded payload is not dropped to be rebuilt from its material later.

## Bulky fields by reference

A kind may declare fields carried by reference to the event's byte range instead of inline: screen frames, audio segments, full accessibility trees, long terminal scrollback. The event carries the typed facts and the record offset; readers fetch the bytes by range under the same output rules as any payload ([privacy](privacy.md)). The kind's declaration says which fields are carried this way.

## Re-chunking

Small materials that predate large parts are joined into larger ones once, as one numbered data step of the segment-log upgrade ([schema evolution](admission.md#schema-evolution)), not by a standing command:

1. concatenate each input's small materials' bytes into a new material, recording each old material's byte range in it (`rechunked_from`);
2. replay the old materials' records onto the new material ([replay](lifecycle.md#replay)): new record coordinates, a recorded old-to-new map so record citations still resolve, unchanged source record keys;
3. release the old materials' bytes only after the step has checked that the new material reproduces every byte.

The step runs inside `sinexd admin upgrade` like any data step; a dry run of the upgrade reports its counts and writes nothing. Materials written as large parts never need it. Offsets in input-offset keys count across all chained parts, so re-chunking leaves keys unchanged ([key kinds](events.md#key-kinds)).

## Staging

**Staging** is the native acquisition path. It takes a declared binding or a one-shot input, chooses its driver and parser, and records what was acquired and admitted. Outside producers may instead supply their own materials and readings through [ingress](producers.md); they share the admission and material contracts.

```
native input ──► stage ──► acquire material ──► parse ──► admit
```

### Continuous bindings

A continuous binding is a staged input declared in deployment configuration from a [source declaration](sources.md). A binding resumes from its committed cursor. For a newly discovered input, staging distinguishes future activity from history already present at discovery; existing history waits for an accepted [acquisition plan](operations.md#adopting-existing-files).

### One-shot staging

`stage PATH|URL|-… [--parser NAME…] [--export-date DATE] [--account NAME] [--follow] [--batch-events N]` stages files, directories, URLs or standard input. It is an [operation](lifecycle.md#operations-and-actors), and each source it reads has its [run](events.md#producer-versions-runs-and-manifests). The daemon runs it; with the daemon stopped, `sinexd admin stage` runs the same operation with its own writer. Paths are absolute, because the daemon reads them and the operation records them. `--batch-events` sets how many readings commit together (10,000 by default). Domain-specific media intake and sidecar import belong to the [library application](library.md#adding-items).

- **One parser for every path, or one per path.** `--parser` once names the format for every path; given once per path, the n-th names the n-th path's; without it, each file is recognised by [parser selection](#parser-selection).
- **Who may stage what.** An agent stages only paths under the declared source locations (every location a source's declaration reads on this host) and the staging roots the operator configures (`services.sinex.stagingRoots`, empty by default), so an agent cannot turn the daemon's read access into a way to admit arbitrary files (`~/.ssh`) as events. A path counts as under a root only when nothing on the way to it is a symbolic link: a root replaced by a link, a link inside a root, or a directory swapped for one does not lead outside it. A directory walk checks each path before reading any of its bytes and does not follow directory links, each file is checked again just before it is read, and every reader reads the descriptor that check opened. A refusal names only the staged item. Staging any other path needs the operator as caller, and a refused stage answers with the places an agent may stage from.
- **The account and the export date** are recorded in the operation's scope and on every material stored with no parser; the account is also recorded with each binding as its `account` option, and the export date (`YYYY-MM-DD`, the start of that UTC day, or an RFC 3339 instant) with each binding as its `export_date`, where it sets the export's [reading order](events.md#reading-order). A date in neither form is refused. An export with no stated date is still ordered by its file's modification time until the waiting state for undated exports is decided.
- **URLs.** URL staging takes `--allow DOMAIN` (repeatable), validates redirects and subdomains against it, applies the source's network rules and paces each host with `--pause S`. Reading a URL's history never fetches it. Web-fetch authority for agents is an open operator question.
- **A staged input finishes.** It is read to its end and is then `finished`: staging the same unchanged path again reads nothing new, and a newer export of the same provider is a new path and a new stage. Absence of a record from the newer export is not deletion. A path the daemon already reads continuously from its canonical location is refused: it is staged already.

| Staged | Material |
|---|---|
| a file | one material, stored as received; an archive stays whole, its members addressed inside it |
| a directory a format reads as one input (named with `--parser`, or found at its canonical location) | one PAX tar material (extended attributes, ACLs, sparse files, byte file names), its files addressed as members ([directory captures](sources.md#directory-captures)) |
| a directory with no parser named | each file in it staged as a file, in name order, so the parts of a multipart export are staged together and each is recognised on its own |
| a SQLite database a declared live-database source reads (Atuin, browser history) | its rows, read in one read transaction, committed WAL frames included; never an image |
| a standalone SQLite file for a declared export format (Messenger) | an imported original stored whole, with its rows read into a rows part |

### Parser selection

Parser selection is strict and declarative. A format declares the exact structures it accepts: a database's table and columns (Atuin's `history`), a text file's first line (an extended zsh history's `: <start>:<elapsed>;`), an archive's member layout (Google Takeout's `Takeout/` directory). Detection tests only these declarations. Exactly one match assigns the parser; none, or several, store the file with no parser and the matching formats listed as candidates. Detection never assigns a parser of another source and never guesses from a file name, and a format that declares no structure (a plain shell history, a CSV) is read only when named with `--parser` or found at its canonical location.

An archive is decided member by member. Every format whose layout an archive has plans its bindings on it, and each member is read by the one source whose binding selects it. A member that two sources would both read is read by neither: both are listed as its candidates and neither source reads anything from that archive, so nothing is read under a contested interpretation.

### Inventory and accounting

**A stage shows what it holds before parsing finishes.** Within about two seconds of `stage` on a multipart export it records its **inventory**: every member of every staged file exactly once, read from the archive's own listing without decompressing or holding any member, with its record count, which parser reads it, what was handed to Polylogue by material reference, and what is stored but not interpreted, with candidate parsers:

| Outcome | Meaning |
|---|---|
| read | read by the named source's binding |
| failed | the binding that would read it failed; the bytes stay stored |
| stored, not interpreted | kept in the stored original and read by nothing; when several sources would read it, they are listed as candidates |

**Resume keeps the accepted inventory.** Finished files keep their recorded members, size, material and product accounting even if the source directory changes. A fresh listing supplies bindings for unfinished inputs. After a product or checkpoint commits, a different size, member list or parser assignment blocks continuation of a partially read file. This check compares inventory facts and does not establish byte identity. Files added later belong to a new stage. A reopened stage reports progress and checkpoints until it has new final counts and an end position.

**Accounting balances.** As each staged file is read, each product's line carries its **accounting**: the records the driver framed and what the parser made of them (read into readings, headers with no reading including skipped blank ranges, failures with the first unreadable form), and the readings and what admission made of them (new, the same as an earlier export, revised, older, superseded), with the records the input no longer holds that were archived as removed at the source. Two identities hold for every product, every file and the whole stage: records framed = read + headers + failures, and readings offered = new + same + revised + older + superseded. A product whose accounting does not balance ends the stage `stopped_early`, because a mismatch is a defect, not a status. The accounting is the identity of [completeness](sources.md#completeness), so every number is a sum over it.

```
stage op:01J9…  takeout-20261101 (3 parts, 4.7 GiB, stored as received)
  products  27 found · 21 with parsers · 6 stored, not interpreted
  ├ My Activity/Search      130,412 records  parsing 41%   new 2,410 · same 127,1xx · revised 3,1xx
  ├ YouTube/watch-history     88,020 records  queued
  ├ Keep                       2,311 notes   done          new 37 · same 2,274
  ├ Gemini Apps Activity    handed to Polylogue (same material references)
  └ Travel, Wallet, …       stored, not interpreted (no parser; candidates: none)
  covers 2010-01-04 … 2026-10-31 · paced by: writer (derivations have priority)
```

- **Reports are typed.** Planning, progress and output share one inventory and accounting record; a malformed report is refused rather than shown with missing counts as zero. Counts are absent until the stage has ended once. Finalization failures appear in the same `failures` field in the immediate report, the operation read and the stage list.
- **`stage` answers at once** with the operation and the inventory and reads on in the daemon; with `--follow` it prints the live inventory and answers when the stage ends, with the final inventory and accounting. The stage list and the operation read show them later; the web Stage page is a drop zone plus the same list.
- **Every status-like answer names what holds work back** (`paced by: writer serving derivations`, `paced by: provider backoff until 10:42`) and shows no estimate unless the rate has held steady for 30 s.
- **One stage per binding.** A binding is read by one stage at a time.
- **A stage continues where it stopped.** A stage that stopped early, or whose daemon stopped while it read, is continued with `op:OPERATION continue`: it plans the recorded scope again, keeps the accounting of the files it finished and the materials it stored, and each binding continues from its committed cursor. Each batch commits the binding's accounting so far with its cursor, so a product interrupted partway accounts for everything read before and after the interruption; the committed part of a material counts its committed records as framed. A stage that ended ok is not continued.
- **Materials stored without a parser** are a queue with a visible size.

### Staging before a parser exists

When detection finds no parser, or more than one, the file is stored byte for byte as material with no parser, its candidates listed in its manifest. Staging takes observations from the open file and records the captured byte length; a file that changes during capture fails the stage for that input and can be retried. A candidate that requires sealed material needs an explicit parser for staging.

Each stage of such a file is a new material of the same input; replay reads no material that has no parser. A parser is assigned later through replay (`'materials where parser is none and …' replay --parser NAME --all`), recorded on the material and on the operation. When a new parser version arrives, records with no live reading are read automatically ([parser versions](events.md#parser-versions)).

### Stage as you go

Live streams are always saved as material parts assembled as they arrive (the spools of [streams](streams.md)), never only parsed in flight. Their bytes are in material parts before their events commit.

### Re-staging identical content

A new stage of byte-identical data records a new material and shares the existing bytes. A retry or continuation of one stage keeps its material identity. Replay keeps the material and reads it again. Admission suppresses repeated readings by [record key](events.md#what-admission-does-with-a-key). A one-shot source without its own identifying fields uses the content digest and record offset, so a new path does not create a second occurrence.

### The parser workbench

Materials come first and parsers whenever, so an agent can add a source without the original file:

1. stage the file: it is stored as material with no parser and listed as stored, not interpreted;
2. write the parser in the Sinex repository against a synthetic fixture shaped like the file; private bytes never enter tests;
3. `parser try PARSER mat:… [--limit N]` parses stored bytes as a dry run: it prints the events it would admit, record failures, time quality and keys, and admits nothing;
4. ship the parser. A passive notice says how many stored materials it can read ("parser google.travel 1 can read 6 stored materials (2 exports)"), and `replay "materials where parser is none and candidates contain P" --parser P` reads them.

`parsers [--unread]` lists parsers, their versions and the stored-unparsed materials per candidate. `replay QUERY --dry-run` shows, per field, how many readings change, with a sample of before and after pairs, and writes nothing ([replay](lifecycle.md#replay)). Over MCP, `stage` and `replay` are rows of `sinex_act` (replay compares by default) and `parser try` is a row of `sinex_read`.
