# Materials and staging

Sinex keeps the exact bytes it captured as **materials** and reads events out of them. This page owns the material, inputs, observations and revisions, how bytes are stored before any row cites them, how they are read back, bulky fields carried by reference, re-chunking, and **staging**, the one way anything enters Sinex. Records and readings are in [events](events.md), the material's lifecycle status in [the lifecycle](lifecycle.md#material-status), each source's inputs in [sources](sources.md), and the segment container in [`hashed-blobs`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md).

## The material

A material is stored, immutable, self-contained bytes. Every event read from a source can be re-derived from one of its materials, and replay reads the stored copy, never the original path.

Admission syncs its material and the owned bytes of its normalized offered
events before committing their rows and source position. Preparation for a
different source does not join that sync. A source keeps its original or staged
input until admission confirms the commit; shutdown can discard unadmitted
preparation and retry from that input. Cleanup retains chunks used by a pending
material until its own references commit. Already synced segment groups retain
their normal prefix order across commit, retry and recovery. A storage-integrity
or permission refusal leaves source progress and producer acknowledgement
uncommitted; it is distinct from a recorded content refusal. Transient storage
I/O keeps the input available for retry.

**A path records a location.** Moving or deleting the source path changes
where its contents can be found. Once Sinex has retained the bytes, their
removal is governed by the [material lifecycle](lifecycle.md#material-status).
A location-only observation remains readable when the externally held file
disappears, even though the file's bytes may then be unavailable.

**Materials are source-shaped.** A material is a unit the source itself has: a file revision, a part of a growing file, a capture segment, an export member, a set of database rows.

- **Live databases are captured as rows.** Polls use a read transaction and
  retain typed rows. An explicitly supplied SQLite file is an original input.
  The staging target keeps that file as received and stores a rows part with
  the readings' citations. The current staging path reads the rows, but keeping
  the supplied image remains implementation work. See [imports](sources.md#imports-kept-as-received).
- **Materials are large.** A growing input rotates into closed parts at a size or time bound declared per binding (default 100 MiB or one hour). A poll never makes its own material: a SQLite poller appends its rows to the binding's open part. One material per event is a defect.
- **Imported originals are kept whole.** An export ZIP is one material, stored as received, with its members addressed inside it ([sources](sources.md)).
- **A name is not identity.** Equal bytes may be several materials sharing one stored blob. The supplied name and declared type belong to the material, not to the bytes.

### Located files

For video and audio in a declared Downloads root, the directory capture keeps
the file's BLAKE3 hash, size, media type, path and file metadata in a listing
member. The member holds no file bytes. Its `document.captured` reading has
`located: true`; its original-source citation resolves to that listing, which
can be replayed independently of the external file. The external file is not
a material, and replay cannot reconstruct its bytes.

A library root can select metadata-only capture for recognized downloaded
Ollama blobs ([directory captures](sources.md#directory-captures)). These
observations keep path, size, times and filesystem identity without reading the
contents. Their `content` is unknown, rather than a hash inferred from a name;
the retained listing remains replayable. Hash-based located-content diagnostics
apply only when that content identity is known. Authored control vectors and
unclassified model paths keep full capture.

A changed file records its new hash. A move records the same hash at the new
path and a removal at the old path; earlier readings retain the earlier facts.
Other files in that root and files in ordinary document roots keep their
stored bytes. The external originals need their own custody and backup.

`sinexctl doctor` reports located contents with no recorded file path available
on this machine. Equal content at several paths counts once and any current
available path satisfies it. A path's newest acquisition determines which
content it can satisfy; replaying an older listing does not make that earlier
observation current. Removed paths and paths now containing another recorded
content do not satisfy their old hashes. This checks file presence from the
recorded facts, without rehashing media or checking another machine remotely.
An available copy satisfies the content even when another path cannot be
inspected. If no copy can be established and a path cannot be inspected,
doctor reports the lookup error rather than declaring the content missing.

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

## Bytes before rows

Raw bytes go into the shared append-only **segment log** ([`hashed-blobs`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md)). The writer appends a group's new bytes, syncs once per group, and commits the extents in the same transaction as the rows that cite them. A crash leaves at most an uncommitted segment tail, which is truncated when the segment is opened; the full durability order and its crash states are in [architecture](architecture.md#durability-order).

- **An event cites only stored bytes.** A material row names extents already appended and synced.
- **Held material.** The newest part of a growing input is held until its final cursor is admitted, so a failed admission retries the same bytes. After process loss, a driver may capture input again into a new linked part. Its manifest records `previous_through`, the admitted end of the previous part; replay reads the previous part only to that end, also when the replay's scope leaves out the later part. The previous part's stored bytes remain intact.
- **Cancelled acquisition.** Abandoning a submission stops its owned-file storage at the next read or seek, for plain and sealed material alike. No cursor advances for an unadmitted material; the original file remains available for the next attempt.
- **Open parts** are flushed before any event citing their bytes commits. Each batch carries the part's synced length, and admission refuses a record offset beyond it.
- **Deduplication of bytes** checks the stored-bytes index plus the hashes appended in groups not yet committed, so two equal blobs in flight are stored once.
- **Bytes rewritten whole are stored as chunks.** A producer may send a material of an input its source rewrites whole (a document saved again, a conversation export regenerated) as the ordered list of its content-defined chunks (the shared [`hashed-blobs`](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md) chunker: FastCDC cut points, 16/64/256 KiB). Sinex stores each chunk it does not already hold and records the material's name with its chunk names in order (`core.blob_chunks`) once the chunks read back as exactly the named bytes, so a revision that changed in one place costs only the chunks around the change. Readers see the same bytes: a chunked blob is read through its chunks' extent descriptors in order, and range reads cross chunk boundaries. A chunk several materials share is removed only when no held blob lists it.
- **Blob catalog state** records whether a whole content name is present, pending removal, or removed. A removed name can still serve as a chunk of a held blob. Retiring a chunked name detaches its list and marks newly unowned extents in the same transaction.
- **Extent deletion markers** identify physical ranges eligible for a punch, subject to pending chunk claims and backup holds. A newly committed extent inherits its own blob's pending removal unless another held blob lists it as a chunk. Admitting a new chunk list clears the markers of its chunks. Orphan cleanup marks unowned extents. Normal open, lifecycle work, cleanup and hold release use the same executor. It finds marked extents by index, checks surviving claims and open backup prefixes, and removes the exact descriptor after the hole is synced. A fresh claim can reuse intact marked bytes while a pending chunk or a backup hold keeps them. After a punch with an uncertain outcome, normal open completes it before admission can reuse any marked bytes.
- **Where bytes are read from** is the encoded extent descriptor in `core.blob_extents` (for chunked bytes, the descriptors of their chunks in order); `core.blob_segments` records the committed end. Producer receipts, listings and replay plans use logical material identity. Authenticated range reads resolve extent placement inside Sinex.
- **Catalog lookups are selected.** Opening a store reads its committed segment boundary, not the complete extent or chunk catalog. A read resolves only its named bytes and holds immutable handles to the selected extents or preparations; reading does not append a segment. Preparations remain readable across admission, acknowledgement and removal of their temporary pathname. A shared-file capture checks that the original stayed unchanged before registering its preparation.
- **Only admission appends preparations.** The single writer checks the selected names against the catalog, appends missing bytes, and commits extent rows and the segment boundary in the same SQL transaction. Memory holds preparations, unacknowledged groups and the selected handles needed by pending chunk claims; committed history is read from the database. Recovery trusts that atomic catalog boundary and truncates only its uncommitted tail. When it opens the segment and after each commit, before acknowledging it, the writer records, in the segment owner record `segments/current.owner`, the database identity (PostgreSQL system identifier and database OID) and the end it committed. Opening refuses, with a message naming the remedy, instead of truncating when the segment is longer than the database's committed end and the owner record does not show the extra bytes to be this database's own uncommitted append: there is no owner record, it names another database (an empty or freshly restored database has a new identity), or it records a later end (an older database restored against a newer segment). An unreadable owner record refuses the same way, and so does a store written before the owner record existed when it has a tail. When the writer opens, the record is synced, renamed into place and its directory synced; a writer is installed only after its owner record is durable. After each database commit that appended bytes, the writer overwrites the record's end in place and syncs it, and only then acknowledges the commit to its producer or caller. If that sync fails, the commit is not acknowledged and the writer stops, so not even a resend that finds the commit recorded is answered, until a restart replaces the record. A producer's `recorded` query reads the database, which shows a commit before its record is synced, so it answers only once the record is synced through the segment end its snapshot holds committed; it refuses if that sync failed or does not finish within 10 seconds, and the producer asks again. The record can therefore lag the database only by commits no producer or caller was acknowledged for, which their producers resend; it never names an end beyond a committed database row. A copy of the same database put back against a segment holding a later acknowledged end is refused, because the record already holds that end. This depends on PostgreSQL's `synchronous_commit=on`, which the module sets: with asynchronous commit a crash can lose a commit the record already names, and opening then refuses a segment that is in fact consistent. The in-place write and sync measured about 0.8 ms per commit on the development NVMe. Every Sinex writer of the segment holds `segments/current.lock` from before this check until it drops the writer. The refusal message says to copy the segment before truncating it, because truncation is irreversible; `sinexd` exits 65 for it. Each selected lookup checks its descriptor's hash and boundary; refusing an invalid descriptor never changes stored bytes.
- **Owned JSON records** decode through bounded record-range readers and hash the same bytes as they stream. Borrowed text parsers retain the input their parsing contract needs; the storage reader retains a compressed frame and a decoded frame rather than the whole record.
- **Names** are `blake3:<hex>` of the uncompressed bytes. Frames are seekable zstd; a range read decompresses and verifies only the frames it needs.

Deduplication here is of stored bytes only. Whether a second copy of the same content becomes a second material and how its records are recognised is [staging's](#re-staging-identical-content) and [identity's](events.md#identity) concern.

## Reading bytes back

- **Reads verify hashes as they read.** A mismatch is an error naming the material; it is never returned silently and never replaced by reading the live path.
- `material read <id> [--range A..B] [--to PATH]` returns or writes the exact verified bytes. A partial or failed write never leaves a complete-looking file, and the command never touches the original captured file.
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

**Staging** is the native acquisition path. It takes a declared binding or a
one-shot input, chooses its driver and parser, and records what was acquired and
admitted. Outside producers may instead supply their own materials and readings
through [ingress](producers.md). They share the admission and material contracts.

```
native input ──► stage ──► acquire material ──► parse ──► admit
```

### Continuous bindings

A continuous binding is a staged input declared in deployment configuration
from a [source declaration](sources.md). A binding resumes from its committed
cursor. For a newly discovered input, the target distinguishes future activity
from history already present at discovery. Existing history waits for an
accepted [acquisition plan](operations.md#adopting-existing-files).

### One-shot staging

**Decided target client surface:** `sinex stage PATH|URL|-…` uses the existing
staging operation and inventory. `--parser NAME`, `--account NAME`, `--export-date
DATE`, `--follow` and `--batch-events N` keep their meanings. Generic staging
uses the declared acquisition policy for the input. Domain-specific media
intake and sidecar import are owned by the [library application](library.md#adding-items). URL staging retains
`--allow DOMAIN` (repeatable), redirect/subdomain validation, the source's network
rules and `--pause S` per host. Reading a URL's history never fetches it. Web-fetch
authority for agents remains an open operator question.

`sinex stages` lists stage operations, `sinex op:ID read` reads their accounting,
and `sinex op:ID continue` continues accepted progress. Materials without a parser
are queried through `materials`; `sinex 'materials where parser is none' replay
--parser NAME --dry-run` tries a reader without storing results. `sinex parsers`
shows declarations. These target lines are not current-build help: the current
client is `sinexctl`, with its existing stage-list/stage-show/resume commands.

`stage PATH… [--parser NAME…] [--export-date DATE] [--account NAME] [--follow] [--batch-events N]` is the imperative form. `--batch-events` sets how many readings commit together (10,000 by default). It is an [operation](lifecycle.md#operations-and-actors), and each source it reads has its [run](events.md#producer-versions-runs-and-manifests). The daemon runs it for `sinexctl stage`; with the daemon stopped, `sinexd admin stage` runs the same command with its own writer. Paths are absolute, because the daemon reads them and the operation records them. The CLI form and its output are in [the CLI](interfaces.md#cli).

- **One parser for every path, or one per path.** `--parser` once names the format for every path; given once per path, the n-th names the n-th path's; without it, each file is recognised by [parser selection](#parser-selection).
- **Who may stage what.** An agent stages only paths under the declared source locations (every location a source's declaration reads on this host) and the staging roots the operator configures (`services.sinex.stagingRoots`, empty by default). A path counts as under a root only when nothing on the way to it is a symbolic link: the root's own path must be a real directory, and every component after it is opened from the root with links refused, so a root replaced by a link, a link inside a root, or a directory swapped for one does not lead outside it. Each path a directory walk finds is checked before any of its bytes are read, the walk does not follow directory links, and a refusal names only the staged item. Each file is checked again just before it is read, and a file stored without a parser is read from the descriptor that check opened; the source readers still reopen their planned paths by name, so a link swapped in between that check and their open is not yet refused. Staging any other path needs the operator as caller, and a refused stage answers with the places an agent may stage from. Decided 2026-11-01: an agent must not turn the daemon's read access into a way to admit arbitrary files (`~/.ssh`) as events. The caller is the daemon's computed author; once Sinex adopts common's `author_of(caller, via)`, "the operator" is its `Author::Operator`.
- **The account and the export date** are recorded in the operation's scope and on every material stored with no parser; the account is also recorded with each binding as its `account` option.
- **A staged input finishes.** It is read to its end and is then `finished`: staging the same unchanged path again reads nothing new, and a newer export of the same provider is a new path and a new stage. A path the daemon already reads continuously from its canonical location is refused: it is staged already.

| Staged | Material |
|---|---|
| a file | one material, stored as received; an archive stays whole, its members addressed inside it |
| a directory a format reads as one input (named with `--parser`, or found at its canonical location) | one PAX tar material (extended attributes, ACLs, sparse files, byte file names), its files addressed as members ([directory captures](sources.md#directory-captures)) |
| a directory with no parser named | each file in it staged as a file, in name order, so the parts of a multipart export are staged together and each is recognised on its own |
| a SQLite database a declared live-database source reads (Atuin, browser history) | its rows, read in one read transaction, committed WAL frames included; never an image |
| any other SQLite file | an imported original stored whole, with its rows read into a rows part |

### Parser selection

Parser selection is strict and declarative. A format declares the exact structures it accepts: a database's table and columns (Atuin's `history`), a text file's first line (an extended zsh history's `: <start>:<elapsed>;`), an archive's member layout (Google Takeout's `Takeout/` directory). Detection tests only these declarations. Exactly one match assigns the parser; none, or several, store the file with no parser and the matching formats listed as candidates. Detection never assigns a parser of another source and never guesses from a file name, and a format that declares no structure (a plain shell history, a CSV) is read only when named with `--parser` or found at its canonical location.

An archive is decided member by member. Every format whose layout an archive has plans its bindings on it, and each member is read by the one source whose binding selects it. A member that two sources would both read is read by neither: both are listed as its candidates and neither source reads anything from that archive, so nothing is read under a contested interpretation.

### Inventory and accounting

A stage records what it holds before any record is parsed: its **inventory**. Every member of every staged file appears in it exactly once, read from the archive's own listing, with its outcome. A ZIP's central directory is read without decompressing any member. A tar, or a gzip-compressed tar such as a Takeout `.tgz` part, is listed by streaming its headers through the decoder and skipping each member's data, so listing writes nothing and holds no member:

| Outcome | Meaning |
|---|---|
| read | read by the named source's binding |
| failed | the binding that would read it failed; the bytes stay stored |
| stored, not interpreted | kept in the stored original and read by nothing; when several sources would read it, they are listed as candidates |

Planning, progress, and output share typed inventory and accounting records. They are serialized at storage and transport boundaries; malformed reports are refused rather than displayed with missing counts replaced by zero. Stored progress keeps typed inventory and binding checkpoints; checkpoint accounting commits atomically with its batch and cursor. Finalization failures use the same `failures` field in the immediate report, the operation read and stages list, and are printed by the CLI. Counts are absent until the stage has ended once.

As each staged file is read, each product's line carries its **accounting**: the records the driver framed and what the parser made of them (read into readings, headers with no reading, failures with the first unreadable form), and the readings and what admission made of them (new, the same as an earlier export, revised, older, superseded), with the records the input no longer holds that were archived as removed at the source. Two identities hold for every product, every file and the whole stage, each side counted at a different point of the pipeline: records framed = read + headers + failures, and readings offered = new + same + revised + older + superseded. A product whose accounting does not balance ends the stage `stopped_early`, because a mismatch is a defect, not a status.

```
stage 0190…  ok
/exports/takeout-20300101T000000Z-001.zip  5 member(s)  read by takeout-chrome, takeout
  browser.takeout-chrome-history  read  records 2 (read 2, headers 0, failures 0)  readings 2: new 2, same 0, …
  google.keep  read  records 2 (read 1, headers 0, failures 1)  readings 1: new 1, same 0, …; first unreadable: …
  stored, not interpreted: 2 member(s): Takeout/archive_browser.html, Takeout/Travel/Trips.json
/exports/takeout-20300101T000000Z-003.zip  1 member(s)  stored, not interpreted (no parser)
```

`stage` answers with the operation and the inventory as soon as the stage is recorded and reads on in the daemon; with `--follow` it answers when the stage ends, with the final inventory and accounting. `sinex stages` and `sinex op:OPERATION read` read them later in the target surface. A binding is read by one stage at a time, and a path the daemon reads continuously is not staged again. A stage that stopped early, or whose daemon stopped while it read, ends `stopped_early` or without a result and is continued with `sinex op:OPERATION continue`: it plans the recorded scope again, keeps the accounting of the files it finished and the materials it stored, and each binding continues from its committed cursor. Each batch's transaction also saves the binding's accounting so far under the stage's `checkpoints`, and a resumed binding starts from it, so a product interrupted partway accounts for everything read before and after the interruption. The part of a material committed before the interruption counts its committed records as framed, because a resumed driver frames only the records after the cursor; everything else counts the driver's own framing. A stage that ended ok is not resumed.

### Held file revisions

A file explicitly given to a stage becomes a **held revision** once its bytes
commit: the material holds the bytes, and the observation records the path,
size and [metadata](#metadata) as found. Sinex never writes to, moves or
removes the staged original. Afterwards the original and the held revision are
independent:

| At the source, later | The held revision | What a later capture records |
|---|---|---|
| unchanged | readable by its material, unchanged | a re-stage reads nothing new ([re-staging](#re-staging-identical-content)) |
| overwritten | readable by its material, unchanged | a new stage is a new revision of the same input; its readings are admitted by [record key](events.md#what-admission-does-with-a-key) |
| renamed | readable by its material, unchanged; its observation keeps the old path | a stage of the new path is another input that shares the stored bytes |
| deleted | readable by its material, unchanged | nothing, unless a directory capture observes the removal |

Reads, replay and backup resolve the committed material, never the source
path. A [located file](#located-files) is the other mode: its listing holds
facts about content Sinex does not hold, and a removal is a new listing
observation while the earlier listing stays readable. The two modes are not
mixed for one observation: a held revision's material is its bytes; a located
observation's material is its listing.

**Acquisition.** A file stored with no parser is opened once and read from
that descriptor; its metadata is read before and after the bytes, and a file
whose length or file facts moved during the read has no consistent revision:
the stage fails that input with the acquisition problem and stores nothing for
it, so it can be staged again. Source readers of parsed files still reopen
their planned paths by name (sxnext-1n33); they are to read the same checked
descriptor under the same rule. Material and observation
rows commit only after the bytes are durable ([bytes before rows](#bytes-before-rows)),
and the committed material is checked against its own digest and length.

**Representation.** Current builds write held bytes through the ordinary
segment path. Sharing filesystem blocks with the original (cloning into a
stored-as-is frame on the same copy-on-write filesystem) is planned, not built
(sxnext-9zw.69); both representations read back through one material
contract, and where the store and the history live on different drives is an
open decision (sxnext-9zw.92). Byte-identical content shares stored bytes;
each observation keeps its own path and time.

**Choosing what to hold.** The existing entry is the one-shot stage of a file
or a tree; nothing is held automatically and no root is selected by default.
Selecting existing roots for intake, and who may authorize further selections,
is an operator decision (sxnext-57b.15); applying one is a separate operation
(sxnext-57b.16). Before an approved bulk intake, its plan states for each
selection the custody mode (held or located), input size, expected physical
writes and row growth, and backup impact, and the stage inventory then
accounts for every member. Verification reads each held original back through
the installed client and compares digest, size and metadata.

**Restoring.** A held revision restores its exact bytes, and its recorded
path and metadata, into a location the operator names; it never overwrites a
path silently. Current builds expose this for library items
(`library-open` writes the stored bytes out); a general per-material restore
with recorded metadata is part of the custody rollout. Retiring an original
path after verification is a separate operator action, never a consequence of
staging.

### Staging before a parser exists

When detection finds no parser, or more than one, the file is stored byte for byte as material with no parser, its candidates listed in its manifest. Staging takes observations from the open file and records the captured byte length. A file that changes during capture fails the stage for that input and can be retried. A candidate that requires sealed material needs an explicit parser for staging.

Each stage of such a file is a new material of the same input; replay reads no material that has no parser. A parser is assigned later through replay (`sinex 'materials where parser is none and …' replay --parser NAME --all`), recorded on the material and on the operation. When a new parser version arrives, records with no live reading are read automatically ([parser versions](events.md#parser-versions)).

### Stage as you go

Live streams are always saved as material parts assembled as they arrive (the spools of [streams](streams.md)), never only parsed in flight. Their bytes are in material parts before their events commit.

### Re-staging identical content

A new stage of byte-identical data records a new material and shares the
existing bytes. A retry or continuation of one stage keeps its material
identity. Replay retains the material and reads it again. Admission suppresses
repeated readings by [record key](events.md#what-admission-does-with-a-key).
A one-shot source without its own identifying fields uses the content digest
and record offset, so a new path does not create a second occurrence.

### One-shot inputs finish

A staged export is `finished` once read and never polls again; a newer export of the same provider is a new stage. Absence of a record from the newer export is not deletion.

### Inventory and progress

Decided target (2026-11-01): staging shows what it holds before parsing finishes. Within about two seconds of `stage` on a multipart export (the archive's central directory is read first) it shows the **inventory**: every member or product, its record count, which parser reads it, what was handed to Polylogue by material reference, and what is stored but not interpreted, with candidate parsers. As parsing runs, each product's line carries its **accounting**: new, the same as an earlier export, revised, removed at source, and record failures with the first unreadable form. The accounting is the identity of [completeness](sources.md#completeness), so every number is a sum over it.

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

- `stage PATH… [--parser NAME] [--account NAME] [--export-date DATE] [--follow] [--batch-events N]` returns the operation and the inventory; `--follow` prints the live inventory and ends with the operation's outcome. `stage list [--active]` and `stage show OP` read it later; the web Stage page is a drop zone plus the same list.
- Every status-like answer names what holds work back (`paced by: writer serving derivations`, `paced by: provider backoff until 10:42`) and shows no estimate unless the rate has held steady for 30 s.
- Materials stored without a parser are a queue with a visible size.

`stage-list` shows recent stages with each file's products and their accounting so far; files stored without a parser show as stored, not interpreted.

### The parser workbench

Decided target (2026-11-01). Materials come first and parsers whenever, so an agent can add a source without the original file:

1. stage the file: it is stored as material with no parser and listed as stored, not interpreted;
2. write the parser in the Sinex repository against a synthetic fixture shaped like the file; private bytes never enter tests;
3. `parser try PARSER mat:… [--limit N]` parses stored bytes as a dry run: it prints the events it would admit, record failures, time quality and keys, and admits nothing;
4. ship the parser. A passive notice says how many stored materials it can read ("parser google.travel 1 can read 6 stored materials (2 exports)"), and `replay "materials where parser is none and candidates contain P" --parser P` reads them.

`parsers [--unread]` lists parsers, their versions and the stored-unparsed materials per candidate. `replay QUERY --dry-run` shows, per field, how many readings change, with a sample of before and after pairs, and writes nothing ([replay](lifecycle.md#replay)). Over MCP, `stage` and `replay` are rows of `sinex_act` (replay compares by default) and `parser try` is a row of `sinex_read`.
