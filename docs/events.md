# Events

An event is a **reading**: one interpretation of a **record** in a material, or of parent events. This page owns records and readings, the event and its fields, the hierarchy of events, time, identity (record coordinates, source record keys, reading order, record hash, removal at source, alignment of rewritten histories), citations, and producer versions, runs and manifests. Bytes and staging are in [materials](materials.md); moving readings between live, archived and tombstoned is [the lifecycle](lifecycle.md); grouping records from different sources is [fusion](derivations.md#fusion); how derivations run is [derivations](derivations.md).

## Records and readings

- **A record** is a datapoint in a material: a line, a row, a file, a message. It is located by its **record coordinates** `(material, record offset)`, the record offset being the byte offset where it starts, plus event type and **output index** when one record yields several events of one type.
- **A reading** is the event that one read of a record produced. Reading the same record again (replay, a new parser version) makes a new reading with a new ID.
- **At most one reading of each record is live.** A new live reading of a record archives the previous one; the others are kept as archived readings ([the lifecycle](lifecycle.md)). (ruling 2026-10-27, cc-queued:ee52794c-8a9e-43b6-9fbc-9749c7e78e8f@2026-10-27T23:04Z).
- **History is implicit.** A record's history is its live and archived readings, grouped by record. There is no supersession pointer and no replacement table. (ruling 2026-05-24, codex:019e309f-7614-7381-a8ac-f9080f304ee6@2026-05-24T17:18Z).

Output indices are zero-based unsigned 64-bit integers on public interfaces. Stored coordinates use nonnegative SQL `bigint`; admission and citation lookup check that boundary without wrapping. Widening the representation preserves existing coordinate values and decimal citation suffixes.

## The event

| Field | Meaning |
|---|---|
| `id` | UUIDv7, random, assigned when the reading is made; new on every read |
| `source`, `event_type` | two fields, never one joined string split back |
| origin | exactly one of: a material origin (`material`, `record_offset`, output index), or a non-empty list of parents |
| `ts_orig`, its quality and precision | when it happened, or unknown ([time](#time)) |
| `ts_coided` | computed from `id`: when Sinex made this reading |
| `ts_persisted` | when the row was written |
| `run` | the run that produced it, which names the producer and its version ([runs](#producer-versions-runs-and-manifests)) |
| `commit_seq` | its position in commit order: a transaction's events take consecutive positions, one each |
| `source_record_key` | per the kind's declaration, or none ([identity](#identity)) |
| `reading_order` | which of two readings of a record is newer ([reading order](#reading-order)) |
| `record_hash` | fingerprint compared on re-observation ([record hash](#record-hash)) |
| `record_state` | `present` or `removed` ([removed at source](#removed-at-source)) |
| `payload` | typed by the kind's registered schema |

**The ID is the reading's, never the content's.** There is no content-derived ID and no idempotency by ID, because a new read is a new observation. (ruling 2026-05-07, cc:5fdffc35-be4a-457f-bb6b-4caa52b152c3:ae53f63b-8e16-4ec8-b34b-1fd830c88415). (ruling 2026-03-06, codex:019cbc74-e62a-7d93-987c-4848ca636a75@2026-03-06T00:00Z).

- **One origin.** The builder requires one origin, the wire format refuses both and neither, and the parent-list type requires a member. The database checks the staged origin, the material and offset pair, and both directions of the [link between a derived row and its parents](admission.md#storing-parents).
- **Events are built only through the builder,** so origin, time and key rules cannot be bypassed by a struct literal.
- **Stored events are never changed.** Anything about an event changes through a new reading or a lifecycle transition. Only the writer's database role inserts; a trigger refuses every UPDATE and every DELETE of an event row, with no session-flag exception. The one change an event row ever takes is [tombstoning](lifecycle.md#tombstone), which clears an archived reading's payload and keeps its skeleton.
- **Payloads are typed** against a registered kind schema; an unregistered type is refused ([kind registration](producers.md#kind-registration)). A changed payload is a new kind version, and stored events are read under the schema they were admitted with. The registered schema includes the doc comments of the payload types and the names of the types it refers to, so rewording one of those comments or renaming such a type is a change of the kind too: a deployed database refuses a build that declares a registered version differently.
- **Unknown, not applicable and withheld are distinct.** A field Sinex could not observe is unknown; a field an output action removed is withheld ([privacy](privacy.md)); neither is shown as empty.
- **Nondeterministic inputs are events.** A model call, random choice or outside lookup a derivation depends on is recorded as an event, so replaying the derivation reads the same input.

## Hierarchy

Events are hierarchical interpretations, which the operator calls the core feature. Derived events sit above their parents at every level, and the finest grain is always kept.

- **Every level is a stored event with exact parents**, so it is citable, archivable and derivable from. Recipe answers, figures, findings, activity sessions, episodes, context packs, narratives and forecasts are stored events ([higher layer](higher-layer.md)).
- **Nothing at the top is ephemeral.** Results are computed when their inputs are admitted; a derivation computed on request says why.
- **Derived events are admitted through the same admission path** as read ones ([admission](admission.md)), recomputed on dirty keys ([derivations](derivations.md)).
- **A reading cites the exact parents its producer used.** Their order and repeated references are part of the reading. A [keyed computation](derivations.md) can read more than it uses. Its read ranges determine when to recompute, including when a formerly empty range gains a reading. An interval can see thousands of unchanged refreshes and cite only those that affected its state. [Whole-chain operations](lifecycle.md#whole-chains-move-together) follow the actual citations.

## Seven kinds of the same

Sinex distinguishes seven meanings of "the same". They share machinery but never a meaning:

| Same … | Decided by |
|---|---|
| bytes | content digest |
| record location | record coordinates |
| source record | source record key |
| newer version of that record | reading order within its namespace |
| reading | event ID |
| occurrence seen by several sources | a fusion rule, a shared identifier or the operator's `same` ([fusion](derivations.md#fusion)) |
| counted once in a metric | the metric's unit |

A parser fix re-reads old bytes into a new reading without making them a newer source state.

## Time

- **Time is decided once, when a record is framed.** The writer never sets or changes `ts_orig`. A producer outside the daemon supplies `ts_orig` with its quality, and it is honoured as given.
- **Quality** is declared per kind: `captured`, `intrinsic`, `file_mtime`, `operator`, `unknown`. A quality value can only be built from the field or evidence it names. The staging time is never `ts_orig`.
- **Unknown stays unknown.** A missing source time or a declared missing-value sentinel gives `unknown`; a present but unparseable time makes the record a record failure.
- **Precision is part of the time:** `instant`, `second`, `minute`, `day`, `month`, `year`, or `bounded` with an end. A coarse time stands for its whole period, starting in the zone the source meant. Precision comes from the declaration or per record, never inferred from a midnight.
- **The source's own representation is kept** in the payload beside the resolved `ts_orig`, offset or zone included.
- **Time records per byte range** for live streams: `(material, byte range, captured at, precision, clock, quality)`, append-only, read by framing on capture and on replay, so replay resolves the same times.
- **Plausibility is a label, never a rejection.** The query field `time_suspect` reports an implausible time, such as `future` or `epoch zero`, while preserving the stated time and the event. `time_suspect:known` selects labelled events; an unlabelled time has an unknown value.
- **Ranges are half-open.** Ties among equal times break by record coordinates and output index, then by a per-record tie counter, never by commit order or event ID.
- **One time vocabulary in both products:** quality and precision on every time; published `polylogue.*` events carry both.
- **Derived `ts_orig`** is declared by the derivation from its inputs, never "now". An inherited boundary names its supporting parent and keeps that parent's time quality; computing an interval does not make a captured instant intrinsic.

How queries use these clocks is in [query](query.md); the clocks themselves and the logical day are in [architecture](architecture.md#configuration-and-clocks).

Time from other hosts carries its clock details (clock identity, measured offset and clock samples), labelled and never rewritten ([time across hosts](hosts.md#time-across-hosts)).

## Identity

A field key uses the fields the kind declares. The material and its input locate
the bytes; their assigned IDs never salt that key. The same source record read
from another export therefore compares with its existing live reading.

### Two identities and one key

- **Reading identity** is the event ID. Replay makes a new one.
- **Record identity** is the record coordinates. They are stable across replay, which re-reads the same material at the same offsets. They are stored in columns, never as the primary key.
- **The source record key** recognises the same source record seen again **in another material**: a re-staged file, an overlapping export, a row that changed after capture, a rewritten file, a deletion at the source. It is never the primary key and never the event's identity: within one material, the record coordinates identify a record. A derived event has no material, so its record is identified by its key.

### Key kinds

Each kind declares exactly one key kind, or explicitly none; the builder cannot omit the declaration. A source may declare its own key for its events of a kind. The database scopes each key by source, so two sources' keys never meet. One shared function builds every key from exactly the declared fields: BLAKE3 of the event type, a zero byte, and the declared fields' values as a JSON array in [canonical JSON](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/canonical-json/README.md) (object keys sorted at every depth, numbers as the parsed value holds them), so a key field holding an object gives the same key whatever order its members arrived in.

A kind's key is one rule, registered with the kind. The rule may choose its fields by what the record holds: a field that is present, a field equal to a value, or a field holding non-blank text, with a fallback rule otherwise, ending in the record's location. The kind's time, removal and owned-bytes rules are registered with it the same way, and the builder evaluates that one declaration for readings built in process as admission does for readings producers send, so the two paths cannot disagree.

| Key kind | Key | Used by |
|---|---|---|
| natural | a provider ID, a row's own ID column, a journal cursor, a commit hash, `(database, events.id)` | API syncs, SQLite rows, journald, git, ActivityWatch |
| input offset | `(input, offset in the logical input)`, the offset counted across all chained parts so re-chunking does not change it. For a one-shot file whose records have no identifying fields, the input is the file's **content digest**, so a byte-identical re-stage is recognised whatever its name. For a self-rewriting history whose records carry no time, the record's **first-seen** offset, carried across rewrites by [alignment](#alignment-of-rewritten-histories) | append-only files and streams without IDs; plain history files |
| path | `(source, path)`; a move is a path disappearing while another appears with the same content | directory snapshots |
| derived | the parents' keys (or, for a keyless parent, its logical-input offset) plus the window or scope; `query:<hash>` for request-made derived events | derivations, agent-written derived events |
| none | declared explicitly; record coordinates are the only identity, and a new capture is a new record | live streams with no natural identity (clipboard, notifications, window manager, D-Bus) |

A key never contains content, for a kind whose readings supersede (content belongs in the record hash); the material the record arrived in; the processing order or run; or the producer version. Any of these would make the same record look new.

If any declared key field is absent, the record uses its location instead. An explicit `null` is a field value and is hashed as `null`; missing and null fields are distinct. The key stores only the full BLAKE3 digest, not the original values. Keyed payloads keep nullable identity components as explicit JSON null. In `note.document` version 4, the two raw-path components are null when the corresponding text paths identify the note.

### What admission does with a key

Admission compares with one **live** reading. When the kind supplies a key, the subject is that key within its source and event type, even across materials. Otherwise it is the material, byte offset, event type and output index. Conflicting sources for one keyless output are refused. Archived readings never suppress or block anything.

- **Suppress** an unchanged reading. A later observation of the same record hash confirms the live source reading at that order. A different hash ignored under `SuppressRepeat` does not confirm the old content.
- **Supersede** with a changed, later reading under `ReplaceWhenNewer`. Admission archives the previous reading with reason `newer_reading`, together with its [whole derived chain](lifecycle.md#whole-chains-move-together). Older offers leave the live reading and its order alone.
- **Removed at source** is a newer reading in state `removed` ([below](#removed-at-source)).

Readings of the same thing by different sources never meet under one key: they are separate records, and [fusion](derivations.md#fusion) groups them only for a defined family.

**Idempotency is per operation.** Admitting a record, a producer resend, recomputing a derivation and association are idempotent. Staging identical bytes is not: it makes a new material ([re-staging](materials.md#re-staging-identical-content)). Replay is not idempotent in its readings but converges to the same live state.

### Reading order

A number set when the record is read:

| Input | Reading order |
|---|---|
| tailed input | `(revision number << 40) \| offset` |
| polled source | the time the poll started |
| export | its export date; an export without a known date waits for one, given by `--export-date` |
| outside producer's write | the explicit source order or the next order [assigned by Sinex](producers.md#write-identity), independent of host clocks |

- **Orders compare only within one ordering namespace.** A tailed input uses its revision chain. Polls and exports use the source. Outside producers compare readings of the same record key or physical output within a source and kind. Producer identity scopes frame retries.
- **A later unchanged observation advances the live comparison order.** After 10 (A), 30 (A), then a late 20 (B), the reading admitted at 10 stays live. Its ID, material, reading order and commit position still describe the original observation. The live row compares the next offer against 30.
- Equal orders compare by record hash, with the larger hash winning. Within one batch the highest order and hash compete against the live reading. The last offered ordinal breaks a remaining tie.
- Archiving ends this live comparison. Restore starts from the restored reading's own order. Replay first withdraws the readings in scope, then compares new offers with any live readings that remain. A source withdrawal synthesized from a live reading follows its last confirmed order.

### Record hash

Admission compares the revision supplied by the format that produced the
reading. The same native parser uses one rule for in-memory records and
bounded reads from stored material.

- Native records default to BLAKE3 of the exact framed bytes, including JSON
  whitespace. A format may define its own input, such as unfolded calendar
  lines without the export stamp. A parser can include material facts such
  as the path or transcript defaults.
- Taskwarrior exports and library scans hash compact JSON after removing the
  declared volatile fields. To preserve the revisions of admitted exports
  and scans, each removal fills its slot from the last field, in declaration
  order. Other fields, including nested objects, retain their resulting
  order. Changing only the volatile values leaves the hash unchanged.
- [Producer offers](producers.md#write-identity) use BLAKE3 of the kind
  name, a zero byte and the compact JSON payload in offered field order,
  before normalization. The frame gives a record start or parent IDs and
  carries no native revision. A native reading and a producer offer can
  share a key without having equal revisions.
- In-process derivations include canonical payload JSON and sorted parent
  IDs in their revision. Derivations can also account for other inputs.

Revision inputs are chosen before disclosure rules apply. Sealing protects
the resulting record hash with a keyed hash. A payload digest identifies
the canonical JSON value independently of its record. Canonical JSON sorts
object keys at every depth. Changing the encoding of a stored revision can
turn a confirmation into a replacement or change the winner at equal order.

### Removed at source

When the source reports a deletion (a soft delete, a row gone from a full pass, a mail deleted on the server), admission records a newer reading in state `removed`, ordered like any revision, so an older export cannot bring the record back. It is never ignored, never turned into an addition, and never a lifecycle act. Views and counts leave out records whose live reading is removed, and show `removed at source` on request. A later reading where the record reappears is a newer `present` reading. A line missing after a shell rewrote its history file is expiry, not removal.

A kind declares what marks a reading removed: a field holding the removal's time, or a boolean marker where sources report that a record is removed without always saying when (a trashed bookmark or note, a withdrawn vote, a deleted task, a cancelled calendar event, an unsent message). With a marker the removal time is a separate optional field, and it stays unknown unless the source states it: no update time, creation time, send time, read time or epoch stands in for it.

### Alignment of rewritten histories

A rewritten revision's records are aligned with the previous revision's. A matched record keeps its key. An unmatched record gets a new key. Equal records consume distinct previous locations, one per match. Append files align against the previous revision's bounded tail (16 MiB of record bytes or 200,000 records, allowing one longer record). Records older than this tail can be read again during a rewrite. The alignment procedure per input shape is in [sources](sources.md).

A matched record's reading stays where it was first read. An aligned append material lists exactly the fresh framed ranges in `records`. Its ordered `kept` runs map the other framed ranges to their original material and byte offset. A part with neither field reads every framed record at its own location. At restart, Sinex checks this partition against the admitted prefix and rebuilds the bounded tail directly from those locations. A later rewrite can remove the original reading even after a restart. Missing, conflicting, unordered, or overflowing location evidence stops restoration without changing the committed cursor or stored material.

Stores created before append rewrites recorded their kept locations need a finite custody check before activation if they contain such rewrites. The current writer provides the complete partition at admission. Ordinary restart takes retained locations from that evidence without reading predecessor revisions to reconstruct them.

## Citations

Readings are cited by event ID, records by coordinates, things by source record key, and spans by time. A record citation resolves to the record's live reading across replays, and through the [re-chunking](materials.md#re-chunking) map. The citation forms and their resolution are in [query](query.md#citation-forms).

## Producer versions, runs and manifests

Every event says exactly which version of which producer made it.

- **Manifest**: what a producer is: name; kind (binding, derivation, outside producer, capture node, the daemon, the API); version; code commit; kinds emitted and read; parent manifest.
- **Run**: one execution of a manifest, with host, times, status, and its effective configuration and that configuration's hash. A run never spans two versions.
- **Every event names its run, so its producer version is exact.** Queries expose `producer_version` as a field of every event.

Manifests, runs and [operations](lifecycle.md#operations-and-actors) are three distinct records. An operation that ingests data also has a run.

### Parser versions

A new parser version applies to newly staged material. Records that the new version may now read and that have **no live reading** (record failures, materials staged without a parser) are read again automatically; nothing is archived by that, since nothing was live. Reading again records that have live readings is a [replay](lifecycle.md#replay), an operation, compared first with `--dry-run`.

### Derivation versions

A new derivation version is compared with the old one on real data before it switches. `recompute DERIVATION --compare` stores the comparison without replacing the outputs ([versions](derivations.md#versions)). Each derivation declares one of:

- `recompute`: a switch replaces its outputs over the recomputed scope as a set, archiving the old ones with reason `version_change`, whole chains, whether or not keys match;
- `keep_history`: the new version applies from the switch onward.

Until a switch, the new version processes new inputs from its committed position. **Nothing recomputes history at daemon start.** Status lists derivations with mixed versions and pending switches. Execution and the switch itself are in [derivations](derivations.md#versions).
