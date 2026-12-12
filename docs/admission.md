# Admission and storage

Admission is the one way an event enters Sinex. This page owns the admission function and its writer, failures and progress, the commit log and positions, how the store represents events, liveness, raw bytes and read models, schema evolution, and the write path's performance targets. The durability order and crash states are in [architecture.md](architecture.md#durability-order); identity and the classification rules admission applies are in [events.md](events.md); the lifecycle operations it executes are in [lifecycle.md](lifecycle.md); the NATS ingress, the producer client and the confirmed stream are in [producers.md](producers.md).

## Admission and the writer

### Who calls it

**One admission function stores every event:** the daemon's own sources, derivations, replay, lifecycle operations, API requests, and the NATS ingress on behalf of every outside producer. Writes inside the daemon go straight to it, because routing them out to NATS and back would be a detour with nothing to gain; writes from outside arrive through the [ingress](producers.md).

### The transaction

One transaction admits a batch:

1. allocates commit positions from the counter row, as its first statement;
2. registers material references and extents;
3. checks kinds, schemas, origin, time and parents (each parent live, not tombstoned);
4. ranks the batch by [record identity and reading order](events.md#identity), then classifies each winner against the live reading and records any later confirmations;
5. stores the admitted readings' [parents](#storing-parents), inserts events with their commit positions and writes live membership, archive changes and material status;
6. writes dirty keys, record failures, cursors, carry and reader memory, frame acknowledgments and the operation row;
7. checks cancellation once more, then commits.

Before archiving or assigning reading orders, the writer checks the record
origin of every offered event, including repeats, and the locations of failed
and removed records. Each must cite a registered live material at a decoded
byte offset from zero through its length, inclusive. Replay also checks every
material in scope. Keyed built-in readings require an immutable input.
The writer uses the facts it just inserted for a new material and looks up
other distinct material IDs in pages of 256 within the same transaction.
A repeated registration still needs that lookup. An invalid citation refuses
the batch, including its progress and any registrations.

A caller that planned its batch against committed state supplies a
precondition, which the writer runs inside this transaction before
admitting the batch. The general one is a planned read: a commit position and
the scopes of readings the plan read (readings of a kind selected by the text
or array at a payload path); any reading in a scope admitted, archived or
restored after the position refuses the batch as a conflict, nothing
commits, and the caller plans again. Library curation is planned this way. The writer holds no lock across a
caller's planning.

The writer uses one admission transaction for checked and plain batches,
source cursors and stage accounting, durable request steps and their replies,
and signal decisions with their checkpoints. A source content refusal may
record failed records and advance its cursor in a fresh transaction once the
original admission rolls back. A signal decision can commit a checkpoint by
itself, or commit a report and its delivery readings with that checkpoint.
The decision still checks its observed position and checkpoint revision.
Delivery attempts and acknowledgments keep their own durable state.

Replay sequences share one transaction across their batches and can roll it
back after comparison. Lifecycle batches, owned-blob release, stage-only
inventory and backup operations have their own transaction boundaries.

A producer is told success only after commit. Detector hits are not written here: they are a [read model](#read-models).
Derived-parent checks deduplicate the requested IDs before forming
SQL arrays, then read class and current membership in transfer pages of 256.
Every parent is still checked inside the same admission transaction and session
writer claim. Missing or nonlive parents retain their existing refusal behavior;
original parent order, duplicate references and event identities are preserved.
Fresh parameter-aware reads bound compressed-columnar planning without limiting
the admitted population or changing class inheritance.

**Outcomes** returned to the caller, per row or per batch: `admitted`, `repeated`, `superseded`, `older`, `removed`, `failed`, `superseded_in_batch`, dropped outputs (`superseded_input`, an output whose parent was archived meanwhile), the dirty keys, the committed position, and the ID mapping a caller needs to cite what it sent.

### Storing parents

The writer puts each derived reading's ordered parent IDs in `core.parent_block`.
It records the block IDs in order in `core.event_parent_block`, keyed by child
and slot. Both tables are ordinary PostgreSQL tables. Walks in either
direction can use them without reading compressed events.

A list ends a block after 2,048 IDs at most. After 256 IDs the writer can
end it earlier at a boundary chosen from the current UUID. Inserting an
early observation can therefore leave later blocks unchanged. The hash
index finds candidates for sharing. The writer compares the entire ordered
array, including repeats, before reusing a block. Reconstruction concatenates
members in slot order. A membership index finds the blocks that contain
a parent, and a reverse index finds the children using those blocks.

Admission writes the list before its event. An insert guard requires the
first slot for every derived event. A deferred guard on that slot requires
a derived child when the transaction commits. Source observations need
only the material and record offset pair.

The upgrade from schema 68 checks each ordered list against the distinct
edges before retiring both old representations. It keeps the distinct
parents of older tombstones in UUID order. A disagreement rolls the
transaction back. PostgreSQL can keep bytes of the dropped column in old
tuples until it rewrites those tuples. Logical backups omit the column.

### One writer

- **A session advisory lock** refuses a second writer. The counter row makes allocation order equal commit order for any number of writers, so a reader never skips a position even if two writers ever run.
- **Priorities**: live before derived before bulk, decided at transaction boundaries. Bulk transactions are bounded by duration, with live batches served between them. Each binding reads a bounded turn, then yields. Turn and batch budgets schedule work and never cap input.
- **Set-based writes**: one streaming text `COPY` into a staging table, one classification snapshot, a fixed number of set-based statements; round trips never grow with the number of rows replaced. COPY uses a fixed 64 KiB buffer and bounded JSON string fragments; payloads, string keys and other fields stream through it without a whole-batch or whole-field encoded copy. JSON keeps the same compact serialization and COPY escaping. Network backpressure yields within that stream while the same admission transaction remains atomic.
- **Private staging**: the writer session clones the declared `core.admission_stage` layout into a temporary table when it claims admission. Every batch resets this private table, and commit discards its payloads. The shared table remains an empty schema template for checked SQL and logical restore; a writer claim clears any legacy scratch rows once with `DELETE`, which can coexist with a dump. A dump's shared relation locks therefore leave admission running without accumulating scratch row versions under its snapshot.
- **Parsing** runs on blocking workers with permits, at most one batch parsed ahead of the batch awaiting its answer, so memory is bounded by waiting rather than by a cap on input.

## Failures and progress

- **A record a parser cannot read** becomes a record failure tied to its stored bytes (material, record offset, reason, parser version, run), written in the transaction that moves the cursor past it; the rest of the material continues. Retrying it is a [replay](lifecycle.md#replay) of those bytes.
- **Unstorable text is diagnosed before staging.** The native event builder refuses a payload string or object key containing NUL with `unstorable_character` and an escaped JSON field pointer; the diagnostic never contains the field value. Parser drains record this as the record failure and continue with the following record. Document text extraction drops NUL from interpreted text and titles; the source material retains its exact bytes.
- **Cursors commit with what they cover** and never move past data that was neither admitted nor recorded as failed.
- **A transient database or transport failure** is retryable with committed progress unchanged; it is never reported as a parse failure or as an empty success.
- **An all-suppressed or empty poll** still saves its legitimate progress.
- The writer records an outside producer's content refusal against each distinct, attributable record in the same transaction as the frame refusal. A frame with no attributable record cannot advance the binding this way. See [producers.md](producers.md).

## Commit log and positions

- **Commit positions** come from one counter row updated as the first statement of every admitting or lifecycle transaction. Values may skip after a rollback; readers rely only on no smaller value becoming visible after a larger one.
- **An event's position is on its own row**, found through the commit-order index on events. **`core.commit_log`** is a plain table (never a hypertable), written in the same transaction, with one row for each position that holds no event: lifecycle changes, tombstones and transactions that admit nothing. The one commit-order reader merges events, archive history and tombstone notices by the global position with deterministic order inside each position. It emits a terminal marker only after that position's data. The event-only derivation read fetches events by `id`.
- **Bounded reads.** Each commit page captures one database head and applies scalar position bounds to every source branch. Categories select bounded keys before event payloads are read. Event-only pages keep the commit-position and event-ID pairs for both stored-size and payload reads, scanning each bounded position range once; UUID age does not determine admission order. A partial-position cursor still reads that position's remaining changes and terminal marker; a fully completed head returns without reading event history, after its history access is checked. The publisher uses the same ordered feed with only event identity, class and kind, because it publishes references. Compressed batches keep TimescaleDB's commit-position min/max metadata alongside their existing time ordering and bloom metadata. During its sparse-index build, lagged readers wait for the feed access path without advancing their positions; a fresh publisher at the head can still emit the completion marker for its start position.
- **Pruning.** Rows below the smallest position of every commit-order reader are pruned. That is the one routine delete in Sinex; as-of reads and time lookups use events and the archive changes, so pruning loses nothing.
- **Partial positions.** Transfer paging uses a private within-position cursor. A scalar consumer checkpoint advances only over complete positions, after the confirmed publisher's cumulative completion marker is acknowledged. A tombstone allocates its own global position under the counter lock and keeps the original admission position in its skeleton; it never reuses the current head.
- **Every position is a PostgreSQL row committed with the work it covers**: derivation positions with their outputs, the publisher's and each read model's with their work, source cursors and carry with their events. No position lives in NATS.
- **Commit-order readers share one table.** `core.consumer_positions` holds one row for each reader: the publisher of each confirmed-stream instance (`publisher/<instance>`), each read model (`read.<name>`) and each per-event derivation (`derivation/<name>`). A derivation's row also keeps the largest reading order of the outputs it has admitted; a version switch resets its position and keeps that order, so the outputs it admits next are newer than every earlier one.
- **Wakeups.** The writer publishes the latest committed position on a watch channel; readers compare it with their own position, with a polling backstop so a lost wakeup only delays.

The order in which bytes, rows and positions become durable is the [durability order](architecture.md#durability-order).

## Storage representation

### PostgreSQL and TimescaleDB

PostgreSQL with TimescaleDB is the one transactional store.

- `core.events` is a hypertable on `id` with daily chunks. Closed chunks are compressed, segmented by source and kind, ordered by `ts_orig, id`, with chunk skipping on `ts_orig` and bloom sparse indexes on `id` and `material_id`.
- `ts_orig` accepts NULL, both PostgreSQL infinities and finite timestamps through `294247-01-01 23:59:59.999999 UTC`. Later finite timestamps exceed the range supported by TimescaleDB chunk skipping and the database refuses them at insertion, including through restore SQL.
- Day queries over months of compressed chunks, and archive, restore, replay and tombstone on them, stay within the [targets](#performance).
- No foreign key points into a hypertable; admission checks references.
- **What each event writes** beyond its row: the primary key on `id`, `(event_type, ts_orig)` for kind and time questions, the commit-order index `(commit_seq, id)` that every commit-order reader follows, and a block-range index on `(material_id, record_offset)`, since materials are UUIDv7 and record offsets ascend within a material, so storage order follows record location. Per-source and all-kind time questions read `(event_type, ts_orig)` ranges, chunk skipping on `ts_orig`, and the per-source and per-run counters; events carry no per-source, plain time or per-run index. Derived events reference [shared parent blocks](#storing-parents) in the same transaction.
- No DML touches a compressed chunk except tombstoning, which clears payloads. Archive and restore leave event rows alone: they change liveness and the archive changes, not the event rows.
- A tombstone deletes its events chunk by chunk, each statement bounded by the first and last ID it deletes. On a compressed chunk TimescaleDB decompresses the batches that hold a row between a delete's bounds, so there the tombstone deletes in groups of consecutive IDs and decompresses only the batches that hold its events, however far apart their IDs are. A group holds at most a hundred events, which keeps each statement within TimescaleDB's limit on rows decompressed by one statement; the limit is not raised. A chunk that is not compressed takes one statement.
- Activity aggregates bucket and select on `ts_orig`, and group only by bounded dimensions.
- Clusters are initialized with data checksums.

### Liveness

**Liveness is recorded per record, for every kind,** because replay works on arbitrary records within a material, not only whole materials.

- Each live reading has one row in one of two narrow tables. `core.live_equivalence` addresses it by source, kind and encoded key. `core.live_locations` addresses a keyless reading by material, offset, kind and output index. The reading itself retains its exact origin in either case.
- Classification ranks staged metadata without payloads, probes the winning subject by its complete unique key and compares order and hash once. For an existing keyless slot, admission checks the source on the exact live event. It rejects conflicting source namespaces within the batch or against the stored reading.
- The writer applies replacements and confirmations by the selected live event ID before discarding suppressed offers. A confirmation advances the live comparison order in the same transaction as source progress. It emits no event, archive change or commit position. Derived outputs still advance their order only on admission.
- **Writer assignment** starts above the greater of the live comparison order and the [producer counter](producers.md#write-identity). The counter is keyed by source, kind and a digest of the declared key or physical output. Only subjects requesting assignment need these indexed lookups. The writer processes offers in frame order, including suppressed offers, and raises counters once per distinct subject in the same transaction. An explicit offer below the live order can leave a lower counter. The live head still governs the next assignment.
- **Leaving the live set** transfers the head's order, including confirmations, to the counter before removing the live row. A direct replacement already carries at least that order. Restore starts live comparison at the restored event's own order and leaves the assignment counter intact. Explicit replay can therefore admit an older order without lowering the next assignment.
- **Schema 67** raises missing or low counters from archived events in one pass over their identities and orders, fetching 4,096 at a time. Live rows already cover their events. The upgrade leaves higher counters and live comparisons alone. It cannot recover confirmations discarded before they were recorded or orders lost to earlier tombstones.
- **Classification skips live lookups for new record locations.** Admission registers a material before any event cites it, so a material the transaction itself registered has no live row by record coordinates; its records are compared only with each other. Keyed readings are always probed, since a key outlives its material.
- **The primary key refuses a second live reading.** A reading classified as new inserts its live row, and a reading that replaces a live one updates that row. No write to the live tables resolves a conflict silently: a second live reading of one record or key is a refused transaction.
- **Live intervals keep how far they reach.** A third side table, `core.live_intervals`, holds one row for each live event of an [interval kind](derivations.md#intervals-that-reach-a-window) that is open or reaches past its start: event ID, event type, the kind's narrowing value, start, and its end or, when the end is unknown, the bound its kind declares. Admission writes it from the staged batch, archiving deletes the row and restore writes it again, each in the liveness change's own transaction; a tombstoned event was archived first, so it has none. Compressed event chunks carry no index over a payload value, which is why the reach is kept beside the events. A GiST index over `(event type, narrowing, [start, end or bound])` answers which intervals that reach a known time contain an instant, and a partial B-tree lists the open ones; the text columns in that index need the `btree_gist` extension, which database preparation installs. A kind declared as an interval later, or given a bound later, gets its stored events' rows from its own upgrade step.
- **Live outputs keep the range they cover.** `derivation.output_ranges` holds, for each key and live output of a type whose derivation declares it, the time the output covers; the batch that admits the output writes the row and archiving deletes it. It answers which stored outputs an input's range touches, with a GiST index over `(derivation, event type, [start, end])` for ended outputs and a B-tree over open ones by key ([derivations](derivations.md#stored-outputs-an-inputs-range-touches)).
- What the states mean and how operations move readings between them is [lifecycle.md](lifecycle.md).

### Read models

Every read model is declared, rebuilt from events, and kept current through its own consumer position, following every lifecycle change (archive, restore, replay, tombstone).

Search and embedding consumers each keep a rebuild generation in
`core.counters` under their consumer name, initially zero. Resetting an empty
search index with saved progress or replacing the vector index advances its
generation in the same transaction. This distinguishes [query continuations](query.md#read-context-paging-and-budgets)
across rebuilds that reach the same commit position.

- **Search.** Bundled kinds opt in to the running index. It covers shell commands, screen text, documents, mail, chat, and journal messages and their system or user units. Other readings stay available through field queries. An outside kind's registered declaration opts into words or words and trigrams. Search policy for bundled kinds is part of the read model, so it can change without changing a source or kind version.
  Searchable readings keep one normalized copy of their text in `core.search_text`, in numbered pieces when it is long. Word, phrase and prefix queries use the word index. Kinds that request trigrams share the text column through a partial trigram index. Results refer to the event once even when several pieces match. Class grants apply to all text reads, and sealed readings are never indexed. Backups leave the index rows out. An index with no rows has indexed nothing: the search reader checks this once at its start and reads from the beginning when it is so, which is how a restored copy rebuilds from the events.
  The updater uses committed payloads it has already read. It serializes with tombstone deletion and skips tombstoned event IDs, so a delayed page cannot restore deleted text. A tombstone batch takes the search and embedding index locks without waiting. If an index is busy, the lifecycle request retries outside the writer and ordinary writes can proceed. An index write failure rolls back the page and leaves its position unchanged for retry.
- **Detector hits.** A consumer with its own position records which detector versions matched each field, follows every lifecycle change, and catches up from the start of the affected kinds when a detector is added or edited. Their use is [privacy.md](privacy.md).
- **Typed views.** Per-kind typed views are generated from the kind registry over live readings.
- **The SQL reader is an access boundary:** a database role that cannot read raw payloads, keys or hits, and sees withheld fields only as [privacy.md](privacy.md) allows.

### Raw bytes

Raw bytes are in the segment log of [hashed-blobs](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md), written by the one writer in the [durability order](architecture.md#durability-order). Material extents and revision extents are segment extents. Only the segment reader exists. What a material is and how its bytes are read back is [materials.md](materials.md).

## Schema evolution

The schema is declared, never hand-altered. (ruling 2026-03-15, cc:11ccf3c6-2de1-4195-b2c6-0f44d825e6b5:6b6da473-0f02-456b-ada0-36e9e7809dfe).

- **One description in Rust** (`sinex-schema`) generates the fresh DDL and every structural upgrade; nothing structural is written by hand.
- **Upgrades preserve data.** Sinex holds captured data that cannot be fetched again, so it keeps numbered, data-preserving upgrades rather than recreating the store. (ruling 2026-03-08, cc:3a32c9d8-4a89-4424-887c-7a3c63af5c4d:4ba7e862-da6f-4705-a291-e6700d4d3248).
- **Data transformations are named steps** inside an upgrade. Upgrades are numbered when they land, so concurrent work never races for a number.
- **Acknowledgment access paths.** The material's producer and its allowed source and family are read by material ID and acknowledgment number. Refusal status reads only the refused time range, and the latest malformed acknowledgment uses its producer and descending acknowledgment number. Successful unrelated acknowledgments do not enlarge those lookups; the indexes preserve unknown acknowledgment fields and all original outcomes.
- **Explicit upgrade.** `sinexd admin upgrade` runs with the whole daemon stopped, in one transaction, and rolls back on failure; a writer holding the database refuses it. The NixOS module runs it as the `sinex-schema-upgrade` unit, which nothing starts on its own. A dry run reports what a step would change and writes nothing. `sinex-schema apply` is the same operation for development databases.
- **Constraints on events are checked in the upgrade.** The event time CHECK is added and validated in one statement. TimescaleDB refuses a separate `VALIDATE CONSTRAINT` on a hypertable with columnstore enabled. The upgrade holds exclusive locks through validation of the rowstore and compressed chunks. Any outlying event time rolls back the upgrade and leaves its original value and schema version in place.
- **The transaction leaves event storage in place.** A widened event column is added beside the old one, whose declared default costs no write, and only rows holding another value are copied. Properties the declarations guarantee are tests, not passes over stored rows.
- **A build carries the steps from its landed version.** Steps every deployed database has passed are removed: the description then states that shape directly, and the build's landed version is the version they reached. A database older than the landed version, or newer than the build, is refused unchanged.

- **Serving checks the installed version, declaration identity and reader privileges.** The startup command (`sinexd admin schema`) delegates creation on an empty database to the installer. On an initialized database it reads the installed identity without taking the writer lock or issuing static DDL. A change to bundled declarations needs a numbered upgrade. Authenticated producers still register their own kinds through ingress.
- **Upgrades may pause capture.** Producers spool meanwhile; a deploy with zero lost capture time is not a requirement. (ruling 2026-10-11, cc:e3e37f29-2490-47ae-89ef-fd40b6242e9a:4e4fa8f3-a4b6-4258-8938-04c5b8513a40).
- **Declarations are single.** Kinds, CHECK lists, streams, consumers, derivations and sources are each declared once in Rust and exported for the NixOS module ([operations.md](operations.md#deployment)).

## Performance

The pipeline's throughput and live-latency targets are in [architecture.md](architecture.md#throughput-targets). The write path adds:

| Target | Measured as |
|---|---|
| live p99 at most 1 s while a bulk replay runs | submission to commit, paired bench runs |
| archiving one source's year on compressed chunks | writer-hold time and total time |
| segment log throughput | materials per second at a 1 s commit interval |
| day queries over three months on compressed chunks | latency of the day query, with archive, restore, replay and tombstone on the same chunks |

Figures are reported with bytes/s, bytes kept per event (every table's heap, TOAST and indexes, by table), WAL per event, syncs per group and stage utilisation. No test asserts elapsed time; measurement is the bench of [testing.md](testing.md). Batch and turn sizes are targets, never input ceilings.
