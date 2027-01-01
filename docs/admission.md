# Admission and storage

Admission is the one way an event enters Sinex. This page owns the admission function and its writer, failures and progress, the commit log and positions, what the store guarantees about events, liveness, raw bytes and read models, schema evolution, and the write path's performance targets. The durability order and crash states are in [architecture.md](architecture.md#durability-order); identity and the classification rules admission applies are in [events.md](events.md); the lifecycle operations it executes are in [lifecycle.md](lifecycle.md); the NATS ingress, the producer client and the confirmed stream are in [producers.md](producers.md).

## Admission and the writer

### Who calls it

**One admission function stores every event:** the daemon's own sources, derivations, replay, lifecycle operations, API requests, and the NATS ingress on behalf of every outside producer. Writes inside the daemon go straight to it, because routing them out to NATS and back would be a detour with nothing to gain; writes from outside arrive through the [ingress](producers.md). One function means one set of checks, one classification and one commit order for every caller.

### What one batch guarantees

A batch is admitted in one transaction. Its events, the materials they cite, its record failures, the source cursor and parser carry, the operation's progress and the producer's frame receipt commit together or not at all. A producer or caller is told success only after commit.

- **Every event cites what exists.** A source reading cites a registered live material at a record offset within the material's decoded length. A derived reading cites parents that are live. A keyed built-in reading cites an immutable input. An invalid citation refuses the whole batch, including its progress and any registrations, so no reading can point at bytes Sinex does not hold.
- **A planned read is checked at commit.** A caller that planned its batch against committed state supplies a precondition: a commit position and the scopes of readings its plan read (readings of a kind selected by the text or array at a payload path). If any reading in a scope was admitted, archived or restored after that position, the batch is refused as a conflict, nothing commits, and the caller plans again. The writer holds no lock across a caller's planning, so a slow planner never blocks capture. Library curation, changes to a named watch and outside [application writes](producers.md#application-writes) use this. When a check spans classes outside the caller's grants, the conflict omits the changed IDs.
- **A batch and its acknowledgment commit together.** A stage saves its accounting, a request step saves its answer, and a watch evaluation saves its deliveries and checkpoint in the same transaction as the readings. The writer also checks a plan that saves only an answer or checkpoint. A committed request retry gets its stored answer before any new plan is checked. If the retry already started its own source run, the writer finishes that run with no new events. The answer still names the original material and events. A watch saves the position it evaluated and checks the checkpoint revision and delivery inputs. An authored condition can clear between evaluation and delivery, so the notice describes the evaluated position and the next step checks later commits.
- **A content refusal costs only the refused records.** When a source's batch is refused for its content, the records refused on their own are recorded as failures and the rest are admitted with the cursor. A refusal that belongs to the batch as a whole records every record as failed. Either way the cursor moves past the batch, and the bytes stay for a [replay](lifecycle.md#replay). A failed check or acknowledgment rolls back the transaction and leaves the cursor in place.
- **Detector hits are not written here**: they are a [read model](#read-models).

**Outcomes** returned to the caller, per row or per batch: `admitted`, `repeats` (same content as the live reading), `replaced` (a newer reading archived the live one), `older`, `superseded` (by a newer reading of the same record in this batch), `superseded_input` (a derived output dropped because a parent was archived meanwhile), `failures`, `replay_archived`, `removed_at_source`, the dirty keys, the committed position, and the ID mapping a caller needs to cite what it sent.

Replay commits each independent record range together with its progress, or rolls it back for comparison. Producer frames commit whole. Each lifecycle operation commits one transaction per batch ([the operation is the unit](lifecycle.md#the-operation-is-the-unit)).

### One writer

- **One writer per database.** A second writer is refused while the first holds the database. Even if two writers ever ran, positions become visible in allocation order, so a reader never skips one.
- **Priorities**: live before derived before bulk, decided between transactions. Bulk work runs in transactions bounded by duration, so a live batch waits at most one such transaction. The live target is in [performance](#performance).
- **Budgets schedule; they never cap input.** Batch sizes, turn lengths and parse-ahead limits decide when work happens. A large record, payload or material is admitted whole.
- **Cost does not grow per row replaced.** A batch is staged and classified with a fixed number of set-based statements, and its memory is bounded by streaming, not by refusing large input.

## Failures and progress

- **A record a parser cannot read** becomes a record failure tied to its stored bytes (material, record offset, reason, parser version, run), written in the transaction that moves the cursor past it; the rest of the material continues. Retrying it is a [replay](lifecycle.md#replay) of those bytes.
- **Unstorable text is diagnosed, not truncated.** A payload string or object key containing NUL, which PostgreSQL text cannot hold, is a record failure `unstorable_character` naming the escaped JSON field pointer, never the value. Document text extraction drops NUL from interpreted text and titles; the material keeps its exact bytes.
- **Cursors commit with what they cover** and never move past data that was neither admitted nor recorded as failed.
- **A transient database or transport failure** is retryable with committed progress unchanged; it is never reported as a parse failure or as an empty success.
- **An all-suppressed or empty poll** still saves its legitimate progress. When the cursor or parser carry is unchanged, PostgreSQL reuses its out-of-line storage while the checkpoint advances.
- **An outside producer's content refusal** records a failure for each distinct record it can attribute, in the same transaction as the frame's refusal. A frame with no attributable record cannot advance the binding this way ([refusals](producers.md#refusals)).

## Commit log and positions

- **Commit positions** order every admitting or lifecycle transaction. Values may skip after a rollback. A reader relies on one rule: no smaller position becomes visible after a larger one. A short page therefore ends at the head the reader saw, and completion is cumulative.
- **Every change carries the position of the transaction that made it**: events, archive and restore changes, tombstones, material status changes and operations. A transaction that changed nothing durable leaves an empty position.
- **One commit-order feed** merges events and lifecycle changes by position, with a deterministic order inside each position, and marks a position complete only after all its changes. The [confirmed stream](producers.md#the-confirmed-stream) publishes this feed into a bounded delivery window. Older positions remain in the database; derivations and read models follow it inside the daemon.
- **A tombstone takes a new position** and keeps the event's original admission position in its skeleton. It never reuses an existing position.
- **Every position is committed in PostgreSQL with the work it covers**: a derivation's with its outputs, the publisher's and each read model's with their work, source cursors and carry with their events. No position lives in NATS, so losing the broker loses no progress.
- **A derivation version switch keeps reading order rising.** The switch restarts the derivation's position, and the outputs it admits next are ordered after every output it admitted before.
- **Wakeups only shorten waits.** Readers wake when a commit is published and also poll, so a lost wakeup delays and never stalls. Read models wake on every commit, so a search soon after a write finds it. Derivations, the publisher and signals wake at once after a pause and then at most once a second, so their own writes grow with time and not with the number of commits.

The order in which bytes, rows and positions become durable is the [durability order](architecture.md#durability-order).

## Storage

### PostgreSQL and TimescaleDB

PostgreSQL with TimescaleDB is the one transactional store, with data checksums on.

- **Events are compressed by day** and segmented by source and kind. Day queries over months of compressed data, and archive, restore, replay and tombstone on them, stay within the [targets](#performance).
- **Event time has a range.** `ts_orig` may be unknown, either infinity, or a finite time through `294247-01-01 23:59:59.999999 UTC`, the last instant TimescaleDB can skip chunks on. A later finite time is refused at insertion, including through restore SQL.
- **Compressed events are not rewritten.** Archive and restore change liveness, not event rows. Tombstoning is the one change that reaches compressed rows: it deletes them.
- **No foreign key points into the event table**; admission checks every reference.
- **Lineage is readable without event payloads.** A derived reading's ordered parent list, repeats included, is stored beside the events, so `trace`, `descendants` and the lifecycle cascade walk lineage in either direction without decompressing events.
- **Activity aggregates** bucket and select on `ts_orig` and group only by bounded dimensions.

### Liveness

The live index prefixes the full key digest with a four-byte hash for
each 128 positions of a terminal recording, each UTC minute of a
`pointer.moved` or `pointer.scrolled` session, or each 256 entries of a native
journal sequence identified by the cursor’s `s=` and `i=` fields. An unrecognised
cursor uses the plain digest. These fields are part of
the declared key, so retries use the original bucket even on a later day.
This keeps consecutive writes near one another. Bucket collisions cannot change identity. The single writer checks both this physical key
and the original digest key before insertion or restore. Updating a winner
leaves its key in place. Sealed readings retain their opaque keys. Events,
producer order counters and public references use the original keys throughout.

New immutable heads for these four stream kinds keep the comparison order
and refer to the event for its record hash. A repeat at the same or lower
order needs no event lookup. A later observation that could confirm the same
content, a removal or a changed replacement rule compares the exact stored
hash. Older heads, replacements and restored heads can still carry that hash.
The schema change leaves existing rows in place. A 99% heap fillfactor
avoids scattering narrower inserts across small gaps in old pages after a
checkpoint. The writer fetches the
hashes for a batch together and stores the hash on a confirmed head, so
later comparisons do not need to fetch it again.

Rollback normally uses the retained pre-upgrade cut and accounts for later
writes before switching back. Schema 95 updates only the definition hashes
of registered kinds under an exclusive registry lock. It verifies each old
hash before updating and keeps all versions. Events, original source
declarations and material evidence remain untouched. Older daemons refuse
the newer ledger. To retain later writes on an isolated copy with writers
stopped, use the original v95 checkout and run
`cargo run -p sinex-schema --features test-support --example restore_v94 -- "$ISOLATED_DATABASE_URL"`.
This checks the writer lock, both build identities and the stored bundled
definitions. It restores the full document hashes for every registered kind,
including later registrations, and the v94 ledger. If any check fails, keep
the copy at v95. Verify v94 startup and look up later records before switching
back. Use the matching v94 source configuration too.

For earlier releases, to keep those writes in the same store,
rehearse [the v94 to v93 reversal](../crates/sinex-schema/tests/fixtures/discovery-v93.sql)
first when starting at v94. It reads the coverage projection and restores
UUID receipt times for discovery-only rows, including later writes. To go
back another version, rehearse [the v93 to v92 reversal](../crates/sinex-schema/tests/fixtures/live-heads-v92.sql)
on an isolated copy with writers stopped. It scans the live key table under
an exclusive lock, reads event hashes in groups of 256 for affected heads,
rewrites those heads and validates the restored non-null column. It keeps
the live comparison order, including confirmations after the cut. Allow space
for the changed rows, indexes and WAL. Check the v92 schema and look up the
post-cut records before using that copy. The reversal never runs at startup.

**Liveness is recorded per record, for every kind,** because replay works on arbitrary records within a material, not only whole materials.

- **One live reading per record or key.** A keyed reading is live under its source, kind and key; a keyless reading under its material, offset, kind and output index. A second live reading of one record or key is a refused transaction, never a silent overwrite. A keyless slot belongs to one source.
- **New locations need no lookup.** A material registered in the same transaction has no earlier readings, so its records are compared only with each other. Keyed readings are always compared with the live set, since a key outlives its material.
- **A confirmation is not an event.** A reading that repeats the live one advances that reading's comparison order in the same transaction as the source's progress, and writes no event, archive change or commit position.
- **Assigned reading order never falls.** When Sinex assigns a reading order ([write identity](producers.md#write-identity)), it starts above every order retained for that subject: live, archived, confirmed or offered earlier in the same frame. Leaving the live set, archiving or tombstoning keeps that floor. Restore compares from the restored reading's own order and leaves the floor intact, so an explicit replay can admit an older order without lowering the next assignment.
- **Intervals that reach a window** are found without reading a kind's history: every live reading of an [interval kind](derivations.md#intervals-that-reach-a-window) that is open or reaches past its start is indexed by kind, narrowing value and reach, in the transaction that changes its liveness.
- **Keys keep the spans they read**, so a changed input marks only the keys whose recorded spans it touches ([recorded reads](derivations.md#recorded-reads)).
- What the states mean and how operations move readings between them is [lifecycle.md](lifecycle.md).

### Read models

Every read model is declared, rebuilt from events, and kept current through its own consumer position, following every lifecycle change (archive, restore, replay, tombstone). A rebuild of a search or embedding index starts a new generation, so a [query continuation](query.md#read-context-paging-and-budgets) from before the rebuild is refused even when the position matches.

- **Search.** Bundled kinds opt in to the running index: shell commands, screen text, documents, mail, chat, and journal messages and their system or user units. Other readings stay available through field queries. An outside kind's registered declaration opts into words or words and trigrams. Search policy for bundled kinds belongs to the read model, so it can change without changing a source or kind version. A result names an event once, however many parts of its text match. Class grants apply to every text read, and sealed readings are never indexed.
- **Search after restore.** Backups leave the index out. `sinexd admin restore-database` starts a new index generation and the search reader rebuilds from the events. A database restored any other way keeps a search position its rows do not cover, which is why `admin restore-database` is the supported restore path ([backup and restore](operations.md#backup-and-restore)).
- **A tombstone cannot come back through an index.** Index updates skip tombstoned events and serialize with tombstone deletion. If an index is busy, the tombstone request retries outside the writer and other writes proceed. A failed index write leaves the index's position unchanged for retry.
- **Coverage.** The commit-log reader also keeps the [coverage read model](sources.md#completeness), counting admitted readings per source and hour from the positions themselves, without reading payloads. A reader round serves every model: a model rebuilding from the beginning reads its own pages and never holds back a model at the head.
- **Detector hits.** A consumer with its own position records which detector versions matched each field, follows every lifecycle change, and catches up from the start of the affected kinds when a detector is added or edited. Their use is [privacy.md](privacy.md).
- **Typed views.** Per-kind typed views are generated from the kind registry over live readings.
- **The SQL reader is an access boundary:** a database role that cannot read raw payloads, keys or hits, and sees withheld fields only as [privacy.md](privacy.md) allows.

### Raw bytes

Raw bytes are in the segment log of [hashed-blobs](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/hashed-blobs/README.md), written by the one writer in the [durability order](architecture.md#durability-order). What a material is and how its bytes are read back is [materials.md](materials.md).

## Schema evolution

The schema is declared, never hand-altered.

- **One description in Rust** (`sinex-schema`) generates the fresh DDL and every structural upgrade; nothing structural is written by hand.
- **Upgrades preserve data.** Sinex holds captured data that cannot be fetched again, so it keeps numbered, data-preserving upgrades rather than recreating the store.
- **Data transformations are named steps** inside an upgrade. Upgrades are numbered when they land, so concurrent work never races for a number.
- **Explicit upgrade.** `sinexd admin upgrade` runs with the whole daemon stopped, in one transaction, and rolls back on failure; a writer holding the database refuses it. The NixOS module runs it as the `sinex-schema-upgrade` unit, which nothing starts on its own. A dry run reports what a step would change and writes nothing. `sinex-schema apply` is the same operation for development databases.
- **A failed check leaves the database as it was.** A step that finds stored data violating a new constraint, such as an event time out of range, rolls back the whole upgrade with the original values and schema version in place.
- **Upgrades avoid rewriting events.** A widened event column is added beside the old one and only rows holding another value are copied. Properties the declarations guarantee are tests, not passes over stored rows.
- **A build carries the steps from its landed version.** Steps every deployed database has passed are removed: the description then states that shape directly, and the build's landed version is the version they reached. A database older than the landed version, or newer than the build, is refused unchanged.
- **Serving checks the installed version, declaration identity and reader privileges.** `sinexd admin schema` creates an empty database through the installer and, on an initialized one, reads the installed identity without taking the writer lock or changing anything. A change to bundled declarations needs a numbered upgrade, even one without statements; a test records the identity of the current version, so a change without its step fails there. Authenticated producers still register their own kinds through ingress.
- **Upgrades may pause capture.** Producers spool meanwhile; a deploy with zero lost capture time is not a requirement.
- **Declarations are single.** Kinds, CHECK lists, streams, consumers, derivations and sources are each declared once in Rust and exported for the NixOS module ([operations.md](operations.md#deployment)).

## Performance

The pipeline's throughput and live-latency targets are in [architecture.md](architecture.md#throughput-targets). The write path adds:

| Target | Measured as |
|---|---|
| live p99 at most 1 s while a bulk replay runs | submission to commit, paired bench runs |
| archiving one source's year on compressed chunks | writer-hold time and total time |
| segment log throughput | materials per second at a 1 s commit interval |
| day queries over three months on compressed chunks | latency of the day query, with archive, restore, replay and tombstone on the same chunks |

Figures are reported with bytes/s, bytes kept per event (every table's heap, TOAST and indexes, by table), WAL per event, syncs per group and stage utilisation. No test asserts elapsed time; measurement is the bench of [testing.md](testing.md).

With `sinexd --report-timings`, each `admission_batch` identifies live
capture on the writer's live queue (source batches and non-refused source
frames without a planned replacement). For that population the bench reports
`live_capture.submission_to_commit_p99_ms` and the batch count. Each sample
adds that batch's queue wait, including queue reservation, to its service
through commit. The nearest-rank p99 combines all batch sizes, counting
each submission once. A missing duration makes the percentile unknown.
For a live claim, restrict the samples to the actual concurrent import
interval and identify the installed revision and workload.
