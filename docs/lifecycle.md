# The lifecycle

Nothing in Sinex is deleted by default. Readings and materials are **live**, **archived** (the trash, reversible) or **tombstoned** (irreversible, from the archive only), and whole provenance chains move between those states together. This page owns the states, archive and restore, replay and its undo, the whole-chain rule, material status, tombstoning, archive reasons, as-of reads, and operations with their actors. Records and readings are defined in [events](events.md); the lifecycle verbs and their chains are in [the CLI](interfaces.md#cli); lifecycle requests on the wire are in [producers](producers.md#lifecycle-requests); the as-of query syntax is in [query](query.md); how derivations recompute after a move is in [derivations](derivations.md#derivations-and-the-lifecycle).

## States

| State | Payload | Seen by default queries | Leaves to |
|---|---|---|---|
| live | full | yes | archived |
| archived (the trash) | full; any number of archived readings per record | through archive and as-of reads | live (restore), tombstoned |
| tombstoned | none; a skeleton | no | never |

Tombstoning is to the archive what archiving is to the live set: a second stage, reachable only from the first.

**There is no automatic retention.** Nothing moves between states by age or by a schedule; material is kept until the operator or an agent archives it.

**Archiving moves no data.** Archived readings stay where they were stored and the move records only a state change, so archiving years of data costs what its state changes cost, and restoring it costs the same.

In primary mode, Polylogue's materials and the `polylogue.*` readings made from them are Sinex materials and readings like any other and follow this lifecycle; Polylogue on its own has [no deletion](https://github.com/Sinity/polylogue/blob/master/docs/architecture.md#deletion).

## Scope of a move

A lifecycle step takes a selection, and the selection resolves once: the operation stores the exact identities it selected, in order, at the accepted position.

- **Event rows** mean those readings and their chains; **material rows** mean the materials themselves as well as every reading read from them; **run rows** mean the readings the run produced; **source rows** mean the selected sources' readings. **Operation rows** are reversed with `undo`.
- **The accepted identities hold across retries.** A retry of the same request moves the same readings even if a key now resolves to another reading, and returns the committed receipts.
- **Archive and restore set a state.** An explicitly named reading or material already in that state counts as zero moves. Missing and tombstoned subjects still cause refusal. Undo names the operation it reverses. To undo an undo, name that second operation.
- **Grants are current.** The caller's grants apply to the selection, to each batch's effects and to the receipts disclosed on retry.
- **Display paging never narrows a move**, and a write over several rows needs `--all` ([chains](interfaces.md#chains)).
- **A preview writes nothing**: no events, request records, run records or retained derivation trials.

## Archive

Archive (live → archived) is how anything is deleted, and there is no other way to delete. Archiving is reversible, like an operating system's trash.

- **Scope**: a reference, a query (for example `events where source:terminal until:2026-09-01`), a material, a run or a source.
- **It moves the scope's live readings and their whole live chains** ([whole chains](#whole-chains-move-together)).
- **The answer reports the cascade it moved**: readings by kind and reason, materials whose status changed, keyed aggregates dirtied. `--dry-run` reports the same cascade and writes nothing.
- **It refuses if any part cannot move**, naming each reason. The checks run on every batch ([the operation is the unit](#the-operation-is-the-unit)): a refusal before the first batch commits changes nothing; a refusal after it ends the operation `stopped_early`, naming what moved.

### Archive is not hiding

An archived reading is in the trash and nothing more. A later replay of its material simply reads the record again, and a re-stage of identical bytes is admitted against the live set only. Nothing remembers archived records to keep them out of replay or re-import.

## Restore

Restore (archived → live) is the inverse of archive: it moves back the chains that left together.

- **Scope**: an archive operation (undoing it), or a reference, query or material over archived readings. The chain restored with a reading is the set of readings that left the live set in the same operation as that reading, across all of that operation's batches.
- **Refused while a different reading of the same record is live.** Archive that reading first; then the restore succeeds. A batch also refuses two readings that would occupy the same live slot; for keyless readings, material, offset, kind and output index identify the slot even when the sources differ.
- **Also refused** for a tombstoned member, and for a member whose parent would not be live after the move. Refusal is per batch, as for archive. Restoring a whole operation is the exception for parents that left in that operation: a reading whose other parent is still archived by it outside the current batch waits, with its descendants, for the batch that restores that parent, so the outcome does not depend on how roots fall into batches.
- **Daemon aggregates are recomputed.** Derived readings that are keyed aggregates (a day's figures, an episode) and request-made derived events (keyed `query:<hash>`) get their keys marked dirty, and the derivation produces new readings from what is live after the restore. Re-deriving from what is live is a new derivation, and the old aggregate reading stays archived.
- **Outside results follow their producer’s selection.** Restore brings back the original result with its parents if its authenticated producer still selects it. An empty replacement or a newer selection while it was archived keeps the withdrawn result and its descendants archived. A historical membership with unknown selection cannot authorize restore. The daemon never queues an outside key for recomputation.

## Replay

Replay reads stored bytes again. It is a rescan of materials, not a procedure over events, and it is generic: it never runs a per-kind procedure.

- **Scope is any set of records**: single events (their records), derived subtrees, whole materials, a binding, kinds, a time range, or a query's result. Replaying a derived event re-runs its derivation over its live parents, so synthesis events replay as subtrees.
- **The records' stored bytes are read again** through the real pipeline with the current parser, or with `--parser`, which also assigns a parser to material staged without one. Replay reconstructs parser carry by reading the preceding parts in order.
- **Each new reading gets a new ID and becomes live; the reading it replaces is archived with its whole derived chain, reason `replay`.** That archival is what replay is: there are never two live readings of one record, and replay has no notion of skipping. Provenance never points to replaced readings. Replaying n times leaves n archived readings and one live one.
- **No bit-for-bit promise.** A replay reads with today's parser and today's live parents, so its readings may differ from the ones it replaces.
- **A replay's new readings carry the replay operation as their run**, so its undo finds what it admitted.

### Outcomes per record

| Outcome of the new read | Effect |
|---|---|
| a reading | becomes live; the old reading and its chain are archived (`replay`) |
| a parse failure | a record failure is recorded and the **old reading stays live** |
| the parser deliberately yields no event of a kind that had a live reading | that reading is archived, counted as removed by replay |
| a material that had live readings now yields no events at all | treated as a failure for that material: the old readings stay live and `materials_without_events` lists those materials |

### Material grants and reports

Local replay checks each selected output against the first accepted producer
receipt for its material. It uses the same kind prefix matching as ingress.
A later credential change cannot widen this receipt. On any excluded kind,
replay reports counts before replacing a single reading in any sequence.
It parses each sequence once, retaining the prepared ranges of receipted
materials together in one temporary file until the check succeeds.

Use `sinexctl replay --material ID --kind command.reported` to replace only
commands. The operator can instead use `sinexctl replay --material ID
--allow-kind editor.reported` to include a newly supported kind in this run.
Repeat the option for each exact declared kind. The operation retains the
actor and exceptions. Only the operator can resume such a run. Local sources,
staged files and older materials without recorded prefixes keep ordinary
replay semantics, including current admission policy.

Replay reads the saved bindings of the accepted parts once. The grant check
and the parser use those same inputs. Their digest covers the source, paths,
part and settings, including the host and configured class. If those inputs
change after an interruption, the operation refuses to continue at its saved
offset. Restore the accepted settings to continue, or start a new replay with
the intended settings. Unrelated bindings do not affect the operation.
Only the digest enters the operation in place of these settings. Parser
refusals identify the material without quoting settings or decoder input.
The writer still applies current privacy rules at each admission.

The `changes` array shows the first ten examples per category unless
`--every-change` is set. Each example names its `change`, `kind`, `before`
and `after`. Stored sides are event references and a missing side is null.
In a dry run the proposed reading disappears on rollback, so its side is the
payload visible to this caller through the ordinary read view. Raw keys and
old payloads stay out of the report.

### Transactions and resuming

- **Parsing never holds the writer.** Parsing and producer transport finish before replay takes the writer, so a slow parser delays only its own replay. A failed or cancelled preparation changes no readings.
- **Replay cannot undo a concurrent move.** Only materials that yielded events enter the replacement scope, failed record locations are excluded, and the selected materials' current lifecycle is checked before replacement, so a concurrent archive or tombstone stands. Sealed readings stay sealed while being prepared, and the unlock is checked again before admission commits.
- **Each transaction moves complete records with their chains.** The writer archives the old readings and replaces failure rows in just that range. Repeated offers of one key, a key moved by a changed parser, and a row and its withdrawal stay in one transaction. Preparation considers both plain and privacy-transformed keys. Sealed readings already have their final keys. A withdrawal checks all locations that offered the row, since confirming a reading leaves it at its original location. Each transaction returns the writer to live input. The next one uses the previous hold time to size its work against the bulk budget. An indivisible record or group can exceed it. The daemon reports the source bytes and writer hold time of such turns. An outside producer's replay frame and its receipt remain atomic.
- **After every commit each record has exactly one live reading.**
- **A stopped replay resumes** at the next material and byte offset, recorded in the operation with each committed range. The final transaction replaces that checkpoint with the sequence receipt. Preparation reconstructs parser carry from the accepted parts and skips admission of the committed prefix. A continuation ignores newly appended parts and checks the original roots, parser inputs and final byte limits before writing. If required context has disappeared or changed, it refuses to restart from a different root. A continuation verifies the expected boundary in the writer, so concurrent attempts cannot replace the same range twice. A replay that read sealed materials resumes only with a current operator unlock and `--sealed`.
- **Part sequences.** Parts normally form one line per input; where a part has two successors, each branch is read as its own sequence, and a selected part that no sequence reaches is refused. Each sequence's comparison covers only the readings that sequence archived, so earlier sequences' records are not reported as removed.
- **`--dry-run`** runs the same path with the same validation and failures, reports unchanged, changed, added and removed readings with examples, and writes nothing: no events, positions, bytes or stream messages.

**Replay is the normal path for reading data again.** A failed record's retry is a replay of exactly its bytes; there is no separate store of failed messages.

## Undo

- **Undo a replay**: archive the replay's chain (the readings it admitted, with their descendants), then restore the previous one (the readings it archived), as one operation, `undo <operation>`. It can be repeated forever, in either direction. It is refused, naming the records, if a later operation has made other readings of those records live; archiving those first makes it possible. A replay whose stored scope does not name its materials cannot be undone and changes nothing.
- **Undo an archive or a restore**: the inverse move, with the [restore refusals](#restore).
- **Undo an import**: archive the material, which archives everything read from it.
- **Undo authored writes**: a request's authored writes, or a session's (`writes where by:SESSION`), are reversed by undo, which refuses a stale revision rather than overwriting a later author ([agent writes](interfaces.md#agent-writes-are-visible-and-undoable)).

`continue` resumes an unfinished operation from its committed progress; `resume` reopens work and is not a lifecycle step. Undo, archive, restore and replay are everyday features; tombstoning is the rare one.

## Whole chains move together

**State order.** With live < archived < tombstoned, every event's state is at least each of its parents' states. So a live event's parents are all live, and a tombstoned event's descendants are all tombstoned. An archived output of a still-live parent, as a derivation version change produces, is allowed.

- **The cascade is mandatory, never a flag**, whatever the reason for archiving: an operator's or agent's archive, replay, a newer reading, a version change.
- **Every transition walks the chain** from the root through the stored parent IDs to the last derived event, including keyed aggregates. Each batch moves the complete chains it takes in one transaction.
- **Archiving one input of an aggregate archives the aggregate.** Re-deriving from what remains live is a new derivation: keyed outputs whose inputs are otherwise unchanged are re-admitted as new readings over live parents, never kept over archived ones.
- **Outputs of an input archived meanwhile.** When the writer admits derived events, it checks in the same transaction that every parent is live and none is tombstoned. An output with an archived parent is dropped and counted as `superseded_input` (not an error), since the cascade covers it. An output naming a tombstoned parent is refused as a code defect.
- **Cost follows what moves.** State is recorded at the granularity the operation names: a material's status, then per-event state only below it. A transition costs in proportion to the materials and derived events it touches, never to all events. Archiving one source's year of compressed data is the case the writer-hold target is measured on ([targets](architecture.md#throughput-targets)).

### The operation is the unit

An archive, restore or tombstone that spans many batches is one operation. Its saved position is its progress, not a workflow state.

- **Each batch takes the next roots** of the scope in event ID order after the saved position, among readings committed by the operation's start, with their whole chains, and commits at exactly one new commit position; a scope that fits one batch, such as a single event, advances the commit log by one. Batch size follows how long the previous batch held the writer, so live admission is served between batches.
- **The population is fixed at the start.** A source scope selects its readings at the operation's start position, including readings archived then, so a restore before a reading's batch is still observed. The writer checks each batch's current state before moving it, and restarting an automatic removal continues the same operation.
- A material-only batch that times out retries with fewer roots. When one root times out after a committed prefix, the writer rolls back the batch and records the stop before another batch can advance that operation. Resuming clears the earlier end position with the first new progress.
- **Refusal checks run on every batch**, at that batch's commit. A refusal before the first batch commits changes nothing. A refusal after it ends the operation `stopped_early`, never reported as ok: the answer names what moved and what refused. Once the cause is cleared, the operation resumes from its saved position, or it is undone by its inverse.
- **An undo is two phases in one operation**: the archive of what the target made live, then the restore of what it archived.
- **"The chains that left together"** means the chains the same operation moved, across all its batches.
- **Aggregates wait for the end.** Keys dirtied by an operation in progress recompute after its last batch (or its `stopped_early` end), never between batches, so no aggregate reading is admitted between batches only to be archived by the next. A key dirtied again outside the operation is computed from what is live then, and again when the operation ends. An abandoned operation releases its keys and stays resumable; a derivation version switch holds its keys until the switch ends.
- **The operation outlives its caller.** An interrupted request returns `stopped_early` with its failure and the committed cascade, and a retry of the request returns that same result.

## Material status

A material is `live`, `archived` or `tombstoned`, and its status cascades to every event read from it.

- **A material moves after its readings.** An archive refuses if a reading of the material is still live after its last batch; a tombstone refuses if any reading would keep more than its skeleton. A replay or restore accepted after the operation began can cause this. The operation keeps its accepted population and committed batches; clear the blocking reading, or accept a fresh selection that includes it.
- **An archived material accepts no new readings.** Restore it before replaying it or sending a new producer reading. A new stage of identical bytes is a new, live material.
- **Tombstoning an archived material** releases its claim on the bytes. A surviving material or event keeps the logical blob present. Preview and apply count each released digest once, even when both a selected event and its material held it. The writer locks the names marked for deletion and checks those claims again before detaching chunks.
- **Physical removal can finish later.** Another blob can use the same extent as a chunk, even during preparation. A library copy release reports `bytes_removed` only once the logical name is removed and the direct extent is gone. Retrying the release returns the original operation and checks storage again.
- **A tombstoned material is never replayed.** A punch that was marked but not yet done is completed at the writer's next group, or when the segment opens after a crash, and never while an open backup hold covers the extent ([backup and restore](operations.md#backup-and-restore)).

## Tombstone

Tombstone (archived → tombstoned) is irreversible and allowed only on archived chains. A live member refuses a plain tombstone request; the [material-only scope](#material-only-readings) archives its live members before tombstoning them.

**Only the operator tombstones.** The operator credential confirms the cascade preview, interactively by its count or with `--yes` in an operator script. Other callers receive the preview and a line to hand over ([callers](interfaces.md#callers)).

- **It drops payloads and keeps a skeleton forever**: event ID, source, type, `ts_orig` with its quality, tombstone time, reason, operation, and the record's place (material, record offset, output index; for a derived event, its key hash, never the key's fields). Its parent references survive, as distinct IDs in UUID order. Both `trace` and `descendants` cross a tombstone and show its skeleton. Tombstoning includes every descendant, so no live event cites a tombstoned parent.
- **All or nothing per batch.** Every selected reading must be archived and become exactly one skeleton, or the whole batch rolls back with its progress.
- **A tombstone destroys one interpretation; it does not stop new ones.** Replay of a live material and a re-stage of identical bytes produce new readings with new IDs, admitted normally. Nothing in admission consults tombstones to refuse a record.
- **Tombstoned lineage stays dead in the provenance sense**: nothing new takes a tombstoned event as a parent, and a tombstoned chain is never restored.
- **To be rid of the data itself**, the operator tombstones the material ([material status](#material-status)). When the material is kept because it holds unrelated records, the tombstoned record stays recoverable by replay, and the answer and the material's status say so.
- **Every place that held the payload is cleared**, in the same transaction or by its consumer at its position: the search read model, detector hits, annotations and embeddings of the readings, and every outside consumer, which the confirmed stream's tombstone notice tells to drop what it kept. The stream itself holds only references, which keep no more than the skeleton, so nothing on it is erased ([the confirmed stream](producers.md#the-confirmed-stream)). Backups made before the tombstone are outside Sinex's reach, and the answer says how many backup sets predate it.
- **Older tombstones may lack metadata.** Tombstones written before positions and class were recorded keep them unknown; every later tombstone has complete metadata, so no new erasure can join that historical gap.

Tombstoning is the only irreversible deletion Sinex has.

### Material-only readings

When a source narrows what it reads into events, the operator can remove the superseded readings with the parser's declared material-only rule. The preview counts matching stored readings, including archived ones, and an optional half-open interval of original event time restricts both the preview and the write. The operation records the source and parser version, so a continuation cannot switch rules midway; a reading without a classifiable payload stays.

Each batch archives the live members of the selected chains and tombstones the entire chains at one commit position, with live admission between batches. A slow batch is retried with fewer roots, and a batch blocked by an index update retries without advancing. The result reports both transitions, leaves the materials readable and keeps the usual skeletons and provenance edges, so earlier citations still resolve. PostgreSQL may keep freed space for reuse, so file sizes need not fall.

## Archive reasons

| Reason | Set by |
|---|---|
| `archive` | an operator's or agent's archive |
| `replay` | a replay replacing the reading |
| `newer_reading` | a later changed reading of the same key ([what admission does with a key](events.md#what-admission-does-with-a-key)) |
| `version_change` | a `recompute` derivation switching version ([derivation versions](events.md#derivation-versions)) |
| `recomputed` | a keyed derivation replacing its outputs |

Cascade members carry the reason and operation of the move that took them.

Every admitted reading is kept when it is archived; near-identical archived readings are not coalesced. Provisional values of an open window are not admitted readings and leave no history ([derivations](derivations.md)). Withdrawing a derived claim is an authored event ([library](library.md)), not a lifecycle state.

## As-of reads

At commit position S an event is seen when it was admitted at or before S and its last archive change at or before S, if any, left it live. A tombstoned reading appears in an as-of read as its skeleton. Every archive and restore is recorded with its position, time, reason and operation, so the state at any position is a read of recorded history. The syntax is in [query](query.md).

## Operations and actors

Every user act that changes state is an **operation**: stage, archive, restore, replay, undo, tombstone, parser assignment, derivation switch, privacy detector or rule change, `same` and `distinct` decisions, backup hold and release. Manifests, runs and operations are three distinct records ([runs](events.md#producer-versions-runs-and-manifests)); an operation that ingests data also has a run.

| Field | Meaning |
|---|---|
| kind | which act |
| actor | who did it, computed by the daemon |
| scope | as given |
| counts | the resolved counts |
| start and end commit positions | where it began and ended in the commit log |
| result | ok or `stopped_early` |
| progress | for a multi-batch operation: phase, last root moved, batches committed |

- **Operations have no workflow states**: no preview, approval, expiry or cancel lifecycle. A multi-batch operation's saved position is progress, not a state; it ends ok or `stopped_early`, and a stopped one resumes from its position. A `--dry-run` is a read and writes nothing; a refusal before the first batch records nothing.
- **The actor is computed by the daemon** from the authenticated caller: the operator, an agent session with its harness and session ID, an outside producer's credential, or `sinexd` itself. No command supplies it. Writes through the API keep their actor. How callers are authenticated is in [callers](interfaces.md#callers).
- **Agent authorship alone is not a refusal.** The configured credential grants and reserved irreversible acts apply as [callers](interfaces.md#callers) specifies; every act retains its computed actor.
- **A stage reports its own end.** A stage keeps reading after its start answer; a failure writing progress, or writing a successful end, ends it `stopped_early` with the error readable from the operation.
