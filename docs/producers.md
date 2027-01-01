# Producers and outside consumers

This page is the public contract for any program outside the Sinex daemon that writes to Sinex or reads its committed changes, in any language: the NATS ingress, the producer client, how refusals are handled without stalling capture, the confirmed stream, outside consumers and handlers with their credentials, kind registration, and lifecycle and replay requests on the wire. The one admission function behind the ingress, the commit log and storage are in [admission](admission.md); the meaning of archive, restore, replay, undo and tombstone is in [the lifecycle](lifecycle.md); which fields a reader may see is in [privacy](privacy.md); spools and capture survival for Sinex's own capture programs are in [sources](sources.md). Polylogue describes its planned integration in [primary mode](https://github.com/Sinity/polylogue/blob/master/docs/primary-mode.md).

## The ingress

**One admission owner serves in-daemon writes and producer frames.** Native sources, core derivations and [typed client requests](interfaces.md) submit through the daemon. Outside producers use NATS to deliver their own materials and readings and receive durable admission receipts. The daemon publishes committed changes in order on [the confirmed stream](#the-confirmed-stream). NATS provides the producer queue and the outside change feed; PostgreSQL records Sinex's committed progress, and outside consumers record the progress they have applied.

**The API socket means the ingress is ready.** The daemon opens its API socket only after every producer request subscription is in place, so a client may send its first producer request as soon as the socket appears, including after a restart.

### Requests

A producer sends a typed client request to `<root>.request.<producer>`. Its
credentials restrict it to its own subject and reply inbox. The daemon takes
the producer identity from that subject. An operation must explicitly admit
producer callers, and the producer must have the grants the operation needs.
Neither request arguments nor an operation's availability to a socket reader
confer those grants.

The `public_context` request takes no arguments and requires the producer's
`public_context` grant. Like `/v1/public-context`, it reads the logical day,
quiet hours and remaining interrupt budget at one committed policy revision.
An authorized reader can distinguish a pending revision from unavailable
settings. A caller without the grant receives a refusal before the read.

The `event_page` operation reads a list of IDs in order at one snapshot.
Each answer is a visible event, an erasure or a refusal. The `execution`
operation joins shell observations by exact execution ID. It requires
guarded access to both command and terminal observations.

A built-in capture producer also sends a one-way health snapshot on
`<root>.connect.<producer>` without a reply inbox. Its `unavailable` list
contains the declared format, stream and missing capabilities. An empty
list clears that producer’s earlier reports. This snapshot records no
events and acknowledges no bytes. Status identifies the producer, while
local discovery uses only the credential bound to this host. See
[capture health](sources.md) for the refresh and expiry rules.

### Frames

A producer sends typed frames on its own ingress subject and receives typed replies.

| Frame | Carries | Sinex does |
|---|---|---|
| `hello` and kind registration | protocol version, producer identity, the producer's kind declarations and versions (each with its [recall class](recall.md#recall-classes)); a clock sample `{wall, monotonic}` | refuses mismatches here; validates the kinds against the registry ([kind registration](#kind-registration)); replies with its receive and send times, which give the [clock offset](hosts.md#time-across-hosts) |
| material | material bytes and their description (input, observation, digest), in as many frames as the material needs | checks the bytes against their digest, stores them and records the material; acknowledges |
| events | readings located at records of acknowledged materials, with producer version and keys | admits them through the one admission function; replies with each event's outcome |
| progress | the producer's position in its own inputs; a capture report per input (`captured_through`, held records and bytes, free spool space, capture state) and the same clock timestamps as `hello` | records it with the work it covers; the capture report feeds [contact and held coverage](hosts.md#contact-held-data-and-coverage) |
| gap | a `capture.gap` interval the producer knows it missed | admits it as a gap of that input |
| `have` | a list of frame identities | replies which of them are recorded, with their outcomes |
| producer replay | a replay scope and the new readings for it | see [producer replay](#producer-replay) |
| lifecycle request | archive, restore, undo or tombstone over a scope | see [lifecycle requests](#lifecycle-requests) |

**Material before events.** A producer sends a material's bytes and waits for their acknowledgment before it sends events that cite them. Admission therefore never waits for material, and a refused events frame never loses bytes (see [refusals](#refusals)). How a material is described (inputs, observations, revisions, record offsets) is in [materials](materials.md); how a reading is identified (record coordinates, source record keys, reading order, record hash) is in [events](events.md#identity).

**Materials are named by content, not by place.** A material is identified by its ID, decoded digest and decoded length; receipts, inventory and replay plans never carry a storage location, and a server request never names a path the client chose. Material bytes travel in the shared framed encoding, and Sinex checks the decoded identity before storing them. A material may instead be listed as its content-defined chunks (`chunks`, each a name and length), with only the chunks Sinex does not hold sent; Sinex verifies the whole decoded material before acknowledging its ID ([materials](materials.md#bytes-before-rows)). A producer on the same host passes its frozen encoded files locally; only a configured remote upload root transfers chunk messages.

Upload chunks and reply data frames carry the original bytes as the NATS payload.
One `Sinex-Chunk` header holds the JSON frame fields, including the offset.
The broker limit includes all headers, including the producer's message ID.
Control messages use JSON payloads. An upload acknowledgement identifies both
the chunk metadata and its bytes. A reply is complete only after its final
length and digest agree with the received bytes.

**Local refusals are typed.** The producer client distinguishes a refused frame file (an invalid name, bytes that do not match, a group or mode outside configuration) from a transient filesystem error, which keeps its original I/O kind and OS code, so a producer can decide between fixing and retrying without reading error text.

**Material byte pages.** An authenticated `FetchMaterial` names the material, an inclusive decoded-byte `offset`, an optional exclusive `end` and a positive `byte_budget`. The reply carries the material metadata, page offset, decoded bytes and `next_offset` when the range continues. An omitted end means the material's length; an empty range returns an empty final page. Each page checks current family, kind, class, privacy and sealed-byte access, so continuing at a returned offset needs permission for the next page. Page budgets bound each transfer, never the material's size. The scope checked is the one recorded with the material's original receipt, which must match the authenticated producer, family, source name and version.

**Event outcomes** are the admission function's: admitted, repeated, superseded, older, removed, failed, superseded-in-batch, and dropped as `superseded_input`, with the committed position and the event IDs Sinex assigned. A producer is told success only after commit.

**Acknowledgments are typed.** Each names the frame, the order Sinex recorded it in and the hash of the frame body recorded under that name, and carries exactly one result: `admitted` (the registered material ID, the admitted event IDs, the counts above and the last commit position), `kinds_registered` (each declaration with its definition hash), `replayed` (the replay's operation, its admitted event IDs and last position) or `refused` (the refusal kind and reason). A conflict refusal carries the hash of the body already recorded, never the offered one. The connect reply (`welcome` or `refused`), the consumer reply (`provisioned`, `snapshot_required`, `gap` or `refused`), the snapshot reply (`page`, `restart` or `unavailable`) and the fetch replies (`event`, `erased` or `refused`; `material` or `refused`) are typed the same way, so a reply that is two things at once cannot be written or read.

### Write identity

- **Each frame has one saved identity and immutable contents.** A producer prepares a write, saves it, and only then sends it. A retry reuses the identity and the contents; a later write gets a new identity even when its contents are equal.
- **A redelivered or resent frame gets its recorded outcome** and is never admitted twice. Sinex records each frame's outcome in the transaction that admits it, so the answer to a resend after any crash or outage is the original answer.
- **One body across transports.** The receipt keeps the digest and decoded byte length of the original JSON frame. Sending that JSON directly or by reference to the same bytes gives the same answer. A retry that changes the digest or declares another length conflicts with the recorded body, even after the upload directory is gone. Older receipts without a length can only establish the digest.
- **Material digests deduplicate bytes**: the same bytes sent twice are stored once; whether they make one material or two follows [materials](materials.md).
- **Reading order** belongs to one source, kind and declared record key or keyless output. An explicit integer keeps its value. With `reading_order: null`, Sinex assigns zero for a new subject or one above its greatest retained order, including archived readings, live confirmations and earlier offers in this frame. For example, after 40, an explicit 3 followed by an assignment yields 41. A later explicit 60 followed by another assignment yields 61. Retrying an acknowledged frame returns its saved result without advancing the order. The same rules apply to producer replay. See [admission](admission.md#liveness).

### Producer identity and credentials

Each producer identity has its own credential and its own frame namespace. A product running on several hosts is several producer identities (one per host) under one kind family; convergence through stable source record keys holds whichever host sends a reading. An identity is the pair (component, host), its credential is an NATS nkey whose private half never leaves the host and whose public half is in configuration, and a frame's host is its credential's host; a host named inside a payload is a claim ([hosts](hosts.md#producer-identity-credentials-and-sending)). A producer credential may publish to its own ingress subject and read its own acknowledgment subject and inboxes; it cannot read another producer's subjects.

### The ingress stream

- **A work queue with no age limit and no delivery cap.** A frame stays until it is answered, through an outage of any length.
- **A transient failure** (database unavailable, writer busy) is answered with a delayed negative acknowledgment, and the frame is delivered again. It is never reported as a refusal or as an empty success.
- **A full stream discards nothing.** It refuses new frames, so producers pause or keep spooling locally until there is room; no queue drops its oldest messages.
- **Protocol version and configuration mismatches are refused at connect**, with a typed reply naming both sides' versions. Every reply is typed, and the protocol version is explicit in the connection. Frames spooled under an earlier protocol are drained by the clients that wrote them before the daemon and the capture packages switch together.

### Producer replay

The first accepted receipt from this producer fixes the permitted kind
prefixes for a material when recorded. A replacement must also pass current
producer authorization. Producers cannot supply operator exceptions.
[Local replay](lifecycle.md#material-grants-and-reports) checks recorded
prefixes too. Receipts do not store class grants. Each new reading goes
through current admission policy.

A producer that re-parsed its own materials (a parser upgrade, a corrected kind) declares the replay scope and sends the new readings. Sinex archives the old readings of that scope and admits the new ones under the [replay](lifecycle.md#replay) rules, in the same transactions, and the replay can be undone like any other. A parse that fails or yields nothing leaves the old readings live.

- **Whole part groups.** A replay scope selects whole part groups registered by that producer: naming any part selects its root and every registered part in the group, returned predecessor before successor. Pages are ordered by root ID and resume after the last root examined, refused groups included.
- **Refusals are per target.** A request naming one material is refused if its group cannot be replayed. Listings and requests naming several materials report refusals by target beside the available groups, so an unregistered ID, an unowned predecessor, a retired material or missing bytes cannot make another group unavailable.
- **The replacement is checked again.** It submits the complete group in the returned order, with IDs, decoded digests and lengths, and the live-reading hash Sinex returned; the writer checks these before replacing readings. Replay may use another allowed version of the source and must cover even parts that yield no readings. The material bytes stay intact, and resending an acknowledged frame returns its recorded outcome.

Daemon status names the producer and the receipt number of its latest
malformed frame. The producer's acknowledgment carries the detailed reason.
A decoder may quote the input, so status omits that text and the frame name.
For a failed source read, general status shows the binding, the failure
category and when it started. Detailed coverage readings retain their class.

## The producer client

The producer client is the Rust implementation of this contract, in the `sinex-transport` crate. Sinex's own capture programs use it; a producer in another language implements the same behaviour against the frames above.

- **Save before send.** Bytes and frames are written to the producer's local spool before they are sent, so nothing is lost when NATS or Sinex is down. Capture starts before any connection exists and continues while either is unavailable (capture survival for Sinex's own programs is in [sources](sources.md)).
- **Material receipts preserve the verified source.** A producer authorized by prefix can publish a built-in material without supplying a separate declaration. Admission records the fingerprint of the installed declaration it checked. Old receipts remain unchanged. Current grants still govern any continuation.
- **Size and send the same bytes.** The capture sender encodes an ordinary frame once for the broker limit, delivery and acknowledgment check. If it exceeds the budget, the stored JSON supplies the content identity while the envelope supplies the transmitted identity for malformed replies. A raw chunk still binds its descriptor and range as well as its bytes. An empty poll can advance the cursor without serializing events, resetting parser carry or replacing an unchanged position.
- **A capture retry keeps the original frame.** The capture program prepares a message from the frame in its pending batch. When the message exceeds the broker budget, the `LargeFrame` reference and the original frame use the same frame directory. After a restart the producer can recover verified material bytes there even if the spool segment disappeared or the message budget changed.
- **Retry forever.** Publishing retries with interruptible backoff. There is no attempt count and no age limit.
- **Resend on reconnect.** Unacknowledged frames are sent again, under their original identities; Sinex answers repeats from its record. A producer may send `have` to learn which frames are already recorded.
- **Remove only what is acknowledged.** Spooled bytes and frames are removed only once acknowledged and behind the producer's committed position.
- **Positions follow commits.** A producer's position in its own inputs is saved only for rows Sinex has committed; an empty fetch is not "caught up". An idle poll rewrites nothing.
- **State formats change by upgrade, not by guessing.** An upgrade drains or converts a producer's saved positions and journals before changing their format; a journal the new client cannot read is never treated as an empty position.
- **Fetch by ID.** The client fetches material bytes and ranges, and events in pages by ID (`FetchEvents`), each under the caller's grants ([privacy](privacy.md#output-parity)). A page answers each ID in request order: the complete event, its tombstone skeleton, or a typed refusal (`denied`, `missing`, `locked`, `unavailable`) for that event alone; a caller with no read grant, or a malformed request, is refused as a whole.
- **Transfer classes and connect on demand** for producers on metered or battery-powered hosts ([hosts](hosts.md#producer-identity-credentials-and-sending)).

**One client, one conformance kit.** The shared Rust client in `sinex-transport` exposes wire types only. Polylogue's planned primary mode will use it without keeping a separate client. Every producer, including Sinex's own, Polylogue and producers written in other languages, must pass the same devkit conformance kit against a test Sinex. The kit exercises resend, crash recovery, refusal, outage and `have`. Use the producer's own versioned declaration and payload. Check that public queries can bind the fields used by consumers and that admission refuses a payload violating the declaration.

## Refusals

**A content refusal can advance capture when the bytes are known.** For an events or write frame, the writer checks the material and offset each reading or parser failure supplies. A frame name identifies a retry and supplies no record coordinates. Only locations on live materials with a matching receipt and an offset within the decoded length qualify.

| Refusal | What happens |
|---|---|
| content refusal with attributable records | the frame's refusal and one failure per distinct valid location commit together, and the binding advances |
| content refusal of an events or write frame without an attributable record | recorded as malformed with no record failures, and the binding retains the frame |
| byte mismatch (bytes that do not match their digest) | resent from the producer's spool; a repeated mismatch is recorded as a failure |
| protocol version or configuration mismatch | refused at connect or on the affected frame without recording a parser failure |
| malformed frame | a code defect: refused and reported as an error |

- **Refusals are recorded, not queued.** A refused frame's answer is its recorded receipt, and each record failure points at retained bytes. Nothing is held aside for reprocessing: a fixed parser or kind version replays the materials that carry record failures. A material whose parser is built into the daemon (the session and capture producers use the daemon's parsers) replays locally; any other needs its producer's [replay](#producer-replay). The producer keeps an unresolved malformed frame in its own journal. A derivation's refused inputs follow the same rule ([refused inputs](derivations.md#refused-inputs)).
- A failure's source is the source its material's ingress frame named, so it counts in that source's failure figures like a failure of a daemon binding.
- The refusal rate per source and kind is a status figure ([status](interfaces.md#status)).

## The confirmed stream

**Every committed change after the stream start position is published in commit order.** A stream instance that starts at a current-state position gives each new consumer a snapshot of the current state, followed by complete deltas. It is the delivery log for everything outside the daemon.

### Content

- **Changes**: every committed event, and every lifecycle change: archived, restored, tombstoned, and material status changes ([the lifecycle](lifecycle.md)).
- **Each data message carries its global commit position**, the event ID and the change. Archive change IDs identify rows; they are never consumer positions. Events precede lifecycle changes within one position, with lifecycle rows ordered by their stable change IDs.
- **Completion is explicit.** `PositionComplete { commit_seq: P }` says every change through P has been published. It is cumulative and includes empty positions. Consumers stage partial positions, expose them and advance their position only on this marker. Transfer pages can divide any position; page budgets never cap its changes. An empty store emits position zero to signal readiness.
- **Events travel as references.** `Event { commit_seq, event, event_type, class }` carries the commit position, the event ID, the kind and the stored class, and never a payload, for every class. A consumer fetches the events of each delivered batch in one page by ID under its own grants ([fetch by ID](#the-producer-client)); a class outside its grants returns a typed refusal for that event.
- **Why references.** A reference holds only what a tombstone skeleton keeps forever, so nothing on the stream ever needs erasing, and every payload a consumer reads is read under the deletion state and rules in force at that moment. A payload copy on the stream would stay outside later tombstones and privacy rules unless Sinex recorded every copy's place to erase it. The stream would also copy every payload a second time, while rebuilds already read PostgreSQL in snapshot pages and a page fetch serves the rest. The stream therefore carries references and stays durable and in commit order.
- **Routing uses the stored class.** An event routes by its class and a lifecycle notice by the class recorded with the change.
- **Subjects express the configured scope.** Events use `confirmed.event.<class>.<kind>`, lifecycle notices use `confirmed.lifecycle.<class>.<kind>`, and global completion and gap controls use `confirmed.control`, under the configured root. The daemon provisions each durable consumer's class and kind filters.
- **Consumer refusals carry a kind.** A producer with no configured confirmed-read grant receives `denied`. A malformed request receives `invalid`. A database or broker failure receives `unavailable`, so a reader can distinguish an outage from withdrawal of its access.
- **One stream for every consumer.** There is no per-consumer stream: each consumer's grants apply when it fetches events.

### Snapshots

A stream instance created over a database that already holds history starts at a current-state position H. A consumer that has not followed this instance asks for a durable consumer and is answered `snapshot_required` (stream start position, current position, scope, stream instance). It then reads the snapshot page by page with `ReplayQuery::Snapshot { cursor }`:

- The first page fixes the snapshot: the current commit position B, the producer's scope and installed catalog, the stream instance, and the last stream message before the database read (its sequence and fingerprint). Publication follows commit, so B covers every event that message or any earlier one delivered.
- Each page carries readings of the catalog's kinds in the consumer's classes, as of B, in commit order: whole for classes its grants lift, as references for sealed readings, each with its archived state and last lifecycle position at B. Original admission positions are kept.
- The cursor is plain data. On every page Sinex recomputes the scope and catalog from the producer's current grants and the stream instance from the broker, checks that B is within history and that no reading of the selected kinds at or below B was tombstoned since, and checks that the catalog's kind definitions are still registered. Any change answers `restart` with the reason, and the consumer discards its partial snapshot. A database or broker failure answers `unavailable`, and the consumer asks again with the same cursor.
- The last page carries `SnapshotComplete { position: B, scope, stream_instance, last }`. The consumer applies the whole snapshot atomically and saves it with position B; a partial snapshot is never an applied prefix. Its next consumer request names `start: { stream_instance, last }`, and Sinex reads that message back from the broker and starts delivery after it (from the first sequence when there was none). After its first completion marker the consumer resumes with that marker instead.

### Retention

**By default the confirmed stream keeps its newest 8 GiB of deliveries**, about 30 million references; the oldest leave first. Its size is the only limit. JetStream reserves that much space per stream. On a smaller broker, use the same `--confirmed-mib` value (1 to 8192) for `sinexd run` and `sinexd publish`. Shortening the window can force more snapshots. A reference repeats what PostgreSQL keeps, so what has left is not lost: a consumer that names a message the stream no longer holds is answered `snapshot_required`.

**A consumer checks for lost deliveries while it reads.** Once Sinex has verified the previous marker or snapshot boundary, that message can leave the stream. Before accepting a new completion marker, the consumer checks that the stream's first sequence has not advanced past the next sequence after that boundary (sequence one for an empty snapshot). If it has, the consumer takes a new snapshot. This check covers eviction of the oldest deliveries. A purge by subject can leave holes inside the window, so stop consumers before purging and restart them from snapshots.

**A tombstone erases nothing from the stream.** A published reference holds only skeleton fields, so it stays. The tombstone's notice carries the newly allocated tombstone position and the original admission position, and a fetch of the event returns its skeleton. A stream built after the tombstone leaves the original position an empty slot. Payload-free archive history and lineage remain available for reconstruction.

### Rebuild and outages

- **A stream belongs to one store and start position.** A new stream instance records the PostgreSQL start position H and an identity of the store. If the broker store is lost, its replacement gets a new start position and consumers take a new snapshot. Restoring a database below H, or one belonging to another store, refuses the stream. Tombstone metadata missing from older history stays unknown, and the full-history reader reports those positions as a named gap.
- **A stream has a contract version** (6: events as references), independent of the producer protocol version. A stream with another contract is refused and kept; deployment deletes it or selects a fresh namespace, and consumers take a new snapshot from the new instance.
- **Restarting the same broker store resumes its saved checkpoint.** Data items have stable IDs, so replay before a completion marker is idempotent; handlers also deduplicate staged items after the broker's duplicate window expires.
- **A NATS outage pauses the publisher**, which resumes from its saved position; derivation inside the daemon continues.
- **Identical sequences after the start position.** For any filter and positions after H, the in-daemon commit-order reader and the confirmed stream deliver identical `(commit position, event ID, change)` sequences, and a consumer that fetches each batch's events in a page applies the same payloads. They differ only in an event tombstoned after it was published: its reference stays, its fetch returns the skeleton, and its tombstone notice follows.
- **A store that lost its newest messages.** JetStream acknowledges a publish before it syncs its files, so after a host crash the stream can lack messages the publisher's saved position covers. Before each pass the publisher reads back from the stream's newest message to the completion marker at or below its saved position; if that marker is older, the position moves back to it and the lost positions are published again. If the retained prefix has gone and no marker remains, the publisher keeps its saved position. On opening a completely purged stream it publishes a fresh marker there, including at position zero. A snapshot taken before this marker may need to restart. Consumers skip positions they already applied.

**Resuming.** A consumer request carries the completion marker it applied last: stream instance, sequence and a fingerprint of the stored message (sequence, original broker timestamp, subject and body). Sinex reads that message from the broker and resumes delivery at it. A changed instance or an erased or changed marker answers `snapshot_required`; a broker failure refuses for retry.

## Outside consumers and handlers

**An outside consumer is declared in configuration.** Each one (Polylogue, an outside derivation, an agent runner or any other handler) has an identity and a credential that may request its daemon-provisioned, grant-scoped durable consumer and publish to its own ingress subject. Its token's grants decide what it sees, under the same output rules as every other caller ([grants](privacy.md#rules-classes-grants-and-actions)). A producer's consumer normally holds the grants for its own kinds, so it fetches its own payloads complete.

An outside handler declares:

| Declaration | Meaning |
|---|---|
| identity | its producer and consumer identity |
| version | the version of its logic; outputs carry it |
| input filter | which kinds and sources it reads |
| start position | a snapshot position followed by all later complete deltas |

It then behaves as follows:

- **It sees only committed facts**, under its grants, in commit order, plus lifecycle messages.
- **Its completed position and the completion marker it applied** commit with the corresponding local result. A reconnect names that marker; Sinex reoffers it, then later data, and does not redeliver the original history. Broker acknowledgments and a start sequence alone do not show completion. A separate staged cursor can acknowledge saved partial pages without moving the completed boundary. A late old marker cannot move that boundary past unapplied data.
- **Its outputs return through the ingress** with source, version, a stable output identity and parent citations, and follow the [derivation](derivations.md) rules, including whole-chain archival: when an input is archived, the outputs that cite it are archived with it.
- **Delivery is at least once.** Duplicates never duplicate conclusions, because outputs have stable identities; external side effects are the handler's to make idempotent.
- **A filter or version change** requires an explicit start decision, with the resulting lag visible in status.
- **An irrecoverable position** (one whose history is unavailable) stops the handler with a named gap; it never silently starts from now.
- **Lag and failures** of every outside consumer appear in [status](interfaces.md#status).

### Application writes

An application outside the daemon publishes results through the same admission as daemon derivations. Application code decides its domain rules and evidence; Sinex owns authority, provenance, atomic precondition checks and retry. This lets an application publish a changed result even when its new computation yields no outputs, and keeps concurrent curation requests from overwriting one another, without application-specific writer jobs, dispatch handlers or daemon-loaded application code.

**A Write frame carries its [planned read](vocabulary.md#admission-and-storage)**: a commit position and the scopes of readings the producer read, each a kind it may read selected by the text or array at a payload path. Admission refuses the frame as a conflict, committing nothing, when a reading of a class the producer can read was admitted, archived or restored in a scope after the position. The refusal is the frame's recorded answer, so a retry of the same frame gets it again and the producer reads again under a new frame name. A change outside the scopes leaves the write valid.

**What a scope sees.** Every reading of its kind admitted after the position whose text or array at its path matches, and every archive or restore of such a reading, which covers a replay superseding one. A tombstone deletes the reading's payload, so whether it matched is unknowable: any tombstone of a scope's kind after the position refuses the write. A scope does not see readings of other kinds, readings of classes the producer cannot read, sealed readings (their fields are never probed through a refusal), or the release of a reading's owned bytes, which changes stored bytes and not the reading. A position after the store's last commit refuses the write, because it was read from another history, as after a restore from an older backup. Sinex keeps no restore epoch, so a producer reads again after a restore.

**Bounds.** A planned read has at most 64 scopes. The ingress checks it up to its latest commit within 2 seconds, and the writer checks what was committed after that within 250 milliseconds; a read too old to check in time is refused as stale, so a planned read never holds the writer longer than that whatever position a producer sends. A refusal names up to ten changed readings and counts the rest. A scope whose kind, path or values contain NUL is refused as malformed; a check the database rejects for the frame's data is refused as content, one that fails inside the server is refused as malformed (a defect, with no reading failed), and only an unreachable database delays the frame to its next delivery.

**A replacement publishes one key's complete output set.** A Write frame may name a key; its events are the key's complete set of parent-citing outputs, and an empty set clears the key's live outputs. The writer saves outputs, archives and the receipt together, and the commit includes the archive position even when nothing new is admitted. A replacement that would directly retire more than 4,096 earlier outputs of the key is refused; the daemon's own runner archives earlier outputs in advance instead.

- **Authority over a key.** The derivation name must match the authenticated credential's write prefixes. A matching canonical prefix reserves the namespace to its credential; without one, exactly one configured write credential must cover the name; where canonical prefixes overlap across families, neither credential has whole-key authority. Daemon derivations are reserved to the daemon. These checks apply to empty keys and empty output sets.
- **Every live member must be the writer's.** Each existing live output must have been written by the same credential and family, still be covered by the current kind, source and class grants, and belong to this key alone. A change of grant does not transfer live memberships, and a live member of unknown provenance needs an operator decision. Refusals expose no member's ID, key or payload.
- **Identity stays with its key.** The ordinary record-identity path cannot supersede a keyed reading, and within a replacement a resolved live identity must already belong to the offered key. To publish an output under a key, give it an identity reserved for that key.
- **The planned read covers the key's outputs.** A publication or clear after the planned position conflicts with a later submission prepared from the same snapshot, even with no payload scopes. Archived members are checked through their retained history; a member tombstoned after the plan counts under its retained kind and class, and since a tombstone erases the key itself, a plan from before that position is stale. A cited parent archived after the planned read also makes the plan stale.
- **Sinex never recomputes an outside key.** Archive, restore and replay still follow whole-chain rules; if a keyed output needs computation after an input changes, its producer observes the confirmed stream and submits a fresh replacement.

**The application contract.** An application reads a fixed context and submits its input references and selected scope, the expected current records or slots, and an operation identity. A precondition can expect absence as well as a revision, and the read boundary and scope cover new qualifying inputs as well as changes to the records returned. An identical retry gets its original receipt, and different content under the same operation identity is refused. These writes belong to the generic operation and producer interfaces.

## Kind registration

Since schema 95, the definition hash excludes JSON Schema annotations
(`description`, `title` and `examples`) in schema positions. Fields with those
names, object literals, rules and validation constraints still count. A reference
into an annotation or an unresolved reference keeps the full document in the
hash. Bundled kinds display the build’s current help for matching definitions.
Stored declarations, source fingerprints and event versions retain the exact
originals. A source may update wording without changing its registration.

New receipts and confirmed events use the contract hash. A producer replay or
recorded header can still cite the exact older document hash for its registered
kind. The family, kind, source and access checks still apply. Consumers that
pin returned hashes must refresh them, and callers should restart a catalog
page sequence if its prior snapshot is unavailable.

A family may register kinds under its own name when the first component is unclaimed. To assign a different namespace, set `services.sinex.kindPrefixes.acme = "acme-producer";` or pass `--kind-prefix acme=acme-producer` to the schema command. Creation reserves the names. On an existing database, stop the daemon and run the explicit upgrade with the mappings before startup. Startup checks the configured owners. Omitting an existing mapping leaves the stored owner in place. A mapping grants no read or write access.

**The operator installs each producer's catalog.** Sinex compiles in no outside producer's kinds. The installed catalog is immutable from startup and binds a `SourceRef` (name and version), its family, and the full emitted kind definitions. A credential has separate allowed source prefixes, kind prefixes and classes. Registration accepts only definitions present in that installed catalog; conflicting definitions under one source or kind version are refused.

A kind declaration has the same shape for an outside producer as for Sinex's own kinds: name, version, payload fields, [field hints](privacy.md#field-hints) per field, keying, and search participation (`none`, `words` or `words_and_trigram`). Admission checks every event against its registered kind, so an outside kind gets the same checks, read models and output rules as a built-in one. The per-kind typed views are generated from the registry over live readings.

Every outside producer declares a [recall class](recall.md#recall-classes) for each kind in `hello`. Registration refuses a kind with no recall class. This classification is independent of the privacy classes the producer may submit.

**Polylogue in primary mode** owns the declarations of `polylogue.session`, `polylogue.prompt`, `polylogue.tool_call`, `polylogue.live_interval`, `polylogue.commit_link`, `polylogue.delivery` and `polylogue.assertion`. The operator installs the generated catalog before producers register changed definitions. Sinex must know none of these kinds by name. Recall, agency and episodes read them through their declarations.

## Lifecycle requests

**Outside producers only add; deletion is the lifecycle.** A producer with a configured write grant sends materials, events and progress. It can take readings out of the live set through a lifecycle request like a CLI or MCP caller. Credentials limited to reading have no ingress or lifecycle publish permission.

- **Requests.** The `lifecycle` operation takes a named scope, an action and a comparison flag. It uses the same handler as `/v1/lifecycle`. Archive, restore and undo preserve the original accepted scope on a retry with the same request ID. A producer can only preview a tombstone. Permanent deletion remains the operator's command.
- **Only its own subjects, under its credential's classes.** A producer may name readings it produced, materials that arrived in its frames, runs and sources whose readings it produced, and operations it started; anything else is refused before an operation is recorded. The selection and its cascade are checked against the classes its credential reads or writes, never `sealed`, as a CLI caller's grants are.
- **The operation outlives the reply.** It runs to its end or its first refusal even when the requester stops waiting; a driver that stops between batches releases the dirty keys those batches held.
- **Same answers and refusals as the CLI.** The semantics, the whole-chain cascade and the refusal rules are [the lifecycle's](lifecycle.md#archive); the wire carries the same operation.
- **Preview first.** A request may ask for the comparison only: Sinex returns the cascade the operation would apply and writes nothing.
- **A refusal names the part that cannot move.**
- **Every operation is recorded** with its computed actor ([operations and actors](lifecycle.md#operations-and-actors)).
- **`stopped_early` is never reported as ok.** A multi-batch operation that stops after moving some batches says what moved and can be resumed.

Producer replay frames are described under [the ingress](#producer-replay).
