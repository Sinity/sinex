# Operations

How Sinex is deployed, configured and backed up: the flake's NixOS and Home Manager modules, the deployment configuration (listen address, authentication, the logical-day setting), and backup and restore with the restore drill. How settings flow through the code is in [architecture.md](architecture.md#configuration-and-clocks); the meaning of the logical day is the `DaySetting` of [query-language](https://github.com/Sinity/polylogue-sinex-common/blob/master/crates/query-language/README.md).

## Deployment

**Current package:** deployment commands on this page use the shipped `sinexctl`.
The decided client surface is `sinex`; its binary, callers and Nix declarations
move together when implemented, with no second alias. `sinexd admin` continues
to own database maintenance. [Interfaces](interfaces.md#cli) specifies that target.

Sinex ships its own NixOS and Home Manager modules in its flake, and a host configuration only sets their options. Nothing in Sinex assumes a particular host's layout, paths or accounts.

### The flake

The flake provides the packages (`sinexd`, `sinexctl`, `sinex-schema`, `sinex-session`, `sinex-capture`), `nixosModules.default`, a Home Manager module, an overlay, and checks that include the NixOS VM tests. Building and testing from a checkout is in [AGENTS.md](../AGENTS.md).

### The NixOS module

`services.sinex` runs the daemon and its stores on the main host:

- **PostgreSQL with TimescaleDB**, its cluster initialized with data checksums, and a setup unit that adds the extensions and the roles (the writer, the API, and the SQL reader role of [admission.md](admission.md#read-models)).

The database superuser runs `sinexd admin prepare-database` for initial setup
and privileged upgrades. In this database, it removes public execution of
PostgreSQL's `set_config` function and keeps execution for the database owner
and writer. Public SQL runs as the reader and cannot change its grants or role.
Schema application and daemon startup refuse an unhardened boundary. The NixOS
`sinex-db-setup` unit reruns when the package changes, before dependent daemon
startup; activating that change includes the database preparation and restart.
- **NATS with JetStream** for the ingress and the confirmed stream, with one user per producer identity and per registered outside consumer ([producers.md](producers.md)). The NATS configuration holds only password hashes; each process reads its own password from a file, never from its arguments.
- **`sinexd`**, capturing every source whose input exists ([capture by default](sources.md#capture-by-default)). The per-source options are the source's typed settings and its exclusions, generated from the one source declaration in Rust, so what is captured is configuration, not database state. Inputs must be readable by the daemon's user.
- **Capture units** for streams the daemon does not read itself (journald through `sinex-capture`).
- **A capture-only node** for another host: `sinex-capture` with its own spool, sending to the main host's ingress with its own producer identity ([hosts and placement](#hosts-and-placement)).

Kinds, CHECK lists, streams, consumers, derivations and sources are declared once in Rust and exported for the module, so the module never restates them.

### The Home Manager module

The Home Manager module runs `sinex-session` as a user service in the operator's graphical session, with each session stream enabled by its own option. It is an outside producer with its own spool and credential ([producers.md](producers.md)); the streams it captures are in [streams.md](streams.md).

### Session capture state

The session user service creates its declared state directory under its own home in `preStart`, then sets that directory to mode `0700`; it runs with umask `0077`. It does not change permissions on home-directory parents. A state path outside that user's home remains administrator-created through the module's tmpfiles declaration, with the configured user as owner and mode `0700`.

A session binding's identity includes the input path spelling. Moving state preserves `session.stateDir` and the producer's installed arguments, using a bind mount at that same path. First stop capture and verify its children have exited; preserve the state, positions, pending frames and a private inventory. Run `sinex-session run` with the installed producer, exclusions and credentials plus `--drain`, which reads existing spools without starting capture and waits for frame acknowledgments. An undrained included spool holds the move.

After a successful drain, copy the stopped state with ownership, modes and bytes preserved, compare hashes and positions, and mount the copy at the original path before restarting. Drain again through that path, verify unchanged binding names and positions, then restart capture and verify new admitted events and writes at the destination. Keep the original copy until whoever runs the activation accepts the result; cleanup is a separate action. Changing the `--state` spelling creates new bindings even when the bytes were copied.

### Upgrading

Before switching a producer whose saved state is plaintext, drain its pending frames through that installed build's producer client. Keep its original state frozen and select a fresh producer state directory for the current encoded checkpoints. Keep and stage any unread source bytes through their named input format; NDJSON capture segments remain supported source input.

On SIGTERM or SIGINT the daemon stops within ten seconds, during startup
or serving. The publisher stops waiting for the broker and resumes from its
saved position on restart. The other tasks have seven seconds to finish
cooperatively, then one second to join after cancellation. Runtime teardown
has one second. The shutdown summary names tasks that completed, deferred
publication, were cancelled, or were still running when task joining ended.

Closing the writer connection leaves PostgreSQL to finish a commit already in
progress or roll back uncommitted work. The daemon does not need a new database
connection to exit. A subsequent start takes the writer claim and recovers
the segment at its committed boundary before admitting input. A writer that loses its database connection answers the job it was running
and stops, which stops the daemon; it does not reconnect in process, so the
restart runs the same recovery. Producers retain
unacknowledged frames and source positions for retry. The publisher advances
its position only after JetStream acknowledges the completion marker.

The unit is `Type=notify`: `sinexd` tells systemd it is ready only once it has claimed and recovered the writer, the broker has processed its producer request subscriptions and its API listeners are bound, so units ordered after it start against a daemon that answers. Until then `systemctl status sinexd` shows the startup phase. A failed start, such as PostgreSQL or NATS not yet reachable, is restarted with a delay growing from 5 s to 5 min and no start limit.

First boot creates the schema for an empty database. Subsequent startups check its installed version and declaration identity. When a version brings a schema upgrade, `sinexd` refuses to start, names the command ([admission.md](admission.md#schema-evolution)) and exits with status 78 (`EX_CONFIG`); `sinexd admin schema` exits with the same status for an older schema. systemd applies `RestartPreventExitStatus` only to a unit's main process, so the module's `preStart` lets status 78 from `sinexd admin schema` through and `sinexd run` then exits 78 itself; the unit lists 65 and 78 in `RestartPreventExitStatus` and stays stopped without restarting until the upgrade runs. A blob segment holding bytes the database cannot claim ([materials](materials.md)) exits 65 (`EX_DATAERR`), which the unit also does not restart. With `sinexd` stopped, run `systemctl start sinex-schema-upgrade` (`sinexd admin upgrade` as the Sinex user), which returns when the one upgrade transaction commits or rolls back, then start `sinexd`. Producers keep spooling while the daemon is stopped, so an upgrade pauses admission, not capture.

### PostgreSQL tuning

The module keeps PostgreSQL's stock memory and checkpoint defaults and sets `log_temp_files = 16MB`. Buffer sizes, WAL size, checkpoint interval and work memory are host tuning: the deployment chooses them for its hardware, and Sinex's targets are stated independently of them ([architecture.md](architecture.md#throughput-targets)).

## Configuration

Each binary loads one typed configuration ([how it is read](architecture.md#configuration-and-clocks)). The NixOS and Home Manager modules write that file and set those variables; a deployment without Nix sets them directly. Current flags are described by `sinexd run --help` and Nix options by the [module declarations](../nix/module.nix).

The NixOS module writes daemon settings to `/etc/sinex/sources.json`,
including `services.sinex.stagingRoots`, which limits agent staging. Session
and capture-node producers receive `/etc/sinex/session-sources.json` and
`/etc/sinex/capture-sources.json`: source settings, exclusions and discovery
inputs, with their own spool and watch paths. The system journal capture
receives `/etc/sinex/system-sources.json`.

Standalone `sinex-session capture FORMAT --sources CONFIG` loads source
configuration before applying explicit `--option` overrides. The generated
system configuration supplies continuous journal defaults. Each producer
resolves its rendered file once at start, and its unit (the journal capture,
the session service and the capture node) restarts when that file changes.

The daemon checks generic staging roots. The current daemon's library additions
and sidecar imports use those roots as well, and the operator may select any
readable path. The separate library application will use the public staging
and producer boundaries.

**What deployment configuration holds:** the logical day, the API's listen address and authentication, desktop notifications and the optional away command ([the host deliverer](interfaces.md#the-host-deliverer)), the database and NATS endpoints, the content store location, this host's name, and per-user facts such as account names on each service. Settings any author may change at run time (quiet hours, the interrupt budget, briefing switches) are the changeable catalog of [architecture.md](architecture.md#configuration-and-clocks), not deployment configuration.

The session and capture binaries take one snapshot of their process environment for discovery. The rendered file's home, XDG paths, roots, inputs, layout and environment values win over it; an XDG path the file leaves empty derives from its configured home, and the snapshot fills only what the file says nothing about. The command line's host and spool are used as given, and `--watch` roots replace the configured ones. Desktop notification availability comes from the resolved environment; shell report commands find the session socket from their own environment. The current daemon resolves its library cache at startup as
`XDG_CACHE_HOME/sinex/library`, or `HOME/.cache/sinex/library` when XDG cache is
unset. Cache setup moves with the library application. The current
`SINEX_CLASS_KEY_FILE` supplies the optional public age recipient for material
writes.

### Listen address and authentication

The daemon serves its API on a Unix socket and, for HTTP and the reader web, on a configured address (`services.sinex.api.listen`), by default loopback at the one default port declared in the module. A non-loopback address refuses to start. Both listeners require a bearer token from the tokens directory on every request, and the token alone decides what the call may do:

| Listener | Who can connect |
|---|---|
| Unix socket | the daemon's user (mode 0600) |
| loopback TCP | any local process; the daemon does not check the connecting user |

So anyone who can read a token file can use the TCP address. Reaching Sinex from a phone or another machine (a tailnet address, a reverse proxy) is the deployment's choice, made with a proxy in front of the loopback address; Sinex has no remote-access feature of its own.

Clients find the daemon through `SINEX_ENDPOINT` (the socket or HTTP address) and `SINEX_TOKEN_FILE`, which the modules set for login shells. Integrations in other languages (Kitty, Neovim) read the one variable the deployment sets for them. Which callers hold which powers is [interfaces.md](interfaces.md).

A producer credential authenticates a transport identity; writes additionally require an explicit [write family](producers.md#producer-identity-and-credentials). Decided target (2026-11-01): credentials become per-host nkeys bound to (component, host), and the `attestedHost` and canonical-publisher options go ([hosts and placement](#hosts-and-placement)). Configure `services.sinex.nats.producers.<name>.writeFamily`, `attestedHost`, `writeSourcePrefixes`, `writeKindPrefixes` and `writeClasses` for the intended capture. The session service’s generated password entry preserves those configured capabilities and grants no write access by itself. A missing grant leaves capture spooling locally with a reported refusal. A file-watch-only producer uses the installed built-in family `sinex`, source `machine.file-watch`, kind `file.changed`, class `guarded` and its own host. Discovery also selects other session sources whose bus or runtime inputs are available. Cover those sources explicitly in the grant, or configure reasoned `services.sinex.exclude.<source>.reason` entries for a deliberately narrower capture plan. Read and canonical-publisher grants remain separate.

## Hosts and placement

Decided target (2026-11-01). Hosts, their producers' public keys and the placement of account inputs are deployment configuration; Sinex records the configured set as a host event at start, and its CLI shows these values and never edits them ([hosts](hosts.md)).

```nix
services.sinex.hosts = {
  <server-name> = { kind = "server";
    producers.capture.key   = "<public nkey>";
    producers.polylogue.key = "<public nkey>"; };
  <phone-name> = { kind = "phone"; outOfContactAfter = "48h";
    producers.app.key = "<public nkey>"; };
};
services.sinex.inputs.<source>.<account>.placement = "<server-name>";

# on the capture host
services.sinex.captureNode = { enable = true; nats = "<sinex host>:4222"; keyFile = "<path to this producer's private key>"; };
```

| Parameter | Meaning | Default |
|---|---|---|
| `hosts.<name>.kind` | `workstation`, `server`, `phone` or `other`; chooses defaults only | — |
| `hosts.<name>.producers.<component>.key` | the producer's public nkey; its private half is generated on that host with `sinex-capture key` and never leaves it | — |
| `hosts.<name>.outOfContactAfter` | silence before an out-of-contact notice | server 15 min, workstation 1 h, phone 48 h |
| `hosts.<name>.replaces` | the ID of a host this one continues (a reinstalled app) | none |
| `inputs.<source>.<account>.placement` | the host whose producer polls a host-free input | the Sinex host |
| transfer class per source | `immediate`, `unmetered`, `charging`; whether bulk data may use metered networks | discrete records `immediate`; media and sensor chunks `unmetered` on phones (open operator question) |
| `captureNode.nats`, `captureNode.keyFile` | the Sinex host's ingress address and this producer's private key file | — |

- The deployment's private network must let each capture host reach the Sinex host's NATS port, and nothing more is needed for capture.
- A capture node only uploads over the link. The current mode in which a satellite mounts `sinexd`'s content store, and its `upload` flag, go: a capture host is never coupled to Sinex's storage layout or group IDs.
- Whether a backup copy is kept off the Sinex host is the deployment's choice ([backup and restore](#backup-and-restore)).

## Adopting existing files

Discovery follows new activity and presents existing history with a plan
before taking its bytes. The plan identifies the inputs, which bytes Sinex
would hold, the read and space cost, and which originals stay in place. Until
the operator accepts it, the discovered backlog remains visible and unread.
An already accepted input resumes from its committed position. The current
build holds a newly found input's existing bytes as a [waiting
history](sources.md#capture-by-default) and lists it in status; the plan and
accepting it are target behaviour.

A retained material stays in Sinex when its original path moves or disappears.
Deleting an ordinary path changes the observations about that path. The
material's own lifecycle governs removal of its retained bytes. A located
file can become unavailable when its external copies disappear. Sinex's
backup covers the retained observation and any bytes Sinex actually holds.
For example, a file observation records its path and facts at the time of
acquisition. If Sinex commits version A, finding version B later at that path
produces a new observation. If the path is deleted, that records the absence
while version A remains readable under its material's lifecycle. Archiving
and tombstoning act on the retained material. A separately authorized move
retires the original path only after Sinex has verified that it holds the
bytes. Views can be written out on request.

The default custody policy, eligible file families and rollout remain
operator choices. The ordinary capture path already retains admitted
material independently of its source path. The managed-folder adoption
workflow is target behaviour. Historical host capture files retain their
exact bytes. See [materials](materials.md#the-material).

## Logical day

One configurable day boundary per deployment, used by every day- and hour-grain value Sinex produces: queries, derivations, analysis, recall and briefs.

| Option | Meaning | Default |
|---|---|---|
| `services.sinex.zone` | the named IANA zone days are cut in | the host's configured zone, resolved to its IANA name at start |
| `services.sinex.dayStart` | when a logical day starts, as `HH:MM` | `04:00` |

- **Validated at start.** A zone that does not resolve to a named zone stops the daemon before connecting to the database, with a clear error; there is no fallback to UTC.
- **NixOS host zone.** An explicit `services.sinex.zone` takes precedence over `time.timeZone`. When only the host zone is configured, the module passes that name to the daemon. When both are null, startup must resolve the system zone to an IANA name. NixOS's UTC display default without a configured named zone does not supply that name; configure `time.timeZone` or `services.sinex.zone` for such a deployment.
- **One home.** Sinex's configuration holds the setting. Polylogue running on Sinex reads the day from Sinex at connect and on each change notice and has no value of its own; standalone Polylogue keeps its own ([Polylogue operations](https://github.com/Sinity/polylogue/blob/master/docs/operations.md)).
- **Changing it** is a version change of every day-grain derivation, which re-derives them by the usual version mechanism ([derivations.md](derivations.md)); every day- and hour-grain value records the boundary and zone it was cut with.
- A wake-to-wake view is a separate derived kind shown beside the logical day, never a second definition of it ([higher-layer.md](higher-layer.md)). A coarse source time stays in the calendar the source meant ([events.md](events.md#time)).

## Status

The decided target folds client diagnostics into `sinex status --offline` and
`sinex status --verify`; `sinex status --line` is the bar form. Their database
access and byte checks retain their existing diagnostic implementation. These
target spellings are not a claim about the currently installed client.

`sinexctl status` reports the daemon's stored progress, its consumer rates and each
source's computed state. The [status view](interfaces.md#the-status-view) owns its
`verdict`, `reasons`, `consumers`, `sources` and `source_states` fields.
`sinexctl status --offline` and `sinexctl doctor` read sources through the same
query relation with a UTC read context. These fixed source reads construct their
typed query directly, without parsing a question or loading event payload
declarations; projection, binding order and visibility use the same compiler as
public queries. A search backlog or failures recorded in
the last 24 hours are informational doctor results; a backlog alone does not
mean the daemon has failed.

After moving an input, check both the source row in `sinexctl status --json`
and the current reader failures in `read_failures`. The source row uses stored
coverage. A missing outcome for a retired path can keep the source stalled
after the reader starts producing records from the new path. Read a record
from the new binding to verify capture there. An empty `read_failures` list
only confirms the daemon has no current reader failure to report.

Doctor also reports `located_files` as information: the number of retained live
located contents with no current recorded path available on this machine.
It reads directory listing facts and checks file presence only when doctor is
requested; ordinary status does not recount or inspect these files. The count
does not verify external byte hashes. See [located files](materials.md#located-files).

## Backup and restore

The stores are the backup unit, and the deployment chooses the backup tool; Sinex supplies the boundary the tool needs and the restore that proves the copy.

### What a backup contains

- a consistent PostgreSQL custom-format dump with native zstd compression at level 3, without the rows of the search index (`core.search_text`), which is rebuilt from the events;
- the segment log;
- the wrapped data keys, through their protected route ([privacy.md](privacy.md));
- configuration and credentials, through their owners (the deployment's secret store);
- producer spools not yet acknowledged.

PostgreSQL compresses each table-data segment inside its normal custom archive;
`pg_restore` decompresses it during normal restoration. Compression reduces
staging writes for compressible table data, but changes the bytes a backup tool
deduplicates.
Measure the resulting archive size and incremental deduplication; a previous
compression ratio is a capacity estimate, not a guaranteed bound.

Worktrees, caches and scratch are outside backups. NATS state is not backed up: a lost stream store is replaced by a new confirmed-stream instance that starts at the current commit position, from which consumers take a snapshot, and unacknowledged frames are resent from the producer spools, which are in the backup ([producers.md](producers.md#rebuild-and-outages)).

A backup records the compression jobs it actually disables in its existing
operation, in the same database transaction as the pause. Normal completion and
startup recovery re-enable only those jobs, after the copy's database sessions
have left. Jobs already paused before the copy stay paused. A hold's continued
existence does not keep compression paused, and an unowned pause is never
inferred to belong to an interrupted copy.

Preparing a backup pauses publication and spool file removal, then takes the hold and the database snapshot. A source holds publication only from queueing an admission batch until its acknowledgment is saved, and while loading its committed cursor and deleting spool files it has passed. Acquisition and parsing continue without this pause, so a backup can start between batches during a long source read. The writer never waits for this pause inside a job; it must remain able to take the backup snapshot while publication is paused.

Preparation copies the daemon's stored source spools and the state of every configured producer with write access. Each producer snapshot keeps its checkpoint, its pending frames and the bytes needed to resume from that checkpoint. Capture continues while publication is paused; media generations in progress finish before their files are copied. The manifest names the required producers and each copied file; `producers_complete` is true only when every required producer was copied. Preparation requires a known list of producers. The hold protects segment prefixes; producer state is described by the manifest.

Input discovery finishes before producers are paused. A saved binding that
is no longer configured is a kept spool only when its input lies under the
daemon's spool root, where the daemon's own capture writes and deletes spool
files; a directory staged with the daemon's spool parser is an import whose
bytes are already materials, and backup neither writes into it nor copies it.
Kept bindings of the daemon's own capture are selected by the parser of their
last committed material;
a source name shared with an imported file format does not turn that file into
a spool.
Configured inputs of the daemon's own capture that have not stored material yet keep their declared
format when their position is absent, null or the driver's typed empty cursor.
A missing or contradictory format stops preparation. A missing producer
list or a failed pause is refused before taking the core snapshot. Failed
producer capture records `producer-snapshots.json` alongside the kept
`boundary.json` and stops before either database dump or segment copying.
Only a complete producer set can produce a published backup manifest.

### Holds and the boundary

The decided client form is `sinex dev backup hold|prepare|release`, with
`prepare --to PATH`. It retains the same snapshot, hold, copy and restore
requirements below; it does not create a second backup path. Current operational
examples intentionally use the shipped command spelling.

Admission continues while `pg_dump` holds its relation locks: batch payloads use the writer's temporary admission scratch table, which logical dumps omit. The dump includes the declared empty template (`core.admission_stage`); the restored writer clones that layout through its normal claim path.

Only one copy job runs at a time. Its stream owns the pause of Timescale's
core compression policy; a durable backup hold does not. A separate reader waits for visible running
policies before producers pause or a snapshot is exported, while admission
remains available. Timescale's scheduler cancels an already launched worker
when it consumes the disabled-job update; the public job view does not expose
the brief interval before a new worker registers its database session. The client watches
that stream while copying. On daemon error, connection loss or a normal stop
signal, it stops and reaps its admin process group before closing the stream.
The daemon then closes the exporter, waits for its tagged import/dump database
sessions to depart, and reschedules compression. Startup does the same database
cleanup only after acquiring the exclusive writer claim, before capture resumes.
Job connection names are fixed, untruncated tags derived from the existing hold
identity, restricted to the same database and user. Closing the exporter also
invalidates late imports of that job; pg_dump imports before taking table locks.

A backup records the dump's commit position and schema version, and the committed segment prefixes it protects. Both the main and wrapped-key dumps belong to one exported PostgreSQL snapshot of the same database; the keys are the `privacy.data_keys` table, not a second database. Every transaction that registers stored bytes takes a commit position, so the snapshot check compares that position alone.

```
sinexctl backup hold
sinexctl backup list --page-size 100
sinexctl backup prepare --to /private/backups/new-run
sinexctl backup release HOLD
```

These operations require the operator token. The daemon computes the operation's actor. `hold` commits the boundary and operation before returning its UUID; `release` records its own operation and preserves the original boundary. Open holds have no expiry. `status` reports their count and oldest creation time, and `backup list` pages through every open hold with `--cursor`.

`prepare` is split between the daemon and the client that runs it. The daemon starts the copy job: it pauses the producers, creates a fresh hold and exports its snapshot inside the same writer job (after the hold commits and before another admission advances the commit position), copies the producers' state into the output, and streams the job to the client. It keeps the exporting transaction open for as long as the client's connection stays open, and closes it when the client goes away or the daemon stops. Producer transfer writes and dump-file syncs run off the async workers, so file-system waits leave the daemon able to serve other tasks. The client copies the backup: `sinexctl backup prepare` runs `sinexd admin backup-copy` beside it, which imports the snapshot and runs both real `pg_dump` calls, the segment copy and the extent check. The bulk reads therefore belong to the client's process, run at its unit's priority (the deployment's backup class), and end with it. A database password, if the deployment uses one, comes from the client's environment. The new output directory must be absolute, private and writable by both the daemon and the client; an existing attempt is refused. The artifact contains:

- `main/sinex.dump`, a zstd-compressed PostgreSQL custom archive, with wrapped-key table data and the search index's rows excluded;
- `main/segments/`, containing only the committed prefixes, copied with bounded memory while later appends continue. On Linux filesystems that report data and hole ranges, the copy skips holes and preserves their logical zero bytes in the digest. Filesystems without range reporting use the same bounded dense copy. A short or truncated prefix is an error, never an inferred hole;
- `keys/data-keys.dump`, a zstd-compressed custom archive containing wrapped-key table data from that same snapshot;
- the same versioned `manifest.json` in both parts, with the hold, database identity, source revision, file lengths and byte digests.

Live extent descriptors are checked against the copied encoded bytes, including sealed encodings, before a root `manifest.json` is published and synced. The main dump still contains private database state, so both parts need protected staging and encrypted archives. No plaintext material keys are exported.

A reported preparation or copy failure attempts to release its hold and
reports the result. A killed client, lost connection or failed release can
leave the hold open. Check the held state with `backup list` before releasing
an abandoned hold. The early `boundary.json` names the hold. Completion of
local preparation requires the published `manifest.json`, and archive
completion requires the archive pair's receipt. A new run takes a fresh
hold and SQL snapshot in a new output directory.

On Linux, a segment artifact shares filesystem extents with the source when native cloning is supported. The clone is immediately truncated to the held committed end, then its logical bytes are hashed and its held extents validated as usual. Later source append or punching cannot change the artifact. An unsupported filesystem, a different filesystem or incompatible file attributes uses the ordinary sparse copy instead. This removes segment staging writes where sharing is available; manifest hashing, snapshot validation and the backup tool still read their normal bytes. The artifact remains an ordinary file with the same manifest and restore contract. An interruption before publication leaves the existing incomplete artifact.

Tombstoning and orphan cleanup do not punch any extent covered by an open hold. Multiple holds compose: release of the last covering hold dirties the deferred work, which the writer attempts at its next commit group without reopening the segment. Recovery checks the same saved holds before replaying a punch.

### The deployed archive pair

The NixOS `sinex-backup` service owns preparation and the two restic snapshots. A host supplies two separate local restic repositories, `backup.repository` for the main part and `backup.keysRepository` for the keys part, and `backup.passwordFile`, which systemd hands to the backup units as a credential. The service's `backup.startAt` accepts a calendar or a list; `[]` leaves scheduling to the host. The whole service runs as the daemon user, which owns the staged parts and both repositories, so no privileged process reads through daemon-owned paths. `sinex-backup-init` creates both repositories; nothing starts it, so a missing mount or a wrong path fails the backup rather than starting a new, empty series elsewhere.

The units run `backup.resticPackage`, by default the flake's `restic` package: upstream restic with its local backend also syncing the parent of every directory it creates. Upstream syncs each file and then its directory after the rename, but not a new directory's own entry, so a power loss soon after `restic init` or after a pack directory is recreated could drop that directory with the packs synced into it.

A run opens both repositories and compares their repository identifiers before it prepares anything, so an alias cannot put key bytes in the main repository and an unreachable repository takes no hold. It then prepares the backup into a new run directory under `backup.artifactDir` (`latest-attempt` names it) and snapshots each part from the run directory, so each snapshot holds `main/...` or `keys/...`, the paths the manifest names. Each snapshot is tagged `hold:HOLD`. The service reads each snapshot back from its repository's listing, requires exactly one snapshot with that tag and the identifier just created, and reads every pack the snapshot uses back against its hashes (`restic check --read-data` restricted to that snapshot). It records the pair in the run's `complete.json`; only then does it release the hold and remove the run's staging copies. `latest-complete.json` points to that record; it is not a choice of unrelated latest snapshots. A failed snapshot, a failed read-back or verification, or an interruption keeps the artifact and hold for inspection. A later release or cleanup failure keeps the completed artifact and its records; the recorded hold state says whether release committed. The keys part is never a main snapshot input.

Nothing in the service forgets a snapshot; restic keeps every snapshot until someone runs `restic forget`, so pruning is a deployment decision. Unchanged bytes are stored once: restic's content-defined chunks (about 1 MiB) let a grown segment prefix add its new bytes and about one chunk, and the dump adds the chunks that changed.

To restore by hand, as the daemon user with the password file in `RESTIC_PASSWORD_FILE`: `restic --repo=REPOSITORY snapshots` lists each part's snapshots with their `hold:` tags, and `restic --repo=REPOSITORY restore SNAPSHOT --target=DIRECTORY` restores a part as `DIRECTORY/main` or `DIRECTORY/keys`. Restore the main and keys snapshots of one hold into the same directory and follow [Restore](#restore).

Backup expiry belongs to the deployment's backup tool and never deletes Sinex data. Any copy that leaves the machine is encrypted.

### Restore

Select the main and keys archives by their shared hold and archive identities,
compare their manifests and verify the manifest files before restoring. With
Sinex stopped, create a fresh database and prepare its extensions and roles
with `sinexd admin prepare-database` or the NixOS `sinex-db-setup` unit. As the
PostgreSQL superuser, with `pg_restore` available and private read access to
the verified pair, restore both database archives together:

```sh
sinexd admin restore-database --database 'postgresql:///sinex?host=/run/postgresql' --from /private/restore
```

If the command fails or is interrupted, retry in a fresh database. Restore
the segment prefixes and the available producer state before starting Sinex.
Put back a database and the segment from the same backup. An older copy of the
database put back against a newer segment is refused before anything is cut
([materials](materials.md)); bytes appended after the copy's commit but never
acknowledged are cut, and their producers resend them.
A backup whose producers were not all copied says so in its manifest.

The restored core answers as it did at the boundary. Its snapshot includes
the then-open hold. That hold stays visible until the operator verifies the
copy and releases it. It never expires on restart.

- The same event IDs, payloads, lifecycle states and positions at the boundary.
- The same enduring store identity and wrapped material keys.
- A fresh query cursor signing key, including when restoring older archives
  that carry the original key. Start a fresh query after restore. Future
  backups omit that key's row.
- Search starts empty at a rewound position, and the search reader rebuilds it from restored events.
  Status shows its progress and follows wait for it.
- Exact bytes traced from any event.
- Replay works after the original source files are gone.
- Producers resume their resends without duplicates.

A missing extent, key or spool is a named failure, never an empty start.

`sinex-backup-restore-check` checks that the newest pair restores, without touching the running deployment. It restores the main snapshot of the newest hold that also has exactly one keys snapshot (holds are UUIDv7, so the newest sorts last), and that keys snapshot, into scratch under the state directory, requires the two manifests to be identical and to name that hold, and checks every file the manifest lists, in either part, by length and BLAKE3. It reads the repositories directly, with no cache a backup run could have filled. It writes its result to `latest-restore-check.json` in `backup.artifactDir` and removes the scratch copy. It checks the copy, not the restored core's answers; the restore drill does that.

### The restore drill

A restore drill on real-shaped data runs before any operation that could lose data; there is no calendar of drills. The drill restores into a separate deployment and checks every property listed under [restore](#restore); how it runs as a test is in [testing.md](testing.md).
