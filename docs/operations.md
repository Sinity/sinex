# Operations

Before enabling capture, review [source defaults](sources.md#capture-by-default), [privacy rules](privacy.md) and the [storage configuration](#configuration). A host can start collecting from files it already has.

For an existing deployment, check [status](#status) and [host placement](#hosts-and-placement). Before moving data, review [backup and restore](#backup-and-restore).

## Deployment

The packaged CLI is `sinexctl`. Use `sinexctl status` for a running daemon. Database maintenance belongs to `sinexd admin`. See [interfaces](interfaces.md#cli) for the target command language.

Sinex ships its own NixOS and Home Manager modules in its flake, and a host configuration only sets their options. Nothing in Sinex assumes a particular host's layout, paths or accounts.

### The flake

The flake provides the packages (`sinexd`, `sinexctl`, `sinex-schema`, `sinex-session`, `sinex-capture`), `nixosModules.default`, a Home Manager module, an overlay, and checks that include the NixOS VM tests. Building and testing from a checkout is in [AGENTS.md](../AGENTS.md).

### The NixOS module

`services.sinex` runs the daemon and its stores on the main host:

- **PostgreSQL with TimescaleDB**, its cluster initialized with data checksums, and a setup unit (`sinex-db-setup`, `sinexd admin prepare-database`) that adds the extensions and the roles: the writer, the API, and the SQL reader role of [admission.md](admission.md#read-models). Preparation also takes public execution of `set_config` away, so public SQL running as the reader cannot change its grants or role; schema application and daemon startup refuse a database whose boundary is not prepared. The setup unit reruns before the daemon whenever the package changes.
- **NATS with JetStream** for the ingress and the confirmed stream, with one credential per producer identity and per registered outside consumer ([producers.md](producers.md#producer-identity-and-credentials)). No secret appears in the NATS configuration or in a process's arguments. By default allow 8 GiB per stream for [confirmed deliveries](producers.md#retention) in addition to ingress and broker overhead. When applying the limit to a larger stream, the broker discards the oldest deliveries. If an update times out, inspect the broker's current limits before retrying. Perform any planned purge with the publisher and consumers stopped. Retain the newest completion marker at a fully published head and restart readers from snapshots.
- **`sinexd`**, capturing every source whose input exists ([capture by default](sources.md#capture-by-default)). The per-source options are the source's typed settings and its exclusions, generated from the one source declaration in Rust, so what is captured is configuration, not database state. Inputs must be readable by the daemon's user.
- **Capture units** for streams the daemon does not read itself (journald through `sinex-capture`).
- **A capture-only node** for another host: `sinex-capture` with its own spool, sending to the main host's ingress with its own producer identity ([hosts and placement](#hosts-and-placement)).

Linux resource sampling is opt-in. Set `services.sinex.exclude."machine.resources" = null;` to start the system collector. It reads process statistics (including names), host CPU counters, control group CPU time, block counters and thermal sensors at a target interval of one second. Plan spool and database space for one reading per sampled file per pass. Excluding this source leaves already admitted readings available. For a bounded capture with an explicit inclusion in the configuration use `sinex-session capture linux-resources --sources CONFIG --spool PATH --seconds N`. A missing counter is reported as unavailable. Compare cumulative values only within the same boot and resource lifetime, using the recorded clock ticks per second and process start ticks.

Kinds, CHECK lists, streams, consumers, derivations and sources are declared once in Rust and exported for the module, so the module never restates them.

### The Home Manager module

The Home Manager module runs `sinex-session` as a user service in the operator's graphical session, with each session stream enabled by its own option. It is an outside producer with its own spool and credential ([producers.md](producers.md)); the streams it captures are in [streams.md](streams.md).

### Session capture state

The session service keeps its state in a private directory (mode `0700`, umask `0077`) and never changes permissions on home-directory parents. A binding's identity includes the spelling of its input path, so moving session state keeps the path: the new location is mounted at the original one. A move stops capture, drains existing spools through the installed producer until their frames are acknowledged (an undrained spool holds the move), copies the stopped state with ownership, modes and bytes preserved, verifies hashes and positions, and only then restarts capture and checks new admitted events. The original copy stays until the operator accepts the result. Changing the state path's spelling creates new bindings even when the bytes were copied.

### Upgrading

- **Producer state is drained, not reinterpreted.** Before switching a producer to a build with a new state format, its pending frames are drained through the installed build; the original state stays frozen and the new build starts in a fresh state directory. Unread source bytes are staged through their named input format.
- **Shutdown is bounded.** On SIGTERM or SIGINT the daemon stops within ten seconds, during startup or serving, and its shutdown summary names the tasks that completed, deferred publication, were cancelled or were still running. Closing the writer connection leaves PostgreSQL to finish or roll back the transaction in progress; the next start takes the writer claim and recovers the segment at its committed boundary before admitting input. A writer that loses its database connection answers its job and stops the daemon rather than reconnecting, so the restart runs the same recovery. Producers keep unacknowledged frames for retry, and the publisher advances only after the broker acknowledges a completion marker.
- **Ready means serving.** The unit is `Type=notify`: `sinexd` reports ready only after it has claimed and recovered the writer, the broker has processed its producer request subscriptions and its API listeners are bound, so units ordered after it can use it at once.
- **A schema change needs an explicit upgrade.** First boot creates the schema for an empty database; later starts check its installed version and declaration identity. When a build needs a schema upgrade, `sinexd` refuses to start, names the command ([admission.md](admission.md#schema-evolution)) and exits 78 (`EX_CONFIG`); a blob segment holding bytes the database cannot claim ([materials](materials.md#bytes-before-rows)) exits 65 (`EX_DATAERR`). The unit does not restart on either. With `sinexd` stopped, `systemctl start sinex-schema-upgrade` returns when the one upgrade transaction commits or rolls back, and then `sinexd` starts. Producers keep spooling while the daemon is stopped, so an upgrade pauses admission, not capture.

#### Rehearsing a schema change

Use the prebuilt `xtask rehearse-upgrade --candidate /absolute/path/to/sinexd`
inside a disposable Sinex lab. The host supplies a writable snapshot of the
installed PostgreSQL cluster and content store together, private loopback,
a matching PostgreSQL installation and NATS. No backup restore or live
daemon stop is involved. Run the installed binary on a separate cut as the
baseline. For a release, use the host rehearsal command so that the receipt
identifies both packages. The package exports its durable schema version in
`share/sinex/formats.json` from `sinex-schema formats`.

The workload checks the installed version, runs the upgrade and checks the
result with the candidate's schema command. It starts the candidate without
capture bindings and sends the installed client's `status` to its private
socket. If the declared protocols differ, the daemon must explicitly refuse
the old client and advise a restart ([interfaces](interfaces.md)). The ledger
reports `restart_required` in that case. An undecodable reply or unreachable
daemon fails the run. The matching `sinexctl` beside the candidate daemon
must always read `status` and `analysis-catalog`. A passing run requires the
new schema version, an active writer, a populated catalog, no remaining
client sessions and a stopped postmaster. The host owns the snapshot and
removes it on unit exit, including cancellation. Verify the host job exit
and cleanup as well as the workload verdict.

The JSON ledger records upgrade command time, statement IDs, calls, planning
and execution time, block and WAL counters, PostgreSQL I/O by backend,
plan node counts and lock waits above 50 ms. Its observation window starts
after crash recovery. Query text, raw plans, client responses and tokens
stay in the lab. Keep measurements private. A successful rehearsal covers
the daemon and client protocol only. Producer state changes still require
the drain and transition described above.

The `deployed_state_samples` tests read synthetic positions and pending
frames with the saved field names, including a failed byte range, a
binary capture across segment rotation and a pending window focus. Keep
these inputs independent of the current type definitions. Before a
producer switch, rehearse the candidate on the corresponding isolated
producer state at the same cut. Check the first unacknowledged frame,
the next record and its material link, and the first new capture after
restart. Synthetic examples cannot establish which bytes an installed
producer still needs.

### PostgreSQL tuning

The module sets PostgreSQL's memory, WAL and checkpoint settings from overridable defaults ([`nix/postgres.json`](../nix/postgres.json), exposed as `services.sinex.database.*` options), keeps synchronous commit on (the segment log's agreement with the database depends on it, [materials](materials.md#bytes-before-rows); only the daemon's read models and publisher turn it off for the positions they can read again) and logs temporary files over 16 MB. The defaults suit a workstation; buffer sizes, WAL size, checkpoint interval and work memory are host tuning, and Sinex's targets are stated independently of them ([architecture.md](architecture.md#throughput-targets)).

## Configuration

Each binary loads one typed configuration ([how it is read](architecture.md#configuration-and-clocks)). The NixOS and Home Manager modules write that file and set those variables; a deployment without Nix sets them directly. Flags are described by each binary's help and Nix options by the [module declarations](../nix/module.nix).

**Each process reads one rendered file.** The NixOS module renders the daemon's source settings (including `services.sinex.stagingRoots`, which limits agent staging), and a separate file for each producer (the session service, a capture node, the system journal capture) with its source settings, exclusions, discovery inputs, spool and watch paths. Each producer resolves its file once at start, and its unit restarts when the file, or a secret file it reads, changes. Explicit command-line options override the file.

**What deployment configuration holds:** the logical day, the API's listen address and authentication, desktop notifications and the optional away command ([the host deliverer](interfaces.md#the-host-deliverer)), the database and NATS endpoints, the content store location, this host's name, and per-user facts such as account names on each service. Settings any author may change at run time (quiet hours, the interrupt budget, briefing switches) are the changeable catalog of [architecture.md](architecture.md#configuration-and-clocks), not deployment configuration.

**The rendered file wins over the environment.** The session and capture binaries take one snapshot of their environment for discovery; the rendered file's home, XDG paths, roots, inputs, layout and environment values win over it, an XDG path the file leaves empty derives from its configured home, and the snapshot fills only what the file says nothing about.

### Listen address and authentication

The daemon serves its API on a Unix socket and, for HTTP and the reader web, on a configured address (`services.sinex.api.listen`), by default loopback at the one default port declared in the module. A non-loopback address refuses to start. Both listeners require a bearer token on every request: the read, agent or operator token from the tokens directory, which alone decides what the call may do:

| Listener | Who can connect |
|---|---|
| Unix socket | the daemon's user (mode 0600) |
| loopback TCP | any local process; the daemon does not check the connecting user |

So anyone who can read a token file can use the TCP address. Reaching Sinex from a phone or another machine (a tailnet address, a reverse proxy) is the deployment's choice, made with a proxy in front of the loopback address; Sinex has no remote-access feature of its own.

Clients find the daemon through `SINEX_ENDPOINT` (the socket or HTTP address) and `SINEX_TOKEN_FILE`, which the modules set for login shells. Integrations in other languages (Kitty, Neovim) read the one variable the deployment sets for them. Which callers hold which powers is [interfaces.md](interfaces.md).

The NixOS module keeps three account roles separate.

- `services.sinex.producerGroup` (default `sinex-producers`) can traverse the daemon state directory, open the store and incoming directories for sync, and write under `incoming/producers`. It grants no client token or segment access. A shared mount needs the same numeric GID for the server's producer group and the capture node's `captureNode.group`.
- `services.sinex.agentGroup` (default `sinex-agents`) can read the agent token. An independent agent account belongs only to this client group.
- The configured `session.user` is the operator. Its UID can read the read and operator tokens directly through file ACLs. The account also belongs to both groups for session capture and ordinary login-shell use. All processes sharing that UID share its authority. Without a session account, only the daemon account and privileged administrators can read the operator token.

Before switching producer groups, let producers drain outstanding frames and stop them. Keep their saved state. After activation refresh login and user-manager group membership before restarting capture. The session service sets its private temporary directory to mode 2700 with the producer GID so prepared frames can be hard-linked into the incoming tree.

**A producer credential authenticates a transport identity; writing needs an explicit grant.** Credentials are per-host nkeys bound to (component, host) ([hosts and placement](#hosts-and-placement)). Each producer's grant names its write family and the source prefixes, kind prefixes and classes it may write; a credential grants no write access by itself, and read and canonical-publisher grants are separate. A missing grant leaves capture spooling locally with a reported refusal. Discovery may select session sources whose inputs are available, so a grant covers them explicitly, or reasoned exclusions narrow the capture plan.

## Hosts and placement

Hosts, their producers' public keys and the placement of account inputs are deployment configuration; Sinex records the configured set as a host event at start, and its CLI shows these values and never edits them ([hosts](hosts.md)).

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

- **A host's kind chooses defaults only** (`workstation`, `server`, `phone`, `other`), such as the silence before an out-of-contact notice (server 15 min, workstation 1 h, phone 48 h). A host may name the host it `replaces` (a reinstalled app).
- **A producer's private key is generated on its host and never leaves it**; configuration holds only the public half.
- **Placement** names the host whose producer polls a host-free input; the default is the Sinex host.
- **Transfer class per source** (`immediate`, `unmetered`, `charging`) says whether bulk data may use metered networks: discrete records `immediate`, media and sensor chunks `unmetered` on phones (open operator question).
- The deployment's private network must let each capture host reach the Sinex host's NATS port, and nothing more is needed for capture.
- A capture node only uploads over the link; a capture host is never coupled to Sinex's storage layout or group IDs.
- Whether a backup copy is kept off the Sinex host is the deployment's choice ([backup and restore](#backup-and-restore)).

## Adopting existing files

Discovery follows new activity and presents existing history with a plan before taking its bytes. The plan identifies the inputs, which bytes Sinex would hold, the read and space cost, and which originals stay in place. Until the operator accepts it, the discovered backlog stays visible and unread as a [waiting history](sources.md#capture-by-default). An already accepted input resumes from its committed position. The default custody policy and eligible file families are operator choices.

Retained material is independent of its original path ([held and located files](materials.md#held-and-located-files)). Deleting or changing a path changes the observations about that path, while what Sinex holds stays readable under its material's lifecycle. Sinex's backup covers the observations and the bytes Sinex actually holds; a located file's external copies need their own. A separately authorized move retires an original path only after Sinex has verified that it holds the bytes.

### Plan an explicit intake

For a selected file use `sinexctl stage /absolute/file --follow`. Supplying a directory instead selects its tree. Review the entire selection first. Staging starts work immediately. Use `sinexctl stage-list` and `sinexctl stage-show OPERATION` to reconcile the results with each selected member. An operation that ended with refused files leaves those files unverified. A parser may capture a listing, rows or a transformed snapshot. Verify which material actually contains original file bytes before counting a file as held.

Estimate separately for each selection. Record logical input bytes, previously held content, the destination filesystem and its available space. For example, for 8 GiB of distinct incompressible files:

| Choice | Initial cost and recovery |
|---|---|
| Held file, including across filesystems | Budget 8 GiB of payload in the configured segment store in addition to the originals. Add framing, temporary space, database rows, indexes and WAL. Plan for another 8 GiB of payload in an independent backup before deduplication. |
| Same-filesystem clone (planned) | A successful clone can initially share the 8 GiB, with new metadata and framing. Budget up to another 8 GiB as writes diverge. A clone still needs independent backup of all 8 GiB. Never assume shared blocks across filesystems. |
| Located file | Budget for the listing, its readings and their backup. The original 8 GiB still needs separate protection. |

Measure actual allocated bytes, row and index growth and backup increments on an approved representative selection before extrapolating. Compression, sharing, snapshots and parser output can change each separately. A change from cloning to copying needs a revised estimate before proceeding. No second store or default selection is implied.

### Verify a held revision

The current CLI has no general file extraction command. A stage result or metadata query alone cannot verify recovery. The client for [material readback](materials.md#reading-bytes-back) must meet the following requirements before a selected file can pass custody verification.

- **Identify the revision.** Compare the selected observation, material ID, expected length, independent BLAKE3 digest and available metadata. For a growing file use the committed byte boundary and ordered part chain at that observation. An append tomorrow leaves today's boundary unchanged. Observation time, file modification time and timestamps inside the file answer different questions. None determines the committed offset.
- **Read independently.** After [restoring the paired backup](#restore) in isolation, an authorized [producer](producers.md#the-producer-client) can send `FetchMaterial` with the original ID, offset zero, no end and a positive byte budget. The client must check ID, length, blob digest and requested offset on every page. Each `next_offset` must advance by the bytes received. A refusal, changed identity, gap or premature end leaves the revision unverified.
- **Check and publish.** The client must stream to a private temporary file on the authorized destination filesystem and check each part against its length and BLAKE3 digest. For linked append parts it reconstructs only the cited ranges in order, excluding overlap at the previous boundary. It compares the complete result with the independent original length and digest and reports missing metadata separately. It must sync the verified file, publish without replacement at a fresh authorized path and sync the directory. A recorded path never authorizes a write.

Keep originals until recovery is proven and the operator separately authorizes removal.

## Logical day

One configurable day boundary per deployment, used by every day- and hour-grain value Sinex produces: queries, derivations, analysis, recall and briefs.

| Option | Meaning | Default |
|---|---|---|
| `services.sinex.zone` | the named IANA zone days are cut in | the host's configured zone, resolved to its IANA name at start |
| `services.sinex.dayStart` | when a logical day starts, as `HH:MM` | `04:00` |

- **Validated at start.** A zone that does not resolve to a named zone stops the daemon before connecting to the database, with a clear error; there is no fallback to UTC.
- **NixOS host zone.** An explicit `services.sinex.zone` takes precedence over `time.timeZone`. When both are unset, startup must resolve the system zone to an IANA name, and NixOS's UTC default does not supply one, so such a deployment configures either.
- **One home.** Sinex's configuration holds the setting. Polylogue running on Sinex reads the day from Sinex at connect and on each change notice and has no value of its own; standalone Polylogue keeps its own ([Polylogue operations](https://github.com/Sinity/polylogue/blob/master/docs/operations.md)).
- **Changing it** is a version change of every day-grain derivation, which re-derives them by the usual version mechanism ([derivations.md](derivations.md)); every day- and hour-grain value records the boundary and zone it was cut with.
- A wake-to-wake view is a separate derived kind shown beside the logical day, never a second definition of it ([higher-layer.md](higher-layer.md)). A coarse source time stays in the calendar the source meant ([events.md](events.md#time)).

## Status

`status` reports the daemon's stored progress, its consumer rates and each source's computed state; `status --offline` reads stored state without the daemon, `status --verify` checks it, and `status --line` is the bar form. The [status view](interfaces.md#the-status-view) owns its fields. Offline status and `doctor` read sources through the same query relation as public queries, so the three agree.

- **Derivation costs.** The [telemetry query](query.md#derivation-costs) reports keys computed, inputs read, outputs committed and seconds spent reading, computing and writing in each interval.
- **A backlog is not a failure.** A search backlog or failures recorded in the last 24 hours are informational doctor results.
- **After moving an input**, check the next successful discovery plan. A remote round still polling the old binding must return first. The retired binding then drops out of `read_failures`. Once the discovery boundary commits, the old gap remains in recall but no longer causes a current stall. Check other inputs and missed polling deadlines if the source stays stalled. Verify capture at the new location with a record from the new binding.
- **Located contents are checked on request.** Doctor reports the number of located contents with no available recorded path on this machine ([held and located files](materials.md#held-and-located-files)); ordinary status does not inspect these files, and the count does not verify external hashes.

## Backup and restore

The stores are the backup unit, and the deployment chooses the backup tool; Sinex supplies the boundary the tool needs and the restore that proves the copy.

### What a backup contains

- a consistent PostgreSQL custom-format dump with native zstd compression at level 3, without the rows of the search index, which is rebuilt from the events;
- the segment log;
- the wrapped data keys, through their protected route ([privacy.md](privacy.md));
- configuration and credentials, through their owners (the deployment's secret store);
- producer spools not yet acknowledged.

The dump's compression changes the bytes a backup tool deduplicates, so archive size and incremental deduplication are measured; an earlier compression ratio is an estimate, not a bound.

Worktrees, caches and scratch are outside backups. NATS state is not backed up: a lost stream store is replaced by a new confirmed-stream instance that starts at the current commit position, from which consumers take a snapshot, and unacknowledged frames are resent from the producer spools, which are in the backup ([producers.md](producers.md#rebuild-and-outages)).

**Capture continues during a backup.** Preparing a backup pauses publication and spool removal, then takes the hold and the database snapshot; acquisition and parsing continue, and admission continues while the dump runs. A source holds publication only while a batch waits for its acknowledgment, so a backup can start between batches of a long read. Compression jobs a backup pauses are resumed by that backup's completion or by startup recovery, and only those; jobs paused before the copy stay paused.

Local segment and producer copies preserve holes when the filesystem reports them. The digest covers the entire held prefix, including holes as zero bytes. A shorter source fails the copy. A filesystem without extent reporting uses a dense copy.

**Producer state is part of the copy.** Preparation copies the daemon's stored source spools and the state of every configured producer with write access: its checkpoint, pending frames and the bytes needed to resume from that checkpoint. Media generations in progress finish before their files are copied. The manifest names the required producers and each copied file, and `producers_complete` is true only when every required producer was copied. A missing producer list, a failed pause, or a spool whose format cannot be determined stops preparation before any dump; only a complete producer set publishes a backup manifest. A directory staged as an import is not a spool: its bytes are already materials, and backup neither writes into it nor copies it.

### Holds and the boundary

Only one copy job runs at a time.

A backup records the dump's commit position and schema version, and the committed segment prefixes it protects. Both the main and wrapped-key dumps belong to one exported PostgreSQL snapshot of the same database; the keys are a table of that database, not a second database. Every transaction that registers stored bytes takes a commit position, so the snapshot check compares that position alone.

`backup hold`, `backup list`, `backup prepare --to PATH` and `backup release HOLD` require the operator token. The daemon computes the operation's actor. `hold` commits the boundary and operation before returning its UUID; `release` records its own operation and preserves the original boundary. Open holds have no expiry. `status` reports their count and oldest creation time, and `backup list` pages through every open hold with `--cursor`.

**`prepare` copies in the client's process.** The daemon pauses the producers, creates a fresh hold, exports its snapshot before another admission can advance the commit position, copies the producers' state and streams the job to the client, keeping the snapshot open while the client stays connected. The client runs both dumps, the segment copy and the extent check, so the bulk reads run at the client unit's priority (the deployment's backup class) and end with it. The output directory must be absolute, private, new, and writable by both the daemon and the client. The artifact contains:

- `main/sinex.dump`, a zstd-compressed PostgreSQL custom archive, with wrapped-key table data and the search index's rows excluded;
- `main/segments/`, containing only the committed prefixes, copied while later appends continue; holes keep their logical zero bytes in the digest, and a short or truncated prefix is an error, never an inferred hole;
- `keys/data-keys.dump`, a zstd-compressed custom archive containing wrapped-key table data from that same snapshot;
- the same versioned `manifest.json` in both parts, with the hold, database identity, source revision, file lengths and byte digests.

Live extent descriptors are checked against the copied encoded bytes, including sealed encodings, before a root `manifest.json` is published and synced. The extents are checked in the order they lie in the segment, so the check reads it forward. The main dump still contains private database state, so both parts need protected staging and encrypted archives. No plaintext material keys are exported.

A reported preparation or copy failure attempts to release its hold and
reports the result. A killed client, lost connection or failed release can
leave the hold open. Check the held state with `backup list` before releasing
an abandoned hold. The early `boundary.json` names the hold. Completion of
local preparation requires the published `manifest.json`, and archive
completion requires the archive pair's receipt. A new run takes a fresh
hold and SQL snapshot in a new output directory.

Where the filesystem supports cloning, the segment artifact shares extents with the source, truncated to the held end, and later appends or punches cannot change it; otherwise it is an ordinary copy with the same manifest and restore contract.

With `sinexd run --segment-bytes N` (NixOS `services.sinex.segmentBytes`), the next independent append after a file reaches N bytes starts a new file. An admission and its pending retries can exceed the target. Omitting the option continues the latest file without scheduling further rotation. Existing bytes stay in place. Restore the files named by the backup manifest together, including `current.hb` when listed. Before enabling rotation, ensure the rollback writer understands schema 91 and numbered segments.

To reclaim unused ranges in **one sealed file**, stop the daemon and any
offline readers. Use a recovered schema 92 store and allow free space for
another copy of its surviving encoded bytes. For example, after the first
rotation you can compact the original file with

```sh
sinexd admin compact-segment --database "$DATABASE_URL" --root "$STORE" --segment segments/current.hb
```

Use the main blob directory containing `segments/` for `STORE`. The command
reports bytes copied. Open backup holds can delay any space saving. Do not
remove the source by hand. If the command is interrupted, restart the writer
to recover the committed state before deciding whether to retry. An already
retired segment needs no second copy. Use the matching database and files
from the recovery cut if rolling back across the schema upgrade.

The first writer opening an older catalog marks uncited extents and detaches ownerless chunk lists once. After the marks commit, the segment owner records `citations 1` alongside the database identity and committed end. Normal starts replay outstanding deletion marks. A restore without the matching owner, an older writer that replaced it, or a lagging end requires discovery again. An interrupted discovery can safely repeat. None of these checks relaxes the guard against truncating another database's tail.

An admitted material or event publishes only the descriptors it cites. If a transaction aborts after syncing bytes, a later append can cross that range without publishing it. The same writer can reuse those bytes on retry. After a restart a range never cited inside the committed prefix remains dead space until segment compaction.

Tombstoning and orphan cleanup do not punch any extent covered by an open hold. Multiple holds compose: release of the last covering hold dirties the deferred work, which the writer attempts at its next commit group without reopening the segment. Recovery checks the same saved holds before replaying a punch.

### The deployed archive pair

The NixOS `sinex-backup` service owns preparation and the two restic snapshots. A host supplies two separate local restic repositories, `backup.repository` for the main part and `backup.keysRepository` for the keys part, and `backup.passwordFile`, which systemd hands to the backup units as a credential. The service's `backup.startAt` accepts a calendar or a list; `[]` leaves scheduling to the host. The whole service runs as the daemon user, which owns the staged parts and both repositories, so no privileged process reads through daemon-owned paths. `sinex-backup-init` creates both repositories; nothing starts it, so a missing mount or a wrong path fails the backup rather than starting a new, empty series elsewhere.

The units run `backup.resticPackage`, by default the flake's `restic` package, which also syncs the parent of every directory its local backend creates, so a power loss soon after a repository or pack directory is created cannot drop the directory with the packs synced into it.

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
the verified manifests, dumps and segment prefixes, restore both database archives together:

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

`sinex-backup-restore-check` checks that the newest pair restores, without touching the running deployment. It restores the main snapshot of the newest hold that also has exactly one keys snapshot (holds are UUIDv7, so the newest sorts last), and that keys snapshot, into scratch under the state directory, requires the two manifests to be identical and to name that hold, and checks every file the manifest lists, in either part, by length and BLAKE3. It reads the repositories directly, with no cache a backup run could have filled. It writes its result to `latest-restore-check.json` in `backup.artifactDir` and removes the scratch copy. Before publishing the result it restores both dumps into a private socket-only PostgreSQL cluster. It verifies the open hold, schema version, commit position, segment prefixes, individual blob extents and producer inventory. Allow space for both archives and the expanded database. The restore drill additionally checks client answers and producer replay.

The restore check loads the dump into a fresh, disposable PostgreSQL cluster. It disables routine autovacuum there so background workers do not rewrite newly loaded chunks during the check. The scratch cluster uses LZ4 for full-page WAL images, an 8 GiB soft checkpoint target and 512 MiB of maintenance memory for serial index builds. Allow room for WAL beyond that target. The live cluster keeps its own settings. The check still verifies the restored data and commit position before publishing a receipt.

**Closed captures.** The restore check publishes a private `capture-files.jsonl` before its receipt. The receipt binds the SHA-256 of those exact bytes to the checked hold and both restic IDs. With one configured Realm root, the restore asks `sinexd admin restore-database` for `--capture-inventory FILE --realm-root ROOT --capture-host HOST`. The output is a new file. Rows contain the Realm-relative `path`, `bytes`, decoded `blake3` and `closed: true`. An ambiguous or absent root gives an empty inventory.

Only a past UTC day of this host's capture lake qualifies, with a fully admitted end at the observed size and one live input material whose single plain extent passed the restore scan. A reference, pending tail, sequence of parts, chunk list or sealed encoding alone gives no such proof. No source path is opened by the restore. Older days can receive late records. An independent backup may omit a file only after matching the receipt to its current pair, checking freshness and the full inventory digest, and hashing the immutable file at the named path again. A mismatch keeps the file. This does not authorize removal of any original.

### The restore drill

A restore drill on real-shaped data runs before any operation that could lose data; there is no calendar of drills. The drill restores into a separate deployment and checks every property listed under [restore](#restore); how it runs as a test is in [testing.md](testing.md).
