# Sinex

Sinex captures digital activity as original source material and citable
readings with provenance. People and agents use the same interfaces.
Media curation and analysis are separate applications in the target
architecture, using the public client, not additional daemon domains.

## Design and ownership

[Architecture](docs/architecture.md) and the area pages indexed in
[docs/README.md](docs/README.md) describe intended behavior. CLI/MCP schemas,
the generated catalog and module docs describe the current build. Beads
holds selected obligations, open decisions and evidence. Read the relevant
design and callers; change the owning page when behavior changes.
Unrelated target capabilities are not release prerequisites.

- Materials retain original source bytes or explicit facts about externally
  held bytes. Records locate observations; a reading is an event produced
  by reading a record, with one live reading per record. Derived readings
  have exact, citable provenance. Do not erase source distinctions when
  consolidating.
- Live capture and accepted history go through the same staging, parsing
  and admission. Every event is stored by one admission function. Programs
  outside the daemon send to it only through the NATS ingress and read
  committed changes only from the confirmed NATS stream; clients call the
  public operation table. One writer task owns every durable transaction.
  Understand why these boundaries exist before changing them; not every
  mechanism that grew around them is essential.
- Lifecycle (live, archived and reversible, tombstoned and irreversible) is
  explicit: each move records who made it and moves an event together with
  everything derived from it. Capturing data and showing it are separate;
  every surface applies the same privacy rules and sealing.
  Unknown time stays unknown; record reading order is assigned or checked
  by Sinex, not inferred from producer clocks.
- Keep generic data, admission, lineage and query mechanics in Sinex.
  External applications own application-specific decisions and results,
  using the public client. Do not add a new daemon domain for each workload.
- `sinex-model/query/protocol/commands` own pure types and shared semantics;
  `sinex-schema` owns schema and upgrades; `sinex-store` owns SQL, durable
  state and privacy reads; `sinex-source-core/sources` acquisition and parsing;
  `sinex-transport` NATS; `sinex-derivations` computation; `sinex-sealing`
  sealed payloads and data keys; `sinex-library` the media library;
  `sinex-analysis` pure statistics over derived events; `sinex-macros`
  payload and enum derives; `sinexd` runtime;
  `sinexctl` clients; `sinex-process` child lifetimes; `sinex-session/capture`
  external producers. `nix/` owns service modules and generated catalog.
  `cargo xtask boundaries` enforces crate dependencies.

## Engineering

Use one authoritative representation and mechanism per concept, removing
predecessors and all callers together. Preserve behavior, evidence and useful
domain semantics. Prefer deep abstractions and plain names (see
[docs/vocabulary.md](docs/vocabulary.md)). Code writes only valid states, so
an ordinary open after an interruption needs no repair step. Fix a defect in
its owner rather than introducing repair passes, drift checks, dead-letter
stores, duplicated checkpoints or compatibility layers. Earlier Sinex's
format knowledge and cases are useful when relevant; its control planes and
correction layers are not a template. Do not make fundamental architectural
choices on speculation.

Keep one current stored format with data-preserving numbered upgrades from
the declared schema and named transformations, assigned in landing order.
No duplicate old-format execution path; vendor formats of any age are source
evidence. Original source material is not silently rewritten. Sources read
native outside formats; per-user facts are configuration, vendor facts live
in source declarations. Unknown, incomplete and refused are distinct.

Valid input is not arbitrarily refused or truncated. Use streaming,
continuation and measured resource limits. Pass typed configuration and
`Clock` from main, with one logical-day setting across queries, SQL,
derivations and rendering. No library environment/system-zone defaults.
Rust/rustfmt; module tests in `<module>/tests.rs`, integration tests under
`tests/`. Comments state constraints and reasons, not status or task history.

Use independent expected results through stable interfaces, real PostgreSQL
and NATS for database/transport guarantees, and crash/property tests at actual
boundaries. Do not weaken a failing test to match an implementation, test
irrelevant names or duplicate existing coverage. A test needing its own
database uses `devkit::pg::test_database()`. SQLx checked queries compile
against the current schema; no offline query cache by default.
`docs/testing.md` describes the database contract. Measure representative
paired runs with `cargo xtask bench`: CPU, WAL/bytes per event, memory and
rates. Do not assert wall time in tests or substitute machine tuning for
general architecture.

## Development and delivery

[Development](docs/development.md) owns environment and commands. Enter
`nix develop`. Use `cargo xtask compile -p <crate> --tests` and focused
`cargo xtask test -p <crate> -E 'test(<name>)'` while editing. xtask supplies
the live schema database; `cargo xtask db ensure` prepares it. Devkit uses a
per-user PostgreSQL service or an owned temporary cluster. Regenerate
`nix/catalog.json` from source declarations using the `catalog` operation
or `cargo xtask db exec` with `sinexd admin catalog` when those declarations
change.

Develop coherent changes in an integration checkout, choosing writing
isolation by actual overlap and cost. Read the relevant area, change all
connected callers, tests and docs together, review the combined diff and
run targeted verification. Historical code is consulted when it bears on the
change. Avoid micro-PRs, compulsory per-layer checks, and duplicated status
reports. A campaign can complete several Beads in one delivery.

Branch from `origin/master`; preserve other changes and stage explicit paths.
Commits explain why. Master requires hosted `quick` and `check` on the
combined staged tree; the landing queue (`cargo xtask land --queue`) owns
normal landing. When it runs, do not land by hand. Rebase for actual conflicts,
not ceremony. Retain hooks and protection. Use focused local checks and
hosted comprehensive verification, reproducing failures locally as necessary.
A PR description states the changed behavior, rationale, verification and
remaining limits; include the owning `Task: <id>` when the workflow needs it.
Repair an actually broken default branch.

A runtime task includes deploying the intended revision, normal reads/writes
and completing the actual data operation. For migration/cleanup, recover and
admit the relevant unique originals, revisions and authored data, verify
normal restore/readback and necessary independent backups, then remove
superseded redundant copies in that assignment. Do not keep indefinite
quarantine merely because comparison is unfinished. A conclusively
unavailable source is an explicit residual limit, not an empty success.

## Privacy, shared crates and cloud

The operator decides capture/disclosure scope, privacy, spending, audience
and irreversible deletion/tombstoning. Inspection is read-only; scoped
implementation includes normal delivery, activation and database upgrade.
No private captures, personal identifiers, credentials, private analysis
or session excerpts in public source, fixtures, PRs or task exports.
Fixtures are neutral and synthetic; measurements of live private data stay
private.

Share only common mechanics with polylogue-sinex-common, following its
[dependency guide](https://github.com/Sinity/polylogue-sinex-common#depending-on-this-repository).
Use `cargo xtask link-common [<path>]` locally for connected changes;
unlink before committing Cargo.lock. Qualify both product consumers, land
common first, and deliver changed callers with the exact published pin.
Reuse lock-update branches where appropriate.

Cloud sessions include the common repo and source
`"${CLOUD_PREFIX:-../.cloud}/env.sh"` in command shells when present; otherwise
consult the [shared setup guide](https://github.com/Sinity/polylogue-sinex-common/blob/master/dev/cloud/README.md).
It owns PostgreSQL, TimescaleDB and NATS setup. Preserve resumed work,
use native xtask commands, open a PR without merging from cloud. Host data,
NixOS VM qualification and live activation cannot be claimed from cloud.
