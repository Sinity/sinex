//! Table declarations: the whole current schema, which a fresh database is
//! created with.
//!
//! `core.events` is a hypertable on `id` with daily chunks. Closed chunks are
//! compressed, segmented by source and kind, ordered by `ts_orig, id`, with
//! chunk skipping on `ts_orig` and bloom sparse indexes on `id` and
//! `material_id`. Each event writes only its primary key, `(event_type,
//! ts_orig)`, the commit-order index `(commit_seq, id)` and a block-range index
//! on `(material_id, record_offset)`; per-source, plain-time and per-run
//! questions use those, chunk skipping and the per-source and per-run
//! counters. No DML touches a compressed chunk except tombstone deletion.
//!
//! `compressible_event_time` is added and validated in one statement, because
//! TimescaleDB refuses a separate `VALIDATE CONSTRAINT` on a hypertable with
//! columnstore enabled; the upgrade holds exclusive locks through validation of
//! rowstore and compressed chunks.
use crate::Checks;
use sinex_model::{
    DbCheck, Validation,
    kinds::{Normalization, Search},
};

pub(crate) const SCHEMAS: &[&str] = &[
    "sinex_schema",
    "core",
    "audit",
    "raw",
    "registry",
    "derivation",
    "privacy",
    "event_types",
];

/// Per source: its live events, and the oldest and newest event time and the
/// newest reading time of every event admitted from it. Admission and the
/// lifecycle keep it current in their own transactions, so status reads one
/// row per source instead of counting events.
const SOURCE_COUNTS: &str = "CREATE TABLE core.source_counts (
  source text PRIMARY KEY,
  events bigint NOT NULL CHECK (events >= 0),
  first_event timestamptz,
  last_event timestamptz,
  last_seen timestamptz NOT NULL
)";

/// What a tombstone keeps of a reading: its identity, time and place, never
/// its payload or its key's fields. Kept forever.
const TOMBSTONES: &str = "CREATE TABLE core.event_tombstones (
  event_id uuid PRIMARY KEY,
  source text NOT NULL,
  event_type text NOT NULL,
  ts_orig timestamptz,
  operation_id uuid NOT NULL,
  removed_at timestamptz NOT NULL DEFAULT now(),
  commit_seq bigint,
  original_commit_seq bigint,
  class text,
  ts_quality text,
  ts_precision text,
  ts_until timestamptz,
  reason text,
  material_id uuid,
  record_offset bigint,
  output_index bigint,
  key_hash text
)";

/// The chains an operation archived, and the readings it restored: what a
/// restore or an undo of that operation moves.
const ARCHIVE_CHANGES_RESTORED: &str = "CREATE INDEX archive_changes_restored ON audit.archive_changes (operation_id) WHERE NOT archived";

/// Every change of a material's status at its writer position, so an
/// operation's inverse finds the materials it moved.
fn material_changes(c: &Checks) -> String {
    format!(
        "CREATE TABLE raw.material_changes (
  material_id uuid NOT NULL REFERENCES raw.materials(id),
  commit_seq bigint NOT NULL,
  status text NOT NULL {status},
  operation_id uuid NOT NULL,
  recorded_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (material_id, commit_seq)
)",
        status = c.material_status
    )
}
const MATERIAL_CHANGES_OPERATION: &str =
    "CREATE INDEX material_changes_operation ON raw.material_changes (operation_id)";

/// Every act that changed state, with its computed actor, its scope as given,
/// the counts it moved, where it began and ended in the commit log, and its
/// saved progress while it runs.
fn operations(c: &Checks) -> String {
    format!(
        "CREATE TABLE core.operations (
  id uuid PRIMARY KEY,
  kind text NOT NULL,
  actor text NOT NULL,
  scope jsonb NOT NULL,
  at timestamptz NOT NULL DEFAULT now(),
  start_seq bigint,
  end_seq bigint,
  result text {result},
  counts jsonb NOT NULL DEFAULT '{{}}'::jsonb,
  progress jsonb NOT NULL DEFAULT '{{}}'::jsonb,
  refusals jsonb NOT NULL DEFAULT '[]'::jsonb
)",
        result = c.operation_result
    )
}

/// The derivations whose switch is unfinished, which every dirty-key read
/// checks.
pub(crate) const UNFINISHED_SWITCHES: &str = "CREATE INDEX operations_unfinished_switch
  ON core.operations ((scope->>'derivation'))
  WHERE kind = 'producer_switch' AND result IS NULL AND start_seq IS NOT NULL";

pub(crate) const OPERATION_REQUESTS: &str = "CREATE TABLE core.operation_requests (
  operation_id uuid PRIMARY KEY REFERENCES core.operations(id),
  caller text NOT NULL,
  request_id text NOT NULL,
  input jsonb NOT NULL,
  question jsonb,
  UNIQUE (caller, request_id)
)";

pub(crate) const OPERATION_ROWS: &str = "CREATE TABLE core.operation_rows (
  operation_id uuid NOT NULL REFERENCES core.operation_requests(operation_id),
  ordinal bigint NOT NULL,
  identity text NOT NULL,
  PRIMARY KEY (operation_id, ordinal)
)";

pub(crate) const OWNED_BLOB_RELEASES: &str = "CREATE TABLE raw.owned_blob_releases (
  material_id uuid NOT NULL REFERENCES raw.materials(id),
  record_offset bigint NOT NULL,
  output_index bigint NOT NULL,
  event_type text NOT NULL,
  blob text NOT NULL REFERENCES core.blobs(hash),
  operation_id uuid NOT NULL REFERENCES core.operations(id),
  PRIMARY KEY (material_id, record_offset, output_index, event_type, blob)
)";

/// Live keys keep all digest bits and distinguish their prefixed string forms.
const ENCODE_EQUIVALENCE_KEY: &str = r#"CREATE FUNCTION core.encode_equivalence_key(key text)
RETURNS bytea LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE
    WHEN length(key) = 64 AND key COLLATE "C" ~ '^[0-9a-f]{64}$' THEN decode('00' || key, 'hex')
    WHEN length(key) = 69 AND key COLLATE "C" ~ '^hash:[0-9a-f]{64}$' THEN decode('01' || substr(key, 6), 'hex')
    WHEN length(key) = 71 AND key COLLATE "C" ~ '^sealed:[0-9a-f]{64}$' THEN decode('02' || substr(key, 8), 'hex')
    ELSE decode('03', 'hex') || convert_to(key, 'UTF8')
  END
$$"#;

// Only the live lookup is ordered. The event, archive and producer counter
// retain the declared digest. A bucket per 128 adjacent sequence
// numbers puts a cast on nearby leaves. Pointer keys include the session
// and UTC logged_at string, so use its minute for the same purpose.
// A native journal cursor starts with the sequence ID and hexadecimal
// sequence number. Ignore its last two digits to group 256 neighbours.
// Never derive a bucket from arrival time. Bucket collisions affect
// locality only: the full digest follows. Never project sealed fields.
// The first entry is for inserts. Probe both it and the unprefixed form
// because an earlier head may still win until it leaves the live set.
pub(crate) const LIVE_KEYS: &str = r#"CREATE OR REPLACE FUNCTION core.live_keys(kind text, key text, body jsonb)
RETURNS bytea[] LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT CASE
    WHEN key IS NULL THEN NULL
    WHEN kind = 'terminal.output' AND length(key) = 64 AND key COLLATE "C" ~ '^[0-9a-f]{64}$'
         AND body->>'recording' IS NOT NULL AND body->>'sequence' COLLATE "C" ~ '^[0-9]{1,20}$'
    THEN ARRAY[decode('04', 'hex')
               || substring(sha256(convert_to((body->>'recording') || ':' ||
                    div((body->>'sequence')::numeric, 128)::text, 'UTF8')) FROM 1 FOR 4)
               || decode(key, 'hex'), decode('00' || key, 'hex')]
    WHEN kind IN ('pointer.moved', 'pointer.scrolled')
         AND length(key) = 64 AND key COLLATE "C" ~ '^[0-9a-f]{64}$'
         AND body->>'session' IS NOT NULL AND body->>'logged_at' IS NOT NULL
    THEN ARRAY[decode('04', 'hex')
               || substring(sha256(convert_to((body->>'session') || ':' ||
                    left(body->>'logged_at', 16), 'UTF8')) FROM 1 FOR 4)
               || decode(key, 'hex'), decode('00' || key, 'hex')]
    WHEN kind = 'journal.entry' AND length(key) = 64 AND key COLLATE "C" ~ '^[0-9a-f]{64}$'
         AND body->>'cursor' COLLATE "C" ~ '^s=[0-9a-f]{32};i=[0-9a-f]{1,16};'
    THEN ARRAY[decode('04', 'hex')
               || substring(sha256(convert_to(left(split_part(body->>'cursor', ';', 1)
                    || ';i=' || lpad(substr(split_part(body->>'cursor', ';', 2), 3), 16, '0'), -2), 'UTF8')) FROM 1 FOR 4)
               || decode(key, 'hex'), decode('00' || key, 'hex')]
    ELSE ARRAY[core.encode_equivalence_key(key)]
  END
$$"#;

pub(crate) const DECODE_EQUIVALENCE_KEY: &str = r#"CREATE OR REPLACE FUNCTION core.decode_equivalence_key(key bytea)
RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT CASE get_byte(key, 0)
    WHEN 0 THEN encode(substring(key FROM 2), 'hex')
    WHEN 1 THEN 'hash:' || encode(substring(key FROM 2), 'hex')
    WHEN 2 THEN 'sealed:' || encode(substring(key FROM 2), 'hex')
    WHEN 3 THEN convert_from(substring(key FROM 2), 'UTF8')
    WHEN 4 THEN encode(substring(key FROM 6), 'hex')
  END
$$"#;

/// Stable authentication key for query continuations. This is independent of
/// sealed payload keys and is never granted to the public SQL reader role.
const QUERY_CURSOR_KEY: &str = "CREATE TABLE core.query_cursor_key (
  id boolean PRIMARY KEY CHECK (id),
  secret bytea NOT NULL CHECK (length(secret) = 32)
)";

pub(crate) const MATCHES_KIND: &str = include_str!("matches_kind.sql");

// A null array means no comparison needs event history. STRICT keeps
// Timescale chunk planning off that path. Read all needed hashes together
// so a run of confirmations decompresses each matching batch only once.
pub(crate) const HEAD_HASHES: &str = r#"CREATE OR REPLACE FUNCTION core.head_hashes(ids uuid[])
RETURNS TABLE(id uuid, source text, event_type text, record_hash bytea)
LANGUAGE sql STABLE STRICT AS $$
  SELECT e.id, e.source, e.event_type, e.record_hash
  FROM core.events e WHERE e.id = ANY(ids)
$$"#;

/// One live reading per equivalence key.
const LIVE_EQUIVALENCE: &str = "CREATE TABLE core.live_equivalence (
  source text NOT NULL,
  event_type text NOT NULL,
  equivalence_key bytea NOT NULL,
  event_id uuid NOT NULL,
  reading_order bigint NOT NULL,
  record_hash bytea,
  PRIMARY KEY (source, event_type, equivalence_key)
)";
// Smaller new rows would otherwise fit singly into the remaining space
// of many old pages, logging a full page image for nearly every insert.
pub(crate) const LIVE_HEAD_FILLFACTOR: &str =
    "ALTER TABLE core.live_equivalence SET (fillfactor=99)";
const LIVE_EQUIVALENCE_EVENT: &str =
    "CREATE INDEX live_equivalence_event ON core.live_equivalence (event_id)";

/// Feed pages read events in commit order.
const EVENTS_FEED: &str = "CREATE INDEX events_feed ON core.events (commit_seq,id)";

// Chunk skipping converts finite timestamps to Unix microseconds using
// TimescaleDB's narrower range. NULL passes the CHECK and -infinity is
// below the finite bound.
pub(crate) const COMPRESSIBLE_EVENT_TIME: &str = "CONSTRAINT compressible_event_time
  CHECK (ts_orig <= TIMESTAMPTZ '294247-01-01 23:59:59.999999+00' OR ts_orig = TIMESTAMPTZ 'infinity')";

/// Record locations follow on-disk order: materials are UUIDv7 and record offsets
/// ascend within a material, so a block-range summary finds a record's rows
/// without a B-tree entry per event. Small ranges keep a point lookup to a
/// few pages. Per-source and all-kind time questions read the
/// `(event_type, ts_orig)` ranges, chunk skipping on `ts_orig`, or the source
/// and run counters, so events carry no `(source, ts_orig)`, `(ts_orig)` or
/// per-run index.
const EVENTS_RECORD_LOCATION: &str = "CREATE INDEX events_record_location ON core.events USING brin (material_id, record_offset) WITH (pages_per_range = 32)";

/// Acknowledgment lookups and diagnostics read frames by their requested keys,
/// not all frames.
const FRAMES_BY_MATERIAL: &str = "CREATE INDEX ingress_frames_material ON core.ingress_frames (material_id, number) WHERE material_id IS NOT NULL";
const FRAMES_REFUSED_AT: &str = "CREATE INDEX ingress_frames_refused_at ON core.ingress_frames (received_at) WHERE refusal IS NOT NULL";
const FRAMES_MALFORMED_BY_PRODUCER: &str = "CREATE INDEX ingress_frames_malformed_producer ON core.ingress_frames (producer, number DESC) WHERE refusal IS NOT NULL AND outcome->>'kind' = 'malformed'";

/// Text pieces keep one normalized copy and bound each word vector.
pub(crate) const SEARCH_TEXT: &str = "CREATE TABLE core.search_text (
  event_id uuid NOT NULL,
  part integer NOT NULL DEFAULT 0 CHECK (part >= 0),
  text text NOT NULL,
  trigram boolean NOT NULL DEFAULT false,
  tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', text)) STORED,
  PRIMARY KEY (event_id, part)
)";
pub(crate) const SEARCH_WORDS: &str =
    "CREATE INDEX search_text_tsv ON core.search_text USING gin (tsv)";
// An event with multiple pieces may satisfy a conjunction or phrase
// without any one piece containing the match.
pub(crate) const SEARCH_SPLIT: &str =
    "CREATE INDEX IF NOT EXISTS search_text_split ON core.search_text(event_id) WHERE part > 0";
pub(crate) const SEARCH_TRIGRAM: &str = "CREATE INDEX search_text_trigram ON core.search_text USING gin (text gin_trgm_ops) WHERE trigram";

/// A material staged before any parser recognises it has no parser: its
/// bytes are kept and a later replay assigns one. A parser and its version
/// are given together or not at all.
const PARSER_COLUMNS: &str = "  parser text,\n  parser_version integer,";
const PARSER_WITH_VERSION: &str =
    "CONSTRAINT parser_with_version CHECK ((parser IS NULL) = (parser_version IS NULL))";

/// The private materialized signal state per host; events hold the
/// rules and deliveries.
const SIGNAL_CHECKPOINTS: &str = "CREATE TABLE core.signal_checkpoints (
  host text PRIMARY KEY,
  revision bigint NOT NULL CHECK (revision >= 1),
  state jsonb NOT NULL CHECK (jsonb_typeof(state) = 'object')
)";

/// The database's secret, from which its store identity and signal
/// occurrence identities are derived.
const STORE_SECRET: &str = "CREATE TABLE core.store_secret (
  id boolean PRIMARY KEY CHECK (id),
  secret bytea NOT NULL CHECK (length(secret)=32)
)";
const STORE_SECRET_INIT: &str = "INSERT INTO core.store_secret(id,secret) VALUES(true,decode(replace(gen_random_uuid()::text || gen_random_uuid()::text,'-',''),'hex'))";

pub(crate) fn tables(c: &Checks) -> Vec<String> {
    let kind_columns = kind_columns();
    let event_columns = format!(
        "id uuid NOT NULL,
  event_type text NOT NULL,
  source text NOT NULL,
  run_id uuid NOT NULL,
  material_id uuid,
  record_offset bigint,
  output_index bigint NOT NULL DEFAULT 0,
  ts_orig timestamptz,
  ts_quality text NOT NULL {time_quality},
  ts_precision text,
  ts_until timestamptz,
  ts_coided timestamptz GENERATED ALWAYS AS (uuid_extract_timestamp(id)) STORED,
  ts_persisted timestamptz NOT NULL DEFAULT now(),
  commit_seq bigint NOT NULL,
  payload jsonb NOT NULL,
  equivalence_key text,
  reading_order bigint NOT NULL,
  record_hash bytea NOT NULL,
  record_state text NOT NULL DEFAULT 'present' {record_state},
  class text NOT NULL DEFAULT 'open' {class},
  {kind_columns},
  {material_location},
  CONSTRAINT id_is_uuidv7 CHECK (uuid_extract_version(id) = 7),
  CONSTRAINT time_pair CHECK ((ts_orig IS NULL) = (ts_quality = 'unknown')),
  {COMPRESSIBLE_EVENT_TIME},
  CONSTRAINT record_offset_in_range CHECK (record_offset IS NULL OR record_offset >= 0),
  CONSTRAINT output_index_in_range CHECK (output_index >= 0),
  CONSTRAINT payload_object CHECK (jsonb_typeof(payload) = 'object'),
  CONSTRAINT hash_length CHECK (length(record_hash) = 32)",
        time_quality = c.time_quality,
        record_state = c.record_state,
        class = c.class,
        material_location = crate::parent_blocks::MATERIAL_LOCATION,
    );
    let mut tables=vec![
        SIGNAL_CHECKPOINTS.into(),
        ENCODE_EQUIVALENCE_KEY.into(),
        DECODE_EQUIVALENCE_KEY.into(),
        LIVE_KEYS.into(),
        MATCHES_KIND.into(),
        // Events. No foreign key points into a hypertable.
        format!("CREATE TABLE core.events (\n  {event_columns},\n  PRIMARY KEY (id)\n)"),
        // One live reading per record location, event type and output number.
        "CREATE TABLE core.live_locations (
  material_id uuid NOT NULL,
  record_offset bigint NOT NULL,
  event_type text NOT NULL,
  output_index bigint NOT NULL,
  event_id uuid NOT NULL,
  reading_order bigint NOT NULL,
  record_hash bytea NOT NULL,
  CONSTRAINT output_index_in_range CHECK (output_index >= 0),
  PRIMARY KEY (material_id, record_offset, event_type, output_index)
)".into(),
        HEAD_HASHES.into(),
        LIVE_EQUIVALENCE.into(),
        LIVE_HEAD_FILLFACTOR.into(),
        // Found by event: removal of live readings, and readings at a location.
        LIVE_EQUIVALENCE_EVENT.into(),
        "CREATE INDEX live_locations_event ON core.live_locations (event_id)".into(),
        TOMBSTONES.into(),
        // A sequence's final replay transaction records its receipt here.
        // Unfinished ranges use the operation's progress.
        "CREATE TABLE core.replayed_sequences (
  operation_id uuid NOT NULL,
  first_part uuid NOT NULL,
  completed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (operation_id, first_part)
)".into(),
        // The writer's counters. One writer, so a row update allocates a range.
        "CREATE TABLE core.counters (name text PRIMARY KEY, value bigint NOT NULL)".into(),
        "INSERT INTO core.counters (name, value) VALUES ('commit_seq', 0), ('tombstoned', 0)".into(),
        QUERY_CURSOR_KEY.into(),
        crate::query_cursors::KEY_INIT.into(),
        crate::query_cursors::INIT.into(),
        SOURCE_COUNTS.into(),
        CONSUMER_POSITIONS.into(),
        // Frames outside producers sent over the NATS ingress and what Sinex
        // did with each, written by admission with the frame's events, so a
        // producer can ask what Sinex holds and a redelivered frame is answered
        // from here instead of admitted twice. `number` orders a producer's
        // pages of its registered materials.
        "CREATE TABLE core.ingress_frames (
  number bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
  producer text NOT NULL,
  frame text NOT NULL,
  material_id uuid,
  admitted uuid[] NOT NULL DEFAULT '{}',
  outcome jsonb NOT NULL,
  refusal text,
  commit_seq bigint,
  received_at timestamptz NOT NULL DEFAULT now(),
  family text,
  write_kind_prefixes text[],
  PRIMARY KEY (producer, frame)
)".into(),
        FRAMES_BY_MATERIAL.into(),
        FRAMES_REFUSED_AT.into(),
        crate::coverage_hours::FRAMES_BY_SOURCE.into(),
        FRAMES_MALFORMED_BY_PRODUCER.into(),
        // The unique pair also serves as-of reads: with event_id fixed,
        // a backward scan finds the last change at or before the cut.
        format!("CREATE TABLE audit.archive_changes (
  change_seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id uuid NOT NULL,
  commit_seq bigint NOT NULL,
  archived boolean NOT NULL,
  reason text NOT NULL {archive_change_reason},
  replaced_by uuid,
  operation_id uuid,
  recorded_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (event_id, commit_seq),
  CHECK (archived = (reason <> 'restore'))
)", archive_change_reason = c.archive_change_reason),
        crate::lifecycle::ARCHIVE_OPERATION.into(),
        ARCHIVE_CHANGES_RESTORED.into(),
        EVENTS_FEED.into(),
        "CREATE INDEX archive_changes_feed ON audit.archive_changes (commit_seq,change_seq,event_id)".into(),
        "CREATE INDEX tombstones_feed ON core.event_tombstones (commit_seq,event_id)".into(),
        "CREATE INDEX tombstones_original_position ON core.event_tombstones (original_commit_seq)".into(),
        PRODUCER_ORDERS.into(),
        BLOB_SEGMENTS.into(),
        BLOB_EXTENTS.into(),
        BLOB_EXTENTS_DELETING.into(),
        "CREATE TABLE core.blobs (
  hash text PRIMARY KEY CHECK (hash ~ '^blake3:[0-9a-f]{64}$'),
  size bigint NOT NULL CHECK (size >= 0),
  -- Segment extents are synced before this row and its citations commit.
  -- `deleting` records a tombstone's unshared bytes before their extents are
  -- punched; writer startup finishes that work before admitting new
  -- references. `removed` keeps the name of bytes no longer held.
  status text NOT NULL CHECK (status IN ('present', 'deleting', 'removed')),
  registered_at timestamptz NOT NULL DEFAULT now()
)".into(),
        BLOBS_DELETING.into(),
        // Stored bytes an event owns beyond its material (a library file
        // kept by the scan): tombstoning the event removes them once nothing
        // else refers to them. No foreign key into the events hypertable.
        "CREATE TABLE core.event_blobs (
  event_id uuid NOT NULL,
  blob text NOT NULL REFERENCES core.blobs(hash),
  PRIMARY KEY (event_id, blob)
)".into(),
        "CREATE INDEX event_blobs_blob ON core.event_blobs (blob)".into(),
        "CREATE TABLE raw.inputs (
  id uuid PRIMARY KEY,
  binding text NOT NULL,
  kind text NOT NULL,
  locator text NOT NULL,
  host text NOT NULL,
  UNIQUE (binding, locator, host)
)".into(),
        // One row per look that found a change; unchanged looks advance a counter.
        "CREATE TABLE raw.observations (
  id uuid PRIMARY KEY,
  input_id uuid NOT NULL REFERENCES raw.inputs(id),
  observed_at timestamptz NOT NULL,
  size numeric,
  mtime_ns numeric,
  ctime_ns numeric,
  inode numeric,
  device numeric,
  unavailable text,
  unchanged_looks bigint NOT NULL DEFAULT 0,
  last_looked_at timestamptz NOT NULL
)".into(),
        "CREATE INDEX observations_input ON raw.observations (input_id, observed_at)".into(),
        "CREATE TABLE raw.revisions (
  id uuid PRIMARY KEY,
  input_id uuid NOT NULL REFERENCES raw.inputs(id),
  previous_id uuid REFERENCES raw.revisions(id),
  kind text NOT NULL CHECK (kind IN ('appended', 'rewritten', 'replaced', 'truncated', 'snapshot')),
  started_at timestamptz NOT NULL DEFAULT now()
)".into(),
        REVISIONS_BY_INPUT.into(),
        format!("CREATE TABLE raw.materials (
  id uuid PRIMARY KEY,
  input_id uuid REFERENCES raw.inputs(id),
  revision_id uuid REFERENCES raw.revisions(id),
  part_index integer NOT NULL DEFAULT 0,
  previous_part_id uuid REFERENCES raw.materials(id),
  blob text NOT NULL REFERENCES core.blobs(hash),
  length bigint NOT NULL CHECK (length >= 0),
  manifest jsonb NOT NULL,
{parser_columns}
  {parser_with_version}
)", parser_columns = PARSER_COLUMNS,
    parser_with_version = PARSER_WITH_VERSION),
        "CREATE INDEX materials_input ON raw.materials (input_id, part_index)".into(),
        crate::lifecycle::MATERIALS_BLOB.into(),
        material_changes(c),
        MATERIAL_CHANGES_OPERATION.into(),
        // One row per record a parser could not read; the bytes stay in the
        // material, so a retry is a replay of exactly those bytes.
        "CREATE TABLE raw.failures (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  material_id uuid NOT NULL REFERENCES raw.materials(id),
  record_offset bigint NOT NULL,
  reason text NOT NULL,
  run_id uuid NOT NULL,
  failed_at timestamptz NOT NULL DEFAULT now()
)".into(),
        BINDINGS.into(),
        BINDINGS_KEY.into(),
        WAITING_HISTORIES.into(),
        "CREATE TABLE raw.positions (
  binding text PRIMARY KEY,
  cursor jsonb NOT NULL,
  carry jsonb NOT NULL,
  committed_seq bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
)".into(),
        // The latest memory a reader saved with its cursor at the end of
        // `material`: a restart loads it and reads only the parts after it.
        // Replaced in the transaction that saves the cursor.
        "CREATE TABLE raw.reader_memory (
  binding text PRIMARY KEY,
  material_id uuid NOT NULL REFERENCES raw.materials(id),
  memory bytea NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
)".into(),
        "CREATE TABLE core.manifests (
  id uuid PRIMARY KEY,
  name text NOT NULL,
  kind text NOT NULL CHECK (kind IN ('source', 'derivation', 'producer', 'capture_node', 'api')),
  version text NOT NULL,
  build text NOT NULL,
  emits text[] NOT NULL DEFAULT '{}',
  reads text[] NOT NULL DEFAULT '{}',
  UNIQUE (name, version, build)
)".into(),
        "CREATE TABLE core.runs (
  id uuid PRIMARY KEY,
  manifest_id uuid REFERENCES core.manifests(id),
  name text NOT NULL,
  host text NOT NULL,
  started_at timestamptz NOT NULL DEFAULT now(),
  ended_at timestamptz,
  -- The newest privacy rule row in force when the run's events were admitted.
  privacy_rules_seq bigint,
  -- How many of the run's events are stored, kept by admission and
  -- tombstoning.
  events bigint NOT NULL DEFAULT 0
)".into(),
        operations(c),
        UNFINISHED_SWITCHES.into(),
        OPERATION_REQUESTS.into(),
        OPERATION_ROWS.into(),
        OWNED_BLOB_RELEASES.into(),
        KIND_PREFIXES.into(),
        kind_declarations(),
        REPLAY_REFUSALS.into(),
        KIND_IMMUTABILITY.into(),
        crate::source_expectations::sources(),
        "CREATE TABLE registry.derivations (
  name text PRIMARY KEY,
  kind text NOT NULL CHECK (kind IN ('per_event', 'keyed')),
  version bigint NOT NULL,
  inputs text[] NOT NULL,
  outputs text[] NOT NULL
)".into(),
        // Keys a keyed derivation must recompute, marked by admission.
        "CREATE TABLE derivation.dirty (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  first_dirty_seq bigint NOT NULL,
  last_dirty_seq bigint NOT NULL,
  PRIMARY KEY (derivation, key)
)".into(),
        DERIVATION_REFUSALS.into(),
        DERIVATION_REFUSALS_LATEST.into(),
        DERIVATION_REFUSALS_INPUT.into(),
        DERIVATION_OUTPUTS.into(),
        "CREATE INDEX outputs_event ON derivation.outputs (event_id)".into(),
        WAITING.into(),
        WAITING_DUE.into(),
        DERIVATION_INPUTS.into(),
        DERIVATION_INPUTS_EVENT.into(),
        DERIVATION_ERASED_KEYS.into(),
        DERIVATION_READS.into(),
        DERIVATION_READS_KEY.into(),
        DERIVATION_READS_SPAN.into(),
        DERIVATION_READS_UNKNOWN_TIME.into(),
        // A comparison: what a recompute of a derivation would change,
        // computed without writing outputs, kept so a version change can be
        // judged before it is applied.
        "CREATE TABLE derivation.comparisons (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  derivation text NOT NULL,
  version bigint NOT NULL,
  range_from timestamptz,
  range_until timestamptz,
  made_at timestamptz NOT NULL DEFAULT now(),
  keys bigint NOT NULL,
  unchanged bigint NOT NULL,
  added bigint NOT NULL,
  changed bigint NOT NULL,
  removed bigint NOT NULL,
  examples jsonb NOT NULL,
  context jsonb NOT NULL DEFAULT '{}'::jsonb
)".into(),
        // Privacy rules: insert-only. A change is a new row with the same name;
        // a removal is a row with `ended`. The newest row per name is in force;
        // `seq` orders the history, and each admitted run records the newest
        // `seq` it was admitted under.
        format!("CREATE TABLE privacy.rules (
  seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  id uuid NOT NULL UNIQUE,
  name text NOT NULL,
  source text NOT NULL,
  event_type text,
  field text CHECK (field IS NULL OR field LIKE '/%'),
  matcher text NOT NULL CHECK (matcher IN ('all', 'pattern', 'terms', 'luhn', 'iban')),
  matcher_arg text,
  class text NOT NULL {class},
  action text NOT NULL CHECK (action IN ('classify', 'mask', 'hash', 'drop_field')),
  author text NOT NULL,
  written_at timestamptz NOT NULL DEFAULT now(),
  ended boolean NOT NULL DEFAULT false
)", class = c.class),
        "CREATE INDEX rules_name ON privacy.rules (name, seq DESC)".into(),
        // A source's minimum class, set by the operator; newest row wins.
        format!("CREATE TABLE privacy.source_classes (
  seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  source text NOT NULL,
  class text NOT NULL {class},
  author text NOT NULL,
  written_at timestamptz NOT NULL DEFAULT now()
)", class = c.class),
        // The key that makes hashed values join without revealing them.
        "CREATE TABLE privacy.settings (
  id boolean PRIMARY KEY CHECK (id),
  hash_key bytea NOT NULL CHECK (length(hash_key) = 32)
)".into(),
        // A sealed material's data key, wrapped with the class key's public half.
        "CREATE TABLE privacy.data_keys (
  material_id uuid PRIMARY KEY,
  key_ref text NOT NULL UNIQUE,
  class text NOT NULL,
  wrapped_key bytea NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
)".into(),
        SEARCH_TEXT.into(),
        SEARCH_WORDS.into(),
        SEARCH_TRIGRAM.into(),
        SEARCH_SPLIT.into(),
        // Admission's declared layout for checked SQL and logical restore.
        // The writer clones it into its session's temporary schema; batch
        // payloads never enter this shared template.
        format!("CREATE UNLOGGED TABLE core.admission_stage (
  ord bigint PRIMARY KEY CHECK (ord >= 0),
  id uuid NOT NULL,
  event_type text NOT NULL,
  source text NOT NULL,
  material_id uuid,
  record_offset bigint,
  output_index bigint NOT NULL CHECK (output_index >= 0),
  parents uuid[],
  ts_orig timestamptz,
  ts_quality text NOT NULL,
  ts_precision text,
  ts_until timestamptz,
  payload jsonb NOT NULL,
  equivalence_key text,
  replace_rule text NOT NULL,
  reading_order bigint NOT NULL,
  record_hash bytea NOT NULL,
  record_state text NOT NULL,
  class text NOT NULL,
  {kind_columns},
  {staged_origin}
)", kind_columns = kind_columns, staged_origin = crate::parent_blocks::STAGED_ORIGIN),
    ];
    for statement in &mut tables {
        crate::source_declarations::fresh(statement);
    }
    tables.push(crate::source_declarations::TABLE.into());
    tables.extend(crate::parent_blocks::declarations());
    tables.push(crate::library_copy_fields::TABLE.into());
    tables.extend([
        crate::live_intervals::INTERVAL_END.into(),
        crate::live_intervals::TABLE.into(),
        crate::status_readings::COVERAGE_TABLE.into(),
        crate::status_readings::FUSION_READINGS.into(),
        crate::status_readings::FUSION_COUNTS.into(),
        crate::coverage_hours::TABLE.into(),
    ]);
    tables.extend(crate::backups::tables());
    tables.extend(crate::blob_chunks::tables());
    tables.extend(crate::vectors::tables());
    tables.extend([STORE_SECRET.into(), STORE_SECRET_INIT.into()]);
    tables
}

/// Hypertables, indexes and guards. Events are partitioned by `id` (UUIDv7, so
/// chunks follow ID creation time) with chunk skipping on `ts_orig`, because
/// `ts_orig` can be unknown and historical imports put old times in new chunks.
pub(crate) fn after_tables() -> Vec<String> {
    let mut out = vec![archive_history_function().into(), event_guard().into()];
    out.extend(
        crate::library_copy_fields::INDEXES
            .iter()
            .chain(crate::live_intervals::INDEXES)
            .chain([&crate::live_intervals::STARTED_INDEX])
            .chain(crate::status_readings::COVERAGE_INDEXES)
            .chain([&crate::coverage_hours::BY_KIND])
            .map(|sql| (*sql).into()),
    );
    out.extend(crate::query_cursors::triggers());
    out.extend(crate::source_declarations::hooks());
    out.extend(crate::backups::hooks());
    out.extend(crate::blob_chunks::hooks());
    out.push(crate::tombstone_history::COMPLETE.into());
    for table in ["core.events"] {
        for template in [
            "SELECT create_hypertable('$T', by_range('id', INTERVAL '1 day'), create_default_indexes => false)",
            "CREATE INDEX ON $T (event_type, ts_orig)",
            EVENTS_RECORD_LOCATION,
            "CREATE TRIGGER event_guard BEFORE UPDATE OR DELETE ON $T FOR EACH ROW EXECUTE FUNCTION core.event_guard()",
            "ALTER TABLE $T SET (timescaledb.compress, timescaledb.compress_segmentby = 'source, event_type', timescaledb.compress_orderby = 'ts_orig, id')",
            "SELECT enable_chunk_skipping('$T', 'ts_orig')",
            EVENTS_COMMIT_SEQ_SKIPPING,
            "SELECT add_compression_policy('$T', INTERVAL '7 days')",
        ] {
            out.push(template.replace("$T", table));
        }
    }
    out.push(crate::sparse_indexes::configuration());
    out.extend(
        crate::parent_blocks::ORIGIN_GUARDS
            .iter()
            .map(|s| (*s).into()),
    );
    out
}

fn archive_history_function() -> &'static str {
    "CREATE FUNCTION audit.is_archived_at(target_event uuid, at_seq bigint) RETURNS boolean LANGUAGE SQL STABLE PARALLEL SAFE AS $$
SELECT coalesce((SELECT archived FROM audit.archive_changes
  WHERE event_id = target_event AND commit_seq <= at_seq ORDER BY commit_seq DESC LIMIT 1), false)
$$"
}

fn event_guard() -> &'static str {
    "CREATE OR REPLACE FUNCTION core.event_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' THEN
    RAISE EXCEPTION 'event rows are immutable' USING ERRCODE = '23514';
  END IF;
  IF TG_OP = 'DELETE' AND nullif(current_setting('sinex.tombstone_operation', true), '') IS NULL THEN
    RAISE EXCEPTION 'events are deleted only by a tombstone' USING ERRCODE = '23514';
  END IF;
  RETURN OLD;
END $$"
}

const KIND_PREFIXES: &str = "CREATE TABLE registry.kind_prefixes (
  prefix text PRIMARY KEY,
  declaring_producer text NOT NULL
)";

fn kind_declarations() -> String {
    format!(
        "CREATE TABLE registry.event_types (
  name text NOT NULL,
  version bigint NOT NULL CHECK (version > 0),
  declaring_producer text NOT NULL,
  payload_schema jsonb,
  normalization text NOT NULL {normalization},
  key_rule jsonb NOT NULL,
  replace_rule text,
  time_rule jsonb NOT NULL,
  field_hints jsonb NOT NULL,
  removed_rule jsonb NOT NULL,
  keep_known text[] NOT NULL,
  owned_blobs jsonb NOT NULL,
  search text NOT NULL {search},
  recall_class text {recall_class},
  definition_hash text NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (name, version)
)",
        normalization = Normalization::check("normalization"),
        recall_class = sinex_model::event_types::RecallClass::check("recall_class"),
        search = Search::check("search")
    )
}

/// Registration reads an input's current revision on every batch it
/// registers.
const REVISIONS_BY_INPUT: &str = "CREATE INDEX IF NOT EXISTS revisions_input_latest ON raw.revisions (input_id, started_at DESC, id DESC)";

/// Per-event derivations read events after a commit position; compressed
/// chunks keep no B-tree, so their commit-position ranges exclude the chunks
/// wholly before it.
const EVENTS_COMMIT_SEQ_SKIPPING: &str =
    "SELECT enable_chunk_skipping('core.events', 'commit_seq', if_not_exists => true)";

/// How far each reader of the commit order has read: the confirmed-stream
/// publisher (`publisher/<stream instance>`), the read models (`read.<name>`)
/// and the per-event derivations (`derivation/<name>`). Each commits its row
/// with the work it covers. A derivation's row also keeps the largest reading
/// order of the outputs it has admitted, which outlives a reset of its
/// position at a version switch. A per-event derivation also keeps the last
/// input it covered within `commit_seq` (`after_event`): one restore gives
/// every restored reading the same position, so a page or writer batch can
/// end inside it. `NULL` covers the whole position.
const CONSUMER_POSITIONS: &str = "CREATE TABLE core.consumer_positions (
  consumer text PRIMARY KEY,
  commit_seq bigint NOT NULL,
  reading_order bigint NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT now(),
  after_event uuid
)";

const REPLAY_REFUSALS: &str = "CREATE TABLE core.replay_refusals (
  operation_id uuid NOT NULL REFERENCES core.operations(id),
  material_id uuid NOT NULL,
  refusal jsonb NOT NULL,
  PRIMARY KEY (operation_id, material_id)
)";

pub(crate) const KIND_IMMUTABILITY: &str = "CREATE FUNCTION registry.keep_definition() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'kind definitions and declaring producers are immutable'; END $$;
CREATE TRIGGER keep_definition BEFORE UPDATE OR DELETE ON registry.event_types FOR EACH ROW EXECUTE FUNCTION registry.keep_definition();
CREATE TRIGGER keep_declaring_producer BEFORE UPDATE OR DELETE ON registry.kind_prefixes FOR EACH ROW EXECUTE FUNCTION registry.keep_definition()";

fn kind_columns() -> String {
    format!(
        "kind_version bigint NOT NULL DEFAULT 1 CHECK (kind_version > 0),
  validation text NOT NULL DEFAULT '{}' {}",
        Validation::Unvalidated.as_db(),
        Validation::check("validation")
    )
}

const BLOB_SEGMENTS: &str = "CREATE TABLE core.blob_segments (
  segment text PRIMARY KEY,
  committed_end bigint NOT NULL CHECK (committed_end >= 0),
  storage text NOT NULL DEFAULT 'present' CHECK (storage IN ('present','retiring','removed'))
)";
const BLOB_EXTENTS: &str = "CREATE TABLE core.blob_extents (
  hash text PRIMARY KEY CHECK (hash ~ '^blake3:[0-9a-f]{64}$'),
  descriptor bytea NOT NULL,
  deleting boolean NOT NULL DEFAULT false,
  segment text NOT NULL DEFAULT 'segments/current.hb'
)";
pub(crate) const BLOB_EXTENTS_DELETING: &str =
    "CREATE INDEX IF NOT EXISTS blob_extents_deleting ON core.blob_extents (hash) WHERE deleting";
pub(crate) const BLOBS_DELETING: &str =
    "CREATE INDEX IF NOT EXISTS blobs_deleting ON core.blobs (hash) WHERE status = 'deleting'";

/// The writer's order counters keep digests rather than source record keys.
const PRODUCER_ORDERS: &str = "CREATE TABLE core.producer_orders (
  source text NOT NULL,
  event_type text NOT NULL,
  key_hash bytea NOT NULL CHECK (octet_length(key_hash) = 32),
  reading_order bigint NOT NULL,
  PRIMARY KEY (source, event_type, key_hash)
)";

/// Pending keys and the keys that woke them, before keys recorded their
/// reads; for historical upgrades.
pub(crate) const WAITING_WITH_WAKERS: &str = "CREATE TABLE derivation.waiting (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  since timestamptz NOT NULL DEFAULT now(),
  refresh_at timestamptz,
  woken_by jsonb,
  PRIMARY KEY (derivation, key)
)";
pub(crate) const WAITING_ANY_INPUT: &str =
    "CREATE INDEX waiting_any_input ON derivation.waiting (derivation) WHERE woken_by IS NULL";
pub(crate) const WAITING_WOKEN_BY: &str = "CREATE INDEX waiting_woken_by ON derivation.waiting (derivation, woken_by) WHERE woken_by IS NOT NULL";
pub(crate) const WAITING_REFRESH: &str = "CREATE INDEX waiting_refresh ON derivation.waiting (derivation, refresh_at) WHERE woken_by IS NOT NULL AND refresh_at IS NOT NULL";
/// A key's exact output selections. Membership outlives a key's selection
/// and a reading's visibility, so membership history survives.
pub(crate) const DERIVATION_OUTPUTS: &str = "CREATE TABLE derivation.outputs (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  event_id uuid NOT NULL,
  selected boolean,
  PRIMARY KEY (derivation, key, event_id)
)";

/// Keys whose result may still change without new input (an open interval,
/// a provisional window), recomputed at their deadline when they have one.
/// Inputs that change them mark them through their recorded reads.
pub(crate) const WAITING: &str = "CREATE TABLE derivation.waiting (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  since timestamptz NOT NULL DEFAULT now(),
  refresh_at timestamptz,
  PRIMARY KEY (derivation, key)
)";
pub(crate) const WAITING_DUE: &str = "CREATE INDEX waiting_due ON derivation.waiting (derivation, refresh_at) WHERE refresh_at IS NOT NULL";

/// The spans each key of a keyed derivation read, replaced with its outputs.
/// A changed event of `event_type` whose payload contains `narrowing` marks
/// the key when its time lies in `span`, or, for a read by overlap, when the
/// time it reaches meets `span`. A null span is a read of unknown times.
pub(crate) const DERIVATION_READS: &str = "CREATE TABLE derivation.reads (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  event_type text NOT NULL,
  narrowing jsonb NOT NULL,
  span tstzrange,
  overlap boolean NOT NULL
)";
pub(crate) const DERIVATION_READS_KEY: &str =
    "CREATE INDEX reads_key ON derivation.reads (derivation, key)";
pub(crate) const DERIVATION_READS_SPAN: &str = "CREATE INDEX reads_span ON derivation.reads USING gist (event_type, span) WHERE span IS NOT NULL";
pub(crate) const DERIVATION_READS_UNKNOWN_TIME: &str =
    "CREATE INDEX reads_unknown_time ON derivation.reads (event_type) WHERE span IS NULL";

/// For keys whose shape declares it: the events their key function names
/// them for, so the key is read by event ID. Rows outlive archival; readers
/// keep the live ones. There is one row per input, so the key is stored as
/// the MD5 of its text, a third of the size of a typical key: about 140
/// bytes per input with its index entry, before page overhead.
pub(crate) const DERIVATION_INPUTS: &str = "CREATE TABLE derivation.inputs (
  derivation text NOT NULL,
  key_hash uuid NOT NULL,
  event_id uuid NOT NULL,
  PRIMARY KEY (derivation, key_hash, event_id)
)";

/// The last position at which a tombstone erased an output of a key. The
/// erasure removes the key's membership rows, which hold the key; this keeps
/// only a digest of it, so a replacement planned before the erasure is still
/// found stale.
pub(crate) const DERIVATION_ERASED_KEYS: &str = "CREATE TABLE derivation.erased_keys (
  derivation text NOT NULL,
  key_hash uuid NOT NULL,
  erased_seq bigint NOT NULL,
  PRIMARY KEY (derivation, key_hash)
)";

/// A tombstone removes the memberships of the erased events.
pub(crate) const DERIVATION_INPUTS_EVENT: &str =
    "CREATE INDEX inputs_event ON derivation.inputs (event_id)";

/// Current terminal input failures, committed with derivation progress. Native
/// key values and per-event IDs have distinct tagged input identities.
pub(crate) const DERIVATION_REFUSALS: &str = "CREATE TABLE derivation.refusals (
  derivation text NOT NULL,
  input jsonb NOT NULL,
  input_seq bigint NOT NULL CHECK (input_seq >= 0),
  reason text NOT NULL,
  run_id uuid NOT NULL REFERENCES core.runs(id),
  refused_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (derivation, input)
)";

/// A status read seeks one current diagnosis for each producer.
pub(crate) const DERIVATION_REFUSALS_LATEST: &str =
    "CREATE INDEX refusals_latest ON derivation.refusals(derivation,refused_at DESC,input)";

/// Lifecycle changes remove diagnoses for precisely the archived input IDs.
pub(crate) const DERIVATION_REFUSALS_INPUT: &str =
    "CREATE INDEX refusals_input ON derivation.refusals((input->>'input')) WHERE input ? 'input'";

/// Each binding's source and the settings it is read with, so a replay reads
/// its materials exactly as the capture did, and when the binding was first
/// recorded: the earliest of a source's bindings on a host is when Sinex began
/// following that source there.
pub(crate) const BINDINGS: &str = "CREATE TABLE raw.bindings (
  binding text PRIMARY KEY,
  source text NOT NULL,
  input text NOT NULL,
  settings jsonb NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  found_at timestamptz NOT NULL DEFAULT now(),
  key_input text,
  part text
)";

/// One stored binding per key: source, host, resolved input and part. A
/// binding Sinex names itself has no key.
pub(crate) const BINDINGS_KEY: &str = "CREATE UNIQUE INDEX bindings_key ON raw.bindings
  (source, (settings->>'host'), key_input, part) NULLS NOT DISTINCT
  WHERE key_input IS NOT NULL";

/// The bytes a newly found input already held, waiting to be accepted: how
/// many there were, and either the cursor from which the binding follows only
/// what is written later, or why its format cannot make that cut.
pub(crate) const WAITING_HISTORIES: &str = "CREATE TABLE raw.waiting_histories (
  binding text PRIMARY KEY REFERENCES raw.bindings(binding),
  existing_bytes bigint NOT NULL CHECK (existing_bytes >= 0),
  follow_from jsonb,
  reason text,
  found_at timestamptz NOT NULL DEFAULT now(),
  CHECK ((follow_from IS NULL) <> (reason IS NULL))
)";
