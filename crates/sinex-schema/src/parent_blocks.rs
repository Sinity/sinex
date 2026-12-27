//! Ordered parent lists share immutable blocks. A reading's slots preserve
//! the order and repetitions, and indexes on the blocks serve membership.
//!
//! `core.parent_block` holds the members, `core.event_parent_block` the
//! child's block IDs by slot; both are ordinary tables, so walks in either
//! direction never read compressed events. A list ends a block after 2,048
//! IDs at most; after 256 IDs it may end earlier at a boundary chosen from the
//! current UUID, so inserting an early observation can leave later blocks
//! unchanged. The hash index finds sharing candidates, and the writer compares
//! the whole ordered array, repeats included, before reusing a block.
//! Reconstruction concatenates members in slot order; the membership index
//! finds blocks containing a parent and the reverse index their children.
//!
//! Admission writes the list before its event. An insert guard requires the
//! first slot for every derived event, and a deferred guard on that slot
//! requires a derived child at commit. Source observations need only the
//! material and record offset pair.
//!
//! The `ordered_parent_blocks` upgrade checks each list against the distinct
//! edges before retiring both older representations, keeps the distinct
//! parents of older tombstones in UUID order, and rolls back on any
//! disagreement. PostgreSQL keeps bytes of the dropped column in old tuples
//! until it rewrites them; logical backups omit it.

pub(crate) const MATERIAL_LOCATION: &str =
    "CONSTRAINT one_origin CHECK ((material_id IS NULL) = (record_offset IS NULL))";

pub(crate) const STAGED_ORIGIN: &str = "CONSTRAINT one_origin CHECK (
    (material_id IS NOT NULL AND record_offset IS NOT NULL AND parents IS NULL)
    OR (material_id IS NULL AND record_offset IS NULL AND parents IS NOT NULL AND cardinality(parents) > 0)
)";

const BLOCKS: &[&str] = &[
    "CREATE TABLE core.parent_block (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  members uuid[] NOT NULL CHECK (cardinality(members) BETWEEN 1 AND 2048)
)",
    "CREATE INDEX parent_block_exact ON core.parent_block USING hash (members)",
    "CREATE INDEX parent_block_members ON core.parent_block USING gin (members)",
    // A child is either an event or its tombstone. The block is shared.
    "CREATE TABLE core.event_parent_block (
  child uuid NOT NULL,
  slot integer NOT NULL CHECK (slot >= 0),
  block bigint NOT NULL REFERENCES core.parent_block(id),
  PRIMARY KEY (child, slot)
)",
    "CREATE INDEX event_parent_block_reverse ON core.event_parent_block (block) INCLUDE (child)",
];

const STORE: &str = "CREATE FUNCTION core.store_event_parents(event uuid, ids uuid[])
RETURNS void LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  total integer := cardinality(ids);
  first integer := array_lower(ids, 1);
  last integer := array_upper(ids, 1);
  at bigint := first::bigint - 1;
  block_slot integer := 0;
  member uuid;
  part uuid[];
  block_id bigint;
BEGIN
  IF event IS NULL OR ids IS NULL OR total = 0 OR array_ndims(ids) <> 1 THEN
    RAISE EXCEPTION 'one_origin: expected a nonempty one-dimensional list of parents'
      USING ERRCODE = '23514', CONSTRAINT = 'one_origin';
  END IF;

  -- Read the toasted input once before repeatedly slicing it. A boundary
  -- depends on the UUID so a local edit can share the following blocks.
  ids := ids || '{}'::uuid[];
  FOREACH member IN ARRAY ids LOOP
    IF member IS NULL OR member = event THEN
      RAISE EXCEPTION 'one_origin: event % has a null or self parent', event
        USING ERRCODE = '23514', CONSTRAINT = 'one_origin';
    END IF;
    at := at + 1;
    IF at = last OR at - first = 2047 OR
       (at - first >= 255 AND (uuid_hash(member) & 511) = 0) THEN
      part := ids[first:at::integer];
      -- The writer holds the database claim. The hash index locates equal
      -- candidates and PostgreSQL rechecks the complete ordered block.
      SELECT b.id INTO block_id FROM core.parent_block b WHERE b.members = part;
      IF NOT FOUND THEN
        INSERT INTO core.parent_block (members) VALUES (part) RETURNING id INTO block_id;
      END IF;
      INSERT INTO core.event_parent_block (child, slot, block) VALUES (event, block_slot, block_id);
      IF at < last THEN
        first := at::integer + 1;
      END IF;
      block_slot := block_slot + 1;
    END IF;
  END LOOP;
END
$$";

/// Used directly in the reader view so its owner provides table access.
/// The invoker function keeps arbitrary event and skeleton IDs writer-side.
pub(crate) fn ids(event: &str) -> String {
    format!(
        "NULLIF(ARRAY(
    SELECT unnest(b.members)
    FROM core.event_parent_block m JOIN core.parent_block b ON b.id = m.block
    WHERE m.child = {event} ORDER BY m.slot
  ), '{{}}'::uuid[])"
    )
}

fn walks() -> [String; 2] {
    [
        "CREATE OR REPLACE FUNCTION core.event_children_of(event uuid)
RETURNS TABLE (child uuid) LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT DISTINCT m.child
  FROM core.parent_block b JOIN core.event_parent_block m ON m.block = b.id
  WHERE b.members @> ARRAY[$1]
$$"
        .into(),
        "CREATE OR REPLACE FUNCTION core.event_parents_of(event uuid)
RETURNS TABLE (parent uuid) LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT DISTINCT unnest(b.members)
  FROM core.event_parent_block m JOIN core.parent_block b ON b.id = m.block
  WHERE m.child = $1
$$"
        .into(),
    ]
}

pub(crate) fn declarations() -> Vec<String> {
    let mut statements = BLOCKS.iter().map(|s| (*s).into()).collect::<Vec<_>>();
    statements.extend([
        STORE.into(),
        format!(
            "CREATE FUNCTION core.event_parent_ids(event uuid)
RETURNS uuid[] LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT {}
$$",
            ids("$1")
        ),
    ]);
    statements.extend(walks());
    statements
}

pub(crate) const ORIGIN_GUARDS: &[&str] = &[
    "CREATE FUNCTION core.require_event_parents() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM core.event_parent_block m WHERE m.child = NEW.id AND m.slot = 0) THEN
    RAISE EXCEPTION 'one_origin: derived event % requires parents', NEW.id
      USING ERRCODE = '23514', CONSTRAINT = 'one_origin';
  END IF;
  RETURN NEW;
END
$$",
    "CREATE TRIGGER one_origin BEFORE INSERT ON core.events FOR EACH ROW
  WHEN (NEW.material_id IS NULL) EXECUTE FUNCTION core.require_event_parents()",
    // Admission puts parents first. Check the other half after its event
    // insert; a material reading needs no lineage lookup during admission.
    "CREATE FUNCTION core.require_derived_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM core.events e WHERE e.id = NEW.child AND e.material_id IS NULL) THEN
    RAISE EXCEPTION 'one_origin: parents require a derived event for %', NEW.child
      USING ERRCODE = '23514', CONSTRAINT = 'one_origin';
  END IF;
  RETURN NULL;
END
$$",
    "CREATE CONSTRAINT TRIGGER one_origin AFTER INSERT ON core.event_parent_block
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.slot = 0)
  EXECUTE FUNCTION core.require_derived_event()",
];

/// Version 68 gave surviving readings two representations. They must agree
/// on membership before either can be removed. Skeletons have edges alone.
const MIGRATE: &str = "DO $$
DECLARE
  reading record;
  edges uuid[];
  accounted bigint := 0;
  total_edges bigint;
BEGIN
  -- The cursor projects only lineage. Keep just a few readings and the
  -- current reading's distinct memberships in memory.
  FOR reading IN SELECT e.id, e.parents FROM core.events e WHERE e.material_id IS NULL LOOP
    edges := ARRAY(SELECT c.parent FROM core.event_children c WHERE c.child = reading.id ORDER BY c.parent);
    IF ARRAY(SELECT DISTINCT p FROM unnest(reading.parents) p ORDER BY p) <> edges THEN
      RAISE EXCEPTION 'ordered parents and edges disagree for event %', reading.id USING ERRCODE = '23514';
    END IF;
    PERFORM core.store_event_parents(reading.id, reading.parents);
    accounted := accounted + cardinality(edges);
  END LOOP;

  FOR reading IN
    SELECT t.event_id, ARRAY(SELECT c.parent FROM core.event_children c
                             WHERE c.child = t.event_id ORDER BY c.parent) AS parents
    FROM core.event_tombstones t
  LOOP
    IF cardinality(reading.parents) > 0 THEN
      PERFORM core.store_event_parents(reading.event_id, reading.parents);
      accounted := accounted + cardinality(reading.parents);
    END IF;
  END LOOP;

  -- Each loop accounts for disjoint child IDs. A streaming count detects
  -- edges outside both sets without building a table of all children.
  SELECT count(*) INTO total_edges FROM core.event_children;
  IF total_edges <> accounted THEN
    RAISE EXCEPTION '% edges have no derived event or skeleton', total_edges - accounted USING ERRCODE = '23514';
  END IF;
END
$$";

pub(crate) fn upgrade() -> Vec<String> {
    let mut statements = declarations();
    statements.extend([
        MIGRATE.into(),
        // This step predates the precision columns. Keep the view shape
        // until apply_views binds it to the final table in this transaction.
        crate::visible_events("NULL::text AS ts_precision, NULL::timestamptz AS ts_until").replacen("CREATE VIEW", "CREATE OR REPLACE VIEW", 1),
        format!("ALTER TABLE core.events DROP CONSTRAINT one_origin, DROP COLUMN parents, ADD {MATERIAL_LOCATION}"),
        format!("ALTER TABLE core.admission_stage ADD {STAGED_ORIGIN}"),
        "DROP TABLE core.event_children".into(),
    ]);
    statements.extend(ORIGIN_GUARDS.iter().map(|s| (*s).into()));
    statements
}
