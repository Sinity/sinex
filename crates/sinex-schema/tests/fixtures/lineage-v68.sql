-- Install the predecessor layout in an empty test database before seeding rows.
ALTER TABLE core.admission_stage DROP CONSTRAINT one_origin;
DROP TRIGGER one_origin ON core.events;
DROP FUNCTION core.require_event_parents();
DROP TRIGGER one_origin ON core.event_parent_block;
DROP FUNCTION core.require_derived_event();

ALTER TABLE core.events DROP CONSTRAINT one_origin, ADD COLUMN parents uuid[];
ALTER TABLE core.events ADD CONSTRAINT one_origin CHECK (
  (material_id IS NOT NULL AND record_offset IS NOT NULL AND parents IS NULL)
  OR (material_id IS NULL AND record_offset IS NULL AND parents IS NOT NULL AND cardinality(parents) > 0)
);

CREATE OR REPLACE VIEW core.visible_events AS SELECT
  e.id, e.event_type, e.source, e.run_id, e.material_id, e.record_offset, e.output_index, e.parents,
  e.ts_orig, e.ts_quality, e.ts_coided, e.ts_persisted, e.commit_seq,
  CASE WHEN core.class_visible(e.class) THEN e.payload
       ELSE jsonb_build_object('withheld', e.class) END AS payload,
  CASE WHEN core.class_visible(e.class) THEN e.equivalence_key END AS equivalence_key,
  e.reading_order, e.record_hash, e.record_state, e.class, e.kind_version, e.validation,
  e.producer_family, e.producer_identity, e.source_version, e.source_fingerprint, e.ts_precision, e.ts_until
FROM core.events e;

CREATE TABLE core.event_children (
  parent uuid NOT NULL,
  child uuid NOT NULL,
  PRIMARY KEY (parent, child),
  CHECK (parent <> child)
);
CREATE INDEX event_children_child ON core.event_children (child);
CREATE OR REPLACE FUNCTION core.event_children_of(event uuid)
RETURNS TABLE (child uuid) LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT c.child FROM core.event_children c WHERE c.parent = $1
$$;
CREATE OR REPLACE FUNCTION core.event_parents_of(event uuid)
RETURNS TABLE (parent uuid) LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT c.parent FROM core.event_children c WHERE c.child = $1
$$;

DROP FUNCTION core.event_parent_ids(uuid);
DROP FUNCTION core.store_event_parents(uuid, uuid[]);
DROP TABLE core.event_parent_block, core.parent_block;
