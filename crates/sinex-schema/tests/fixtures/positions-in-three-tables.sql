-- The shape before every reader's position shared one table. Rows move back
-- with their tables.
ALTER TABLE core.consumer_positions RENAME COLUMN reading_order TO change_seq;
CREATE TABLE core.search_position (
  only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
  commit_seq bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO core.search_position (commit_seq, updated_at)
  SELECT commit_seq, updated_at FROM core.consumer_positions WHERE consumer = 'read.search_text';
CREATE TABLE derivation.positions (
  derivation text PRIMARY KEY, commit_seq bigint NOT NULL, reading_order bigint NOT NULL DEFAULT 0);
INSERT INTO derivation.positions
  SELECT substr(consumer, 12), commit_seq, change_seq FROM core.consumer_positions
  WHERE consumer LIKE 'derivation/%';
DELETE FROM core.consumer_positions
  WHERE consumer = 'read.search_text' OR consumer LIKE 'derivation/%';
UPDATE core.consumer_positions SET change_seq = 0;
ALTER TABLE derivation.dirty ADD COLUMN held_by uuid;
