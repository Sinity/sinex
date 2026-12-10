UPDATE sinex_schema.applied SET version = 60;

INSERT INTO audit.archive_changes (change_seq, event_id, commit_seq, archived, reason, replaced_by, operation_id, recorded_at) VALUES
  (9, '01810000-0000-7000-8000-000000000001', 4, true, 'archive', NULL, '01830000-0000-7000-8000-000000000001', '2026-01-01T00:00:00Z'),
  (10, '01810000-0000-7000-8000-000000000001', 6, false, 'restore', NULL, '01830000-0000-7000-8000-000000000002', '2026-01-02T00:00:00Z'),
  (11, '01810000-0000-7000-8000-000000000001', 8, true, 'archive', '01810000-0000-7000-8000-000000000002', '01830000-0000-7000-8000-000000000003', '2026-01-03T00:00:00Z'),
  (12, '01810000-0000-7000-8000-000000000003', 9, true, 'archive', NULL, '01830000-0000-7000-8000-000000000003', '2026-01-04T00:00:00Z');
INSERT INTO audit.archived (event_id, change_seq, archived_seq, reason, replaced_by, operation_id, archived_at)
  OVERRIDING SYSTEM VALUE SELECT event_id, change_seq, commit_seq, reason, replaced_by, operation_id, recorded_at
  FROM audit.archive_changes WHERE change_seq = 11;
SELECT setval(pg_get_serial_sequence('audit.archived', 'change_seq'), 83, true);
INSERT INTO core.event_tombstones (event_id, source, event_type, operation_id, commit_seq, original_commit_seq, class, reason)
VALUES ('01810000-0000-7000-8000-000000000003', 'fixture', 'query.saved', '01830000-0000-7000-8000-000000000004', 11, 5, 'open', 'archive');

INSERT INTO core.blobs (hash, size, status) VALUES
  ('blake3:' || repeat('0', 64), 20, 'present'),
  ('blake3:' || repeat('1', 64), 12, 'deleting'),
  ('blake3:' || repeat('2', 64), 20, 'removed'),
  ('blake3:' || repeat('3', 64), 12, 'removed');
INSERT INTO core.blob_extents (hash, descriptor, deleting) VALUES
  ('blake3:' || repeat('1', 64), decode('0102', 'hex'), true),
  ('blake3:' || repeat('2', 64), decode('0304', 'hex'), false),
  ('blake3:' || repeat('4', 64), decode('0506', 'hex'), true);
INSERT INTO core.blob_chunks (blob, ordinal, chunk) VALUES
  ('blake3:' || repeat('0', 64), 0, 'blake3:' || repeat('2', 64));
INSERT INTO raw.materials (id, blob, length, manifest, status, status_operation) VALUES
  ('01820000-0000-7000-8000-000000000001', 'blake3:' || repeat('0', 64), 20, '{}', 'live', NULL),
  ('01820000-0000-7000-8000-000000000002', 'blake3:' || repeat('0', 64), 20, '{}', 'live', '01830000-0000-7000-8000-000000000002'),
  ('01820000-0000-7000-8000-000000000003', 'blake3:' || repeat('2', 64), 20, '{}', 'archived', '01830000-0000-7000-8000-000000000003'),
  ('01820000-0000-7000-8000-000000000004', 'blake3:' || repeat('3', 64), 12, '{}', 'tombstoned', '01830000-0000-7000-8000-000000000004');
INSERT INTO raw.material_changes (material_id, commit_seq, status, operation_id) VALUES
  ('01820000-0000-7000-8000-000000000002', 4, 'archived', '01830000-0000-7000-8000-000000000001'),
  ('01820000-0000-7000-8000-000000000002', 6, 'live', '01830000-0000-7000-8000-000000000002'),
  ('01820000-0000-7000-8000-000000000003', 8, 'archived', '01830000-0000-7000-8000-000000000003'),
  ('01820000-0000-7000-8000-000000000004', 9, 'archived', '01830000-0000-7000-8000-000000000003'),
  ('01820000-0000-7000-8000-000000000004', 11, 'tombstoned', '01830000-0000-7000-8000-000000000004');
