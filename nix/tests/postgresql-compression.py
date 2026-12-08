"""The batch-bytes patch: compression memory of one batch of large JSONB values
before and after it, and batches it closes by bytes read back exactly, by the
patched build and by the build without it, directly and from a dump."""
import json
import os
from pathlib import Path
import subprocess
import sys

ROWS = 1000
# About 200 kB of JSONB per row: a 1,000-row batch holds about 200 MB of values.
NUMBERS = 16384


class Cluster:
    """A disposable cluster in `root`; `start` may run another build on the
    same data directory."""

    def __init__(self, root):
        self.root = Path.cwd() / root
        self.root.mkdir()
        self.data, self.socket = self.root / "data", self.root / "socket"
        self.socket.mkdir()
        self.binary = None
        self.env = dict(os.environ, PGHOST=str(self.socket), PGPORT="5432", PGDATABASE="postgres",
                        PGUSER="compressor", PGTZ="UTC", PGDATESTYLE="ISO, YMD")

    def run(self, *args, binary=None):
        return subprocess.check_output([str((binary or self.binary) / args[0]), *map(str, args[1:])],
                                       env=self.env, text=True)

    def sql(self, query, database="postgres"):
        return subprocess.check_output([str(self.binary / "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
                                        "-d", database], input=query + ";\n", env=self.env, text=True).strip()

    def init(self, binary):
        self.run("initdb", "-D", self.data, "--no-locale", "--encoding=UTF8", "--auth=trust", "-U", "compressor",
                 binary=binary)

    def start(self, binary, batch_limit):
        self.binary = binary
        options = ("-k " + str(self.socket) + " -c listen_addresses= -c shared_buffers=32MB -c max_connections=10"
                   " -c maintenance_work_mem=64MB -c shared_preload_libraries=timescaledb"
                   " -c timescaledb.telemetry_level=off -c timescaledb.enable_chunk_skipping=on"
                   " -c timescaledb.enable_compressor_batch_limit=" + ("on" if batch_limit else "off"))
        self.run("pg_ctl", "-D", self.data, "-l", self.root / "server.log", "-o", options, "-w", "start")

    def stop(self):
        if self.binary is not None and (self.data / "postmaster.pid").exists():
            self.run("pg_ctl", "-D", self.data, "-m", "fast", "-w", "stop")
            assert not (self.data / "postmaster.pid").exists()


def memory(label, binary, batch_limit):
    cluster = Cluster(label)
    try:
        cluster.init(binary)
        cluster.start(binary, batch_limit)
        sql = cluster.sql
        sql("CREATE EXTENSION timescaledb")
        sql("CREATE TABLE events (at timestamptz NOT NULL, source text NOT NULL, payload jsonb NOT NULL)")
        sql("SELECT create_hypertable('events', by_range('at', INTERVAL '1 day'))")
        sql("ALTER TABLE events SET (timescaledb.compress, timescaledb.compress_segmentby = 'source',"
            " timescaledb.compress_orderby = 'at')")
        # Each row is a distinct array of numbers, so neither the dictionary nor
        # TOAST shares bytes between rows.
        sql("INSERT INTO events SELECT timestamptz '2026-01-01' + n * interval '1 second', 'synthetic',"
            " jsonb_build_object('row', n, 'numbers', (SELECT jsonb_agg(n * " + str(NUMBERS) + " + i)"
            " FROM generate_series(1, " + str(NUMBERS) + ") i)) FROM generate_series(1, " + str(ROWS) + ") n")
        before = sql("SELECT count(*), md5(string_agg(payload::text, '' ORDER BY at)) FROM events")
        # The compressing backend reports its own peak resident memory.
        peak = sql("SELECT compress_chunk(c) IS NOT NULL FROM show_chunks('events') c;"
                   " SELECT pg_read_file('/proc/' || pg_backend_pid() || '/status')")
        hwm = next(line for line in peak.splitlines() if line.startswith("VmHWM:"))
        batches = batch_counts(cluster, "postgres")
        assert sum(batches) == ROWS, (label, batches)
        after = sql("SELECT count(*), md5(string_agg(payload::text, '' ORDER BY at)) FROM events")
        assert after == before, (label, before, after)
        return {"peak_kib": int(hwm.split()[1]), "batches": len(batches), "rows_and_digest": after}
    finally:
        cluster.stop()


def batch_counts(cluster, database, where=""):
    tables = cluster.sql("SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c"
                         " JOIN pg_namespace n ON n.oid = c.relnamespace"
                         " WHERE c.relname LIKE '%chunk_compressed' AND c.relkind = 'r'", database).splitlines()
    return sorted(int(count) for table in tables
                  for count in cluster.sql("SELECT _ts_meta_count FROM " + table + " " + where, database).splitlines())


# The events table's column types, partitioning and compression settings
# (crates/sinex-schema): the stored batch format depends on these, not on the
# table's constraints.
EVENTS = """
CREATE TABLE events (
  id uuid NOT NULL PRIMARY KEY, event_type text NOT NULL, source text NOT NULL, run_id uuid NOT NULL,
  material_id uuid, record_offset bigint, output_index bigint NOT NULL DEFAULT 0, parents uuid[],
  ts_orig timestamptz, ts_quality text NOT NULL,
  ts_coided timestamptz GENERATED ALWAYS AS (uuid_extract_timestamp(id)) STORED,
  ts_persisted timestamptz NOT NULL DEFAULT now(), commit_seq bigint NOT NULL, payload jsonb NOT NULL,
  equivalence_key text, reading_order bigint NOT NULL, record_hash bytea NOT NULL,
  record_state text NOT NULL DEFAULT 'present', class text NOT NULL DEFAULT 'open',
  kind_version bigint NOT NULL DEFAULT 1, validation text NOT NULL DEFAULT 'unvalidated');
SELECT create_hypertable('events', by_range('id', INTERVAL '1 day'), create_default_indexes => false);
ALTER TABLE events SET (timescaledb.compress, timescaledb.compress_segmentby = 'source, event_type',
  timescaledb.compress_orderby = 'ts_orig, id');
SELECT enable_chunk_skipping('events', 'ts_orig');
SELECT enable_chunk_skipping('events', 'commit_seq');
ALTER TABLE events SET (timescaledb.compress_index =
  'bloom(material_id,record_offset),bloom(material_id),bloom(record_offset),minmax(commit_seq)')
"""

# A payload over 64 MiB followed by small ones; an equivalence key over 64 MiB
# followed by a null one; two alternating 1 MiB payloads that stay
# dictionary-compressed across batches closed by bytes; 1 MiB distinct
# payloads with the nullable columns null; and small rows with nulls,
# extreme integers and timestamps in many segments.
SHAPES = """
CREATE FUNCTION v7(ms bigint, n bigint) RETURNS uuid LANGUAGE sql
  AS $$ SELECT (lpad(to_hex(ms),12,'0') || '7000' || '8' || lpad(to_hex(n),15,'0'))::uuid $$;
INSERT INTO events(id,event_type,source,run_id,material_id,record_offset,parents,ts_orig,ts_quality,
    commit_seq,payload,equivalence_key,reading_order,record_hash)
  SELECT v7(1732406400000 + shape, n), 'synthetic.' || shape,
    CASE WHEN shape = 5 THEN 'synthetic.many.' || (n % 97) ELSE 'synthetic.shape' || shape END,
    '01900000-0000-7000-8000-000000000001',
    CASE WHEN shape = 4 OR n % 3 = 0 THEN NULL ELSE v7(1732406400000, n % 5) END,
    CASE WHEN shape = 4 OR n % 3 = 0 THEN NULL ELSE (ARRAY[0, n, 9223372036854775807])[n % 3 + 1] END,
    CASE WHEN shape = 4 OR n % 3 = 0 THEN ARRAY[v7(1732406400000, n)] END,
    CASE WHEN shape = 4 OR n % 11 = 0 THEN NULL
      WHEN n % 13 = 0 THEN timestamptz '4714-11-24 00:00:00+00 BC'
      ELSE timestamptz '2024-11-24 00:00:00+00' + n * interval '1 second' END,
    CASE WHEN shape = 4 OR n % 11 = 0 THEN 'unknown' ELSE 'captured' END,
    (ARRAY[-9223372036854775808, n, 9223372036854775807])[n % 3 + 1],
    CASE
      WHEN shape = 1 AND n = 1 THEN jsonb_build_object('text', repeat('a', 70 * 1024 * 1024))
      WHEN shape = 3 THEN jsonb_build_object('text', repeat(CASE WHEN n % 2 = 0 THEN 'x' ELSE 'y' END, 1024 * 1024))
      WHEN shape = 4 THEN jsonb_build_object('text', repeat(md5(n::text), 32768))
      WHEN n % 7 = 0 THEN '{}'
      ELSE jsonb_build_object('n', n, 'text', repeat('é', n % 50), 'list', jsonb_build_array(n, null, n * 0.5))
    END,
    CASE
      WHEN shape = 1 OR shape = 4 THEN NULL
      WHEN shape = 2 AND n = 1 THEN repeat('k', 68 * 1024 * 1024)
      WHEN shape = 2 AND n = 2 THEN NULL
      WHEN n % 5 = 0 THEN ''
      ELSE 'key' || (n % 7)
    END,
    n, decode(md5(n::text) || md5(shape || '/' || n), 'hex')
  FROM (VALUES (1, 6), (2, 3), (3, 130), (4, 70), (5, 3000)) AS shapes(shape, last)
  CROSS JOIN LATERAL generate_series(1, last) n
"""

DIGESTS = "SELECT encode(sha256(convert_to(e::text, 'UTF8')), 'hex') FROM events e ORDER BY 1"


def roundtrip(before_binary, patched_binary):
    cluster = Cluster("roundtrip")
    try:
        cluster.init(patched_binary)
        cluster.start(patched_binary, batch_limit=True)
        sql = cluster.sql
        sql("CREATE EXTENSION timescaledb")
        sql(EVENTS)
        sql(SHAPES)
        expected = sql(DIGESTS).splitlines()
        assert len(expected) == 6 + 3 + 130 + 70 + 3000, len(expected)

        def same(stage, database="postgres"):
            got = sql(DIGESTS, database).splitlines()
            assert got == expected, (stage, len(expected), len(got),
                                     sorted(set(expected) ^ set(got))[:10])

        sql("SELECT compress_chunk(c) FROM show_chunks('events') c")
        # The byte limit closed these batches: the oversized payload alone,
        # the repeated values and the null-column rows every 64 MiB.
        assert batch_counts(cluster, "postgres", "WHERE source = 'synthetic.shape1'") == [1, 5]
        assert len(batch_counts(cluster, "postgres", "WHERE source = 'synthetic.shape3'")) >= 3
        assert len(batch_counts(cluster, "postgres", "WHERE source = 'synthetic.shape4'")) >= 2
        same("compressed by the patched build")
        dump = cluster.root / "events.dump"
        cluster.run("pg_dump", "--format=custom", "--compress=zstd:level=3", "--file", dump, "--dbname", "postgres")
        cluster.stop()

        # The build without the patch reads the batches the patched build wrote,
        # on the same data directory and from the dump.
        cluster.start(before_binary, batch_limit=False)
        same("read by the build without the patch")
        sql("CREATE DATABASE restored")
        sql("CREATE EXTENSION timescaledb; SELECT timescaledb_pre_restore()", "restored")
        cluster.run("pg_restore", "--exit-on-error", "--dbname", "restored", dump)
        sql("SELECT timescaledb_post_restore()", "restored")
        assert sql("SELECT bool_and(is_compressed) FROM timescaledb_information.chunks", "restored") == "t"
        same("restored by the build without the patch", "restored")
        for database in ["postgres", "restored"]:
            sql("SELECT decompress_chunk(c) FROM show_chunks('events') c", database)
            same("decompressed by the build without the patch", database)
        return {"rows": len(expected)}
    finally:
        cluster.stop()


def main():
    before_binary, patched_binary = Path(sys.argv[1]), Path(sys.argv[2])
    before = memory("before", before_binary, batch_limit=False)
    after = memory("after", patched_binary, batch_limit=True)
    # One 1,000-row batch before; batches of at most 64 MiB of values after.
    assert before["batches"] == 1 and after["batches"] >= 3, (before, after)
    assert before["peak_kib"] > after["peak_kib"] * 3, (before, after)
    result = {"memory": {"before": before, "after": after, "ratio": before["peak_kib"] / after["peak_kib"]},
              "roundtrip": roundtrip(before_binary, patched_binary)}
    Path(sys.argv[3]).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
