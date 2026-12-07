"""Compression memory of one batch of large JSONB values, before and after the batch-bytes patch."""
import json
import os
from pathlib import Path
import subprocess
import sys

ROWS = 1000
# About 200 kB of JSONB per row: a 1,000-row batch holds about 200 MB of values.
NUMBERS = 16384


def cluster(label, binary, batch_limit):
    root = Path.cwd() / label
    root.mkdir()
    data, socket = root / "data", root / "socket"
    socket.mkdir()
    env = dict(os.environ, PGHOST=str(socket), PGPORT="5432", PGDATABASE="postgres", PGUSER="compressor")

    def run(*args):
        return subprocess.check_output([str(binary / args[0]), *map(str, args[1:])], env=env, text=True)

    def sql(query):
        return subprocess.check_output([str(binary / "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
                                       input=query + ";\n", env=env, text=True).strip()

    started = False
    try:
        run("initdb", "-D", data, "--no-locale", "--encoding=UTF8", "--auth=trust", "-U", "compressor")
        options = ("-k " + str(socket) + " -c listen_addresses= -c shared_buffers=32MB -c max_connections=10"
                   " -c maintenance_work_mem=64MB -c shared_preload_libraries=timescaledb"
                   " -c timescaledb.telemetry_level=off"
                   " -c timescaledb.enable_compressor_batch_limit=" + ("on" if batch_limit else "off"))
        run("pg_ctl", "-D", data, "-l", root / "server.log", "-o", options, "-w", "start")
        started = True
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
        compressed = sql("SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c"
                         " JOIN pg_namespace n ON n.oid = c.relnamespace"
                         " WHERE c.relname LIKE '%chunk_compressed' AND c.relkind = 'r'")
        batches = [int(count) for count in sql(
            "SELECT _ts_meta_count FROM " + compressed + " ORDER BY _ts_meta_count").splitlines()]
        assert sum(batches) == ROWS, (label, batches)
        after = sql("SELECT count(*), md5(string_agg(payload::text, '' ORDER BY at)) FROM events")
        assert after == before, (label, before, after)
        return {"peak_kib": int(hwm.split()[1]), "batches": len(batches), "rows_and_digest": after}
    finally:
        if started:
            run("pg_ctl", "-D", data, "-m", "fast", "-w", "stop")
            assert not (data / "postmaster.pid").exists()


def main():
    before = cluster("before", Path(sys.argv[1]), batch_limit=False)
    after = cluster("after", Path(sys.argv[2]), batch_limit=True)
    # One 1,000-row batch before; batches of at most 64 MiB of values after.
    assert before["batches"] == 1 and after["batches"] >= 3, (before, after)
    assert before["peak_kib"] > after["peak_kib"] * 3, (before, after)
    result = {"before": before, "after": after, "ratio": before["peak_kib"] / after["peak_kib"]}
    Path(sys.argv[3]).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
