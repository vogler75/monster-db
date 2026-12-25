"""Publish the file inventory and optionally a native, replicated hour of readings."""
import argparse
from collections import Counter
import json
from pathlib import Path
import math

import psycopg
from psycopg import sql
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HOUR = 3600 * 10**9


def insert(conn, table, columns, rows):
    # Literal adaptation keeps ISO timestamp strings and SQL quoting intact.
    for offset in range(0, len(rows), 400):
        batch = rows[offset:offset+400]
        values = sql.SQL(",").join(
            sql.SQL("({})").format(sql.SQL(",").join(map(sql.Literal, row)))
            for row in batch
        )
        conn.execute(sql.SQL("INSERT INTO {} ({}) VALUES {}").format(
            sql.Identifier(table), sql.SQL(",").join(map(sql.Identifier, columns)), values
        ))


def inventory(conn, root):
    records = json.loads((root / "manifest.json").read_text())
    conn.execute("""CREATE TABLE IF NOT EXISTS import_files (
        filename TEXT PRIMARY KEY, samples BIGINT NOT NULL, first_ns BIGINT,
        last_ns BIGINT, compressed_bytes BIGINT, sha256 TEXT NOT NULL)""")
    existing = dict(conn.execute("SELECT filename, sha256 FROM import_files").fetchall())
    rows = []
    for r in records:
        if r["file"] in existing:
            if existing.pop(r["file"]) != r["sha256"]:
                raise ValueError(f"Different content for {r['file']}")
        else:
            rows.append((r["file"], r["rows"], r["min_ns"], r["max_ns"], r["local"][0], r["sha256"]))
    if existing:
        raise ValueError("Database contains files outside this snapshot")
    with conn.transaction():
        insert(conn, "import_files", ["filename", "samples", "first_ns", "last_ns", "compressed_bytes", "sha256"], rows)
    print("Archive inventory", conn.execute("SELECT count(*),sum(samples) FROM import_files").fetchone())


def native(conn, path, hour):
    start = pc.cast(pa.scalar(hour), pa.timestamp("ns", tz="UTC")).cast(pa.int64()).as_py()
    if start % HOUR:
        raise ValueError("Use an hourly UTC boundary")
    rows = []
    seen = Counter()
    for b in pq.ParquetFile(path).iter_batches(131072, use_threads=False):
        ns = pc.cast(pc.cast(b.column("ts"), pa.timestamp("ns", tz="UTC")), pa.int64())
        b = b.filter(pc.and_(pc.greater_equal(ns, start), pc.less(ns, start + HOUR)))
        for item in b.to_pylist():
            tag, kind, ts = item["tag"], item["type"], item["ts"]
            if not tag or not kind:
                raise ValueError("Native sample expects named tags")
            val = item["value"]
            sentinel = str(val) if val is not None and not math.isfinite(val) else None
            point = (tag, kind, ts)
            seen[point] += 1
            rows.append((ts, tag, kind, str(seen[point]), item["ms"], None if sentinel else val, item.get("text"), sentinel))
    if not rows:
        raise ValueError("Sample hour contains no readings")
    tables = {r[0] for r in conn.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public'")}
    if "recent" not in tables:
        conn.execute("""CREATE TIMESERIES TABLE recent (
            "time" TIMESTAMPTZ NOT NULL, tag TEXT NOT NULL, "type" TEXT NOT NULL,
            occurrence TEXT NOT NULL, ms DOUBLE PRECISION, "value" DOUBLE PRECISION, "text" TEXT, sentinel TEXT
        ) TIME "time" TAGS(tag,"type",occurrence)""")
    cols = ["time", "tag", "type", "occurrence", "ms", "value", "text", "sentinel"]
    insert(conn, "recent", cols, rows)
    n = conn.execute("""SELECT count(*) FROM recent WHERE "time" >= %s::timestamptz
                      AND "time" < %s::timestamptz + interval '1 hour'""", (hour, hour)).fetchone()[0]
    if n != len(rows):
        raise ValueError(f"Expected {len(rows)} samples, got {n}")
    print("Native readings", n, "tags", len({r[1] for r in rows}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--user", default="factory")
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--sample-file", type=Path)
    parser.add_argument("--hour", help="UTC start of a complete hour, e.g. 2026-12-24T23:00:00Z")
    args = parser.parse_args()
    if not (args.archive or args.sample_file) or bool(args.sample_file) != bool(args.hour):
        parser.error("Provide --archive and/or --sample-file with --hour")
    def connect(name):
        return psycopg.connect(host="127.0.0.1", user=args.user, port=args.port,
                               dbname=name, autocommit=True, sslmode="disable", prepare_threshold=None)
    with connect(args.user) as admin:
        admin.execute("CREATE DATABASE IF NOT EXISTS scada")
    with connect("scada") as conn:
        if args.archive:
            inventory(conn, args.archive)
        if args.sample_file:
            native(conn, args.sample_file, args.hour)


if __name__ == "__main__":
    main()
