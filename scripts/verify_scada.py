"""Check local archive bytes and compare SQL results across the test cluster."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import urllib.request

import pyarrow.parquet as pq

from import_scada import TARGET, stamp


def check(root, entry):
    name = entry["file"]
    if Path(name).name != name or not name.endswith(".parquet"):
        raise ValueError(f"Bad filename {name}")
    path = root / "parts" / name
    if stamp(path) != entry["local"]:
        raise ValueError(f"Changed part {name}")
    with path.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    if digest != entry["sha256"]:
        raise ValueError(f"Checksum mismatch for {name}")
    with pq.ParquetFile(path) as pf:
        if pf.metadata.num_rows != entry["rows"] or not pf.schema_arrow.equals(TARGET):
            raise ValueError(f"Schema or count mismatch for {name}")
        lows, highs = [], []
        for i in range(pf.num_row_groups):
            stats = pf.metadata.row_group(i).column(5).statistics
            if stats and stats.has_min_max:
                lows.append(stats.min_raw)
                highs.append(stats.max_raw)
        if (min(lows, default=None), max(highs, default=None)) != (entry["min_ns"], entry["max_ns"]):
            raise ValueError(f"Wrong time bounds for {name}")
    return entry["rows"]


def verify_files(root, manifest):
    if not manifest or len({e["file"] for e in manifest}) != len(manifest):
        raise ValueError("Empty manifest or duplicate entries")
    with ThreadPoolExecutor(3) as pool:
        rows = sum(pool.map(lambda e: check(root, e), manifest))
    print("Verified", len(manifest), "files with", rows, "rows and",
          sum(e["local"][0] for e in manifest), "bytes")


def verify_cluster(args, manifest):
    import psycopg

    total = sum(e["rows"] for e in manifest)
    reference = None
    for i in range(args.nodes):
        port = args.port + i * 10
        with psycopg.connect(host="127.0.0.1", port=port, dbname="scada", user=args.user,
                             sslmode="disable", autocommit=True) as db:
            n = db.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
            inventory = db.execute("SELECT filename, sha256 FROM import_files").fetchall()
            if total != n or dict(inventory) != {r["file"]: r["sha256"] for r in manifest}:
                raise ValueError(f"Bad inventory or count on {port}")
            info = db.execute("""SELECT is_insertable_into FROM information_schema.tables
                               WHERE table_name='readings'""").fetchone()
            if info != ("YES" if args.native else "NO",):
                raise ValueError(f"Incorrect catalog on {port}: {info}")
            if args.hour:
                stats = []
                for table in ("readings", "recent"):
                    query = f"""SELECT count(*), count(distinct tag), min("time"), max("time")
                                FROM {table} WHERE "time" >= %s::timestamptz AND
                                "time" < %s::timestamptz + interval '1 hour'"""
                    stats.append(db.execute(query, (args.hour, args.hour)).fetchone())
                if not stats[0][0] or stats[0] != stats[1] or reference and reference != stats[0]:
                    raise ValueError(f"Native and archive samples disagree on {port}: {stats}")
                reference = stats[0]
                if args.tag:
                    summary = []
                    for table in ("readings", "recent"):
                        query = f"""SELECT count("value"),avg("value") FROM {table}
                                    WHERE "time" >= %s::timestamptz AND "time" < %s::timestamptz + interval '1 hour'
                                    AND tag=%s"""
                        summary.append(db.execute(query, (args.hour, args.hour, args.tag)).fetchone())
                    import math
                    if not summary[0][0] or summary[0][0] != summary[1][0] or not math.isclose(summary[0][1], summary[1][1]):
                        raise ValueError(f"Different aggregate results {summary}")
                    print(args.tag,summary[0])
            print(port, n, "native rows" if args.native else "archive rows", "hour", reference, flush=True)
        payload = {"query": '{tables(databaseId:"db-scada"){items{name estimatedRows}}}'}
        request = urllib.request.Request(f"http://127.0.0.1:{port+2}/graphql",
                                         data=json.dumps(payload).encode(),
                                         headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=15) as result:
            tables = json.load(result)["data"]["tables"]["items"]
        if {t["name"]: int(t["estimatedRows"]) for t in tables}.get("readings") != total:
            raise ValueError(f"Dashboard catalog mismatch on {port}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("archive", type=Path)
    cli.add_argument("--port", type=int, default=18081)
    cli.add_argument("--user", default="factory")
    cli.add_argument("--nodes", type=int, default=3)
    cli.add_argument("--native",action="store_true")
    cli.add_argument("--hour", help="Compare a native sample hour against the archive")
    cli.add_argument("--tag", help="Additionally compare a finite numeric series in that hour")
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--files-only", action="store_true")
    mode.add_argument("--cluster-only", action="store_true")
    args = cli.parse_args()
    manifest = json.loads((args.archive / "manifest.json").read_text())
    if not args.cluster_only:
        verify_files(args.archive, manifest)
    if not args.files_only:
        verify_cluster(args, manifest)
