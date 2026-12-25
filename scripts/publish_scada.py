"""Publish the optional legacy archive inventory."""
import argparse
import json
from pathlib import Path

import psycopg
from psycopg import sql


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--user", default="factory")
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--database", required=True)
    args = parser.parse_args()
    def connect(name):
        return psycopg.connect(host="127.0.0.1", user=args.user, port=args.port,
                               dbname=name, autocommit=True, sslmode="disable", prepare_threshold=None)
    with connect(args.database) as conn:
        inventory(conn, args.archive)


if __name__ == "__main__":
    main()
