"""Read-only benchmark of newest-row queries by tag, without a time range.

Works on a shared table with a "measurement" tag and a "value" field.
"""
import argparse
import statistics
import time

import psycopg
from psycopg import sql


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--database", default="scada", help="Also the user name")
    parser.add_argument("--table", default="events")
    parser.add_argument("--rare", default="PV.Calc.BurnWatt", help="Measurement without recent rows")
    parser.add_argument("--frequent", default="Meter_Input.Watt", help="Measurement with recent rows")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--timeout", type=int, default=30000, help="Milliseconds per query")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs needs at least 1")

    cases = [
        (name + suffix, tag, condition)
        for name, tag in [("rare", args.rare), ("frequent", args.frequent), ("missing", "does.not.exist")]
        for suffix, condition in [("", ""), (", not null", ' AND "value" IS NOT NULL')]
    ]
    with psycopg.connect(host=args.host, port=args.port, user=args.database, dbname=args.database,
                         autocommit=True, prepare_threshold=None) as db:
        db.execute(sql.SQL("SET statement_timeout = {}").format(sql.Literal(args.timeout)))
        for name, tag, condition in cases:
            query = sql.SQL('SELECT "time", "value" FROM {} WHERE "measurement" = {}{} ORDER BY "time" DESC LIMIT 1').format(
                sql.Identifier(args.table), sql.Literal(tag), sql.SQL(condition))
            samples = []
            try:
                for _ in range(args.runs + 1):
                    start = time.perf_counter()
                    rows = db.execute(query).fetchall()
                    samples.append((time.perf_counter() - start) * 1000)
            except psycopg.errors.QueryCanceled:
                print(f"{name}: no result within {args.timeout} ms", flush=True)
                continue
            newest = rows[0][0].isoformat() if rows else "no rows"
            print(f"{name}: first {samples[0]:.1f} ms, then median {statistics.median(samples[1:]):.1f} ms, {newest}",
                  flush=True)


if __name__ == "__main__":
    main()
