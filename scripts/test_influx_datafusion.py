"""Read-only cross-protocol checks for a native time-series table."""
import argparse
import json
import math
import time
import urllib.parse
import urllib.request
import urllib.error

import psycopg
from psycopg import sql


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "table", "tag", "field"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--user")
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--http-port", type=int, default=18080)
    parser.add_argument("--expected-rows", type=int)
    args = parser.parse_args()
    table, tag, field = [sql.Identifier(n).as_string() for n in (args.table, args.tag, args.field)]

    def query(statement):
        request = urllib.parse.urlencode(dict(db=args.database, epoch="ms", q=statement)).encode()
        start = time.perf_counter()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{args.http_port}/query", request, timeout=30) as resp:
                body = json.load(resp)
        except urllib.error.HTTPError as error:
            raise RuntimeError(statement, error.read(2048)) from error
        result = body["results"][0]
        if "error" in result:
            raise RuntimeError(result["error"])
        series = result.get("series", [])
        print(f"{1000*(time.perf_counter()-start):.2f} ms", statement, len(series), "series")
        return series

    with psycopg.connect(host="127.0.0.1", port=args.port, user=args.user or args.database,
                         dbname=args.database, sslmode="disable", autocommit=True) as db:
        db.execute("SET statement_timeout = 15000")
        rows = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        if args.expected_rows is not None:
            assert rows == args.expected_rows, rows
        tags = {r[0] for r in db.execute(f"SELECT DISTINCT {tag} FROM {table}") if r[0] is not None}
        values = query(f"SHOW TAG VALUES FROM {table} WITH KEY = {tag}")[0]["values"]
        assert {v for k, v in values if k == args.tag} == tags
        assert any(k[0] == args.field for k in query(f"SHOW FIELD KEYS FROM {table}")[0]["values"])

        expected = {}
        for label, ts, *metrics in db.execute(f"""
            SELECT {tag}, date_bin(interval '5 minutes', "time", TIMESTAMPTZ '1970-01-01 00:00:00+00'),
                   count({field}), avg({field}), min({field}), max({field}), sum({field}), stddev({field})
            FROM {table} WHERE {field} IS NOT NULL GROUP BY 1,2"""):
            expected[label, int(ts.timestamp()*1000)] = metrics
        assert expected
        metrics = ",".join(f"{fn}({field})" for fn in ["count","mean","min","max","sum","stddev","spread"])
        actual = {}
        for series in query(f"SELECT {metrics} FROM {table} GROUP BY time(5m),{tag} fill(none)"):
            for ts, *numbers in series["values"]:
                key = series.get("tags", {}).get(args.tag), ts
                assert key not in actual
                actual[key] = numbers
        assert expected.keys() == actual.keys(), (len(expected), len(actual))
        for key, numbers in expected.items():
            numbers.append(numbers[3]-numbers[2])
            for x, y in zip(numbers, actual[key], strict=True):
                assert x == y or (x is not None and y is not None and
                                  math.isclose(x, y, rel_tol=1e-8, abs_tol=1e-7)), (key, x, y)
        print(rows, "rows,", len(tags), "tags,", len(expected), "matching buckets")
        for fn, bound in [("first", "min"), ("last", "max")]:
            result = query(f"SELECT {fn}({field}) FROM {table} GROUP BY {tag}")
            truth = {}
            for label, stamp, val in db.execute(f"""
                SELECT r.{tag}, r."time", r.{field} FROM {table} r JOIN (
                    SELECT {tag}, {bound}("time") AS edge FROM {table}
                    WHERE {field} IS NOT NULL GROUP BY {tag}
                ) b ON r.{tag} IS NOT DISTINCT FROM b.{tag} AND r."time"=b.edge
                WHERE r.{field} IS NOT NULL"""):
                truth.setdefault(label, []).append((int(stamp.timestamp()*1000), val))
            assert len(result) == len(truth)
            for s in result:
                label = s.get("tags", {}).get(args.tag)
                stamp, val = s["values"][0]
                assert any(stamp == t and math.isclose(val, x, rel_tol=1e-10, abs_tol=1e-10)
                           for t, x in truth[label]), (fn, label, stamp, val, truth[label])
        raw = query(f"SELECT {field} FROM {table} WHERE {tag} =~ /.+/ ORDER BY time DESC LIMIT 10")[0]["values"]
        assert raw and len(raw) <= 10
        assert [x[0] for x in raw] == sorted((x[0] for x in raw), reverse=True)
        print("PASS")


if __name__ == "__main__":
    main()
