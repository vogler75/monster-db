"""Read-only PromQL checks against a bounded interval of native time series.

Use --capture on the original server and --compare on a replacement build.
Independently verify the selected numeric series through PostgreSQL.
"""
import argparse
import json
import math
from pathlib import Path
import statistics
import time
from urllib import error, parse, request
import uuid

import psycopg
from psycopg import sql


def fetch(url, params, get=False):
    data = parse.urlencode(params).encode()
    if get:
        url += "?" + data.decode()
        data = None
    try:
        with request.urlopen(url, data, timeout=30) as resp:
            body = json.load(resp)
    except error.HTTPError as ex:
        raise RuntimeError(url, ex.read(1024)) from ex
    if body["status"] != "success":
        raise RuntimeError(body)
    return body["data"]


def graphql(port, statement, variables):
    payload = json.dumps(dict(query=statement, variables=variables)).encode()
    req = request.Request(f"http://127.0.0.1:{port}/graphql", payload,
                          {"Content-Type": "application/json"})
    with request.urlopen(req, timeout=15) as resp:
        body = json.load(resp)
    if body.get("errors"):
        raise RuntimeError(body["errors"])
    return body["data"]


def editor(args, query, when, expected):
    info = dict(requestId=str(uuid.uuid4()), databaseId="db-" + args.database, language="PROMQL",
                statement=query, evaluationTime=when)
    job = graphql(args.admin, "mutation($i:StartQuery!){startQuery(input:$i){id}}", {"i": info})
    key = dict(id=job["startQuery"]["id"])
    for _ in range(100):
        state = graphql(args.admin, "query($id:ID!){queryJob(id:$id){state}}", key)["queryJob"]["state"]
        if state not in ("QUEUED", "RUNNING"):
            break
        time.sleep(0.1)
    assert state == "SUCCEEDED", state
    page = graphql(args.admin, "query($id:ID!){queryPage(id:$id){rows}}", key)["queryPage"]
    assert len(page["rows"]) == 1
    close(page["rows"][0][1], expected)


def close(x, y):
    assert math.isclose(float(x), float(y), rel_tol=1e-9, abs_tol=1e-8), (x, y)


def compare(a, b):
    if isinstance(a, dict) and "resultType" in a:
        assert a["resultType"] == b["resultType"]
        for x, y in zip(a["result"], b["result"], strict=True):
            assert x["metric"] == y["metric"]
            for (tx, vx), (ty, vy) in zip(series(x), series(y), strict=True):
                assert tx == ty
                close(vx, vy)
    else:
        assert a == b


def series(s):
    return s["values"] if "values" in s else [s["value"]]


def cases(args, db, table, start, end):
    metric = table + "_value"
    meter = "Meter_Input.Watt"
    select = metric + '{tag=' + json.dumps(meter) + '}'
    url = f"http://127.0.0.1:{args.http}/api/v1/"
    checks = {}

    def check(name, path, **params):
        begin = time.perf_counter()
        data = fetch(url + path, {"db": args.database, **params}, get=path in ("labels", "label/tag/values"))
        if not data or (isinstance(data, dict) and not data["result"]):
            raise AssertionError((name, data))
        checks[name] = data
        print(table, name, round((time.perf_counter() - begin)*1000, 2), "ms", flush=True)
        return data

    bounds = {"start": start, "end": end}
    selected = {"match[]": select, **bounds}
    assert meter in check("tags", "label/tag/values", **{"match[]": metric, **bounds})
    assert "tag" in check("labels", "labels", **selected)
    assert len(check("series", "series", **selected)) == 1
    instant = check("instant", "query", query=select, time=end)
    # Fetch one meter only. The bounded SQL query is independent of PromQL
    # deduplication, lookback, evaluation timestamps and window translation.
    stmt = sql.SQL("""SELECT "time","value" FROM {} WHERE tag=%s AND "value" IS NOT NULL
                      AND "time">=to_timestamp_seconds({}) AND "time"<to_timestamp_seconds({})
                      ORDER BY "time" LIMIT 10000""").format(
        sql.Identifier(table), sql.Literal(start-300), sql.Literal(end+1))
    rows = db.execute(stmt, (meter,)).fetchall()
    assert 2 < len(rows) < 10000
    points = {}
    for stamp, value in rows:
        points[int(stamp.timestamp()*1000)] = value
    close(instant["result"][0]["value"][1], points[max(t for t in points if t <= end*1000)])
    for fn in ["avg_over_time", "sum_over_time", "count_over_time", "min_over_time",
               "max_over_time", "last_over_time", "present_over_time", "stddev_over_time",
               "stdvar_over_time", "changes", "resets", "irate", "idelta"]:
        resp = check(fn, "query_range", query=f"{fn}({select}[5m])", step="60s", **bounds)
        assert len(resp["result"]) == 1
        expected = {}
        for sec in range(start, end+1, 60):
            window = [(t, x) for t, x in points.items() if (sec-300)*1000 < t <= sec*1000]
            if not window or (len(window) < 2 and fn in ("irate", "idelta")):
                continue
            xs = [x for _, x in window]
            if fn == "irate":
                delta = xs[-1] if xs[-1] < xs[-2] else xs[-1]-xs[-2]
                y = delta*1000/(window[-1][0]-window[-2][0])
            elif fn == "idelta":
                y = xs[-1]-xs[-2]
            else:
                y = {"avg_over_time": statistics.fmean, "sum_over_time": sum,
                     "count_over_time": len, "min_over_time": min, "max_over_time": max,
                     "present_over_time": lambda v: 1, "last_over_time": lambda v: v[-1],
                     "stddev_over_time": statistics.pstdev, "stdvar_over_time": statistics.pvariance,
                     "changes": lambda v: sum(x != y for x, y in zip(v, v[1:])),
                     "resets": lambda v: sum(x > y for x, y in zip(v, v[1:]))}[fn](xs)
            expected[sec] = y
        actual = dict(resp["result"][0]["values"])
        assert actual.keys() == expected.keys(), (fn, actual.keys(), expected.keys())
        for sec in expected:
            close(actual[sec], expected[sec])
    for name, expr in [
        ("rollup", f"avg by (tag) (avg_over_time({metric}[5m]))"),
        ("lookback", f"sum by (tag) ({metric})"),
        ("offset", 'count(' + metric + '{tag=~"Meter.*"} offset 1m)'),
        ("nested", f"avg(sum by (tag) ({metric}))"),
    ]:
        check(name, "query_range", query=expr, step="5m", **bounds)
    from datetime import datetime, timezone
    when = datetime.fromtimestamp(end, tz=timezone.utc).isoformat()
    editor(args, select, when, instant["result"][0]["value"][1])
    print(table, "SQL points", len(rows), "GraphQL OK")
    return checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="scada")
    parser.add_argument("--user")
    parser.add_argument("--http", type=int, default=18080)
    parser.add_argument("--postgres", type=int, default=18081)
    parser.add_argument("--admin", type=int, default=18083)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--capture", type=Path)
    mode.add_argument("--compare", type=Path)
    args = parser.parse_args()
    with psycopg.connect(host="127.0.0.1", port=args.postgres, dbname=args.database,
                          user=args.user or args.database, sslmode="disable", autocommit=True) as db:
        db.execute("SET statement_timeout = 15000")
        results = {table: cases(args, db, table, end-3300, end) for table, end in
                   [("readings_sample", 1798074000), ("readings", 1798156799)]}
    if args.capture:
        args.capture.write_text(json.dumps(results), encoding="utf-8")
    if args.compare:
        baseline = json.loads(args.compare.read_text(encoding="utf-8"))
        for table, checks in results.items():
            assert checks.keys() == baseline[table].keys()
            for name, data in checks.items():
                compare(data, baseline[table][name])
    print("PASS", sum(len(v) for v in results.values()), "HTTP requests")


if __name__ == "__main__":
    main()
