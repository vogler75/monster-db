"""Bounded read-only SQL and InfluxQL tag discovery benchmark."""
import argparse
import hashlib
import json
import statistics
import time
import urllib.parse
import urllib.request
import urllib.error
import psycopg

def show(q):
    data=urllib.parse.urlencode(dict(db="scada",q=q)).encode()
    try:
        with urllib.request.urlopen("http://127.0.0.1:18080/query",data,timeout=35) as res:
            result=json.load(res)["results"][0]
    except urllib.error.HTTPError as error:
        raise RuntimeError(error.read().decode()) from error
    if "error" in result:
        raise RuntimeError(result["error"])
    return [row[-1] for series in result.get("series",[]) for row in series["values"]]

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline",action="store_true")
    args=parser.parse_args()
    with psycopg.connect(host="127.0.0.1",port=18081,user="scada",dbname="scada",
                          sslmode="disable",autocommit=True,prepare_threshold=None) as conn:
        conn.execute("SET statement_timeout = 5000")
        def sql(q):
            return [r[0] for r in conn.execute(q).fetchall()]
        seen={}
        cases=[(show,'SHOW TAG KEYS FROM "readings"')]
        for name in (["tag"] if args.baseline else ["tag","type","occurrence"]):
            cases.extend([(sql,f'SELECT DISTINCT "{name}" FROM readings'),
                          (show,f'SHOW TAG VALUES FROM "readings" WITH KEY = "{name}"')])
        if not args.baseline:
            cases.extend([(sql,'SELECT DISTINCT tag FROM readings ORDER BY tag LIMIT 100'),
                          (show,"""SHOW TAG VALUES FROM "readings" WITH KEY = "tag" WHERE "type" = 'Original' LIMIT 100"""),
                          (show,"""SHOW TAG VALUES FROM "readings" WITH KEY = "tag" WHERE time >= '2026-12-24T23:00:00Z'""")])
        for fn,q in cases:
            samples=[]
            try:
                for _ in range(1 if args.baseline else 8):
                    start=time.perf_counter()
                    values=fn(q)
                    samples.append(round((time.perf_counter()-start)*1000,3))
                print(q,len(values),samples[0],statistics.median(samples[1:] or samples),
                      hashlib.sha256(json.dumps(sorted(values)).encode()).hexdigest()[:12],flush=True)
                if fn==sql and "ORDER BY" not in q:
                    seen[q.split('"')[1]]=sorted(values)
                if fn==show and "WITH KEY" in q and "WHERE" not in q and not args.baseline:
                    if sorted(values)!=seen[q.split('"')[3]]:
                        raise ValueError("SQL/Influx disagreement")
            except (RuntimeError,psycopg.Error,TimeoutError) as exc:
                print(q,round(time.perf_counter()-start,2),str(exc)[:160],flush=True)
                if not args.baseline:
                    raise

if __name__=="__main__":
    main()
