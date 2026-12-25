"""Verify the native SCADA import on each member of the local test cluster."""
import urllib.request
import argparse
import hashlib
import json
import statistics
import time
from pathlib import Path
import psycopg


PORTS = [18083, 18093, 18103]
ENDPOINT = "/bulk?db=scada&table=readings"


def request(port, route):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}{route}", timeout=60) as res:
        return json.load(res)


def check(root):
    plan=json.loads((root/"batches/plan.json").read_text())
    source=json.loads((root/"import/manifest.json").read_text())
    expected={b["sha256"]:(b["rows"],b["bytes"],b["first"],b["last"]) for b in plan}
    count=sum(p["rows"] for p in source)
    if len(plan)!=len(expected) or sum(e[0] for e in expected.values())!=count:
        raise ValueError("Invalid import plan")
    ids=set()
    for node,port in enumerate(PORTS,1):
        info=request(port,"/cluster/status")
        if not info["ready"] or info["node_id"]!=node or info["voters"]!=[1,2,3]:
            raise RuntimeError(info)
        state=request(port,ENDPOINT)
        actual={r["segment"]["hash"]:(r["segment"]["rows"],r["segment"]["size"],r["start"],r["end"]) for r in state["runs"]}
        if actual!=expected or state["rows"]!=count:
            raise ValueError(f"Different catalog on node {node}")
        folder=root/f"node-{node}/data/tables"
        for digest in expected:
            path=folder/(digest+".parquet")
            stat=path.stat()
            key=(stat.st_dev,stat.st_ino)
            if key in ids or hashlib.sha256(path.read_bytes()).hexdigest()!=digest:
                raise RuntimeError(f"Shared or corrupt file {path}")
            ids.add(key)
        print(node,len(expected),"independent segments verified",flush=True)
        with psycopg.connect(host="127.0.0.1",port=port-2,user="factory",dbname="scada",
                              sslmode="disable",autocommit=True) as db:
            for query in ["SELECT count(*) FROM readings",
                          """SELECT count("value"),avg("value") FROM readings
                          WHERE tag='Meter_Input.Watt' AND "time">=TIMESTAMPTZ '2026-12-24 23:00:00+00'
                          AND "time"<TIMESTAMPTZ '2026-12-25 00:00:00+00'"""]:
                samples=[]
                for _ in range(5):
                    start=time.perf_counter()
                    result=db.execute(query,prepare=False).fetchone()
                    samples.append((time.perf_counter()-start)*1000)
                if result[0]!=(count if len(result)==1 else 900):
                    raise ValueError(result)
                print(node,result,round(statistics.median(samples),2),"ms median",flush=True)


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root",type=Path)
    check(cli.parse_args().root)
