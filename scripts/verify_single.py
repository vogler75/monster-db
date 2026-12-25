"""Verify standalone native SCADA data and the staging-to-storage chain."""
import argparse
import hashlib
import json
from pathlib import Path
import psycopg
from check_native import request,ENDPOINT

def main(base,live):
    status=request(18083,"/cluster/status")
    if status["cluster_id"]!="scada-single" or status["voters"]!=[1] or not status["ready"]:
        raise RuntimeError(status)
    inv=request(18083,ENDPOINT)
    print("Native rows",inv["rows"],"segments",len(inv["runs"]))
    with psycopg.connect(host="127.0.0.1",port=18081,user="scada",dbname="scada",
                          sslmode="disable",autocommit=True) as db:
        n=db.execute("SELECT COUNT(*) FROM readings").fetchone()[0]
        if n<inv["rows"] or not live and n!=inv["rows"]:
            raise ValueError(n)
        print("SQL count",n)
        print(db.execute('SELECT "time",tag,"value" FROM readings LIMIT 2').fetchall())
        if live:
            return
        stats=db.execute("""SELECT count(*),count(distinct tag),
                     count("value") FILTER (WHERE tag='Meter_Input.Watt'),
                     avg("value") FILTER (WHERE tag='Meter_Input.Watt')
                     FROM readings WHERE "time">=TIMESTAMPTZ '2026-12-24 23:00:00+00'
                     AND "time"<TIMESTAMPTZ '2026-12-25 00:00:00+00'""").fetchone()
        print("Reference hour",stats)
        if stats[:3]!=(43632,105,900) or abs(stats[3]-903.2873956409088)>1e-6:
            raise ValueError(stats)
    manifest=json.loads((base/"import/manifest.json").read_text())
    plan=[r for f in (base/"progress").glob("*.json") for r in json.loads(f.read_text())]
    expected={r["hash"]:(r["rows"],r["start"],r["end"]) for r in plan}
    if len(plan)!=len(expected) or len(inv["runs"])!=len(expected) or sum(p["rows"] for p in manifest)!=n:
        raise ValueError("Inventory mismatch")
    for run in inv["runs"]:
        segment=run["segment"]
        name=segment["hash"]
        if expected.pop(name)!=(segment["rows"],run["start"],run["end"]):
            raise ValueError(name)
        path=base/"data"/"tables"/(name+".parquet")
        with path.open("rb") as f:
            if hashlib.file_digest(f,"sha256").hexdigest()!=name:
                raise ValueError(path)
    print("Verified",len(manifest),"exports and",len(plan),"native segments")

if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("base",type=Path)
    cli.add_argument("--live",action="store_true")
    args=cli.parse_args()
    main(args.base,args.live)
