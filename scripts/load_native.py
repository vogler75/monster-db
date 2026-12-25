"""Resumable bulk import to the local three-node demo. No access to server storage."""
import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path
import time
import urllib.request
import urllib.error
import psycopg

DDL = """CREATE TIMESERIES TABLE readings (
 "time" TIMESTAMPTZ NOT NULL, tag TEXT NOT NULL, "type" TEXT NOT NULL,
 occurrence TEXT NOT NULL, ts TEXT, ms DOUBLE PRECISION, "value" DOUBLE PRECISION,
 "text" TEXT, sentinel TEXT, source_file TEXT
) TIME "time" TAGS(tag,"type",occurrence)"""
ENDPOINT = "/bulk?db=scada&table=readings"
PORTS = [18083, 18093, 18103]


def request(port, route, data=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{route}",data=data,
                                 headers={"Content-Type":"application/octet-stream"})
    with urllib.request.urlopen(req,timeout=60) as res:
        return json.load(res)


def leader():
    for port in PORTS:
        try:
            s=request(port,"/cluster/status")
            if s["ready"] and s["leader_id"] in (1,2,3):
                return PORTS[s["leader_id"]-1]
        except OSError:
            pass
    raise ConnectionError("Leader unavailable")


def run(args):
    port=leader()
    with psycopg.connect(host="127.0.0.1",port=port-2,dbname="scada",user="factory",
                          sslmode="disable",autocommit=True) as db:
        if not db.execute("SELECT table_name FROM information_schema.tables WHERE table_name='readings'").fetchone():
            db.execute(DDL)
    inventory=request(port,ENDPOINT)
    present={r["segment"]["hash"]:r for r in inventory["runs"]}
    print("Leader",port,"existing",len(present),"rows",inventory["rows"],flush=True)

    def send(entry):
        nonlocal port
        payload=(args.directory/entry["file"]).read_bytes()
        digest=hashlib.sha256(payload).hexdigest()
        if digest!=entry["sha256"]:
            raise ValueError(f"Staging checksum mismatch {entry['file']}")
        for retry in range(40):
            try:
                if retry:
                    port=leader()
                result=request(port,ENDPOINT,payload)
                if result["hash"]!=digest or result["affected"] not in (0,entry["rows"]):
                    raise ValueError(result)
                return entry["rows"],len(payload)
            except OSError as exc:
                msg=exc.read().decode() if isinstance(exc,urllib.error.HTTPError) else str(exc)
                if isinstance(exc,urllib.error.HTTPError) and exc.code in (400,401,403,413,422):
                    raise ValueError((entry["file"],msg)) from exc
                if retry%5==0:
                    print("Retry",entry["file"],msg,flush=True)
                time.sleep(min(5,retry+1))
        raise RuntimeError(entry["file"])

    def entries():
        if (args.directory/"plan.json").exists():
            yield from json.loads((args.directory/"plan.json").read_text())
            return
        from native_scada import groups
        for group in groups(json.loads((args.directory.parent/"import/manifest.json").read_text())):
            name=hashlib.sha256(json.dumps(group,sort_keys=True).encode()).hexdigest()[:24]
            path=args.directory/(name+".json")
            while not path.exists():
                time.sleep(2)
            yield from json.loads(path.read_text())

    t=time.monotonic()
    count=size=0
    import itertools
    pending=(r for r in entries() if r["sha256"] not in present)
    with concurrent.futures.ThreadPoolExecutor(args.workers) as pool:
        for i,(rows,n) in enumerate(pool.map(send,itertools.islice(pending,args.limit),buffersize=args.workers*2),1):
            count+=rows
            size+=n
            if i<5 or i%100==0:
                dt=time.monotonic()-t
                print(i,count,size,round(dt,2),round(count/dt),"rows/s",flush=True)
    print("Finished",count,"rows in",round(time.monotonic()-t,2),"seconds",flush=True)


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory",type=Path)
    cli.add_argument("--workers",type=int,default=4)
    cli.add_argument("--limit",type=int)
    run(cli.parse_args())
