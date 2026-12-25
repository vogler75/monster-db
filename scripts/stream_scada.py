"""Bounded standalone import. Requires the fresh, sequential import_scada staging job."""
from pathlib import Path
import argparse
import gc
import hashlib
import json
import time
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import tempfile
import psycopg
from native_scada import encode, LIMIT
import http.client
from load_native import DDL, ENDPOINT

PORT=18083
ROWS=262144
connection=None

def request(port,path,data=None):
    global connection
    for attempt in range(12):
        if connection is None:
            connection=http.client.HTTPConnection("127.0.0.1",port,timeout=30)
        try:
            connection.request("POST" if data else "GET",path,body=data,
                               headers={"Content-Type":"application/octet-stream"})
            response=connection.getresponse()
            body=response.read()
            if response.status==200:
                return json.loads(body)
            if response.status not in (429,500,502,503,504):
                raise ValueError((response.status,body[:300]))
        except (OSError,http.client.HTTPException) as exc:
            print("Retrying",str(exc),flush=True)
        connection.close()
        connection=None
        time.sleep(min(10,attempt+1))
    raise ConnectionError("Server unavailable")


def groups(paths, root):
    group=[]
    end=None
    for path in paths:
        index=root/"index"/(path.name+".json")
        while not index.exists():
            time.sleep(3)
        info=json.loads(index.read_text())
        if not info["rows"]:
            continue
        if group and info["min_ns"]>end:
            yield group
            group=[]
        if group and info["min_ns"]<group[0]["min_ns"]:
            # The entire overlapping group will be sorted together.
            group.sort(key=lambda i:i["min_ns"])
        end=max(end,info["max_ns"]) if group else info["max_ns"]
        group.append(info)
    if group:
        yield group


def spill(root,group,ranges,after):
    """Repartition a disordered suffix on D, one input row group at a time."""
    with tempfile.TemporaryDirectory(dir=root) as work:
        # Determine split points from timestamps alone. Never divide equal timestamps.
        arrays=[]
        for _,i,j in ranges:
            with pq.ParquetFile(root/"parts"/group[i]["file"],pre_buffer=False) as reader:
                ts=reader.read_row_group(j,columns=["time"],use_threads=False)["time"].chunk(0).cast(pa.int64()).to_numpy()
                arrays.append(ts if after is None else ts[ts>after])
        ordered=np.concatenate(arrays)
        del arrays
        ordered.sort()
        cuts=np.unique(ordered[ROWS::ROWS])
        del ordered
        files={}
        for n,(_,i,j) in enumerate(ranges):
            with pq.ParquetFile(root/"parts"/group[i]["file"],pre_buffer=False) as reader:
                table=reader.read_row_group(j,use_threads=False)
            table=table.append_column("src",pa.array(np.full(table.num_rows,i,dtype=np.int32)))
            ticks=table["time"].chunk(0).cast(pa.int64()).to_numpy()
            order=np.argsort(ticks,kind="stable")
            times=ticks[order]
            start=0 if after is None else int(np.searchsorted(times,after,side="right"))
            for bucket,stop in enumerate([*np.searchsorted(times,cuts),len(times)]):
                if stop>start:
                    path=Path(work)/f"{n}-{bucket}.parquet"
                    pq.write_table(table.take(order[start:stop]),path,compression="zstd")
                    files.setdefault(bucket,[]).append(path)
                    start=stop
        for bucket in sorted(files):
            combined=pa.concat_tables([pq.ParquetFile(p).read(use_threads=False) for p in files[bucket]]).combine_chunks()
            ticks=combined["time"].chunk(0).cast(pa.int64()).to_numpy()
            yield combined.take(np.argsort(ticks,kind="stable"))


def windows(root,group):
    ranges=[]
    for i,info in enumerate(group):
        path=root/"parts"/info["file"]
        with path.open("rb") as f:
            if hashlib.file_digest(f,"sha256").hexdigest()!=info["sha256"]:
                raise ValueError(f"Bad staging checksum {path}")
        meta=pq.read_metadata(path)
        for j in range(meta.num_row_groups):
            stats=meta.row_group(j).column(5).statistics
            if stats.null_count or not stats.has_min_max:
                raise ValueError(f"Bad timestamps {path}")
            ranges.append((stats.min_raw,i,j))
    ranges.sort()
    pending=[]
    count=0
    reader=None
    current=None
    after=None
    for n,(_,i,j) in enumerate(ranges):
        if i!=current:
            if reader is not None:
                reader.close()
            reader=pq.ParquetFile(root/"parts"/group[i]["file"],pre_buffer=False)
            current=i
        table=reader.read_row_group(j,use_threads=False)
        pending.append(table.append_column("src",pa.array(np.full(table.num_rows,i,dtype=np.int32))))
        count+=table.num_rows
        if count>1048576:
            reader.close()
            pending.clear()
            print("Spilling overlapping groups to D",group[i]["file"],flush=True)
            yield from spill(root,group,ranges,after)
            return
        final=n==len(ranges)-1
        if count<ROWS and not final:
            continue
        data=pa.concat_tables(pending).combine_chunks()
        ticks=data["time"].chunk(0).cast(pa.int64()).to_numpy()
        order=np.argsort(ticks,kind="stable")
        times=ticks[order]
        safe=count if final else int(np.searchsorted(times,ranges[n+1][0]))
        offset=0
        while offset<safe and (safe-offset>=ROWS or final):
            stop=min(offset+ROWS,safe)
            while stop<safe and times[stop-1]==times[stop]:
                stop+=1
            yield data.take(order[offset:stop])
            after=int(times[stop-1])
            offset=stop
        if offset:
            count-=offset
            pending=[data.take(order[offset:])] if count else []
    if reader is not None:
        reader.close()


def batches(table,names):
    part=encode(table,names)
    sink=pa.BufferOutputStream()
    pq.write_table(part,sink,row_group_size=32768,compression="zstd",compression_level=1,
                   use_dictionary=["tag","type","occurrence","sentinel","source_file"],
                   column_encoding={"time":"DELTA_BINARY_PACKED","ts":"DELTA_BYTE_ARRAY"})
    buf=sink.getvalue()
    ticks=table["time"].chunk(0).cast(pa.int64()).to_numpy()
    if len(buf)>LIMIT:
        mid=len(ticks)//2
        while mid<len(ticks) and ticks[mid-1]==ticks[mid]:
            mid+=1
        if mid==len(ticks):
            raise ValueError("Oversized point group")
        yield from batches(table.slice(0,mid),names)
        yield from batches(table.slice(mid),names)
    else:
        yield buf.to_pybytes(),len(ticks),int(ticks[0]),int(ticks[-1])


def main(source,base,defer):
    root=base/"import"
    files=sorted(p for p in source.glob("*.parquet") if p.name!=defer)
    state=request(PORT,"/cluster/status")
    if state["cluster_id"]!="scada-single" or state["voters"]!=[1]:
        raise RuntimeError("Unexpected cluster")
    with psycopg.connect(host="127.0.0.1",port=18081,dbname="scada",user="scada",
                          sslmode="disable",autocommit=True) as db:
        if not db.execute("SELECT table_name FROM information_schema.tables WHERE table_name='readings'").fetchone():
            db.execute(DDL)
    inventory=request(PORT,ENDPOINT)
    present={r["segment"]["hash"] for r in inventory["runs"]}
    progress=base/"progress"
    progress.mkdir(exist_ok=True)
    total=0
    started=time.monotonic()
    last=None
    for i,group in enumerate(groups(files,root)):
        names=[p["file"] for p in group]
        name=hashlib.sha256(json.dumps(group,sort_keys=True).encode()).hexdigest()
        record=progress/(name+".json")
        if last is not None and min(p["min_ns"] for p in group)<=last:
            raise RuntimeError(f"Source order overlap {names}")
        last=max(p["max_ns"] for p in group)
        done=json.loads(record.read_text()) if record.exists() else []
        if not done or not all(r["hash"] in present for r in done):
            done=[]
            for table in windows(root,group):
                for payload,rows,start,end in batches(table,names):
                    digest=hashlib.sha256(payload).hexdigest()
                    if digest not in present:
                        ack=request(PORT,ENDPOINT,payload)
                        if ack["hash"]!=digest or ack["affected"] not in (0,rows):
                            raise RuntimeError(ack)
                    done.append(dict(hash=digest,rows=rows,start=start,end=end))
            if sum(b["rows"] for b in done)!=sum(p["rows"] for p in group):
                raise ValueError(names)
            tmp=record.with_suffix(".tmp")
            tmp.write_text(json.dumps(done))
            tmp.replace(record)
        total+=sum(b["rows"] for b in done)
        gc.collect()
        print(i+1,names[0],total,round(time.monotonic()-started,1),flush=True)
    expected=sum(p["rows"] for p in json.loads((root/"manifest.json").read_text()))
    if total!=expected or request(PORT,ENDPOINT)["rows"]!=total:
        raise ValueError("Unexpected final count")
    print("Complete",total,flush=True)


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("source",type=Path)
    cli.add_argument("base",type=Path)
    cli.add_argument("--defer")
    args=cli.parse_args()
    main(args.source,args.base,args.defer)
