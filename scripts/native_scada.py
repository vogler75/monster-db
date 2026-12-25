"""Make bounded, non-overlapping native import batches. No server files are touched."""
from pathlib import Path
import argparse
import hashlib
import json
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

LIMIT = 7 << 20
ROWS = 524288
SCHEMA = pa.schema([
    pa.field("time", pa.timestamp("ns", tz="UTC"), nullable=False),
    *[pa.field(n, pa.string(), nullable=False) for n in ("tag", "type", "occurrence")],
    ("ts", pa.string()), ("ms", pa.float64()), ("value", pa.float64()),
    ("text", pa.string()), ("sentinel", pa.string()), ("source_file", pa.string())
])


def groups(manifest):
    current = []
    end = None
    for part in sorted((p for p in manifest if p["rows"]), key=lambda p:(p["min_ns"],p["file"])):
        if current and part["min_ns"] > end:
            yield current
            current = []
        end = max(end, part["max_ns"]) if current else part["max_ns"]
        current.append(part)
    if current:
        yield current


def ids(col):
    enc = pc.dictionary_encode(col)
    if col.null_count or pc.any(pc.equal(enc.dictionary, "")).as_py():
        raise ValueError("Missing or empty tag")
    ranks = np.argsort(np.argsort(enc.dictionary.to_pylist()))
    return ranks[enc.indices.to_numpy()]


def encode(table, filenames):
    times = table["time"].combine_chunks()
    ticks = times.cast(pa.int64()).to_numpy()
    tags, kinds = (ids(table[k].combine_chunks()) for k in ("tag", "type"))
    order = np.lexsort((ticks, kinds, tags))
    ts, names, types = ticks[order], tags[order], kinds[order]
    same = (ts[1:] == ts[:-1]) & (names[1:] == names[:-1]) & (types[1:] == types[:-1])
    idx = np.arange(len(order))
    occurrence = idx - np.maximum.accumulate(np.where(np.r_[False, same], 0, idx)) + 1
    labels = pa.array([str(i) for i in range(1, int(occurrence.max())+1)])
    sorted_data = table.take(order)
    val = sorted_data["value"]
    sentinel = pc.if_else(pc.invert(pc.is_finite(val)), pc.cast(val,pa.string()), None)
    clean = pc.if_else(pc.is_finite(val), val, None)
    return pa.Table.from_arrays([
        sorted_data["time"], sorted_data["tag"], sorted_data["type"],
        pc.take(labels, occurrence-1), sorted_data["ts"], sorted_data["ms"], clean,
        sorted_data["text"], sentinel, pc.take(pa.array(filenames), sorted_data["src"])
    ],schema=SCHEMA)


def split(ticks, start, stop):
    while stop < len(ticks) and ticks[stop] == ticks[stop-1]:
        stop += 1
    return stop


def prepare(root, target, group):
    filenames = [p["file"] for p in group]
    name = hashlib.sha256(json.dumps(group,sort_keys=True).encode()).hexdigest()[:24]
    meta = target / (name+".json")
    if meta.exists():
        entries=json.loads(meta.read_text())
        if all((target/r["file"]).stat().st_size==r["bytes"] for r in entries):
            return entries
    inputs=[]
    for i,part in enumerate(group):
        path=root/"parts"/part["file"]
        if path.stat().st_size != part["local"][0]:
            raise RuntimeError(f"Changed input {path.name}")
        t=pq.read_table(path,use_threads=False)
        if t.num_rows!=part["rows"] or t["time"].null_count:
            raise RuntimeError(f"Missing timestamps or rows in {path.name}")
        inputs.append(t.append_column("src", pa.array(np.full(t.num_rows,i,dtype=np.int32))))
    data=pa.concat_tables(inputs)
    ticks=data["time"].combine_chunks().cast(pa.int64()).to_numpy()
    indices=np.argsort(ticks,kind="stable")
    ordered=ticks[indices]
    # Do not combine variable-width columns for an entire multi-million row month.
    data=data.combine_chunks()
    result=[]

    def write(start, stop):
        part=encode(data.take(indices[start:stop]),filenames)
        sink=pa.BufferOutputStream()
        pq.write_table(part, sink, row_group_size=32768, compression="zstd",compression_level=1,
                       use_dictionary=["tag","type","occurrence","sentinel","source_file"],
                       column_encoding={"time":"DELTA_BINARY_PACKED","ts":"DELTA_BYTE_ARRAY"},
                       write_statistics=True)
        buf=sink.getvalue()
        if len(buf)>LIMIT:
            mid=split(ordered,start,(start+stop)//2)
            if mid==start or mid==stop:
                raise RuntimeError("Single timestamp exceeds the transport budget")
            write(start,mid)
            write(mid,stop)
            return
        dest=target/f"{name}-{start:09}.parquet"
        tmp=dest.with_suffix(".tmp")
        tmp.write_bytes(buf)
        tmp.replace(dest)
        result.append(dict(file=dest.name,rows=stop-start,bytes=len(buf),
                           sha256=hashlib.sha256(buf).hexdigest(),
                           first=int(ordered[start]),last=int(ordered[stop-1])))
    start=0
    while start<len(indices):
        stop=split(ordered,start,min(len(indices),start+ROWS))
        write(start,stop)
        start=stop
    # Break the recursive closure's reference to the full input before the next group.
    del write
    tmp=meta.with_suffix(".part")
    tmp.write_text(json.dumps(result))
    tmp.replace(meta)
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--workers",type=int,default=2)
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=True)
    records=json.loads((args.input/"manifest.json").read_text())
    imports=list(groups(records))
    from concurrent.futures import ThreadPoolExecutor
    from functools import partial
    started=time.monotonic()
    results=[]
    with ThreadPoolExecutor(args.workers) as pool:
        for i,entries in enumerate(pool.map(partial(prepare,args.input,args.output),imports)):
            results.extend(entries)
            if i%20==0 or i<4:
                print(i+1,len(imports),len(results),sum(r["rows"] for r in results),round(time.monotonic()-started,1),flush=True)
    if sum(r["rows"] for r in results)!=sum(r["rows"] for r in records) or any(
        p["last"]>=q["first"] for p,q in zip(results,results[1:])):
        raise RuntimeError("Overlapping batches or incorrect record count")
    temp=args.output/"plan.tmp"
    temp.write_text(json.dumps(results))
    temp.replace(args.output/"plan.json")
    print("Batches",len(results),"rows",sum(r["rows"] for r in results),"bytes",sum(r["bytes"] for r in results))


if __name__=="__main__":
    main()
