"""Stage an immutable SCADA export for MonsterDB. Run publish after staging."""
import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shutil
import time
import uuid
import tempfile
import contextlib
import gc

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

SOURCE = pa.schema([("tag",pa.string()), ("type",pa.string()), ("ts",pa.string()),
                    ("ms",pa.float64()), ("value",pa.float64())])
UTC = pa.timestamp("ns",tz="UTC")
EXTENDED = SOURCE.append(pa.field("text",pa.string()))
TARGET = SOURCE.append(pa.field("time",UTC)).append(pa.field("text",pa.string()))
BATCH = 131072

def stamp(path):
    stat = path.stat()
    return [stat.st_size, stat.st_mtime_ns]

def recovery_groups(reader):
    """Return all independently decodable groups and exact loss accounting."""
    good, bad = [], []
    for i in range(reader.num_row_groups):
        try:
            data = reader.read_row_group(i, use_threads=False)
            data.validate(full=True)
            good.append(i)
        except (OSError, pa.ArrowInvalid) as err:
            group = reader.metadata.row_group(i)
            ts = group.column(2).statistics
            bad.append(dict(group=i, rows=group.num_rows, reason=str(err)[:160],
                            first=ts.min if ts and ts.has_min_max else None,
                            last=ts.max if ts and ts.has_min_max else None))
    if not good and bad:
        raise ValueError("no readable row groups")
    return good, bad


def bounded_batches(reader, groups, root):
    # Some monthly exports use a single compressed page per column. Decode
    # only one such page at a time, then zip compact disk-backed batches.
    if reader.metadata.num_rows < 8000000 or groups is not None:
        yield from reader.iter_batches(BATCH,row_groups=groups,use_threads=False)
        return
    with tempfile.TemporaryDirectory(dir=root) as work, contextlib.ExitStack() as stack:
        paths=[]
        for i,col in enumerate(reader.schema_arrow):
            path=Path(work)/f"{i}.parquet"
            with pq.ParquetWriter(path,pa.schema([col]),compression="zstd",
                                  compression_level=1,use_dictionary=col.name in ("tag","type")) as writer:
                for batch in reader.iter_batches(BATCH,columns=[col.name],use_threads=False):
                    writer.write_batch(batch)
            paths.append(path)
            gc.collect()
        parts=[stack.enter_context(pq.ParquetFile(p,pre_buffer=False)) for p in paths]
        for columns in zip(*(p.iter_batches(BATCH,use_threads=False) for p in parts),strict=True):
            yield pa.RecordBatch.from_arrays([b.column(0) for b in columns],schema=reader.schema_arrow)


def convert(src, root, recover=False):
    dest = root/"parts"/src.name
    info = root/"index"/(src.name+".json")
    before = stamp(src)
    if info.exists() and dest.exists():
        entry=json.loads(info.read_text())
        if entry["source"]==before and stamp(dest)==entry["local"]:
            if entry.get("format")==2:
                if entry.get("rejected") and not recover:
                    raise ValueError("cached recovery requires explicit --recover-file")
                return entry
            raise ValueError("unrecognized cached part format")
        else:
            raise ValueError("file changed since import, use a fresh destination for a new snapshot")
    temp = root/("partial-"+uuid.uuid4().hex)
    try:
        # A daily file may contain 17,000 tiny row groups on a network drive.
        # Use a single sequential read for modest files, stream large months.
        p = pq.ParquetFile(pa.BufferReader(src.read_bytes()) if before[0] <= 96 << 20 else src)
        if p.schema_arrow not in (SOURCE,EXTENDED) and (p.metadata.num_rows or p.schema_arrow.names != SOURCE.names):
            raise ValueError(f"schema mismatch: {p.schema_arrow}")
        count=0
        low=high=None
        groups, rejected = recovery_groups(p) if recover else (None, [])
        with pq.ParquetWriter(temp,TARGET,compression="zstd",compression_level=2,
                              use_dictionary=["tag","type"],write_statistics=True) as writer:
            for batch in bounded_batches(p,groups,root):
                timestamps=pc.cast(batch.column(2),UTC)
                text=batch.column(5) if batch.num_columns==6 else pa.nulls(batch.num_rows,pa.string())
                bounds=pc.min_max(pc.cast(timestamps,pa.int64())).as_py()
                if bounds["min"] is not None:
                    low=bounds["min"] if low is None else min(low,bounds["min"])
                    high=bounds["max"] if high is None else max(high,bounds["max"])
                writer.write_batch(pa.RecordBatch.from_arrays([*batch.columns[:5],timestamps,text],schema=TARGET))
                count+=batch.num_rows
        if stamp(src)!=before:
            raise OSError("source is being written")
        if count+sum(g["rows"] for g in rejected)!=p.metadata.num_rows or pq.read_metadata(temp).num_rows!=count:
            raise ValueError("row count mismatch")
        p.close()
        with temp.open("rb") as f:
            digest=hashlib.file_digest(f,"sha256").hexdigest()
        temp.replace(dest)
        entry=dict(format=2,file=src.name,source=before,local=stamp(dest),rows=count,rejected=rejected,
                   min_ns=low,max_ns=high,sha256=digest)
        temp.write_text(json.dumps(entry))
        temp.replace(info)
        return entry
    finally:
        temp.unlink(missing_ok=True)

def stage(source, root, workers, defer=None, recover_files=()):
    files=sorted(source.glob("*.parquet"))
    if defer:
        files=[f for f in files if f.name!=defer]
        print("Explicitly deferred:",defer,flush=True)
    if not files:
        raise ValueError("no input Parquet files")
    if source.resolve()==(root/"parts").resolve():
        raise ValueError("destination cannot be the input")
    for d in ("parts","index"):
        (root/d).mkdir(parents=True,exist_ok=True)
    names={f.name for f in files}
    if any(p.name not in names for p in (root/"parts").iterdir()):
        raise ValueError("unexpected file in parts directory")
    def work(path):
        for attempt in range(3):
            try:
                if shutil.disk_usage(root).free < 5_000_000_000:
                    raise RuntimeError("less than 5 GB free")
                return convert(path,root,path.name in recover_files)
            except (OSError,pa.ArrowInvalid):
                if attempt==2:
                    raise
                time.sleep(2)
    entries=[]
    failed=[]
    if workers==1:
        for path in files:
            entries.append(work(path))
            if len(entries)%10==0:
                print(len(entries),"/",len(files),sum(r["rows"] for r in entries),"rows",flush=True)
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        jobs={pool.submit(work,p):p for p in files if workers!=1}
        for job in concurrent.futures.as_completed(jobs):
            try:
                entries.append(job.result())
            except Exception as e:
                failed.append(jobs[job].name)
                print("FAILED",failed[-1],str(e)[:250],flush=True)
            if len(entries)%20==0 or len(entries)<3:
                print(len(entries),"/",len(files),sum(r["rows"] for r in entries),"rows",flush=True)
    print("Validated",len(entries),"files",sum(r["rows"] for r in entries),"rows",flush=True)
    if failed:
        raise RuntimeError(f"{len(failed)} unpublished files: {failed[:10]}")
    errors={r["file"]:r["rejected"] for r in entries if r.get("rejected")}
    report=dict(deferred=defer,rejected=errors,lost_rows=sum(g["rows"] for v in errors.values() for g in v))
    print("Excluded rows from unreadable groups:",report["lost_rows"],flush=True)
    (root/"exceptions.json").write_text(json.dumps(report,indent=2))
    out=root/"manifest.tmp"
    out.write_text(json.dumps(sorted(entries,key=lambda r:r["file"]),indent=2))
    out.replace(root/"manifest.json")
    (root/"mount.json").write_text(json.dumps({"database":"scada","table":"readings"}))

if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source",type=Path)
    cli.add_argument("destination",type=Path)
    cli.add_argument("--workers",type=int,default=2)
    cli.add_argument("--defer",help="Exclude one named unfinished input file")
    cli.add_argument("--recover-file",action="append",default=[],help="Keep complete groups of this damaged file and log unreadable groups")
    args=cli.parse_args()
    stage(args.source,args.destination,args.workers,args.defer,args.recover_file)
