"""Import Parquet into a new native time-series table using a bounded working set."""
import argparse
import hashlib
import json
from pathlib import Path
import urllib.parse
import urllib.request

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import psycopg
from psycopg import sql

UTC = pa.timestamp("ns", tz="UTC")
MAX_BYTES = 7 << 20


def infer(dtype):
    if pa.types.is_dictionary(dtype):
        return infer(dtype.value_type)
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return pa.string(), "TEXT"
    if pa.types.is_boolean(dtype):
        return pa.bool_(), "BOOLEAN"
    if pa.types.is_integer(dtype):
        if pa.types.is_uint64(dtype):
            raise ValueError("Convert unsigned 64-bit columns explicitly before import")
        return pa.int64(), "BIGINT"
    if pa.types.is_floating(dtype):
        return pa.float64(), "DOUBLE PRECISION"
    if pa.types.is_timestamp(dtype):
        return UTC, "TIMESTAMPTZ"
    raise ValueError(f"Unsupported field type {dtype}")


def times_utc(ts, epoch):
    if pa.types.is_integer(ts.type):
        if not epoch:
            raise ValueError("Integer time requires --epoch")
        ts = pc.cast(ts, pa.timestamp(epoch, tz="UTC"))
    elif not (pa.types.is_string(ts.type) or pa.types.is_large_string(ts.type) or pa.types.is_timestamp(ts.type)):
        raise ValueError("Expected timestamp, UTC timestamp string or integer time")
    times = pc.cast(ts, UTC)
    if times.null_count:
        raise ValueError("Null timestamp")
    return times


def prepare(table, args):
    names = [args.time, *args.tag, *args.field]
    tags = args.tag.copy()
    if args.duplicate_tag:
        tags.append(args.duplicate_tag)
    if len(set(names)) != len(names) or len(set(["time", *tags, *args.field])) != 1 + len(tags) + len(args.field):
        raise ValueError("Time, tags and fields must have distinct names")
    times = times_utc(table[args.time], args.epoch)
    arrays = [times]
    fields = [pa.field("time", UTC, nullable=False)]
    types = ["TIMESTAMPTZ NOT NULL"]
    for tag in args.tag:
        col = pc.cast(table[tag], pa.string())
        if col.null_count or pc.any(pc.equal(col, "")).as_py():
            raise ValueError(f"Missing tag {tag}")
        arrays.append(col)
        fields.append(pa.field(tag, pa.string(), nullable=False))
        types.append("TEXT NOT NULL")
    if args.duplicate_tag:
        # Assign a stable ordinal within each identical time/tag key.
        seen = {}
        labels = []
        for key in zip(pc.cast(times, pa.int64()).to_pylist(), *(a.to_pylist() for a in arrays[1:])):
            seen[key] = seen.get(key, 0) + 1
            labels.append(str(seen[key]))
        arrays.append(pa.array(labels))
        fields.append(pa.field(args.duplicate_tag, pa.string(), nullable=False))
        types.append("TEXT NOT NULL")
    for name in args.field:
        dtype, typ = infer(table[name].type)
        col = pc.cast(table[name], dtype)
        if pa.types.is_floating(dtype):
            bad = pc.invert(pc.is_finite(col))
            if args.preserve_nonfinite:
                companion = name + "_nonfinite"
                if companion in args.field or companion in tags:
                    raise ValueError(f"Conflicting column {companion}")
                arrays.append(pc.if_else(bad, pc.cast(col, pa.string()), None))
                fields.append(pa.field(companion, pa.string()))
                types.append("TEXT")
            if pc.any(bad).as_py():
                if not args.preserve_nonfinite:
                    raise ValueError(f"Nonfinite {name} requires --preserve-nonfinite")
                print(name, "nonfinite values converted to NULL", pc.sum(bad).as_py())
                col = pc.if_else(bad, None, col)
        arrays.append(col)
        fields.append(pa.field(name, dtype))
        types.append(typ)
    data = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    order = [(name, "ascending") for name in ["time", *tags]]
    data = data.sort_by(order)
    if not args.duplicate_tag and len(data) > 1:
        same = None
        for name, _ in order:
            equal = pc.equal(data[name][1:], data[name][:-1])
            same = equal if same is None else pc.and_(same, equal)
        if pc.any(same).as_py():
            raise ValueError("Duplicate point keys. Specify --duplicate-tag NAME to preserve them")
    definitions = sql.SQL(", ").join(sql.SQL("{} {}").format(sql.Identifier(f.name), sql.SQL(typ))
                                     for f, typ in zip(fields, types))
    clause = sql.SQL(" TAGS ({})").format(sql.SQL(", ").join(map(sql.Identifier, tags))) if tags else sql.SQL("")
    ddl = sql.SQL('CREATE TIMESERIES TABLE {} ({}) TIME "time"{}').format(sql.Identifier(args.table), definitions, clause)
    return data, ddl


def encode(data):
    sink = pa.BufferOutputStream()
    pq.write_table(data, sink, compression="zstd", row_group_size=8192)
    raw = sink.getvalue().to_pybytes()
    if len(raw) > MAX_BYTES:
        raise ValueError("Payload exceeds 7 MiB. Reduce --batch-rows or --limit")
    return raw


def batches(args):
    # Hold the last timestamp until the following batch proves it complete.
    # Perform duplicate numbering only after joining that boundary.
    remaining = args.limit
    pending = None
    for path in args.files:
        with pq.ParquetFile(path, pre_buffer=False) as reader:
            for batch in reader.iter_batches(columns=[args.time, *args.tag, *args.field],
                                             batch_size=min(remaining, args.batch_rows), use_threads=False):
                part = pa.Table.from_batches([batch.slice(0, remaining)])
                if not len(part):
                    continue
                remaining -= len(part)
                if pending is not None:
                    part = pa.concat_tables([pending, part])
                if not remaining:
                    yield part
                    return
                ticks = pc.cast(times_utc(part[args.time], args.epoch), pa.int64())
                last = pc.equal(ticks, pc.max(ticks))
                pending = part.filter(last)
                if len(pending) > args.batch_rows:
                    raise ValueError("Too many equal timestamps for this batch size")
                if len(part) > len(pending):
                    yield part.filter(pc.invert(last))
    if pending is not None:
        yield pending


def chunks(args):
    previous = None
    for part in batches(args):
        if len(part) > 600000:
            raise ValueError("Timestamp boundary exceeds server row limit. Reduce --batch-rows")
        data, ddl = prepare(part, args)
        ticks = pc.cast(data["time"], pa.int64())
        if previous is not None and ticks[0].as_py() <= previous:
            raise ValueError("Overlapping batches. Sort by time and keep equal timestamps together")
        previous = ticks[-1].as_py()
        yield data, ddl, encode(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--database", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--time", required=True)
    parser.add_argument("--epoch", choices=["s", "ms", "us", "ns"])
    parser.add_argument("--tag", action="append", default=[])
    parser.add_argument("--field", action="append", required=True)
    parser.add_argument("--duplicate-tag")
    parser.add_argument("--preserve-nonfinite", action="store_true",
                        help="Save nonfinite labels in <field>_nonfinite and store numeric NULL")
    parser.add_argument("--limit", required=True, type=int)
    parser.add_argument("--batch-rows", type=int, default=50000)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--admin-port", type=int, default=18083)
    parser.add_argument("--user")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--resume", action="store_true", help="Explicitly target an existing compatible table")
    args = parser.parse_args()
    if args.limit < 1 or not 1 <= args.batch_rows <= 600000:
        parser.error("Use a positive limit and 1 to 600000 rows per batch")
    args.user = args.user or args.database
    endpoint = f"http://127.0.0.1:{args.admin_port}/bulk?" + urllib.parse.urlencode(
        dict(db=args.database, table=args.table))
    total = 0
    for data, ddl, raw in chunks(args):
        print(len(data), "rows", data["time"][0], data["time"][-1], len(raw), "bytes")
        if not total:
            print(ddl.as_string())
            if not args.dry_run and not args.resume:
                with psycopg.connect(host="127.0.0.1", port=args.port, user=args.user,
                                     dbname=args.database, sslmode="disable", autocommit=True) as db:
                    db.execute(ddl)
        if not args.dry_run:
            req = urllib.request.Request(endpoint, data=raw, headers={"Content-Type": "application/octet-stream"})
            with urllib.request.urlopen(req, timeout=60) as response:
                receipt = json.load(response)
            if receipt["hash"] != hashlib.sha256(raw).hexdigest() or receipt["affected"] not in (0, len(data)):
                raise RuntimeError(receipt)
            print("Committed", receipt)
        total += len(data)
    if not total:
        raise ValueError("Empty input")
    print("Processed", total)


if __name__ == "__main__":
    main()
