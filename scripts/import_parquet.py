"""Import Parquet into a new or existing native time-series table using a bounded working set."""
import argparse
import hashlib
import json
from pathlib import Path
import urllib.parse
from bulk_catalog import Destination, catalog, request, times_utc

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


def ordinal(times, tags):
    seen = {}
    labels = []
    for key in zip(pc.cast(times, pa.int64()).to_pylist(), *(a.to_pylist() for a in tags)):
        seen[key] = seen.get(key, 0) + 1
        labels.append(str(seen[key]))
    return pa.array(labels)


def merge_fields(data, starts, ends, args):
    # For each field, take the last present value within each key. Clamp the
    # running index to the group start so all-NULL groups never inherit data.
    dest = getattr(args, "dest", None)
    sources = {}
    if dest:
        names = {c["id"]: c["name"] for c in dest.columns if "id" in c}
        for c in dest.columns:
            if c.get("generatedJson"):
                sources[c["name"]] = names[c["generatedJson"]["sourceColumnId"]]
    companions = {}
    if args.preserve_nonfinite:
        for field in data.schema:
            label = field.name + "_nonfinite"
            if pa.types.is_floating(field.type) and label in data.column_names and (
                not dest or (label in dest.field_names and label not in sources)
            ):
                companions[field.name] = label
                sources[label] = field.name

    positions = pa.array(range(len(data)), type=pa.int64())
    columns = []
    for field in data.schema:
        name = sources.get(field.name, field.name)
        indices = ends
        if data[name].null_count:
            present = pc.is_valid(data[name])
            if name in companions:
                present = pc.or_(present, pc.is_valid(data[companions[name]]))
            latest = pc.cumulative_max(pc.if_else(present, positions, -1))
            indices = pc.max_element_wise(starts, pc.take(latest, ends))
        columns.append(pc.take(data[field.name], indices))
    return pa.Table.from_arrays(columns, schema=data.schema)


def ordered(data, time, tags, args):
    # Arrow's stable sort preserves file and row order among equal point keys.
    # Rows of one series stay together, so a query for it reads few row groups.
    keys = [*tags, time]
    data = data.sort_by([(name, "ascending") for name in keys])
    if args.duplicate_tag or len(data) < 2:
        return data
    same = None
    for name in keys:
        col = data[name]
        if name in tags:
            col = pc.fill_null(col, "")  # Empty tags are illegal.
        equal = pc.equal(col[1:], col[:-1])
        same = equal if same is None else pc.and_(same, equal)
    duplicates = pc.sum(same).as_py()
    if not duplicates:
        return data
    policy = getattr(args, "duplicate_policy", "last")
    if policy == "reject":
        raise ValueError("Duplicate point keys. Specify --duplicate-tag NAME to preserve them")
    # Adjacent different keys mark the last row of one group and the first of the next.
    boundaries = pc.cast(pc.indices_nonzero(pc.invert(same)), pa.int64())
    starts = pa.concat_arrays([pa.array([0]), pc.add(boundaries, 1)])
    ends = pa.concat_arrays([boundaries, pa.array([len(data) - 1])])
    print(f"{duplicates} duplicate rows resolved with {policy}")
    if policy == "merge":
        return merge_fields(data, starts, ends, args)
    if policy not in ("first", "last"):
        raise ValueError(f"Unknown duplicate policy {policy}")
    return data.take(starts if policy == "first" else ends)


def prepare(table, args):
    dest = getattr(args, "dest", None)
    if dest:
        data = dest.prepare(table, args, ordinal)
        data = ordered(data, dest.time, dest.tags, args)
        for field in data.schema:
            if not field.nullable and data[field.name].null_count:
                raise ValueError(f"NULL in required column {field.name!r}")
        return data, None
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
        arrays.append(ordinal(times, arrays[1:]))
        fields.append(pa.field(args.duplicate_tag, pa.string(), nullable=False))
        types.append("TEXT NOT NULL")
    for name in args.field:
        dtype, typ = infer(table[name].type)
        col = (times_utc(table[name], args.epoch, False) if dtype == UTC else pc.cast(table[name], dtype))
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
    data = ordered(data, "time", tags, args)
    definitions = sql.SQL(", ").join(sql.SQL("{} {}").format(sql.Identifier(f.name), sql.SQL(typ))
                                     for f, typ in zip(fields, types))
    clause = sql.SQL(" TAGS ({})").format(sql.SQL(", ").join(map(sql.Identifier, tags))) if tags else sql.SQL("")
    ddl = sql.SQL('CREATE TIMESERIES TABLE {} ({}) TIME "time"{}').format(sql.Identifier(args.table), definitions, clause)
    return data, ddl


def encode(data):
    sink = pa.BufferOutputStream()
    pq.write_table(data, sink, compression="zstd", row_group_size=8192)
    raw = sink.getvalue().to_pybytes()
    return raw


def split_payload(data, time, tags=()):
    # Schema::key encodes a time marker and i64 plus an index, UTF-8 bytes
    # and terminator for each present tag. Validation charges 48 extra bytes.
    sizes = 10
    for name in tags:
        length = pc.cast(pc.binary_length(data[name]), pa.int64())
        sizes = pc.add(sizes, pc.fill_null(pc.add(length, 3), 0))
    if tags and pc.max(sizes).as_py() > 16384:
        raise ValueError("Point key exceeds 16 KiB")
    budget = (pc.sum(sizes).as_py() if tags else 10 * len(data)) + 48 * len(data)
    raw = encode(data) if len(data) <= 600000 and budget <= 96 << 20 else None
    if raw is not None and len(raw) <= MAX_BYTES:
        metadata = pq.read_metadata(pa.BufferReader(raw))
        if sum(metadata.row_group(i).total_byte_size for i in range(metadata.num_row_groups)) <= 128 << 20:
            yield data, raw
            return
    ticks = pc.cast(data[time], pa.int64())
    mid = len(data) // 2
    tick = pc.take(ticks, pc.sort_indices(ticks)[mid:mid + 1])[0]
    first = pc.less(ticks, tick)
    if not pc.any(first).as_py():
        first = pc.less_equal(ticks, tick)
    if pc.all(first).as_py():
        raise ValueError(f"Indivisible oversized timestamp group at {tick.as_py()} ns")
    del raw
    yield from split_payload(data.filter(first), time, tags)
    yield from split_payload(data.filter(pc.invert(first)), time, tags)


def batches(args):
    # Hold the last timestamp until the following batch proves it complete.
    # Perform duplicate numbering only after joining that boundary.
    remaining = args.limit
    pending = None
    for path in args.files:
        with pq.ParquetFile(path, pre_buffer=False) as reader:
            dest = getattr(args, "dest", None)
            inputs = dest.inputs(reader.schema_arrow.names, args) if dest else [args.time, *args.tag, *args.field]
            for batch in reader.iter_batches(columns=inputs,
                                             batch_size=min(remaining, args.batch_rows), use_threads=False):
                part = pa.Table.from_batches([batch.slice(0, remaining)])
                if not len(part):
                    continue
                remaining -= len(part)
                ticks = pc.cast(times_utc(part[args.time], args.epoch), pa.int64())
                if pending is not None:
                    if pc.min(ticks).as_py() < boundary:
                        raise ValueError("Overlapping input ranges. Sort batches and files by time")
                    part = pa.concat_tables([pending, part], promote_options="default")
                    ticks = pc.cast(times_utc(part[args.time], args.epoch), pa.int64())
                    if len(part) > args.batch_rows and pc.sum(pc.equal(ticks, boundary)).as_py() > args.batch_rows:
                        raise ValueError("Too many equal timestamps for this batch size")
                boundary = pc.max(ticks).as_py()
                last = pc.equal(ticks, boundary)
                pending = part.filter(last)
                if len(pending) > args.batch_rows:
                    raise ValueError("Too many equal timestamps for this batch size")
                if not remaining:
                    yield part
                    return
                if len(part) > len(pending):
                    yield part.filter(pc.invert(last))
    if pending is not None:
        yield pending


def chunks(args):
    previous = None
    for part in batches(args):
        data, ddl = prepare(part, args)
        time = args.dest.time if getattr(args, "dest", None) else "time"
        start, end = bounds(data, time)
        if previous is not None and start <= previous:
            raise ValueError("Overlapping batches. Sort by time and keep equal timestamps together")
        previous = end
        tags = args.dest.tags if getattr(args, "dest", None) else args.tag + ([args.duplicate_tag] if args.duplicate_tag else [])
        for piece, raw in split_payload(data, time, tags):
            yield piece, ddl, raw


def bounds(data, time):
    span = pc.min_max(pc.cast(data[time], pa.int64())).as_py()
    return span["min"], span["max"]


def publish(endpoint, inventory, data, time, raw, log=print):
    digest = hashlib.sha256(raw).hexdigest()
    start, end = bounds(data, time)
    for run in inventory:
        if start <= run["end"] and end >= run["start"]:
            seg = run["segment"]
            if (seg["hash"], seg["rows"], run["start"], run["end"]) == (digest, len(data), start, end):
                log("Verified prior commit", digest)
                return
            raise ValueError(f"Different content in sealed interval {start}..{end}")
    receipt = request(endpoint, raw)
    if (receipt.get("hash") != digest or receipt.get("affected") not in (0, len(data))
            or not isinstance(receipt.get("index"), int) or receipt["index"] <= 0):
        raise RuntimeError(f"Unexpected receipt: {receipt}")
    log("Committed", receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--database", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--time")
    parser.add_argument("--epoch", choices=["s", "ms", "us", "ns"])
    parser.add_argument("--tag", action="append", default=[])
    parser.add_argument("--field", action="append", default=[])
    parser.add_argument("--duplicate-policy", "--duplicates", choices=["last", "first", "merge", "reject", "preserve"],
                        help="Resolve equal time and tags in input order (default: last). Merge keeps the last non-NULL per field.")
    parser.add_argument("--duplicate-tag", help="Sequence tag for preserve (default: seq). Implies preserve.")
    parser.add_argument("--preserve-nonfinite", action="store_true",
                        help="Save nonfinite labels in <field>_nonfinite and store numeric NULL")
    parser.add_argument("--limit", required=True, type=int)
    parser.add_argument("--batch-rows", type=int, default=50000)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--admin-port", type=int, default=18083)
    parser.add_argument("--user")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--resume", action="store_true", help="Explicitly target an existing compatible table")
    parser.add_argument("--map", action="append", default=[], metavar="SOURCE=TARGET")
    parser.add_argument("--schema", type=Path, help="Saved destination table for offline dry runs")
    parser.add_argument("--save-schema", type=Path, help="Save the live destination table metadata")
    args = parser.parse_args()
    if args.duplicate_tag is not None:
        if not args.duplicate_tag or args.duplicate_policy not in (None, "preserve"):
            parser.error("--duplicate-tag requires a name and only works with --duplicate-policy preserve")
        args.duplicate_policy = "preserve"
    args.duplicate_policy = args.duplicate_policy or "last"
    if args.duplicate_policy == "preserve":
        args.duplicate_tag = args.duplicate_tag or "seq"
    if args.limit < 1 or not 1 <= args.batch_rows <= 600000:
        parser.error("Use a positive limit and 1 to 600000 rows per batch")
    args.user = args.user or args.database
    admin = f"http://127.0.0.1:{args.admin_port}"
    endpoint = admin + "/bulk?" + urllib.parse.urlencode(dict(db=args.database, table=args.table))
    args.dest = None
    inventory = []
    time = "time"
    if args.schema and not args.dry_run:
        parser.error("--schema requires --dry-run. Live imports always consult the catalog")
    if args.resume or args.schema:
        target = (json.loads(args.schema.read_text(encoding="utf-8")) if args.schema else
                  catalog(admin, args.database, args.table))
        args.dest = Destination(target, args)
        if args.save_schema:
            args.save_schema.write_text(json.dumps(target, indent=2), encoding="utf-8")
        args.time = args.dest.source_time
        time = args.dest.time
        if not args.dry_run:
            inventory = request(endpoint)["runs"]
    elif args.map or args.save_schema or not args.time or not args.field:
        parser.error("Create mode requires --time and --field. Use --resume for destination mappings")
    total = 0
    for data, ddl, raw in chunks(args):
        print(len(data), "rows", *pc.min_max(data[time]).values(), len(raw), "bytes")
        if not total and ddl is not None:
            print(ddl.as_string())
            if not args.dry_run:
                with psycopg.connect(host="127.0.0.1", port=args.port, user=args.user,
                                     dbname=args.database, sslmode="disable", autocommit=True) as db:
                    db.execute(ddl)
        if not args.dry_run:
            publish(endpoint, inventory, data, time, raw)
        total += len(data)
    if not total:
        raise ValueError("Empty input")
    print("Processed", total)


if __name__ == "__main__":
    main()
