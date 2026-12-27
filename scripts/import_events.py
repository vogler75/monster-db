"""Import SCADA Parquet exports into one shared time-series table.

The table has the layout of CREATE INFLUX DATABASE scada ON TABLE events: the
source tag becomes "measurement", its type the tag "Type", numbers go to value
and texts to value_text. Missing parts of the layout are created.

Each calendar month is loaded, cut into sealed time ranges and sent to the
native bulk endpoint by several jobs, while the next month is being read. Memory
is bounded by two months, and a rerun resumes safely. Inside a range the rows are sorted by measurement, "Type" and time.
History is only loaded up to the first live row of the table.
"""
import argparse
import calendar
import collections
import concurrent.futures
import datetime
import json
import re
import time
import urllib.parse
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from psycopg import sql

from bulk_catalog import arrow_field, catalog, request, times_utc
from import_parquet import publish, split_payload

RUN_ROWS = 500_000
SOURCE = ("tag", "type", "ts", "value", "text")
KEYS = ("measurement", "Type")
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def months(folders, first="", last="9999-12"):
    """Source files by (year, month), monthly before daily files. The last month or day is included.

    A file name in several folders is read from the first of them.
    """
    found = collections.defaultdict(list)
    names = {path.name: path for folder in reversed(folders) for path in folder.glob("*.parquet")}
    for _, path in sorted(names.items()):
        match = re.fullmatch(r"(\d{4})_(\d\d)(?:_(\d\d)(?:_part\d+)?)?", path.stem)
        if not match:
            raise ValueError(f"Unexpected file name {path.name}")
        month = f"{match[1]}-{match[2]}"
        if first <= month <= last[:7] and (len(last) == 7 or f"{month}-{match[3] or '00'}" <= last):
            found[match[1], match[2]].append(path)
    return dict(sorted(found.items()))


def missing_days(year, month, group, last):
    """Requested days without a file in a month which has no monthly file."""
    stems = {path.stem[:10] for path in group}
    if f"{year}_{month}" in stems:
        return []
    days = calendar.monthrange(int(year), int(month))[1]
    if last[:7] == f"{year}-{month}" and len(last) == 10:
        days = min(days, int(last[8:]))
    return [d for d in range(1, days + 1) if f"{year}_{month}_{d:02}" not in stems]


def load(path, recover=()):
    """Read the source columns. Skip damaged row groups only in named files."""
    with pq.ParquetFile(path, read_dictionary=["tag", "type"]) as reader:
        names = [n for n in SOURCE if n in reader.schema_arrow.names]
        if path.name not in recover:
            return reader.read(columns=names)
        parts = []
        for group in range(reader.metadata.num_row_groups):
            try:
                parts.append(reader.read_row_group(group, columns=names))
            except (OSError, pa.ArrowException) as error:
                print(f"SKIPPED {path.name} row group {group}, "
                      f"{reader.metadata.row_group(group).num_rows} rows: {error}", flush=True)
        return pa.concat_tables(parts)


def readings(data):
    """Finite numbers and nonempty texts. Text readings carry NaN as number."""
    value = pc.cast(data["value"], pa.float64())
    value = pc.if_else(pc.is_finite(value), value, None)
    if "text" not in data.column_names:
        return value, pa.nulls(len(data), pa.string())
    text = data["text"].cast(pa.string())
    return value, pc.if_else(pc.equal(text, ""), None, text)


def read(path, recover=()):
    """Rows with a value, named like their destination columns.

    A month can exceed the 2 GiB of one Arrow string array, so names are
    dictionary encoded and texts use 64-bit offsets.
    """
    data = load(path, recover)
    value, text = readings(data)
    kind = data["type"].cast(pa.string())
    rows = pa.table({
        "time": times_utc(data["ts"], None),
        "measurement": pc.dictionary_encode(data["tag"].cast(pa.string())),
        "Type": pc.dictionary_encode(pc.if_else(pc.equal(kind, ""), None, kind)),
        "value": value,
        "value_text": text.cast(pa.large_string()),
    })
    return rows.filter(pc.or_(pc.is_valid(value), pc.is_valid(text)))


def count(path, recover=()):
    """Rows, numbers and texts per tag. Also decodes every column once."""
    data = load(path, recover)
    if not len(data):
        return {}
    bounds = pc.min_max(data["ts"]).as_py()
    month = path.stem[:7].replace("_", "-")
    if data["ts"].null_count or any(b[:7] != month for b in bounds.values()):
        raise ValueError(f"{path.name} has rows outside its month: {bounds}")
    value, text = readings(data)
    grouped = pa.table({"tag": data["tag"].cast(pa.string()), "value": value, "text": text})
    grouped = grouped.group_by("tag").aggregate([([], "count_all"), ("value", "count"), ("text", "count")])
    if grouped["tag"].null_count or pc.any(pc.equal(grouped["tag"], "")).as_py():
        raise ValueError(f"{path.name} has rows without a tag")
    return {r["tag"]: [r["count_all"], r["value_count"], r["text_count"]] for r in grouped.to_pylist()}


def scan(files, cache=None, recover=()):
    """Counts by file name. Unchanged files come from the cache."""
    saved = json.loads(cache.read_text(encoding="utf-8")) if cache and cache.exists() else {}
    result, errors = {}, []

    def one(path):
        stat = path.stat()
        key = [stat.st_size, stat.st_mtime_ns, path.name in recover]
        entry = saved.get(path.name)
        return entry if entry and entry["key"] == key else {"key": key, "tags": count(path, recover)}

    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        jobs = {pool.submit(one, path): path for path in files}
        for job in concurrent.futures.as_completed(jobs):
            name = jobs[job].name
            try:
                result[name] = job.result()
            except (OSError, ValueError) as error:  # ArrowInvalid is a ValueError
                errors.append(f"{name}: {error}")
    if cache:
        cache.write_text(json.dumps(saved | result), encoding="utf-8")
    if errors:
        raise SystemExit("Unusable files:\n  " + "\n  ".join(sorted(errors)))
    return {name: entry["tags"] for name, entry in result.items()}


def totals(counts):
    out = collections.defaultdict(lambda: [0, 0, 0])
    for tags in counts:
        for tag, numbers in tags.items():
            out[tag] = [a + b for a, b in zip(out[tag], numbers)]
    return out


def chunks(data):
    """Slices of at most RUN_ROWS in time order which never split a timestamp."""
    data = data.unify_dictionaries().sort_by("time").combine_chunks()  # Stable, equal times keep their file order.
    ticks = data["time"].cast(pa.int64())
    start = 0
    while start < len(data):
        end = min(start + RUN_ROWS, len(data))
        if end < len(data):
            end = start + pc.sum(pc.less(ticks.slice(start, RUN_ROWS), ticks[end])).as_py()
            if end <= start:
                raise ValueError("Too many rows with the same timestamp")
        yield data.slice(start, end - start)
        start = end


def shape(data, schema):
    """One slice in series order with the columns of the table. The last duplicate wins."""
    for name in (*KEYS, "value_text"):
        data = data.set_column(data.schema.get_field_index(name), name, data[name].cast(pa.string()))
    data = data.sort_by([(name, "ascending") for name in (*KEYS, "time")]).combine_chunks()
    if len(data) > 1:
        same = pc.equal(data["time"][1:], data["time"][:-1])
        for name in KEYS:
            col = pc.fill_null(data[name], "")
            same = pc.and_(same, pc.equal(col[1:], col[:-1]))
        data = data.filter(pa.chunked_array([*pc.invert(same).chunks, pa.array([True])]))
    return pa.Table.from_arrays([data[f.name].cast(f.type) if f.name in data.column_names else
                                 pa.nulls(len(data), f.type) for f in schema], schema=schema)


def send(url, runs, data, schema):
    """Encode and publish one slice. The server checks slices of different jobs in parallel."""
    kept = shape(data, schema)
    for batch, raw in split_payload(kept, "time", KEYS):
        upload(url, runs, batch, raw)
    return len(kept), len(data) - len(kept)


def upload(url, runs, batch, raw, attempts=10):
    """Publish one run. Retries are safe, the server recognizes identical content."""
    for attempt in range(1, attempts + 1):
        try:
            return publish(url, runs, batch, "time", raw, log=lambda *_: None)
        except (OSError, RuntimeError) as error:
            # request() reports HTTP errors as RuntimeError. Only 5xx may pass.
            if attempt == attempts or isinstance(error, RuntimeError) and not str(error).startswith("HTTP 5"):
                raise
            print(f"RETRY {attempt} in 5 s: {error}", flush=True)
            time.sleep(5)


def destination(admin, database, table):
    """The stored columns in order, None without the table. Reject other layouts."""
    try:
        columns = catalog(admin, database, table)["columns"]
    except ValueError as error:
        if "missing in tables" in str(error):
            return None
        raise
    found = {c["name"]: (c["role"], c["dataType"]) for c in columns}
    expected = {"time": ("TIME", "TIMESTAMP_NS"), "measurement": ("TAG", "TEXT"),
                "value": ("FIELD", "FLOAT64"), "value_text": ("FIELD", "TEXT")}
    if "Type" in found:
        expected["Type"] = ("TAG", "TEXT")
    others = [c["name"] for c in columns if c["name"] not in expected and not c["nullable"]]
    if others or any(found.get(name) != kind for name, kind in expected.items()):
        raise ValueError(f"{table!r} has another layout: {found}")
    return pa.schema([arrow_field(c) for c in columns])


def first_live(db, table, runs):
    """First row not loaded by a bulk import. Bulk history always precedes live data."""
    query = sql.SQL('SELECT min("time") FROM {}').format(sql.Identifier(table))
    if runs:
        end = EPOCH + datetime.timedelta(microseconds=max(r["end"] for r in runs) // 1000 + 1)
        query += sql.SQL(' WHERE "time" >= {}::timestamptz').format(sql.Literal(end.isoformat()))
    return db.execute(query).fetchone()[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("folder", type=Path, nargs="+",
                        help="Export folders. A file name in several of them is read from the first")
    parser.add_argument("--from", dest="first", default="", metavar="YYYY-MM", help="First month to import")
    parser.add_argument("--until", dest="last", default="9999-12", metavar="YYYY-MM[-DD]",
                        help="Last month or day to import. Leave out a day whose export still grows")
    parser.add_argument("--allow-incomplete", action="store_true",
                        help="Import months with missing daily files. Missing days cannot be added later")
    parser.add_argument("--database", default="scada")
    parser.add_argument("--table", default="events")
    parser.add_argument("--influx", help="Influx database to create with a missing table (default: the database name)")
    parser.add_argument("--user", default="scada")
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--admin-port", type=int, default=18083)
    parser.add_argument("--cache", type=Path, help="JSON file which remembers the scan of unchanged files")
    parser.add_argument("--recover-file", action="append", default=[], metavar="NAME",
                        help="Skip damaged row groups in this file instead of stopping")
    parser.add_argument("--jobs", type=int, default=6, help="Parallel uploads (default: 6). Each uses about one core")
    parser.add_argument("--dry-run", action="store_true", help="Check files and the table without writing")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs needs at least 1")
    if not re.fullmatch(r"\d{4}-\d\d(-\d\d)?", args.last):
        parser.error("--until needs YYYY-MM or YYYY-MM-DD")

    found = months(args.folder, args.first, args.last)
    if not found:
        parser.error("No matching files")
    gaps = {f"{y}-{m}": days for (y, m), group in found.items() if (days := missing_days(y, m, group, args.last))}
    if gaps and not args.allow_incomplete:
        parser.error(f"Missing daily files: {gaps}. Limit the range with --until or use --allow-incomplete")
    files = [f for group in found.values() for f in group]
    print(f"Checking {len(files)} files", flush=True)
    selected = totals(scan(files, args.cache, args.recover_file).values())
    for tag, (rows, numbers, strings) in sorted(selected.items()):
        print(f"  {tag}: {rows} source rows, {numbers} numbers, {strings} texts")

    admin = f"http://127.0.0.1:{args.admin_port}"
    endpoint = admin + "/bulk?" + urllib.parse.urlencode(dict(db=args.database, table=args.table))
    table = sql.Identifier(args.table)
    schema = destination(admin, args.database, args.table)
    cutoff, inventory = None, []
    with psycopg.connect(host="127.0.0.1", port=args.port, user=args.user, dbname=args.database,
                         sslmode="disable", autocommit=True) as db:
        if schema:
            inventory = request(endpoint)["runs"]
            cutoff = first_live(db, args.table, inventory)
        print(f"{len(selected)} measurements, {sum(t[0] for t in selected.values())} source rows, "
              f"{'existing' if schema else 'new'} table {args.table}, "
              + (f"live data from {cutoff.isoformat()}" if cutoff else "no live data"), flush=True)
        if args.dry_run:
            return
        if not schema:
            db.execute(sql.SQL('CREATE INFLUX DATABASE {} ON TABLE {} TAGS ("Type")').format(
                sql.Identifier(args.influx or args.database), table))
        elif "Type" not in schema.names:
            db.execute(sql.SQL('ALTER TABLE {} ADD TAG COLUMN "Type"').format(table))
        schema = destination(admin, args.database, args.table)

    stored = skipped = duplicates = 0
    started = time.monotonic()
    limit = pa.scalar(cutoff, pa.timestamp("ns", "UTC")) if cutoff else None

    def slices(group):
        with concurrent.futures.ThreadPoolExecutor(4) as readers:
            data = pa.concat_tables(readers.map(lambda path: read(path, args.recover_file), group))
        before = len(data)
        if cutoff:
            data = data.filter(pc.less(data["time"], limit))
        return before - len(data), list(chunks(data))

    with (concurrent.futures.ThreadPoolExecutor(1) as loader,
          concurrent.futures.ThreadPoolExecutor(args.jobs) as pool):
        groups = list(found.values())
        following = loader.submit(slices, groups[0])
        for i, (year, month) in enumerate(found):
            late, pieces = following.result()
            following = loader.submit(slices, groups[i + 1]) if i + 1 < len(groups) else None
            skipped += late
            jobs = [pool.submit(send, endpoint, inventory, piece, schema) for piece in pieces]
            del pieces
            try:
                for job in concurrent.futures.as_completed(jobs):
                    kept, dropped = job.result()
                    stored += kept
                    duplicates += dropped
            except BaseException:
                pool.shutdown(wait=False, cancel_futures=True)
                raise
            print(f"{year}-{month}: {stored} rows stored, {duplicates} duplicates removed, "
                  f"{skipped} left to live data, {time.monotonic() - started:.0f} s", flush=True)


if __name__ == "__main__":
    main()
