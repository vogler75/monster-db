"""Import SCADA Parquet exports into one time-series table per source tag.

Every table has the columns "time", "Type" (the Influx tag) and value, keyed by
("Type", "time"). Existing tables keep their value type. A new table gets TEXT
if its tag only ever carries text, else DOUBLE PRECISION.

Each calendar month is loaded, split by tag and sent to the native bulk
endpoint, so memory is bounded by one month and a rerun resumes safely. History
is only loaded up to the first live row of each table.
"""
import argparse
import calendar
import collections
import concurrent.futures
import contextlib
import datetime
import io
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

from bulk_catalog import request, times_utc
from import_parquet import publish, split_payload

RUN_ROWS = 500_000
SOURCE = ("tag", "type", "ts", "value", "text")
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def months(folder, first="", last="9999-12"):
    """Source files by (year, month). Monthly files sort before daily files."""
    found = collections.defaultdict(list)
    for path in sorted(folder.glob("*.parquet")):
        match = re.fullmatch(r"(\d{4})_(\d\d)(_\d\d(_part\d+)?)?", path.stem)
        if not match:
            raise ValueError(f"Unexpected file name {path.name}")
        if first <= f"{match[1]}-{match[2]}" <= last:
            found[match[1], match[2]].append(path)
    return dict(sorted(found.items()))


def missing_days(year, month, group):
    """Days without a file in a month which has no monthly file."""
    stems = {path.stem for path in group}
    if f"{year}_{month}" in stems:
        return []
    days = calendar.monthrange(int(year), int(month))[1]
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
    data = load(path, recover)
    value, text = readings(data)
    kind = data["type"].cast(pa.string())
    return pa.table({
        "tag": pc.dictionary_encode(data["tag"].cast(pa.string())),
        "Type": pc.if_else(pc.equal(kind, ""), None, kind),
        "time": times_utc(data["ts"], None),
        "value": value,
        "text": text,
    })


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


def deduplicate(data):
    """Keep the last row in file order for each ("Type", "time"), preferring rows with a value."""
    size = len(data)
    rows = pa.array(range(size), pa.int64())
    rank = pc.if_else(pc.is_valid(data["value"]), pc.add(rows, size), rows)
    best = data.append_column("rank", rank).group_by(["Type", "time"]).aggregate([("rank", "max")])["rank_max"]
    if len(best) < size:
        data = data.take(pc.if_else(pc.greater_equal(best, size), pc.subtract(best, size), best))
    return data.sort_by([("time", "ascending"), ("Type", "ascending")])


def shape(data, text, cutoff):
    """The rows of one tag as stored in its table, in key order."""
    if cutoff is not None:
        data = data.filter(pc.less(data["time"], pa.scalar(cutoff, pa.timestamp("ns", "UTC"))))
    value = pc.coalesce(data["text"], pc.cast(data["value"], pa.string())) if text else data["value"]
    data = deduplicate(pa.table({"time": data["time"], "Type": data["Type"], "value": value}))
    return data.cast(pa.schema([
        pa.field("time", pa.timestamp("ns", "UTC"), nullable=False),
        pa.field("Type", pa.string()),
        pa.field("value", pa.string() if text else pa.float64()),
    ]))


def chunks(data):
    """Slices of at most RUN_ROWS which never split a timestamp."""
    ticks = data["time"].cast(pa.int64())
    start = 0
    while start < len(data):
        end = min(start + RUN_ROWS, len(data))
        if end < len(data):
            end = pc.sum(pc.less(ticks, ticks[end])).as_py()
            if end <= start:
                raise ValueError("Too many rows with the same timestamp")
        yield data.slice(start, end - start)
        start = end


def by_tag(data):
    """Each tag with its rows in file order."""
    data = data.unify_dictionaries().combine_chunks()
    codes = data["tag"].chunk(0)
    order = pc.sort_indices(pa.table({"code": codes.indices, "row": pa.array(range(len(data)), pa.int64())}),
                            sort_keys=[("code", "ascending"), ("row", "ascending")])
    data = data.take(order)
    offset = 0
    for item in sorted(pc.value_counts(codes.indices).to_pylist(), key=lambda i: i["values"]):
        yield codes.dictionary[item["values"]].as_py(), data.slice(offset, item["counts"])
        offset += item["counts"]


def upload(url, runs, batch, raw, attempts=10):
    """Publish one run. Retries are safe, the server recognizes identical content."""
    for attempt in range(1, attempts + 1):
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                return publish(url, runs, batch, "time", raw)
        except (OSError, RuntimeError) as error:
            # request() reports HTTP errors as RuntimeError. Only 5xx may pass.
            if attempt == attempts or isinstance(error, RuntimeError) and not str(error).startswith("HTTP 5"):
                raise
            print(f"RETRY {attempt} in 5 s: {error}", flush=True)
            time.sleep(5)


def text_tables(db, tags):
    """Existing destination tables: name -> value is text. Reject other layouts."""
    columns = collections.defaultdict(dict)
    for table, name, kind in db.execute("SELECT table_name, column_name, data_type FROM "
                                        "information_schema.columns WHERE table_schema = 'public'"):
        columns[table][name] = kind
    found = {}
    for table in sorted(tags & columns.keys()):
        kind = columns[table].get("value")
        expected = {"time": "timestamp with time zone", "Type": "text", "value": kind}
        if columns[table] != expected or kind not in ("text", "double precision"):
            raise ValueError(f"{table!r} has another layout: {columns[table]}")
        found[table] = kind == "text"
    return found


def first_live(db, table, runs):
    """First row not loaded by a bulk import. Bulk history always precedes live data."""
    query = sql.SQL('SELECT min("time") FROM {}').format(sql.Identifier(table))
    if runs:
        end = EPOCH + datetime.timedelta(microseconds=max(r["end"] for r in runs) // 1000 + 1)
        query += sql.SQL(' WHERE "time" >= {}::timestamptz').format(sql.Literal(end.isoformat()))
    return db.execute(query).fetchone()[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--from", dest="first", default="", metavar="YYYY-MM", help="First month to import")
    parser.add_argument("--until", dest="last", default="9999-12", metavar="YYYY-MM", help="Last month to import")
    parser.add_argument("--allow-incomplete", action="store_true",
                        help="Import months with missing daily files. Missing days cannot be added later")
    parser.add_argument("--database", required=True)
    parser.add_argument("--user", default="scada")
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--admin-port", type=int, default=18083)
    parser.add_argument("--create-database", action="store_true", help="Create the database if it is missing")
    parser.add_argument("--cache", type=Path, help="JSON file which remembers the scan of unchanged files")
    parser.add_argument("--recover-file", action="append", default=[], metavar="NAME",
                        help="Skip damaged row groups in this file instead of stopping")
    parser.add_argument("--dry-run", action="store_true", help="Check files and tables without writing")
    args = parser.parse_args()

    # Types depend on all files, also when only some years are imported.
    everything = [f for group in months(args.folder).values() for f in group]
    found = months(args.folder, args.first, args.last)
    if not found:
        parser.error("No matching files")
    gaps = {f"{y}-{m}": days for (y, m), group in found.items() if (days := missing_days(y, m, group))}
    if gaps and not args.allow_incomplete:
        parser.error(f"Missing daily files: {gaps}. Limit the range with --until or use --allow-incomplete")
    print(f"Checking {len(everything)} files", flush=True)
    counts = scan(everything, args.cache, args.recover_file)
    overall = totals(counts.values())
    selected = totals(counts[f.name] for group in found.values() for f in group)
    # Without any value the type is unknown, and a wrong guess would block live writes.
    for tag in sorted(t for t, (_, numbers, strings) in overall.items() if not numbers and not strings):
        if tag in selected:
            print(f"SKIPPED {tag}: none of its {selected.pop(tag)[0]} rows has a value")

    connect = dict(host="127.0.0.1", port=args.port, user=args.user, sslmode="disable", autocommit=True)
    if args.create_database and not args.dry_run:
        # The user of a local server is also the name of its first database.
        with psycopg.connect(dbname=args.user, **connect) as db:
            with contextlib.suppress(psycopg.errors.DuplicateDatabase):
                db.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(args.database)))
    endpoint = (f"http://127.0.0.1:{args.admin_port}/bulk?" + urllib.parse.urlencode(dict(db=args.database))
                + "&table={}").format
    texts, cutoffs, inventory = {}, {}, {}
    with psycopg.connect(dbname=args.database, **connect) as db:
        existing = text_tables(db, set(selected))
        for table in existing:
            inventory[table] = request(endpoint(urllib.parse.quote(table)))["runs"]
            cutoffs[table] = first_live(db, table, inventory[table])
        for tag in sorted(selected):
            rows, numbers, strings = overall[tag]
            texts[tag] = existing.get(tag, bool(strings) and not numbers)
            label = "existing" if tag in existing else "new"
            note = f", until {cutoffs[tag].isoformat()}" if cutoffs.get(tag) else ""
            print(f"  {label} {'TEXT' if texts[tag] else 'DOUBLE'} {tag}: {selected[tag][0]} source rows{note}")
            if selected[tag][2] and not texts[tag]:
                print(f"WARNING {tag}: {selected[tag][2]} texts cannot be stored in the numeric table")
        print(f"{len(selected)} tables, {len(existing)} existing, {sum(map(bool, cutoffs.values()))} with live data, "
              f"{sum(t[0] for t in selected.values())} source rows", flush=True)
        if args.dry_run:
            return
        for tag in sorted(set(selected) - set(existing)):
            db.execute(sql.SQL('CREATE TIMESERIES TABLE {} ("time" TIMESTAMPTZ NOT NULL, "Type" TEXT, '
                               'value {}) TIME "time" TAGS ("Type")').format(
                sql.Identifier(tag), sql.SQL("TEXT" if texts[tag] else "DOUBLE PRECISION")))

    stored = skipped = duplicates = 0
    started = time.monotonic()
    for (year, month), group in found.items():
        data = pa.concat_tables([read(path, args.recover_file) for path in group])
        for tag, part in by_tag(data) if len(data) else ():
            if tag not in selected:
                continue
            cutoff = cutoffs.get(tag)
            kept = shape(part, texts[tag], cutoff)
            late = pc.sum(pc.greater_equal(part["time"], pa.scalar(cutoff, pa.timestamp("ns", "UTC")))).as_py() if cutoff else 0
            skipped += late
            duplicates += len(part) - late - len(kept)
            for piece in chunks(kept):
                for batch, raw in split_payload(piece, "time", ["Type"]):
                    upload(endpoint(urllib.parse.quote(tag)), inventory.get(tag, []), batch, raw)
                    stored += len(batch)
        del data
        print(f"{year}-{month}: {stored} rows stored, {duplicates} duplicates removed, "
              f"{skipped} left to live data, {time.monotonic() - started:.0f} s", flush=True)


if __name__ == "__main__":
    main()
