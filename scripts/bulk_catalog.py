"""Resolve ordered MonsterDB columns and convert a bounded Parquet batch."""
import json
import urllib.error
import urllib.request

import pyarrow as pa
import pyarrow.compute as pc


TYPES = {
    "BOOLEAN": pa.bool_(), "INT32": pa.int32(), "INT64": pa.int64(), "UINT64": pa.uint64(),
    "FLOAT32": pa.float32(), "FLOAT64": pa.float64(), "TEXT": pa.string(),
    "JSON": pa.string(), "JSONB": pa.string(), "TIMESTAMP_NS": pa.timestamp("ns", tz="UTC"),
}


def request(url, data=None, content="application/octet-stream"):
    req = urllib.request.Request(url, data, headers={"Content-Type": content})
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            return json.load(response)
    except urllib.error.HTTPError as ex:
        raise RuntimeError(f"HTTP {ex.code}: {ex.read(2048).decode(errors='replace')}") from ex


def catalog(admin, database, table):
    def gql(query, **variables):
        result = request(admin + "/graphql", json.dumps(dict(query=query, variables=variables)).encode(),
                         "application/json")
        if result.get("errors"):
            raise ValueError(result["errors"])
        return result["data"]

    def find(kind, name, database_id=None):
        extra = ",$db:ID!" if database_id else ""
        arg = "databaseId:$db," if database_id else ""
        variables = {"db": database_id} if database_id else {}
        while True:
            page = gql(f"""query($after:String{extra}){{
                {kind}({arg}first:100,after:$after){{
                    items{{id name}} pageInfo{{endCursor hasNextPage}}
                }}
            }}""", **variables)[kind]
            for item in page["items"]:
                if item["name"] == name:
                    return item["id"]
            if not page["pageInfo"]["hasNextPage"]:
                raise ValueError(f"{name!r} missing in {kind}")
            variables["after"] = page["pageInfo"]["endCursor"]

    ident = find("tables", table, find("databases", database))
    result = gql("""query($id:ID!){table(id:$id){id name kind revision columns{
        id name role dataType nullable decimalPrecision decimalScale
        generatedJson{sourceColumnId path onEmpty onError}
    }}}""", id=ident)["table"]
    if not result:
        raise ValueError("Target table disappeared")
    return result


def arrow_field(c):
    kind = c["dataType"]
    if kind == "DECIMAL":
        dtype = pa.decimal128(c["decimalPrecision"], c["decimalScale"])
    else:
        dtype = TYPES[kind]
    metadata = None
    if kind in ("JSON", "JSONB"):
        metadata = {"ARROW:extension:name": "arrow.json", "ARROW:extension:metadata": "", "monsterdb.type": kind}
    return pa.field(c["name"], dtype, nullable=c["nullable"], metadata=metadata)


def times_utc(ts, epoch, required=True):
    if pa.types.is_integer(ts.type):
        if not epoch:
            raise ValueError("Integer time requires --epoch")
        ts = pc.cast(pc.cast(ts, pa.int64()), pa.timestamp(epoch, tz="UTC"))
    elif pa.types.is_timestamp(ts.type):
        if not ts.type.tz:
            raise ValueError("Timestamp has no timezone")
    elif not (pa.types.is_string(ts.type) or pa.types.is_large_string(ts.type)):
        raise ValueError("Expected timestamp, UTC timestamp string or integer time")
    times = pc.cast(ts, TYPES["TIMESTAMP_NS"], safe=True)
    if pa.types.is_string(ts.type) or pa.types.is_large_string(ts.type):
        # Parsing directly to nanoseconds can wrap dates outside the i64 range.
        # Independently parse whole seconds, which cover the full ISO year range.
        if pc.any(pc.match_substring_regex(ts, r"\.[0-9]{10}")).as_py():
            raise ValueError("Timestamp precision exceeds nanoseconds")
        whole = pc.replace_substring_regex(ts, pattern=r"\.[0-9]+", replacement="")
        seconds = pc.cast(whole, pa.timestamp("s", tz="UTC"))
        # Nanosecond -> second casts truncate toward zero for pre-epoch values.
        ticks = pc.cast(times, pa.int64())
        truncated = pc.divide(ticks, 1000000000)
        round_down = pc.and_(pc.less(ticks, 0), pc.not_equal(ticks, pc.multiply(truncated, 1000000000)))
        actual = pc.subtract(truncated, pc.cast(round_down, pa.int64()))
        if pc.any(pc.not_equal(actual, pc.cast(seconds, pa.int64()))).as_py():
            raise ValueError("Timestamp outside nanosecond range")
    if required and times.null_count:
        raise ValueError("Null timestamp")
    return times


def convert(col, field, epoch):
    target = field.type
    if pa.types.is_dictionary(col.type):
        col = pc.dictionary_decode(col)
    if pa.types.is_null(col.type):
        return pa.nulls(len(col), type=target)
    if pa.types.is_timestamp(target):
        return times_utc(col, epoch, not field.nullable)
    if pa.types.is_boolean(target) and not (pa.types.is_boolean(col.type) or pa.types.is_string(col.type)):
        raise ValueError("Expected a boolean or boolean string")
    if pa.types.is_decimal(target) and pa.types.is_floating(col.type):
        raise ValueError("Use exact decimal or string input for DECIMAL")
    if pa.types.is_decimal(target) and pa.types.is_integer(col.type):
        col = pc.cast(col, pa.string())  # Check actual values, not the entire source type's range.
    out = pc.cast(col, target, safe=True)
    if pa.types.is_floating(target):
        if pc.any(pc.invert(pc.is_finite(out))).as_py():
            raise ValueError("Nonfinite or overflowing value")
        if pa.types.is_floating(col.type) or pa.types.is_integer(col.type):
            if pc.any(pc.not_equal(pc.cast(out, col.type), col)).as_py():
                raise ValueError("Inexact floating-point conversion")
    return out


class Destination:
    def __init__(self, schema, args):
        if schema["kind"] != "TIME_SERIES" or schema["name"] != args.table:
            raise ValueError("Expected the requested time-series table")
        self.columns = schema["columns"]
        self.arrow = pa.schema([arrow_field(c) for c in self.columns])
        self.time, = [c["name"] for c in self.columns if c["role"] == "TIME"]
        self.tags = [c["name"] for c in self.columns if c["role"] == "TAG"]
        self.field_names = {c["name"] for c in self.columns if c["role"] == "FIELD"}
        self.mapping = {}
        for pair in args.map:
            source, _, name = pair.partition("=")
            if not source or name not in self.arrow.names or name in self.mapping:
                raise ValueError(f"Invalid or duplicate mapping {pair!r}")
            self.mapping[name] = source
        if args.time:
            if self.mapping.get(self.time, args.time) != args.time:
                raise ValueError("Conflicting time mappings")
            self.mapping[self.time] = args.time
        if args.duplicate_tag and (args.duplicate_tag not in self.tags or args.duplicate_tag in self.mapping):
            raise ValueError("--duplicate-tag must name an unmapped destination tag")
        self.source_time = self.source(self.time)

    def source(self, name):
        return self.mapping.get(name, name)

    def inputs(self, available, args):
        names = []
        for c in self.columns:
            name = c["name"]
            if name == args.duplicate_tag:
                continue
            src = self.source(name)
            if src not in available:
                if c.get("generatedJson"):
                    raise ValueError(f"Missing materialized generated column {name!r} from {src!r}")
                if name in self.mapping or not c["nullable"]:
                    raise ValueError(f"Missing required source {src!r} for {name!r}")
                continue
            names.append(src)
        return list(dict.fromkeys(names))

    def prepare(self, table, args, ordinal):
        self.inputs(table.column_names, args)
        arrays = {}
        for c, f in zip(self.columns, self.arrow):
            src = self.source(f.name)
            if f.name == args.duplicate_tag:
                continue
            if src not in table.column_names:
                arrays.setdefault(f.name, pa.nulls(len(table), type=f.type))
                continue
            col = table[src]
            try:
                if args.preserve_nonfinite and pa.types.is_floating(col.type) and pa.types.is_floating(f.type):
                    bad = pc.invert(pc.is_finite(col))
                    if pc.any(bad).as_py():
                        companion = f.name + "_nonfinite"
                        if (companion not in self.arrow.names or self.arrow.field(companion).type != pa.string()
                                or self.source(companion) in table.column_names):
                            raise ValueError(f"Need an unused {companion} text column")
                        arrays[companion] = pc.if_else(bad, pc.cast(col, pa.string()), None)
                        col = pc.if_else(bad, None, col)
                arrays[f.name] = convert(col, f, args.epoch)
                if c["role"] == "TAG" and pc.any(pc.equal(arrays[f.name], "")).as_py():
                    raise ValueError("Empty tag")
            except (ValueError, TypeError, OverflowError) as err:
                raise ValueError(f"Column {src!r} -> {f.name!r} ({f.type}): {err}") from err
        if args.duplicate_tag:
            arrays[args.duplicate_tag] = ordinal(arrays[self.time],
                [arrays[k] for k in self.tags if k != args.duplicate_tag])
        for f in self.arrow:
            # Merge can fill required fields from another row with the same key.
            if (not f.nullable and arrays[f.name].null_count
                    and (f.name not in self.field_names or getattr(args, "duplicate_policy", None) != "merge")):
                raise ValueError(f"NULL in required column {f.name!r}")
        return pa.Table.from_arrays([arrays[f.name] for f in self.arrow], schema=self.arrow)
