"""Make independent fixtures for the external Parquet acceptance tests."""
import datetime as dt
from decimal import Decimal
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq


def write(folder, name, columns, **options):
    pq.write_table(pa.table(columns), folder / (name + ".parquet"), **options)


def generate(folder):
    folder.mkdir(exist_ok=True, parents=True)
    typed = {
        "ok": (pa.bool_(), True),
        "tiny": (pa.int8(), -128),
        "small": (pa.int16(), -32768),
        "i": (pa.int32(), -2147483648),
        "big": (pa.int64(), -9223372036854775808),
        "u8": (pa.uint8(), 255),
        "u16": (pa.uint16(), 65535),
        "u32": (pa.uint32(), 4294967295),
        "u64": (pa.uint64(), 18446744073709551615),
        "half": (pa.float16(), 1.5),
        "single_v": (pa.float32(), -0.5),
        "double_v": (pa.float64(), 3.125),
        "exact": (pa.decimal128(38, 4), Decimal("1234567890123456789012345678901234.1234")),
        "Station name": (pa.string(), "München"),
        "wide": (pa.large_string(), "海"),
        "day": (pa.date32(), dt.date(2025, 1, 2)),
        "stamp": (pa.timestamp("us"), dt.datetime(2025, 1, 2, 3, 4, 5, 123456)),
        "local_time": (pa.timestamp("ns", "Europe/Vienna"), 1735776000123456789),
    }
    cols = {k: pa.array([value, None], type=typ) for k, (typ, value) in typed.items()}
    cols["dict_text"] = pa.array(["South", None]).dictionary_encode()
    write(folder, "types", cols, compression="zstd")
    write(folder, "future", {"id": [1], "day": pa.array([dt.date(2500, 1, 1)], type=pa.date32())})
    write(folder, "nested", {"not_scalar": [[1, 2]]})
    write(folder, "binary", {"raw": [b"abc"]})
    write(folder, "clock", {"clock_value": [dt.time(12, 15)]})
    write(folder, "large", {"price": pa.array([Decimal(1)], type=pa.decimal256(40, 0))})
    write(folder, "floats", {"id": range(5), "v": [float("nan"), float("inf"), -float("inf"), None, 2.0]})
    # First group has apparently finite bounds [1, 1] but also contains NaN.
    write(folder, "mixed", {"id": range(6), "v": [1.0, float("nan"), 2.0, 3.0, None, None]}, row_group_size=2)
    n = 8192
    rows = {
        "id": pa.array(range(n), type=pa.int16()),
        "station": [f"site-{i:04}" for i in range(n)],
        "ts": pa.array([1735689600000000 + i * 1000000 for i in range(n)], type=pa.timestamp("us")),
        "reading": pa.array(range(n), type=pa.uint32()),
        "degrees": pa.array(range(n), type=pa.float64()),
        "skip_me": [f"unused-{i:04}" * 4 for i in range(n)],
    }
    for statistics in (True, False):
        name = "groups" if statistics else "no_stats"
        write(folder, name, rows, row_group_size=1024, write_statistics=statistics)


if __name__ == "__main__":
    generate(Path(sys.argv[1]))
