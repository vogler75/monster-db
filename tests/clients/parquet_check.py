"""Independent Parquet verification for a lab created by api/parquet.mjs."""

from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq


def check_node(directory: Path) -> None:
    seen = 0
    for file in directory.rglob("*.parquet"):
        with file.open("rb") as stream:
            assert sha256(stream.read()).hexdigest() == file.stem
        with pq.ParquetFile(file) as reader:
            schema = reader.schema_arrow
            if "archive" not in schema.names:
                continue
            assert reader.metadata.num_rows == 3
            assert schema.field("observed").type == pa.timestamp("ns", tz="UTC")
            assert schema.field("exact_value").type == pa.decimal128(32, 4)
            assert schema.field("__mdb_key").metadata[b"monsterdb.key"] == b"time-tags-v1"
            for name, kind in [("archive", b"JSON"), ("payload", b"JSONB")]:
                field = schema.field(name)
                assert field.metadata[b"monsterdb.type"] == kind
                column = reader.schema.column(schema.get_field_index(name))
                assert column.physical_type == "BYTE_ARRAY"
                assert str(column.logical_type).lower() == "json"
            for group in range(reader.metadata.num_row_groups):
                info = reader.metadata.row_group(group)
                for i in range(info.num_columns):
                    assert info.column(i).compression == "ZSTD"
            data = reader.read()
            base_ns = 1735689600123456789
            assert data["observed"].cast(pa.int64()).to_pylist() == [base_ns + i for i in range(3)]
            assert data["device"].to_pylist() == ["A"] * 3
            assert data["__mdb_deleted"].to_pylist() == [False] * 3
            assert data["temp_c"].to_pylist() == [21.75, None, None]
            assert data["exact_value"].to_pylist() == [Decimal("1234567890123456789012.0123"), None, None]
            raw = ' { "x" : 10, "x" : 9007199254740993, "t" : 21.75 } '
            assert data["archive"].to_pylist() == [raw, "null", None]
            normalized, literal, missing = data["payload"].to_pylist()
            assert literal == "null" and missing is None
            assert json.loads(normalized) == {"x": 9007199254740993, "t": 21.75}
            assert normalized.count('"x"') == 1
            seen += 1
    assert seen > 0, "missing Parquet file for probes"


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 4:
        raise SystemExit("Run via node api/parquet.mjs with Python assertions enabled")
    for path in sys.argv[1:]:
        check_node(Path(path))
    print(f"PASS PyArrow {pa.__version__}, three replicas, Zstandard, JSON logical types, ns UTC and Decimal128")
