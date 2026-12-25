"""Offline checks for the schema-driven importer."""
from argparse import Namespace
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from import_parquet import prepare, chunks, encode


class ImportTests(unittest.TestCase):
    def setUp(self):
        self.args = Namespace(table="events", time="stamp", epoch="ms", tag=["site"], field=["ok", "power"],
                              duplicate_tag=None, preserve_nonfinite=False, limit=2, batch_rows=2)
        self.source = pa.table(dict(stamp=[30, 20, 50], site=["a", "b", "c"], ok=[True, False, None],
                                    power=[9, 2, 1]))

    def test_limit_and_types(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.parquet"
            pq.write_table(self.source, path)
            self.args.files = [path]
            [(data, ddl, payload)] = list(chunks(self.args))
            self.assertEqual(len(data), 2)
            self.assertEqual(data["site"].to_pylist(), ["b", "a"])
            self.assertIn('"ok" BOOLEAN', ddl.as_string())
            self.assertIn('"power" BIGINT', ddl.as_string())
            self.assertEqual(payload, encode(data))
            self.assertEqual(pq.read_table(pa.BufferReader(payload)), data)

    def test_identity_and_nonfinite(self):
        self.args.tag = []
        self.args.field = ["power"]
        duplicate = pa.table(dict(stamp=[1, 1], power=[1., 2.]))
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            prepare(duplicate, self.args)
        self.args.duplicate_tag = "position"
        source = pa.table(dict(stamp=[1, 1], power=[1., float("inf")]))
        with self.assertRaisesRegex(ValueError, "Nonfinite"):
            prepare(source, self.args)
        self.args.preserve_nonfinite = True
        data, _ = prepare(source, self.args)
        self.assertEqual(data["position"].to_pylist(), ["1", "2"])
        self.assertEqual(data["power"].to_pylist(), [1., None])
        self.assertEqual(data["power_nonfinite"].to_pylist(), [None, "inf"])

    def test_reject_overlaps(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.parquet"
            pq.write_table(self.source, path)
            self.args.files = [path, path]
            self.args.limit = 6
            with self.assertRaisesRegex(ValueError, "Overlapping"):
                list(chunks(self.args))

    def test_equal_timestamp_boundary(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.parquet"
            pq.write_table(pa.table(dict(stamp=[1, 2, 2, 3], power=[1., 2., 3., 4.])), path)
            self.args.files = [path]
            self.args.limit = 4
            self.args.tag = []
            self.args.field = ["power"]
            self.args.duplicate_tag = "seq"
            parts = [d for d, _, _ in chunks(self.args)]
            self.assertEqual([len(d) for d in parts], [1, 3])
            self.assertEqual(parts[1]["seq"].to_pylist(), ["1", "2", "1"])


if __name__ == "__main__":
    unittest.main(argv=["test_import_parquet"])
