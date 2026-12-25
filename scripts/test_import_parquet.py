"""Offline checks for the schema-driven importer."""
from argparse import Namespace
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from unittest.mock import patch
import hashlib

from bulk_catalog import Destination, convert, times_utc
from import_parquet import prepare, chunks, encode, publish, split_payload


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
        self.assertEqual(prepare(duplicate, self.args)[0]["power"].to_pylist(), [2.])
        self.args.duplicate_policy = "reject"
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            prepare(duplicate, self.args)
        self.args.duplicate_policy = "preserve"
        self.args.duplicate_tag = "position"
        source = pa.table(dict(stamp=[1, 1], power=[1., float("inf")]))
        with self.assertRaisesRegex(ValueError, "Nonfinite"):
            prepare(source, self.args)
        self.args.preserve_nonfinite = True
        data, _ = prepare(source, self.args)
        self.assertEqual(data["position"].to_pylist(), ["1", "2"])
        self.assertEqual(data["power"].to_pylist(), [1., None])
        self.assertEqual(data["power_nonfinite"].to_pylist(), [None, "inf"])

    def test_input_order_and_sparse_merge(self):
        src = pa.table(dict(stamp=[2, 1, 1, 1, 1, 2], site=["a","b","a","b","b","a"],
                            power=[None,1,7,3,None,None], ok=[None,True,None,None,False,None]))
        for policy, values in [
            ("first", [7,1,None]), ("last", [7,None,None]), ("merge", [7,3,None])
        ]:
            self.args.duplicate_policy = policy
            data, _ = prepare(src, self.args)
            self.assertEqual(data["power"].to_pylist(), values)
            self.assertEqual(data["ok"].to_pylist(), [None, policy == "first", None])
            self.assertEqual(data["site"].to_pylist(), ["a","b","a"])

    def test_merge_nonfinite_pair(self):
        self.args.duplicate_policy = "merge"
        self.args.tag = []
        self.args.field = ["power"]
        self.args.preserve_nonfinite = True
        src = pa.table(dict(stamp=[1,1,2,2,3,3], power=[1.,float("inf"),float("nan"),3.,4.,None]))
        data, _ = prepare(src, self.args)
        self.assertEqual(data["power"].to_pylist(), [None,3.,4.])
        self.assertEqual(data["power_nonfinite"].to_pylist(), ["inf",None,None])

    def test_merge_required_and_nullable_tags(self):
        self.dest()
        self.args.duplicate_policy = "merge"
        source = pa.table(dict(stamp=[1,1,1], site=[None,"a",None], power=[4,5,None]))
        self.assertEqual(prepare(source, self.args)[0]["total"].to_pylist(), [5,4])
        with self.assertRaisesRegex(ValueError, "required"):
            prepare(source.slice(1), self.args)

    def test_file_order_and_retries(self):
        self.args.limit = 4
        with tempfile.TemporaryDirectory() as tmp:
            self.args.files = [Path(tmp) / str(i) for i in [2,1]]
            for path, ticks, powers in zip(self.args.files, ([1,2],[2,3]), ([1,5],[9,2])):
                pq.write_table(pa.table(dict(stamp=ticks, site=["x","x"], power=powers, ok=[True,None])), path)
            for policy, expected in [("first",5), ("last",9), ("merge",9)]:
                self.args.duplicate_policy = policy
                parts = list(chunks(self.args))
                self.assertEqual([x for d,_,_ in parts for x in d["power"].to_pylist()], [1,expected,2])
                self.assertEqual([raw for _,_,raw in parts], [raw for _,_,raw in chunks(self.args)])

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


    def dest(self, generated=False):
        self.args.map = ["power=total"]
        cols = [dict(name="total", dataType="INT32", nullable=False, role="FIELD"),
                dict(name="site", dataType="TEXT", nullable=True, role="TAG"),
                dict(name="at", dataType="TIMESTAMP_NS", nullable=False, role="TIME")]
        if generated:
            cols[0]["generatedJson"] = {"path": "$.x"}
        self.args.dest = Destination(dict(kind="TIME_SERIES", name="events", columns=cols), self.args)

    def test_existing_mapping_and_nullable_keys(self):
        self.dest()
        data, ddl = prepare(self.source.drop(["site"]), self.args)
        self.assertIsNone(ddl)
        self.assertEqual(data.column_names, ["total", "site", "at"])
        self.assertEqual(data["site"].null_count, 3)
        self.assertEqual(data["total"].to_pylist(), [2, 9, 1])
        self.args.duplicate_policy = "reject"
        for site, reason in [([None, None], "Duplicate"), (["a", ""], "Empty tag")]:
            with self.assertRaisesRegex(ValueError, reason):
                prepare(pa.table(dict(site=site, stamp=[1, 1], power=[3, 5])), self.args)
        for power in (2**31, 1.1, None):
            with self.assertRaisesRegex(ValueError, "total"):
                prepare(pa.table(dict(stamp=[1], power=[power])), self.args)
        self.dest(True)
        with self.assertRaisesRegex(ValueError, "materialized generated"):
            prepare(self.source.drop(["power"]), self.args)

    def test_exact_conversions(self):
        for value in ("2024-01-01T00:00:00", "2300-01-01T00:00:00Z", "2024-01-01T00:00:00.1234567891Z"):
            with self.assertRaises(ValueError):
                times_utc(pa.array([value]), None)
        with self.assertRaises(ValueError):
            times_utc(pa.array([1], pa.timestamp("ms")), None)
        self.assertEqual(times_utc(pa.array(["1969-12-31T23:59:59.999999999Z"]), None)[0].value, -1)
        self.assertEqual(times_utc(pa.array([3], pa.int32()), "s")[0].value, 3000000000)
        for value, dtype in [(-1, pa.uint64()), (1.01, pa.float32()), ("1.231", pa.decimal128(5, 2)),
                             ("1000.00", pa.decimal128(5, 2)), (1.11, pa.decimal128(5, 2))]:
            with self.assertRaises(ValueError):
                convert(pa.array([value]), pa.field("x", dtype), None)

    def test_split_and_ordinal_across_files(self):
        self.args.limit = 9
        self.args.duplicate_tag = "seq"
        self.args.field = ["power"]
        with tempfile.TemporaryDirectory() as tmp:
            self.args.files = [Path(tmp) / str(i) for i in range(2)]
            for path, ticks in zip(self.args.files, ([1, 2], [2, 3])):
                pq.write_table(pa.table(dict(stamp=ticks, site=["a"]*2, power=[1, 2])), path)
            parts = list(chunks(self.args))
            self.assertEqual([len(d) for d, _, _ in parts], [1, 2, 1])
            self.assertEqual(parts[1][0]["seq"].to_pylist(), ["1", "2"])
            self.assertEqual([r for _, _, r in parts], [r for _, _, r in chunks(self.args)])
            with patch("import_parquet.MAX_BYTES", 1):
                with self.assertRaisesRegex(ValueError, "Indivisible"):
                    list(split_payload(parts[1][0], "time"))
            pq.write_table(pa.table(dict(stamp=[2,2,3], site=["a"]*3, power=[1,2,3])), self.args.files[1])
            with self.assertRaisesRegex(ValueError, "Too many"):
                list(chunks(self.args))

    def test_payload_split_only_between_groups(self):
        data = pa.table(dict(time=pa.array([1, 2, 2, 3], pa.timestamp("ns", tz="UTC")),
                             tag=["x", "x", "y", "x"], body=["a"*120, "b"*120, "c"*120, "d"*120]))
        with patch("import_parquet.MAX_BYTES", max(len(encode(data.slice(i, 1))) for i in range(4))):
            with self.assertRaisesRegex(ValueError, "Indivisible"):
                list(split_payload(data, "time", ["tag"]))
        with patch("import_parquet.MAX_BYTES", len(encode(data)) - 1):
            parts = list(split_payload(data, "time", ["tag"]))
        self.assertGreater(len(parts), 1)
        self.assertEqual(pa.concat_tables([part for part, _ in parts]), data)
        for (lhs, _), (rhs, _) in zip(parts, parts[1:]):
            self.assertLess(lhs["time"][-1].value, rhs["time"][0].value)

    def test_resume_and_receipt(self):
        data, _ = prepare(self.source, self.args)
        raw = encode(data)
        digest = hashlib.sha256(raw).hexdigest()
        run = dict(start=20000000, end=50000000, segment=dict(hash=digest, rows=3))
        with patch("import_parquet.request") as post:
            publish("test", [run], data, "time", raw)
            with self.assertRaisesRegex(ValueError, "sealed"):
                publish("test", [run], data, "time", raw+b"x")
            post.assert_not_called()
            for receipt in [dict(hash="wrong", affected=3, index=7), dict(hash=digest, affected=2, index=7),
                            dict(hash=digest, affected=3, index=0)]:
                post.return_value = receipt
                with self.assertRaisesRegex(RuntimeError, "receipt"):
                    publish("test", [], data, "time", raw)


if __name__ == "__main__":
    unittest.main(argv=["test_import_parquet"])
