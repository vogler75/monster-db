"""Run with python scripts/test_import_scada.py. Uses only synthetic data."""
import json
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from import_scada import SOURCE, EXTENDED, TARGET, stage
from verify_scada import verify_files


class ImportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.src = Path(tmp.name) / "in"
        self.src.mkdir()
        self.out = self.src.parent / "out"

    def run_stage(self, defer=None):
        stage(self.src, self.out, 2, defer)
        return json.loads((self.out / "manifest.json").read_text())

    def test_round_trip(self):
        ts = "2024-12-01T00:00:00.123456+01:00"
        data = [["a", "a"], ["original"] * 2, [ts, ts], [1.01, 1.01], [1., 1.]]
        pq.write_table(pa.table(data, schema=SOURCE), self.src / "01.parquet")
        data[4] = [float("nan"), None]
        pq.write_table(pa.table(data + [["online", ""]], schema=EXTENDED), self.src / "02.parquet")
        empty = pa.schema([(k, pa.string()) for k in SOURCE.names])
        pq.write_table(pa.table([[]] * 5, schema=empty), self.src / "00.parquet")
        entries = self.run_stage()
        verify_files(self.out, entries)
        self.assertEqual([r["rows"] for r in entries], [0, 2, 2])
        self.assertEqual(entries, self.run_stage())
        a = pq.read_table(self.out / "parts")
        self.assertEqual(a.schema, TARGET)
        self.assertEqual(a["text"].to_pylist(), [None, None, "online", ""])
        self.assertEqual(a["ts"].to_pylist(), [ts] * 4)
        self.assertEqual(a["time"].cast(pa.int64()).to_pylist(), [1733007600123456000] * 4)
        self.assertEqual(a["value"].null_count, 1)
        self.assertTrue(a["value"][2].as_py() != a["value"][2].as_py())
        (self.src / "01.parquet").write_bytes(b"partial")
        with self.assertRaises(RuntimeError):
            self.run_stage()
        self.assertEqual(entries, json.loads((self.out / "manifest.json").read_text()))

    def test_defer_and_reject_bad_schema(self):
        pq.write_table(pa.table([[]] * 5, schema=SOURCE), self.src / "00.parquet")
        (self.src / "live.parquet").write_bytes(b"unfinished")
        self.assertEqual(len(self.run_stage("live.parquet")), 1)
        pq.write_table(pa.table({"unknown": [1]}), self.src / "bad.parquet")
        with self.assertRaises(RuntimeError):
            self.run_stage("live.parquet")

    def test_explicit_partial_recovery(self):
        name = "damaged.parquet"
        path = self.src / name
        data = [["tag"] * 3, ["Original"] * 3, ["2025-01-02T03:04:05Z"] * 3,
                [123.] * 3, [0., 1., 2.]]
        pq.write_table(pa.table(data, schema=SOURCE), path, row_group_size=1)
        chunk = pq.read_metadata(path).row_group(1).column(4)
        with path.open("r+b") as f:
            f.seek(chunk.dictionary_page_offset)
            f.write(bytes(chunk.total_compressed_size))
        stage(self.src, self.out, 1, recover_files=[name])
        report=json.loads((self.out / "exceptions.json").read_text())
        self.assertEqual(report["lost_rows"],1)
        self.assertEqual(report["rejected"][name][0]["group"],1)
        self.assertEqual(pq.read_table(self.out / "parts")["value"].to_pylist(),[0.,2.])
        with self.assertRaises(RuntimeError):
            self.run_stage()


if __name__ == "__main__":
    unittest.main()
