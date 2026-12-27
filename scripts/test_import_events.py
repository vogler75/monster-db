"""Import synthetic exports into a temporary server next to live data."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent


def export(path, rows, text=True):
    names = ["tag", "type", "ts", "value"] + ["text"] * text
    fields = [pa.string(), pa.string(), pa.string(), pa.float64(), pa.string()]
    columns = list(zip(*rows)) if rows else [[] for _ in names]
    pq.write_table(pa.table({n: pa.array(columns[i], fields[i]) for i, n in enumerate(names)}), path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=ROOT / "target/debug/monsterdb.exe")
    parser.add_argument("--port", type=int, default=24470)
    args = parser.parse_args()
    nan = float("nan")
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        source = tmp / "source"
        source.mkdir()
        export(source / "2013_01.parquet", [], text=False)
        # The monthly file overlaps a daily file, and predates the text column.
        export(source / "2024_08.parquet", [
            ("A.Num", "Original", "2024-08-01T00:00:00+00:00", 1.0),
            ("Empty", "Original", "2024-08-01T00:00:00+00:00", nan),
            ("A.Num", "Original", "2024-08-03T00:00:00.5+00:00", 2.0),
            ("A.Text", "Original", "2024-08-03T00:00:00+00:00", nan)], text=False)
        export(source / "2024_08_03.parquet", [
            ("A.Num", "Original", "2024-08-03T00:00:00.5+00:00", nan, ""),
            ("A.Num", "Mean", "2024-08-03T00:00:00.5+00:00", 3.0, ""),
            ("A.Text", "Original", "2024-08-03T00:00:00+00:00", nan, "67 YES"),
            ("Live.Text", "Original", "2024-08-03T00:00:00+00:00", 5.5, "")])
        export(source / "2024_09.parquet", [
            ("Live.Num", "Original", "2024-09-01T00:00:00+00:00", 10.0, ""),
            ("Live.Num", "Original", "2024-09-02T00:00:00+00:00", 11.0, ""),
            ("Live.Num", "Original", "2024-09-03T00:00:00+00:00", 12.0, "")])
        node = tmp / "node"
        subprocess.run([args.server, "init", "--dir", node, "--database", "lab", "--base-port", str(args.port)],
                       check=True, stdout=subprocess.DEVNULL)
        with open(tmp / "server.log", "wb") as log:
            server = subprocess.Popen([args.server, "serve", "--config", node / "node.yaml", "--bootstrap"],
                                      stdout=log, stderr=log)
        try:
            for _ in range(100):
                try:
                    urllib.request.urlopen(f"http://127.0.0.1:{args.port + 3}/health/ready", timeout=2)
                    break
                except OSError:
                    time.sleep(0.1)

            def write(lines):
                urllib.request.urlopen(f"http://127.0.0.1:{args.port}/write?db=scada", lines.encode(), timeout=10)

            def run(*extra, code=0, folders=()):
                p = subprocess.run([sys.executable, ROOT / "scripts/import_events.py", source, *folders, "--database", "lab",
                                    "--user", "lab", "--port", str(args.port + 1), "--admin-port", str(args.port + 3),
                                    "--cache", tmp / "scan.json", *extra], capture_output=True, text=True)
                assert p.returncode == code, p.stdout + p.stderr
                return p.stdout + p.stderr

            def ask(query, name="scada"):
                url = f"http://127.0.0.1:{args.port}/query?" + urllib.parse.urlencode(dict(db=name, q=query, epoch="s"))
                result = json.load(urllib.request.urlopen(url, timeout=10))["results"][0]
                assert "error" not in result, result
                return [s["values"] for s in result.get("series", [])]

            with psycopg.connect(host="127.0.0.1", port=args.port + 1, user="lab", dbname="lab",
                                 sslmode="disable", autocommit=True) as db:
                def rows():
                    return db.execute('SELECT measurement, "Type", value, value_text FROM events '
                                      'ORDER BY "time", measurement, "Type"').fetchall()

                out = run("--dry-run")
                assert "5 measurements, 11 source rows, new table events, no live data" in out, out
                # The plain statement has no "Type" yet. The importer adds it.
                db.execute("CREATE INFLUX DATABASE scada ON TABLE events")
                # 2024-09-02T12:00Z: later source rows must be left to live data.
                write("Live.Num value=99 1725278400000000000\nLive.Text value=\"on\" 1725278400000000000")
                want = [("A.Num", "Original", 1.0, None), ("A.Text", "Original", None, "67 YES"),
                        ("Live.Text", "Original", 5.5, None), ("A.Num", "Mean", 3.0, None),
                        ("A.Num", "Original", 2.0, None), ("Live.Num", "Original", 10.0, None),
                        ("Live.Num", "Original", 11.0, None), ("Live.Num", None, 99.0, None),
                        ("Live.Text", None, None, "on")]
                for _ in range(2):  # The second run must verify, not duplicate or move the cutoff.
                    out = run()
                    assert "7 rows stored, 0 duplicates removed, 1 left to live data" in out, out
                    assert rows() == want, rows()
                write("Live.Num,Type=Original value=100 1725278401000000000")
                assert ask("SHOW MEASUREMENTS") == [[["A.Num"], ["A.Text"], ["Live.Num"], ["Live.Text"]]]
                assert ask('SELECT mean(value) FROM "A.Num"') == [[[0, 2.0]]]
                assert ask('SELECT last(value) FROM "A.Text"') == [[[1722643200, "67 YES"]]]
                assert ask('SELECT count(value) FROM "Live.Num" WHERE "Type"=\'Original\'') == [[[0, 3]]]
                assert ask('SHOW TAG VALUES FROM "A.Num" WITH KEY = "Type"') == [[["Type", "Mean"], ["Type", "Original"]]]

                export(source / "2024_11_01.parquet", [])
                assert "Missing daily files" in run("--dry-run", code=2)
                run("--dry-run", "--until", "2024-09")
                run("--dry-run", "--until", "2024-11-01")
                extra = tmp / "extra"
                extra.mkdir()
                export(extra / "2024_11_01.parquet", [("Unused", "Original", "2024-11-01T00:00:00+00:00", 1.0, "")])
                export(extra / "2024_11_02.parquet", [("Added", "Original", "2024-11-02T00:00:00+00:00", 1.0, "")])
                out = run("--dry-run", "--until", "2024-11-02", folders=[extra])
                assert "Added" in out and "Unused" not in out, out
                (source / "2024_11_01.parquet").unlink()
                export(source / "2024_10.parquet", [("A.Num", "Original", "2024-11-01T00:00:00+00:00", 1.0, "")])
                assert "outside its month" in run("--dry-run", code=1)
                (source / "2024_10.parquet").write_bytes(b"open export")
                assert "2024_10.parquet" in run("--dry-run", code=1)
                (source / "2024_10.parquet").unlink()
                db.execute('CREATE TABLE "Other" (id TEXT PRIMARY KEY)')
                assert "another layout" in run("--dry-run", "--table", "Other", code=1)
                # Without the table, the importer creates it with its Influx name.
                run("--table", "history", "--influx", "archive")
                assert ask('SELECT count(value) FROM "Live.Num"', "archive") == [[[0, 3]]]
        finally:
            server.terminate()
            server.wait(20)
    print("PASS dry run, cutoff at live data, one table for all measurements, overlap, resume, missing days and rejected files")


if __name__ == "__main__":
    main()
