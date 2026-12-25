"""Exercise an archive in a disposable local database with the built server."""
import argparse
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from import_scada import EXTENDED, stage


def ports():
    for start in range(26160, 27160, 4):
        sockets = [socket.socket() for _ in range(4)]
        try:
            for i, s in enumerate(sockets):
                s.bind(("127.0.0.1", start+i))
            return start
        except OSError:
            pass
        finally:
            for s in sockets:
                s.close()
    raise RuntimeError("Need four local ports")


def run(binary, archive=None):
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        port = ports()
        fixture = archive is None
        if fixture:
            src = base / "source"
            src.mkdir()
            archive = base / "archive"
            for name in ("early", "late"):
                day = "01" if name == "early" else "02"
                ts = f"2024-12-{day}T01:02:03.123456+00:00"
                pq.write_table(pa.table([[name, name], ["Original"]*2, [ts]*2,
                                         [1., 1.], [3.25, 3.25], ["", "on"]], schema=EXTENDED),
                               src / (name + ".parquet"))
            stage(src, archive, 1)
        entries = json.loads((archive / "manifest.json").read_text())
        count = sum(r["rows"] for r in entries)
        node = base / "node"
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        subprocess.run([binary, "init", "--dir", node, "--base-port", str(port),
                        "--database", "scada"], check=True, creationflags=flags)
        log = base / "server.log"
        with log.open("wb") as stream:
            proc = subprocess.Popen([binary, "serve", "--config", node / "node.yaml",
                                     "--archive", archive.resolve(), "--bootstrap"],
                                    cwd=node, creationflags=flags, stdout=stream, stderr=stream)
            try:
                for _ in range(160):
                    if proc.poll() is not None:
                        raise RuntimeError(log.read_text(errors="replace")[-1200:])
                    try:
                        db = psycopg.connect(host="127.0.0.1", port=port+1, dbname="scada",
                                             user="scada", sslmode="disable", autocommit=True)
                        db.execute("SELECT 1")
                        break
                    except psycopg.Error:
                        time.sleep(.25)
                else:
                    raise RuntimeError("Test node not ready")
                with db:
                    assert db.execute("SELECT count(*) FROM readings").fetchone()[0] == count
                    print("Verified row count", count, flush=True)
                    assert db.execute("SELECT * FROM readings LIMIT 1").fetchone()
                    print("Metadata", db.execute("SELECT table_name, is_insertable_into FROM information_schema.tables WHERE table_name='readings'").fetchall())
                    if fixture:
                        result = db.execute("""SELECT "text", tag, value FROM readings WHERE
                            "time" >= TIMESTAMPTZ '2024-12-02T00:00:00Z' ORDER BY "text" """).fetchall()
                        assert result == [("", "late", 3.25), ("on", "late", 3.25)], result
                        assert db.execute("SELECT COUNT(*) FROM readings WHERE tag='early'").fetchone()[0] == 2
                    else:
                        print("Last hour", db.execute("""SELECT count(*), count(distinct tag) FROM readings WHERE
                            "time" >= TIMESTAMPTZ '2026-12-24T23:00:00Z'
                            AND "time" < TIMESTAMPTZ '2026-12-25T00:00:00Z'""").fetchone())
                    try:
                        db.execute("DELETE FROM readings")
                    except psycopg.Error:
                        pass
                    else:
                        raise AssertionError("Archive unexpectedly writable")
                    print("Read-only archive verified")
            finally:
                proc.terminate()
                proc.wait(timeout=20)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("binary", type=Path)
    cli.add_argument("--archive", type=Path)
    args = cli.parse_args()
    run(args.binary.resolve(), args.archive)
