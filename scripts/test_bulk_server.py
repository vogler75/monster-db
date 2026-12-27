"""Disposable native import integration tests. Run from the repository root."""
import argparse
import ctypes
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import urllib.request
from unittest.mock import patch

import yaml
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

import import_parquet as loader
from bulk_catalog import Destination, catalog, request

EXE = ".exe" if os.name == "nt" else ""
SERVER = Path(os.environ.get("MONSTERDB_BIN", "target/release/monsterdb" + EXE)).resolve()
HARNESS = Path("tests/cluster/target/debug/mdb-cluster-test" + EXE).resolve()
FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def run(*cmd):
    subprocess.run(cmd, check=True, creationflags=FLAGS, stdout=subprocess.DEVNULL)


def until(test):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        try:
            if test():
                return
        except (OSError, RuntimeError) as err:
            last = str(err)
        else:
            last = "condition still false"
        time.sleep(.15)
    raise AssertionError(last)


class Node:
    proc = None

    def __init__(self, path, port=None):
        if port:
            run(SERVER, "init", "--dir", path, "--base-port", str(port))
        self.config = path / "node.yaml"
        cfg = yaml.safe_load(self.config.read_text())
        cfg["storage"].update(checkpoint_interval=8, retained_logs=1, checkpoint_seconds=3)
        self.config.write_text(yaml.safe_dump(cfg, sort_keys=False))
        self.admin = "http://" + cfg["network"]["admin"]
        self.public = "http://" + cfg["network"]["http"]
        self.pg = int(cfg["network"]["postgres"].split(":")[-1])
        self.cluster = cfg["cluster"]["cluster_id"]
        self.id = cfg["cluster"]["node_id"]

    def start(self, fresh=False, binary=SERVER):
        config = self.config
        if binary != SERVER and b"  config " not in subprocess.check_output(
                [binary, "--help"], creationflags=FLAGS):
            # Only the historical benchmark executable reads this fixture.
            import json
            node = yaml.safe_load(config.read_text())
            for key in ("cluster", "network", "storage", "security"):
                node.update(node.pop(key, {}))
            config = config.with_name("previous-version.json")
            config.write_text(json.dumps(node))
        with self.config.with_suffix(".log").open("ab") as log:
            self.proc = subprocess.Popen([binary, "serve", "--config", config]
                                         + (["--bootstrap"] if fresh else []),
                                         stdout=log, stderr=subprocess.STDOUT, creationflags=FLAGS)

    def status(self):
        if self.proc.poll() is not None:
            raise AssertionError(self.config.with_suffix(".log").read_text()[-1500:])
        status = request(self.admin + "/cluster/status")
        assert status["cluster_id"] == self.cluster
        return status

    def ready(self):
        until(lambda: self.status()["ready"])

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=10)

    def sql(self, stmt):
        with psycopg.connect(host="127.0.0.1", port=self.pg, user="lab", dbname="lab",
                             sslmode="disable", autocommit=True, prepare_threshold=None) as conn:
            cur = conn.execute(stmt)
            return cur.fetchall() if cur.description else []

    def url(self, table):
        return self.admin + "/bulk?db=lab&table=" + table

    def load(self, table, path, *extra):
        with patch.object(sys, "argv", ["import_parquet", str(path), "--database", "lab",
                          "--table", table, "--port", str(self.pg), "--admin-port", str(self.pg+2),
                          "--epoch", "ms", "--limit", "3", *extra]):
            loader.main()

    def backup(self, path):
        with urllib.request.urlopen(self.admin + "/cluster/backup", b"", timeout=30) as resp:
            path.write_bytes(resp.read())
        run(SERVER, "verify", "--backup", path)


def reject(call):
    try:
        call()
    except (RuntimeError, psycopg.Error) as err:
        if isinstance(err, RuntimeError):
            assert "HTTP 4" in str(err), err
        return
    raise AssertionError("Unexpected success")


def exercise(n, root):
    n.sql("CREATE TIMESERIES TABLE flags (ok BOOLEAN NOT NULL, stamp TIMESTAMPTZ NOT NULL) TIME stamp")
    url = n.url("flags")
    for body in (None, b"bad"):
        reject(lambda: request(url.replace(n.admin, n.public), body))
    reject(lambda: request(url, b"bad"))
    schema = pa.schema([pa.field("ok", pa.bool_(), False), pa.field("stamp", loader.UTC, False)])
    def flags(ticks):
        return loader.encode(pa.Table.from_arrays([[True] * len(ticks), [t * 1000000 for t in ticks]], schema=schema))
    reject(lambda: request(url, flags([2, 1, 2])))
    assert not request(url)["runs"]
    raw = flags([3, 1, 2])
    assert request(url, raw)["affected"] == 3
    assert request(url, raw)["affected"] == 0
    reject(lambda: request(url, flags([3, 4])))
    for t in (1, 3):
        reject(lambda: n.sql(f"INSERT INTO flags VALUES (false,'1970-01-01T00:00:00.00{t}Z')"))
    for t in (0, 4):
        n.sql(f"INSERT INTO flags VALUES (false,'1970-01-01T00:00:00.00{t}Z')")
    reject(lambda: request(url, flags([4, 5])))
    assert n.sql("SELECT ok FROM flags ORDER BY stamp") == [(False,), (True,), (True,), (True,), (False,)]

    ddl = """(a TEXT NOT NULL, temp REAL, b TEXT, stamp TIMESTAMPTZ NOT NULL,
        c TEXT, i INTEGER, d TEXT NOT NULL, u UINT64, price DECIMAL(9,2), ok BOOLEAN,
        raw JSON, doc JSONB, recorded TIMESTAMPTZ, reading DOUBLE PRECISION,
        amount BIGINT GENERATED ALWAYS AS (JSON_VALUE(doc,'$.n' RETURNING BIGINT)) STORED)
        TIME stamp TAGS(a,b,c,d)"""
    n.sql("CREATE TIMESERIES TABLE events " + ddl)
    source = pa.table(dict(at=[3, 1, 1], a=["x"]*3, b=[None, "z", None], d=["y"]*3,
        i=[3, 1, 2], temp=[None, 1.5, 2.5], u=[None, 123, 456], price=[None, "0.12", "-1.00"],
        ok=[None, True, False], raw=[None, '{"x":1}', '[]'], doc=[None, '{"n":7}', '{}'],
        recorded=[None, 900, 800], reading=[None, 1.75, 4.5], amount=[None, 7, None]))
    path = root / "data.parquet"
    pq.write_table(source, path)
    url = n.url("events")
    args = argparse.Namespace(table="events", time=None, map=["at=stamp"], duplicate_tag=None,
                              preserve_nonfinite=False, epoch="ms")
    args.dest = Destination(catalog(n.admin, "lab", "events"), args)
    data, _ = loader.prepare(source, args)
    reject(lambda: request(url, path.read_bytes()))
    for name, vals in [("amount", [None]*3), ("amount", [7, 8, None]), ("amount", [7, 1, 2]),
                       ("doc", ["bad"]*3), ("raw", ["{"]*3), ("doc", ['{ "n":7 }', '{}', None])]:
        field = data.schema.field(name)
        bad = data.set_column(data.schema.get_field_index(name), field, pa.array(vals, field.type))
        reject(lambda: request(url, loader.encode(bad)))
    price = data.schema.field("price")
    # Out-of-precision physical Decimal128, bypassing normal Python value conversion.
    invalid = pa.Array.from_buffers(price.type, 3, [None, pa.py_buffer((10**9).to_bytes(16, "little") * 3)])
    bad = data.set_column(data.schema.get_field_index("price"), price, invalid)
    reject(lambda: request(url, loader.encode(bad)))
    out = pa.BufferOutputStream()
    pq.write_table(pa.concat_tables([data, data.slice(0, 1)]), out, row_group_size=2)
    reject(lambda: request(url, out.getvalue().to_pybytes()))
    assert not request(url)["runs"] and n.sql("SELECT count(*) FROM events") == [(0,)]
    saved = str(root / "catalog.json")
    n.load("events", path, "--resume", "--map", "at=stamp", "--save-schema", saved)
    n.load("events", path, "--schema", saved, "--map", "at=stamp", "--dry-run")
    n.load("events", path, "--resume", "--map", "at=stamp")
    assert [(r["start"], r["end"]) for r in request(url)["runs"]] == [(1000000, 3000000)]
    assert n.sql("SELECT DISTINCT a FROM events") == [("x",)]
    assert n.sql("SELECT i FROM events WHERE b IS NULL ORDER BY stamp DESC LIMIT 2") == [(3,), (2,)]
    assert n.sql("SELECT i FROM events WHERE stamp < TIMESTAMPTZ '1970-01-01T00:00:00.002Z' ORDER BY stamp,i LIMIT 2") == [(1,), (2,)]
    n.sql("CREATE TIMESERIES TABLE normal " + ddl)
    n.sql("""INSERT INTO normal (a,temp,b,stamp,i,d,u,price,ok,raw,doc,recorded,reading) VALUES
        ('x',1.5,'z','1970-01-01T00:00:00.001Z',1,'y',123,0.12,true,'{"x":1}','{"n":7}','1970-01-01T00:00:00.900Z',1.75)""")
    n.sql("""INSERT INTO normal (a,temp,stamp,i,d,u,price,ok,raw,doc,recorded,reading) VALUES
        ('x',2.5,'1970-01-01T00:00:00.001Z',2,'y',456,-1.00,false,'[]','{}','1970-01-01T00:00:00.800Z',4.5),
        ('x',NULL,'1970-01-01T00:00:00.003Z',3,'y',NULL,NULL,NULL,NULL,NULL,NULL,NULL)""")
    for query in ("SELECT * FROM {} ORDER BY i", "SELECT DISTINCT b FROM {} ORDER BY b",
                  "SELECT count(*) FROM {} WHERE b IS NULL", "SELECT amount,recorded FROM {} ORDER BY stamp,i LIMIT 2"):
        assert n.sql(query.format("events")) == n.sql(query.format("normal")), query
    assert n.sql("SELECT amount FROM events ORDER BY i") == [(7,), (None,), (None,)]
    for name, tags, seq in [("original", ["--tag", "type"], "occurrence"), ("sample", ["--field", "type"], "seq")]:
        pq.write_table(pa.table(dict(at=[11,11,12], ts=[11,11,12], tag=["A"]*3, type=["F"]*3, value=[1.,float("inf"),2.])), path)
        options = ["--time", "at", "--tag", "tag", *tags, "--field", "value", "--field", "ts",
                   "--duplicate-tag", seq, "--preserve-nonfinite"]
        n.load(name, path, *options)
        n.load(name, path, "--resume", *options)
        assert n.sql(f"SELECT ts,{seq},value,value_nonfinite FROM {name} ORDER BY time,{seq}") == [
            (11,"1",1.,None), (11,"2",None,"inf"), (12,"1",2.,None)]


def duplicate_policies(n, root):
    path = root / "duplicates.parquet"
    pq.write_table(pa.table(dict(at=[1,1,1], power=[1,2,3], note=["old","new",None])), path)
    options = ["--time", "at", "--field", "power", "--field", "note"]
    for policy, expected in [
        ("last", [(3, None)]), ("first", [(1, "old")]), ("merge", [(3, "new")]),
        ("preserve", [(1, "old"), (2, "new"), (3, None)]),
    ]:
        table = "policy_" + policy
        flags = ["--duplicate-policy", policy]
        n.load(table, path, *options, *([] if policy == "last" else flags))
        runs = request(n.url(table))["runs"]
        n.load(table, path, *options, "--resume", *flags)
        assert request(n.url(table))["runs"] == runs
        assert n.sql(f"SELECT power,note FROM {table} ORDER BY power") == expected
    n.sql("CREATE TIMESERIES TABLE policy_reject (stamp TIMESTAMPTZ NOT NULL, power BIGINT) TIME stamp")
    try:
        n.load("policy_reject", path, "--resume", "--time", "at", "--duplicate-policy", "reject")
    except ValueError as err:
        assert "Duplicate" in str(err)
    else:
        raise AssertionError("reject accepted duplicate keys")
    assert not request(n.url("policy_reject"))["runs"]

    # A replacement document can legitimately clear a previously populated projection.
    pq.write_table(pa.table(dict(at=[10,10,10], a=["x"]*3, d=["y"]*3,
                                doc=['{"n":1}', '{}', None], amount=[1,None,None])), path)
    n.load("events", path, "--time", "at", "--resume", "--duplicate-policy", "merge")
    assert n.sql("SELECT doc,amount FROM events ORDER BY stamp DESC LIMIT 1") == [({},None)]
    print("PASS all duplicate policies, retries and generated projections")


def inventory(n):
    result = {}
    order = {"events": "i", "flags": "stamp", "original": "time,occurrence", "sample": "time,seq"}
    order.update({"policy_" + mode: "power" for mode in ("first", "last", "merge", "preserve")})
    for table, sort in order.items():
        meta = request(n.url(table))
        result[table] = (meta["runs"], n.sql(f"SELECT * FROM {table} ORDER BY {sort}"))
        assert meta["rows"] == len(result[table][1])
    return result


def integration(root, port):
    run(HARNESS, "init", root / "cluster", str(port))
    nodes = [Node(root / "cluster" / f"node-{i}") for i in range(1,4)]
    try:
        for node in reversed(nodes):
            node.start(node.id == 1)
        for node in nodes:
            node.ready()
        leader = nodes[nodes[0].status()["leader_id"]-1]
        lag = next(node for node in nodes if node != leader)
        lag.stop()
        exercise(leader, root)
        duplicate_policies(leader, root)
        expected = inventory(leader)
        backup = root / "backup"
        leader.backup(backup)
        lag.start()
        lag.ready()
        until(lambda: inventory(lag) == expected)
        for runs, _ in expected.values():
            for run_meta in runs:
                digest = run_meta["segment"]["hash"]
                path = lag.config.parent / "data" / "tables" / (digest + ".parquet")
                assert hashlib.sha256(path.read_bytes()).hexdigest() == digest
        lag.stop()
        lag.start()
        lag.ready()
        assert inventory(lag) == expected
        restored = Node(root / "restored", port+40)
        nodes.append(restored)
        run(SERVER, "restore", "--config", restored.config, "--backup", backup)
        restored.start()
        restored.ready()
        assert inventory(restored) == expected
        print("PASS cluster, restart, backup and restore")
    finally:
        for node in nodes:
            node.stop()


def peak_mib(proc):
    # PROCESS_MEMORY_COUNTERS starts with two DWORDs followed by eight SIZE_Ts.
    counters = ctypes.create_string_buffer(8 + 8 * ctypes.sizeof(ctypes.c_size_t))
    if not ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(int(proc._handle)),
                                                   counters, len(counters)):
        raise ctypes.WinError()
    return ctypes.c_size_t.from_buffer(counters, 8).value / 2**20


def compare(root, port, before):
    """Same bytes, three independent uploads per fixture. Windows working set."""
    if os.name != "nt":
        raise RuntimeError("The optional working-set benchmark requires Windows")
    size = 50000
    for table, tags, seq, fields in [
        ("generic", [], None, ["value"]),
        ("original", ["tag", "type"], "occurrence", ["value"]),
        ("sample", ["tag"], "seq", ["type", "value"]),
    ]:
        args = argparse.Namespace(tag=tags, field=fields, duplicate_tag=seq, table=table,
                                  time="at", epoch="ms", preserve_nonfinite=True)
        payloads = []
        for batch in range(3):
            source = pa.table(dict(at=[(batch*size+i)//(2 if seq else 1) for i in range(size)],
                                   tag=[f"S{i//2%1000}" for i in range(size)], type=["F"]*size,
                                   value=[i/10 for i in range(size)]))
            data, ddl = loader.prepare(source, args)
            payloads.append(loader.encode(data))
        for label, binary in (("before", before), ("after", SERVER)):
            node = Node(root / (table + label), port)
            try:
                node.start(True, binary)
                node.ready()
                node.sql(ddl.as_string())
                url = node.url(table)
                start = time.perf_counter()
                receipts = [request(url, raw) for raw in payloads]
                elapsed = time.perf_counter() - start
                peak = peak_mib(node.proc)
                for receipt, raw in zip(receipts, payloads):
                    assert receipt["affected"] == size and receipt["hash"] == hashlib.sha256(raw).hexdigest()
                runs = request(url)["runs"]
                assert [r["segment"]["hash"] for r in runs] == [r["hash"] for r in receipts]
                check = f"SELECT count(*),sum(value) FROM {table}"
                counts = node.sql(check)
                assert counts[0][0] == 3*size and abs(counts[0][1] - 3*size*(size-1)/20) < .001
                print(table, label, 3*size, "verified", round(3*size/elapsed), "rows/s", round(peak,1), "MiB")
                if label == "before":
                    node.stop()
                    node.start()
                    node.ready()
                    assert request(url)["runs"] == runs
                    assert node.sql(check) == counts
                    assert request(url, payloads[0])["affected"] == 0
                    print("PASS existing segments", table)
            finally:
                node.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=24350)
    parser.add_argument("--before", type=Path, help="Also compare against this pre-change executable")
    options = parser.parse_args()
    Path(".local").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=".local") as tmp:
        integration(Path(tmp).resolve(), options.port)
        if options.before:
            compare(Path(tmp).resolve(), options.port+50, options.before.resolve())
