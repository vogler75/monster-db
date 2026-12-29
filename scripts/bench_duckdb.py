"""Benchmark DuckDB against a disposable MDB node loaded from one SCADA events export."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date, timedelta
import json
import os
from pathlib import Path
import random
import select
import socket
import socketserver
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.request

import psutil
import psycopg
import pyarrow.parquet as pq

from bulk_catalog import request
from import_parquet import split_payload
from test_bulk_server import FLAGS, Node, SERVER

DUCKDB = os.environ.get("DUCKDB_BIN", "duckdb")
AGG = 'count(*), count("value"), count(DISTINCT "measurement"), min("value"), max("value")'


def available_port():
    for _ in range(100):
        base = random.randrange(20000, 48000)
        sockets = []
        try:
            for port in range(base, base + 4):
                sock = socket.socket()
                sockets.append(sock)
                sock.bind(("127.0.0.1", port))
            return base
        except OSError:
            continue
        finally:
            for sock in sockets:
                sock.close()
    raise RuntimeError("no four consecutive local ports available")


def seed(node, path):
    node.sql('''CREATE TIMESERIES TABLE events (
        "time" TIMESTAMPTZ NOT NULL, measurement TEXT NOT NULL, "Type" TEXT,
        "value" DOUBLE PRECISION, value_text TEXT
    ) TIME "time" TAGS (measurement, "Type")''')
    data = pq.read_table(path)
    for _, payload in split_payload(data, "time", ("measurement", "Type")):
        request(node.url("events"), payload)
    rows = node.sql("SELECT count(*) FROM events")[0][0]
    if rows != len(data):
        raise RuntimeError(f"loaded {rows} rows, expected {len(data)}")
    return rows


def export_day(node, day, destination):
    start = time.perf_counter()
    subprocess.run([SERVER, "export", "--server", node.admin, "--database", "lab",
                    "--table", "events", "--from", str(day), "--to", str(day + timedelta(days=1)),
                    "--out", destination], check=True, creationflags=FLAGS, stdout=subprocess.DEVNULL)
    elapsed = time.perf_counter() - start
    path = destination / "events.parquet"
    print(json.dumps(dict(export_ms=round(elapsed * 1000, 3), export_bytes=path.stat().st_size,
                          rows=pq.read_metadata(path).num_rows)), flush=True)
    return path


class CountReplies(socketserver.BaseRequestHandler):
    """Count server-to-client bytes on a separate untimed loopback replay."""
    def handle(self):
        with socket.create_connection(("127.0.0.1", self.server.port)) as source:
            source.settimeout(60)
            while True:
                ready, _, _ = select.select([self.request, source], [], [], 60)
                if not ready:
                    return
                for peer in ready:
                    data = peer.recv(1 << 16)
                    if not data:
                        return
                    if peer is source:
                        self.server.replies += len(data)
                        self.request.sendall(data)
                    else:
                        source.sendall(data)


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


@contextmanager
def duck(port, mode, trace):
    args = [DUCKDB, "-init", os.devnull, ":memory:", "-no-agent", "-batch", "-bail",
            "-list", "-noheader"]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=trace, text=True, encoding="utf-8", creationflags=FLAGS) as cli:
        def run(sql):
            cli.stdin.write(sql + ";\n")
            cli.stdin.flush()
            line = cli.stdout.readline()
            if not line:
                trace.seek(0)
                raise RuntimeError(trace.read()[-1500:])
            return line.strip()

        setup = "SET threads=2; SET TimeZone='UTC'; "
        if mode != "parquet":
            directory = os.environ.get("DUCKDB_EXTENSION_DIRECTORY")
            if directory:
                setup += f"SET extension_directories=[{literal(directory)}]; "
            setup += "LOAD postgres; "
            if mode == "text":
                setup += "SET pg_use_text_protocol=true; "
            setup += (f"ATTACH 'host=127.0.0.1 port={port} dbname=lab user=lab sslmode=disable' "
                      "AS mdb (TYPE postgres, READ_ONLY, SCHEMA 'public'); ")
        try:
            if run(setup + "SELECT 1") != "1":
                raise RuntimeError("DuckDB setup failed")
            yield run, cli.pid
        finally:
            cli.stdin.close()
            try:
                cli.wait(timeout=5)
            except subprocess.TimeoutExpired:
                cli.kill()


def statement(mode, predicate, path):
    if mode == "remote":
        inner = f"SELECT {AGG} FROM events WHERE {predicate}"
        return f"SELECT * FROM postgres_query('mdb', {literal(inner)})"
    table = 'mdb.public.events'
    if mode == "parquet":
        table = f"read_parquet({literal(path.as_posix())})"
        predicate = predicate.replace("TIMESTAMPTZ ", "TIMESTAMPTZ_NS ")
    return f"SELECT {AGG} FROM {table} WHERE {predicate}"


def verify(result, expected):
    def numbers(line):
        return [float(v) if v else None for v in line.split("|")]
    if numbers(result) != numbers(expected):
        raise RuntimeError(f"result mismatch: {result} vs {expected}")


def measure_native(node, predicate, runs, case):
    query = f"SELECT {AGG} FROM events WHERE {predicate}"
    elapsed = []
    with psycopg.connect(host="127.0.0.1", port=node.pg, user="lab", dbname="lab",
                         sslmode="disable", autocommit=True, prepare_threshold=None) as conn:
        for i in range(runs + 1):
            started = time.perf_counter()
            result = conn.execute(query).fetchone()
            elapsed.append(round(1000 * (time.perf_counter() - started), 3))
            if i == 0:
                expected = result
            elif result != expected:
                raise RuntimeError(f"native result changed for {case}")
    print(json.dumps(dict(case=case, mode="native", rows=expected[0], first_ms=elapsed[0],
                          median_ms=statistics.median(elapsed[1:]), repeats_ms=elapsed[1:])), flush=True)
    return expected


def measure(node, mode, query, runs, expected):
    # Exclude process launch and LOAD/ATTACH from timing. Keep the connection open.
    with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as trace, duck(node.pg, mode, trace) as (run, pid):
        processes = [psutil.Process(p) for p in (node.proc.pid, pid)]
        peak = [0, 0]
        stop = threading.Event()

        def sample():
            while not stop.is_set():
                for i, proc in enumerate(processes):
                    peak[i] = max(peak[i], proc.memory_info().rss)
                stop.wait(.01)

        monitor = threading.Thread(target=sample)
        monitor.start()
        elapsed = []
        try:
            for _ in range(runs + 1):
                started = time.perf_counter()
                result = run(query)
                elapsed.append(round(1000 * (time.perf_counter() - started), 3))
                verify(result, expected)
        finally:
            stop.set()
            monitor.join()
        return dict(first_ms=elapsed[0], median_ms=statistics.median(elapsed[1:]),
                    repeats_ms=elapsed[1:], peak_rss_mib=[round(b / 2**20, 1) for b in peak])


def traffic(node, mode, query, expected):
    if mode == "parquet":
        return dict(reply_bytes=0)
    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), CountReplies) as proxy:
        proxy.port = node.pg
        proxy.replies = 0
        thread = threading.Thread(target=proxy.serve_forever, args=(.05,))
        thread.start()
        try:
            with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as trace:
                with duck(proxy.server_address[1], mode, trace) as (run, _):
                    verify(run(query), expected)  # prime catalog discovery
                    before = proxy.replies
                    verify(run("SET pg_debug_show_queries=true; " + query), expected)
                    size = proxy.replies - before
                trace.seek(0)
                sql = [line.strip() for line in trace if "events" in line]
                return dict(reply_bytes=size, statements=sql)
        finally:
            proxy.shutdown()
            thread.join()

def ingest(node, query, expected, runs):
    """Time one-point commits to a separate table before and during daily scans."""
    url = node.public + "/write?db=lab&precision=ns"

    def write():
        payload = f"probe,meter=lab reading=1.0 {time.time_ns()}".encode()
        with urllib.request.urlopen(url, payload, timeout=15) as response:
            if response.status != 204:
                raise RuntimeError("concurrent write failed")

    def summarize(values):
        return dict(n=len(values), median_ms=round(statistics.median(values), 3),
                    p95_ms=round(sorted(values)[int(.95 * (len(values)-1))], 3))

    def samples(stop):
        values = []
        while not stop.is_set():
            start = time.perf_counter()
            write()
            values.append(1000 * (time.perf_counter() - start))
            stop.wait(.05)
        return summarize(values)

    write()
    with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as trace, duck(node.pg, "binary", trace) as (run, _):
        with ThreadPoolExecutor(max_workers=1) as pool:
            stop = threading.Event()
            baseline = pool.submit(samples, stop)
            time.sleep(3)
            stop.set()
            idle = baseline.result()
            stop.clear()
            active = pool.submit(samples, stop)
            start = time.perf_counter()
            try:
                for _ in range(runs):
                    verify(run(query), expected)
                elapsed = time.perf_counter() - start
            finally:
                stop.set()
            return dict(idle=idle, during_copy=active.result(), scans=runs, seconds=round(elapsed, 2))


def bench(node, path, day, runs):
    start = f"{day} 00:00:00+00"
    windows = {
        "minute": f"{day} 00:01:00+00",
        "meter_hour": f"{day} 01:00:00+00",
        "hour": f"{day} 01:00:00+00",
        "day": f"{day + timedelta(days=1)} 00:00:00+00",
    }
    for case, end in windows.items():
        predicate = f'''"time" >= TIMESTAMPTZ '{start}' AND "time" < TIMESTAMPTZ '{end}' '''
        if case == "meter_hour":
            predicate += "AND measurement='Meter_Input.Watt'"
        native = measure_native(node, predicate, runs, case)
        if native[0] == 0:
            raise RuntimeError(f"no data for {case}")
        expected = "|".join("" if v is None else str(v) for v in native)
        for mode in ("binary", "text", "remote", "parquet"):
            query = statement(mode, predicate, path)
            try:
                metrics = measure(node, mode, query, runs, expected)
            except RuntimeError as err:
                if mode != "text" or "query row limit exceeded" not in str(err):
                    raise
                print(json.dumps(dict(case=case, mode=mode, error="row limit")), flush=True)
                continue
            network = traffic(node, mode, query, expected)
            print(json.dumps(dict(case=case, mode=mode, rows=native[0], **metrics, **network)), flush=True)
        if case == "day":
            daily = statement("binary", predicate, path)
            print(json.dumps(dict(ingest=ingest(node, daily, expected, runs))), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path, help="One day of events from monsterdb export")
    parser.add_argument("--day", type=date.fromisoformat, default=date(2026, 12, 24))
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("use at least one repeat")
    with tempfile.TemporaryDirectory() as work:
        node = Node(Path(work) / "lab", available_port())
        try:
            node.start(fresh=True)
            node.ready()
            count = seed(node, args.export.resolve())
            print(json.dumps(dict(server=str(SERVER), loaded=count)), flush=True)
            path = export_day(node, args.day, Path(work) / "snapshot")
            bench(node, path, args.day, args.runs)
        finally:
            node.stop()


if __name__ == "__main__":
    main()
